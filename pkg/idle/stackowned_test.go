package idle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

// templateRegion makes r a region the CloudFormation template deployed
// (lagotto#348): its function and topic carry the stack's tags, its
// schedule is in the default group, and the stack is there.
func templateRegion(r *inventory.Region) {
	stackID := "arn:aws:cloudformation:" + r.Region + ":" + acct + ":stack/lagotto/1"
	for _, it := range []*inventory.Item{r.Function, r.Topic} {
		tags := map[string]string{inventory.StackNameTag: "lagotto", inventory.StackIDTag: stackID}
		for k, v := range it.Tags {
			tags[k] = v
		}
		it.Tags = tags
	}
	r.Stack = &inventory.Item{ARN: stackID, Name: "lagotto"}
	r.Groups = nil
	for i := range r.Schedules {
		if r.Schedules[i].Name == deploy.PollerScheduleName {
			r.Schedules[i].Group = schedgroup.Default
		}
	}
}

// TestStackOwnedRegionNeverSelfRemoves (lagotto#348 reviews): now that the
// template's schedule runs its poller, a template region gets idle
// verdicts. Its poller reports them, but its plan keeps the whole region
// (the stack's function, topic and schedule, and the tables, bucket and log
// group the stack's poller uses), not deletable, with the reason to delete
// the stack and then run `lagotto teardown`, in report mode and with reap
// forced on; in reap mode it removes nothing and commits nothing.
func TestStackOwnedRegionNeverSelfRemoves(t *testing.T) {
	why := inventory.StackRegionReason("lagotto")
	for _, reap := range []bool{false, true} {
		h := newHarness(t)
		h.src.Update(region, templateRegion)
		h.pastGrace(t, reap)
		out := Tick(context.Background(), h.cfg(reap), h.deps())
		want := map[string]bool{inventory.TypeFunction: false, inventory.TypeTopic: false, inventory.TypeSchedule: false,
			inventory.TypeTable: false, inventory.TypeBucket: false, inventory.TypeLogGroup: false}
		for _, k := range out.Plan.Kept {
			if k.Resource.Region != region {
				continue
			}
			if k.Reason != why {
				t.Errorf("reap=%t: %s %s kept as %q, want %q", reap, k.Resource.Type, k.Resource.Name, k.Reason, why)
			}
			want[k.Resource.Type] = true
		}
		for typ, kept := range want {
			if !kept {
				t.Errorf("reap=%t: no %s of the region was kept: %+v", reap, typ, out.Plan.Kept)
			}
		}
		for ph, p := range out.Plan.Phases {
			for _, st := range p.Steps {
				if st.Resource.Region == region {
					t.Errorf("reap=%t: phase %s plans %s %s in the stack's region", reap, ph, st.Resource.Type, st.Resource.Name)
				}
			}
		}
		if !strings.Contains(h.log(), `type=AWS::DynamoDB::Table resource_region=`+region) || !strings.Contains(h.log(), `reason="`+why+`"`) {
			t.Errorf("reap=%t: the log does not keep the region for the stack:\n%s", reap, h.log())
		}
		if len(h.ev.list()) != 0 || len(h.sched.inputs) != 0 || out.committed {
			t.Errorf("reap=%t: deletes %v, jobs %d, committed %t\n%s", reap, h.ev.list(), len(h.sched.inputs), out.committed, h.log())
		}
		switch {
		case !reap && out.Outcome != OutcomeReported:
			t.Errorf("report mode: %+v\n%s", out, h.log())
		case reap && (out.Outcome != OutcomeReleased || !strings.Contains(h.log(), "(kept: "+why+")") ||
			!strings.Contains(h.log(), "not committing the region's removal")):
			t.Errorf("reap mode: %+v\n%s", out, h.log())
		}
	}
}

// TestStackOwnedPollerBlocksTheLastMile: the last mile counts a template
// region's poller as deployed (a blocker), never as pending its own
// removal, even in its forecast.
func TestStackOwnedPollerBlocksTheLastMile(t *testing.T) {
	w := newAWWorld(t)
	r := inventorytest.Deployed("us-west-2", acct)
	templateRegion(&r)
	w.src.SetRegion(r)
	want := "us-west-2: CloudFormation stack lagotto owns lagotto's resources there, and lagotto removes nothing in the region; delete the stack, then run `lagotto teardown`"
	for _, res := range []AccountWideResult{w.run(false, 0), w.forecast(false, 0)} {
		if res.Outcome != AccountWideBlocked || len(res.Pending) != 0 || !strings.Contains(strings.Join(res.Blockers, "\n"), want) {
			t.Errorf("%+v\n%s", res, w.log())
		}
	}
}

// migratedRegion makes r a region `lagotto deploy
// --migrate-from-cloudformation` left: lagotto's own deployment, its every
// resource still carrying the tags of the stack that made it, which was
// deleted with them retained (r.Stack nil: the read finds it gone). Nothing
// can remove those tags.
func migratedRegion(r *inventory.Region) {
	stackID := "arn:aws:cloudformation:" + r.Region + ":" + acct + ":stack/lagotto/1"
	tag := func(it *inventory.Item) {
		t := map[string]string{inventory.StackNameTag: "lagotto", inventory.StackIDTag: stackID}
		for k, v := range it.Tags {
			t[k] = v
		}
		it.Tags = t
	}
	for i := range r.Tables {
		tag(&r.Tables[i].Item)
	}
	for _, it := range []*inventory.Item{r.Bucket, r.Topic, r.Function, r.LogGroup} {
		tag(it)
	}
	for i := range r.Groups {
		tag(&r.Groups[i])
	}
	r.Stack = nil
}

// TestMigratedRegionTearsDownFully (libs#100): the delete guard holds what a
// stack's tags name, and a migrated region's resources keep theirs for good,
// so the teardown releases them (StackReleased) once it reads the stack gone:
// the poller removes the region exactly as one that never had a stack, and
// commits its own removal. A stack it cannot read releases nothing, and
// nothing in the region is deleted.
func TestMigratedRegionTearsDownFully(t *testing.T) {
	plain := newHarness(t)
	want := plain.tickPastGrace(t, true)
	if want.Outcome != OutcomeReaped {
		t.Fatalf("the region without a stack: %+v\n%s", want, plain.log())
	}

	h := newHarness(t)
	h.src.Update(region, migratedRegion)
	got := h.tickPastGrace(t, true)
	if got.Outcome != OutcomeReaped || got.Err != nil || !got.committed {
		t.Fatalf("migrated: %+v\n%s", got, h.log())
	}
	if g, w := strings.Join(h.ev.list(), "\n"), strings.Join(plain.ev.list(), "\n"); g != w {
		t.Errorf("migrated: deletes and jobs\n%s\nwant, as without the stack's tags,\n%s", g, w)
	}
	if strings.Contains(h.log(), "CloudFormation stack") {
		t.Errorf("migrated: something was held for the gone stack:\n%s", h.log())
	}
	if _, ok, _ := h.client.Get(context.Background(), Tool, region); ok {
		t.Error("migrated: the lease was not finished")
	}

	// The fake fails every stack read, the legacy stack's too, so the
	// region's activity is unknown as well: either way, nothing goes.
	unread := newHarness(t)
	unread.src.Update(region, migratedRegion)
	unread.src.Fail(region+" LegacyStack", errors.New("AccessDenied"))
	r := unread.tickPastGrace(t, true)
	if len(unread.ev.list()) != 0 || len(unread.sched.inputs) != 0 || r.committed || r.Outcome != OutcomeReleased ||
		!strings.Contains(unread.log(), "could not read CloudFormation stack arn:aws:cloudformation:"+region) {
		t.Errorf("unread stack: %+v, deletes %v, jobs %d\n%s", r, unread.ev.list(), len(unread.sched.inputs), unread.log())
	}
}

// TestMigratedAccountWideResourcesGo (libs#100): the account-wide resources
// a stack made keep its tags after the stack is deleted with them retained.
// Read gone (by the stack ID, in its own region), it releases them, and the
// account-wide teardown removes everything; there, it holds what it tags, and
// the rest goes.
func TestMigratedAccountWideResourcesGo(t *testing.T) {
	stackID := "arn:aws:cloudformation:us-west-2:" + acct + ":stack/lagotto/1"
	migrated := func() inventory.Account {
		a := inventorytest.Account(acct)
		for i := range a.Roles {
			t := map[string]string{inventory.StackNameTag: "lagotto", inventory.StackIDTag: stackID}
			for k, v := range a.Roles[i].Tags {
				t[k] = v
			}
			a.Roles[i].Tags = t
		}
		return a
	}

	w := newAWWorld(t)
	w.src.SetAccount(migrated())
	r := w.run(true, 0)
	if r.Outcome != AccountWideRemoved || r.Err != nil || len(r.Kept) != 0 {
		t.Fatalf("gone: %+v\n%s", r, w.log())
	}
	w.deleted(t, allAccountWide...)

	w = newAWWorld(t)
	w.src.SetAccount(migrated())
	w.src.Update("us-west-2", func(r *inventory.Region) { r.Stack = &inventory.Item{ARN: stackID, Name: "lagotto"} })
	r = w.run(true, 0)
	if r.Outcome != AccountWideRemoved || len(r.Kept) != 3 {
		t.Fatalf("there: %+v\n%s", r, w.log())
	}
	for _, k := range r.Kept {
		if k.Resource.Type != inventory.TypeRole || !strings.Contains(k.Reason, "not lagotto's to delete: owned by CloudFormation stack lagotto") {
			t.Errorf("there: kept %s %s: %q", k.Resource.Type, k.Resource.Name, k.Reason)
		}
	}
	if strings.Contains(strings.Join(w.ev.list(), "\n"), "delete global role") {
		t.Errorf("there: deleted the stack's role: %v", w.ev.list())
	}
}
