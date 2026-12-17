package idle

import (
	"context"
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
