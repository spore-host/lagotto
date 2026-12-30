package inventory

import (
	"strings"
	"testing"

	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

// Name-only ownership is retired (lagotto#329): only
// spore-host:managed-by=lagotto makes a resource lagotto's.

// nameOnly is a region with a whole deployment an older lagotto made before
// lagotto#324 tagged everything: lagotto's names, and at most its legacy
// lagotto:managed tags, and the poller's schedule in the default group.
func nameOnly(region string) Region {
	r := deployed(region)
	cli := map[string]string{"lagotto:managed": "cli"}
	for i := range r.Tables {
		r.Tables[i].Tags = cli
	}
	r.Bucket.Tags = cli
	r.LogGroup.Tags = cli
	r.Topic.Tags, r.Function.Tags = nil, nil
	r.Groups = nil
	r.Schedules = []Schedule{{Group: schedgroup.Default, Name: deploy.PollerScheduleName, State: "ENABLED", TargetARN: r.Function.ARN}}
	r.Holds = []Item{{ARN: "arn:aws:ec2:" + region + ":" + acct + ":capacity-reservation/cr-old", Name: "cr-old", Tags: map[string]string{"lagotto:managed": "true"}}}
	r.Stack = &Item{ARN: "arn:aws:cloudformation:" + region + ":" + acct + ":stack/lagotto/x", Name: "lagotto"}
	return r
}

// nameOnlyAccount is the account-wide half: lagotto's roles by name, its
// instance profile and CLI policy with only their legacy markers, and an
// authorized role (the administrator's) with setup's legacy-marked profile.
func nameOnlyAccount() Account {
	a := account(0)
	for i := range a.Roles {
		a.Roles[i].Tags = nil
	}
	a.InstanceProfiles[0].Tags = map[string]string{"lagotto:managed": "instance-profile"}
	a.AuthorizedProfiles[0].Tags = map[string]string{"lagotto:managed": "instance-profile"}
	a.Policy.Tags = map[string]string{"lagotto:managed": "cli"}
	return a
}

// TestNameOnlyIsNeverLagottos: a deployment with only lagotto's names and
// legacy tags is reported, every resource of it foreign and none deletable;
// no resource is legacy-name any more; and a reap of it deletes nothing.
// Before lagotto#329 every one of them was legacy-name.
func TestNameOnlyIsNeverLagottos(t *testing.T) {
	east := nameOnly("us-east-1")
	f := Facts{AccountID: acct, AllRegions: true, Regions: []Region{east}, Account: nameOnlyAccount()}
	rep := Classify(f, Options{}, now)
	// Every resource is listed: the three tables, bucket, topic, function,
	// log group, the default group's schedule, the hold, the stack; three
	// roles, two profiles, the authorized role, the policy.
	if len(rep.Resources) != 17 {
		t.Errorf("%d resources, want all 17 listed", len(rep.Resources))
	}
	for _, r := range rep.Resources {
		if r.Ownership != fp.OwnershipForeign || r.Deletable {
			t.Errorf("%s %s: ownership %s, deletable %v; want foreign, never deleted", r.Type, r.Name, r.Ownership, r.Deletable)
		}
		if r.Ownership == fp.OwnershipLegacyName {
			t.Errorf("%s %s is legacy-name", r.Type, r.Name)
		}
	}
	// The region is active (the hold, found by its legacy tag, is activity),
	// so plan it as idle too: drop the hold.
	east.Holds = nil
	f.Regions = []Region{east}
	rep = Classify(f, Options{}, now)
	if east.Active() {
		t.Fatal("the region is active without its hold")
	}
	res, _, calls, err := run(t, rep, rep, fp.ModeReap)
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) != 0 {
		t.Errorf("a reap of a name-only deployment deleted %v", calls)
	}
	for _, a := range res.Actions {
		if a.Outcome == fp.OutcomeDeleted || a.Outcome == fp.OutcomeWouldDelete {
			t.Errorf("%s %s: %s", a.Type, a.Name, a.Outcome)
		}
	}
}

// TestNameOnlyResourceKeepsWhatItDependsOn: a foreign resource stays listed,
// so what it depends on is kept while it stays, as a legacy-name one was. In
// an idle, otherwise tagged region: a poller function with only lagotto's
// name is kept, and so are the tables, topic, log group and role it depends
// on; a poller schedule in the default group (only lagotto's name) is kept,
// and so is the tagged function it fires and all that depends on. The
// tagged bucket, which nothing depends on, still goes.
func TestNameOnlyResourceKeepsWhatItDependsOn(t *testing.T) {
	for _, c := range []struct {
		name, kept, skipped string
		region              func() Region
	}{
		{"name-only function", TypeFunction + " " + deploy.PollerFunctionName, "", func() Region {
			r := deployed("us-east-1")
			r.Function.Tags = nil
			return r
		}},
		{"default-group schedule", TypeSchedule + " " + deploy.PollerScheduleName, TypeFunction + " " + deploy.PollerFunctionName, func() Region {
			r := deployed("us-east-1")
			r.Groups = nil
			r.Schedules = []Schedule{{Group: schedgroup.Default, Name: deploy.PollerScheduleName, State: "ENABLED", TargetARN: r.Function.ARN}}
			return r
		}},
	} {
		rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{c.region()}, Account: account(0)}, Options{}, now)
		res, _, calls, err := run(t, rep, rep, fp.ModeReap)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]fp.Outcome{}
		for _, a := range res.Actions {
			out[a.Type+" "+a.Name] = a.Outcome
		}
		if out[c.kept] != fp.OutcomeKept {
			t.Errorf("%s: %s %s, want kept (foreign)", c.name, c.kept, out[c.kept])
		}
		skipped := []string{TypeTable + " lagotto-watches", TypeTopic + " " + deploy.AlertsTopicName,
			TypeLogGroup + " " + deploy.PollerLogGroupName, TypeRole + " " + runtimeiam.RoleName}
		if c.skipped != "" {
			skipped = append(skipped, c.skipped)
		}
		for _, k := range skipped {
			if out[k] != fp.OutcomeSkipped {
				t.Errorf("%s: %s %s, want skipped (what is kept depends on it)", c.name, k, out[k])
			}
		}
		for _, call := range calls {
			if strings.Contains(call, "table") || strings.Contains(call, "topic") || strings.Contains(call, "loggroup") ||
				strings.Contains(call, "function") || strings.Contains(call, "role "+runtimeiam.RoleName) {
				t.Errorf("%s: deleted %q", c.name, call)
			}
		}
		if indexOf(calls, "us-east-1 bucket us-east-1") < 0 {
			t.Errorf("%s: the tagged bucket nothing depends on was not deleted: %v", c.name, calls)
		}
	}
}

// TestServiceTablesAreNotLagottos is the infra account's census
// (lagotto#329): spore.host's live service has tables named lagotto-watches
// and lagotto-match-history, tagged spore-host:role=service and not
// spore-host:managed-by=lagotto. They are not listed at all (before, as
// legacy-name litter), while what lagotto does have in the region is, and
// their activity still counts: it only keeps what lagotto has.
func TestServiceTablesAreNotLagottos(t *testing.T) {
	svc := map[string]string{tags.Role: tags.RoleService, tags.Component: "lagotto-tables", "spore-host:deployed-by": "hand"}
	r := Region{Region: "us-east-1", Tables: []Table{
		{Item: Item{ARN: TableARN("us-east-1", acct, "lagotto-watches"), Name: "lagotto-watches", Tags: svc}},
		{Item: Item{ARN: TableARN("us-east-1", acct, "lagotto-match-history"), Name: "lagotto-match-history", Tags: with(svc, "lagotto:managed", "cli")}, Records: 40},
	}}
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}}, Options{}, now)
	if len(rep.Resources) != 0 {
		t.Errorf("the service's tables are listed: %+v", rep.Resources)
	}

	// Beside lagotto's own topic, with an active watch in the service's table.
	r.Topic = &Item{ARN: deploy.AlertsTopicARN("us-east-1", acct), Name: deploy.AlertsTopicName, Tags: lt("us-east-1")}
	r.ActiveWatches = 3
	rep = Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}}, Options{}, now)
	if len(rep.Resources) != 1 {
		t.Fatalf("resources %+v, want lagotto's topic alone", rep.Resources)
	}
	if top := rep.Resources[0]; top.Name != deploy.AlertsTopicName || top.Ownership != fp.OwnershipTagged || top.Class != fp.ClassActive {
		t.Errorf("topic: ownership %s, class %s; want tagged, active (the watches count)", top.Ownership, top.Class)
	}
}

// TestTaggedStillLagottos: what lagotto tags is reported as lagotto's and,
// idle, deleted (with the legacy markers beside the tag or not), and an
// authorized role is foreign and never deleted, its profile setup made being
// lagotto's.
func TestTaggedStillLagottos(t *testing.T) {
	a := account(0)
	a.Policy.Tags = lt(managedtagsGlobal) // without lagotto:managed=cli: the footprint does not need it
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{deployed("us-east-1")}, Account: a}, Options{}, now)
	for _, r := range rep.Resources {
		authorized := r.Name == "team-gpu" && r.Type == TypeRole
		switch {
		case authorized && (r.Ownership != fp.OwnershipForeign || r.Deletable):
			t.Errorf("authorized role: ownership %s, deletable %v", r.Ownership, r.Deletable)
		case !authorized && (r.Ownership != fp.OwnershipTagged || !r.Deletable):
			t.Errorf("%s %s: ownership %s, deletable %v (%s); want tagged, deletable", r.Type, r.Name, r.Ownership, r.Deletable, r.Reason)
		}
	}
	_, _, calls, err := run(t, rep, rep, fp.ModeReap)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"us-east-1 table lagotto-watches", "us-east-1 function", "us-east-1 topic", "us-east-1 loggroup",
		"us-east-1 schedule lagotto/" + deploy.PollerScheduleName, "us-east-1 group lagotto", "global role " + runtimeiam.RoleName,
		"global profile team-gpu", "global policy"} {
		if indexOf(calls, want) < 0 {
			t.Errorf("did not delete %q: %v", want, calls)
		}
	}
	if indexOf(calls, "global role team-gpu") >= 0 {
		t.Error("deleted the administrator's authorized role")
	}
}
