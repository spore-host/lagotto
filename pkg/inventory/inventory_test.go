package inventory

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

const acct = "123456789012"

var now = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

// lt are the tags lagotto puts on what it creates.
func lt(scope string) map[string]string {
	return map[string]string{tags.ManagedBy: string(Tool), tags.Scope: scope, tags.Created: "2026-11-01T00:00:00Z", tags.Schema: "1"}
}

func with(t map[string]string, k, v string) map[string]string {
	out := copyTags(t)
	out[k] = v
	return out
}

// deployed is a region with a full lagotto deployment and nothing active.
func deployed(region string) Region {
	t := lt(region)
	return Region{
		Region: region,
		Tables: []Table{
			{Item: Item{ARN: TableARN(region, acct, "lagotto-watches"), Name: "lagotto-watches", Tags: t}},
			{Item: Item{ARN: TableARN(region, acct, "lagotto-match-history"), Name: "lagotto-match-history", Tags: t}, Records: 12},
			{Item: Item{ARN: TableARN(region, acct, "lagotto-scheduled-launches"), Name: "lagotto-scheduled-launches", Tags: t}},
		},
		Bucket:       &Item{ARN: BucketARN("aws", deploy.DefaultBucketName(acct, region)), Name: deploy.DefaultBucketName(acct, region), Tags: with(t, "lagotto:managed", "cli")},
		Topic:        &Item{ARN: deploy.AlertsTopicARN(region, acct), Name: deploy.AlertsTopicName, Tags: t},
		Function:     &Item{ARN: deploy.PollerFunctionARN(region, acct), Name: deploy.PollerFunctionName, Tags: t},
		FunctionRole: runtimeiam.RoleARN("aws", acct),
		LogGroup:     &Item{ARN: deploy.PollerLogGroupARN(region, acct), Name: deploy.PollerLogGroupName, Tags: t},
		Groups:       []Item{{ARN: ScheduleGroupARN(region, acct, schedgroup.Name), Name: schedgroup.Name, Tags: t}},
		Schedules:    []Schedule{{Group: schedgroup.Name, Name: deploy.PollerScheduleName, State: "ENABLED", TargetARN: deploy.PollerFunctionARN(region, acct)}},
	}
}

// tablesOnly is a region with lagotto's tables and nothing else: what the
// #749 account had in six of its eight regions.
func tablesOnly(region string) Region {
	r := deployed(region)
	return Region{Region: region, Tables: r.Tables}
}

func account(attachments int32) Account {
	g := lt(managedtagsGlobal)
	return Account{
		Roles: []Item{
			{ARN: runtimeiam.RoleARN("aws", acct), Name: runtimeiam.RoleName, Tags: g},
			{ARN: runtimeiam.SchedulerInvokeRoleARN("aws", acct), Name: runtimeiam.SchedulerInvokeRoleName, Tags: g},
			{ARN: IAMARN("aws", acct, "role", runtimeiam.InstanceRoleName), Name: runtimeiam.InstanceRoleName, Tags: g},
		},
		InstanceProfiles: []Profile{{Item: Item{ARN: IAMARN("aws", acct, "instance-profile", runtimeiam.InstanceRoleName), Name: runtimeiam.InstanceRoleName, Tags: g},
			Roles: []string{runtimeiam.InstanceRoleName}}},
		AuthorizedRoles:    []Item{{ARN: IAMARN("aws", acct, "role", "team-gpu"), Name: "team-gpu"}},
		AuthorizedProfiles: []Profile{{Item: Item{ARN: IAMARN("aws", acct, "instance-profile", "team-gpu"), Name: "team-gpu", Tags: with(g, "lagotto:managed", "instance-profile")}, Roles: []string{"team-gpu"}}},
		Policy:             &Item{ARN: cliiam.PolicyARN("aws", acct), Name: cliiam.PolicyName, Tags: with(g, "lagotto:managed", "cli")},
		PolicyAttachments:  attachments,
	}
}

const managedtagsGlobal = "global"

func find(t *testing.T, rep *fp.Report, typ, region, name string) fp.Resource {
	t.Helper()
	for _, r := range rep.Resources {
		if r.Type == typ && r.Region == region && r.Name == name {
			return r
		}
	}
	t.Fatalf("no %s %s in %s in the report", typ, name, region)
	return fp.Resource{}
}

func wantClass(t *testing.T, rep *fp.Report, typ, region, name string, want fp.Class) fp.Resource {
	t.Helper()
	r := find(t, rep, typ, region, name)
	if r.Class != want {
		t.Errorf("%s %s (%s): class %s, want %s", typ, name, region, r.Class, want)
	}
	return r
}

// TestClassifyActiveRegion: a region with an active watch is in use
// throughout, and so is what its schedules and poller depend on.
func TestClassifyActiveRegion(t *testing.T) {
	r := deployed("us-east-1")
	r.ActiveWatches = 2
	f := Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}, Account: account(1)}
	rep := Classify(f, Options{}, now)

	for _, name := range []string{"lagotto-watches", "lagotto-match-history", "lagotto-scheduled-launches"} {
		wantClass(t, rep, TypeTable, "us-east-1", name, fp.ClassActive)
	}
	for _, c := range []struct{ typ, name string }{
		{TypeFunction, deploy.PollerFunctionName}, {TypeTopic, deploy.AlertsTopicName},
		{TypeLogGroup, deploy.PollerLogGroupName}, {TypeBucket, deploy.DefaultBucketName(acct, "us-east-1")},
		{TypeSchedule, deploy.PollerScheduleName}, {TypeScheduleGroup, schedgroup.Name},
	} {
		wantClass(t, rep, c.typ, "us-east-1", c.name, fp.ClassActive)
	}
	wantClass(t, rep, TypeRole, Global, runtimeiam.RoleName, fp.ClassActive)
	wantClass(t, rep, TypeRole, Global, runtimeiam.InstanceRoleName, fp.ClassActive)
	wantClass(t, rep, TypeRole, Global, runtimeiam.SchedulerInvokeRoleName, fp.ClassResidue)
}

// TestClassifyPendingLaunchSchedules: a per-launch schedule a record names is
// active (a pending launch), and so is its group; one no record names is
// litter (doctor's orphan, #260), and so is a retry of an unrecorded one. One
// in the default group has only lagotto's name: foreign, never deleted
// (lagotto#329), and a recorded one there is still active and keeps the table
// that records it.
func TestClassifyPendingLaunchSchedules(t *testing.T) {
	r := deployed("us-east-1")
	r.Function, r.LogGroup, r.Schedules = nil, nil, []Schedule{
		{Group: schedgroup.Name, Name: "lagotto-launch-sl-aaaa"},
		{Group: schedgroup.Name, Name: "lagotto-launch-sl-aaaa-r2"},
		{Group: schedgroup.Name, Name: "lagotto-launch-sl-bbbb"},
		{Group: schedgroup.Default, Name: "lagotto-launch-sl-cccc"},
		{Group: schedgroup.Default, Name: "lagotto-launch-sl-dddd"},
	}
	r.RecordedSchedules = []string{"lagotto-launch-sl-aaaa", "lagotto-launch-sl-dddd"}
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}}, Options{}, now)

	wantClass(t, rep, TypeSchedule, "us-east-1", "lagotto-launch-sl-aaaa", fp.ClassActive)
	wantClass(t, rep, TypeSchedule, "us-east-1", "lagotto-launch-sl-aaaa-r2", fp.ClassActive)
	orphan := wantClass(t, rep, TypeSchedule, "us-east-1", "lagotto-launch-sl-bbbb", fp.ClassLitter)
	if !orphan.Deletable || orphan.Ownership != fp.OwnershipTagged {
		t.Errorf("orphan schedule in lagotto's group: deletable %v (%s), ownership %s; want a deletable tagged one", orphan.Deletable, orphan.Reason, orphan.Ownership)
	}
	legacy := wantClass(t, rep, TypeSchedule, "us-east-1", "lagotto-launch-sl-cccc", fp.ClassLitter)
	if legacy.Ownership != fp.OwnershipForeign || legacy.Deletable || len(legacy.Tags) != 0 {
		t.Errorf("schedule in the default group: ownership %s, deletable %v, tags %v; want foreign, never deleted, no tags", legacy.Ownership, legacy.Deletable, legacy.Tags)
	}
	pending := wantClass(t, rep, TypeSchedule, "us-east-1", "lagotto-launch-sl-dddd", fp.ClassActive)
	if pending.Ownership != fp.OwnershipForeign || pending.Deletable ||
		!strings.Contains(strings.Join(pending.DependsOn, " "), TableARN("us-east-1", acct, "lagotto-scheduled-launches")) {
		t.Errorf("recorded schedule in the default group: ownership %s, deletable %v, depends on %v; want foreign, kept, on the scheduled table",
			pending.Ownership, pending.Deletable, pending.DependsOn)
	}
	wantClass(t, rep, TypeScheduleGroup, "us-east-1", schedgroup.Name, fp.ClassActive)
	// The plan keeps the table the default group's pending schedule depends on.
	_, kept, err := PlanTeardown(rep, rep, Options{})
	if err != nil {
		t.Fatal(err)
	}
	keeps := false
	for _, k := range kept {
		keeps = keeps || k.Resource.Name == "lagotto-scheduled-launches"
	}
	if !keeps {
		t.Errorf("the scheduled table a pending default-group schedule depends on is not kept: %v", kept)
	}
}

// TestClassifyIdleAccount: with every region read and nothing active,
// everything is removable: the invoke role and an orphaned log group are
// residue, the rest litter, and every tagged resource is deletable.
func TestClassifyIdleAccount(t *testing.T) {
	east := deployed("us-east-1")
	west := tablesOnly("us-west-2")
	west.LogGroup = &Item{ARN: deploy.PollerLogGroupARN("us-west-2", acct), Name: deploy.PollerLogGroupName, Tags: lt("us-west-2")}
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{east, west}, Account: account(0)}, Options{}, now)

	wantClass(t, rep, TypeLogGroup, "us-west-2", deploy.PollerLogGroupName, fp.ClassResidue)
	wantClass(t, rep, TypeLogGroup, "us-east-1", deploy.PollerLogGroupName, fp.ClassLitter)
	wantClass(t, rep, TypeRole, Global, runtimeiam.SchedulerInvokeRoleName, fp.ClassResidue)
	wantClass(t, rep, TypeRole, Global, runtimeiam.RoleName, fp.ClassLitter)
	for _, r := range rep.Resources {
		if r.Class == fp.ClassActive {
			t.Errorf("%s %s (%s) is active in an idle account", r.Type, r.Name, r.Region)
		}
		if r.Ownership == fp.OwnershipTagged && !r.Deletable {
			t.Errorf("%s %s (%s) is tagged but not deletable: %s", r.Type, r.Name, r.Region, r.Reason)
		}
	}
	if len(rep.Warnings) != 0 {
		t.Errorf("warnings %v", rep.Warnings)
	}
}

// TestClassifyCLIUserPolicy: lagotto-cli-user is litter only when nothing is
// attached to it (an owner decision, spore-host/spore-host#752).
func TestClassifyCLIUserPolicy(t *testing.T) {
	for _, c := range []struct {
		attachments int32
		want        fp.Class
	}{{0, fp.ClassLitter}, {1, fp.ClassActive}, {7, fp.ClassActive}} {
		rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{tablesOnly("us-east-1")}, Account: account(c.attachments)}, Options{}, now)
		wantClass(t, rep, TypePolicy, Global, cliiam.PolicyName, c.want)
	}
}

// TestClassifyOrphanTablesAllRegions is the real-account case (#749): tables
// in a region with no poller are litter even while another region is active,
// and the active region's are not.
func TestClassifyOrphanTablesAllRegions(t *testing.T) {
	east := deployed("us-east-1")
	east.ArmedLaunches = 1
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{east, tablesOnly("eu-west-1"), tablesOnly("ap-south-1")}, Account: account(2)}, Options{}, now)
	for _, region := range []string{"eu-west-1", "ap-south-1"} {
		for _, name := range []string{"lagotto-watches", "lagotto-match-history", "lagotto-scheduled-launches"} {
			r := wantClass(t, rep, TypeTable, region, name, fp.ClassLitter)
			if !r.Deletable {
				t.Errorf("orphan table %s in %s not deletable: %s", name, region, r.Reason)
			}
		}
	}
	wantClass(t, rep, TypeTable, "us-east-1", "lagotto-watches", fp.ClassActive)
}

// TestClassifyOneRegionGlobalsActive: from one region, the account-wide
// resources cannot be classified, so they are active, with a warning.
func TestClassifyOneRegionGlobalsActive(t *testing.T) {
	rep := Classify(Facts{AccountID: acct, Regions: []Region{tablesOnly("us-east-1")}, Account: account(0)}, Options{}, now)
	for _, name := range runtimeiam.LagottoRoles {
		wantClass(t, rep, TypeRole, Global, name, fp.ClassActive)
	}
	wantClass(t, rep, TypeInstanceProfile, Global, runtimeiam.InstanceRoleName, fp.ClassActive)
	if len(rep.Warnings) != 1 || !strings.Contains(rep.Warnings[0], "--all-regions") {
		t.Errorf("warnings %v, want one naming --all-regions", rep.Warnings)
	}
}

// TestClassifyUnknownActivity: a region whose activity could not be read is
// treated as active.
func TestClassifyUnknownActivity(t *testing.T) {
	r := tablesOnly("us-east-1")
	r.ActivityUnknown = true
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}}, Options{}, now)
	wantClass(t, rep, TypeTable, "us-east-1", "lagotto-watches", fp.ClassActive)
}

// TestClassifyOwnershipAndGuard: a table with only lagotto's name (and the
// legacy lagotto:managed tag) is foreign, as is an authorized role, and
// neither is deletable (lagotto#329); nor is anything tagged role=service
// (spore.host's own live service) or permanent.
func TestClassifyOwnershipAndGuard(t *testing.T) {
	r := tablesOnly("us-east-1")
	r.Tables[0].Tags = map[string]string{"lagotto:managed": "cli"}
	r.Tables[1].Tags = with(r.Tables[1].Tags, tags.Role, tags.RoleService)
	r.Tables[2].Tags = with(r.Tables[2].Tags, tags.Permanent, tags.PermanentTrue)
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}, Account: account(0)}, Options{}, now)

	legacy := find(t, rep, TypeTable, "us-east-1", "lagotto-watches")
	if legacy.Ownership != fp.OwnershipForeign || legacy.Deletable {
		t.Errorf("untagged table: ownership %s, deletable %v", legacy.Ownership, legacy.Deletable)
	}
	// Both lagotto's tag and the service's: a claim of two owners, listed,
	// and never lagotto's.
	svc := find(t, rep, TypeTable, "us-east-1", "lagotto-match-history")
	if svc.Ownership != fp.OwnershipForeign || svc.Deletable {
		t.Errorf("role=service table: ownership %s, deletable %v (%s)", svc.Ownership, svc.Deletable, svc.Reason)
	}
	perm := wantClass(t, rep, TypeTable, "us-east-1", "lagotto-scheduled-launches", fp.ClassPermanent)
	if perm.Deletable {
		t.Error("permanent table is deletable")
	}
	foreign := find(t, rep, TypeRole, Global, "team-gpu")
	if foreign.Ownership != fp.OwnershipForeign || foreign.Deletable {
		t.Errorf("authorized role: ownership %s, deletable %v", foreign.Ownership, foreign.Deletable)
	}
	if p := find(t, rep, TypeInstanceProfile, Global, "team-gpu"); !p.Deletable {
		t.Errorf("setup's profile for an authorized role is not deletable: %s", p.Reason)
	}
}

// TestPlanOrder: the plan deletes dependents first: profiles before their
// role, a schedule before its group, the invoke role and the poller, the
// poller before its role, topic and tables, and every log group last.
func TestPlanOrder(t *testing.T) {
	west := tablesOnly("us-west-2")
	west.LogGroup = &Item{ARN: deploy.PollerLogGroupARN("us-west-2", acct), Name: deploy.PollerLogGroupName, Tags: lt("us-west-2")}
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{deployed("us-east-1"), west}, Account: account(0)}, Options{}, now)
	plan, err := fp.NewPlan(Tool, Patterns(Options{}), rep.Resources)
	if err != nil {
		t.Fatal(err)
	}
	pos := map[string]int{}
	for i, s := range plan.Steps {
		pos[s.Resource.ARN] = i
	}
	before := func(a, b string) {
		t.Helper()
		pa, oka := pos[a]
		pb, okb := pos[b]
		if !oka || !okb {
			t.Fatalf("missing from the plan: %s (%v) or %s (%v)", a, oka, b, okb)
		}
		if pa >= pb {
			t.Errorf("%s (step %d) is not before %s (step %d)", a, pa, b, pb)
		}
	}
	fn := deploy.PollerFunctionARN("us-east-1", acct)
	sched := ScheduleARN("us-east-1", acct, schedgroup.Name, deploy.PollerScheduleName)
	before(IAMARN("aws", acct, "instance-profile", runtimeiam.InstanceRoleName), IAMARN("aws", acct, "role", runtimeiam.InstanceRoleName))
	before(IAMARN("aws", acct, "instance-profile", "team-gpu"), IAMARN("aws", acct, "role", "team-gpu"))
	before(sched, ScheduleGroupARN("us-east-1", acct, schedgroup.Name))
	before(sched, runtimeiam.SchedulerInvokeRoleARN("aws", acct))
	before(sched, fn)
	before(fn, runtimeiam.RoleARN("aws", acct))
	before(fn, deploy.AlertsTopicARN("us-east-1", acct))
	before(fn, TableARN("us-east-1", acct, "lagotto-scheduled-launches"))
	// Both log groups come after every other step.
	n := len(plan.Steps)
	for _, lg := range []string{deploy.PollerLogGroupARN("us-east-1", acct), deploy.PollerLogGroupARN("us-west-2", acct)} {
		if pos[lg] < n-2 {
			t.Errorf("log group %s is step %d of %d, want one of the last two", lg, pos[lg], n)
		}
	}
}

// TestReportJSONRoundTrip: the report is the shared schema and survives
// footprint.Decode unchanged.
func TestReportJSONRoundTrip(t *testing.T) {
	r := deployed("us-east-1")
	r.ActiveWatches = 1
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r, tablesOnly("us-west-2")}, Account: account(0),
		Warnings: []string{"eu-west-1: could not read the schedules: denied"}}, Options{}, now)
	b, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	got, err := fp.Decode(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("Decode: %v\n%s", err, b)
	}
	b2, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, b2) {
		t.Errorf("round trip changed the report:\n%s\n%s", b, b2)
	}
	if got.Schema != fp.SchemaVersion || got.Tool != Tool || got.Account != acct || !got.GeneratedAt.Equal(now) || len(got.Resources) != len(rep.Resources) {
		t.Errorf("header %+v", got)
	}
	var raw map[string]any
	_ = json.Unmarshal(b, &raw)
	for _, k := range []string{"schema", "tool", "account", "generated_at", "resources", "warnings"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("JSON lacks %q", k)
		}
	}
}

func TestLaunchScheduleRecorded(t *testing.T) {
	rec := []string{"lagotto-launch-sl-0a1b", ""}
	for name, want := range map[string]bool{
		"lagotto-launch-sl-0a1b":     true,
		"lagotto-launch-sl-0a1b-r1":  true,
		"lagotto-launch-sl-0a1b-r12": true,
		"lagotto-launch-sl-0a1b-rx":  false,
		"lagotto-launch-sl-0a1b-r":   false,
		"lagotto-launch-sl-0a1b9":    false,
		"lagotto-launch-sl-ffff":     false,
	} {
		if got := LaunchScheduleRecorded(name, rec); got != want {
			t.Errorf("LaunchScheduleRecorded(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestClassifyRestOfRegion: a teardown job's schedule is active and keeps
// its group; the schedule of a poller that is gone, and an unknown lagotto-*
// schedule, are litter and depend on their target; running jobs are active;
// the legacy stack is reported, never deleted.
func TestClassifyRestOfRegion(t *testing.T) {
	reg := "us-east-1"
	r := Region{
		Region: reg,
		Groups: []Item{{ARN: ScheduleGroupARN(reg, acct, runtimeiam.TeardownScheduleGroup), Name: runtimeiam.TeardownScheduleGroup, Tags: lt(reg)}},
		Schedules: []Schedule{
			{Group: runtimeiam.TeardownScheduleGroup, Name: "lagotto-teardown-job"},
			{Group: schedgroup.Name, Name: deploy.PollerScheduleName},
			{Group: schedgroup.Name, Name: "lagotto-something", TargetARN: "arn:aws:lambda:us-east-1:" + acct + ":function:other"},
		},
		Jobs:  []Item{{ARN: "arn:job", Name: "lagotto-job", Tags: map[string]string{"lagotto:managed": "true"}}},
		Stack: &Item{ARN: "arn:stack", Name: "lagotto"},
	}
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}}, Options{}, now)
	wantClass(t, rep, TypeSchedule, reg, "lagotto-teardown-job", fp.ClassActive)
	wantClass(t, rep, TypeScheduleGroup, reg, runtimeiam.TeardownScheduleGroup, fp.ClassActive)
	wantClass(t, rep, TypeSchedule, reg, deploy.PollerScheduleName, fp.ClassLitter)
	other := wantClass(t, rep, TypeSchedule, reg, "lagotto-something", fp.ClassLitter)
	if !strings.Contains(strings.Join(other.DependsOn, " "), "function:other") {
		t.Errorf("schedule does not depend on its target: %v", other.DependsOn)
	}
	if j := wantClass(t, rep, TypeTrainingJob, reg, "lagotto-job", fp.ClassActive); j.Deletable {
		t.Error("a training job is deletable")
	}
	if st := find(t, rep, TypeStack, reg, "lagotto"); st.Ownership != fp.OwnershipForeign || st.Deletable {
		t.Errorf("legacy stack: %s, deletable %v", st.Ownership, st.Deletable)
	}
	// Found by the legacy lagotto:managed=true alone: activity, not ownership.
	if j := find(t, rep, TypeTrainingJob, reg, "lagotto-job"); j.Ownership != fp.OwnershipForeign {
		t.Errorf("a training job with only lagotto:managed=true: ownership %s, want foreign", j.Ownership)
	}
}

// TestClassifyAuthorizedProfileClaimedByAnotherTool: a profile for an
// authorized role that another tool claims (lagotto#341, lagotto#419) is
// foreign, so nothing lagotto plans deletes it.
func TestClassifyAuthorizedProfileClaimedByAnotherTool(t *testing.T) {
	a := account(0)
	// lagotto#419: managed-by=lagotto beside spawn's legacy pair is
	// lagotto's (libs#87); with no managed-by, spawn's pair claims it.
	a.AuthorizedProfiles = append(a.AuthorizedProfiles, Profile{
		Item: Item{ARN: IAMARN("aws", acct, "instance-profile", "aws-realign-gpu-instance"), Name: "aws-realign-gpu-instance",
			Tags: with(with(with(lt(managedtagsGlobal), "lagotto:managed", "instance-profile"), "spawn:managed", "true"), "spawn:created-by", "spawn")},
		Roles: []string{"aws-realign-gpu-instance"},
	}, Profile{
		Item: Item{ARN: IAMARN("aws", acct, "instance-profile", "spawns-gpu"), Name: "spawns-gpu",
			Tags: map[string]string{"lagotto:managed": "instance-profile", "spawn:managed": "true", "spawn:created-by": "spawn"}},
		Roles: []string{"spawns-gpu"},
	})
	rep := Classify(Facts{AccountID: acct, AllRegions: true, Account: a}, Options{}, now)
	if r := find(t, rep, TypeInstanceProfile, Global, "aws-realign-gpu-instance"); r.Ownership != fp.OwnershipTagged {
		t.Errorf("lagotto's profile beside spawn's legacy pair: ownership %s", r.Ownership)
	}
	if r := find(t, rep, TypeInstanceProfile, Global, "spawns-gpu"); r.Ownership != fp.OwnershipForeign || r.Deletable {
		t.Errorf("claimed profile: ownership %s deletable %v", r.Ownership, r.Deletable)
	}
	if r := find(t, rep, TypeInstanceProfile, Global, "team-gpu"); r.Ownership != fp.OwnershipTagged {
		t.Errorf("setup's own profile: ownership %s", r.Ownership)
	}
}

// TestStackRegionIsKeptWhole (lagotto#348 reviews): a region a
// CloudFormation stack owns (any of lagotto's resources there tagged
// aws:cloudformation:stack-name by a stack not found gone, deploy.OwningStack)
// is kept whole, not only what the stack owns: its tables, bucket, log group
// and schedule too, which the stack's poller uses, and so are the
// account-wide poller and invoke roles it runs as, while any such region is
// left. None of it is planned: libs' executor re-judges with
// footprint.Deletable, which does not know the rule. A lagotto-deployed
// region beside it is judged as ever. The tag is stale, and the normal rules
// apply, when a read of the stack it names, of whatever name, found it gone.
func TestStackRegionIsKeptWhole(t *testing.T) {
	const region, other = "us-east-1", "eu-west-1"
	id := func(stack string) string {
		return "arn:aws:cloudformation:" + region + ":" + acct + ":stack/" + stack + "/1"
	}
	tag := func(it *Item, stack string) {
		it.Tags = with(it.Tags, StackNameTag, stack)
		it.Tags[StackIDTag] = id(stack)
	}
	stackTagged := func(r *Region, stack string) {
		for _, it := range []*Item{r.Function, r.Topic} {
			tag(it, stack)
		}
		// The template's schedule: in the default group, so untagged.
		r.Groups = nil
		r.Schedules = []Schedule{{Group: schedgroup.Default, Name: deploy.PollerScheduleName, State: "ENABLED", TargetARN: r.Function.ARN}}
	}
	facts := func(r Region) Facts {
		return Facts{AccountID: acct, AllRegions: true, Regions: []Region{r, deployed(other)}, Account: account(0)}
	}
	pollerRoles := map[string]bool{runtimeiam.RoleName: true, runtimeiam.SchedulerInvokeRoleName: true}
	planned := func(t *testing.T, rep *fp.Report) (map[string]bool, map[string]string) {
		t.Helper()
		plan, kept, err := PlanTeardown(rep, rep, Options{})
		if err != nil {
			t.Fatal(err)
		}
		p, k := map[string]bool{}, map[string]string{}
		for _, st := range plan.Steps {
			p[st.Resource.ARN] = true
		}
		for _, kk := range kept {
			k[kk.Resource.ARN] = kk.Reason
		}
		return p, k
	}
	for _, tc := range []struct {
		name  string
		set   func(r *Region)
		stack string // "" when the region is not the stack's
	}{
		{"the stack is there", func(r *Region) {
			stackTagged(r, "lagotto")
			r.Stack = &Item{ARN: id("lagotto"), Name: "lagotto"}
			r.Stacks = deploy.StackStates{id("lagotto"): true}
		}, "lagotto"},
		{"a stack of another name is there", func(r *Region) {
			stackTagged(r, "lagotto-prod")
			r.Stacks = deploy.StackStates{id("lagotto-prod"): true}
		}, "lagotto-prod"},
		{"the stack could not be read", func(r *Region) { stackTagged(r, "lagotto-prod") }, "lagotto-prod"},
		{"only a table the stack's, the poller lagotto's own", func(r *Region) {
			tag(&r.Tables[0].Item, "lagotto-prod")
			r.Stacks = deploy.StackStates{id("lagotto-prod"): true}
		}, "lagotto-prod"},
		{"the stack is gone (its resources retained): a stale tag", func(r *Region) {
			stackTagged(r, "lagotto")
			r.Stacks = deploy.StackStates{id("lagotto"): false}
		}, ""},
		{"a stack of another name is gone: a stale tag", func(r *Region) {
			stackTagged(r, "lagotto-prod")
			tag(&r.Tables[0].Item, "lagotto-prod")
			r.Stacks = deploy.StackStates{id("lagotto-prod"): false}
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := deployed(region)
			tc.set(&r)
			rep := Classify(facts(r), Options{}, now)
			p, k := planned(t, rep)
			n := 0
			for _, res := range rep.Resources {
				switch {
				case res.Region == region && tc.stack != "":
					n++
					if res.Deletable || res.Reason != StackRegionReason(tc.stack) || p[res.ARN] || k[res.ARN] != StackRegionReason(tc.stack) {
						t.Errorf("%s %s: deletable=%t reason=%q planned=%t kept=%q; want the whole region kept", res.Type, res.Name, res.Deletable, res.Reason, p[res.ARN], k[res.ARN])
					}
				case res.Region == Global && res.Type == TypeRole && pollerRoles[res.Name] && tc.stack != "":
					n++
					if want := StackRolesReason(tc.stack, region); res.Deletable || res.Reason != want || p[res.ARN] {
						t.Errorf("%s: deletable=%t reason=%q planned=%t; want kept: %q", res.Name, res.Deletable, res.Reason, p[res.ARN], want)
					}
				case IsStackKept(res):
					t.Errorf("%s %s in %s taken for the stack's: %q", res.Type, res.Name, res.Region, res.Reason)
				}
			}
			if tc.stack != "" && n < 10 {
				t.Errorf("only %d resources checked", n)
			}
			// The lagotto-deployed region beside it is planned as ever.
			if tb := find(t, rep, TypeTable, other, "lagotto-watches"); !p[tb.ARN] {
				t.Errorf("%s's table was not planned: %+v", other, tb)
			}
			// A stale tag: the region is planned as ever.
			if tc.stack == "" && (!p[r.Function.ARN] || !p[r.Tables[0].ARN]) {
				t.Errorf("a stale tag kept the region out of the plan (%q, %q)", k[r.Function.ARN], k[r.Tables[0].ARN])
			}
			// The verdicts, not only the plan: footprint.Deletable refuses
			// what a stack's tags name unless StackReleased says the stack
			// let it go (libs#100), and the executor re-judges every step.
			// A gone stack's tags change neither; a live or unread one's
			// release nothing.
			base := r
			untagStacks(&base)
			want, got := verdicts(t, Classify(facts(base), Options{}, now)), verdicts(t, rep)
			for _, res := range rep.Resources {
				if res.Region != region {
					continue
				}
				_, _, tagged := fp.TaggedStack(res)
				switch {
				case tc.stack != "" && res.StackReleased != "":
					t.Errorf("%s %s: released %q by a stack that is not gone", res.Type, res.Name, res.StackReleased)
				case tc.stack == "" && tagged && res.StackReleased == "":
					t.Errorf("%s %s: its stack is gone, but it is not released", res.Type, res.Name)
				case tc.stack == "" && got[res.ARN] != want[res.ARN]:
					t.Errorf("%s %s: a stale tag changed its verdict: %+v, untagged %+v", res.Type, res.Name, got[res.ARN], want[res.ARN])
				}
			}
			if tc.stack == "" {
				if v := got[r.Function.ARN]; !v.deletable {
					t.Errorf("a stale tag: the function is not deletable: %+v", v)
				}
				if v := got[r.Tables[0].ARN]; !v.deletable {
					t.Errorf("a stale tag: the table is not deletable: %+v", v)
				}
			}
		})
	}

	// A plan file (`lagotto teardown --plan`): the live footprint is the
	// judge where it has the resource; without one, the file's own tags, or
	// its own verdict (the schedule has no tags).
	withStack := deployed(region)
	stackTagged(&withStack, "lagotto")
	withStack.Stack = &Item{ARN: id("lagotto"), Name: "lagotto"}
	withStack.Stacks = deploy.StackStates{id("lagotto"): true}
	file := Classify(facts(withStack), Options{}, now)
	plan, _, err := PlanTeardown(file, nil, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range plan.Steps {
		if st.Resource.Region == region || pollerRoles[st.Resource.Name] {
			t.Errorf("a plan file alone plans %s %s", st.Resource.Type, st.Resource.Name)
		}
	}
	migrated := deployed(region)
	stackTagged(&migrated, "lagotto")
	migrated.Stacks = deploy.StackStates{id("lagotto"): false}
	plan, _, err = PlanTeardown(file, Classify(facts(migrated), Options{}, now), Options{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]fp.Resource{}
	for _, st := range plan.Steps {
		seen[st.Resource.ARN] = st.Resource
	}
	for _, arn := range []string{migrated.Function.ARN, migrated.Tables[0].ARN} {
		st, ok := seen[arn]
		if !ok {
			t.Errorf("a plan file made before the stack was deleted: the live footprint did not judge it: %v", seen)
			continue
		}
		// The file's resource carries no release (the stack was there when
		// it was made): the executor judges the step as planned, so the
		// plan takes the release from the live footprint.
		_, _, tagged := fp.TaggedStack(st)
		if ok, why := fp.Deletable(st, Tool, Patterns(Options{})); (tagged && st.StackReleased != id("lagotto")) || !ok {
			t.Errorf("%s as planned: released %q, deletable %t (%s)", arn, st.StackReleased, ok, why)
		}
	}
}

// TestStackOwnedAccountWideResource (lagotto#348 reviews): an account-wide
// resource an older stack made is judged by its stack, read by the
// stack-id tag in the stack's own region (Account.Stacks), whether or not
// that region was read: gone, the tag is stale; there, or unread, it is the
// stack's.
func TestStackOwnedAccountWideResource(t *testing.T) {
	const id = "arn:aws:cloudformation:us-west-2:" + acct + ":stack/lagotto/1"
	a := account(0)
	a.Roles[2].Tags = with(a.Roles[2].Tags, StackNameTag, "lagotto")
	a.Roles[2].Tags[StackIDTag] = id
	for _, tc := range []struct {
		name   string
		stacks map[string]bool
		owned  bool
	}{
		{"the stack is gone", map[string]bool{id: false}, false},
		{"the stack is there", map[string]bool{id: true}, true},
		{"the stack could not be read", nil, true},
	} {
		a.Stacks = tc.stacks
		// Only eu-west-1 is read: the stack's region, us-west-2, is not.
		rep := Classify(Facts{AccountID: acct, AllRegions: true, Regions: []Region{tablesOnly("eu-west-1")}, Account: a}, Options{}, now)
		got := find(t, rep, TypeRole, Global, runtimeiam.InstanceRoleName)
		if owned := got.Reason == StackOwnedReason("lagotto") && !got.Deletable; owned != tc.owned {
			t.Errorf("%s: deletable=%t reason=%q, want owned=%t", tc.name, got.Deletable, got.Reason, tc.owned)
		}
		// Not owned is deletable, not merely not the stack's: the guard
		// (libs#100) refuses it unless it is released (StackReleased).
		if !tc.owned && (!got.Deletable || got.StackReleased != id) {
			t.Errorf("%s: deletable=%t reason=%q released=%q; want deletable, released by %s", tc.name, got.Deletable, got.Reason, got.StackReleased, id)
		}
		if tc.owned && got.StackReleased != "" {
			t.Errorf("%s: released %q", tc.name, got.StackReleased)
		}
		v := verdicts(t, rep)[got.ARN]
		if v.deletable == tc.owned || (tc.owned && v.outcome != "") || (!tc.owned && v.outcome != fp.OutcomeWouldDelete) {
			t.Errorf("%s: %+v", tc.name, v)
		}
	}
}

// verdict is what the guard and the executor make of a resource: its
// footprint verdict, and its step's outcome in a report-mode run of
// PlanTeardown's plan ("" when the plan keeps it out).
type verdict struct {
	deletable bool
	reason    string
	outcome   fp.Outcome
}

// verdicts plans rep's teardown against itself and runs it in report mode,
// as the poller's and the account-wide teardowns do.
func verdicts(t *testing.T, rep *fp.Report) map[string]verdict {
	t.Helper()
	plan, _, err := PlanTeardown(rep, rep, Options{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := fp.Execute(context.Background(), plan, fp.ModeReport, NewDeleter(rep, Deleters{}), nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]verdict{}
	for _, r := range rep.Resources {
		out[r.ARN] = verdict{deletable: r.Deletable, reason: r.Reason}
	}
	for _, a := range res.Actions {
		v := out[a.ARN]
		v.outcome = a.Outcome
		out[a.ARN] = v
	}
	return out
}

// untagStacks removes the CloudFormation stack tags from everything in r,
// and the stack reads.
func untagStacks(r *Region) {
	untag := func(it *Item) {
		t := copyTags(it.Tags)
		delete(t, StackNameTag)
		delete(t, StackIDTag)
		it.Tags = t
	}
	r.Tables = append([]Table(nil), r.Tables...)
	for i := range r.Tables {
		untag(&r.Tables[i].Item)
	}
	for _, p := range []**Item{&r.Bucket, &r.Topic, &r.Function, &r.LogGroup} {
		if *p != nil {
			it := **p
			untag(&it)
			*p = &it
		}
	}
	for _, list := range []*[]Item{&r.Groups, &r.Holds, &r.Jobs} {
		*list = append([]Item(nil), *list...)
		for i := range *list {
			untag(&(*list)[i])
		}
	}
	r.Stack, r.Stacks = nil, nil
}

// TestStackGoneReleasesWhatItTagged (libs#100): a region lagotto deployed
// whose every resource a CloudFormation stack also tags, as `lagotto deploy
// --migrate-from-cloudformation` leaves one (the stack deleted, its
// resources retained, its tags on them for good), and an account-wide role
// the stack made too. Gone, the stack releases all of it (StackReleased, by
// the key its tags are read by), and the plan deletes everything, exactly as
// for the region untagged. There, or unread, the stack holds the whole region
// and the poller's roles, and releases nothing.
func TestStackGoneReleasesWhatItTagged(t *testing.T) {
	const region = "us-east-1"
	stackID := "arn:aws:cloudformation:" + region + ":" + acct + ":stack/lagotto/1"
	facts := func(states deploy.StackStates) Facts {
		r := deployed(region)
		tag := func(it *Item) {
			it.Tags = with(it.Tags, StackNameTag, "lagotto")
			it.Tags[StackIDTag] = stackID
		}
		for i := range r.Tables {
			tag(&r.Tables[i].Item)
		}
		for _, it := range []*Item{r.Bucket, r.Topic, r.Function, r.LogGroup, &r.Groups[0]} {
			tag(it)
		}
		r.Stacks = states
		a := account(0)
		tag(&a.Roles[0]) // the poller role
		a.Stacks = states
		return Facts{AccountID: acct, AllRegions: true, Regions: []Region{r}, Account: a}
	}
	untagged := facts(nil)
	untagStacks(&untagged.Regions[0])
	untagged.Account = account(0)
	want := verdicts(t, Classify(untagged, Options{}, now))

	for _, tc := range []struct {
		name   string
		states deploy.StackStates
		held   bool
	}{
		{"gone", deploy.StackStates{stackID: false}, false},
		{"there", deploy.StackStates{stackID: true}, true},
		{"could not be read", nil, true},
		{"only another stack read, gone", deploy.StackStates{"arn:aws:cloudformation:" + region + ":" + acct + ":stack/lagotto/2": false}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep := Classify(facts(tc.states), Options{}, now)
			got := verdicts(t, rep)
			n := 0
			for _, res := range rep.Resources {
				if _, _, tagged := fp.TaggedStack(res); !tagged {
					continue
				}
				n++
				v := got[res.ARN]
				switch {
				case tc.held && (res.StackReleased != "" || v.deletable || v.outcome != ""):
					t.Errorf("%s %s: released %q, %+v; want held by the stack", res.Type, res.Name, res.StackReleased, v)
				case !tc.held && res.StackReleased != stackID:
					t.Errorf("%s %s: released %q, want %s", res.Type, res.Name, res.StackReleased, stackID)
				case !tc.held && v != want[res.ARN]:
					t.Errorf("%s %s: %+v; untagged %+v", res.Type, res.Name, v, want[res.ARN])
				case !tc.held && (!v.deletable || v.outcome != fp.OutcomeWouldDelete):
					t.Errorf("%s %s: %+v; want deletable, would-delete", res.Type, res.Name, v)
				}
			}
			if n < 9 {
				t.Errorf("only %d stack-tagged resources", n)
			}
			// The schedule takes no tags (it carries its group's): it goes
			// with its region.
			s := find(t, rep, TypeSchedule, region, deploy.PollerScheduleName)
			if v := got[s.ARN]; tc.held == (v.outcome == fp.OutcomeWouldDelete) {
				t.Errorf("the schedule: %+v", v)
			}
			// The JSON carries the release, and decodes with it.
			var buf bytes.Buffer
			if err := json.NewEncoder(&buf).Encode(rep); err != nil {
				t.Fatal(err)
			}
			back, err := fp.Decode(&buf)
			if err != nil {
				t.Fatal(err)
			}
			if fn := find(t, back, TypeFunction, region, deploy.PollerFunctionName); (fn.StackReleased == stackID) == tc.held {
				t.Errorf("decoded: released %q", fn.StackReleased)
			}
		})
	}
}

// TestIsStackKeptTheGuardsReason: what the delete guard holds for a stack
// (footprint.StackReason) is stack-kept like lagotto's own reasons, so no
// teardown plans it; any other refusal is not.
func TestIsStackKeptTheGuardsReason(t *testing.T) {
	for _, tc := range []struct {
		why  string
		want bool
	}{
		{fp.StackReason("lagotto-prod"), true},
		{StackOwnedReason("lagotto-prod"), true},
		{StackRegionReason("lagotto-prod"), true},
		{StackRolesReason("lagotto-prod", "us-east-1"), true},
		{fp.ReasonInUse, false},
		{"not tagged spore-host:managed-by=lagotto", false},
	} {
		if got := IsStackKept(fp.Resource{Reason: tc.why}); got != tc.want {
			t.Errorf("%q: %t, want %t", tc.why, got, tc.want)
		}
	}
	if IsStackKept(fp.Resource{Deletable: true, Reason: fp.StackReason("x")}) {
		t.Error("a deletable resource is never stack-kept")
	}
}
