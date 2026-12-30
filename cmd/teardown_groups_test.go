package cmd

// `lagotto teardown --iam-roles` and each region's lagotto-teardown schedule
// group (lagotto#382), end to end: the command, the real account-wide
// teardown (idle.TearDownAccountWide) and the real footprint classification,
// over an in-memory account (inventorytest), the recording deleters and a
// fake EventBridge Scheduler for the wait.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/smithy-go"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

// fakeGroupWait is each region's GetScheduleGroup for the wait: states are
// its answers in turn, the last one repeated ("" or none: gone); err fails
// every read there.
type fakeGroupWait struct {
	mu     sync.Mutex
	states map[string][]string
	err    map[string]error
	reads  map[string]int
}

type fakeGroupWaitRegion struct {
	f      *fakeGroupWait
	region string
}

func (r fakeGroupWaitRegion) GetScheduleGroup(_ context.Context, in *scheduler.GetScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleGroupOutput, error) {
	f := r.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reads == nil {
		f.reads = map[string]int{}
	}
	f.reads[r.region]++
	if err := f.err[r.region]; err != nil {
		return nil, err
	}
	state := ""
	if s := f.states[r.region]; len(s) > 0 {
		state = s[min(f.reads[r.region], len(s))-1]
	}
	if state == "" {
		return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("Schedule group " + aws.ToString(in.Name) + " does not exist.")}
	}
	return &scheduler.GetScheduleGroupOutput{Name: in.Name, State: schedulertypes.ScheduleGroupState(state)}, nil
}

func (f *fakeGroupWait) read(region string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[region]
}

// stubGroupWait answers the wait from f, with no pauses.
func stubGroupWait(t *testing.T, f *fakeGroupWait) {
	t.Helper()
	oldAPI, oldSleep := newScheduleGroupAPI, scheduleGroupSleep
	newScheduleGroupAPI = func(_ aws.Config, region string) schedgroup.GroupAPI { return fakeGroupWaitRegion{f, region} }
	scheduleGroupSleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { newScheduleGroupAPI, scheduleGroupSleep = oldAPI, oldSleep })
}

var errSchedDenied = &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not authorized"}

// teardownGroup is region's lagotto-teardown group, with tags.
func teardownGroup(region string, tg map[string]string) inventory.Item {
	return inventory.Item{ARN: inventory.ScheduleGroupARN(region, fpAcct, runtimeiam.TeardownScheduleGroup),
		Name: runtimeiam.TeardownScheduleGroup, Tags: tg}
}

// pollersGone is an account whose pollers have removed their regions and
// whose jobs have run: lagotto's account-wide IAM, and an empty
// lagotto-teardown group, tagged as the poller tags it, in eu-west-1 and
// us-west-2 (the command's region).
func pollersGone() inventory.Facts {
	return inventory.Facts{AccountID: fpAcct, AllRegions: true,
		Regions: []inventory.Region{
			{Region: "eu-west-1", Groups: []inventory.Item{teardownGroup("eu-west-1", inventorytest.Tags("eu-west-1"))}},
			{Region: "us-west-2", Groups: []inventory.Item{teardownGroup("us-west-2", inventorytest.Tags("us-west-2"))}},
		},
		Account: inventorytest.Account(fpAcct)}
}

// iamRolesWorld is `lagotto teardown --iam-roles` in us-west-2 over src.
type iamRolesWorld struct {
	src    *inventorytest.Source
	rec    *recordingDeleters
	wait   *fakeGroupWait
	tables *fakeTables
}

// newIAMRolesWorld stubs `teardown --iam-roles` so that it runs the real
// account-wide check and teardown over facts (read through src, which a test
// may change or fail), deleting with the recording deleters.
func newIAMRolesWorld(t *testing.T, facts inventory.Facts) *iamRolesWorld {
	t.Helper()
	w := &iamRolesWorld{tables: &fakeTables{empty: true}, wait: &fakeGroupWait{}}
	stubTeardown(t, w.tables, &cmdRoleDeleter{exists: map[string]bool{}}, true, false)
	stubPollerRegions(t, nil, nil)
	_, w.rec, _ = stubPlanTeardown(t, func() inventory.Facts { return facts })
	teardownPlan = "" // stubPlanTeardown's; this is the --iam-roles path
	w.src = sourceOf(facts).(*inventorytest.Source)
	accountWideSource = func(aws.Config, string) inventory.Source { return w.src }
	teardownAccountWide, teardownAccountWideCheck = runAccountWide, checkAccountWide
	stubGroupWait(t, w.wait)
	return w
}

func (w *iamRolesWorld) run(t *testing.T) (string, error) {
	t.Helper()
	return runTeardownForTest(t)
}

func (w *iamRolesWorld) calls() []string {
	w.rec.mu.Lock()
	defer w.rec.mu.Unlock()
	return append([]string(nil), w.rec.calls...)
}

// iamDeletes are the account-wide IAM deletes, as the recording deleters
// name them.
var iamDeletes = []string{
	"global profile " + runtimeiam.InstanceRoleName,
	"global role " + runtimeiam.InstanceRoleName,
	"global role " + runtimeiam.RoleName,
	"global role " + runtimeiam.SchedulerInvokeRoleName,
	"global policy",
}

// position is where call is in calls, or -1.
func position(calls []string, call string) int {
	for i, c := range calls {
		if c == call {
			return i
		}
	}
	return -1
}

// TestTeardownIAMRolesDeletesEmptyTeardownGroups (lagotto#382): `teardown
// --iam-roles` deletes each region's empty, tagged lagotto-teardown group
// with the IAM, names the region of each, and waits for each to be gone
// (DELETING, then not found) before it says it is complete. The groups go
// first, in the plan's order, and every IAM delete after them is re-checked
// against the jobs of every region (the invoke role outlives a pending job).
func TestTeardownIAMRolesDeletesEmptyTeardownGroups(t *testing.T) {
	w := newIAMRolesWorld(t, pollersGone())
	w.wait.states = map[string][]string{"eu-west-1": {"DELETING", "DELETING", ""}, "us-west-2": {"DELETING", ""}}
	out, err := w.run(t)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	calls := w.calls()
	for _, want := range append([]string{"eu-west-1 group lagotto-teardown", "us-west-2 group lagotto-teardown"}, iamDeletes...) {
		if position(calls, want) < 0 {
			t.Errorf("not deleted: %s (deleted %v)", want, calls)
		}
	}
	lastGroup := max(position(calls, "eu-west-1 group lagotto-teardown"), position(calls, "us-west-2 group lagotto-teardown"))
	for _, d := range iamDeletes {
		if p := position(calls, d); p >= 0 && p < lastGroup {
			t.Errorf("%s deleted before a group: %v", d, calls)
		}
	}
	// A re-check of every region's jobs before each of the 7 deletes.
	if n := w.src.Reads("eu-west-1 TeardownJobs"); n < 7 {
		t.Errorf("eu-west-1's jobs re-checked %d times for 7 deletes", n)
	}
	for _, want := range []string{
		"Deleted schedule group lagotto-teardown in eu-west-1\n",
		"Deleted schedule group lagotto-teardown in us-west-2\n",
		"Deleted IAM role " + runtimeiam.SchedulerInvokeRoleName + "\n",
		"Deleted IAM policy lagotto-cli-user\n",
		"Teardown complete.",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "warning") {
		t.Errorf("warned:\n%s", out)
	}
	if w.wait.read("eu-west-1") != 3 || w.wait.read("us-west-2") != 2 {
		t.Errorf("waited with %v reads", w.wait.reads)
	}
}

// TestTeardownIAMRolesGroupWithAJob: a lagotto-teardown group that holds a
// schedule is kept, and says why. A pending job refuses the whole run before
// anything is deleted, the IAM included (the job runs as the invoke role);
// one there at the delete itself (the group's schedules are listed again
// right before it) keeps the group, and the command fails naming it.
func TestTeardownIAMRolesGroupWithAJob(t *testing.T) {
	t.Run("pending when the run starts", func(t *testing.T) {
		f := pollersGone()
		f.Regions[1].Schedules = []inventory.Schedule{{Group: runtimeiam.TeardownScheduleGroup, Name: "lagotto-teardown-log-group", State: "ENABLED"}}
		w := newIAMRolesWorld(t, f)
		out, err := w.run(t)
		if err == nil || !strings.Contains(err.Error(), "not deleting anything") ||
			!strings.Contains(err.Error(), "us-west-2: one-shot job lagotto-teardown-log-group is pending") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		if calls := w.calls(); len(calls) != 0 || w.tables.deleted {
			t.Errorf("deleted %v (tables %v)", calls, w.tables.deleted)
		}
	})
	t.Run("there at the delete", func(t *testing.T) {
		w := newIAMRolesWorld(t, pollersGone())
		w.rec.failGroup = map[string]error{"us-west-2": fmt.Errorf("schedule group lagotto-teardown: %w", deploy.ErrScheduleGroupNotEmpty)}
		out, err := w.run(t)
		if err == nil || !strings.Contains(err.Error(), "a delete did not complete") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		if !strings.Contains(out, "Not deleted: schedule group lagotto-teardown in us-west-2 (failed: delete failed: ") ||
			!strings.Contains(out, "the schedule group still holds a schedule)") {
			t.Errorf("output does not say why:\n%s", out)
		}
		if position(w.calls(), "us-west-2 group lagotto-teardown") >= 0 || w.wait.read("us-west-2") != 0 {
			t.Errorf("deleted or waited for the group: %v, %v", w.calls(), w.wait.reads)
		}
	})
}

// TestTeardownIAMRolesKeepsGroupsNotLagottos: a lagotto-teardown group
// without lagotto's managed-by tag, untagged or another tool's, is kept and
// reported (the footprint's ownership and delete guard: foreign, since only
// the tag is ownership, lagotto#329; never deleted); the IAM goes, and the
// command succeeds.
func TestTeardownIAMRolesKeepsGroupsNotLagottos(t *testing.T) {
	for name, tg := range map[string]map[string]string{
		"untagged":       nil,
		"another tool's": {tags.ManagedBy: string(tags.ToolSpawn), tags.Scope: "us-west-2"},
	} {
		t.Run(name, func(t *testing.T) {
			f := pollersGone()
			f.Regions[1].Groups = []inventory.Item{teardownGroup("us-west-2", tg)}
			w := newIAMRolesWorld(t, f)
			out, err := w.run(t)
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			calls := w.calls()
			if position(calls, "us-west-2 group lagotto-teardown") >= 0 || position(calls, "eu-west-1 group lagotto-teardown") < 0 ||
				position(calls, "global role "+runtimeiam.SchedulerInvokeRoleName) < 0 {
				t.Errorf("deleted %v", calls)
			}
			if !strings.Contains(out, `Kept schedule group lagotto-teardown in us-west-2 (not lagotto's to delete: ownership is "foreign"`) {
				t.Errorf("output does not say why it kept the group:\n%s", out)
			}
			if w.wait.read("us-west-2") != 0 {
				t.Errorf("waited for a group it kept")
			}
		})
	}
}

// TestTeardownIAMRolesGroupAlreadyGone: a group gone by its delete is
// already absent, not an error, and nothing waits for it; one the wait finds
// gone at its first read is no warning.
func TestTeardownIAMRolesGroupAlreadyGone(t *testing.T) {
	w := newIAMRolesWorld(t, pollersGone())
	w.rec.goneGroup = map[string]bool{"us-west-2": true}
	out, err := w.run(t)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.Contains(out, "Already absent: schedule group lagotto-teardown in us-west-2\n") ||
		!strings.Contains(out, "Deleted schedule group lagotto-teardown in eu-west-1\n") || strings.Contains(out, "warning") {
		t.Errorf("output:\n%s", out)
	}
	if w.wait.read("us-west-2") != 0 || w.wait.read("eu-west-1") != 1 {
		t.Errorf("reads %v", w.wait.reads)
	}
}

// TestTeardownIAMRolesGroupReadFailures: what cannot be read about a
// region's group.
//
//   - Its groups or schedules unreadable when the run starts: a pending job
//     there cannot be ruled out, so the run refuses before deleting anything,
//     the IAM included, and names the read (the invoke role outlives a
//     pending job).
//   - Its schedules not listed again at the delete: that region's group is
//     left and reported, and the IAM and the other region's group are still
//     deleted (they do not depend on it). The run is incomplete, so the
//     command fails, and the next run (or the last mile) resumes it.
//   - The wait cannot read a deleted group, or it is still DELETING when the
//     wait runs out: a warning, not an error (the delete was accepted).
func TestTeardownIAMRolesGroupReadFailures(t *testing.T) {
	for _, read := range []string{"ScheduleGroups", "Schedules"} {
		t.Run(read+" unreadable at the start", func(t *testing.T) {
			w := newIAMRolesWorld(t, pollersGone())
			w.src.Fail("eu-west-1 "+read, errSchedDenied)
			out, err := w.run(t)
			if err == nil || !strings.Contains(err.Error(), "not deleting anything") ||
				!strings.Contains(err.Error(), "eu-west-1: could not be read in full") || !strings.Contains(err.Error(), "AccessDeniedException") {
				t.Fatalf("err = %v\n%s", err, out)
			}
			if calls := w.calls(); len(calls) != 0 || w.tables.deleted {
				t.Errorf("deleted %v (tables %v)", calls, w.tables.deleted)
			}
		})
		// The command's own region is left out of the check before its
		// tables go (they are its to delete first), and blocks the
		// account-wide teardown after them.
		t.Run(read+" unreadable in the command's region", func(t *testing.T) {
			w := newIAMRolesWorld(t, pollersGone())
			w.src.Fail("us-west-2 "+read, errSchedDenied)
			out, err := w.run(t)
			if err == nil || !strings.Contains(err.Error(), "(blocked)") || !strings.Contains(err.Error(), "us-west-2: could not be read in full") {
				t.Fatalf("err = %v\n%s", err, out)
			}
			if calls := w.calls(); len(calls) != 0 {
				t.Errorf("deleted %v", calls)
			}
		})
	}
	t.Run("not listed again at the delete", func(t *testing.T) {
		w := newIAMRolesWorld(t, pollersGone())
		w.rec.failGroup = map[string]error{"us-west-2": fmt.Errorf("list the schedules in schedule group lagotto-teardown: %w", errSchedDenied)}
		out, err := w.run(t)
		if err == nil || !strings.Contains(err.Error(), "(held): a delete did not complete") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		calls := w.calls()
		for _, want := range append([]string{"eu-west-1 group lagotto-teardown"}, iamDeletes...) {
			if position(calls, want) < 0 {
				t.Errorf("not deleted: %s (deleted %v)", want, calls)
			}
		}
		for _, want := range []string{
			"Not deleted: schedule group lagotto-teardown in us-west-2 (failed: delete failed: ",
			"list the schedules in schedule group lagotto-teardown: api error AccessDeniedException",
			"Deleted IAM role " + runtimeiam.SchedulerInvokeRoleName + "\n",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, "Teardown complete.") {
			t.Errorf("complete:\n%s", out)
		}
	})
	t.Run("the wait cannot read it", func(t *testing.T) {
		w := newIAMRolesWorld(t, pollersGone())
		w.wait.err = map[string]error{"us-west-2": errSchedDenied}
		out, err := w.run(t)
		if err != nil || !strings.Contains(out, "warning: could not tell whether schedule group lagotto-teardown in us-west-2 is gone yet") ||
			!strings.Contains(out, "Teardown complete.") {
			t.Errorf("%v\n%s", err, out)
		}
	})
	t.Run("still DELETING when the wait runs out", func(t *testing.T) {
		w := newIAMRolesWorld(t, pollersGone())
		w.wait.states = map[string][]string{"us-west-2": {"DELETING"}}
		out, err := w.run(t)
		if err != nil || !strings.Contains(out, "warning: schedule group lagotto-teardown in us-west-2 is still DELETING after 2m0s") ||
			!strings.Contains(out, "Teardown complete.") {
			t.Errorf("%v\n%s", err, out)
		}
		// Bounded: every 2 s for 2 min.
		if n := w.wait.read("us-west-2"); n != 61 {
			t.Errorf("%d reads", n)
		}
	})
}

// TestTeardownIAMRolesJobAfterTheGroups: the IAM goes after the groups, and
// each IAM delete is re-checked first: a job that appears once the groups
// are gone keeps the invoke role and the rest of the IAM.
func TestTeardownIAMRolesJobAfterTheGroups(t *testing.T) {
	w := newIAMRolesWorld(t, pollersGone())
	var once sync.Once
	w.rec.after = func(call string) {
		if strings.HasSuffix(call, " group lagotto-teardown") {
			once.Do(func() {
				w.src.Update("us-west-2", func(r *inventory.Region) {
					r.Schedules = []inventory.Schedule{{Group: runtimeiam.TeardownScheduleGroup, Name: "lagotto-teardown-function", State: "ENABLED"}}
				})
			})
		}
	}
	out, err := w.run(t)
	if err == nil || !strings.Contains(err.Error(), "us-west-2: one-shot job lagotto-teardown-function is pending") {
		t.Fatalf("err = %v\n%s", err, out)
	}
	for _, d := range iamDeletes {
		if position(w.calls(), d) >= 0 {
			t.Errorf("deleted %s with a job pending: %v", d, w.calls())
		}
	}
}

// TestWriteAccountWideNamesTheRegion: a regional resource's line names its
// region, from its plan step or else its ARN; an account-wide one's none.
func TestWriteAccountWideNamesTheRegion(t *testing.T) {
	arn := inventory.ScheduleGroupARN("ap-south-1", fpAcct, runtimeiam.TeardownScheduleGroup)
	for _, a := range []struct {
		arn, region string
	}{{arn, "ap-south-1"}, {"arn:aws:iam::" + fpAcct + ":role/x", ""}, {"", ""}} {
		if got := actionRegion(nil, 0, fp.Action{ARN: a.arn}); got != a.region {
			t.Errorf("actionRegion(%q) = %q, want %q", a.arn, got, a.region)
		}
	}
	if where(inventory.Global) != "" || where("") != "" || where("ap-south-1") != " in ap-south-1" {
		t.Error("where")
	}
	if resourceKind(inventory.TypeScheduleGroup) != "schedule group" {
		t.Error(resourceKind(inventory.TypeScheduleGroup))
	}
}
