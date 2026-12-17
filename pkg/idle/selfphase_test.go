package idle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// The self-removal check (phase=self): which of the poller's own resources
// get a one-shot job, and when the region's removal is committed at all.

// withExecute runs every phase's footprint.Execute with its deleter wrapped.
func withExecute(t *testing.T, wrap func(fp.Deleter) fp.Deleter) {
	t.Helper()
	prev := execute
	t.Cleanup(func() { execute = prev })
	execute = func(ctx context.Context, p *fp.Plan, m fp.Mode, d fp.Deleter, l *lifecycle.Lease) (*fp.Result, error) {
		return prev(ctx, p, m, wrap(d), l)
	}
}

// failing is a Deleter whose delete of arn fails.
type failing struct {
	fp.Deleter
	arn string
}

func (f failing) Delete(ctx context.Context, r fp.Resource) error {
	if r.ARN == f.arn {
		return errors.New("AccessDenied: the test says so")
	}
	return f.Deleter.Delete(ctx, r)
}

// jobNames is the one-shot jobs the run created, by name.
func (h *harness) jobNames() []string {
	var out []string
	for _, in := range h.sched.inputs {
		out = append(out, *in.Name)
	}
	return out
}

// TestReapLeavesARefusedSelfRowForLater: its log group refused at the
// re-check (left for now) commits nothing: no job is created, nothing is
// deleted, and the lease is given back for the next run. Committing would
// remove the poller and leave the log group with no job and no poller to
// come back for it. Its function refused is the same, by the function's own
// rule: it never gets a job.
func TestReapLeavesARefusedSelfRowForLater(t *testing.T) {
	for _, arn := range []string{deploy.PollerLogGroupARN(region, acct), deploy.PollerFunctionARN(region, acct)} {
		h := newHarness(t)
		withExecute(t, func(d fp.Deleter) fp.Deleter { return refusing{d, arn} })
		r := h.tickPastGrace(t, true)
		if r.Outcome != OutcomeReleased || r.committed || len(h.sched.inputs) != 0 {
			t.Errorf("%s: %+v, jobs %v\n%s", arn, r, h.jobNames(), h.log())
		}
		if ev := h.ev.list(); len(ev) != 0 {
			t.Errorf("%s: deleted %v", arn, ev)
		}
		if !strings.Contains(h.log(), "not committing the region's removal") {
			t.Errorf("%s: log:\n%s", arn, h.log())
		}
		if it := h.item(t); it.Lease != nil {
			t.Errorf("%s: the lease was not given back: %+v", arn, it)
		}
	}
}

// TestReapLogGroupJobFollowsTheGuard: the log group gets a job only when the
// guard passes it, or there is nothing but its name to go by (none in the
// footprint, or one with no tags at all: Lambda's log delivery recreates a
// deleted one untagged, lagotto#326). One the guard keeps for a tag
// (permanent, another tool's) gets none; it is kept for good, so the rest of
// the region still goes. A function the guard keeps gets no job, and
// nothing is committed.
func TestReapLogGroupJobFollowsTheGuard(t *testing.T) {
	logJob, fnJob := "lagotto-teardown-log-group", FunctionJobName
	for _, tc := range []struct {
		name    string
		set     func(r *inventory.Region)
		outcome Outcome
		jobs    []string
	}{
		{"passes", func(*inventory.Region) {}, OutcomeReaped, []string{logJob, fnJob}},
		{"permanent", func(r *inventory.Region) {
			r.LogGroup.Tags = with(r.LogGroup.Tags, tags.Permanent, tags.PermanentTrue)
		}, OutcomeReaped, []string{fnJob}},
		{"another tool's", func(r *inventory.Region) {
			r.LogGroup.Tags = map[string]string{tags.ManagedBy: "spawn"}
		}, OutcomeReaped, []string{fnJob}},
		{"untagged (recreated by Lambda)", func(r *inventory.Region) { r.LogGroup.Tags = nil }, OutcomeReaped, []string{logJob, fnJob}},
		{"none", func(r *inventory.Region) { r.LogGroup = nil }, OutcomeReaped, []string{logJob, fnJob}},
		{"function permanent", func(r *inventory.Region) {
			r.Function.Tags = with(r.Function.Tags, tags.Permanent, tags.PermanentTrue)
		}, OutcomeReleased, nil},
	} {
		h := newHarness(t)
		h.src.Update(region, tc.set)
		r := h.tickPastGrace(t, true)
		if r.Outcome != tc.outcome || strings.Join(h.jobNames(), ",") != strings.Join(tc.jobs, ",") {
			t.Errorf("%s: %s, jobs %v; want %s, %v\n%s", tc.name, r.Outcome, h.jobNames(), tc.outcome, tc.jobs, h.log())
		}
		if ev := strings.Join(h.ev.list(), "\n"); strings.Contains(ev, "loggroup") || strings.Contains(ev, " function") {
			t.Errorf("%s: deleted its own function or log group directly:\n%s", tc.name, ev)
		}
	}
}

// with returns t with k=v added.
func with(t map[string]string, k, v string) map[string]string {
	out := map[string]string{k: v}
	for key, val := range t {
		if key != k {
			out[key] = val
		}
	}
	return out
}

// TestStrandedJobsGoOnEveryPreCommitExit: a run that stranded after
// creating its jobs (their rollback failed) leaves them in lagotto-teardown,
// due at its own time, with the poller's rate schedule still there. The next
// run that stops before its commit, at any exit (its function kept, its log
// group left for now, a direct delete failed or refused), deletes them, so
// none removes the poller of a region it gave back.
func TestStrandedJobsGoOnEveryPreCommitExit(t *testing.T) {
	tableARN := inventory.TableARN(region, acct, "lagotto-watches")
	for _, tc := range []struct {
		name string
		exit func(t *testing.T, h *harness)
	}{
		{"its function kept", func(_ *testing.T, h *harness) {
			h.src.Update(region, func(r *inventory.Region) {
				r.Function.Tags = with(r.Function.Tags, tags.Permanent, tags.PermanentTrue)
			})
		}},
		{"its log group left for now", func(t *testing.T, _ *harness) {
			withExecute(t, func(d fp.Deleter) fp.Deleter { return refusing{d, deploy.PollerLogGroupARN(region, acct)} })
		}},
		{"a direct delete failed", func(t *testing.T, _ *harness) {
			withExecute(t, func(d fp.Deleter) fp.Deleter { return failing{d, tableARN} })
		}},
		{"a direct delete refused", func(t *testing.T, _ *harness) {
			withExecute(t, func(d fp.Deleter) fp.Deleter { return refusing{d, tableARN} })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.pastGrace(t, true)
			// The earlier run: its function's job conflicts, and neither the
			// delete before the re-create nor the rollback goes through.
			h.sched.conflict[FunctionJobName] = true
			h.sched.delErr = errors.New("AccessDenied: scheduler:DeleteSchedule")
			if r := Tick(context.Background(), h.cfg(true), h.deps()); !strings.Contains(h.log(), `lease=held during="creating the one-shot jobs"`) {
				t.Fatalf("the earlier run did not strand: %+v\n%s", r, h.log())
			}
			h.sched.conflict, h.sched.delErr, h.sched.inputs = map[string]bool{}, nil, nil
			h.src.Update(region, func(r *inventory.Region) {
				for _, j := range []string{"lagotto-teardown-log-group", FunctionJobName} {
					r.Schedules = append(r.Schedules, inventory.Schedule{Group: runtimeiam.TeardownScheduleGroup, Name: j, State: "ENABLED"})
				}
			})
			before := len(h.ev.list())
			// Its next hourly run: the stranded lease is stale by then.
			h.advance(time.Hour)
			tc.exit(t, h)
			r := Tick(context.Background(), h.cfg(true), h.deps())
			if r.committed || r.Outcome == OutcomeReaped || len(h.sched.inputs) != 0 {
				t.Fatalf("committed: %+v, jobs %v\n%s", r, h.jobNames(), h.log())
			}
			ev := strings.Join(h.ev.list()[before:], "\n")
			for _, j := range []string{"lagotto-teardown-log-group", FunctionJobName} {
				if !strings.Contains(ev, "delete one-shot "+runtimeiam.TeardownScheduleGroup+"/"+j) {
					t.Errorf("the stranded job %s is left:\n%s\n%s", j, ev, h.log())
				}
			}
			if it := h.item(t); it.Lease != nil {
				t.Errorf("a lease is left: %+v", it)
			}
		})
	}
}

// TestFreshClaimLostAnswerIsFinished (lagotto#377): the CLI's claim of a
// region with no lagotto item makes the item (and the table) and claims it.
// When that claim's answer is lost, the lease found in its own name is
// adopted and finished, not given back: given back, the item it made would
// be left ACTIVE in the table. A claim of an item that was there gives it
// back as before.
func TestFreshClaimLostAnswerIsFinished(t *testing.T) {
	ctx := context.Background()
	for _, existed := range []bool{false, true} {
		tb := lifecycletest.New()
		c, err := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return tb, nil }, Owner: "lagotto teardown --plan"})
		if err != nil {
			t.Fatal(err)
		}
		if existed {
			if _, _, err := c.Observe(ctx, Tool, "us-west-2", false); err != nil {
				t.Fatal(err)
			}
		}
		// The claim's write applies, and its answer is lost.
		var lost error
		tb.Err = func(op string, in any) error {
			if op != "UpdateItem" || lost != nil {
				return nil
			}
			lost = errors.New("connection reset by peer")
			tb.Err = nil
			if _, err := tb.UpdateItem(ctx, in.(*dynamodb.UpdateItemInput)); err != nil {
				t.Error(err)
			}
			return lost
		}
		l, fresh, err := ClaimJudgedFresh(ctx, c, "us-west-2", true)
		if l != nil || err == nil || !strings.Contains(err.Error(), ownLeaseNote) || fresh == existed {
			t.Fatalf("existed=%t: lease %v, fresh %t, err %v", existed, l, fresh, err)
		}
		it, ok, gerr := c.Get(ctx, Tool, "us-west-2")
		switch {
		case gerr != nil:
			t.Fatal(gerr)
		case !existed && (ok || !strings.Contains(err.Error(), "it was finished")):
			t.Errorf("fresh: the item it made is left (%v: %+v): %v", ok, it, err)
		case existed && (!ok || it.Lease != nil || !strings.Contains(err.Error(), "it was given back")):
			t.Errorf("existed: %v %+v: %v", ok, it, err)
		}
	}
}

// TestFinishOwnSaysWhatBecameOfIt: a lease that is gone already is said so;
// a finish that fails gives the lease back; one whose give-back fails too
// goes stale, and says so.
func TestFinishOwnSaysWhatBecameOfIt(t *testing.T) {
	ctx := context.Background()
	nosleep := func(context.Context, time.Duration) error { return nil }
	for _, tc := range []struct {
		name  string
		claim bool
		fail  map[string]bool // table ops that fail
		want  string
		held  bool // the lease is left
	}{
		{"no lease", false, nil, "it was gone already", false},
		{"the finish fails", true, map[string]bool{"DeleteItem": true}, "it could not be finished", false},
		{"the give-back fails too", true, map[string]bool{"DeleteItem": true, "UpdateItem": true}, "goes stale in 20 min", true},
	} {
		tb := lifecycletest.New()
		c, err := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return tb, nil }, Owner: "lagotto teardown --plan"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Observe(ctx, Tool, "us-west-2", false); err != nil {
			t.Fatal(err)
		}
		if tc.claim {
			if _, err := c.Claim(ctx, Tool, "us-west-2", 0); err != nil {
				t.Fatal(err)
			}
		}
		tb.Err = func(op string, _ any) error {
			if tc.fail[op] {
				return errors.New("InternalServerError")
			}
			return nil
		}
		got := finishOwn(ctx, c, "us-west-2", nosleep)
		tb.Err = nil
		it, ok, gerr := c.Get(ctx, Tool, "us-west-2")
		if !strings.Contains(got, tc.want) || gerr != nil || !ok || (it.Lease != nil) != tc.held {
			t.Errorf("%s: %q; item %v %+v %v", tc.name, got, ok, it, gerr)
		}
	}
}
