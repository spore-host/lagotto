package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// TestIdleTeardownReaps pins the poller's idle teardown in reap mode
// (lagotto#328): once its region has been idle for the grace, the poller
// deletes the region's resources and hands its own removal to one-shot jobs.
// Report mode, which deleted nothing, ran from lagotto#326 until its reports
// had been read on real accounts. Turning reap off again is a change to this
// test.
func TestIdleTeardownReaps(t *testing.T) {
	if !reapIdle {
		t.Fatal("the poller's idle teardown is in report mode; lagotto#328 turned reap on")
	}
	if c := pollerIdleConfig("us-east-1", "123456789012", idle.DefaultGrace, inventory.Options{}, "o"); !c.Reap {
		t.Fatal("the idle config the poller's setup builds does not reap (lagotto#328)")
	}
}

// reapEvents is one ordered log of every delete and Scheduler call the
// poller's teardown makes.
type reapEvents struct {
	mu  sync.Mutex
	all []string
}

func (e *reapEvents) add(f string, a ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.all = append(e.all, fmt.Sprintf(f, a...))
}

func (e *reapEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.all...)
}

// reapRegion records the region's deletes (inventory.RegionDeleter).
type reapRegion struct {
	e      *reapEvents
	region string
}

func (d reapRegion) DeleteTable(_ context.Context, n string) (watcher.TableOutcome, error) {
	d.e.add("delete %s table %s", d.region, n)
	return watcher.TableDeleted, nil
}
func (d reapRegion) DeleteArtifactBucket(context.Context, string, string) (deploy.BucketTeardown, error) {
	d.e.add("delete %s bucket", d.region)
	return deploy.BucketTeardown{Outcome: deploy.BucketDeleted}, nil
}
func (d reapRegion) DeleteAlertsTopic(context.Context, string, string) (bool, error) {
	d.e.add("delete %s topic", d.region)
	return true, nil
}
func (d reapRegion) DeletePollerFunction(context.Context) (bool, error) {
	d.e.add("delete %s function", d.region)
	return true, nil
}
func (d reapRegion) DeletePollerLogGroup(context.Context, string) (bool, error) {
	d.e.add("delete %s log group", d.region)
	return true, nil
}
func (d reapRegion) DeleteSchedule(_ context.Context, g, n string) (bool, error) {
	d.e.add("delete %s schedule %s/%s", d.region, g, n)
	return true, nil
}
func (d reapRegion) DeleteScheduleGroup(_ context.Context, n string) (bool, error) {
	d.e.add("delete %s group %s", d.region, n)
	return true, nil
}

// reapAccount records account-wide deletes, which the poller never makes.
type reapAccount struct{ e *reapEvents }

func (d reapAccount) DeleteRole(_ context.Context, n string) (bool, error) {
	d.e.add("delete account-wide role %s", n)
	return true, nil
}
func (d reapAccount) DeleteInstanceProfile(_ context.Context, n string) (bool, error) {
	d.e.add("delete account-wide profile %s", n)
	return true, nil
}
func (d reapAccount) DeletePolicy(context.Context) (cliiam.Deletion, error) {
	d.e.add("delete account-wide policy")
	return cliiam.Deletion{Deleted: true}, nil
}

// reapScheduler records the one-shot jobs (idle.OneShotAPI).
type reapScheduler struct {
	e    *reapEvents
	jobs []*scheduler.CreateScheduleInput
}

func (s *reapScheduler) CreateScheduleGroup(_ context.Context, in *scheduler.CreateScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleGroupOutput, error) {
	s.e.add("create group %s", aws.ToString(in.Name))
	return &scheduler.CreateScheduleGroupOutput{}, nil
}

func (s *reapScheduler) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	s.e.add("create job %s/%s", aws.ToString(in.GroupName), aws.ToString(in.Name))
	s.jobs = append(s.jobs, in)
	return &scheduler.CreateScheduleOutput{}, nil
}

func (s *reapScheduler) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	s.e.add("delete job %s/%s", aws.ToString(in.GroupName), aws.ToString(in.Name))
	return &scheduler.DeleteScheduleOutput{}, nil
}

// TestPollerIdleTeardownReapsItsRegion (lagotto#328): the poller's own idle
// tick, with the config its setup builds (reapIdle's mode), run end to end
// against fakes: a region `lagotto deploy` made, idle past the grace. It
// deletes the region's three tables, artifact bucket and topic; then
// creates the lagotto-teardown group and the one-shot jobs, the log group's
// (+107 m) and then the function's (+92 m), which commits; then deletes its
// own rate schedule and the lagotto group, last; finishes its lease; and
// closes the lifecycle table. It never deletes its own function or log group,
// and nothing account-wide.
func TestPollerIdleTeardownReapsItsRegion(t *testing.T) {
	const region, acct = "us-east-1", "123456789012"
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
		logMu   sync.Mutex
		logs    []string
	)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	ev := &reapEvents{}
	sched := &reapScheduler{e: ev}
	table := lifecycletest.New()
	owner := idle.RunOwner(idle.PollerOwner(region))
	client, err := lifecycle.New(lifecycle.Options{
		DynamoDB: func(string) (lifecycle.API, error) { return table, nil },
		Owner:    owner,
		Now:      clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	prevCfg, prevDeps := idleCfg, idleDeps
	t.Cleanup(func() { idleCfg, idleDeps = prevCfg, prevDeps })
	opts := inventory.Options{WatchesTable: "lagotto-watches", HistoryTable: "lagotto-match-history", ScheduledTable: "lagotto-scheduled-launches"}
	idleCfg = pollerIdleConfig(region, acct, idle.DefaultGrace, opts, owner)
	idleCfg.Now = clock
	idleCfg.Sleep = func(context.Context, time.Duration) error { return nil }
	idleCfg.Logf = func(f string, a ...any) {
		logMu.Lock()
		defer logMu.Unlock()
		logs = append(logs, fmt.Sprintf(f, a...))
	}
	idleDeps = &idle.Deps{
		Lifecycle: client,
		Source:    inventorytest.New(region, "us-west-2").SetRegion(inventorytest.Deployed(region, acct)).SetAccount(inventorytest.Account(acct)),
		Deleters: inventory.Deleters{
			AccountID: acct,
			Region:    func(r string) inventory.RegionDeleter { return reapRegion{ev, r} },
			Account:   reapAccount{ev},
		},
		Scheduler: sched,
	}
	log := func() string {
		logMu.Lock()
		defer logMu.Unlock()
		return strings.Join(logs, "\n")
	}

	ctx := context.Background()
	runIdleCheck(ctx) // the region's idle clock starts
	if got := ev.list(); len(got) != 0 {
		t.Fatalf("the first idle run deleted or scheduled: %v\n%s", got, log())
	}
	clockMu.Lock()
	now = now.Add(idle.DefaultGrace + time.Minute)
	clockMu.Unlock()
	runIdleCheck(ctx)

	// The order, phase by phase: the direct deletes (in any order among
	// themselves), the commit, the final deletes.
	got := ev.list()
	phases := [][]string{
		{
			"delete us-east-1 table lagotto-watches",
			"delete us-east-1 table lagotto-match-history",
			"delete us-east-1 table lagotto-scheduled-launches",
			"delete us-east-1 bucket",
			"delete us-east-1 topic",
		},
		{"create group lagotto-teardown"},
		{"create job lagotto-teardown/lagotto-teardown-log-group"},
		{"create job lagotto-teardown/lagotto-teardown-function"},
		{"delete us-east-1 schedule lagotto/lagotto-capacity-poller"},
		{"delete us-east-1 group lagotto"},
	}
	rest := got
	for i, want := range phases {
		if len(rest) < len(want) {
			t.Fatalf("phase %d: want %v, got only %v\nall: %v\n%s", i, want, rest, got, log())
		}
		head := slices.Clone(rest[:len(want)])
		slices.Sort(head)
		w := slices.Clone(want)
		slices.Sort(w)
		if !slices.Equal(head, w) {
			t.Fatalf("phase %d: want %v, got %v\nall: %v\n%s", i, want, rest[:len(want)], got, log())
		}
		rest = rest[len(want):]
	}
	if len(rest) != 0 {
		t.Errorf("after the final deletes: %v (the function, its log group and everything account-wide are not the poller's to delete)\n%s", rest, log())
	}

	// The jobs: due after the poller's next hourly run, in lagotto-teardown,
	// run as the invoke role, deleting themselves once they have run.
	at := now.Add(idle.FunctionOffset).UTC().Format("2006-01-02T15:04:05")
	logAt := now.Add(idle.LogGroupOffset).UTC().Format("2006-01-02T15:04:05")
	if idle.FunctionOffset != 92*time.Minute || idle.LogGroupOffset != 107*time.Minute {
		t.Errorf("offsets: function +%s, log group +%s; want +1h32m, +1h47m", idle.FunctionOffset, idle.LogGroupOffset)
	}
	wantJobs := []struct{ name, expr, target, input string }{
		{"lagotto-teardown-log-group", "at(" + logAt + ")", "arn:aws:scheduler:::aws-sdk:cloudwatchlogs:deleteLogGroup", `{"LogGroupName":"/aws/lambda/lagotto-capacity-poller"}`},
		{"lagotto-teardown-function", "at(" + at + ")", "arn:aws:scheduler:::aws-sdk:lambda:deleteFunction", `{"FunctionName":"lagotto-capacity-poller"}`},
	}
	if len(sched.jobs) != len(wantJobs) {
		t.Fatalf("%d jobs, want %d", len(sched.jobs), len(wantJobs))
	}
	for i, w := range wantJobs {
		in := sched.jobs[i]
		if in.Target == nil || in.FlexibleTimeWindow == nil {
			t.Fatalf("job %d (%s): no target or no time window: %+v", i, aws.ToString(in.Name), in)
		}
		if aws.ToString(in.Name) != w.name || aws.ToString(in.GroupName) != runtimeiam.TeardownScheduleGroup ||
			aws.ToString(in.ScheduleExpression) != w.expr ||
			aws.ToString(in.Target.Arn) != w.target || aws.ToString(in.Target.Input) != w.input ||
			aws.ToString(in.Target.RoleArn) != runtimeiam.SchedulerInvokeRoleARN("aws", acct) ||
			in.ActionAfterCompletion != schedulertypes.ActionAfterCompletionDelete ||
			in.FlexibleTimeWindow.Mode != schedulertypes.FlexibleTimeWindowModeOff {
			t.Errorf("job %d: want %+v, got %s in %s at %s, target %s input %s role %s, after completion %s, window %s",
				i, w, aws.ToString(in.Name), aws.ToString(in.GroupName), aws.ToString(in.ScheduleExpression),
				aws.ToString(in.Target.Arn), aws.ToString(in.Target.Input), aws.ToString(in.Target.RoleArn),
				in.ActionAfterCompletion, in.FlexibleTimeWindow.Mode)
		}
	}

	// The lease is finished and the lifecycle table closed.
	if _, ok, err := client.Get(ctx, inventory.Tool, region); ok || err != nil {
		t.Errorf("the region's lifecycle item is still there (err %v): the lease was not finished\n%s", err, log())
	}
	if n := table.Calls("DeleteTable"); n != 1 {
		t.Errorf("the lifecycle table was not closed (%d DeleteTable)", n)
	}
	for _, want := range []string{
		"idle-teardown REAP region=us-east-1 phase=one-shot name=lagotto-teardown-function offset=+1h32m0s",
		"idle-teardown REAP region=us-east-1 phase=one-shot name=lagotto-teardown-log-group offset=+1h47m0s",
		"left for the CLI: account-wide: the CLI removes it once no poller is left (lagotto#340)",
		"idle-teardown REAP region=us-east-1 deleted=7 handed_off=2 ",
		" failed=0 one_shots=2 lease=finished",
	} {
		if !strings.Contains(log(), want) {
			t.Errorf("the log lacks %q:\n%s", want, log())
		}
	}
}

func TestAccountFromARN(t *testing.T) {
	for arn, want := range map[string]string{
		"arn:aws:lambda:us-east-1:123456789012:function:lagotto-capacity-poller": "123456789012",
		"": "", "not-an-arn": "", "arn:aws:lambda": "",
	} {
		if got := accountFromARN(arn); got != want {
			t.Errorf("accountFromARN(%q) = %q, want %q", arn, got, want)
		}
	}
}
