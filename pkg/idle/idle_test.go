package idle

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/smithy-go"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/watcher"
)

const (
	acct   = "123456789012"
	region = "us-east-1"
)

var t0 = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

// events is one ordered log of every delete and Scheduler call.
type events struct {
	mu  sync.Mutex
	all []string
}

func (e *events) add(f string, a ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.all = append(e.all, fmt.Sprintf(f, a...))
}

func (e *events) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.all...)
}

type recRegion struct {
	e      *events
	region string
}

func (d recRegion) DeleteTable(_ context.Context, n string) (watcher.TableOutcome, error) {
	d.e.add("delete %s table %s", d.region, n)
	return watcher.TableDeleted, nil
}
func (d recRegion) DeleteArtifactBucket(context.Context, string, string) (deploy.BucketTeardown, error) {
	d.e.add("delete %s bucket", d.region)
	return deploy.BucketTeardown{Outcome: deploy.BucketDeleted}, nil
}
func (d recRegion) DeleteAlertsTopic(context.Context, string, string) (bool, error) {
	d.e.add("delete %s topic", d.region)
	return true, nil
}
func (d recRegion) DeletePollerFunction(context.Context) (bool, error) {
	d.e.add("delete %s function", d.region)
	return true, nil
}
func (d recRegion) DeletePollerLogGroup(context.Context, string) (bool, error) {
	d.e.add("delete %s loggroup", d.region)
	return true, nil
}
func (d recRegion) DeleteSchedule(_ context.Context, g, n string) (bool, error) {
	d.e.add("delete %s schedule %s/%s", d.region, g, n)
	return true, nil
}
func (d recRegion) DeleteScheduleGroup(_ context.Context, n string) (bool, error) {
	d.e.add("delete %s group %s", d.region, n)
	return true, nil
}

type recAccount struct{ e *events }

func (d recAccount) DeleteRole(_ context.Context, n string) (bool, error) {
	d.e.add("delete global role %s", n)
	return true, nil
}
func (d recAccount) DeleteInstanceProfile(_ context.Context, n string) (bool, error) {
	d.e.add("delete global profile %s", n)
	return true, nil
}
func (d recAccount) DeletePolicy(context.Context) (cliiam.Deletion, error) {
	d.e.add("delete global policy")
	return cliiam.Deletion{Deleted: true}, nil
}

// fakeScheduler records the one-shot jobs; conflict makes those names (and
// "group") answer ConflictException.
type fakeScheduler struct {
	e        *events
	conflict map[string]bool
	inputs   []*scheduler.CreateScheduleInput
	err      error
	delErr   error
}

func (f *fakeScheduler) CreateScheduleGroup(_ context.Context, in *scheduler.CreateScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleGroupOutput, error) {
	f.e.add("create group %s tags=%d", aws.ToString(in.Name), len(in.Tags))
	if f.conflict["group"] {
		return nil, &schedulertypes.ConflictException{Message: aws.String("exists")}
	}
	return &scheduler.CreateScheduleGroupOutput{}, nil
}

func (f *fakeScheduler) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	f.e.add("create one-shot %s/%s", aws.ToString(in.GroupName), aws.ToString(in.Name))
	f.inputs = append(f.inputs, in)
	if f.err != nil {
		return nil, f.err
	}
	if f.conflict[aws.ToString(in.Name)] {
		return nil, &schedulertypes.ConflictException{Message: aws.String("exists")}
	}
	return &scheduler.CreateScheduleOutput{}, nil
}

// harness is one region's teardown against fakes.
type harness struct {
	src    *inventorytest.Source
	table  *lifecycletest.Fake
	client *lifecycle.Client
	ev     *events
	sched  *fakeScheduler
	logs   []string
	now    time.Time
	mu     sync.Mutex
}

func newHarness(t *testing.T, regions ...string) *harness {
	t.Helper()
	if len(regions) == 0 {
		regions = []string{region, "us-west-2"}
	}
	h := &harness{src: inventorytest.New(regions...), table: lifecycletest.New(), ev: &events{}, now: t0}
	h.src.SetRegion(inventorytest.Deployed(region, acct)).SetAccount(inventorytest.Account(acct))
	h.sched = &fakeScheduler{e: h.ev, conflict: map[string]bool{}}
	c, err := lifecycle.New(lifecycle.Options{
		DynamoDB: func(string) (lifecycle.API, error) { return h.table, nil },
		Owner:    "lagotto-poller/" + region,
		Now:      h.clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.client = c
	return h
}

func (h *harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.now
}

func (h *harness) advance(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.now = h.now.Add(d)
}

func (h *harness) cfg(reap bool) Config {
	return Config{Region: region, AccountID: acct, Grace: 24 * time.Hour, Reap: reap, Now: h.clock,
		Sleep: func(context.Context, time.Duration) error { return nil },
		Logf: func(f string, a ...any) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.logs = append(h.logs, fmt.Sprintf(f, a...))
		}}
}

func (h *harness) deps() Deps {
	return Deps{Lifecycle: h.client, Source: h.src, Scheduler: h.sched, Deleters: inventory.Deleters{
		AccountID: acct,
		Region:    func(r string) inventory.RegionDeleter { return recRegion{h.ev, r} },
		Account:   recAccount{h.ev},
	}}
}

func (h *harness) log() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.logs, "\n")
}

func (h *harness) item(t *testing.T) lifecycle.Item {
	t.Helper()
	it, ok, err := h.client.Get(context.Background(), Tool, region)
	if err != nil || !ok {
		t.Fatalf("lifecycle item: %v %v", ok, err)
	}
	return it
}

// tickPastGrace runs the first tick (idle starts), then one past the grace.
func (h *harness) tickPastGrace(t *testing.T, reap bool) Result {
	t.Helper()
	ctx := context.Background()
	if r := Tick(ctx, h.cfg(reap), h.deps()); r.Outcome != OutcomeWaiting || r.Err != nil {
		t.Fatalf("first idle tick: %+v", r)
	}
	h.advance(24*time.Hour + time.Minute)
	return Tick(ctx, h.cfg(reap), h.deps())
}

// ---- the verdict ------------------------------------------------------------

func TestVerdict(t *testing.T) {
	ctx := context.Background()
	src := inventorytest.New(region).SetRegion(inventorytest.Deployed(region, acct))
	if v := ReadVerdict(ctx, src.Region(region), region, inventory.Options{}); v.Active || len(v.Reasons) != 0 {
		t.Errorf("a deployed region with nothing running: %+v", v)
	}
	for name, set := range map[string]func(r *inventory.Region){
		"active watch":     func(r *inventory.Region) { r.ActiveWatches = 1 },
		"pending launch":   func(r *inventory.Region) { r.ArmedLaunches = 1 },
		"held reservation": func(r *inventory.Region) { r.Holds = []inventory.Item{{Name: "cr-1"}} },
		"running job":      func(r *inventory.Region) { r.Jobs = []inventory.Item{{Name: "lagotto-w-1"}} },
	} {
		src := inventorytest.New(region).SetRegion(inventorytest.Deployed(region, acct))
		src.Update(region, set)
		if v := ReadVerdict(ctx, src.Region(region), region, inventory.Options{}); !v.Active || len(v.Reasons) != 1 {
			t.Errorf("%s: %+v", name, v)
		}
	}
}

// TestVerdictReadErrorIsActive: any read that fails makes the region active.
func TestVerdictReadErrorIsActive(t *testing.T) {
	for _, m := range []string{"Activity", "Holds", "Jobs"} {
		src := inventorytest.New(region).SetRegion(inventorytest.Deployed(region, acct))
		src.Fail(region+" "+m, errors.New("AccessDenied"))
		v := ReadVerdict(context.Background(), src.Region(region), region, inventory.Options{})
		if !v.Active || !strings.Contains(strings.Join(v.Reasons, ";"), "could not be read") || len(v.Warnings) != 1 {
			t.Errorf("%s failing: %+v", m, v)
		}
	}
}

func TestGraceFrom(t *testing.T) {
	env := func(v string) func(string) string { return func(string) string { return v } }
	for v, want := range map[string]time.Duration{"": DefaultGrace, "30m": 30 * time.Minute, "2h": 2 * time.Hour,
		"nonsense": DefaultGrace, "-1h": DefaultGrace, "0": DefaultGrace} {
		got, warn := GraceFrom(env(v))
		if got != want {
			t.Errorf("%s=%q: %s, want %s", GraceEnv, v, got, want)
		}
		if (warn != "") != (want == DefaultGrace && v != "") {
			t.Errorf("%s=%q: warning %q", GraceEnv, v, warn)
		}
	}
}

// ---- Observe, Claim, and the post-claim re-check ----------------------------

// TestActiveRegionNeverClaims: activity resets idleness every tick; nothing
// is claimed however much time passes.
func TestActiveRegionNeverClaims(t *testing.T) {
	h := newHarness(t)
	h.src.Update(region, func(r *inventory.Region) { r.ActiveWatches = 2 })
	for i := 0; i < 3; i++ {
		if r := Tick(context.Background(), h.cfg(false), h.deps()); r.Outcome != OutcomeActive {
			t.Fatalf("tick %d: %+v", i, r)
		}
		h.advance(48 * time.Hour)
	}
	if it := h.item(t); it.State != lifecycle.StateActive || !it.IdleSince.IsZero() {
		t.Errorf("item %+v", it)
	}
	if !strings.Contains(h.log(), `idle-verdict region=us-east-1 active=true idle_for=0s grace=24h0m0s reasons="2 active watch(es)"`) {
		t.Errorf("log:\n%s", h.log())
	}
}

// TestClaimOnlyAfterGrace: idle for less than the grace is waiting; past it,
// the lease is claimed and the report runs.
func TestClaimOnlyAfterGrace(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if r := Tick(ctx, h.cfg(false), h.deps()); r.Outcome != OutcomeWaiting {
		t.Fatalf("first tick %+v", r)
	}
	h.advance(23 * time.Hour)
	if r := Tick(ctx, h.cfg(false), h.deps()); r.Outcome != OutcomeWaiting || r.IdleFor != 23*time.Hour {
		t.Fatalf("within the grace: %+v", r)
	}
	h.advance(2 * time.Hour)
	if r := Tick(ctx, h.cfg(false), h.deps()); r.Outcome != OutcomeReported {
		t.Fatalf("past the grace: %+v\n%s", r, h.log())
	}
}

// TestGraceSlack is lagotto#356: the run a whole number of ticks after the
// one that started the idle clock can measure the region idle for a little
// under the grace. Within GraceSlack (six minutes, a tenth of the idle
// cadence's hour) of the grace it reports (and claims) on time, rather than
// a tick later; further short, it waits. The idle line says the slack.
func TestGraceSlack(t *testing.T) {
	if GraceSlack != 6*time.Minute {
		t.Fatalf("GraceSlack %s; want a tenth of the idle cadence's hour", GraceSlack)
	}
	for _, tc := range []struct {
		name  string
		short time.Duration // how far short of the grace the run measures
		want  Outcome
	}{
		{"a few hundred ms short (scheduler jitter)", 300 * time.Millisecond, OutcomeReported},
		{"exactly the slack short", GraceSlack, OutcomeReported},
		{"just past the slack", GraceSlack + time.Millisecond, OutcomeWaiting},
		{"a tick short", time.Hour, OutcomeWaiting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			if r := Tick(ctx, h.cfg(false), h.deps()); r.Outcome != OutcomeWaiting {
				t.Fatalf("first tick %+v", r)
			}
			h.advance(24*time.Hour - tc.short)
			r := Tick(ctx, h.cfg(false), h.deps())
			if r.Outcome != tc.want || r.Err != nil {
				t.Fatalf("%s short of the grace: %+v\n%s", tc.short, r, h.log())
			}
			want := "active=false idle_for=" + (24*time.Hour - tc.short).Round(time.Second).String() + " grace=24h0m0s slack=6m0s"
			if !strings.Contains(h.log(), want) {
				t.Errorf("the idle line does not give the slack (%q):\n%s", want, h.log())
			}
		})
	}
	// A grace under two slacks (a live check's LAGOTTO_IDLE_GRACE) gets
	// half its length.
	for grace, want := range map[time.Duration]time.Duration{24 * time.Hour: 6 * time.Minute, 12 * time.Minute: 6 * time.Minute,
		10 * time.Minute: 5 * time.Minute, time.Minute: 30 * time.Second} {
		if c := (Config{Grace: grace}); c.slack() != want || c.due() != grace-want {
			t.Errorf("grace %s: slack %s, due %s; want slack %s", grace, c.slack(), c.due(), want)
		}
	}
}

// TestGraceSlackLateFirstRun is lagotto#356 as the poller meets it: the
// hourly runs are scheduled on the hour, but each observes some way after
// its scheduled time (delivery, a cold start, the reads before the Observe,
// throttled retries). The run that starts the idle clock observes 70 s
// late, and the run 24 h later 3 s late, so that run measures 23h58m53s:
// short of the grace by more than the minute #356 first allowed, which
// waited a whole run more and reported at 25 h. Every run before it waits;
// it reports, and its claim takes the lease.
func TestGraceSlackLateFirstRun(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	scheduled := h.clock() // run 0's scheduled time
	runAt := func(k int, late time.Duration) Result {
		t.Helper()
		h.advance(scheduled.Add(time.Duration(k)*time.Hour + late).Sub(h.clock()))
		return Tick(ctx, h.cfg(false), h.deps())
	}
	if r := runAt(0, 70*time.Second); r.Outcome != OutcomeWaiting || r.Err != nil {
		t.Fatalf("run 0: %+v", r)
	}
	for k := 1; k < 24; k++ {
		if r := runAt(k, 3*time.Second); r.Outcome != OutcomeWaiting || r.Err != nil {
			t.Fatalf("run %d, idle for %s: %+v\n%s", k, r.IdleFor, r, h.log())
		}
	}
	r := runAt(24, 3*time.Second)
	if r.IdleFor != 24*time.Hour-67*time.Second {
		t.Fatalf("run 24 measured %s idle; want 23h58m53s", r.IdleFor)
	}
	if r.Outcome != OutcomeReported || r.Err != nil {
		t.Fatalf("run 24, 67 s short of the grace, did not report: %+v\n%s", r, h.log())
	}
	for _, want := range []string{"idle_for=23h58m53s grace=24h0m0s slack=6m0s", "claim=ok"} {
		if !strings.Contains(h.log(), want) {
			t.Errorf("no %q in the log:\n%s", want, h.log())
		}
	}
}

// TestPostClaimRecheckReleases: a watch appears between the verdict and the
// claim's re-read. The teardown re-reads after claiming, finds it, and gives
// the lease back without planning anything.
func TestPostClaimRecheckReleases(t *testing.T) {
	h := newHarness(t)
	h.table.Hook = func(_ context.Context, op string) {
		if op == "UpdateItem" { // Claim is the only UpdateItem before the re-read
			h.src.Update(region, func(r *inventory.Region) { r.ActiveWatches = 1 })
		}
	}
	r := h.tickPastGrace(t, false)
	if r.Outcome != OutcomeReleased || r.Plan != nil {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
	if it := h.item(t); it.State != lifecycle.StateActive || it.Lease != nil || !it.IdleSince.IsZero() {
		t.Errorf("after the release: %+v", it)
	}
	if !strings.Contains(h.log(), `lease=released reason="active after the claim: 1 active watch(es)"`) {
		t.Errorf("log:\n%s", h.log())
	}
	if strings.Contains(h.log(), "phase=") {
		t.Errorf("planned after finding activity:\n%s", h.log())
	}
}

// TestPostClaimUnreadableIsActive: a footprint read failing after the claim
// counts as activity: released, nothing planned.
func TestPostClaimUnreadableIsActive(t *testing.T) {
	h := newHarness(t)
	h.src.Fail(region+" Topic", errors.New("AccessDenied: sns:GetTopicAttributes"))
	r := h.tickPastGrace(t, false)
	if r.Outcome != OutcomeReleased || !strings.Contains(h.log(), "could not read the topic") {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
}

// ---- report mode ------------------------------------------------------------

var rowRE = regexp.MustCompile(`^idle-teardown REPORT region=us-east-1 phase=(\w+(?:-\w+)?) `)

// TestReportDeletesNothingAndLogsThePlan is the report-mode contract: zero
// deletes, zero Scheduler calls, the lease taken and given back (never
// finished, the table never closed), and every step of the plan logged,
// the self-removal jobs with their offsets. Nothing account-wide is in the
// plan: each is listed as left for the CLI (lagotto#340).
func TestReportDeletesNothingAndLogsThePlan(t *testing.T) {
	h := newHarness(t)
	r := h.tickPastGrace(t, false)
	if r.Outcome != OutcomeReported || r.Err != nil {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
	if ev := h.ev.list(); len(ev) != 0 {
		t.Fatalf("report mode called %v", ev)
	}
	if n := h.table.Calls("DeleteTable") + h.table.Calls("DeleteItem"); n != 0 {
		t.Errorf("report mode finished the lease or closed the table (%d calls)", n)
	}
	if it := h.item(t); it.State != lifecycle.StateActive || it.Lease != nil {
		t.Errorf("lease not given back: %+v", it)
	}
	log := h.log()
	const cli = `reason="left for the CLI: account-wide: the CLI removes it once no poller is left (lagotto#340)"`
	for _, want := range []string{
		// direct: tables, bucket, topic.
		"phase=direct outcome=would-delete type=AWS::DynamoDB::Table resource_region=us-east-1 name=\"lagotto-watches\"",
		"phase=direct outcome=would-delete type=AWS::DynamoDB::Table resource_region=us-east-1 name=\"lagotto-match-history\"",
		"phase=direct outcome=would-delete type=AWS::S3::Bucket",
		"phase=direct outcome=would-delete type=AWS::SNS::Topic",
		// self: checked by the guard, removed by jobs.
		"phase=self outcome=would-delete type=AWS::Lambda::Function",
		"phase=self outcome=would-delete type=AWS::Logs::LogGroup",
		// final: its own rate schedule, then lagotto's group.
		"phase=final outcome=would-delete type=AWS::Scheduler::Schedule resource_region=us-east-1 name=\"lagotto-capacity-poller\"",
		"phase=final outcome=would-delete type=AWS::Scheduler::ScheduleGroup resource_region=us-east-1 name=\"lagotto\"",
		// everything account-wide, left for the CLI.
		"phase=kept outcome=kept type=AWS::IAM::Role resource_region=global name=\"lagotto-capacity-poller-role\" arn=arn:aws:iam::123456789012:role/lagotto-capacity-poller-role " + cli,
		"phase=kept outcome=kept type=AWS::IAM::Role resource_region=global name=\"lagotto-capacity-poller-scheduler-invoke\"",
		"phase=kept outcome=kept type=AWS::IAM::Role resource_region=global name=\"lagotto-instance-role\"",
		"phase=kept outcome=kept type=AWS::IAM::InstanceProfile resource_region=global name=\"lagotto-instance-role\"",
		"phase=kept outcome=kept type=AWS::IAM::ManagedPolicy",
		// the jobs, the log group's first, the function's (the commit) last,
		// both due after the poller's next hourly run.
		"phase=one-shot name=lagotto-teardown-log-group offset=+1h47m0s at=2026-11-17T13:48:00Z group=lagotto-teardown target=arn:aws:scheduler:::aws-sdk:cloudwatchlogs:deleteLogGroup input={\"LogGroupName\":\"/aws/lambda/lagotto-capacity-poller\"}",
		"phase=one-shot name=lagotto-teardown-function offset=+1h32m0s at=2026-11-17T13:33:00Z group=lagotto-teardown target=arn:aws:scheduler:::aws-sdk:lambda:deleteFunction input={\"FunctionName\":\"lagotto-capacity-poller\"}",
		// the summary.
		"idle-teardown REPORT region=us-east-1 would_delete=9 kept=5 failed=0 one_shots=2 lease=released",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q", want)
		}
	}
	if strings.Contains(log, "outcome=would-delete type=AWS::IAM") || strings.Contains(log, "last_region") {
		t.Error("the poller plans something account-wide")
	}
	// Order: kept, self (checked first), direct, one-shots, final, summary.
	var phases []string
	for _, l := range strings.Split(log, "\n") {
		if m := rowRE.FindStringSubmatch(l); m != nil && (len(phases) == 0 || phases[len(phases)-1] != m[1]) {
			phases = append(phases, m[1])
		}
	}
	if got := strings.Join(phases, ","); got != "kept,self,direct,one-shot,final" {
		t.Errorf("phases logged in order %s", got)
	}
	if t.Failed() {
		t.Logf("log:\n%s", log)
	}
}

// TestReportOtherRegionsDoNotMatter: another region's state changes nothing
// in this region's plan; the poller reads only its own region.
func TestReportOtherRegionsDoNotMatter(t *testing.T) {
	h := newHarness(t)
	h.src.SetRegion(inventorytest.Deployed("us-west-2", acct))
	r := h.tickPastGrace(t, false)
	if r.Outcome != OutcomeReported {
		t.Fatalf("result %+v", r)
	}
	log := h.log()
	if strings.Contains(log, "us-west-2") || !strings.Contains(log, "would_delete=9 kept=5 failed=0 one_shots=2 lease=released") {
		t.Errorf("log:\n%s", log)
	}
	if n := h.src.Reads("global EnabledRegions") + h.src.Reads("us-west-2 Topic"); n != 0 {
		t.Errorf("read other regions (%d reads)", n)
	}
}

// TestReportGuardStillApplies: a log group recreated untagged (lagotto#326's
// live evidence) is refused by the guard, and the function's job still
// plans the log group's removal with it.
func TestReportGuardStillApplies(t *testing.T) {
	h := newHarness(t)
	h.src.Update(region, func(r *inventory.Region) { r.LogGroup.Tags = nil })
	r := h.tickPastGrace(t, false)
	if r.Outcome != OutcomeReported {
		t.Fatalf("result %+v", r)
	}
	log := h.log()
	if !strings.Contains(log, "phase=self outcome=kept type=AWS::Logs::LogGroup") ||
		!strings.Contains(log, "name=lagotto-teardown-log-group offset=+1h47m0s") {
		t.Errorf("log:\n%s", log)
	}
}

// ---- reap mode (lagotto#328: the poller's mode) -----------------------------

// TestReapHandsOffItsOwnRemoval: deletes the direct phase, never its own
// function or log group and nothing account-wide, creates the jobs (the
// function's, the commit, last), then deletes its own rate schedule and
// group last, and finishes the lease and closes the table.
func TestReapHandsOffItsOwnRemoval(t *testing.T) {
	h := newHarness(t)
	r := h.tickPastGrace(t, true)
	if r.Outcome != OutcomeReaped || r.Err != nil {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
	ev := h.ev.list()
	joined := strings.Join(ev, "\n")
	for _, never := range []string{"delete " + region + " function", "delete " + region + " loggroup", "delete global"} {
		if strings.Contains(joined, never) {
			t.Errorf("%s:\n%s", never, joined)
		}
	}
	idx := func(s string) int {
		for i, e := range ev {
			if e == s {
				return i
			}
		}
		t.Errorf("no event %q in\n%s", s, joined)
		return -1
	}
	logJob, fnJob := idx("create one-shot lagotto-teardown/lagotto-teardown-log-group"), idx("create one-shot lagotto-teardown/lagotto-teardown-function")
	if idx("delete us-east-1 table lagotto-watches") > idx("create group lagotto-teardown tags=5") || logJob > fnJob ||
		fnJob > idx("delete us-east-1 schedule lagotto/lagotto-capacity-poller") ||
		idx("delete us-east-1 schedule lagotto/lagotto-capacity-poller") > idx("delete us-east-1 group lagotto") {
		t.Errorf("order:\n%s", joined)
	}
	if len(h.sched.inputs) != 2 {
		t.Fatalf("%d jobs", len(h.sched.inputs))
	}
	for _, in := range h.sched.inputs {
		if in.ActionAfterCompletion != schedulertypes.ActionAfterCompletionDelete || aws.ToString(in.GroupName) != runtimeiam.TeardownScheduleGroup ||
			aws.ToString(in.Target.RoleArn) != runtimeiam.SchedulerInvokeRoleARN("aws", acct) || !strings.HasPrefix(aws.ToString(in.Target.Arn), "arn:aws:scheduler:::aws-sdk:") ||
			in.FlexibleTimeWindow.Mode != schedulertypes.FlexibleTimeWindowModeOff {
			t.Errorf("job %s: %+v", aws.ToString(in.Name), in)
		}
	}
	if _, ok, _ := h.client.Get(context.Background(), Tool, region); ok {
		t.Error("the lease was not finished")
	}
	if n := h.table.Calls("DeleteTable"); n != 1 {
		t.Errorf("the lifecycle table was not closed (%d DeleteTable)", n)
	}
}

// refusing is a Deleter that refuses arn at the re-check (footprint.Refuse):
// the step is recorded refused, with no error.
type refusing struct {
	fp.Deleter
	arn string
}

func (r refusing) Describe(ctx context.Context, res fp.Resource) (fp.Resource, error) {
	if res.ARN == r.arn {
		return fp.Resource{}, fp.Refuse("in use: the test says so")
	}
	return r.Deleter.Describe(ctx, res)
}

// TestReapLeavesARefusedRegionForLater (libs#99): a step refused is left
// for now (in use, changed since the plan, or refused by its deleter), not
// for good, so the region is not done. Refused among the direct deletes,
// the poller commits nothing and gives the lease back, and its next run
// tries again; among the final ones, after the commit, it rolls its jobs
// back and finishes nothing.
func TestReapLeavesARefusedRegionForLater(t *testing.T) {
	for _, tc := range []struct {
		phase, arn string
		outcome    Outcome
	}{
		{"direct", inventory.TableARN(region, acct, "lagotto-watches"), OutcomeReleased},
		{"final", inventory.ScheduleARN(region, acct, "lagotto", deploy.PollerScheduleName), OutcomeFailed},
	} {
		h := newHarness(t)
		prev := execute
		execute = func(ctx context.Context, p *fp.Plan, m fp.Mode, d fp.Deleter, l *lifecycle.Lease) (*fp.Result, error) {
			return prev(ctx, p, m, refusing{d, tc.arn}, l)
		}
		r := h.tickPastGrace(t, true)
		execute = prev
		ev := strings.Join(h.ev.list(), "\n")
		if r.Outcome != tc.outcome || r.committed || !strings.Contains(h.log(), "left for now (refused): ") {
			t.Errorf("%s: %+v\n%s", tc.phase, r, h.log())
		}
		if strings.Contains(ev, "delete "+region+" group lagotto") || h.table.Calls("DeleteTable") != 0 {
			t.Errorf("%s: finished the region: %s", tc.phase, ev)
		}
		if it := h.item(t); it.Lease != nil {
			t.Errorf("%s: the lease was not given back: %+v", tc.phase, it)
		}
		switch tc.phase {
		case "direct":
			if len(h.sched.inputs) != 0 || !strings.Contains(h.log(), "not committing the region's removal") {
				t.Errorf("direct: %d jobs\n%s", len(h.sched.inputs), h.log())
			}
		case "final":
			if !strings.Contains(ev, "delete one-shot lagotto-teardown/lagotto-teardown-function") {
				t.Errorf("final: the jobs were not rolled back:\n%s", ev)
			}
		}
	}
}

// TestReapResumesOnConflict: a teardown that crashed after creating its jobs
// runs again; the group's ConflictException is success, and a job that is
// there (with the earlier run's time) is deleted and created again at this
// run's, so it still fires after the poller's next run.
func TestReapResumesOnConflict(t *testing.T) {
	h := newHarness(t)
	h.sched.conflict = map[string]bool{"group": true, FunctionJobName: true}
	if r := h.tickPastGrace(t, true); r.Outcome != OutcomeReaped || r.Err != nil {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
	joined := strings.Join(h.ev.list(), "\n")
	if !strings.Contains(joined, "create one-shot lagotto-teardown/lagotto-teardown-function\ndelete one-shot lagotto-teardown/lagotto-teardown-function\ncreate one-shot lagotto-teardown/lagotto-teardown-function") {
		t.Errorf("not recreated:\n%s", joined)
	}
}

// TestReapStopsOnJobFailure: a job that cannot be created gives the lease
// back before the poller deletes its own schedule.
func TestReapStopsOnJobFailure(t *testing.T) {
	h := newHarness(t)
	h.sched.err = errors.New("AccessDenied: scheduler:CreateSchedule")
	r := h.tickPastGrace(t, true)
	if r.Outcome != OutcomeFailed {
		t.Fatalf("result %+v", r)
	}
	if strings.Contains(strings.Join(h.ev.list(), "\n"), "lagotto-capacity-poller") {
		t.Errorf("deleted its own schedule after a failed job: %v", h.ev.list())
	}
	if it := h.item(t); it.Lease != nil || it.State != lifecycle.StateActive {
		t.Errorf("lease not given back: %+v", it)
	}
}

// TestReapStopsOnLostLease: a creator takes the lease over (it went stale
// mid-teardown); the next heartbeat fails and nothing more is deleted.
func TestReapStopsOnLostLease(t *testing.T) {
	h := newHarness(t)
	creator, err := lifecycle.New(lifecycle.Options{
		DynamoDB: func(string) (lifecycle.API, error) { return h.table, nil },
		Owner:    "alice",
		Now:      func() time.Time { return h.clock().Add(time.Hour) }, // the lease looks stale to it
	})
	if err != nil {
		t.Fatal(err)
	}
	deletes := 0
	h.table.Hook = func(ctx context.Context, op string) {
		if op != "UpdateItem" {
			return
		}
		if deletes++; deletes == 3 { // the claim, a heartbeat, then the creator
			if err := creator.MarkActive(ctx, Tool, region); err != nil {
				t.Errorf("creator: %v", err)
			}
		}
	}
	r := h.tickPastGrace(t, true)
	if r.Outcome != OutcomeLeaseLost || !errors.Is(r.Err, lifecycle.ErrLeaseLost) {
		t.Fatalf("result %+v\n%s", r, h.log())
	}
	if n := len(h.ev.list()); n > 1 || len(h.sched.inputs) != 0 {
		t.Errorf("kept deleting after the lease was lost: %v", h.ev.list())
	}
}

// ---- the self-removal plan ----------------------------------------------------

func TestSelfRemovalPlanOffsets(t *testing.T) {
	jobs := SelfRemoval{Region: region, AccountID: acct, Function: true, LogGroup: true}.Plan(t0)
	want := []struct {
		name string
		off  time.Duration
	}{{"lagotto-teardown-log-group", 107 * time.Minute}, {FunctionJobName, 92 * time.Minute}}
	if len(jobs) != len(want) {
		t.Fatalf("%d jobs", len(jobs))
	}
	for i, w := range want {
		if jobs[i].Name != w.name || jobs[i].Offset != w.off || !jobs[i].At.Equal(t0.Add(w.off)) {
			t.Errorf("job %d = %+v, want %s at +%s", i, jobs[i], w.name, w.off)
		}
	}
	if FunctionOffset <= time.Hour {
		t.Error("the function's job is due before the poller's next hourly run")
	}
	if e := jobs[1].Expression(); e != "at(2026-11-16T13:32:00)" {
		t.Errorf("expression %s", e)
	}
	// Each gets a job only when set: a log group the guard keeps gets none
	// with the function's (the caller sets LogGroup for one with nothing
	// to judge, or none at all).
	if j := (SelfRemoval{Region: region, AccountID: acct, Function: true}).Plan(t0); len(j) != 1 || j[0].Name != FunctionJobName {
		t.Errorf("function only: %+v", j)
	}
	if j := (SelfRemoval{Region: region, AccountID: acct, LogGroup: true}).Plan(t0); len(j) != 1 || j[0].Name != "lagotto-teardown-log-group" {
		t.Errorf("log group only: %+v", j)
	}
	if j := (SelfRemoval{Region: region, AccountID: acct}).Plan(t0); len(j) != 0 {
		t.Errorf("nothing to remove: %+v", j)
	}
}

func TestCreateOneShotsIdempotent(t *testing.T) {
	ev := &events{}
	f := &fakeScheduler{e: ev, conflict: map[string]bool{"group": true, FunctionJobName: true}}
	jobs := SelfRemoval{Region: region, AccountID: acct, Function: true, LogGroup: true}.Plan(t0)
	var steps []string
	created, err := CreateOneShots(context.Background(), f, region, acct, t0, jobs, func(_ context.Context, s string) error {
		steps = append(steps, s)
		return nil
	})
	if err != nil || len(created) != 2 || len(steps) != 2 || len(f.inputs) != 3 {
		t.Fatalf("created %v steps %v err %v, %d creates", created, steps, err, len(f.inputs))
	}
	// A failed heartbeat stops before the next job.
	f.inputs = nil
	_, err = CreateOneShots(context.Background(), f, region, acct, t0, jobs, func(context.Context, string) error { return lifecycle.ErrLeaseLost })
	if !errors.Is(err, lifecycle.ErrLeaseLost) || len(f.inputs) != 0 {
		t.Errorf("err %v, %d jobs created", err, len(f.inputs))
	}
	// The earlier job cannot be deleted: the recreate fails, named.
	f = &fakeScheduler{e: ev, conflict: map[string]bool{"lagotto-teardown-log-group": true}, delErr: errors.New("AccessDenied")}
	created, err = CreateOneShots(context.Background(), f, region, acct, t0, jobs, nil)
	if err == nil || !strings.Contains(err.Error(), "recreate one-shot teardown job lagotto-teardown-log-group") || len(created) != 0 {
		t.Errorf("delete failing: %v %v", created, err)
	}
	// Gone already: the create is tried again.
	f = &fakeScheduler{e: ev, conflict: map[string]bool{"lagotto-teardown-log-group": true},
		delErr: &schedulertypes.ResourceNotFoundException{Message: aws.String("gone")}}
	if _, err = CreateOneShots(context.Background(), f, region, acct, t0, jobs, nil); err == nil || !strings.Contains(err.Error(), "create one-shot teardown job lagotto-teardown-log-group") {
		t.Errorf("still conflicting after a NotFound delete: %v", err)
	}
}

// ---- MarkActive -------------------------------------------------------------

func TestMarkActive(t *testing.T) {
	ctx := context.Background()
	table := lifecycletest.New()
	// The creator marked it more than the mark bound ago: libs v0.58.0's
	// Claim (the holder's, below) refuses a younger MarkActive.
	c, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil }, Owner: "alice",
		Now: func() time.Time { return time.Now().Add(-(lifecycle.DefaultMarkBound + time.Minute)) }})
	if err := MarkActive(ctx, c, region, "create watch w-1"); err != nil {
		t.Fatal(err)
	}
	if it, ok, _ := c.Get(ctx, Tool, region); !ok || it.Epoch != 1 || it.State != lifecycle.StateActive {
		t.Errorf("item %+v", it)
	}

	// A live teardown lease for the whole wait: refused, clearly.
	holder, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil }, Owner: "lagotto-poller/us-east-1"})
	if _, _, err := holder.Observe(ctx, Tool, region, false); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Claim(ctx, Tool, region, 0); err != nil {
		t.Fatal(err)
	}
	blocked, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil },
		Sleep: func(context.Context, time.Duration) error { return nil }})
	err := MarkActive(ctx, blocked, region, "create watch w-2")
	var tip *TeardownInProgressError
	if !errors.As(err, &tip) || !errors.Is(err, lifecycle.ErrWaitTimeout) {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{"refusing to create watch w-2", "being torn down in us-east-1", "lagotto-poller/us-east-1", "Nothing was created"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal lacks %q: %v", want, err)
		}
	}

	// IAM that refuses the table: ErrLeaseUnavailable, on which every
	// creator refuses (lagotto#363), with the fix its caller is given.
	denied := lifecycletest.New()
	denied.Err = func(string, any) error { return &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "no"} }
	d, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return denied, nil }})
	if err := MarkActive(ctx, d, region, "x"); !errors.Is(err, ErrLeaseUnavailable) {
		t.Errorf("AccessDenied: %v", err)
	}
	_, err = Mark(ctx, d, region, "create watch w-3")
	for fix, mentions := range map[string][]string{
		LeaseFix:       {"lagotto setup", "lagotto-cli-user", "Then run this again"},
		PollerLeaseFix: {"lagotto setup", "lagotto-runtime-policy", "'lagotto deploy' does not write that policy"},
	} {
		refusal := LeaseRefusal(err, "create watch w-3", fix)
		if !errors.Is(refusal, ErrLeaseUnavailable) {
			t.Errorf("the refusal is not ErrLeaseUnavailable: %v", refusal)
		}
		for _, want := range append([]string{"refusing to create watch w-3", "not accessible in us-east-1", "Nothing was created",
			"invisible to lagotto's teardowns", "lagotto#363", fix}, mentions...) {
			if !strings.Contains(refusal.Error(), want) {
				t.Errorf("refusal lacks %q: %v", want, refusal)
			}
		}
	}
	// Anything else refuses.
	broken := lifecycletest.New()
	broken.Err = func(string, any) error { return errors.New("network down") }
	b, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return broken, nil }})
	if err := MarkActive(ctx, b, region, "x"); err == nil || errors.Is(err, ErrLeaseUnavailable) || !strings.Contains(err.Error(), "Nothing was created") {
		t.Errorf("other failure: %v", err)
	}
}

// ---- the poller's deleters ----------------------------------------------------

// TestPollerDeletersRefuseItself: the AWS deleters the poller runs with refuse
// its own function and log group, and everything account-wide (lagotto's
// instance role and profile included, lagotto#340), before any AWS call.
func TestPollerDeletersRefuseItself(t *testing.T) {
	d := PollerDeleters(aws.Config{Region: region}, acct, "", "", "")
	ctx := context.Background()
	rd := d.Region(region)
	if _, err := rd.DeletePollerFunction(ctx); !errors.Is(err, ErrSelfDelete) {
		t.Errorf("function: %v", err)
	}
	if _, err := rd.DeletePollerLogGroup(ctx, region); !errors.Is(err, ErrSelfDelete) {
		t.Errorf("log group: %v", err)
	}
	for _, role := range []string{runtimeiam.RoleName, runtimeiam.SchedulerInvokeRoleName, runtimeiam.InstanceRoleName, "team-gpu"} {
		if _, err := d.Account.DeleteRole(ctx, role); !errors.Is(err, ErrSelfDelete) {
			t.Errorf("role %s: %v", role, err)
		}
	}
	for _, p := range []string{runtimeiam.InstanceRoleName, "team-gpu"} {
		if _, err := d.Account.DeleteInstanceProfile(ctx, p); !errors.Is(err, ErrSelfDelete) {
			t.Errorf("profile %s: %v", p, err)
		}
	}
	if _, err := d.Account.DeletePolicy(ctx); !errors.Is(err, ErrSelfDelete) {
		t.Errorf("policy: %v", err)
	}
	if d.Region(region) != rd {
		t.Error("a region's deleter is not reused")
	}
}

func TestPhaseOf(t *testing.T) {
	r := func(typ, name, arn string) Phase {
		p, _ := PhaseOf(fpResource(typ, name, arn))
		return p
	}
	if r(inventory.TypeSchedule, "lagotto-teardown-function", inventory.ScheduleARN(region, acct, runtimeiam.TeardownScheduleGroup, "lagotto-teardown-function")) != PhaseCLI {
		t.Error("a pending teardown job is the poller's to delete")
	}
	if r(inventory.TypeSchedule, "lagotto-launch-sl-1", inventory.ScheduleARN(region, acct, "lagotto", "lagotto-launch-sl-1")) != PhaseDirect {
		t.Error("a launch schedule is not direct")
	}
	if r(inventory.TypeSchedule, deploy.PollerScheduleName, inventory.ScheduleARN(region, acct, "lagotto", deploy.PollerScheduleName)) != PhaseFinal {
		t.Error("the rate schedule is not final")
	}
	if r(inventory.TypeRole, runtimeiam.RoleName, "") != PhaseCLI || r(inventory.TypeFunction, "f", "") != PhaseSelf ||
		r(inventory.TypeLogGroup, "g", "") != PhaseSelf {
		t.Error("its own function or log group is not a job's, or its role is not the CLI's")
	}
	if r(inventory.TypeStack, "lagotto", "") != PhaseCLI || r(inventory.TypeCapacityReservation, "cr", "") != PhaseCLI {
		t.Error("the poller deletes a stack or a reservation")
	}
}

func fpResource(typ, name, arn string) fp.Resource {
	return fp.Resource{Type: typ, Name: name, ARN: arn}
}

func (f *fakeScheduler) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	f.e.add("delete one-shot %s/%s", aws.ToString(in.GroupName), aws.ToString(in.Name))
	if f.delErr != nil {
		return nil, f.delErr
	}
	delete(f.conflict, aws.ToString(in.Name)) // gone: a create no longer conflicts
	return &scheduler.DeleteScheduleOutput{}, nil
}
