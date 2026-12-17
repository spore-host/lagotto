package deploy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"gopkg.in/yaml.v3"

	cfn "github.com/spore-host/lagotto/deployment/cloudformation"
	"github.com/spore-host/lagotto/pkg/pollcadence"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

var (
	testFnARN   = PollerFunctionARN(testRegion, testAccount)
	testRoleARN = schedulerInvokeRoleARN("us-east-1", testAccount)
)

// liveSchedule returns a GetScheduleOutput matching the desired shape, in the
// given state.
func liveSchedule(state schedulertypes.ScheduleState) *scheduler.GetScheduleOutput {
	return &scheduler.GetScheduleOutput{
		Name:               strptr(PollerScheduleName),
		Description:        strptr(pollerScheduleDescription),
		ScheduleExpression: strptr(pollerScheduleExpression),
		FlexibleTimeWindow: &schedulertypes.FlexibleTimeWindow{Mode: schedulertypes.FlexibleTimeWindowModeOff},
		GroupName:          strptr("default"),
		State:              state,
		Target: &schedulertypes.Target{
			Arn:     strptr(testFnARN),
			RoleArn: strptr(testRoleARN),
		},
	}
}

// TestEnsurePollerSchedule_CreatesEnabledIdleWhenAbsent (lagotto#348): on a
// fresh deploy nothing is watching yet, so the schedule starts at the idle
// cadence, hourly, but ENABLED: the poller is the region's idle backstop, and
// one that never runs never judges its region idle, so nothing removes it.
// `lagotto watch` sets it to every 5 minutes.
func TestEnsurePollerSchedule_CreatesEnabledIdleWhenAbsent(t *testing.T) {
	fsc := &fakeScheduler{getErr: &schedulertypes.ResourceNotFoundException{}}
	d, _ := testDeployer(nil, nil, fsc)

	action, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN)
	if err != nil {
		t.Fatalf("EnsurePollerSchedule: %v", err)
	}
	if action != ActionCreated {
		t.Errorf("action = %q, want %q", action, ActionCreated)
	}
	if len(fsc.createCalls) != 1 {
		t.Fatalf("CreateSchedule called %d times, want 1", len(fsc.createCalls))
	}
	c := fsc.createCalls[0]
	if c.State != schedulertypes.ScheduleStateEnabled {
		t.Errorf("State = %q, want ENABLED on create (lagotto#348)", c.State)
	}
	if aws.ToString(c.Name) != PollerScheduleName {
		t.Errorf("Name = %q, want %q", aws.ToString(c.Name), PollerScheduleName)
	}
	if aws.ToString(c.ScheduleExpression) != "rate(1 hour)" {
		t.Errorf("ScheduleExpression = %q, want rate(1 hour), the idle cadence", aws.ToString(c.ScheduleExpression))
	}
	if c.FlexibleTimeWindow == nil || c.FlexibleTimeWindow.Mode != schedulertypes.FlexibleTimeWindowModeOff {
		t.Errorf("FlexibleTimeWindow = %+v, want Mode OFF", c.FlexibleTimeWindow)
	}
	if c.Target == nil || aws.ToString(c.Target.Arn) != testFnARN || aws.ToString(c.Target.RoleArn) != testRoleARN {
		t.Errorf("Target = %+v, want arn %q role %q", c.Target, testFnARN, testRoleARN)
	}
	if aws.ToString(c.Description) == "" {
		t.Error("Description is empty; the template set one")
	}
	if len(fsc.updateCalls) != 0 {
		t.Errorf("UpdateSchedule called %d times on a create, want 0", len(fsc.updateCalls))
	}
}

// TestEnsurePollerSchedule_EnabledAndConvergedIssuesNoCall is one of the two
// highest-value tests in this change. An ENABLED schedule (a live watch is being
// polled) whose every other field already matches must produce NO API call at
// all — in particular no UpdateSchedule that could carry a state.
func TestEnsurePollerSchedule_EnabledAndConvergedIssuesNoCall(t *testing.T) {
	fsc := &fakeScheduler{getOut: liveSchedule(schedulertypes.ScheduleStateEnabled)}
	d, _ := testDeployer(nil, nil, fsc)

	action, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN)
	if err != nil {
		t.Fatalf("EnsurePollerSchedule: %v", err)
	}
	if action != ActionUnchanged {
		t.Errorf("action = %q, want %q", action, ActionUnchanged)
	}
	if len(fsc.updateCalls) != 0 {
		t.Errorf("UpdateSchedule called %d times against a converged ENABLED schedule, want 0", len(fsc.updateCalls))
	}
	if len(fsc.createCalls) != 0 {
		t.Errorf("CreateSchedule called %d times against an existing schedule, want 0", len(fsc.createCalls))
	}
}

// TestEnsurePollerSchedule_PreservesEnabledStateOnUpdate is the other one, and
// the single most valuable guarantee in #154: `lagotto deploy` must NEVER be able
// to turn off a running poller. The state is owned out of band
// (cmd/pollschedule.go's enablePollSchedule, cmd/extend.go, and the poller's own
// self-disable), so a convergence update has to pass the CURRENT state through —
// never the template's literal DISABLED.
func TestEnsurePollerSchedule_PreservesEnabledStateOnUpdate(t *testing.T) {
	cur := liveSchedule(schedulertypes.ScheduleStateEnabled)
	cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:some-stale-target")
	fsc := &fakeScheduler{getOut: cur}
	d, _ := testDeployer(nil, nil, fsc)

	action, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN)
	if err != nil {
		t.Fatalf("EnsurePollerSchedule: %v", err)
	}
	if action != ActionConfigUpdated {
		t.Errorf("action = %q, want %q", action, ActionConfigUpdated)
	}
	if len(fsc.updateCalls) != 1 {
		t.Fatalf("UpdateSchedule called %d times, want 1", len(fsc.updateCalls))
	}
	u := fsc.updateCalls[0]
	if u.State != schedulertypes.ScheduleStateEnabled {
		t.Errorf("UpdateSchedule State = %q, want ENABLED preserved — deploy must never disable a running poller", u.State)
	}
	if aws.ToString(u.Target.Arn) != testFnARN {
		t.Errorf("Target.Arn = %q, want the corrected %q", aws.ToString(u.Target.Arn), testFnARN)
	}
	if aws.ToString(u.Target.RoleArn) != testRoleARN {
		t.Errorf("Target.RoleArn = %q, want %q", aws.ToString(u.Target.RoleArn), testRoleARN)
	}
	// A full PUT: every required field must be resupplied or it is dropped.
	if aws.ToString(u.ScheduleExpression) != pollerScheduleExpression {
		t.Errorf("ScheduleExpression = %q", aws.ToString(u.ScheduleExpression))
	}
	if u.FlexibleTimeWindow == nil || u.FlexibleTimeWindow.Mode != schedulertypes.FlexibleTimeWindowModeOff {
		t.Errorf("FlexibleTimeWindow = %+v", u.FlexibleTimeWindow)
	}
}

// TestEnsurePollerSchedule_SwitchesOnADisabledSchedule (lagotto#348): a
// schedule found DISABLED (an older deploy that was never watched, or a poller
// older than #323 that went idle) is switched on, at the normal cadence
// whatever cadence it had, and the action says so. Its other fields
// converged, that is the only change; drifted too, one UpdateSchedule does
// both. A deploy never writes DISABLED.
func TestEnsurePollerSchedule_SwitchesOnADisabledSchedule(t *testing.T) {
	for _, tc := range []struct {
		name       string
		drift      bool
		expr       string
		wantAction string
	}{
		{"converged otherwise", false, pollerScheduleExpression, actionEnabled},
		{"drifted too", true, pollerScheduleExpression, ActionConfigUpdated + ", " + actionEnabled},
		{"at the idle cadence", false, pollcadence.IdleExpression, actionEnabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur := liveSchedule(schedulertypes.ScheduleStateDisabled)
			cur.ScheduleExpression = strptr(tc.expr)
			if tc.drift {
				cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
			}
			fsc := &fakeScheduler{getOut: cur}
			d, _ := testDeployer(nil, nil, fsc)

			action, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN)
			if err != nil {
				t.Fatalf("EnsurePollerSchedule: %v", err)
			}
			if action != tc.wantAction {
				t.Errorf("action = %q, want %q", action, tc.wantAction)
			}
			if len(fsc.updateCalls) != 1 {
				t.Fatalf("UpdateSchedule called %d times, want 1", len(fsc.updateCalls))
			}
			u := fsc.updateCalls[0]
			if u.State != schedulertypes.ScheduleStateEnabled {
				t.Errorf("State = %q, want ENABLED (lagotto#348)", u.State)
			}
			// The normal cadence, whatever was read: it never slows a watch
			// armed meanwhile; the poller's first run slows it to hourly.
			if got := aws.ToString(u.ScheduleExpression); got != pollcadence.NormalExpression {
				t.Errorf("ScheduleExpression = %q, want %q", got, pollcadence.NormalExpression)
			}
			if aws.ToString(u.Target.Arn) != testFnARN {
				t.Errorf("Target.Arn = %q, want %q", aws.ToString(u.Target.Arn), testFnARN)
			}
		})
	}
}

// TestEnsurePollerSchedule_NeverSlowsAWatchArmedMeanwhile is the race the
// lagotto#348 review found. A deploy reads the poller schedule at the idle
// cadence (DISABLED, left so by an old poller; or ENABLED, slowed by an idle
// one). Before the deploy writes, `lagotto watch` arms it: it bumps the epoch
// and sets it ENABLED at the normal cadence (pkg/arm's ArmPollSchedule:
// re-read, then pollcadence.SetFrom). The deploy's write (a switch-on, a
// config update, a move out of the default group) must not put back the
// cadence it read, which would leave the new watch polled hourly: a deploy
// writes the normal cadence over any schedule it found.
func TestEnsurePollerSchedule_NeverSlowsAWatchArmedMeanwhile(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group string
		state schedulertypes.ScheduleState
		drift bool
	}{
		{"a DISABLED schedule, switched on", "lagotto", schedulertypes.ScheduleStateDisabled, false},
		{"a DISABLED schedule that drifted, switched on and updated", "lagotto", schedulertypes.ScheduleStateDisabled, true},
		{"an idle schedule that drifted, updated", "lagotto", schedulertypes.ScheduleStateEnabled, true},
		{"an idle schedule in the default group, moved", "default", schedulertypes.ScheduleStateEnabled, false},
		{"a DISABLED schedule in the default group, moved", "default", schedulertypes.ScheduleStateDisabled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cur := liveSchedule(tc.state)
			cur.ScheduleExpression = strptr(pollcadence.IdleExpression)
			if tc.drift {
				cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
			}
			sc := &fakeScheduler{groupExists: true, schedules: map[string]*scheduler.GetScheduleOutput{tc.group: cur}}
			armed := false
			sc.beforeWrite = func() {
				// lagotto watch, between the deploy's read and its write.
				if _, err := pollcadence.Set(ctx, sc, PollerScheduleName, pollcadence.NormalExpression); err != nil {
					t.Fatalf("arming: %v", err)
				}
				armed = true
			}
			d, _ := testDeployer(nil, nil, sc)
			if _, err := d.EnsurePollerSchedule(ctx, testFnARN, testRoleARN); err != nil {
				t.Fatalf("EnsurePollerSchedule: %v", err)
			}
			if !armed {
				t.Fatal("the deploy wrote nothing, so the race was not run")
			}
			got := sc.schedules[schedgroup.Name]
			if got == nil || len(sc.schedules) != 1 {
				t.Fatalf("schedules after the deploy: %v", sc.schedules)
			}
			if !pollcadence.At(got, pollcadence.NormalExpression) {
				t.Errorf("the watch armed during the deploy is polled at %s (%s); want ENABLED at %s",
					aws.ToString(got.ScheduleExpression), got.State, pollcadence.NormalExpression)
			}
		})
	}
}

// TestEnsurePollerSchedule_NeverWritesDisabled: whatever state and cadence a
// deploy finds, and whichever path it takes (create, converge, move, a raced
// create), it never writes DISABLED, so a read made stale by a watch that
// enabled the schedule meanwhile cannot switch the poller off.
func TestEnsurePollerSchedule_NeverWritesDisabled(t *testing.T) {
	for _, st := range []schedulertypes.ScheduleState{schedulertypes.ScheduleStateEnabled, schedulertypes.ScheduleStateDisabled} {
		for _, expr := range []string{pollcadence.NormalExpression, pollcadence.IdleExpression, "rate(10 minutes)"} {
			cur := liveSchedule(st)
			cur.ScheduleExpression = strptr(expr)
			cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
			fsc := &fakeScheduler{getOut: cur}
			d, _ := testDeployer(nil, nil, fsc)
			if _, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN); err != nil {
				t.Fatalf("%s %s: %v", st, expr, err)
			}
			for _, u := range fsc.updateCalls {
				if u.State != schedulertypes.ScheduleStateEnabled {
					t.Errorf("%s %s: UpdateSchedule State %q", st, expr, u.State)
				}
			}
			for _, c := range fsc.createCalls {
				if c.State != schedulertypes.ScheduleStateEnabled {
					t.Errorf("%s %s: CreateSchedule State %q", st, expr, c.State)
				}
			}
		}
	}
}

// TestEnsurePollerSchedule_RoundTripsUserTweaks: UpdateSchedule is a full PUT, so
// anything not resupplied is silently dropped. A user's own target Input, retry
// policy, DLQ, timezone, group, CMK, dates and action-after-completion must
// survive a convergence update.
func TestEnsurePollerSchedule_RoundTripsUserTweaks(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	cur := liveSchedule(schedulertypes.ScheduleStateEnabled)
	cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
	cur.Target.Input = strptr(`{"hand":"written"}`)
	cur.Target.RetryPolicy = &schedulertypes.RetryPolicy{MaximumRetryAttempts: aws.Int32(3)}
	cur.Target.DeadLetterConfig = &schedulertypes.DeadLetterConfig{Arn: strptr("arn:aws:sqs:us-east-1:123456789012:dlq")}
	cur.ScheduleExpressionTimezone = strptr("America/New_York")
	cur.GroupName = strptr("my-group")
	cur.KmsKeyArn = strptr("arn:aws:kms:us-east-1:123456789012:key/abc")
	cur.StartDate = &start
	cur.EndDate = &end
	cur.ActionAfterCompletion = schedulertypes.ActionAfterCompletionNone

	fsc := &fakeScheduler{getOut: cur}
	d, _ := testDeployer(nil, nil, fsc)
	if _, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN); err != nil {
		t.Fatalf("EnsurePollerSchedule: %v", err)
	}
	if len(fsc.updateCalls) != 1 {
		t.Fatalf("UpdateSchedule called %d times, want 1", len(fsc.updateCalls))
	}
	u := fsc.updateCalls[0]
	if aws.ToString(u.Target.Input) != `{"hand":"written"}` {
		t.Errorf("Target.Input dropped: %q", aws.ToString(u.Target.Input))
	}
	if u.Target.RetryPolicy == nil || aws.ToInt32(u.Target.RetryPolicy.MaximumRetryAttempts) != 3 {
		t.Errorf("Target.RetryPolicy dropped: %+v", u.Target.RetryPolicy)
	}
	if u.Target.DeadLetterConfig == nil {
		t.Error("Target.DeadLetterConfig dropped")
	}
	if aws.ToString(u.ScheduleExpressionTimezone) != "America/New_York" {
		t.Errorf("ScheduleExpressionTimezone dropped: %q", aws.ToString(u.ScheduleExpressionTimezone))
	}
	if aws.ToString(u.GroupName) != "my-group" {
		t.Errorf("GroupName dropped: %q", aws.ToString(u.GroupName))
	}
	if aws.ToString(u.KmsKeyArn) == "" {
		t.Error("KmsKeyArn dropped")
	}
	if u.StartDate == nil || !u.StartDate.Equal(start) || u.EndDate == nil || !u.EndDate.Equal(end) {
		t.Errorf("StartDate/EndDate dropped: %v / %v", u.StartDate, u.EndDate)
	}
	if u.ActionAfterCompletion != schedulertypes.ActionAfterCompletionNone {
		t.Errorf("ActionAfterCompletion dropped: %q", u.ActionAfterCompletion)
	}
}

// TestEnsurePollerSchedule_ConflictOnCreateFallsThroughToUpdate: two deploys
// racing, or a GetSchedule that lost a read race, make CreateSchedule answer
// ConflictException. That means "it already exists" — converge, don't error.
func TestEnsurePollerSchedule_ConflictOnCreateFallsThroughToUpdate(t *testing.T) {
	fsc := &conflictOnceScheduler{
		existing: liveSchedule(schedulertypes.ScheduleStateEnabled),
	}
	// The existing schedule has a stale target, so convergence must actually fire.
	fsc.existing.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
	d, _ := testDeployer(nil, nil, fsc)

	action, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN)
	if err != nil {
		t.Fatalf("a raced create must fall through to the update path, got %v", err)
	}
	if action != ActionConfigUpdated {
		t.Errorf("action = %q, want %q", action, ActionConfigUpdated)
	}
	if len(fsc.updateCalls) != 1 {
		t.Fatalf("UpdateSchedule called %d times, want 1", len(fsc.updateCalls))
	}
	if fsc.updateCalls[0].State != schedulertypes.ScheduleStateEnabled {
		t.Errorf("State = %q — even the raced path must preserve ENABLED", fsc.updateCalls[0].State)
	}
}

// conflictOnceScheduler answers the first GetSchedule with ResourceNotFound (so
// the create path is taken), the CreateSchedule with ConflictException, and every
// later GetSchedule with the existing schedule.
type conflictOnceScheduler struct {
	fakeScheduler
	existing *scheduler.GetScheduleOutput
}

// GetSchedule finds nothing in either group until the (conflicting) create,
// and then the schedule a racing deploy made in lagotto's group.
func (f *conflictOnceScheduler) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	f.getCalls++
	if len(f.createCalls) == 0 || aws.ToString(in.GroupName) != ScheduleGroupName {
		return nil, &schedulertypes.ResourceNotFoundException{}
	}
	return f.existing, nil
}

func (f *conflictOnceScheduler) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	f.createCalls = append(f.createCalls, in)
	return nil, &schedulertypes.ConflictException{Message: aws.String("Schedule lagotto-capacity-poller already exists")}
}

func TestEnsurePollerSchedule_GetErrorPropagates(t *testing.T) {
	fsc := &fakeScheduler{getErr: errors.New("AccessDeniedException")}
	d, _ := testDeployer(nil, nil, fsc)
	if _, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN); err == nil {
		t.Fatal("expected the AccessDenied to propagate")
	}
	if len(fsc.createCalls) != 0 {
		t.Error("a non-NotFound GetSchedule error must not be treated as absent")
	}
}

func TestEnsurePollerSchedule_CreateErrorPropagates(t *testing.T) {
	fsc := &fakeScheduler{
		getErr:    &schedulertypes.ResourceNotFoundException{},
		createErr: errors.New("ValidationException: bad target"),
	}
	d, _ := testDeployer(nil, nil, fsc)
	if _, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN); err == nil {
		t.Error("expected the CreateSchedule failure to propagate")
	}
}

// TestScheduleDiffers_IgnoresState documents that State is outside this
// comparison: convergePollerSchedule only switches a schedule on.
func TestScheduleDiffers_IgnoresState(t *testing.T) {
	for _, st := range []schedulertypes.ScheduleState{
		schedulertypes.ScheduleStateEnabled, schedulertypes.ScheduleStateDisabled,
	} {
		if scheduleDiffers(liveSchedule(st), testFnARN, testRoleARN) {
			t.Errorf("a converged schedule in state %s was reported as differing", st)
		}
	}
	cases := map[string]func(*scheduler.GetScheduleOutput){
		"expression":  func(s *scheduler.GetScheduleOutput) { s.ScheduleExpression = strptr("rate(10 minutes)") },
		"description": func(s *scheduler.GetScheduleOutput) { s.Description = strptr("something else") },
		"window mode": func(s *scheduler.GetScheduleOutput) {
			s.FlexibleTimeWindow = &schedulertypes.FlexibleTimeWindow{Mode: schedulertypes.FlexibleTimeWindowModeFlexible}
		},
		"nil window": func(s *scheduler.GetScheduleOutput) { s.FlexibleTimeWindow = nil },
		"target arn": func(s *scheduler.GetScheduleOutput) { s.Target.Arn = strptr("arn:aws:lambda:::function:other") },
		"role arn":   func(s *scheduler.GetScheduleOutput) { s.Target.RoleArn = strptr("arn:aws:iam::1:role/other") },
		"nil target": func(s *scheduler.GetScheduleOutput) { s.Target = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := liveSchedule(schedulertypes.ScheduleStateEnabled)
			mutate(s)
			if !scheduleDiffers(s, testFnARN, testRoleARN) {
				t.Errorf("a drifted %s was not detected", name)
			}
		})
	}
}

// TestEnsurePollerSchedule_IdleCadenceIsNotDrift (#323): an idle poller
// slowed its schedule to the idle cadence. That is not drift: a deploy leaves
// it alone. An update for another reason writes the normal cadence (the
// cadence it read may predate a watch armed since: lagotto#348), and the
// poller's next run slows it again.
func TestEnsurePollerSchedule_IdleCadenceIsNotDrift(t *testing.T) {
	cur := liveSchedule(schedulertypes.ScheduleStateEnabled)
	cur.ScheduleExpression = strptr(pollcadence.IdleExpression)
	if scheduleDiffers(cur, testFnARN, testRoleARN) {
		t.Error("the idle cadence was reported as drift")
	}

	cur.Target.Arn = strptr("arn:aws:lambda:us-east-1:123456789012:function:stale")
	fsc := &fakeScheduler{getOut: cur}
	d, _ := testDeployer(nil, nil, fsc)
	if _, err := d.EnsurePollerSchedule(context.Background(), testFnARN, testRoleARN); err != nil {
		t.Fatalf("EnsurePollerSchedule: %v", err)
	}
	if len(fsc.updateCalls) != 1 {
		t.Fatalf("UpdateSchedule called %d times, want 1", len(fsc.updateCalls))
	}
	if got := aws.ToString(fsc.updateCalls[0].ScheduleExpression); got != pollcadence.NormalExpression {
		t.Errorf("ScheduleExpression = %q, want the normal cadence", got)
	}
}

// TestDeletePollerSchedule_AbsentIsNotAnError: Teardown must be re-runnable.
func TestDeletePollerSchedule_AbsentIsNotAnError(t *testing.T) {
	fsc := &fakeScheduler{deleteErr: &schedulertypes.ResourceNotFoundException{}}
	d, _ := testDeployer(nil, nil, fsc)
	if err := d.deletePollerSchedule(context.Background(), ScheduleGroupName); err != nil {
		t.Errorf("deleting an absent schedule should be a no-op success, got %v", err)
	}

	fsc2 := &fakeScheduler{}
	d2, _ := testDeployer(nil, nil, fsc2)
	if err := d2.deletePollerSchedule(context.Background(), ScheduleGroupName); err != nil {
		t.Errorf("deletePollerSchedule: %v", err)
	}
	if fsc2.deleteCalls != 1 {
		t.Errorf("DeleteSchedule called %d times, want 1", fsc2.deleteCalls)
	}

	fsc3 := &fakeScheduler{deleteErr: errors.New("AccessDeniedException")}
	d3, _ := testDeployer(nil, nil, fsc3)
	if err := d3.deletePollerSchedule(context.Background(), ScheduleGroupName); err == nil {
		t.Error("a real delete failure must surface")
	}
}

// TestTemplateScheduleMatchesDeploy (lagotto#348): the CloudFormation
// template declares the poller schedule as `lagotto deploy` creates it:
// the same name and description, ENABLED at the idle cadence, with no
// flexible window. A template that declared it DISABLED left a stack never
// watched with a poller that never ran, and nothing ever judged that region
// idle. Its group stays the default one (see the template's comment).
func TestTemplateScheduleMatchesDeploy(t *testing.T) {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(cfn.StackTemplate), &doc); err != nil {
		t.Fatal(err)
	}
	props := yamlPath(&doc, "Resources", "CapacityPollerSchedule", "Properties")
	if props == nil {
		t.Fatal("the template has no CapacityPollerSchedule properties")
	}
	scalar := func(path ...string) string {
		if n := yamlPath(props, path...); n != nil {
			return n.Value
		}
		return ""
	}
	for _, c := range []struct{ field, got, want string }{
		{"Name", scalar("Name"), PollerScheduleName},
		{"Description", scalar("Description"), pollerScheduleDescription},
		{"ScheduleExpression", scalar("ScheduleExpression"), pollerScheduleCreateExpression},
		{"State", scalar("State"), string(schedulertypes.ScheduleStateEnabled)},
		{"FlexibleTimeWindow.Mode", scalar("FlexibleTimeWindow", "Mode"), string(schedulertypes.FlexibleTimeWindowModeOff)},
		{"GroupName", scalar("GroupName"), ""},
	} {
		if c.got != c.want {
			t.Errorf("template CapacityPollerSchedule %s = %q, want %q (as lagotto deploy creates it)", c.field, c.got, c.want)
		}
	}
}

// yamlPath walks mapping keys from n (a document or a mapping node).
func yamlPath(n *yaml.Node, keys ...string) *yaml.Node {
	if n != nil && n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		n = n.Content[0]
	}
	for _, k := range keys {
		if n == nil || n.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == k {
				next = n.Content[i+1]
				break
			}
		}
		n = next
	}
	return n
}
