package runtimeiam

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/ssa"
)

// The idle teardown's resource gate (lagotto#372).
//
// TestPollerPolicyCoversItsCalls checks actions, not resources: an action the
// policy grants on one resource passes it wherever the poller calls it. That
// let s3:ListBucket, granted on lagotto-fsx-* only, pass for the HeadBucket
// that starts the artifact bucket's delete, so the first live reap stopped on
// a 403 (dev account, 2026-12-17, lagotto#364). Report mode never calls the
// deleters, so no report showed it.
//
// This gate takes each step of the poller's idle teardown that calls AWS and
// lists, for every action reachable from it, each resource that action acts
// on. The runtime policy must allow the action on every one of them. A
// reachable action with no entry fails (place the new call), and so does an
// entry for an action no longer reachable (remove it).

// teardownStep is one entry point of the idle teardown and, by action, the
// resources its calls act on.
type teardownStep struct {
	fn      string
	actions map[string][]string
}

func teardownSteps() []teardownStep {
	regional := func(service, resource string) string { return RegionalARN("aws", service, tdAccount, resource) }
	const idlePkg = "github.com/spore-host/lagotto/pkg/idle"
	region := func(method string) string { return "(" + idlePkg + ".pollerRegion)." + method }

	tables := []string{
		regional("dynamodb", "table/lagotto-watches"),
		regional("dynamodb", "table/lagotto-match-history"),
		regional("dynamodb", "table/lagotto-scheduled-launches"),
	}
	lease := []string{regional("dynamodb", "table/"+LifecycleTableName)}
	bucket := []string{"arn:aws:s3:::lagotto-lambda-" + tdAccount + "-us-east-1"}
	objects := []string{bucket[0] + "/capacity-poller_lambda_linux_arm64.zip"}
	jobs := []string{
		regional("scheduler", "schedule/"+TeardownScheduleGroup+"/lagotto-teardown-function"),
		regional("scheduler", "schedule/"+TeardownScheduleGroup+"/lagotto-teardown-log-group"),
	}
	// ListSchedules has no resource-level permission.
	any := []string{"*"}
	leaseOps := func(extra map[string][]string) map[string][]string {
		m := map[string][]string{}
		for _, a := range []string{
			"dynamodb:ConditionCheckItem", "dynamodb:CreateTable", "dynamodb:DeleteItem", "dynamodb:DescribeTable",
			"dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:TagResource", "dynamodb:UpdateItem",
		} {
			m[a] = lease
		}
		for a, rs := range extra {
			m[a] = rs
		}
		return m
	}

	return []teardownStep{
		{region("DeleteTable"), map[string][]string{
			"dynamodb:DeleteTable":        tables,
			"dynamodb:DescribeTable":      tables,
			"dynamodb:ListTagsOfResource": tables,
		}},
		{region("DeleteArtifactBucket"), map[string][]string{
			"s3:ListBucket":          bucket, // HeadBucket
			"s3:GetBucketTagging":    bucket,
			"s3:ListBucketVersions":  bucket,
			"s3:DeleteBucket":        bucket,
			"s3:DeleteObject":        objects,
			"s3:DeleteObjectVersion": objects,
		}},
		{region("DeleteAlertsTopic"), map[string][]string{
			"sns:GetTopicAttributes": {regional("sns", "lagotto-capacity-alerts")},
			"sns:DeleteTopic":        {regional("sns", "lagotto-capacity-alerts")},
		}},
		// Every schedule the footprint lists for the direct and final phases
		// (inventory's Schedules: lagotto's groups, and lagotto-* in the
		// default one, where everything from before #324 is).
		{region("DeleteSchedule"), map[string][]string{
			"scheduler:DeleteSchedule": {
				regional("scheduler", "schedule/lagotto/lagotto-capacity-poller"),
				regional("scheduler", "schedule/lagotto/lagotto-launch-sl-1"),
				regional("scheduler", "schedule/default/lagotto-capacity-poller"),
				regional("scheduler", "schedule/default/lagotto-launch-sl-1"),
			},
		}},
		// DeleteScheduleGroup is also authorized as DeleteSchedule on the
		// group's schedules, which it deletes with it (libs#79; iamcoverage's
		// implied rules).
		{region("DeleteScheduleGroup"), map[string][]string{
			"scheduler:DeleteScheduleGroup": {regional("scheduler", "schedule-group/lagotto")},
			"scheduler:DeleteSchedule":      {regional("scheduler", "schedule/lagotto/lagotto-capacity-poller")},
			"scheduler:ListSchedules":       any,
		}},
		// The one-shot jobs, and the lease heartbeat run before each.
		{idlePkg + ".CreateOneShots", map[string][]string{
			"scheduler:CreateScheduleGroup": {regional("scheduler", "schedule-group/"+TeardownScheduleGroup)},
			"scheduler:CreateSchedule":      jobs,
			"scheduler:DeleteSchedule":      jobs,
			"iam:PassRole":                  {SchedulerInvokeRoleARN("aws", tdAccount)},
			"dynamodb:UpdateItem":           lease,
			"dynamodb:DeleteItem":           lease,
		}},
		{"(*" + idlePkg + ".run).rollback", leaseOps(map[string][]string{"scheduler:DeleteSchedule": jobs})},
		{idlePkg + ".cancelUncommittedJobs", leaseOps(map[string][]string{
			"scheduler:DeleteSchedule": jobs,
			"scheduler:ListSchedules":  any,
		})},
		// A torn-down region's lifecycle item, and its table once empty.
		{idlePkg + ".finishTornDown", leaseOps(map[string][]string{
			"dynamodb:Scan":            lease,
			"dynamodb:DeleteTable":     lease,
			"scheduler:DeleteSchedule": jobs,
		})},
	}
}

// teardownResourceProblems is the gate's decision for one step, separated
// from the loading so it is tested on its own.
func teardownResourceProblems(fn string, reached []string, actions map[string][]string, grants []Grant) []string {
	var problems []string
	seen := map[string]bool{}
	for _, action := range reached {
		seen[action] = true
		rs, ok := actions[action]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s calls %s, and this gate lists no resource for it: "+
				"add the resources it acts on to teardownSteps", fn, action))
			continue
		}
		for _, r := range rs {
			if !Allows(grants, action, r) {
				problems = append(problems, fmt.Sprintf("%s calls %s on %s, which the runtime policy does not allow: "+
					"grant it there, or the poller's reap fails on it (lagotto#372)", fn, action, r))
			}
		}
	}
	for action := range actions {
		if !seen[action] {
			problems = append(problems, fmt.Sprintf("%s no longer calls %s: remove the stale entry", fn, action))
		}
	}
	sort.Strings(problems)
	return problems
}

func TestPollerTeardownStepsAreGrantedOnTheirResources(t *testing.T) {
	prog := loadPollerProgram(t)
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	grants := mustGrants(t, doc)
	for _, s := range teardownSteps() {
		fn, err := prog.Func(s.fn)
		if err != nil {
			t.Errorf("%v", err)
			continue
		}
		inv := prog.Calls([]*ssa.Function{fn}, nil)
		for _, u := range inv.Unmapped {
			t.Errorf("%s makes an AWS call that cannot be mapped to an IAM action: %s", s.fn, u)
		}
		for _, p := range teardownResourceProblems(s.fn, inv.Sorted(), s.actions, grants) {
			t.Error(p)
		}
	}
}

// TestTeardownResourceProblemsDecision pins the rule, including the
// lagotto#372 case and the two a looser rule passed: an action granted on
// another resource, or on only some of the resources it acts on.
func TestTeardownResourceProblemsDecision(t *testing.T) {
	bucket := "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-us-east-1"
	lagottoSched := RegionalARN("aws", "scheduler", tdAccount, "schedule/lagotto/lagotto-capacity-poller")
	defaultSched := RegionalARN("aws", "scheduler", tdAccount, "schedule/default/lagotto-capacity-poller")
	grants := []Grant{
		{Effect: "Allow", Action: "s3:ListBucket", Resource: "arn:aws:s3:::lagotto-fsx-*"},
		{Effect: "Allow", Action: "s3:GetBucketTagging", Resource: "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*/*"},
		{Effect: "Allow", Action: "s3:DeleteBucket", Resource: "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*"},
		{Effect: "Allow", Action: "s3:DeleteObject", Resource: "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*/*"},
		{Effect: "Allow", Action: "scheduler:DeleteSchedule", Resource: RegionalARN("aws", "scheduler", tdAccount, "schedule/lagotto/*")},
	}
	actions := map[string][]string{
		"s3:DeleteBucket": {bucket},
		"s3:DeleteObject": {bucket + "/k"},
	}
	if p := teardownResourceProblems("f", []string{"s3:DeleteBucket", "s3:DeleteObject"}, actions, grants); len(p) != 0 {
		t.Errorf("granted actions reported problems: %v", p)
	}

	cases := []struct {
		name    string
		reached []string
		actions map[string][]string
		want    string
	}{
		{"granted on another bucket only (#372)", []string{"s3:ListBucket"},
			map[string][]string{"s3:ListBucket": {bucket}}, "s3:ListBucket on " + bucket},
		{"granted on the objects, called on the bucket", []string{"s3:GetBucketTagging"},
			map[string][]string{"s3:GetBucketTagging": {bucket}}, "s3:GetBucketTagging on " + bucket},
		{"granted on one of the resources it acts on", []string{"scheduler:DeleteSchedule"},
			map[string][]string{"scheduler:DeleteSchedule": {lagottoSched, defaultSched}}, "scheduler:DeleteSchedule on " + defaultSched},
		{"reached with no entry", []string{"sns:DeleteTopic"}, map[string][]string{}, "lists no resource"},
		{"an entry no longer reached", nil, map[string][]string{"s3:DeleteBucket": {bucket}}, "stale entry"},
	}
	for _, c := range cases {
		p := teardownResourceProblems("f", c.reached, c.actions, grants)
		if len(p) != 1 || !strings.Contains(p[0], c.want) {
			t.Errorf("%s: got %v, want one problem naming %q", c.name, p, c.want)
		}
	}
}
