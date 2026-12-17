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
// This gate takes each deleter the poller's idle teardown runs and every
// action reachable from it, and requires the runtime policy to allow that
// action on the resource the deleter works on. A deleter that reaches a
// service with no resource listed below fails, so a new call is placed, not
// passed.

// teardownDeleter is one deleter and the resources, by IAM service prefix,
// its calls must be allowed on. An action passes when the policy allows it on
// at least one of its service's resources: S3's bucket actions are allowed on
// the bucket and its object actions on the objects, and neither on the other.
type teardownDeleter struct {
	fn        string
	resources map[string][]string
}

func teardownDeleters() []teardownDeleter {
	const region = "us-east-1"
	regional := func(service, resource string) string { return RegionalARN("aws", service, tdAccount, resource) }
	bucket := "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-" + region
	sched := func(r string) []string {
		return []string{regional("scheduler", r)}
	}
	return []teardownDeleter{
		{"(*github.com/spore-host/lagotto/pkg/deploy.Deployer).DeleteArtifactBucket",
			map[string][]string{"s3": {bucket, bucket + "/capacity-poller_lambda_linux_arm64.zip"}}},
		{"(*github.com/spore-host/lagotto/pkg/deploy.Deployer).DeleteAlertsTopic",
			map[string][]string{"sns": {regional("sns", "lagotto-capacity-alerts")}}},
		{"(*github.com/spore-host/lagotto/pkg/watcher.Store).DeleteTable",
			map[string][]string{"dynamodb": {
				regional("dynamodb", "table/lagotto-watches"),
				regional("dynamodb", "table/lagotto-match-history"),
				regional("dynamodb", "table/lagotto-scheduled-launches"),
			}}},
		{"(*github.com/spore-host/lagotto/pkg/deploy.Deployer).DeleteSchedule",
			map[string][]string{"scheduler": append(sched("schedule/lagotto/lagotto-capacity-poller"),
				sched("schedule/lagotto-teardown/lagotto-teardown-function")...)}},
		{"(*github.com/spore-host/lagotto/pkg/deploy.Deployer).DeleteScheduleGroup",
			map[string][]string{"scheduler": sched("schedule-group/lagotto")}},
		{"github.com/spore-host/lagotto/pkg/idle.CreateOneShots",
			map[string][]string{
				"scheduler": append(sched("schedule-group/lagotto-teardown"),
					sched("schedule/lagotto-teardown/lagotto-teardown-function")...),
				"iam": {SchedulerInvokeRoleARN("aws", tdAccount)},
				// The lease heartbeat it runs before each job (its before).
				"dynamodb": {regional("dynamodb", "table/"+LifecycleTableName)},
			}},
	}
}

// teardownResourceProblems is the gate's decision for one deleter, separated
// from the loading so it is tested on its own.
func teardownResourceProblems(fn string, actions []string, resources map[string][]string, grants []Grant) []string {
	var problems []string
	for _, action := range actions {
		service, _, _ := strings.Cut(action, ":")
		rs, ok := resources[service]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s calls %s, and this gate lists no %s resource for it: "+
				"add the resource it acts on to teardownDeleters", fn, action, service))
			continue
		}
		allowed := false
		for _, r := range rs {
			allowed = allowed || Allows(grants, action, r)
		}
		if !allowed {
			problems = append(problems, fmt.Sprintf("%s calls %s, which the runtime policy does not allow on %v: "+
				"grant it there, or the poller's reap fails on it (lagotto#372)", fn, action, rs))
		}
	}
	return problems
}

func TestPollerTeardownDeletersAreGrantedOnTheirResources(t *testing.T) {
	prog := loadPollerProgram(t)
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	grants := mustGrants(t, doc)
	for _, d := range teardownDeleters() {
		fn, err := prog.Func(d.fn)
		if err != nil {
			t.Errorf("%v", err)
			continue
		}
		inv := prog.Calls([]*ssa.Function{fn}, nil)
		for _, u := range inv.Unmapped {
			t.Errorf("%s makes an AWS call that cannot be mapped to an IAM action: %s", d.fn, u)
		}
		actions := inv.Sorted()
		if len(actions) == 0 {
			t.Errorf("%s reaches no AWS action; the discovery is broken", d.fn)
		}
		for _, p := range teardownResourceProblems(d.fn, actions, d.resources, grants) {
			t.Error(p)
		}
	}
}

// TestTeardownResourceProblemsDecision pins the rule, including the
// lagotto#372 case: an action granted on another resource does not pass.
func TestTeardownResourceProblemsDecision(t *testing.T) {
	bucket := "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-us-east-1"
	grants := []Grant{
		{Effect: "Allow", Action: "s3:ListBucket", Resource: "arn:aws:s3:::lagotto-fsx-*"},
		{Effect: "Allow", Action: "s3:DeleteBucket", Resource: "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*"},
		{Effect: "Allow", Action: "s3:DeleteObject", Resource: "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*/*"},
	}
	res := map[string][]string{"s3": {bucket, bucket + "/k"}}

	if p := teardownResourceProblems("f", []string{"s3:DeleteBucket", "s3:DeleteObject"}, res, grants); len(p) != 0 {
		t.Errorf("granted actions reported problems: %v", p)
	}
	p := teardownResourceProblems("f", []string{"s3:ListBucket"}, res, grants)
	if len(p) != 1 || !strings.Contains(p[0], "s3:ListBucket") {
		t.Errorf("s3:ListBucket granted only on lagotto-fsx-* passed for the artifact bucket: %v", p)
	}
	p = teardownResourceProblems("f", []string{"sns:DeleteTopic"}, res, grants)
	if len(p) != 1 || !strings.Contains(p[0], "lists no sns resource") {
		t.Errorf("an action of an unlisted service passed: %v", p)
	}
	sort.Strings(p)
}
