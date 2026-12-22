package runtimeiam

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
)

var updateTeardownPolicyGolden = flag.Bool("update-teardown-policy", false, "rewrite "+teardownPolicyGolden)

// teardownPolicyGolden is SchedulerTeardownPolicyDocument for a fixed account,
// pretty-printed.
const teardownPolicyGolden = "testdata/teardown-policy.golden.json"

const tdAccount = "123456789012"

// TestSchedulerTeardownPolicyGolden pins the invoke role's teardown policy
// (#325). Regenerate with
// `go test ./pkg/runtimeiam -run TestSchedulerTeardownPolicyGolden -args -update-teardown-policy`.
func TestSchedulerTeardownPolicyGolden(t *testing.T) {
	doc, err := SchedulerTeardownPolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, []byte(doc), "", "  "); err != nil {
		t.Fatal(err)
	}
	pretty.WriteByte('\n')
	if *updateTeardownPolicyGolden {
		if err := os.WriteFile(teardownPolicyGolden, pretty.Bytes(), 0o644); err != nil { //nolint:gosec // a test fixture in the repository
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(teardownPolicyGolden)
	if err != nil {
		t.Fatalf("read %s: %v (generate it with -update-teardown-policy)", teardownPolicyGolden, err)
	}
	if !bytes.Equal(pretty.Bytes(), want) {
		t.Errorf("the teardown policy changed; review and regenerate %s with -update-teardown-policy.\ngot:\n%s", teardownPolicyGolden, pretty.String())
	}
}

func TestSchedulerTeardownPolicyNeedsAccount(t *testing.T) {
	if _, err := SchedulerTeardownPolicyDocument("aws", ""); err == nil {
		t.Error("an empty account was accepted")
	}
}

// allowsOn returns, for each action the doc Allows, the sorted resources it is
// allowed on.
func allowsOn(t *testing.T, doc string) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, g := range mustGrants(t, doc) {
		if strings.EqualFold(g.Effect, "Allow") {
			out[g.Action] = append(out[g.Action], g.Resource)
		}
	}
	for a := range out {
		sort.Strings(out[a])
	}
	return out
}

func hasAll(have []string, want ...string) bool {
	set := map[string]bool{}
	for _, h := range have {
		set[h] = true
	}
	for _, w := range want {
		if !set[w] {
			return false
		}
	}
	return true
}

// TestPollerTeardownGrants (#325): every grant the poller needs to tear itself
// down, on exactly lagotto's resources.
func TestPollerTeardownGrants(t *testing.T) {
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := allowsOn(t, doc)
	table := func(n string) string { return RegionalARN("aws", "dynamodb", tdAccount, "table/"+n) }
	tables := []string{table("lagotto-watches"), table("lagotto-match-history"), table("lagotto-scheduled-launches")}
	lease := table("spore-host-lifecycle")
	bucket := "arn:aws:s3:::lagotto-lambda-" + tdAccount + "-*"
	topic := RegionalARN("aws", "sns", tdAccount, "lagotto-capacity-alerts")

	want := map[string][]string{
		"dynamodb:DeleteTable":        append(append([]string{}, tables...), lease),
		"dynamodb:ListTagsOfResource": append(append([]string{}, tables...), lease),
		"dynamodb:DescribeTable":      append(append([]string{}, tables...), lease),
		"dynamodb:CreateTable":        {lease},
		"dynamodb:TagResource":        {lease},
		"dynamodb:GetItem":            {lease},
		"dynamodb:PutItem":            {lease},
		"dynamodb:UpdateItem":         {lease},
		"dynamodb:DeleteItem":         {lease},
		"dynamodb:ConditionCheckItem": {lease},
		"dynamodb:Scan":               {lease},
		"s3:ListBucket":               {bucket},
		"s3:GetBucketTagging":         {bucket},
		"s3:ListBucketVersions":       {bucket},
		"s3:DeleteBucket":             {bucket},
		"s3:DeleteObject":             {bucket + "/*"},
		"s3:DeleteObjectVersion":      {bucket + "/*"},
		"sns:DeleteTopic":             {topic},
		"scheduler:DeleteSchedule": {
			RegionalARN("aws", "scheduler", tdAccount, "schedule/lagotto/*"),
			RegionalARN("aws", "scheduler", tdAccount, "schedule/lagotto-teardown/*"),
		},
		"scheduler:DeleteScheduleGroup": {RegionalARN("aws", "scheduler", tdAccount, "schedule-group/lagotto")},
		"scheduler:CreateSchedule":      {RegionalARN("aws", "scheduler", tdAccount, "schedule/lagotto-teardown/*")},
		"scheduler:CreateScheduleGroup": {RegionalARN("aws", "scheduler", tdAccount, "schedule-group/lagotto-teardown")},
		"scheduler:TagResource":         {RegionalARN("aws", "scheduler", tdAccount, "schedule-group/lagotto-teardown")},
	}
	for action, resources := range want {
		if !hasAll(got[action], resources...) {
			t.Errorf("%s is granted on %v, want at least %v", action, got[action], resources)
		}
	}

	// The destructive ones reach nothing else.
	exact := map[string]bool{
		"dynamodb:DeleteTable": true, "dynamodb:CreateTable": true, "s3:DeleteBucket": true, "s3:DeleteObject": true,
		"s3:DeleteObjectVersion": true, "sns:DeleteTopic": true, "scheduler:DeleteScheduleGroup": true,
		"scheduler:CreateScheduleGroup": true,
	}
	for action := range exact {
		w := append([]string{}, want[action]...)
		sort.Strings(w)
		if fmt.Sprint(got[action]) != fmt.Sprint(w) {
			t.Errorf("%s is granted on %v, want exactly %v", action, got[action], w)
		}
	}
	// PassRole for the teardown jobs is the existing grant: the invoke role
	// only, to the Scheduler service only.
	for _, g := range mustGrants(t, doc) {
		if g.Action == "iam:PassRole" && g.Resource == SchedulerInvokeRoleARN("aws", tdAccount) &&
			!strings.Contains(g.Condition, `"scheduler.amazonaws.com"`) {
			t.Errorf("PassRole on the invoke role lost its Scheduler condition: %s", g)
		}
	}
}

// TestPollerReadsLagottoStacks (lagotto#368): the poller reads the stack a
// resource's stack tags name when it is named lagotto* (a migrated
// `lagotto-prod` as well as `lagotto`), in any region, by ID or name: the
// pattern the lagotto-cli-user policy reads (cliiam
// TestPollerReadsTheCLIUsersStacks). A grant on `lagotto` alone kept a
// deleted lagotto-prod's region and the poller roles forever. It reads no
// other stack, whose parameters and outputs it does not need: a stack of
// another name stays kept, the safe direction. It may only read: no other
// CloudFormation action, and no other account's stacks.
func TestPollerReadsLagottoStacks(t *testing.T) {
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	grants := mustGrants(t, doc)
	stack := func(acct, region, name string) string {
		return "arn:aws:cloudformation:" + region + ":" + acct + ":stack/" + name + "/0f2c1e30-1111-2222-3333-444455556666"
	}
	for s, reads := range map[string]bool{
		stack(tdAccount, "us-east-1", "lagotto"):        true,
		stack(tdAccount, "us-east-1", "lagotto-prod"):   true,
		stack(tdAccount, "eu-west-1", "lagotto-prod"):   true,
		stack(tdAccount, "us-west-2", "lagottostaging"): true,
		stack(tdAccount, "us-west-2", "capacity-watch"): false,
		stack(tdAccount, "us-east-1", "my-lagotto"):     false,
		stack("210987654321", "us-east-1", "lagotto"):   false,
	} {
		if got := Allows(grants, "cloudformation:DescribeStacks", s); got != reads {
			t.Errorf("the poller may read %s: %t, want %t", s, got, reads)
		}
		for _, a := range []string{"cloudformation:DeleteStack", "cloudformation:UpdateStack", "cloudformation:CreateStack",
			"cloudformation:SetStackPolicy", "cloudformation:ListStackResources", "cloudformation:GetTemplate"} {
			if Allows(grants, a, s) {
				t.Errorf("the poller is allowed %s on %s", a, s)
			}
		}
	}
}

// TestPreStackReadPolicyLacksOnlyTheStackRead (lagotto#368): a runtime
// policy from before lagotto#368, which read only `stack/lagotto/*` in the
// footprint's shared statement, is reported as lacking that one read, so
// `lagotto doctor` names the grant `lagotto setup` adds and nothing else.
func TestPreStackReadPolicyLacksOnlyTheStackRead(t *testing.T) {
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		Version   string
		Statement []map[string]any
	}
	if err := json.Unmarshal([]byte(doc), &p); err != nil {
		t.Fatal(err)
	}
	// Rebuild the pre-#368 statement: DescribeStacks and stack/lagotto/* in
	// the shared one, beside lambda:ListTags.
	var kept []map[string]any
	moved := false
	for _, st := range p.Statement {
		if fmt.Sprint(st["Action"]) == "[cloudformation:DescribeStacks]" {
			moved = true
			continue
		}
		kept = append(kept, st)
	}
	shared := false
	for _, st := range kept {
		acts, _ := st["Action"].([]any)
		if !strings.Contains(fmt.Sprint(acts), "lambda:ListTags") {
			continue
		}
		res, _ := st["Resource"].([]any)
		st["Action"] = append(acts, "cloudformation:DescribeStacks")
		st["Resource"] = append(res, "arn:aws:cloudformation:*:"+tdAccount+":stack/lagotto/*")
		shared = true
	}
	if !moved || !shared {
		t.Fatalf("the policy's layout changed (DescribeStacks statement %t, shared statement %t)", moved, shared)
	}
	p.Statement = kept
	old, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	diff, err := DiffRuntimePolicy(string(old), "us-east-1", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	if got := DistinctActions(diff.Missing); fmt.Sprint(got) != "[cloudformation:DescribeStacks]" {
		t.Errorf("a pre-#368 policy lacks %v, want only cloudformation:DescribeStacks: %v", got, diff.Missing)
	}
}

// TestPollerCannotDeleteAnythingAccountWide: no IAM role, profile or policy
// of lagotto's is in reach of the poller's IAM writes, nor of its teardown
// jobs' (the invoke role's) (lagotto#340): the CLI removes them.
func TestPollerCannotDeleteAnythingAccountWide(t *testing.T) {
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := SchedulerTeardownPolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	iamARN := func(kind, name string) string { return "arn:aws:iam::" + tdAccount + ":" + kind + "/" + name }
	targets := []string{RoleARN("aws", tdAccount), SchedulerInvokeRoleARN("aws", tdAccount), iamARN("role", InstanceRoleName),
		iamARN("instance-profile", InstanceRoleName), iamARN("policy", "lagotto-cli-user")}
	for who, d := range map[string]string{"the poller": doc, "the teardown jobs": jobs} {
		grants := mustGrants(t, d)
		for _, r := range targets {
			for _, a := range []string{"iam:DeleteRole", "iam:DeleteRolePolicy", "iam:DetachRolePolicy", "iam:PutRolePolicy",
				"iam:RemoveRoleFromInstanceProfile", "iam:DeleteInstanceProfile", "iam:DeletePolicy", "iam:DeletePolicyVersion"} {
				if Allows(grants, a, r) {
					t.Errorf("%s is allowed %s on %s", who, a, r)
				}
			}
		}
	}
}

// TestSchedulerTeardownGrants: the invoke role's teardown policy deletes the
// poller function and its log group, and nothing else.
func TestSchedulerTeardownGrants(t *testing.T) {
	doc, err := SchedulerTeardownPolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	got := allowsOn(t, doc)
	logGroup := "arn:aws:logs:*:" + tdAccount + ":log-group:/aws/lambda/lagotto-capacity-poller"
	want := map[string][]string{
		"lambda:DeleteFunction": {"arn:aws:lambda:*:" + tdAccount + ":function:lagotto-capacity-poller"},
		"logs:DeleteLogGroup":   {logGroup, logGroup + ":*"},
	}
	if len(got) != len(want) {
		t.Errorf("the teardown policy allows %v, want exactly %v", got, want)
	}
	for action, resources := range want {
		if fmt.Sprint(got[action]) != fmt.Sprint(resources) {
			t.Errorf("%s is granted on %v, want exactly %v", action, got[action], resources)
		}
	}
	if Allows(mustGrants(t, doc), "iam:DeleteRole", SchedulerInvokeRoleARN("aws", tdAccount)) {
		t.Error("the teardown policy lets the invoke role delete itself")
	}
}

// TestGuardDeniesOnBothRoles (#325): both roles carry the explicit Deny on
// spore-host:role=service resources and on writes to spawn's permissions
// boundary, with a key of the global aws: namespace (valid on every service).
func TestGuardDeniesOnBothRoles(t *testing.T) {
	runtime, err := PolicyDocumentFor("aws", tdAccount, Authorizations{InstanceRoles: []string{"my-role"}})
	if err != nil {
		t.Fatal(err)
	}
	teardown, err := SchedulerTeardownPolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	boundary := "arn:aws:iam::" + tdAccount + ":policy/spore-host/spawn-instance-boundary"
	for name, doc := range map[string]string{RoleName: runtime, SchedulerInvokeRoleName + "/" + SchedulerTeardownPolicyName: teardown} {
		var service, boundaryWrites int
		for _, g := range mustGrants(t, doc) {
			if !strings.EqualFold(g.Effect, "Deny") {
				continue
			}
			switch {
			case isServiceGuard(g):
				service++
				if g.Condition != `{"StringEquals":{"aws:ResourceTag/spore-host:role":"service"}}` {
					t.Errorf("%s: service guard condition = %s", name, g.Condition)
				}
			case g.Resource == boundary && g.Condition == "":
				boundaryWrites++
			default:
				t.Errorf("%s: unexpected Deny %s", name, g)
			}
		}
		if service != 1 {
			t.Errorf("%s: %d spore-host:role=service Deny statements, want 1", name, service)
		}
		grants := mustGrants(t, doc)
		for _, a := range []string{"iam:CreatePolicyVersion", "iam:DeletePolicy", "iam:DeletePolicyVersion",
			"iam:SetDefaultPolicyVersion", "iam:TagPolicy", "iam:UntagPolicy"} {
			if !deniedOn(grants, a, boundary) {
				t.Errorf("%s: %s on the boundary is not denied", name, a)
			}
		}
		if deniedOn(grants, "iam:GetPolicy", boundary) || deniedOn(grants, "iam:GetPolicyVersion", boundary) {
			t.Errorf("%s: reading the boundary is denied; only writes should be", name)
		}
		if boundaryWrites == 0 {
			t.Errorf("%s: no boundary Deny", name)
		}
	}
}

// deniedOn reports whether an unconditioned Deny in grants matches.
func deniedOn(grants []Grant, action, resource string) bool {
	for _, g := range grants {
		if strings.EqualFold(g.Effect, "Deny") && g.Condition == "" &&
			wildcardMatchFold(g.Action, action) && wildcardMatch(g.Resource, resource) {
			return true
		}
	}
	return false
}

// TestServiceGuardDoesNotBlindTheEvaluators: the guard is Action "*" on
// Resource "*", so read as an unconditional Deny it would make doctor and
// watch's role check report every grant missing. It only matches resources
// lagotto never tags; any other Deny still wins (the revert case).
func TestServiceGuardDoesNotBlindTheEvaluators(t *testing.T) {
	doc, err := PolicyDocument("aws", tdAccount, nil)
	if err != nil {
		t.Fatal(err)
	}
	grants := mustGrants(t, doc)
	table := RegionalARN("aws", "dynamodb", tdAccount, "table/lagotto-watches")
	if !Allows(grants, "dynamodb:PutItem", table) {
		t.Error("the service guard is read as denying lagotto's own table")
	}
	if missing := MissingInstanceRoleGrants(grants, "aws", tdAccount, InstanceRoleName); len(missing) != 0 {
		t.Errorf("the service guard blocks passing lagotto's instance role: %v", missing)
	}
	diff, err := DiffRuntimePolicy(doc, "us-east-1", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	if !diff.Empty() {
		t.Errorf("the policy drifts from itself: missing %v, extra %v", diff.MissingSummary(), diff.ExtraSummary())
	}

	other := append(append([]Grant{}, grants...), Grant{Effect: "Deny", Action: "*", Resource: "*",
		Condition: `{"StringEquals":{"aws:ResourceTag/other":"x"}}`})
	if Allows(other, "dynamodb:PutItem", table) {
		t.Error("a Deny that is not the service guard no longer wins")
	}
}

// maxRoleInlineChars is IAM's limit on the combined size of a role's inline
// policies, counted without whitespace.
const maxRoleInlineChars = 10240

// runtimePolicyHeadroom is the room the runtime policy must leave under
// maxRoleInlineChars with the generous authorizations below. It was 1500 until
// spawn's VPC Block Public Access reads (#387) took the policy to 8872
// characters there, 1368 under the limit.
const runtimePolicyHeadroom = 1300

// TestRolePoliciesFitTheInlineLimit: PutRolePolicy fails once a role's inline
// policies together pass 10,240 characters. The poller role, with a generous
// set of authorizations, and the invoke role's two policies, each leave room.
func TestRolePoliciesFitTheInlineLimit(t *testing.T) {
	var roles, sm []string
	for i := 0; i < 10; i++ {
		roles = append(roles, fmt.Sprintf("authorized-instance-role-%02d", i))
		sm = append(sm, fmt.Sprintf("arn:aws:iam::%s:role/service-role/sagemaker-execution-%02d", tdAccount, i))
	}
	runtime, err := PolicyDocumentFor("aws", tdAccount, Authorizations{InstanceRoles: roles, SageMakerRoles: sm})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(runtime); n > maxRoleInlineChars-runtimePolicyHeadroom {
		t.Errorf("the runtime policy is %d characters with 10 instance and 10 SageMaker roles, within %d of IAM's %d",
			n, runtimePolicyHeadroom, maxRoleInlineChars)
	}
	invoke, err := SchedulerInvokePolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	teardown, err := SchedulerTeardownPolicyDocument("aws", tdAccount)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(invoke) + len(teardown); n > maxRoleInlineChars-1500 {
		t.Errorf("the invoke role's policies are %d characters, within 1500 of IAM's %d", n, maxRoleInlineChars)
	}
	t.Logf("runtime policy %d chars; invoke role %d + %d chars", len(runtime), len(invoke), len(teardown))
}
