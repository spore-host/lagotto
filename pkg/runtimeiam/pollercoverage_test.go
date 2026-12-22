package runtimeiam

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/spore-host/lagotto/internal/iamcoverage"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// The poller coverage gate (#242).
//
// The CLI gate (cmd TestCLIActionInventoryIsCurrent) documents what a USER's
// credentials need. Nothing checked the other principal: the hosted poller,
// which runs as RoleName with the policy PolicyDocument writes. The two drifted —
// spawn's launcher grew Terminate, FSx and S3 calls on the poller's path and the
// policy never followed, so an fsx_create watch launched an instance it could
// neither finish setting up nor terminate.
//
// This gate loads the capacity-poller Lambda (its main and the handler the
// Lambda runtime invokes), discovers every AWS action reachable from it with
// internal/iamcoverage (through lagotto, spawn and truffle), and fails when one
// is neither granted by PolicyDocument nor listed in pollerNotGranted with a
// reason. It checks ACTIONS, not resources or conditions: a grant gated on a
// tag still counts. The one exception is a grant gated on aws:CalledVia, which
// authorizes a call another service makes on the poller's behalf and never the
// poller's own call, so it is not counted.
//
// spawn's launch-time IAM setup (SetupSporedIAMRole) is cut out of the
// inventory (iamcoverage.SkipSpawnIAMSetup, #387). launcher.Provision runs it
// only when LaunchConfig.IamInstanceProfile is empty, and the poller always
// sets it (SpawnConfigFile.InstanceProfileName: an authorized role or
// lagotto's own, both provisioned by `lagotto setup`). Never granting what it
// calls is the point: a poller that can write a role's policy and pass the
// role launches with any permissions a stored watch asks for.
// TestPollerMakesNoIAMWrite holds the rest of the inventory to that. (Before
// #387 its IAM writes were listed one by one below; each spawn release that
// grew the setup grew the list, which is how the boundary's arrived.)

// pollerNotGranted are actions the poller's code can reach but the runtime
// policy deliberately does not grant, each with why. The discovery is a sound
// over-approximation (it follows every path, including ones lagotto's inputs
// can never take), so these are mostly paths that are unreachable by design.
//
// An entry here must still be in the inventory (else it is stale) and must not
// be granted (else it is pointless); TestPollerPolicyCoversItsCalls checks both.
var pollerNotGranted = map[string]string{
	// Multi-interface EFA launches (spawn#661): spawn's Client.Launch allocates
	// and associates an Elastic IP only when the launch has more than one network
	// interface, and Client.Terminate disassociates/releases one only when it is
	// a spawn-managed EIP tagged to the instance, which only an EFA launch makes.
	// --spawn-config has no EFA key and lagotto never sets LaunchConfig.EFA*
	// (#243). ec2:DescribeAddresses, which every Terminate makes, IS granted.
	"ec2:AllocateAddress":     "EFA-only (spawn attachLaunchElasticIP); no efa spawn_config key (#243)",
	"ec2:AssociateAddress":    "EFA-only (spawn attachLaunchElasticIP); no efa spawn_config key (#243)",
	"ec2:DisassociateAddress": "EFA-only (spawn releaseInstanceElasticIPs, a spawn-managed EIP only an EFA launch creates) (#243)",
	"ec2:ReleaseAddress":      "EFA-only (spawn attachLaunchElasticIP rollback / releaseInstanceElasticIPs) (#243)",

	// ec2:DescribeRouteTables and ec2:DescribeVpcEndpoints used to be here:
	// reached only by the NoPublicIP preflight, which lagotto never enables.
	// spawn's VPC Block Public Access check (spawn#1691) now reads them on
	// every launch with a public IP (PreflightBlockPublicAccess ->
	// notPristine), and a read it cannot make turns a refused launch into one
	// that retires at boot, so they are granted (#387).

	// spawn's propagateSnapshotTagsToVolumes runs only for LaunchConfig.AttachVolumes
	// (EBS volumes from snapshots), which ToLaunchConfig never sets; a denial is
	// ignored there anyway.
	"ec2:DescribeSnapshots": "AttachVolumes only; SpawnConfigFile.ToLaunchConfig never sets it",

	// The launch config object (spawn#1359): Client.Launch writes it to the
	// staging bucket only when the launch fixes a spored setting that no longer
	// rides in tags (notify/Slack, webhooks, active ports/processes, app mode,
	// idle CPU %, metrics/tracing). lagotto sets none, so the body is nil and
	// nothing is uploaded (#243). That object goes to spawn's staging bucket, not
	// the fsx_create bucket, whose S3 actions are granted on lagotto-fsx-* only.
	"s3:GetLifecycleConfiguration":  "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutLifecycleConfiguration":  "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutEncryptionConfiguration": "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutBucketPublicAccessBlock": "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutBucketOwnershipControls": "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutObject":                  "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",
	"s3:PutObjectTagging":           "launch-config object only (spawn#1359); lagotto sets no launch-fixed spored setting (#243)",

	// Implied by s3:CreateBucket with CreateBucketConfiguration.Tags, which
	// spawn's createBucketIfNotExists never sets: it tags with a separate
	// PutBucketTagging, which is granted.
	"s3:TagResource": "tag-on-create for CreateBucket; spawn never passes CreateBucketConfiguration.Tags",

	// Reachable, and denied on purpose. spawn's NewLaunchTagger reads the
	// account name best-effort for the spawn:account-name DNS alias; denied, the
	// DNS updater uses the base36 account label (spawn#121). Granting it would
	// change the hostname of every poller-launched instance, which #242 does not
	// ask for.
	"account:GetAccountInformation": "best-effort account-name DNS alias; denial falls back to base36 (spawn#121)",

	// dynamodb:DeleteTable and dynamodb:ListTagsOfResource (AUTO_DELETE_TABLES,
	// #59) used to be listed here as deliberately not granted, so the opt-in
	// silently deleted nothing. They are granted now, on lagotto's three tables
	// only, for idle teardown (#325, lagotto#326).
}

// pollerNotGrantedTripwires: the spawn_config keys whose existence would make an
// "unreachable" entry above reachable. If lagotto ever grows one of these keys,
// the reason above is no longer true and the gate fails here, not in production.
var pollerNotGrantedTripwires = []string{
	"efa", "public_ip", "egress", "attach_volume", "snapshot",
	"notify", "slack", "webhook", "active_port", "active_process", "app_mode", "ready_port",
	"idle_cpu", "metrics", "tracing",
}

// pollerGrantedActions are the actions PolicyDocument grants in a way that
// authorizes the poller's own calls, with the authorized-instance-role
// statements included (a named role only widens resources, not actions).
func pollerGrantedActions(t *testing.T, doc string) []string {
	t.Helper()
	grants, err := ParsePolicy(doc)
	if err != nil {
		t.Fatalf("parse runtime policy: %v", err)
	}
	var out []string
	for _, g := range grants {
		if !strings.EqualFold(g.Effect, "Allow") || strings.Contains(g.Condition, "aws:CalledVia") {
			continue
		}
		out = append(out, g.Action)
	}
	return out
}

// pollerCoverageProblems is the gate's decision, separated from the loading so
// it is tested on its own (TestPollerCoverageProblemsDecision). inventory maps
// each reachable action to a description of where it is called.
func pollerCoverageProblems(inventory map[string]string, granted []string, notGranted map[string]string) []string {
	isGranted := func(action string) bool {
		for _, g := range granted {
			if wildcardMatchFold(g, action) {
				return true
			}
		}
		return false
	}
	var problems []string
	for action, where := range inventory {
		if isGranted(action) {
			continue
		}
		if _, ok := notGranted[action]; ok {
			continue
		}
		problems = append(problems, fmt.Sprintf("the poller calls %s but the runtime policy does not grant it.\n"+
			"    %s\n"+
			"    Grant it in PolicyDocument, or, if the call is unreachable by design, add it to "+
			"pollerNotGranted with the reason.", action, where))
	}
	for action, reason := range notGranted {
		if strings.TrimSpace(reason) == "" {
			problems = append(problems, fmt.Sprintf("pollerNotGranted[%s] has no reason", action))
		}
		if isGranted(action) {
			problems = append(problems, fmt.Sprintf("pollerNotGranted lists %s, which the runtime policy grants; remove the entry", action))
		}
		if _, ok := inventory[action]; !ok {
			problems = append(problems, fmt.Sprintf("pollerNotGranted lists %s, which the poller no longer calls; remove the stale entry", action))
		}
	}
	sort.Strings(problems)
	return problems
}

var (
	pollerProgOnce sync.Once
	pollerProg     *iamcoverage.Program
	pollerProgErr  error
)

// loadPollerProgram loads the capacity-poller Lambda once for the gates that
// read it. The Lambda is built for linux/arm64 (pkg/deploy, provided.al2023).
func loadPollerProgram(t *testing.T) *iamcoverage.Program {
	t.Helper()
	pollerProgOnce.Do(func() {
		pollerProg, pollerProgErr = iamcoverage.Load(iamcoverage.LoadConfig{
			Dir: "../../lambda/capacity-poller", GOOS: "linux", GOARCH: "arm64",
			Patterns: []string{"."}, Root: "../..",
		})
	})
	if pollerProgErr != nil {
		t.Fatal(pollerProgErr)
	}
	return pollerProg
}

// pollerInventory is what the poller can call: everything reachable from the
// Lambda, less spawn's launch-time IAM setup, which the poller never runs
// (iamcoverage.SkipSpawnIAMSetup fails the test if it could).
func pollerInventory(t *testing.T) (*iamcoverage.Program, iamcoverage.Inventory) {
	t.Helper()
	prog := loadPollerProgram(t)
	cut, err := prog.SkipSpawnIAMSetup()
	if err != nil {
		t.Fatal(err)
	}
	return prog, prog.Calls(prog.Mains(), cut)
}

// TestPollerPolicyCoversItsCalls is the gate.
func TestPollerPolicyCoversItsCalls(t *testing.T) {
	prog, inv := pollerInventory(t)
	var sawHandler bool
	for _, m := range prog.Mains() {
		sawHandler = sawHandler || strings.HasSuffix(m.String(), "capacity-poller.handler")
	}
	if !sawHandler {
		t.Fatalf("the Lambda handler is not among the entry points %v; the gate would scan only main", prog.Mains())
	}
	if inv.Reached < 1000 {
		t.Fatalf("reached only %d functions from the poller; the call graph is broken", inv.Reached)
	}
	for _, u := range inv.Unmapped {
		t.Errorf("an AWS operation the poller makes that cannot be mapped to an IAM action: %s", u)
	}

	// Documented intent: if the discovery stops seeing these, it is broken, not
	// the poller fixed.
	for _, want := range []string{"ec2:RunInstances", "ec2:TerminateInstances", "fsx:CreateFileSystem", "sns:Publish", "scheduler:CreateSchedule"} {
		if _, ok := inv.Actions[want]; !ok {
			t.Errorf("the poller inventory lacks %s; the discovery is broken", want)
		}
	}

	inventory := map[string]string{}
	for action, sites := range inv.Actions {
		s := sites[0]
		inventory[action] = fmt.Sprintf("%s at %s, via %s", s.Op, s.Pos, strings.Join(inv.PathTo(s.Func), " -> "))
	}

	doc, err := PolicyDocument("aws", "123456789012", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pollerCoverageProblems(inventory, pollerGrantedActions(t, doc), pollerNotGranted) {
		t.Error(p)
	}
}

// TestPollerMakesNoIAMWrite is "the poller creates and changes no IAM role"
// (#387), from the code and from the policy:
//
//   - nothing the poller can reach makes an IAM write, once spawn's
//     launch-time IAM setup is cut (which SkipSpawnIAMSetup allows only while
//     lagotto's launch paths, which name an instance profile, are its only way
//     in);
//   - the cut is not stale: without it the inventory has IAM write sites it
//     does not have with it, so it still removes something;
//   - the runtime policy grants no IAM write but the service-linked role FSx
//     creates as the caller on a filesystem's first create.
func TestPollerMakesNoIAMWrite(t *testing.T) {
	prog, inv := pollerInventory(t)
	for _, action := range inv.Sorted() {
		if !iamcoverage.IsIAMWrite(action) {
			continue
		}
		for _, s := range inv.Actions[action] {
			t.Errorf("the poller can make the IAM write %s: %s at %s, via %s", action, s.Op, s.Pos, strings.Join(inv.PathTo(s.Func), " -> "))
		}
	}

	kept := map[string]bool{}
	for _, sites := range inv.Actions {
		for _, s := range sites {
			kept[s.Op+" "+s.Pos] = true
		}
	}
	var cutWrites int
	for action, sites := range prog.Calls(prog.Mains(), nil).Actions {
		for _, s := range sites {
			if iamcoverage.IsIAMWrite(action) && !kept[s.Op+" "+s.Pos] {
				cutWrites++
			}
		}
	}
	if cutWrites == 0 {
		t.Errorf("cutting %s removes no IAM write from the poller's inventory: spawn's launcher no longer reaches IAM "+
			"setup this way, so the cut is stale; remove it", iamcoverage.SpawnIAMSetup)
	}

	doc, err := PolicyDocumentFor("aws", "123456789012", Authorizations{
		InstanceRoles:  []string{"my-instance-role"},
		SageMakerRoles: []string{"arn:aws:iam::123456789012:role/service-role/my-sagemaker-role"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range mustGrants(t, doc) {
		if !strings.EqualFold(g.Effect, "Allow") || !strings.HasPrefix(g.Action, "iam:") {
			continue
		}
		fsxSLR := g.Action == "iam:CreateServiceLinkedRole" &&
			strings.HasSuffix(g.Resource, ":role/aws-service-role/fsx.amazonaws.com/*") &&
			strings.Contains(g.Condition, `"iam:AWSServiceName":"fsx.amazonaws.com"`)
		if (iamcoverage.IsIAMWrite(g.Action) || strings.Contains(g.Action, "*")) && !fsxSLR {
			t.Errorf("the runtime policy grants the IAM write %s on %s", g.Action, g.Resource)
		}
	}
}

// TestIsIAMWrite pins which IAM actions count as writes.
func TestIsIAMWrite(t *testing.T) {
	for action, want := range map[string]bool{
		"iam:CreatePolicy": true, "iam:PutRolePermissionsBoundary": true, "iam:DeletePolicy": true,
		"iam:TagPolicy": true, "iam:AttachRolePolicy": true, "iam:CreateServiceLinkedRole": true,
		"iam:GetRole": false, "iam:ListRolePolicies": false, "iam:SimulatePrincipalPolicy": false,
		"iam:PassRole": false, "ec2:CreateTags": false, "s3:PutObject": false,
	} {
		if got := iamcoverage.IsIAMWrite(action); got != want {
			t.Errorf("IsIAMWrite(%s) = %v, want %v", action, got, want)
		}
	}
}

// TestPollerNotGrantedTripwires: the "unreachable by design" reasons rest on
// spawn_config having no key that switches those paths on.
func TestPollerNotGrantedTripwires(t *testing.T) {
	for _, key := range watcher.SpawnConfigKeys {
		for _, wire := range pollerNotGrantedTripwires {
			if strings.Contains(key, wire) {
				t.Errorf("spawn_config key %q may make a pollerNotGranted path reachable (%q); "+
					"re-check those reasons and grant what is now needed", key, wire)
			}
		}
	}
}

// TestPollerCoverageProblemsDecision pins the gate's rules without loading
// the program, including the revert case: the policy losing a grant the poller
// needs fails.
func TestPollerCoverageProblemsDecision(t *testing.T) {
	inventory := map[string]string{
		"ec2:RunInstances":       "launch",
		"ec2:TerminateInstances": "terminate",
		"ec2:AllocateAddress":    "efa",
	}
	notGranted := map[string]string{"ec2:AllocateAddress": "efa only"}

	if p := pollerCoverageProblems(inventory, []string{"ec2:RunInstances", "ec2:TerminateInstances"}, notGranted); len(p) != 0 {
		t.Errorf("a covered inventory reported problems: %v", p)
	}
	if p := pollerCoverageProblems(inventory, []string{"ec2:*"}, map[string]string{}); len(p) != 0 {
		t.Errorf("a wildcard grant did not cover: %v", p)
	}

	// Revert: TerminateInstances not granted and not allowlisted.
	p := pollerCoverageProblems(inventory, []string{"ec2:RunInstances"}, notGranted)
	if len(p) != 1 || !strings.Contains(p[0], "ec2:TerminateInstances") || !strings.Contains(p[0], "terminate") {
		t.Errorf("a missing grant was not reported with its call site: %v", p)
	}

	// Stale, redundant and reasonless allowlist entries.
	p = pollerCoverageProblems(map[string]string{"ec2:RunInstances": "launch"}, []string{"ec2:RunInstances"},
		map[string]string{"ec2:AllocateAddress": "efa only", "ec2:RunInstances": "", "s3:PutObject": "x"})
	joined := strings.Join(p, "\n")
	for _, want := range []string{"ec2:AllocateAddress, which the poller no longer calls", "pollerNotGranted[ec2:RunInstances] has no reason",
		"lists ec2:RunInstances, which the runtime policy grants", "s3:PutObject, which the poller no longer calls"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing problem %q in:\n%s", want, joined)
		}
	}
}

// TestPollerGrantedActionsIgnoresCalledVia: a grant gated on aws:CalledVia
// authorizes what FSx calls on the poller's behalf, never the poller's own call.
func TestPollerGrantedActionsIgnoresCalledVia(t *testing.T) {
	doc := `{"Version":"2012-10-17","Statement":[
	  {"Effect":"Allow","Action":["ec2:DescribeRouteTables"],"Resource":"*",
	   "Condition":{"ForAnyValue:StringEquals":{"aws:CalledVia":["fsx.amazonaws.com"]}}},
	  {"Effect":"Allow","Action":["ec2:DescribeVpcs"],"Resource":"*"}]}`
	got := pollerGrantedActions(t, doc)
	if len(got) != 1 || got[0] != "ec2:DescribeVpcs" {
		t.Errorf("granted = %v, want only ec2:DescribeVpcs", got)
	}
}
