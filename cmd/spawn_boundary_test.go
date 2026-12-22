package cmd

import (
	"bytes"
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/iam"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// memFootprintSource is lagotto's footprint reader over m: no region holds
// anything, and the account-wide reads are the real IAM ones (full, as
// `lagotto footprint` and `lagotto teardown` read, or the poller's).
type memFootprintSource struct {
	*inventorytest.Source
	account inventory.AccountSource
}

func (s memFootprintSource) Account() inventory.AccountSource { return s.account }

// setUpAccount runs `lagotto setup --instance-role team-gpu`'s IAM steps
// into a new memIAM holding the administrator's team-gpu role.
func setUpAccount(t *testing.T) *memIAM {
	t.Helper()
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAADMIN"})
	resetSetupRoleFlags(t, []string{"team-gpu"}, nil)
	m := newMemIAM()
	m.roles["team-gpu"] = map[string]string{"owner": "admin"}
	cfg := taggedIAMConfig(t, m)
	ctx := context.Background()
	var out bytes.Buffer
	if err := applySetupRoles(ctx, iam.NewFromConfig(cfg), spawnProfileSetup{cfg: cfg}, "us-west-2", memAccount, &out); err != nil {
		t.Fatalf("applySetupRoles: %v\n%s", err, out.String())
	}
	if err := applyCLIUserPolicy(ctx, iam.NewFromConfig(cfg), "aws", memAccount, &out); err != nil {
		t.Fatalf("applyCLIUserPolicy: %v", err)
	}
	return m
}

// spawnsPolicies are the managed policies in m that are spawn's.
func spawnsPolicies(m *memIAM) map[string]map[string]string {
	out := map[string]map[string]string{}
	for arn, p := range m.managed {
		if isSpawnsPolicy(p.path, p.name) {
			out[arn] = managedtags.With(p.tags, nil)
		}
	}
	return out
}

// TestSetup_SpawnsBoundaryIsSpawns (#387): spawn's library, which setup has
// complete each instance role, creates the account's permissions boundary
// when there is none, as spawn's: tagged spore-host:managed-by=spawn and
// spore-host:permanent=true, which only `spawn setup-account --remove`
// removes. lagotto's own tags are not on it, and lagotto's instance role is
// capped by it.
func TestSetup_SpawnsBoundaryIsSpawns(t *testing.T) {
	m := setUpAccount(t)
	b, ok := m.managed[spawnBoundaryARN]
	if !ok {
		t.Fatalf("no %s after setup; managed policies: %v", spawnBoundaryARN, m.managed)
	}
	if !tags.IsManagedBy(b.tags, tags.ToolSpawn) || !tags.IsPermanent(b.tags) {
		t.Errorf("boundary tags = %v, want %s=%s and %s=%s", b.tags, tags.ManagedBy, tags.ToolSpawn, tags.Permanent, tags.PermanentTrue)
	}
	if b.tags[runtimeiam.ManagedProfileTagKey] != "" || b.tags[cliiam.ManagedTagKey] != "" {
		t.Errorf("boundary carries a lagotto marker: %v", b.tags)
	}
	if got := m.boundary[runtimeiam.InstanceRoleName]; got != spawnBoundaryARN {
		t.Errorf("%s permissions boundary = %q, want %s", runtimeiam.InstanceRoleName, got, spawnBoundaryARN)
	}
	// The poller's two roles are lagotto's, written by lagotto: spawn's
	// library never touches them.
	for _, r := range []string{runtimeiam.RoleName, runtimeiam.SchedulerInvokeRoleName} {
		if got := m.boundary[r]; got != "" {
			t.Errorf("%s has permissions boundary %s", r, got)
		}
	}
	// Every policy spawn's library created is spawn's (policyOwnerCheck
	// checked each create); setup itself created exactly one, lagotto's.
	for arn, p := range m.managed {
		if !isSpawnsPolicy(p.path, p.name) {
			t.Errorf("setup created managed policy %s, neither spawn's nor %s", arn, cliiam.PolicyName)
		}
	}
	if len(spawnsPolicies(m)) < 2 {
		t.Errorf("spawn's policies = %v, want the boundary and the spored baseline", spawnsPolicies(m))
	}
}

// TestTeardown_NeverTouchesSpawnsPolicies (#387): on an account `lagotto
// setup` set up, lagotto's footprint does not list spawn's permissions
// boundary or spawn's spored policies, and executing the teardown it plans,
// with lagotto's real account-wide deleters, deletes lagotto's IAM and never
// writes to spawn's policies: the boundary is still there with its tags, and
// no role's boundary is removed. A spored policy left with nothing attached
// is spawn's to sweep (spawn cleanup --instance-roles).
func TestTeardown_NeverTouchesSpawnsPolicies(t *testing.T) {
	m := setUpAccount(t)
	before := spawnsPolicies(m)
	if _, ok := before[spawnBoundaryARN]; !ok {
		t.Fatalf("setup did not create spawn's boundary; spawn's policies: %v", before)
	}
	cfg := taggedIAMConfig(t, m)
	ctx := context.Background()
	opts := footprintOptions()

	readers := map[string]inventory.AccountSource{
		"lagotto footprint/teardown": inventory.NewAWSSource(cfg, memAccount).Account(),
		"the poller's idle teardown": inventory.NewPollerAWSSource(cfg, memAccount).Account(),
	}
	var live *fp.Report
	for name, acct := range readers {
		src := memFootprintSource{Source: inventorytest.New("us-west-2"), account: acct}
		facts, err := inventory.Gather(ctx, src, memAccount, inventory.Scope{AllRegions: true}, opts)
		if err != nil {
			t.Fatalf("%s: Gather: %v", name, err)
		}
		rep := inventory.Classify(facts, opts, time.Now())
		for _, r := range rep.Resources {
			if _, ok := before[r.ARN]; ok || strings.Contains(r.ARN, ":policy/spore-host/") {
				t.Errorf("%s lists spawn's %s", name, r.ARN)
			}
		}
		if name == "lagotto footprint/teardown" {
			live = rep
		}
	}

	// Positive control: the footprint holds lagotto's account-wide IAM.
	listed := map[string]bool{}
	for _, r := range live.Resources {
		listed[r.ARN] = true
	}
	for _, arn := range []string{runtimeiam.RoleARN("aws", memAccount), cliiam.PolicyARN("aws", memAccount)} {
		if !listed[arn] {
			t.Errorf("the footprint does not list lagotto's %s: %v", arn, live.Resources)
		}
	}

	plan, _, err := inventory.PlanTeardown(live, live, opts)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := unfencedLease(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m.policyWrites = nil
	adminBoundary := m.boundary["team-gpu"]
	deleter := inventory.NewDeleter(live, inventory.Deleters{AccountID: memAccount,
		Region: func(region string) inventory.RegionDeleter {
			t.Fatalf("the plan deletes in %s, which holds nothing", region)
			return nil
		},
		Account: iamAccountDeleter{client: iam.NewFromConfig(cfg), partition: "aws", accountID: memAccount}})
	res, err := fp.Execute(ctx, plan, fp.ModeReap, deleter, lease)
	if err != nil {
		t.Fatalf("teardown: %v\n%+v", err, res)
	}

	// lagotto's IAM is gone (the deleters ran), spawn's is not touched.
	if m.policy != nil {
		t.Errorf("%s survived the teardown; steps: %+v", cliiam.PolicyName, res.Actions)
	}
	for _, r := range runtimeiam.LagottoRoles {
		if _, ok := m.roles[r]; ok {
			t.Errorf("role %s survived the teardown; steps: %+v", r, res.Actions)
		}
	}
	for _, w := range m.policyWrites {
		if op, target, _ := strings.Cut(w, " "); op == "DeleteRolePermissionsBoundary" || before[target] != nil {
			t.Errorf("teardown wrote to spawn's IAM: %s", w)
		}
	}
	for arn, tg := range before {
		p, ok := m.managed[arn]
		switch {
		case !ok:
			t.Errorf("teardown deleted spawn's %s", arn)
		case !maps.Equal(p.tags, tg):
			t.Errorf("teardown changed %s's tags: %v, was %v", arn, p.tags, tg)
		}
	}
	// The administrator's role is not lagotto's: it stays, with whatever
	// permissions boundary it had.
	if _, ok := m.roles["team-gpu"]; !ok {
		t.Error("teardown deleted the administrator's role team-gpu")
	}
	if got := m.boundary["team-gpu"]; got != adminBoundary {
		t.Errorf("team-gpu permissions boundary = %q after teardown, was %q", got, adminBoundary)
	}
}

// TestSetup_LeavesAnAdministratorsBoundary: an authorized role's permissions
// are the administrator's decision (setup refuses to create one), so setup
// leaves its permissions boundary as it was: none stays none, and the
// administrator's own is not replaced. spawn's library, which setup has write
// its spored baseline onto the role, sets spawn's boundary on every existing
// role it is handed (ensureRoleBoundary, spawn v0.181.0), so this fails until
// spawn can be told not to (#387).
func TestSetup_LeavesAnAdministratorsBoundary(t *testing.T) {
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAADMIN"})
	m := newMemIAM()
	own := memPolicyARN("/", "org-boundary")
	m.roles["team-gpu"] = map[string]string{}
	m.roles["team-cpu"] = map[string]string{}
	m.boundary["team-cpu"] = own
	cfg := taggedIAMConfig(t, m)
	for _, name := range []string{"team-gpu", "team-cpu"} {
		if err := (spawnProfileSetup{cfg: cfg}).EnsureInstanceProfile(context.Background(), name); err != nil {
			t.Fatalf("EnsureInstanceProfile(%s): %v", name, err)
		}
	}
	if got := m.boundary["team-gpu"]; got != "" {
		t.Errorf("team-gpu, which had no permissions boundary, now has %s", got)
	}
	if got := m.boundary["team-cpu"]; got != own {
		t.Errorf("team-cpu's permissions boundary %s was replaced with %s", own, got)
	}
}
