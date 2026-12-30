package cmd

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/iam"
	smithy "github.com/aws/smithy-go"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// spawnLegacyTags is spawn's legacy set, as spawn's library stamped it on
// every role and profile it created before spawn v0.186.0 (spawn#1800),
// lagotto's included.
func spawnLegacyTags() map[string]string {
	return map[string]string{
		"spawn:managed": "true", "spawn:created-by": "spawn",
		"spawn:created-at": "2026-11-13T18:59:19Z", "spawn:created": "2026-11-13T18:59:19Z",
	}
}

// dualClaimedWorld is an account as lagotto#409 saw it: lagotto's own role
// and profile, and the profile setup made for the authorized role
// aws-realign-gpu-instance, each tagged spore-host:managed-by=lagotto and
// carrying spawn's legacy keys too. Beside them, authorized roles whose
// profiles are another tool's (calques-role), spawn's own with no spore.host
// tag (spawns-role), and absent (team-gpu, which setup creates). The
// authorized roles are the administrator's; aws-realign-gpu-instance's even
// carries managed-by=lagotto and spawn's keys, and must still be left alone.
// It returns the world and what lagotto's role and profiles are once clean.
func dualClaimedWorld(t *testing.T) (*memIAM, map[string]string) {
	t.Helper()
	stamp := managedtags.Stamp{Owner: "AIDAADMIN"}
	withSetupStamp(t, stamp)
	clean := managedtags.With(runtimeiam.InstanceProfileTags(stamp), map[string]string{"cost-center": "ml"})
	m := newMemIAM()
	m.roles[runtimeiam.InstanceRoleName] = managedtags.With(clean, spawnLegacyTags())
	m.profiles[runtimeiam.InstanceRoleName] = managedtags.With(clean, spawnLegacyTags())
	m.inProf[runtimeiam.InstanceRoleName] = []string{runtimeiam.InstanceRoleName}

	m.roles["aws-realign-gpu-instance"] = managedtags.With(spawnLegacyTags(),
		map[string]string{tags.ManagedBy: string(tags.ToolLagotto), "spore-host:purpose": "lagotto-instance-role"})
	m.profiles["aws-realign-gpu-instance"] = managedtags.With(clean, spawnLegacyTags())
	m.inProf["aws-realign-gpu-instance"] = []string{"aws-realign-gpu-instance"}

	m.roles["calques-role"] = map[string]string{}
	m.profiles["calques-role"] = managedtags.With(spawnLegacyTags(), map[string]string{tags.ManagedBy: string(tags.ToolCalque)})
	m.inProf["calques-role"] = []string{"calques-role"}

	m.roles["spawns-role"] = map[string]string{}
	m.profiles["spawns-role"] = spawnLegacyTags()
	m.inProf["spawns-role"] = []string{"spawns-role"}

	m.roles["team-gpu"] = map[string]string{"owner": "admin"}
	resetSetupRoleFlags(t, []string{"aws-realign-gpu-instance", "calques-role", "spawns-role", "team-gpu"}, nil)
	return m, clean
}

// snapshot copies every role's and profile's tags.
func snapshot(m *memIAM) (roles, profiles map[string]map[string]string) {
	roles, profiles = map[string]map[string]string{}, map[string]map[string]string{}
	for n, tg := range m.roles {
		roles[n] = maps.Clone(tg)
	}
	for n, tg := range m.profiles {
		profiles[n] = maps.Clone(tg)
	}
	return roles, profiles
}

// TestSetup_RemovesSpawnsLegacyTagsFromLagottosIAM (lagotto#409, step 3 of
// spore-host/libs#87), through spawn v0.186.0's real
// CreateOrGetInstanceProfile: setup removes exactly spawn's keys from
// lagotto's own role and profile and from the profile it made for an
// authorized role, keeping every other tag, with one Untag call each. The
// administrator's role, another tool's profile and an untagged one keep
// theirs. A re-run writes no tag.
func TestSetup_RemovesSpawnsLegacyTagsFromLagottosIAM(t *testing.T) {
	m, clean := dualClaimedWorld(t)
	beforeRoles, beforeProfiles := snapshot(m)
	cfg := taggedIAMConfig(t, m)
	var out bytes.Buffer
	if err := applySetupRoles(context.Background(), iam.NewFromConfig(cfg), spawnProfileSetup{cfg: cfg}, "us-west-2", memAccount, &out); err != nil {
		t.Fatalf("applySetupRoles: %v\n%s", err, out.String())
	}
	all := "spawn:managed,spawn:created-by,spawn:created-at,spawn:created"
	want := []string{
		"UntagInstanceProfile aws-realign-gpu-instance " + all,
		"UntagInstanceProfile " + runtimeiam.InstanceRoleName + " " + all,
		"UntagRole " + runtimeiam.InstanceRoleName + " " + all,
	}
	if got := slices.Sorted(slices.Values(m.untags)); !slices.Equal(got, want) {
		t.Errorf("untags = %q\nwant     %q", got, want)
	}
	for what, got := range map[string]map[string]string{
		"role " + runtimeiam.InstanceRoleName:             m.roles[runtimeiam.InstanceRoleName],
		"instance profile " + runtimeiam.InstanceRoleName: m.profiles[runtimeiam.InstanceRoleName],
		"instance profile aws-realign-gpu-instance":       m.profiles["aws-realign-gpu-instance"],
	} {
		if !maps.Equal(got, clean) {
			t.Errorf("%s tags = %v, want exactly %v", what, got, clean)
		}
	}
	for _, n := range []string{"aws-realign-gpu-instance", "calques-role", "spawns-role", "team-gpu"} {
		if !maps.Equal(m.roles[n], beforeRoles[n]) {
			t.Errorf("the administrator's role %s: tags %v, were %v", n, m.roles[n], beforeRoles[n])
		}
	}
	for _, n := range []string{"calques-role", "spawns-role"} {
		if !maps.Equal(m.profiles[n], beforeProfiles[n]) {
			t.Errorf("instance profile %s, not lagotto's alone: tags %v, were %v", n, m.profiles[n], beforeProfiles[n])
		}
	}
	if created := m.profiles["team-gpu"]; !tags.IsManagedBy(created, tags.ToolLagotto) || created["spawn:managed"] != "" {
		t.Errorf("the profile setup created for team-gpu: %v, want lagotto's tags and none of spawn's", created)
	}
	if strings.Contains(out.String(), "warning") {
		t.Errorf("setup warned:\n%s", out.String())
	}

	m.untags = nil
	if err := applySetupRoles(context.Background(), iam.NewFromConfig(cfg), spawnProfileSetup{cfg: cfg}, "us-west-2", memAccount, &out); err != nil {
		t.Fatalf("re-run: %v", err)
	}
	if len(m.untags) != 0 {
		t.Errorf("re-run untagged %q, want nothing", m.untags)
	}
}

// TestSetup_RefusedSpawnTagRemovalWarnsAndContinues: without iam:UntagRole
// and iam:UntagInstanceProfile setup warns, naming the role or profile, the
// keys it keeps and the action, for lagotto's own role and for the
// authorized role's profile after it, and completes; every tag stays as it
// was.
func TestSetup_RefusedSpawnTagRemovalWarnsAndContinues(t *testing.T) {
	m, _ := dualClaimedWorld(t)
	denied := &smithy.GenericAPIError{Code: "AccessDenied", Message: "not authorized to perform iam:Untag*"}
	m.untagErr = map[string]error{"UntagRole": denied, "UntagInstanceProfile": denied}
	beforeRoles, beforeProfiles := snapshot(m)
	cfg := taggedIAMConfig(t, m)
	var out bytes.Buffer
	if err := applySetupRoles(context.Background(), iam.NewFromConfig(cfg), spawnProfileSetup{cfg: cfg}, "us-west-2", memAccount, &out); err != nil {
		t.Fatalf("applySetupRoles: %v, want a warning and no error\n%s", err, out.String())
	}
	s := out.String()
	for _, want := range []string{
		"role " + runtimeiam.InstanceRoleName + " keeps spawn:managed, spawn:created-by, spawn:created-at, spawn:created (iam:UntagRole)",
		"instance profile " + runtimeiam.InstanceRoleName + " keeps spawn:managed, spawn:created-by, spawn:created-at, spawn:created (iam:UntagInstanceProfile)",
		"instance profile aws-realign-gpu-instance keeps spawn:managed, spawn:created-by, spawn:created-at, spawn:created (iam:UntagInstanceProfile)",
		"Applied runtime IAM policy",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("output lacks %q:\n%s", want, s)
		}
	}
	if n := strings.Count(s, "warning: could not remove spawn's legacy ownership tags"); n != 2 {
		t.Errorf("%d warnings, want 2 (lagotto's own role, the authorized profile):\n%s", n, s)
	}
	roles, profiles := snapshot(m)
	for n := range beforeRoles {
		if !maps.Equal(roles[n], beforeRoles[n]) {
			t.Errorf("role %s tags %v, were %v", n, roles[n], beforeRoles[n])
		}
	}
	for n := range beforeProfiles {
		if !maps.Equal(profiles[n], beforeProfiles[n]) {
			t.Errorf("instance profile %s tags %v, were %v", n, profiles[n], beforeProfiles[n])
		}
	}
}

// TestApplySetupRoles_SpawnTagRemovalIsAWarning: applySetupRoles asks for
// the removal once per instance role it ensured, lagotto's own first, and
// prints a failure as a warning without stopping.
func TestApplySetupRoles_SpawnTagRemovalIsAWarning(t *testing.T) {
	resetSetupRoleFlags(t, []string{"team-gpu"}, nil)
	f := newSetupIAM()
	f.roles["team-gpu"] = true
	profiles := &fakeProfiles{stripErr: &smithy.GenericAPIError{Code: "AccessDenied", Message: "iam:UntagRole"}}
	var out bytes.Buffer
	if err := applySetupRoles(context.Background(), f, profiles, "us-east-1", "123456789012", &out); err != nil {
		t.Fatalf("applySetupRoles: %v", err)
	}
	if got := strings.Join(profiles.stripped, ","); got != runtimeiam.InstanceRoleName+",team-gpu" {
		t.Errorf("RemoveSpawnTags for %s, want %s then team-gpu", got, runtimeiam.InstanceRoleName)
	}
	if n := strings.Count(out.String(), "warning: "); n != 2 {
		t.Errorf("%d warnings, want 2:\n%s", n, out.String())
	}
}
