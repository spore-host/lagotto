package runtimeiam

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/spore-host/libs/tags"
	"github.com/spore-host/libs/tags/iamtags"

	"github.com/spore-host/lagotto/pkg/managedtags"
)

// untagIAM holds role and instance-profile tags for RemoveSpawnLegacyTags,
// and logs every call as "Operation name" (and the keys, for an untag).
type untagIAM struct {
	roles, profiles map[string]map[string]string
	refuse          map[string]error // by operation: its answer, changing nothing
	calls           []string
}

func (f *untagIAM) GetRole(_ context.Context, in *iam.GetRoleInput, _ ...func(*iam.Options)) (*iam.GetRoleOutput, error) {
	f.calls = append(f.calls, "GetRole "+aws.ToString(in.RoleName))
	if err := f.refuse["GetRole"]; err != nil {
		return nil, err
	}
	tg, ok := f.roles[aws.ToString(in.RoleName)]
	if !ok {
		return nil, &iamtypes.NoSuchEntityException{Message: aws.String("no role")}
	}
	return &iam.GetRoleOutput{Role: &iamtypes.Role{RoleName: in.RoleName, Tags: iamtags.FromMap(tg)}}, nil
}

func (f *untagIAM) ListInstanceProfileTags(_ context.Context, in *iam.ListInstanceProfileTagsInput, _ ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error) {
	f.calls = append(f.calls, "ListInstanceProfileTags "+aws.ToString(in.InstanceProfileName))
	tg, ok := f.profiles[aws.ToString(in.InstanceProfileName)]
	if !ok {
		return nil, &iamtypes.NoSuchEntityException{Message: aws.String("no profile")}
	}
	return &iam.ListInstanceProfileTagsOutput{Tags: iamtags.FromMap(tg)}, nil
}

func (f *untagIAM) UntagRole(_ context.Context, in *iam.UntagRoleInput, _ ...func(*iam.Options)) (*iam.UntagRoleOutput, error) {
	f.calls = append(f.calls, "UntagRole "+aws.ToString(in.RoleName)+" "+strings.Join(in.TagKeys, ","))
	if err := f.refuse["UntagRole"]; err != nil {
		return nil, err
	}
	for _, k := range in.TagKeys {
		delete(f.roles[aws.ToString(in.RoleName)], k)
	}
	return &iam.UntagRoleOutput{}, nil
}

func (f *untagIAM) UntagInstanceProfile(_ context.Context, in *iam.UntagInstanceProfileInput, _ ...func(*iam.Options)) (*iam.UntagInstanceProfileOutput, error) {
	f.calls = append(f.calls, "UntagInstanceProfile "+aws.ToString(in.InstanceProfileName)+" "+strings.Join(in.TagKeys, ","))
	if err := f.refuse["UntagInstanceProfile"]; err != nil {
		return nil, err
	}
	for _, k := range in.TagKeys {
		delete(f.profiles[aws.ToString(in.InstanceProfileName)], k)
	}
	return &iam.UntagInstanceProfileOutput{}, nil
}

// writes is the Untag calls among calls.
func writes(calls []string) []string {
	var out []string
	for _, c := range calls {
		if strings.HasPrefix(c, "Untag") {
			out = append(out, c)
		}
	}
	return out
}

// spawnLegacy is spawn's legacy set, as spawn's library stamped it on every
// role and profile it created before spawn v0.186.0 (spawn#1800).
func spawnLegacy() map[string]string {
	return map[string]string{
		"spawn:managed": "true", "spawn:created-by": "spawn",
		"spawn:created-at": "2026-11-13T18:59:19Z", "spawn:created": "2026-11-13T18:59:19Z",
	}
}

// lagottos is what setup puts on lagotto's instance role and the profiles it
// creates, plus a tag of the administrator's that must be kept.
func lagottos() map[string]string {
	return managedtags.With(InstanceProfileTags(managedtags.Stamp{Owner: "AIDAADMIN"}), map[string]string{"cost-center": "ml"})
}

// TestRemoveSpawnLegacyTags_StripsLagottosOwnRoleAndProfile (lagotto#409,
// step 3 of spore-host/libs#87): lagotto's own role and profile, tagged
// managed-by=lagotto and still carrying spawn's legacy keys, lose exactly
// the keys each carries, in one call each, and keep every other tag. A second
// run reads and writes nothing.
func TestRemoveSpawnLegacyTags_StripsLagottosOwnRoleAndProfile(t *testing.T) {
	want := lagottos()
	f := &untagIAM{
		roles: map[string]map[string]string{InstanceRoleName: managedtags.With(want, spawnLegacy())},
		// The profile carries only two of the four.
		profiles: map[string]map[string]string{InstanceRoleName: managedtags.With(want, map[string]string{
			"spawn:managed": "true", "spawn:created": "2026-11-13T18:59:19Z"})},
	}
	if err := RemoveSpawnLegacyTags(context.Background(), f, InstanceRoleName); err != nil {
		t.Fatal(err)
	}
	if got, exp := strings.Join(writes(f.calls), " | "), "UntagRole "+InstanceRoleName+" spawn:managed,spawn:created-by,spawn:created-at,spawn:created | "+
		"UntagInstanceProfile "+InstanceRoleName+" spawn:managed,spawn:created"; got != exp {
		t.Errorf("writes = %s\nwant     %s", got, exp)
	}
	for what, got := range map[string]map[string]string{"role": f.roles[InstanceRoleName], "profile": f.profiles[InstanceRoleName]} {
		if !maps.Equal(got, want) {
			t.Errorf("%s tags = %v, want exactly %v", what, got, want)
		}
	}
	f.calls = nil
	if err := RemoveSpawnLegacyTags(context.Background(), f, InstanceRoleName); err != nil || len(writes(f.calls)) != 0 {
		t.Errorf("second run: err %v, writes %v; want none", err, writes(f.calls))
	}
}

// TestRemoveSpawnLegacyTags_NeverTouchesAnAdministratorsRole: for an
// authorized role, the profile setup created (tagged managed-by=lagotto) is
// stripped, and the role, the administrator's own, is neither read nor
// written, even when its tags carry spawn's keys beside managed-by=lagotto.
func TestRemoveSpawnLegacyTags_NeverTouchesAnAdministratorsRole(t *testing.T) {
	role := managedtags.With(spawnLegacy(), map[string]string{tags.ManagedBy: "lagotto", "spore-host:purpose": "lagotto-instance-role"})
	f := &untagIAM{
		roles:    map[string]map[string]string{"aws-realign-gpu-instance": maps.Clone(role)},
		profiles: map[string]map[string]string{"aws-realign-gpu-instance": managedtags.With(lagottos(), spawnLegacy())},
	}
	if err := RemoveSpawnLegacyTags(context.Background(), f, "aws-realign-gpu-instance"); err != nil {
		t.Fatal(err)
	}
	for _, c := range f.calls {
		if strings.Contains(c, "Role ") {
			t.Errorf("%s: an administrator's role was read or written", c)
		}
	}
	if !maps.Equal(f.roles["aws-realign-gpu-instance"], role) {
		t.Errorf("the administrator's role tags = %v, want them as they were (%v)", f.roles["aws-realign-gpu-instance"], role)
	}
	if got := f.profiles["aws-realign-gpu-instance"]; !maps.Equal(got, lagottos()) {
		t.Errorf("profile tags = %v, want exactly %v", got, lagottos())
	}
}

// TestRemoveSpawnLegacyTags_LeavesOtherToolsAndUntaggedIAM: a role or
// profile whose managed-by names another tool, spore.host's shared, or none
// at all keeps spawn's keys: no Untag call is made, on lagotto's own name or
// an authorized one.
func TestRemoveSpawnLegacyTags_LeavesOtherToolsAndUntaggedIAM(t *testing.T) {
	for name, seeded := range map[string]map[string]string{
		"another tool's": managedtags.With(spawnLegacy(), map[string]string{tags.ManagedBy: "calque", ManagedProfileTagKey: ManagedProfileTagValue}),
		"shared":         managedtags.With(spawnLegacy(), map[string]string{tags.ManagedBy: string(tags.ToolShared)}),
		// An older lagotto's (marker, no spore-host tags) or spawn's own.
		"no managed-by": managedtags.With(spawnLegacy(), map[string]string{ManagedProfileTagKey: ManagedProfileTagValue}),
		"untagged":      {},
	} {
		t.Run(name, func(t *testing.T) {
			for _, role := range []string{InstanceRoleName, "team-gpu"} {
				f := &untagIAM{roles: map[string]map[string]string{role: maps.Clone(seeded)},
					profiles: map[string]map[string]string{role: maps.Clone(seeded)}}
				if err := RemoveSpawnLegacyTags(context.Background(), f, role); err != nil {
					t.Fatalf("%s: %v", role, err)
				}
				if w := writes(f.calls); len(w) != 0 {
					t.Errorf("%s: writes %v, want none", role, w)
				}
				if !maps.Equal(f.roles[role], seeded) || !maps.Equal(f.profiles[role], seeded) {
					t.Errorf("%s: tags role %v profile %v, want both %v", role, f.roles[role], f.profiles[role], seeded)
				}
			}
		})
	}
}

// TestRemoveSpawnLegacyTags_RefusedUntagIsReported: a refused UntagRole or
// UntagInstanceProfile changes nothing and is reported, naming the role or
// profile, the keys it keeps and the action, with the refusal wrapped; the
// profile is still tried after the role is refused, and after a role whose
// tags cannot be read.
func TestRemoveSpawnLegacyTags_RefusedUntagIsReported(t *testing.T) {
	denied := errors.New("AccessDenied: not authorized")
	seeded := managedtags.With(lagottos(), spawnLegacy())
	f := &untagIAM{
		roles:    map[string]map[string]string{InstanceRoleName: maps.Clone(seeded)},
		profiles: map[string]map[string]string{InstanceRoleName: maps.Clone(seeded)},
		refuse:   map[string]error{"UntagRole": denied, "UntagInstanceProfile": denied},
	}
	err := RemoveSpawnLegacyTags(context.Background(), f, InstanceRoleName)
	if err == nil || !errors.Is(err, denied) {
		t.Fatalf("err = %v, want one wrapping the refusal", err)
	}
	for _, want := range []string{
		"could not remove spawn's legacy ownership tags",
		"role " + InstanceRoleName + " keeps spawn:managed, spawn:created-by, spawn:created-at, spawn:created (iam:UntagRole)",
		"instance profile " + InstanceRoleName + " keeps spawn:managed, spawn:created-by, spawn:created-at, spawn:created (iam:UntagInstanceProfile)",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "\n") {
		t.Errorf("err = %q: a warning on one line", err)
	}
	if !maps.Equal(f.roles[InstanceRoleName], seeded) || !maps.Equal(f.profiles[InstanceRoleName], seeded) {
		t.Errorf("tags changed: role %v profile %v", f.roles[InstanceRoleName], f.profiles[InstanceRoleName])
	}

	// A role whose tags cannot be read is reported, and its profile stripped.
	f = &untagIAM{
		roles:    map[string]map[string]string{InstanceRoleName: maps.Clone(seeded)},
		profiles: map[string]map[string]string{InstanceRoleName: maps.Clone(seeded)},
		refuse:   map[string]error{"GetRole": denied},
	}
	err = RemoveSpawnLegacyTags(context.Background(), f, InstanceRoleName)
	if err == nil || !errors.Is(err, denied) || !strings.Contains(err.Error(), "read tags of role "+InstanceRoleName) {
		t.Errorf("err = %v, want the role's read refusal", err)
	}
	if got := f.profiles[InstanceRoleName]; !maps.Equal(got, lagottos()) {
		t.Errorf("profile tags = %v, want spawn's keys removed", got)
	}
}
