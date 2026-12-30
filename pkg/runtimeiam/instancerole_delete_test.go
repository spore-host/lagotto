package runtimeiam

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/spore-host/libs/tags"
)

// fakeProfiles adds instance profiles to fakeRoleDeleter.
type fakeProfiles struct {
	*fakeRoleDeleter
	profiles map[string][]string // profile -> roles
	tags     map[string]map[string]string
	errOn    string
}

func (f *fakeProfiles) GetInstanceProfile(_ context.Context, in *iam.GetInstanceProfileInput, _ ...func(*iam.Options)) (*iam.GetInstanceProfileOutput, error) {
	if f.errOn == "GetInstanceProfile" {
		return nil, errors.New("AccessDenied")
	}
	roles, ok := f.profiles[aws.ToString(in.InstanceProfileName)]
	if !ok {
		return nil, &iamtypes.NoSuchEntityException{}
	}
	ip := &iamtypes.InstanceProfile{InstanceProfileName: in.InstanceProfileName}
	for _, r := range roles {
		ip.Roles = append(ip.Roles, iamtypes.Role{RoleName: aws.String(r)})
	}
	return &iam.GetInstanceProfileOutput{InstanceProfile: ip}, nil
}

func (f *fakeProfiles) ListInstanceProfileTags(_ context.Context, in *iam.ListInstanceProfileTagsInput, _ ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error) {
	switch f.errOn {
	case "ListInstanceProfileTags":
		return nil, errors.New("AccessDenied")
	case "ListNoSuchEntity":
		return nil, &iamtypes.NoSuchEntityException{}
	}
	var out []iamtypes.Tag
	for k, v := range f.tags[aws.ToString(in.InstanceProfileName)] {
		out = append(out, iamtypes.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return &iam.ListInstanceProfileTagsOutput{Tags: out}, nil
}

func (f *fakeProfiles) RemoveRoleFromInstanceProfile(_ context.Context, in *iam.RemoveRoleFromInstanceProfileInput, _ ...func(*iam.Options)) (*iam.RemoveRoleFromInstanceProfileOutput, error) {
	if f.errOn == "RemoveRoleFromInstanceProfile" {
		return nil, errors.New("AccessDenied")
	}
	f.order = append(f.order, "remove "+aws.ToString(in.RoleName)+" from "+aws.ToString(in.InstanceProfileName))
	f.profiles[aws.ToString(in.InstanceProfileName)] = nil
	return &iam.RemoveRoleFromInstanceProfileOutput{}, nil
}

func (f *fakeProfiles) DeleteInstanceProfile(_ context.Context, in *iam.DeleteInstanceProfileInput, _ ...func(*iam.Options)) (*iam.DeleteInstanceProfileOutput, error) {
	if f.errOn == "DeleteInstanceProfile" {
		return nil, errors.New("AccessDenied")
	}
	f.order = append(f.order, "delete-profile "+aws.ToString(in.InstanceProfileName))
	delete(f.profiles, aws.ToString(in.InstanceProfileName))
	return &iam.DeleteInstanceProfileOutput{}, nil
}

// with returns a copy of m with the key/value pairs kv added.
func with(m map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

func newFakeProfiles() *fakeProfiles {
	return &fakeProfiles{
		fakeRoleDeleter: &fakeRoleDeleter{
			inline:   map[string][]string{InstanceRoleName: {"spored-baseline-policy"}},
			attached: map[string][]string{InstanceRoleName: {"arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"}},
			exists:   map[string]bool{InstanceRoleName: true, "gpu-role": true},
		},
		profiles: map[string][]string{InstanceRoleName: {InstanceRoleName}, "gpu-role": {"gpu-role"}, "theirs": {"theirs"}},
		tags: map[string]map[string]string{
			InstanceRoleName: InstanceProfileTags(),
			"gpu-role":       InstanceProfileTags(),
			"theirs":         {"spawn:managed": "true"},
		},
	}
}

func TestDeleteInstanceRole(t *testing.T) {
	f := newFakeProfiles()
	gone, err := DeleteInstanceRole(context.Background(), f)
	if err != nil || !gone {
		t.Fatalf("DeleteInstanceRole = %v, %v", gone, err)
	}
	got := strings.Join(f.order, "; ")
	for _, want := range []string{"remove " + InstanceRoleName + " from " + InstanceRoleName, "delete-profile " + InstanceRoleName,
		"delete-policy " + InstanceRoleName + "/spored-baseline-policy"} {
		if !strings.Contains(got, want) {
			t.Errorf("order %q lacks %q", got, want)
		}
	}
	// Idempotent: everything already gone.
	f2 := newFakeProfiles()
	delete(f2.profiles, InstanceRoleName)
	f2.exists = map[string]bool{}
	if gone, err := DeleteInstanceRole(context.Background(), f2); err != nil || gone {
		t.Errorf("second run = %v, %v", gone, err)
	}
}

func TestDeleteManagedInstanceProfile(t *testing.T) {
	ctx := context.Background()
	f := newFakeProfiles()
	if gone, err := DeleteManagedInstanceProfile(ctx, f, "gpu-role"); err != nil || !gone {
		t.Errorf("tagged profile: %v, %v", gone, err)
	}
	if !f.exists["gpu-role"] {
		t.Error("the administrator's role was deleted")
	}
	// lagotto#412: one setup did not make, or that is not lagotto's by its
	// tags, is left in place, saying why and how to delete it by hand.
	if gone, err := DeleteManagedInstanceProfile(ctx, f, "theirs"); gone || !errors.Is(err, ErrNotLagottos) ||
		!strings.Contains(err.Error(), "aws iam delete-instance-profile --instance-profile-name theirs") || f.profiles["theirs"] == nil {
		t.Errorf("untagged profile: %v, %v", gone, err)
	}
	if gone, err := DeleteManagedInstanceProfile(ctx, f, "absent"); err != nil || gone {
		t.Errorf("absent profile: %v, %v", gone, err)
	}
	// lagotto#419: lagotto's marker and managed-by=lagotto beside spawn's
	// legacy pair (lagotto#341's profile, made through spawn's library before
	// spawn v0.186.0) is lagotto's: managed-by is the claim (libs#87).
	f.profiles["aws-realign-gpu-instance"] = []string{"aws-realign-gpu-instance"}
	f.tags["aws-realign-gpu-instance"] = with(ManagedProfileTags(), "spawn:managed", "true", "spawn:created-by", "spawn", tags.ManagedBy, "lagotto")
	if gone, err := DeleteManagedInstanceProfile(ctx, f, "aws-realign-gpu-instance"); !gone || err != nil || f.profiles["aws-realign-gpu-instance"] != nil {
		t.Errorf("lagotto's profile beside spawn's legacy pair: gone %v err %v", gone, err)
	}
	// lagotto#341: lagotto's marker on a profile another tool claims: a
	// managed-by naming it, or with no managed-by its legacy tags. Refused,
	// named, and nothing is removed from it.
	for name, tg := range map[string]map[string]string{
		"spawn-managed":    with(ManagedProfileTags(), "spawn:managed", "true", "spawn:created-by", "spawn"),
		"created-by-spawn": with(ManagedProfileTags(), "spawn:created-by", "spawn"),
		"calques":          with(ManagedProfileTags(), tags.ManagedBy, "calque"),
		"calque-legacy":    with(ManagedProfileTags(), "calque:managed", "true"),
	} {
		f.profiles[name] = []string{name}
		f.tags[name] = tg
		f.order = nil
		gone, err := DeleteManagedInstanceProfile(ctx, f, name)
		var ce *ClaimedError
		if gone || !errors.Is(err, ErrClaimedByAnotherTool) || !errors.As(err, &ce) || ce.Name != name ||
			!strings.Contains(err.Error(), "left in place") {
			t.Errorf("%s: gone %v err %v", name, gone, err)
		}
		if len(f.order) != 0 || f.profiles[name] == nil {
			t.Errorf("%s: changed %v", name, f.order)
		}
		if gone, err := DeleteInstanceProfile(ctx, f, name); gone || !errors.Is(err, ErrClaimedByAnotherTool) {
			t.Errorf("per-profile deleter, %s: %v %v", name, gone, err)
		}
	}
	// A profile whose tags vanish between the reads is absent, not an error.
	g := newFakeProfiles()
	g.errOn = "ListNoSuchEntity"
	if gone, err := DeleteManagedInstanceProfile(ctx, g, "gpu-role"); gone || err != nil {
		t.Errorf("tags gone mid-delete: %v %v", gone, err)
	}
	for _, op := range []string{"GetInstanceProfile", "ListInstanceProfileTags", "RemoveRoleFromInstanceProfile", "DeleteInstanceProfile"} {
		f := newFakeProfiles()
		f.errOn = op
		if _, err := DeleteManagedInstanceProfile(ctx, f, "gpu-role"); err == nil {
			t.Errorf("%s failure was not reported", op)
		}
	}
}

// TestDeleteRoleOnlyLagottos: the per-role deleter of `teardown --plan`
// (#325) refuses any role that is not lagotto's, before any IAM call.
func TestDeleteRoleOnlyLagottos(t *testing.T) {
	if _, err := DeleteRole(context.Background(), nil, "team-gpu"); err == nil {
		t.Error("DeleteRole accepted an administrator's role")
	}
}

// TestDeleteInstanceProfilePerProfile: lagotto's own profile is deleted
// without its tag being consulted; any other only when setup created it.
func TestDeleteInstanceProfilePerProfile(t *testing.T) {
	ctx := context.Background()
	f := newFakeProfiles()
	f.tags[InstanceRoleName] = nil // an untagged profile of lagotto's own name
	if gone, err := DeleteInstanceProfile(ctx, f, InstanceRoleName); !gone || err != nil {
		t.Errorf("lagotto's profile: %v, %v", gone, err)
	}
	if gone, err := DeleteInstanceProfile(ctx, f, "theirs"); gone || !errors.Is(err, ErrNotLagottos) || f.profiles["theirs"] == nil {
		t.Errorf("someone else's profile: %v, %v (profiles %v)", gone, err, f.profiles)
	}
	if gone, err := DeleteInstanceProfile(ctx, f, "gpu-role"); !gone || err != nil {
		t.Errorf("setup's profile for an authorized role: %v, %v", gone, err)
	}
	if gone, err := DeleteRole(ctx, f, InstanceRoleName); !gone || err != nil {
		t.Errorf("DeleteRole(%s) = %v, %v", InstanceRoleName, gone, err)
	}
}

// TestDeleteManagedInstanceProfileNeedsLagottosTag (lagotto#412): `setup
// --revoke-instance-role` deletes the profile setup made for an
// administrator's role only when it is lagotto's by its tags,
// spore-host:managed-by=lagotto and not spore-host:role=service, as well as
// setup's create marker. The legacy marker alone, the tag without the marker,
// and spore.host's own service's are refused, saying why and how to delete it
// by hand, and nothing is called on the profile or the role but the reads.
// Before, the marker alone was enough.
func TestDeleteManagedInstanceProfileNeedsLagottosTag(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		tags map[string]string
		why  string
	}{
		{"legacy marker only", ManagedProfileTags(), "carries setup's lagotto:managed=instance-profile marker but is not tagged spore-host:managed-by=lagotto"},
		{"tag without the marker", map[string]string{tags.ManagedBy: "lagotto"}, "no lagotto:managed=instance-profile tag"},
		{"the service's", with(InstanceProfileTags(), tags.Role, tags.RoleService), "spore-host:role=service"},
		{"untagged", nil, "no lagotto:managed=instance-profile tag"},
	} {
		f := newFakeProfiles()
		f.tags["gpu-role"] = c.tags
		gone, err := DeleteManagedInstanceProfile(ctx, f, "gpu-role")
		var nl *ProfileNotLagottosError
		if gone || !errors.As(err, &nl) || !errors.Is(err, ErrNotLagottos) || nl.Name != "gpu-role" || !strings.Contains(err.Error(), c.why) ||
			!strings.Contains(err.Error(), "aws iam remove-role-from-instance-profile --instance-profile-name gpu-role --role-name gpu-role") {
			t.Errorf("%s: gone %v err %v, want a refusal saying %q", c.name, gone, err, c.why)
		}
		if len(f.order) != 0 || f.profiles["gpu-role"] == nil || !f.exists["gpu-role"] {
			t.Errorf("%s: changed %v (profile %v, role there %v)", c.name, f.order, f.profiles["gpu-role"], f.exists["gpu-role"])
		}
	}
	// The tags setup writes pass: the profile goes, and the role stays.
	f := newFakeProfiles()
	if gone, err := DeleteManagedInstanceProfile(ctx, f, "gpu-role"); !gone || err != nil || !f.exists["gpu-role"] {
		t.Errorf("setup's profile: %v, %v (role there %v)", gone, err, f.exists["gpu-role"])
	}
}
