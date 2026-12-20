package runtimeiam

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/permission"
)

// probeIAM answers every call as IAM answers one on a name that does not
// exist (NoSuchEntity), unless answer says otherwise for the operation, and
// records each call's names.
type probeIAM struct {
	answer map[string]error
	calls  []string
	names  []string
}

func (p *probeIAM) do(op string, names ...*string) error {
	p.calls = append(p.calls, op)
	for _, n := range names {
		p.names = append(p.names, aws.ToString(n))
	}
	if err, ok := p.answer[op]; ok {
		return err
	}
	return &iamtypes.NoSuchEntityException{Message: aws.String("not found")}
}

func (p *probeIAM) ListRolePolicies(_ context.Context, in *iam.ListRolePoliciesInput, _ ...func(*iam.Options)) (*iam.ListRolePoliciesOutput, error) {
	return &iam.ListRolePoliciesOutput{}, p.do("ListRolePolicies", in.RoleName)
}
func (p *probeIAM) DeleteRolePolicy(_ context.Context, in *iam.DeleteRolePolicyInput, _ ...func(*iam.Options)) (*iam.DeleteRolePolicyOutput, error) {
	return &iam.DeleteRolePolicyOutput{}, p.do("DeleteRolePolicy", in.RoleName)
}
func (p *probeIAM) ListAttachedRolePolicies(_ context.Context, in *iam.ListAttachedRolePoliciesInput, _ ...func(*iam.Options)) (*iam.ListAttachedRolePoliciesOutput, error) {
	return &iam.ListAttachedRolePoliciesOutput{}, p.do("ListAttachedRolePolicies", in.RoleName)
}
func (p *probeIAM) DetachRolePolicy(_ context.Context, in *iam.DetachRolePolicyInput, _ ...func(*iam.Options)) (*iam.DetachRolePolicyOutput, error) {
	return &iam.DetachRolePolicyOutput{}, p.do("DetachRolePolicy", in.RoleName)
}
func (p *probeIAM) DeleteRole(_ context.Context, in *iam.DeleteRoleInput, _ ...func(*iam.Options)) (*iam.DeleteRoleOutput, error) {
	return &iam.DeleteRoleOutput{}, p.do("DeleteRole", in.RoleName)
}
func (p *probeIAM) GetInstanceProfile(_ context.Context, in *iam.GetInstanceProfileInput, _ ...func(*iam.Options)) (*iam.GetInstanceProfileOutput, error) {
	return &iam.GetInstanceProfileOutput{}, p.do("GetInstanceProfile", in.InstanceProfileName)
}
func (p *probeIAM) ListInstanceProfileTags(_ context.Context, in *iam.ListInstanceProfileTagsInput, _ ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error) {
	return &iam.ListInstanceProfileTagsOutput{}, p.do("ListInstanceProfileTags", in.InstanceProfileName)
}
func (p *probeIAM) RemoveRoleFromInstanceProfile(_ context.Context, in *iam.RemoveRoleFromInstanceProfileInput, _ ...func(*iam.Options)) (*iam.RemoveRoleFromInstanceProfileOutput, error) {
	return &iam.RemoveRoleFromInstanceProfileOutput{}, p.do("RemoveRoleFromInstanceProfile", in.InstanceProfileName, in.RoleName)
}
func (p *probeIAM) DeleteInstanceProfile(_ context.Context, in *iam.DeleteInstanceProfileInput, _ ...func(*iam.Options)) (*iam.DeleteInstanceProfileOutput, error) {
	return &iam.DeleteInstanceProfileOutput{}, p.do("DeleteInstanceProfile", in.InstanceProfileName)
}

func apiErr(code string) error { return &smithy.GenericAPIError{Code: code, Message: code} }

// probedOnly checks that every name a probe sent cannot exist: never the
// real resource's.
func probedOnly(t *testing.T, p *probeIAM, real string) {
	t.Helper()
	for _, n := range p.names {
		if n == real || !permission.IsProbeName(n) {
			t.Errorf("a probe sent %q, not a probe name", n)
		}
	}
}

// TestCanDeleteRole (libs#79): every call DeleteRole makes is probed on a
// role that cannot exist; not found is allowed; IAM's refusal is denied and
// stops; anything else cannot tell.
func TestCanDeleteRole(t *testing.T) {
	ctx := context.Background()
	all := []string{"ListRolePolicies", "DeleteRolePolicy", "ListAttachedRolePolicies", "DetachRolePolicy", "DeleteRole"}
	for _, name := range LagottoRoles {
		p := &probeIAM{}
		if err := CanDeleteRole(ctx, p, "aws", "123456789012", name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if strings.Join(p.calls, ",") != strings.Join(all, ",") {
			t.Errorf("%s: calls %v, want %v", name, p.calls, all)
		}
		probedOnly(t, p, name)
		for _, n := range p.names {
			if len(n) > 64 || !strings.HasPrefix(n, "lagotto-") {
				t.Errorf("probe role %q: over IAM's 64, or not under lagotto's prefix", n)
			}
		}
	}
	for _, c := range []struct {
		op, code string
		denied   bool
		calls    int
	}{{"DetachRolePolicy", "AccessDenied", true, 4}, {"ListRolePolicies", "AccessDenied", true, 1}, {"DeleteRole", "Throttling", false, 5}} {
		p := &probeIAM{answer: map[string]error{c.op: apiErr(c.code)}}
		err := CanDeleteRole(ctx, p, "aws", "123456789012", RoleName)
		if err == nil || permission.Denied(err) != c.denied || len(p.calls) != c.calls || !strings.Contains(err.Error(), "iam:"+c.op) {
			t.Errorf("%s %s: %v (denied %v), %d calls", c.op, c.code, err, permission.Denied(err), len(p.calls))
		}
	}
	// A list that succeeds is allowed; a delete that succeeds cannot be told.
	p := &probeIAM{answer: map[string]error{"ListRolePolicies": nil, "DeleteRole": nil}}
	if err := CanDeleteRole(ctx, p, "aws", "123456789012", RoleName); err == nil || permission.Denied(err) {
		t.Errorf("a delete of a probe name that succeeded: %v", err)
	}
	for _, bad := range []struct{ partition, account, name string }{{"aws", "123456789012", "AdminRole"}, {"", "123456789012", RoleName}, {"aws", "", RoleName}} {
		p := &probeIAM{}
		if err := CanDeleteRole(ctx, p, bad.partition, bad.account, bad.name); err == nil || len(p.calls) != 0 {
			t.Errorf("%+v: %v, %d calls", bad, err, len(p.calls))
		}
	}
}

func TestCanDeleteInstanceProfile(t *testing.T) {
	ctx := context.Background()
	p := &probeIAM{}
	if err := CanDeleteInstanceProfile(ctx, p, InstanceRoleName); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(p.calls, ","); got != "GetInstanceProfile,RemoveRoleFromInstanceProfile,DeleteInstanceProfile" {
		t.Errorf("lagotto's own profile: calls %s", got)
	}
	probedOnly(t, p, InstanceRoleName)
	// Another profile is read for its tags first, as its delete does.
	p = &probeIAM{}
	if err := CanDeleteInstanceProfile(ctx, p, "research-role"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(p.calls, ","); got != "GetInstanceProfile,ListInstanceProfileTags,RemoveRoleFromInstanceProfile,DeleteInstanceProfile" {
		t.Errorf("setup's profile: calls %s", got)
	}
	p = &probeIAM{answer: map[string]error{"DeleteInstanceProfile": apiErr("AccessDenied")}}
	if err := CanDeleteInstanceProfile(ctx, p, "research-role"); !permission.Denied(err) {
		t.Errorf("denied: %v", err)
	}
	if err := CanDeleteInstanceProfile(ctx, &probeIAM{}, ""); err == nil {
		t.Error("no name: allowed")
	}
}
