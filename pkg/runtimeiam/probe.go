package runtimeiam

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"

	"github.com/spore-host/lagotto/pkg/awsarn"
	"github.com/spore-host/lagotto/pkg/permprobe"
)

// IAM's name limits, for the probes' names.
const (
	maxRoleName    = 64
	maxProfileName = 128
)

// CanDeleteRole checks, changing nothing, that the caller may make every call
// [DeleteRole] makes on role name (libs#79): each is sent on a role that
// cannot exist, named with name as its prefix (package permprobe). nil:
// every one is allowed; an error wrapping permission.ErrDenied: IAM refused
// one; any other error: it cannot tell. Like DeleteRole it refuses a name
// that is not one of lagotto's roles.
func CanDeleteRole(ctx context.Context, client RoleDeleteAPI, partition, accountID, name string) error {
	if !isLagottoRole(name) {
		return fmt.Errorf("runtimeiam: delete role %s: not one of lagotto's roles", name)
	}
	if partition == "" || accountID == "" {
		return errors.New("runtimeiam: cannot probe a role delete: the account's partition or ID is unknown")
	}
	role := aws.String(permprobe.Name(name, maxRoleName))
	policy := aws.String(awsarn.IAM(partition, accountID, "policy/"+permprobe.Name(name, maxProfileName)))
	return permprobe.Run(
		permprobe.Call{Action: "iam:ListRolePolicies", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.ListRolePolicies(ctx, &iam.ListRolePoliciesInput{RoleName: role})
			return err
		}},
		permprobe.Call{Action: "iam:DeleteRolePolicy", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: role, PolicyName: role})
			return err
		}},
		permprobe.Call{Action: "iam:ListAttachedRolePolicies", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.ListAttachedRolePolicies(ctx, &iam.ListAttachedRolePoliciesInput{RoleName: role})
			return err
		}},
		permprobe.Call{Action: "iam:DetachRolePolicy", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DetachRolePolicy(ctx, &iam.DetachRolePolicyInput{RoleName: role, PolicyArn: policy})
			return err
		}},
		permprobe.Call{Action: "iam:DeleteRole", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: role})
			return err
		}},
	)
}

// CanDeleteInstanceProfile checks, changing nothing, that the caller may
// make every call [DeleteInstanceProfile] makes on profile name (libs#79), as
// [CanDeleteRole] does for a role.
func CanDeleteInstanceProfile(ctx context.Context, client InstanceRoleDeleteAPI, name string) error {
	if name == "" {
		return errors.New("runtimeiam: cannot probe an instance profile delete: no name")
	}
	profile := aws.String(permprobe.Name(name, maxProfileName))
	role := aws.String(permprobe.Name(InstanceRoleName, maxRoleName))
	calls := []permprobe.Call{{Action: "iam:GetInstanceProfile", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
		_, err := client.GetInstanceProfile(ctx, &iam.GetInstanceProfileInput{InstanceProfileName: profile})
		return err
	}}}
	if name != InstanceRoleName {
		// Another profile is deleted only once its tags say setup made it.
		calls = append(calls, permprobe.Call{Action: "iam:ListInstanceProfileTags", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.ListInstanceProfileTags(ctx, &iam.ListInstanceProfileTagsInput{InstanceProfileName: profile})
			return err
		}})
	}
	calls = append(calls,
		permprobe.Call{Action: "iam:RemoveRoleFromInstanceProfile", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.RemoveRoleFromInstanceProfile(ctx, &iam.RemoveRoleFromInstanceProfileInput{InstanceProfileName: profile, RoleName: role})
			return err
		}},
		permprobe.Call{Action: "iam:DeleteInstanceProfile", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DeleteInstanceProfile(ctx, &iam.DeleteInstanceProfileInput{InstanceProfileName: profile})
			return err
		}},
	)
	return permprobe.Run(calls...)
}

// isLagottoRole reports whether name is one of [LagottoRoles].
func isLagottoRole(name string) bool {
	for _, n := range LagottoRoles {
		if n == name {
			return true
		}
	}
	return false
}
