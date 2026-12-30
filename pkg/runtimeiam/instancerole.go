package runtimeiam

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/spore-host/libs/tags"
	"github.com/spore-host/libs/tags/iamtags"

	"github.com/spore-host/lagotto/pkg/managedtags"
)

// ManagedProfileTagKey / ManagedProfileTagValue mark an instance profile (and
// lagotto's own instance role) that `lagotto setup` created. The deleters
// below remove only what carries it: an administrator's own role, and a
// profile someone else created for it, are left alone.
const (
	ManagedProfileTagKey   = "lagotto:managed"
	ManagedProfileTagValue = "instance-profile"
)

// ManagedProfileTags are the tags `setup` asks spawn to put on what it creates
// for an instance role. Before spawn v0.186.0 spawn added its own spawn:* tags
// to them ([RemoveSpawnLegacyTags]).
func ManagedProfileTags() map[string]string {
	return map[string]string{ManagedProfileTagKey: ManagedProfileTagValue}
}

// InstanceProfileTags are [ManagedProfileTags] plus the spore.host infrastructure tags
// (#324, scope "global"): what `setup` puts on lagotto's instance role, its
// profile, and the profile it creates for an authorized role.
func InstanceProfileTags(stamp ...managedtags.Stamp) map[string]string {
	return managedtags.With(ManagedProfileTags(),
		managedtags.FirstStamp(stamp).Infrastructure(managedtags.ScopeGlobal, managedtags.ComponentInstanceRole))
}

// backfillTags are the tags [EnsureInstanceRoleTags] may add to a role or
// profile lagotto created: [InstanceProfileTags] without the
// [ManagedProfileTagKey] marker, which is written only by lagotto's own
// successful create ([CreateInstanceProfile], or spawn's create of lagotto's
// own role), never onto something found (lagotto#341).
func backfillTags(stamp ...managedtags.Stamp) map[string]string {
	return managedtags.FirstStamp(stamp).Infrastructure(managedtags.ScopeGlobal, managedtags.ComponentInstanceRole)
}

// createdByLagotto reports whether t says lagotto created the role or
// profile: it carries the [ManagedProfileTagKey] marker its create wrote, and
// no other tool claims it. For lagotto's own fixed name (reserved true) only
// a spore-host:managed-by naming another tool counts against it, since
// lagotto created that role and profile through spawn's library, which
// stamped its spawn:* tags on whatever it created before spawn v0.186.0,
// possibly before lagotto tagged managed-by; for any other name the suite's
// claim rule applies ([managedtags.ForeignOwner]: spawn's pair counts only
// where no managed-by is set, lagotto#419).
func createdByLagotto(t map[string]string, reserved bool) bool {
	if t[ManagedProfileTagKey] != ManagedProfileTagValue {
		return false
	}
	if reserved {
		return managedtags.ForeignManagedBy(t) == ""
	}
	return managedtags.ForeignOwner(t) == ""
}

// InstanceProfileCreateAPI is the slice of IAM [CreateInstanceProfile] needs.
// *iam.Client satisfies it.
type InstanceProfileCreateAPI interface {
	CreateInstanceProfile(ctx context.Context, in *iam.CreateInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.CreateInstanceProfileOutput, error)
}

// CreateInstanceProfile is lagotto's own create of the instance profile
// name, tagged [InstanceProfileTags] in the same request, so the
// [ManagedProfileTagKey] marker exists only on a profile this create made.
// created is false, with no error, when the profile already exists: a found
// profile is never tagged here, whoever made it. The role is added to it
// afterwards by spawn's CreateOrGetInstanceProfile, which finds the profile
// and adds the role to it when it is empty.
//
// Before lagotto#341 setup let spawn's library create the profile, and that
// library stamps spawn:managed=true and spawn:created-by=spawn on every
// profile it creates, so a profile lagotto created carried two tools'
// ownership tags.
func CreateInstanceProfile(ctx context.Context, client InstanceProfileCreateAPI, name string, stamp ...managedtags.Stamp) (created bool, err error) {
	_, err = client.CreateInstanceProfile(ctx, &iam.CreateInstanceProfileInput{
		InstanceProfileName: aws.String(name),
		Tags:                iamtags.FromMap(InstanceProfileTags(stamp...)),
	})
	var exists *iamtypes.EntityAlreadyExistsException
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &exists):
		return false, nil
	}
	return false, fmt.Errorf("runtimeiam: create instance profile %s: %w", name, err)
}

// InstanceRoleTagAPI is the slice of IAM [EnsureInstanceRoleTags] needs.
// *iam.Client satisfies it.
type InstanceRoleTagAPI interface {
	GetRole(ctx context.Context, in *iam.GetRoleInput, optFns ...func(*iam.Options)) (*iam.GetRoleOutput, error)
	TagRole(ctx context.Context, in *iam.TagRoleInput, optFns ...func(*iam.Options)) (*iam.TagRoleOutput, error)
	ListInstanceProfileTags(ctx context.Context, in *iam.ListInstanceProfileTagsInput, optFns ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error)
	TagInstanceProfile(ctx context.Context, in *iam.TagInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.TagInstanceProfileOutput, error)
}

// EnsureInstanceRoleTags adds the spore.host tags (#324) to what lagotto
// created for the instance role name but an older lagotto left without them:
// the tags each lacks are added, and a spore-host:created already there is
// kept. It runs after the role and profile were ensured, so a missing one is
// an error.
//
// Only what lagotto created is tagged, and that is decided from the marker
// lagotto's create wrote ([ManagedProfileTagKey]), never added here: a role
// or profile without it, or one carrying another tool's ownership tags, is
// left exactly as it is (lagotto#341, where a profile already claimed by
// spawn's tags gained spore-host:managed-by=lagotto). For lagotto's own
// [InstanceRoleName] that is the role and its profile; for an
// administrator's authorized role it is the profile alone, and the role is
// never tagged.
func EnsureInstanceRoleTags(ctx context.Context, client InstanceRoleTagAPI, name string, stamp ...managedtags.Stamp) error {
	desired := backfillTags(stamp...)
	reserved := name == InstanceRoleName
	if reserved {
		out, err := client.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String(name)})
		if err != nil {
			return fmt.Errorf("runtimeiam: read role %s: %w", name, err)
		}
		var have map[string]string
		if out.Role != nil {
			have = iamtags.ToMap(out.Role.Tags)
		}
		if createdByLagotto(have, true) {
			if add := managedtags.Converge(have, desired); len(add) > 0 {
				if _, err := client.TagRole(ctx, &iam.TagRoleInput{RoleName: aws.String(name), Tags: iamtags.FromMap(add)}); err != nil {
					return fmt.Errorf("runtimeiam: tag role %s: %w", name, err)
				}
			}
		}
	}
	have, err := profileTags(ctx, client, name)
	if err != nil {
		return err
	}
	if !createdByLagotto(have, reserved) {
		return nil // not lagotto's to tag
	}
	if add := managedtags.Converge(have, desired); len(add) > 0 {
		if _, err := client.TagInstanceProfile(ctx, &iam.TagInstanceProfileInput{
			InstanceProfileName: aws.String(name), Tags: iamtags.FromMap(add),
		}); err != nil {
			return fmt.Errorf("runtimeiam: tag instance profile %s: %w", name, err)
		}
	}
	return nil
}

// profileTags reads every tag of the named instance profile.
func profileTags(ctx context.Context, client interface {
	ListInstanceProfileTags(ctx context.Context, in *iam.ListInstanceProfileTagsInput, optFns ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error)
}, name string) (map[string]string, error) {
	tags := map[string]string{}
	in := &iam.ListInstanceProfileTagsInput{InstanceProfileName: aws.String(name)}
	for {
		page, err := client.ListInstanceProfileTags(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("runtimeiam: read tags of instance profile %s: %w", name, err)
		}
		for k, v := range iamtags.ToMap(page.Tags) {
			tags[k] = v
		}
		if !page.IsTruncated || page.Marker == nil {
			return tags, nil
		}
		in.Marker = page.Marker
	}
}

// SpawnLegacyTagAPI is the slice of IAM [RemoveSpawnLegacyTags] needs.
// *iam.Client satisfies it.
type SpawnLegacyTagAPI interface {
	GetRole(ctx context.Context, in *iam.GetRoleInput, optFns ...func(*iam.Options)) (*iam.GetRoleOutput, error)
	UntagRole(ctx context.Context, in *iam.UntagRoleInput, optFns ...func(*iam.Options)) (*iam.UntagRoleOutput, error)
	ListInstanceProfileTags(ctx context.Context, in *iam.ListInstanceProfileTagsInput, optFns ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error)
	UntagInstanceProfile(ctx context.Context, in *iam.UntagInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.UntagInstanceProfileOutput, error)
}

// RemoveSpawnLegacyTags removes spawn's legacy tags
// ([managedtags.LegacySpawnKeys]: spawn:managed, spawn:created-by,
// spawn:created-at, spawn:created) from what lagotto created for the
// instance role name, each when it is tagged spore-host:managed-by=lagotto
// (lagotto#409, step 3 of spore-host/libs#87). spawn's library added them to
// every role and profile it created before spawn v0.186.0, lagotto's
// included, so such a role or profile is claimed by spawn as well as
// lagotto. spawn no longer adds them to another tool's IAM, and never
// removes them from it: that is the owning tool's to do.
//
// For lagotto's own [InstanceRoleName] that is the role and its profile. For
// an administrator's authorized role it is the profile alone: the role is
// the administrator's, and it is never read or written here, whatever its
// tags say. A role or profile whose spore-host:managed-by names another
// tool, or that has none, is left as it is. Each removal is one UntagRole or
// UntagInstanceProfile naming exactly the keys present, so what is already
// clean costs no write. It runs after the role and profile were ensured and
// tagged ([EnsureInstanceRoleTags]), and reads their tags again.
//
// It is best-effort, and the error is for the caller to warn about: the role
// and profile work with spawn's tags on them. It names each role or profile
// left as it was and the action that was refused (iam:UntagRole,
// iam:UntagInstanceProfile).
func RemoveSpawnLegacyTags(ctx context.Context, client SpawnLegacyTagAPI, name string) error {
	var kept joinedErrors
	if name == InstanceRoleName {
		out, err := client.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String(name)})
		var have map[string]string
		if err == nil && out != nil && out.Role != nil {
			have = iamtags.ToMap(out.Role.Tags)
		}
		switch keys := managedtags.LegacySpawnKeys(have); {
		case err != nil:
			kept = append(kept, fmt.Errorf("read tags of role %s: %w", name, err))
		case len(keys) > 0:
			if _, err := client.UntagRole(ctx, &iam.UntagRoleInput{RoleName: aws.String(name), TagKeys: keys}); err != nil {
				kept = append(kept, fmt.Errorf("role %s keeps %s (iam:UntagRole): %w", name, strings.Join(keys, ", "), err))
			}
		}
	}
	have, err := profileTags(ctx, client, name)
	switch keys := managedtags.LegacySpawnKeys(have); {
	case err != nil:
		kept = append(kept, err)
	case len(keys) > 0:
		if _, err := client.UntagInstanceProfile(ctx, &iam.UntagInstanceProfileInput{
			InstanceProfileName: aws.String(name), TagKeys: keys,
		}); err != nil {
			kept = append(kept, fmt.Errorf("instance profile %s keeps %s (iam:UntagInstanceProfile): %w", name, strings.Join(keys, ", "), err))
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return fmt.Errorf("could not remove spawn's legacy ownership tags, so spawn's tags still claim what lagotto created "+
		"as well (spore-host/libs#87); it works as before, and setup tries again on its next run: %w", kept)
}

// joinedErrors is errors.Join on one line: its messages joined by "; ".
type joinedErrors []error

func (e joinedErrors) Error() string {
	msgs := make([]string, len(e))
	for i, err := range e {
		msgs[i] = err.Error()
	}
	return strings.Join(msgs, "; ")
}

func (e joinedErrors) Unwrap() []error { return e }

// InstanceRoleDeleteAPI is the slice of IAM the instance-role deleters need.
// *iam.Client satisfies it.
type InstanceRoleDeleteAPI interface {
	RoleDeleteAPI
	GetInstanceProfile(ctx context.Context, in *iam.GetInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.GetInstanceProfileOutput, error)
	ListInstanceProfileTags(ctx context.Context, in *iam.ListInstanceProfileTagsInput, optFns ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error)
	RemoveRoleFromInstanceProfile(ctx context.Context, in *iam.RemoveRoleFromInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.RemoveRoleFromInstanceProfileOutput, error)
	DeleteInstanceProfile(ctx context.Context, in *iam.DeleteInstanceProfileInput, optFns ...func(*iam.Options)) (*iam.DeleteInstanceProfileOutput, error)
}

// DeleteInstanceRole is the named deleter for lagotto's own instance role
// ([InstanceRoleName]) and its same-named instance profile, both created by
// `lagotto setup`. It empties the profile, deletes it, then deletes the role's
// inline and managed policies and the role. Absent pieces are skipped, so it
// is idempotent. deleted reports whether the role existed.
//
// Like [DeleteRoles] it must run only when no poller is left in any region:
// instances a poller launches use this profile.
func DeleteInstanceRole(ctx context.Context, client InstanceRoleDeleteAPI) (deleted bool, err error) {
	if _, err := deleteProfile(ctx, client, InstanceRoleName, false); err != nil {
		return false, err
	}
	return deleteRole(ctx, client, InstanceRoleName)
}

// DeleteManagedInstanceProfile deletes the instance profile named after an
// administrator's authorized role, but only when it is lagotto's
// ([managedtags.IsLagottos]: tagged spore-host:managed-by=lagotto, and not
// spore-host:role=service; lagotto#412) and `setup` created it (it carries
// [ManagedProfileTagKey], which only setup's own create writes). The role
// itself is the administrator's and is never read, tagged or changed here:
// the profile is emptied of it and deleted, nothing else. A profile that
// another tool claims ([managedtags.ForeignOwner]: a managed-by naming it,
// or with no managed-by its legacy tags, such as spawn:managed=true) is
// refused with an error wrapping
// [ErrClaimedByAnotherTool]: two tools claim it, and lagotto does not delete
// what another tool may still use (lagotto#341). Any other profile that is
// there but is not lagotto's is refused with a [ProfileNotLagottosError],
// wrapping [ErrNotLagottos], which says why and how to delete it by hand.
// Called when `setup --revoke-instance-role` revokes the role.
func DeleteManagedInstanceProfile(ctx context.Context, client InstanceRoleDeleteAPI, name string) (deleted bool, err error) {
	return deleteProfile(ctx, client, name, true)
}

// deleteProfile removes every role from the named instance profile and
// deletes it. With requireTag, a profile that is not lagotto's by its tags
// ([profileNotLagottos]) is left alone, with an error that says why.
func deleteProfile(ctx context.Context, client InstanceRoleDeleteAPI, name string, requireTag bool) (bool, error) {
	out, err := client.GetInstanceProfile(ctx, &iam.GetInstanceProfileInput{InstanceProfileName: aws.String(name)})
	if err != nil {
		if isNoSuchEntity(err) {
			return false, nil
		}
		return false, fmt.Errorf("runtimeiam: read instance profile %s: %w", name, err)
	}
	if requireTag {
		have, err := profileTags(ctx, client, name)
		if err != nil {
			if isNoSuchEntity(err) {
				return false, nil
			}
			return false, err
		}
		if tool := managedtags.ForeignOwner(have); tool != "" && have[ManagedProfileTagKey] == ManagedProfileTagValue {
			return false, &ClaimedError{Name: name, Tool: tool}
		}
		if why := profileNotLagottos(have); why != "" {
			return false, &ProfileNotLagottosError{Name: name, Why: why}
		}
	}
	if out.InstanceProfile != nil {
		for _, r := range out.InstanceProfile.Roles {
			if _, err := client.RemoveRoleFromInstanceProfile(ctx, &iam.RemoveRoleFromInstanceProfileInput{
				InstanceProfileName: aws.String(name), RoleName: r.RoleName,
			}); err != nil && !isNoSuchEntity(err) {
				return false, fmt.Errorf("runtimeiam: remove role %s from instance profile %s: %w", aws.ToString(r.RoleName), name, err)
			}
		}
	}
	if _, err := client.DeleteInstanceProfile(ctx, &iam.DeleteInstanceProfileInput{InstanceProfileName: aws.String(name)}); err != nil {
		if isNoSuchEntity(err) {
			return false, nil
		}
		return false, fmt.Errorf("runtimeiam: delete instance profile %s: %w", name, err)
	}
	return true, nil
}

// profileNotLagottos says why an instance profile's tags (t) do not say
// `setup` made it for lagotto, or "" when they do: it must be lagotto's
// ([managedtags.IsLagottos], lagotto#412) and carry setup's create marker
// [ManagedProfileTagKey] (lagotto#341). Every profile setup has created
// since lagotto#324 carries both, and each setup run adds the first to the
// profile of a role still authorized that carries the marker.
func profileNotLagottos(t map[string]string) string {
	marker := t[ManagedProfileTagKey] == ManagedProfileTagValue
	switch {
	case tags.IsService(t), managedtags.ForeignManagedBy(t) != "":
		return managedtags.NotLagottos(t)
	case !marker:
		return fmt.Sprintf("it has no %s=%s tag, which setup writes only on a profile its own create made (lagotto#341), "+
			"so setup did not make it", ManagedProfileTagKey, ManagedProfileTagValue)
	case !tags.IsManagedBy(t, tags.ToolLagotto):
		return fmt.Sprintf("it carries setup's %s=%s marker but is not tagged %s=%s, which setup has added to the profiles it makes "+
			"since lagotto#324, so only that legacy marker says it is lagotto's (lagotto#329). 'lagotto setup --instance-role <role>' "+
			"adds the tag to a profile setup made (and authorizes the role again); then revoke it again",
			ManagedProfileTagKey, ManagedProfileTagValue, tags.ManagedBy, tags.ToolLagotto)
	}
	return ""
}

// ErrNotLagottos is what the instance-profile deleters wrap when a profile's
// tags do not say `setup` made it for lagotto (lagotto#412).
var ErrNotLagottos = errors.New("not lagotto's")

// ProfileNotLagottosError is the refusal to delete instance profile Name,
// whose tags do not say `setup` made it for lagotto (Why).
type ProfileNotLagottosError struct{ Name, Why string }

func (e *ProfileNotLagottosError) Error() string {
	return fmt.Sprintf("instance profile %s left in place: %s. Delete it yourself if it is yours (the role keeps everything else): "+
		"aws iam remove-role-from-instance-profile --instance-profile-name %s --role-name %s; "+
		"aws iam delete-instance-profile --instance-profile-name %s", e.Name, e.Why, e.Name, e.Name, e.Name)
}

func (e *ProfileNotLagottosError) Unwrap() error { return ErrNotLagottos }

// ErrClaimedByAnotherTool is what the instance-profile deleters wrap when a
// profile carries another tool's ownership tags as well as lagotto's.
var ErrClaimedByAnotherTool = errors.New("claimed by another tool")

// ClaimedError is the refusal to delete instance profile Name, whose tags say
// Tool manages it too.
type ClaimedError struct{ Name, Tool string }

func (e *ClaimedError) Error() string {
	return fmt.Sprintf("instance profile %s left in place: its tags say %s manages it as well as lagotto, and lagotto "+
		"does not delete what another tool may still use. Remove lagotto's tags from it (%s, %s) to settle its owner",
		e.Name, e.Tool, ManagedProfileTagKey, "spore-host:*")
}

func (e *ClaimedError) Unwrap() error { return ErrClaimedByAnotherTool }

// DeleteInstanceProfile is the per-profile deleter of `lagotto teardown
// --plan` (#325): lagotto's own instance profile ([InstanceRoleName]) as
// [DeleteInstanceRole] removes it, and any other profile only as
// [DeleteManagedInstanceProfile] does, when it is lagotto's and `setup`
// created it (else an error). deleted is false when the profile was absent.
func DeleteInstanceProfile(ctx context.Context, client InstanceRoleDeleteAPI, name string) (deleted bool, err error) {
	return deleteProfile(ctx, client, name, name != InstanceRoleName)
}
