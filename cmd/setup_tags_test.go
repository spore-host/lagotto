package cmd

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go/middleware"
	"github.com/spore-host/libs/tags"
	"github.com/spore-host/libs/tags/iamtags"
	"github.com/spore-host/libs/tags/tagtest"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/testutil"
)

// memIAM is an in-memory IAM for setup's create paths (#324) and the
// teardown paths that undo them: roles with their tags, permissions boundary,
// inline and attached policies; instance profiles; and managed policies, the
// CLI-user policy and spawn's own (#387). It answers real SDK clients through
// testutil.AnswerFrom, so the tagtest detector sees exactly what setup and
// spawn send.
type memIAM struct {
	roles    map[string]map[string]string // role -> tags
	boundary map[string]string            // role -> permissions boundary ARN
	profiles map[string]map[string]string // profile -> tags
	inProf   map[string][]string          // profile -> roles
	inline   map[string]string            // role/policy -> doc
	attached map[string][]string          // role -> attached managed policy ARNs
	// policy and policyV are the CLI-user policy (cliiam.PolicyARN): its tags,
	// nil when it is absent, and its default document.
	policy  map[string]string
	policyV string
	// managed are every other managed policy, by ARN: spawn's.
	managed map[string]*memPolicy
	// policyWrites logs every write naming a managed policy or a role's
	// permissions boundary, as "Operation target".
	policyWrites []string
	// createProfileErr, when set, is CreateInstanceProfile's answer.
	createProfileErr error
	// untags logs every UntagRole and UntagInstanceProfile, as "Operation
	// target key,key", refused or not; untagErr, by operation, is the
	// answer of one refused, which changes nothing.
	untags   []string
	untagErr map[string]error
}

// memPolicy is one managed policy other than the CLI-user policy.
type memPolicy struct {
	path, name, doc string
	tags            map[string]string
}

const memAccount = "123456789012"

func newMemIAM() *memIAM {
	return &memIAM{roles: map[string]map[string]string{}, boundary: map[string]string{}, profiles: map[string]map[string]string{},
		inProf: map[string][]string{}, inline: map[string]string{}, attached: map[string][]string{}, managed: map[string]*memPolicy{}}
}

func noEntity() error { return &iamtypes.NoSuchEntityException{Message: aws.String("not found")} }

func deleteConflict(why string) error {
	return &iamtypes.DeleteConflictException{Message: aws.String(why)}
}

func merge(dst map[string]string, ts []iamtypes.Tag) {
	for k, v := range iamtags.ToMap(ts) {
		dst[k] = v
	}
}

func (m *memIAM) logWrite(op, target string) { m.policyWrites = append(m.policyWrites, op+" "+target) }

// isCLIPolicy reports whether arn is the CLI-user policy, which policy and
// policyV hold.
func isCLIPolicy(arn string) bool { return arn == cliiam.PolicyARN("aws", memAccount) }

func memPolicyARN(path, name string) string {
	if path == "" {
		path = "/"
	}
	return "arn:aws:iam::" + memAccount + ":policy" + path + name
}

func (m *memIAM) GetRole(_ context.Context, in *iam.GetRoleInput, _ ...func(*iam.Options)) (*iam.GetRoleOutput, error) {
	name := aws.ToString(in.RoleName)
	tg, ok := m.roles[name]
	if !ok {
		return nil, noEntity()
	}
	r := &iamtypes.Role{RoleName: in.RoleName, Arn: aws.String("arn:aws:iam::" + memAccount + ":role/" + name), Tags: iamtags.FromMap(tg)}
	if b, ok := m.boundary[name]; ok {
		r.PermissionsBoundary = &iamtypes.AttachedPermissionsBoundary{PermissionsBoundaryArn: aws.String(b),
			PermissionsBoundaryType: iamtypes.PermissionsBoundaryAttachmentTypePolicy}
	}
	return &iam.GetRoleOutput{Role: r}, nil
}

func (m *memIAM) CreateRole(_ context.Context, in *iam.CreateRoleInput, _ ...func(*iam.Options)) (*iam.CreateRoleOutput, error) {
	name := aws.ToString(in.RoleName)
	tg := map[string]string{}
	merge(tg, in.Tags)
	m.roles[name] = tg
	if b := aws.ToString(in.PermissionsBoundary); b != "" {
		m.boundary[name] = b
	}
	return &iam.CreateRoleOutput{Role: &iamtypes.Role{RoleName: in.RoleName}}, nil
}

func (m *memIAM) TagRole(_ context.Context, in *iam.TagRoleInput, _ ...func(*iam.Options)) (*iam.TagRoleOutput, error) {
	tg, ok := m.roles[aws.ToString(in.RoleName)]
	if !ok {
		return nil, noEntity()
	}
	merge(tg, in.Tags)
	return &iam.TagRoleOutput{}, nil
}

func (m *memIAM) UntagRole(_ context.Context, in *iam.UntagRoleInput, _ ...func(*iam.Options)) (*iam.UntagRoleOutput, error) {
	name := aws.ToString(in.RoleName)
	m.untags = append(m.untags, "UntagRole "+name+" "+strings.Join(in.TagKeys, ","))
	if err := m.untagErr["UntagRole"]; err != nil {
		return nil, err
	}
	tg, ok := m.roles[name]
	if !ok {
		return nil, noEntity()
	}
	for _, k := range in.TagKeys {
		delete(tg, k)
	}
	return &iam.UntagRoleOutput{}, nil
}

// DeleteRole refuses, as IAM does, a role that still has policies or is in an
// instance profile.
func (m *memIAM) DeleteRole(_ context.Context, in *iam.DeleteRoleInput, _ ...func(*iam.Options)) (*iam.DeleteRoleOutput, error) {
	name := aws.ToString(in.RoleName)
	if _, ok := m.roles[name]; !ok {
		return nil, noEntity()
	}
	if len(m.attached[name]) > 0 || len(m.inlineNames(name)) > 0 {
		return nil, deleteConflict("the role has policies")
	}
	for p, rs := range m.inProf {
		for _, r := range rs {
			if r == name {
				return nil, deleteConflict("the role is in instance profile " + p)
			}
		}
	}
	delete(m.roles, name)
	delete(m.boundary, name)
	return &iam.DeleteRoleOutput{}, nil
}

func (m *memIAM) PutRolePermissionsBoundary(_ context.Context, in *iam.PutRolePermissionsBoundaryInput, _ ...func(*iam.Options)) (*iam.PutRolePermissionsBoundaryOutput, error) {
	name := aws.ToString(in.RoleName)
	if _, ok := m.roles[name]; !ok {
		return nil, noEntity()
	}
	m.boundary[name] = aws.ToString(in.PermissionsBoundary)
	m.logWrite("PutRolePermissionsBoundary", name)
	return &iam.PutRolePermissionsBoundaryOutput{}, nil
}

func (m *memIAM) DeleteRolePermissionsBoundary(_ context.Context, in *iam.DeleteRolePermissionsBoundaryInput, _ ...func(*iam.Options)) (*iam.DeleteRolePermissionsBoundaryOutput, error) {
	delete(m.boundary, aws.ToString(in.RoleName))
	m.logWrite("DeleteRolePermissionsBoundary", aws.ToString(in.RoleName))
	return &iam.DeleteRolePermissionsBoundaryOutput{}, nil
}

func (m *memIAM) AttachRolePolicy(_ context.Context, in *iam.AttachRolePolicyInput, _ ...func(*iam.Options)) (*iam.AttachRolePolicyOutput, error) {
	role, arn := aws.ToString(in.RoleName), aws.ToString(in.PolicyArn)
	if _, ok := m.roles[role]; !ok {
		return nil, noEntity()
	}
	for _, a := range m.attached[role] {
		if a == arn {
			return &iam.AttachRolePolicyOutput{}, nil
		}
	}
	m.attached[role] = append(m.attached[role], arn)
	return &iam.AttachRolePolicyOutput{}, nil
}

func (m *memIAM) DetachRolePolicy(_ context.Context, in *iam.DetachRolePolicyInput, _ ...func(*iam.Options)) (*iam.DetachRolePolicyOutput, error) {
	role, arn := aws.ToString(in.RoleName), aws.ToString(in.PolicyArn)
	kept := m.attached[role][:0]
	found := false
	for _, a := range m.attached[role] {
		if a == arn {
			found = true
			continue
		}
		kept = append(kept, a)
	}
	if !found {
		return nil, noEntity()
	}
	m.attached[role] = kept
	return &iam.DetachRolePolicyOutput{}, nil
}

func (m *memIAM) ListAttachedRolePolicies(_ context.Context, in *iam.ListAttachedRolePoliciesInput, _ ...func(*iam.Options)) (*iam.ListAttachedRolePoliciesOutput, error) {
	role := aws.ToString(in.RoleName)
	if _, ok := m.roles[role]; !ok {
		return nil, noEntity()
	}
	out := &iam.ListAttachedRolePoliciesOutput{}
	for _, a := range m.attached[role] {
		out.AttachedPolicies = append(out.AttachedPolicies, iamtypes.AttachedPolicy{PolicyArn: aws.String(a),
			PolicyName: aws.String(a[strings.LastIndex(a, "/")+1:])})
	}
	return out, nil
}

func (m *memIAM) PutRolePolicy(_ context.Context, in *iam.PutRolePolicyInput, _ ...func(*iam.Options)) (*iam.PutRolePolicyOutput, error) {
	m.inline[aws.ToString(in.RoleName)+"/"+aws.ToString(in.PolicyName)] = aws.ToString(in.PolicyDocument)
	return &iam.PutRolePolicyOutput{}, nil
}

func (m *memIAM) GetRolePolicy(_ context.Context, in *iam.GetRolePolicyInput, _ ...func(*iam.Options)) (*iam.GetRolePolicyOutput, error) {
	doc, ok := m.inline[aws.ToString(in.RoleName)+"/"+aws.ToString(in.PolicyName)]
	if !ok {
		return nil, noEntity()
	}
	return &iam.GetRolePolicyOutput{PolicyDocument: aws.String(doc)}, nil
}

func (m *memIAM) inlineNames(role string) []string {
	var out []string
	for k := range m.inline {
		if r, name, _ := strings.Cut(k, "/"); r == role {
			out = append(out, name)
		}
	}
	return out
}

func (m *memIAM) ListRolePolicies(_ context.Context, in *iam.ListRolePoliciesInput, _ ...func(*iam.Options)) (*iam.ListRolePoliciesOutput, error) {
	role := aws.ToString(in.RoleName)
	if _, ok := m.roles[role]; !ok {
		return nil, noEntity()
	}
	return &iam.ListRolePoliciesOutput{PolicyNames: m.inlineNames(role)}, nil
}

func (m *memIAM) DeleteRolePolicy(_ context.Context, in *iam.DeleteRolePolicyInput, _ ...func(*iam.Options)) (*iam.DeleteRolePolicyOutput, error) {
	k := aws.ToString(in.RoleName) + "/" + aws.ToString(in.PolicyName)
	if _, ok := m.inline[k]; !ok {
		return nil, noEntity()
	}
	delete(m.inline, k)
	return &iam.DeleteRolePolicyOutput{}, nil
}

func (m *memIAM) GetInstanceProfile(_ context.Context, in *iam.GetInstanceProfileInput, _ ...func(*iam.Options)) (*iam.GetInstanceProfileOutput, error) {
	name := aws.ToString(in.InstanceProfileName)
	tg, ok := m.profiles[name]
	if !ok {
		return nil, noEntity()
	}
	p := &iamtypes.InstanceProfile{InstanceProfileName: in.InstanceProfileName, Tags: iamtags.FromMap(tg),
		Arn: aws.String("arn:aws:iam::" + memAccount + ":instance-profile/" + name)}
	for _, r := range m.inProf[name] {
		p.Roles = append(p.Roles, iamtypes.Role{RoleName: aws.String(r)})
	}
	return &iam.GetInstanceProfileOutput{InstanceProfile: p}, nil
}

func (m *memIAM) CreateInstanceProfile(_ context.Context, in *iam.CreateInstanceProfileInput, _ ...func(*iam.Options)) (*iam.CreateInstanceProfileOutput, error) {
	if m.createProfileErr != nil {
		return nil, m.createProfileErr
	}
	if _, ok := m.profiles[aws.ToString(in.InstanceProfileName)]; ok {
		// As IAM: an existing profile is neither replaced nor tagged.
		return nil, &iamtypes.EntityAlreadyExistsException{Message: aws.String("exists")}
	}
	tg := map[string]string{}
	merge(tg, in.Tags)
	m.profiles[aws.ToString(in.InstanceProfileName)] = tg
	return &iam.CreateInstanceProfileOutput{InstanceProfile: &iamtypes.InstanceProfile{InstanceProfileName: in.InstanceProfileName}}, nil
}

func (m *memIAM) AddRoleToInstanceProfile(_ context.Context, in *iam.AddRoleToInstanceProfileInput, _ ...func(*iam.Options)) (*iam.AddRoleToInstanceProfileOutput, error) {
	n := aws.ToString(in.InstanceProfileName)
	m.inProf[n] = append(m.inProf[n], aws.ToString(in.RoleName))
	return &iam.AddRoleToInstanceProfileOutput{}, nil
}

func (m *memIAM) RemoveRoleFromInstanceProfile(_ context.Context, in *iam.RemoveRoleFromInstanceProfileInput, _ ...func(*iam.Options)) (*iam.RemoveRoleFromInstanceProfileOutput, error) {
	n, role := aws.ToString(in.InstanceProfileName), aws.ToString(in.RoleName)
	var kept []string
	for _, r := range m.inProf[n] {
		if r != role {
			kept = append(kept, r)
		}
	}
	m.inProf[n] = kept
	return &iam.RemoveRoleFromInstanceProfileOutput{}, nil
}

func (m *memIAM) DeleteInstanceProfile(_ context.Context, in *iam.DeleteInstanceProfileInput, _ ...func(*iam.Options)) (*iam.DeleteInstanceProfileOutput, error) {
	n := aws.ToString(in.InstanceProfileName)
	if _, ok := m.profiles[n]; !ok {
		return nil, noEntity()
	}
	if len(m.inProf[n]) > 0 {
		return nil, deleteConflict("the instance profile has a role")
	}
	delete(m.profiles, n)
	delete(m.inProf, n)
	return &iam.DeleteInstanceProfileOutput{}, nil
}

func (m *memIAM) ListInstanceProfileTags(_ context.Context, in *iam.ListInstanceProfileTagsInput, _ ...func(*iam.Options)) (*iam.ListInstanceProfileTagsOutput, error) {
	tg, ok := m.profiles[aws.ToString(in.InstanceProfileName)]
	if !ok {
		return nil, noEntity()
	}
	return &iam.ListInstanceProfileTagsOutput{Tags: iamtags.FromMap(tg)}, nil
}

func (m *memIAM) TagInstanceProfile(_ context.Context, in *iam.TagInstanceProfileInput, _ ...func(*iam.Options)) (*iam.TagInstanceProfileOutput, error) {
	tg, ok := m.profiles[aws.ToString(in.InstanceProfileName)]
	if !ok {
		return nil, noEntity()
	}
	merge(tg, in.Tags)
	return &iam.TagInstanceProfileOutput{}, nil
}

func (m *memIAM) UntagInstanceProfile(_ context.Context, in *iam.UntagInstanceProfileInput, _ ...func(*iam.Options)) (*iam.UntagInstanceProfileOutput, error) {
	name := aws.ToString(in.InstanceProfileName)
	m.untags = append(m.untags, "UntagInstanceProfile "+name+" "+strings.Join(in.TagKeys, ","))
	if err := m.untagErr["UntagInstanceProfile"]; err != nil {
		return nil, err
	}
	tg, ok := m.profiles[name]
	if !ok {
		return nil, noEntity()
	}
	for _, k := range in.TagKeys {
		delete(tg, k)
	}
	return &iam.UntagInstanceProfileOutput{}, nil
}

func (m *memIAM) ListInstanceProfiles(context.Context, *iam.ListInstanceProfilesInput, ...func(*iam.Options)) (*iam.ListInstanceProfilesOutput, error) {
	out := &iam.ListInstanceProfilesOutput{}
	for _, n := range slices.Sorted(maps.Keys(m.profiles)) {
		out.InstanceProfiles = append(out.InstanceProfiles, iamtypes.InstanceProfile{InstanceProfileName: aws.String(n)})
	}
	return out, nil
}

func (m *memIAM) ListInstanceProfilesForRole(_ context.Context, in *iam.ListInstanceProfilesForRoleInput, _ ...func(*iam.Options)) (*iam.ListInstanceProfilesForRoleOutput, error) {
	role := aws.ToString(in.RoleName)
	if _, ok := m.roles[role]; !ok {
		return nil, noEntity()
	}
	out := &iam.ListInstanceProfilesForRoleOutput{}
	for _, n := range slices.Sorted(maps.Keys(m.inProf)) {
		if slices.Contains(m.inProf[n], role) {
			out.InstanceProfiles = append(out.InstanceProfiles, iamtypes.InstanceProfile{InstanceProfileName: aws.String(n),
				Arn: aws.String("arn:aws:iam::" + memAccount + ":instance-profile/" + n), Tags: iamtags.FromMap(m.profiles[n]),
				Roles: []iamtypes.Role{{RoleName: aws.String(role)}}})
		}
	}
	return out, nil
}

// hasSporedBaseline reports whether role holds spawn's spored baseline: the
// managed spored-baseline-policy-v<N> spawn attaches since spawn v0.163.1
// (spawn#1573), or the inline spored-baseline-policy it wrote before.
func (m *memIAM) hasSporedBaseline(role string) bool {
	for _, arn := range m.attached[role] {
		if p := m.managed[arn]; p != nil && isSpawnsPolicy(p.path, p.name) && strings.HasPrefix(p.name, "spored-baseline-policy-v") {
			return true
		}
	}
	_, ok := m.inline[role+"/spored-baseline-policy"]
	return ok
}

// attachments is how many roles have arn attached.
func (m *memIAM) attachments(arn string) (roles []string) {
	for r, as := range m.attached {
		for _, a := range as {
			if a == arn {
				roles = append(roles, r)
			}
		}
	}
	return roles
}

func (m *memIAM) GetPolicy(_ context.Context, in *iam.GetPolicyInput, _ ...func(*iam.Options)) (*iam.GetPolicyOutput, error) {
	arn := aws.ToString(in.PolicyArn)
	n := aws.Int32(int32(len(m.attachments(arn)))) //nolint:gosec // a handful of test roles
	if isCLIPolicy(arn) {
		if m.policy == nil {
			return nil, noEntity()
		}
		return &iam.GetPolicyOutput{Policy: &iamtypes.Policy{Arn: in.PolicyArn, PolicyName: aws.String(cliiam.PolicyName),
			DefaultVersionId: aws.String("v1"), AttachmentCount: n, Tags: iamtags.FromMap(m.policy)}}, nil
	}
	p, ok := m.managed[arn]
	if !ok {
		return nil, noEntity()
	}
	return &iam.GetPolicyOutput{Policy: &iamtypes.Policy{Arn: in.PolicyArn, PolicyName: aws.String(p.name), Path: aws.String(p.path),
		DefaultVersionId: aws.String("v1"), AttachmentCount: n, Tags: iamtags.FromMap(p.tags),
		PermissionsBoundaryUsageCount: aws.Int32(int32(m.boundaryUses(arn)))}}, nil //nolint:gosec // a handful of test roles
}

func (m *memIAM) GetPolicyVersion(_ context.Context, in *iam.GetPolicyVersionInput, _ ...func(*iam.Options)) (*iam.GetPolicyVersionOutput, error) {
	doc := m.policyV
	if arn := aws.ToString(in.PolicyArn); !isCLIPolicy(arn) {
		p, ok := m.managed[arn]
		if !ok {
			return nil, noEntity()
		}
		doc = p.doc
	}
	return &iam.GetPolicyVersionOutput{PolicyVersion: &iamtypes.PolicyVersion{VersionId: aws.String("v1"), IsDefaultVersion: true,
		Document: aws.String(doc)}}, nil
}

func (m *memIAM) CreatePolicy(_ context.Context, in *iam.CreatePolicyInput, _ ...func(*iam.Options)) (*iam.CreatePolicyOutput, error) {
	arn := memPolicyARN(aws.ToString(in.Path), aws.ToString(in.PolicyName))
	m.logWrite("CreatePolicy", arn)
	if isCLIPolicy(arn) {
		m.policy, m.policyV = map[string]string{}, aws.ToString(in.PolicyDocument)
		merge(m.policy, in.Tags)
		return &iam.CreatePolicyOutput{Policy: &iamtypes.Policy{Arn: aws.String(arn)}}, nil
	}
	if _, ok := m.managed[arn]; ok {
		return nil, &iamtypes.EntityAlreadyExistsException{Message: aws.String("exists")}
	}
	p := &memPolicy{path: aws.ToString(in.Path), name: aws.ToString(in.PolicyName), doc: aws.ToString(in.PolicyDocument), tags: map[string]string{}}
	merge(p.tags, in.Tags)
	m.managed[arn] = p
	return &iam.CreatePolicyOutput{Policy: &iamtypes.Policy{Arn: aws.String(arn), PolicyName: in.PolicyName, Path: in.Path}}, nil
}

func (m *memIAM) TagPolicy(_ context.Context, in *iam.TagPolicyInput, _ ...func(*iam.Options)) (*iam.TagPolicyOutput, error) {
	arn := aws.ToString(in.PolicyArn)
	m.logWrite("TagPolicy", arn)
	if isCLIPolicy(arn) {
		merge(m.policy, in.Tags)
		return &iam.TagPolicyOutput{}, nil
	}
	p, ok := m.managed[arn]
	if !ok {
		return nil, noEntity()
	}
	merge(p.tags, in.Tags)
	return &iam.TagPolicyOutput{}, nil
}

func (m *memIAM) CreatePolicyVersion(_ context.Context, in *iam.CreatePolicyVersionInput, _ ...func(*iam.Options)) (*iam.CreatePolicyVersionOutput, error) {
	arn := aws.ToString(in.PolicyArn)
	m.logWrite("CreatePolicyVersion", arn)
	if !isCLIPolicy(arn) {
		p, ok := m.managed[arn]
		if !ok {
			return nil, noEntity()
		}
		p.doc = aws.ToString(in.PolicyDocument)
		return &iam.CreatePolicyVersionOutput{}, nil
	}
	m.policyV = aws.ToString(in.PolicyDocument)
	return &iam.CreatePolicyVersionOutput{}, nil
}

func (m *memIAM) ListPolicyVersions(context.Context, *iam.ListPolicyVersionsInput, ...func(*iam.Options)) (*iam.ListPolicyVersionsOutput, error) {
	return &iam.ListPolicyVersionsOutput{Versions: []iamtypes.PolicyVersion{{VersionId: aws.String("v1"), IsDefaultVersion: true}}}, nil
}

func (m *memIAM) DeletePolicyVersion(_ context.Context, in *iam.DeletePolicyVersionInput, _ ...func(*iam.Options)) (*iam.DeletePolicyVersionOutput, error) {
	m.logWrite("DeletePolicyVersion", aws.ToString(in.PolicyArn))
	return &iam.DeletePolicyVersionOutput{}, nil
}

// boundaryUses is how many roles have arn as their permissions boundary.
func (m *memIAM) boundaryUses(arn string) int {
	n := 0
	for _, b := range m.boundary {
		if b == arn {
			n++
		}
	}
	return n
}

// DeletePolicy refuses, as IAM does, a policy still attached to a role or
// set as one's permissions boundary.
func (m *memIAM) DeletePolicy(_ context.Context, in *iam.DeletePolicyInput, _ ...func(*iam.Options)) (*iam.DeletePolicyOutput, error) {
	arn := aws.ToString(in.PolicyArn)
	m.logWrite("DeletePolicy", arn)
	if len(m.attachments(arn)) > 0 || m.boundaryUses(arn) > 0 {
		return nil, deleteConflict("the policy is attached, or a permissions boundary")
	}
	if isCLIPolicy(arn) {
		if m.policy == nil {
			return nil, noEntity()
		}
		m.policy, m.policyV = nil, ""
		return &iam.DeletePolicyOutput{}, nil
	}
	if _, ok := m.managed[arn]; !ok {
		return nil, noEntity()
	}
	delete(m.managed, arn)
	return &iam.DeletePolicyOutput{}, nil
}

func (m *memIAM) ListEntitiesForPolicy(_ context.Context, in *iam.ListEntitiesForPolicyInput, _ ...func(*iam.Options)) (*iam.ListEntitiesForPolicyOutput, error) {
	out := &iam.ListEntitiesForPolicyOutput{}
	for _, r := range m.attachments(aws.ToString(in.PolicyArn)) {
		out.PolicyRoles = append(out.PolicyRoles, iamtypes.PolicyRole{RoleName: aws.String(r)})
	}
	return out, nil
}

// GetCallerIdentity answers spawn's account lookup (STS is built from the
// same config).
func (m *memIAM) GetCallerIdentity(context.Context, *sts.GetCallerIdentityInput, ...func(*sts.Options)) (*sts.GetCallerIdentityOutput, error) {
	return &sts.GetCallerIdentityOutput{Account: aws.String(memAccount), UserId: aws.String("AIDAADMIN"),
		Arn: aws.String("arn:aws:iam::" + memAccount + ":user/admin")}, nil
}

// spawnPolicyNames are the managed policies spawn's library creates, at its
// path /spore-host/, when setup has it complete an instance role
// (CreateOrGetInstanceProfile, #387): the account's permissions boundary,
// permanent account setup that only `spawn setup-account --remove` removes,
// and the spored grants it attaches to the role, which spawn deletes once no
// role uses them. They are spawn's: tagged spore-host:managed-by=spawn, never
// lagotto, and never deleted by lagotto. Anything else setup creates is
// lagotto's.
var spawnPolicyNames = regexp.MustCompile(`^(spawn-instance-boundary|spored-(nested-)?baseline-policy-v[0-9]+|spored-policy-v[0-9]+)$`)

// isSpawnsPolicy reports whether a policy at path named name is one of
// spawnPolicyNames.
func isSpawnsPolicy(path, name string) bool {
	return path == "/spore-host/" && spawnPolicyNames.MatchString(name)
}

// spawnBoundaryARN is spawn's permissions boundary in memAccount.
var spawnBoundaryARN = runtimeiam.BoundaryPolicyARN("aws", memAccount)

// policyOwnerCheck is tagtest's managed-by check for iam:CreatePolicy, by
// policy (tagtest's allow-list is per operation): one of spawn's own policies
// must carry managed-by=spawn, and the boundary spore-host:permanent=true as
// well; every other policy managed-by=lagotto, as tagtest would require.
func policyOwnerCheck(t *testing.T) func(*middleware.Stack) error {
	return func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("lagotto/policyOwnerCheck",
			func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
				if p, ok := in.Parameters.(*iam.CreatePolicyInput); ok {
					tg := iamtags.ToMap(p.Tags)
					path, name := aws.ToString(p.Path), aws.ToString(p.PolicyName)
					switch {
					case isSpawnsPolicy(path, name) && !tags.IsManagedBy(tg, tags.ToolSpawn):
						t.Errorf("CreatePolicy %s%s, spawn's, without %s=%s: %v", path, name, tags.ManagedBy, tags.ToolSpawn, tg)
					case isSpawnsPolicy(path, name) && memPolicyARN(path, name) == spawnBoundaryARN && !tags.IsPermanent(tg):
						t.Errorf("CreatePolicy %s%s, spawn's permanent boundary, without %s=%s: %v", path, name, tags.Permanent, tags.PermanentTrue, tg)
					case !isSpawnsPolicy(path, name) && !tags.IsManagedBy(tg, tags.ToolLagotto):
						t.Errorf("CreatePolicy %s%s would create a policy without %s=%s: %v", path, name, tags.ManagedBy, tags.ToolLagotto, tg)
					}
				}
				return next.HandleInitialize(ctx, in)
			}), middleware.Before)
	}
}

// taggedIAMConfig is an aws.Config whose IAM clients (setup's own and the one
// spawn builds from it) are answered by m, with the tagtest detector on and
// policyOwnerCheck in place of its CreatePolicy check.
func taggedIAMConfig(t *testing.T, m *memIAM) aws.Config {
	t.Helper()
	cfg := aws.Config{Region: "us-west-2"}
	tagtest.New(t, tags.ToolLagotto, tagtest.Allow{Service: "IAM", Operation: "CreatePolicy",
		Reason: "checked per policy by policyOwnerCheck: spawn's own (spawnPolicyNames) carry managed-by=spawn, every other managed-by=lagotto"}).Install(&cfg)
	cfg.APIOptions = append(cfg.APIOptions, policyOwnerCheck(t), testutil.AnswerFrom(m))
	return cfg
}

func withSetupStamp(t *testing.T, stamp managedtags.Stamp) {
	old := setupStamp
	setupStamp = stamp
	t.Cleanup(func() { setupStamp = old })
}

// TestSetup_TagsEverythingItCreates (#324): setup's IAM create paths, the two
// poller roles, lagotto's instance role and profile (through spawn) and the
// lagotto-cli-user policy, each carry spore-host:managed-by=lagotto at create.
func TestSetup_TagsEverythingItCreates(t *testing.T) {
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAADMIN"})
	m := newMemIAM()
	cfg := taggedIAMConfig(t, m)
	var out bytes.Buffer
	if err := applySetupRoles(context.Background(), iam.NewFromConfig(cfg), spawnProfileSetup{cfg: cfg}, "us-west-2", "123456789012", &out); err != nil {
		t.Fatalf("applySetupRoles: %v\n%s", err, out.String())
	}
	if err := applyCLIUserPolicy(context.Background(), iam.NewFromConfig(cfg), "aws", "123456789012", &out); err != nil {
		t.Fatalf("applyCLIUserPolicy: %v", err)
	}

	for name, tg := range map[string]map[string]string{
		"role " + runtimeiam.RoleName:                     m.roles[runtimeiam.RoleName],
		"role " + runtimeiam.SchedulerInvokeRoleName:      m.roles[runtimeiam.SchedulerInvokeRoleName],
		"role " + runtimeiam.InstanceRoleName:             m.roles[runtimeiam.InstanceRoleName],
		"instance profile " + runtimeiam.InstanceRoleName: m.profiles[runtimeiam.InstanceRoleName],
		"policy " + cliiam.PolicyName:                     m.policy,
	} {
		if !tags.IsManagedBy(tg, tags.ToolLagotto) || (tg[tags.Role] != "" || tg[tags.Component] == "") || tg[tags.Scope] != managedtags.ScopeGlobal || tg[tags.Owner] != "AIDAADMIN" {
			t.Errorf("%s tags = %v, want the spore.host infrastructure tags, scope global, owner AIDAADMIN", name, tg)
		}
	}
	// The legacy markers the deleters are gated on are still there.
	if m.profiles[runtimeiam.InstanceRoleName][runtimeiam.ManagedProfileTagKey] != runtimeiam.ManagedProfileTagValue ||
		m.policy[cliiam.ManagedTagKey] != cliiam.ManagedTagValue {
		t.Errorf("legacy lagotto:managed tags lost: profile %v, policy %v", m.profiles[runtimeiam.InstanceRoleName], m.policy)
	}
}

// TestSetup_BackfillsTagsOntoWhatAnOlderLagottoCreated: roles, profile and
// policy that exist without the spore.host tags gain them; an
// administrator's authorized role is never tagged, and its profile only when
// setup created it; a re-run keeps the first spore-host:created.
func TestSetup_BackfillsTagsOntoWhatAnOlderLagottoCreated(t *testing.T) {
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAADMIN", Now: func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }})
	m := newMemIAM()
	m.roles[runtimeiam.RoleName] = map[string]string{"Application": "lagotto"}
	m.roles[runtimeiam.SchedulerInvokeRoleName] = map[string]string{}
	// An older lagotto created its own role and profile through spawn's
	// library: lagotto's marker, and the spawn:* tags that library stamps.
	m.roles[runtimeiam.InstanceRoleName] = map[string]string{"spawn:managed": "true", runtimeiam.ManagedProfileTagKey: runtimeiam.ManagedProfileTagValue}
	m.profiles[runtimeiam.InstanceRoleName] = map[string]string{"spawn:managed": "true", runtimeiam.ManagedProfileTagKey: runtimeiam.ManagedProfileTagValue}
	m.inProf[runtimeiam.InstanceRoleName] = []string{runtimeiam.InstanceRoleName}
	m.roles["admins-role"] = map[string]string{"owner": "admin"}
	m.profiles["admins-role"] = map[string]string{} // not created by setup
	m.inProf["admins-role"] = []string{"admins-role"}
	m.policy = map[string]string{cliiam.ManagedTagKey: cliiam.ManagedTagValue}

	cfg := taggedIAMConfig(t, m)
	ctx := context.Background()
	for _, name := range []string{runtimeiam.InstanceRoleName, "admins-role"} {
		if err := (spawnProfileSetup{cfg: cfg}).EnsureInstanceProfile(ctx, name); err != nil {
			t.Fatalf("EnsureInstanceProfile(%s): %v", name, err)
		}
	}
	if err := runtimeiam.EnsureRoles(ctx, iam.NewFromConfig(cfg), "us-west-2", "123456789012", setupStamp); err != nil {
		t.Fatal(err)
	}
	if _, err := cliiam.EnsurePolicy(ctx, iam.NewFromConfig(cfg), "aws", "123456789012", m.policyV, setupStamp); err != nil {
		t.Fatal(err)
	}

	for name, tg := range map[string]map[string]string{
		"role " + runtimeiam.RoleName:                     m.roles[runtimeiam.RoleName],
		"role " + runtimeiam.SchedulerInvokeRoleName:      m.roles[runtimeiam.SchedulerInvokeRoleName],
		"role " + runtimeiam.InstanceRoleName:             m.roles[runtimeiam.InstanceRoleName],
		"instance profile " + runtimeiam.InstanceRoleName: m.profiles[runtimeiam.InstanceRoleName],
		"policy": m.policy,
	} {
		if !tags.IsManagedBy(tg, tags.ToolLagotto) || tg[tags.Created] != "2026-01-01T00:00:00Z" {
			t.Errorf("%s not back-filled: %v", name, tg)
		}
	}
	if tags.IsManagedBy(m.roles["admins-role"], tags.ToolLagotto) || tags.IsManagedBy(m.profiles["admins-role"], tags.ToolLagotto) {
		t.Errorf("an administrator's role or profile was claimed: role %v, profile %v", m.roles["admins-role"], m.profiles["admins-role"])
	}

	// A later run by someone else keeps the first created and owner.
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAOTHER"})
	if err := runtimeiam.EnsureRoles(ctx, iam.NewFromConfig(cfg), "us-west-2", "123456789012", setupStamp); err != nil {
		t.Fatal(err)
	}
	if tg := m.roles[runtimeiam.RoleName]; tg[tags.Created] != "2026-01-01T00:00:00Z" || tg[tags.Owner] != "AIDAADMIN" {
		t.Errorf("re-run rewrote created/owner: %v", tg)
	}
}

// scheduleMoveHold keeps the poller schedule where it is while a legacy stack
// owns it or the IAM policies predate lagotto's schedule group (#324).
func TestScheduleMoveHold(t *testing.T) {
	ctx := context.Background()
	acct := "123456789012"
	newPolicy, err := runtimeiam.PolicyDocument("aws", acct, nil)
	if err != nil {
		t.Fatal(err)
	}
	cliDoc, err := cliiam.PolicyDocument("aws", acct, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldPolicy := strings.ReplaceAll(newPolicy, "schedule/lagotto/", "schedule/default/")
	oldCLI := strings.ReplaceAll(cliDoc, "schedule/lagotto/", "schedule/default/")

	world := func(runtimeDoc, cli string) *memIAM {
		m := newMemIAM()
		m.roles[runtimeiam.RoleName] = map[string]string{}
		if runtimeDoc != "" {
			m.inline[runtimeiam.RoleName+"/"+runtimeiam.PolicyName] = runtimeDoc
		}
		if cli != "" {
			m.policy, m.policyV = map[string]string{cliiam.ManagedTagKey: cliiam.ManagedTagValue}, cli
		}
		return m
	}
	for _, tc := range []struct {
		name   string
		stack  legacyStack
		iam    *memIAM
		expect string // substring of the hold; "" = no hold
	}{
		{"both policies current", legacyStack{}, world(newPolicy, cliDoc), ""},
		{"nothing written yet", legacyStack{}, world("", ""), ""},
		{"legacy stack", legacyStack{exists: true}, world(newPolicy, cliDoc), "legacy CloudFormation stack lagotto owns it"},
		{"stack check fails", legacyStack{err: errors.New("AccessDenied")}, world(newPolicy, cliDoc), "could not check"},
		{"old runtime policy", legacyStack{}, world(oldPolicy, cliDoc), "runtime IAM policy does not grant"},
		{"old CLI-user policy", legacyStack{}, world(newPolicy, oldCLI), cliiam.PolicyName + " IAM policy does not grant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := scheduleMoveHold(ctx, tc.stack, iam.NewFromConfig(aws.Config{Region: "us-west-2",
				APIOptions: []func(*middleware.Stack) error{testutil.AnswerFrom(tc.iam)}}), "aws", acct, "lagotto")
			if (tc.expect == "") != (got == "") || !strings.Contains(got, tc.expect) {
				t.Errorf("hold = %q, want %q", got, tc.expect)
			}
		})
	}
}

type legacyStack struct {
	exists bool
	err    error
}

func (l legacyStack) LegacyStackState(context.Context, string) (bool, string, error) {
	return l.exists, "", l.err
}

// A policy that cannot be read holds the move: it cannot be told whether it
// grants the group.
func TestScheduleMoveHold_ReadErrorsHold(t *testing.T) {
	ctx := context.Background()
	for op, want := range map[string]string{
		"GetRolePolicy": "could not read the poller's runtime policy",
		"GetPolicy":     "could not read the " + cliiam.PolicyName + " policy",
	} {
		m := newMemIAM()
		m.roles[runtimeiam.RoleName] = map[string]string{}
		doc, _ := runtimeiam.PolicyDocument("aws", "123456789012", nil)
		m.inline[runtimeiam.RoleName+"/"+runtimeiam.PolicyName] = doc
		f := failingIAM{memIAM: m, op: op}
		got := scheduleMoveHold(ctx, legacyStack{}, iam.NewFromConfig(aws.Config{Region: "us-west-2",
			APIOptions: []func(*middleware.Stack) error{testutil.AnswerFrom(f)}}), "aws", "123456789012", "")
		if !strings.Contains(got, want) {
			t.Errorf("%s failing: hold = %q, want %q", op, got, want)
		}
	}
	if grantsScheduleGroup("not json") {
		t.Error("an unparsable policy grants the group")
	}
}

// failingIAM is memIAM with one operation failing AccessDenied.
type failingIAM struct {
	*memIAM
	op string
}

var errAccessDenied = errors.New("AccessDenied")

func (f failingIAM) GetRolePolicy(ctx context.Context, in *iam.GetRolePolicyInput, o ...func(*iam.Options)) (*iam.GetRolePolicyOutput, error) {
	if f.op == "GetRolePolicy" {
		return nil, errAccessDenied
	}
	return f.memIAM.GetRolePolicy(ctx, in, o...)
}

func (f failingIAM) GetPolicy(ctx context.Context, in *iam.GetPolicyInput, o ...func(*iam.Options)) (*iam.GetPolicyOutput, error) {
	if f.op == "GetPolicy" {
		return nil, errAccessDenied
	}
	return f.memIAM.GetPolicy(ctx, in, o...)
}

// TestSetup_NeverClaimsAFoundProfile is lagotto#341 through spawn's real
// CreateOrGetInstanceProfile: setup --instance-role on a role whose profile
// spawn already created leaves the profile's tags exactly as they were (no
// lagotto:managed, no spore-host:managed-by), while spawn's library still
// writes its spored baseline onto the role (the PutRolePolicy
// spored-baseline-policy CloudTrail showed). A profile setup itself creates
// carries lagotto's tags and none of spawn's, and holds the role.
func TestSetup_NeverClaimsAFoundProfile(t *testing.T) {
	withSetupStamp(t, managedtags.Stamp{Owner: "AIDAADMIN"})
	m := newMemIAM()
	spawns := map[string]string{"spawn:managed": "true", "spawn:created-by": "spawn", "spawn:created": "2026-11-13T18:59:19Z"}
	m.roles["aws-realign-gpu-instance"] = map[string]string{}
	m.profiles["aws-realign-gpu-instance"] = managedtags.With(spawns, nil)
	m.inProf["aws-realign-gpu-instance"] = []string{"aws-realign-gpu-instance"}
	m.roles["team-gpu"] = map[string]string{"owner": "admin"}

	cfg := taggedIAMConfig(t, m)
	ctx := context.Background()
	for _, name := range []string{"aws-realign-gpu-instance", "team-gpu"} {
		if err := (spawnProfileSetup{cfg: cfg}).EnsureInstanceProfile(ctx, name); err != nil {
			t.Fatalf("EnsureInstanceProfile(%s): %v", name, err)
		}
	}
	if got := m.profiles["aws-realign-gpu-instance"]; len(got) != len(spawns) || got[runtimeiam.ManagedProfileTagKey] != "" || got[tags.ManagedBy] != "" {
		t.Errorf("spawn's profile was claimed: %v", got)
	}
	if len(m.roles["aws-realign-gpu-instance"]) != 0 {
		t.Errorf("the administrator's role was tagged: %v", m.roles["aws-realign-gpu-instance"])
	}
	if !m.hasSporedBaseline("aws-realign-gpu-instance") {
		t.Errorf("spawn's library did not attach its spored baseline (the writer this test documents): attached %v, inline %v",
			m.attached["aws-realign-gpu-instance"], m.inlineNames("aws-realign-gpu-instance"))
	}
	created := m.profiles["team-gpu"]
	if created[runtimeiam.ManagedProfileTagKey] != runtimeiam.ManagedProfileTagValue || !tags.IsManagedBy(created, tags.ToolLagotto) ||
		created["spawn:managed"] != "" || created["spawn:created-by"] != "" {
		t.Errorf("the profile setup created: %v, want lagotto's tags and none of spawn's", created)
	}
	if strings.Join(m.inProf["team-gpu"], ",") != "team-gpu" {
		t.Errorf("the created profile holds %v", m.inProf["team-gpu"])
	}
	if len(m.roles["team-gpu"]) != 1 {
		t.Errorf("the administrator's role was tagged: %v", m.roles["team-gpu"])
	}
}

// A failed create stops setup before spawn's library runs, naming the profile.
func TestSetup_CreateProfileFailureStops(t *testing.T) {
	m := newMemIAM()
	m.roles["team-gpu"] = map[string]string{}
	m.createProfileErr = &iamtypes.LimitExceededException{Message: aws.String("too many")}
	err := (spawnProfileSetup{cfg: taggedIAMConfig(t, m)}).EnsureInstanceProfile(context.Background(), "team-gpu")
	if err == nil || !strings.Contains(err.Error(), "create instance profile team-gpu") {
		t.Errorf("err = %v", err)
	}
	if len(m.inline) != 0 || len(m.attached) != 0 || len(m.managed) != 0 || len(m.policyWrites) != 0 {
		t.Errorf("spawn's library ran after the create failed: inline %v, attached %v, managed %v, writes %v",
			m.inline, m.attached, m.managed, m.policyWrites)
	}
}
