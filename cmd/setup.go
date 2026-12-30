package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/spf13/cobra"
	"github.com/spore-host/lagotto/pkg/awsarn"
	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/watcher"
	"github.com/spore-host/libs/tags"
	spawnaws "github.com/spore-host/spawn/pkg/aws"
)

var setupCmd = &cobra.Command{
	Use:         "setup",
	Annotations: level(levelAdvanced),
	Short:       "Create the hosted poller's IAM roles and the CLI-user policy",
	Long: `Provision lagotto's account-wide IAM: both CLI-owned IAM roles, the poller's
execution role (lagotto-capacity-poller-role) with the runtime IAM policy that lets
the poller spawn/hold/submit and, once idle, tear its own region down, and the role
EventBridge Scheduler assumes to invoke the poller
(lagotto-capacity-poller-scheduler-invoke) with its InvokeLambda and LagottoTeardown
policies. The roles are account-global, so one run in any region serves every
region. Roles that already exist are reused; their policies are rewritten on every
run. Setup prints each role it created.

Setup creates no DynamoDB table (lagotto#325). The tables are regional and only a
poller uses them, so 'lagotto deploy --region <region>' creates them along with the
poller there, and 'lagotto watch --local' creates them for a local 'lagotto poll
--daemon' in a region with no poller. Setup still tags, and moves older records in,
the tables that already exist in its region.

Run 'setup' after 'lagotto deploy' to grant the poller its permissions. 'deploy'
creates only a minimal execution role (so the runtime Lambda can never
self-escalate); 'setup', run by you, attaches the spawn/hold/SageMaker/scheduler
policy. Until then the poller can only notify. 'lagotto teardown --iam-roles'
deletes both roles once no region runs a poller.

The poller creates and changes no IAM role. Setup creates the one it launches
with by default, lagotto-instance-role (with its instance profile and spawn's
spored/SSM baseline, nothing else), and lets the poller pass only that role, the
roles you name with --instance-role (which must exist; setup creates their
instance profiles) and, for SageMaker watches, the execution roles you name with
--sagemaker-role. Every lagotto user can launch with an authorized role.

Every record a CLI user creates is keyed under the creator's principal id
(<id>/w-…), and lagotto-cli-user lets each caller read and write only the records
under its own id, enforced by IAM (dynamodb:LeadingKeys). Before writing that
policy, setup adds the owner index to a watches table that predates it and moves
every older record (watches, groups, match history, scheduled launches) under its
creator's id: each in one transaction, so nothing is lost or duplicated, and it is
safe to re-run. Records whose creator cannot be resolved are left in place and
listed; the poller still services them.

It also writes the customer-managed policy lagotto-cli-user (lagotto#232): the
least-privilege permissions the everyday commands need with YOUR credentials
(watch, update, ack, extend, cancel, list, status, history, launch, notify-gc,
doctor), resource-scoped to lagotto's tables, schedules, topic, roles and poller.
It is generated from the CLI's own AWS calls (docs/reference/cli-iam-actions.md).
Attach it to the group, users or roles that run lagotto. A re-run that changes
it writes a new default version (deleting the oldest when IAM's limit of five is
reached); an unchanged one is left alone. 'poll', 'setup', 'deploy' and
'teardown' are not covered: they need administrator permissions. s3:// spawn
configs are readable only from the buckets you name with --config-bucket; those
are carried forward on later runs. 'lagotto teardown --iam-roles' detaches and
deletes the policy.

Everything setup creates is tagged spore-host:managed-by=lagotto (with
spore-host:scope, :created, :schema, :component and :owner, your aws:userid),
and the tables, roles, instance profiles and policy an older lagotto created
without those tags gain them. lagotto-instance-role, its profile and the
profiles setup created for authorized roles, where tagged
spore-host:managed-by=lagotto, also lose the spawn:managed, spawn:created-by,
spawn:created-at and spawn:created tags spawn's library added before spawn
v0.186.0 (this needs iam:UntagRole and iam:UntagInstanceProfile; without them
setup warns and goes on). An administrator's own role authorized with
--instance-role is never tagged or untagged.`,
	RunE: runSetup,
}

var (
	setupInstanceRoles       []string
	setupRevokeRoles         []string
	setupSageMakerRoles      []string
	setupRevokeSageMaker     []string
	setupConfigBuckets       []string
	setupRevokeConfigBuckets []string
)

func init() {
	setupCmd.Flags().StringArrayVar(&setupInstanceRoles, "instance-role", nil,
		"Authorize the hosted poller to launch with this existing IAM role when a watch's spawn_config names it in iam_role (repeatable). "+
			"Setup adds spawn's spored/SSM baseline to the role and creates its instance profile; the poller may then only pass it to EC2. "+
			"Every lagotto user can launch with an authorized role, so authorize only roles whose permissions they may all have.")
	setupCmd.Flags().StringArrayVar(&setupRevokeRoles, "revoke-instance-role", nil,
		"Remove a previously authorized instance role (repeatable), and the instance profile setup created for it, when that profile is tagged "+
			"spore-host:managed-by=lagotto (the role itself is never changed). Takes precedence over --instance-role for the same name.")
	setupCmd.Flags().StringArrayVar(&setupSageMakerRoles, "sagemaker-role", nil,
		"Authorize the hosted poller to pass this SageMaker execution role (full role ARN, repeatable) for --service sagemaker watches. "+
			"A job spec naming any other RoleArn fails at submit. Every lagotto user can submit jobs with an authorized role.")
	setupCmd.Flags().StringArrayVar(&setupRevokeSageMaker, "revoke-sagemaker-role", nil,
		"Remove a previously authorized SageMaker execution role ARN (repeatable). Takes precedence over --sagemaker-role.")
	setupCmd.Flags().StringArrayVar(&setupConfigBuckets, "config-bucket", nil,
		"Let the "+cliiam.PolicyName+" policy read s3:// spawn configs from this bucket (repeatable; s3:GetObject on its objects). "+
			"Kept on later runs until revoked.")
	setupCmd.Flags().StringArrayVar(&setupRevokeConfigBuckets, "revoke-config-bucket", nil,
		"Remove a bucket granted with --config-bucket (repeatable). Takes precedence over --config-bucket for the same name.")
	rootCmd.AddCommand(setupCmd)
}

func runSetup(cmd *cobra.Command, args []string) error {
	ctx, stop := commandContext(cmd)
	defer stop()
	out := cmd.OutOrStdout()

	cfg, err := awscfg.Load(ctx, "")
	if err != nil {
		return fmt.Errorf("load AWS config: %w", err)
	}
	if err := refuseUnsupportedRegion(cfg.Region, "set up lagotto's IAM", true); err != nil {
		return err
	}
	// Everything setup creates or adopts carries the spore.host tags (#324),
	// with the administrator running it as the spore-host:owner.
	setupStamp = managedtags.Stamp{Owner: setupCallerOwner(ctx, cfg)}

	// 0. The global scope, marked active before any account-wide create or
	// change (lagotto#345), and the mark ended when setup returns: while it
	// is there the CLI's account-wide teardown does nothing, and its grace
	// runs from the end. A teardown holding the lease is waited for.
	markDone, err := markGlobal(ctx, cfg, setupStamp.Owner, "set up lagotto's IAM", os.Stderr)
	if err != nil {
		return err
	}
	defer markDone()

	// 1. Tables (CLI-owned, #59): tagged where they exist, created nowhere
	// (#325).
	store := watcher.NewStore(cfg, watchesTable, historyTable)
	store.SetTagStamp(setupStamp)
	if err := setupTables(ctx, store, cfg.Region, out); err != nil {
		return err
	}

	// 2. The CLI-owned IAM roles and their policies (#16, #145, #229): lagotto
	// owns the hosted poller's permissions in Go, the same way it owns its
	// tables. Both roles are get-or-created, so setup works standalone on a fresh
	// account, before or without a `lagotto deploy`.
	if err := ensureRuntimePolicy(ctx, cfg, out); err != nil {
		return err
	}

	// 3. Owner-scoped keys: the owner index and every legacy record moved under
	// its owner's prefix, BEFORE the owner-scoped CLI-user policy below makes
	// legacy keys unreachable to CLI users.
	if _, err := ensureOwnerKeys(ctx, newOwnerKeysDynamo(cfg), newPrincipalIDs(cfg), watcher.MigrateTables{
		Watches: watchesTable, History: historyTable, Scheduled: store.ScheduledTable(),
	}, out); err != nil {
		return err
	}

	// 4. The CLI-user policy (#232): what the people who run lagotto need.
	acct, err := setupCallerAccount(ctx, cfg)
	if err != nil {
		return fmt.Errorf("resolve account ID: %w", err)
	}
	// In the region's partition (lagotto#347): a region outside aws and
	// aws-us-gov was refused before anything was written.
	if err := applyCLIUserPolicy(ctx, newSetupPolicyClient(cfg), awsarn.PartitionOrAWS(cfg.Region), acct, out); err != nil {
		return err
	}

	_, _ = fmt.Fprintln(out, "Setup complete.")
	return nil
}

// setupTableStore is the slice of the store setup's table step uses.
// *watcher.Store satisfies it. It has no EnsureTables on purpose (#325).
type setupTableStore interface {
	EnsureTableTags(ctx context.Context) ([]string, error)
}

// setupTables is setup's table step. It creates no table (#325): before, setup
// created lagotto's tables in whatever region it ran in, poller or not, and
// nothing ever polled or removed them (one account had tables in 8 regions and
// pollers in 2). The tables come from 'lagotto deploy', with the poller, or
// 'lagotto watch --local'. Tables that already exist gain the spore.host tags
// an older lagotto did not write (#324).
func setupTables(ctx context.Context, store setupTableStore, region string, out io.Writer) error {
	retagged, err := store.EnsureTableTags(ctx)
	if err != nil {
		return fmt.Errorf("tag tables: %w", err)
	}
	for _, name := range retagged {
		_, _ = fmt.Fprintf(out, "Tagged table %s %s=%s\n", name, tags.ManagedBy, tags.ToolLagotto)
	}
	_, _ = fmt.Fprintf(out, "Tables: setup creates none. 'lagotto deploy --region %s' creates them with the poller "+
		"(or 'lagotto watch --local' for a local 'lagotto poll --daemon').\n", region)
	return nil
}

// ensureRuntimePolicy resolves the account ID, get-or-creates both CLI-owned
// roles, and writes the runtime policy onto the poller's execution role and the
// invoke policy onto the Scheduler invoke role. It prints each role it created.
func ensureRuntimePolicy(ctx context.Context, cfg aws.Config, out io.Writer) error {
	acct, err := setupCallerAccount(ctx, cfg)
	if err != nil {
		return fmt.Errorf("resolve account ID: %w", err)
	}
	region := cfg.Region
	if region == "" {
		return fmt.Errorf("no region resolved; set --region, SPORE_REGION, or AWS_REGION")
	}

	return applySetupRoles(ctx, newSetupIAMClient(cfg), newInstanceProfileSetup(cfg), region, acct, out)
}

// instanceProfileSetup is the part of setup that provisions instance
// profiles with the administrator's credentials: lagotto's own instance role,
// and a profile for each authorized role. A seam for tests.
type instanceProfileSetup interface {
	// EnsureInstanceProfile creates (or completes) the role's same-named
	// instance profile with spawn's spored/SSM baseline on the role, creating
	// the role too when it is absent.
	EnsureInstanceProfile(ctx context.Context, roleName string) error
	// RemoveSpawnTags removes spawn's legacy tags from the role and profile
	// EnsureInstanceProfile ensured, where they are lagotto's
	// (runtimeiam.RemoveSpawnLegacyTags, lagotto#409). Best-effort: its error
	// is a warning.
	RemoveSpawnTags(ctx context.Context, roleName string) error
	// DeleteManagedProfile deletes the role's instance profile if it is
	// lagotto's and setup created it (runtimeiam.DeleteManagedInstanceProfile,
	// lagotto#412). The role is never changed.
	DeleteManagedProfile(ctx context.Context, roleName string) (bool, error)
}

var newInstanceProfileSetup = func(cfg aws.Config) instanceProfileSetup { return spawnProfileSetup{cfg: cfg} }

// spawnProfileSetup creates the instance profile itself and then has spawn's
// own CreateOrGetInstanceProfile complete it, so the role carries exactly the
// baseline `spawn launch --iam-role` writes. It runs here, with an
// administrator's credentials, and never in the poller.
type spawnProfileSetup struct{ cfg aws.Config }

// EnsureInstanceProfile ensures the role's same-named instance profile:
//
//  1. lagotto creates the profile, tagged runtimeiam.InstanceProfileTags, when
//     it is absent (runtimeiam.CreateInstanceProfile). A profile that already
//     exists is not tagged, whoever made it. Before lagotto#341 spawn's
//     library created it, and stamped spawn:managed=true on it, so a profile
//     lagotto created claimed to be spawn's too.
//  2. spawn's CreateOrGetInstanceProfile writes its spored/SSM baseline onto
//     the role (AttachRolePolicy AmazonSSMManagedInstanceCore and spawn's
//     managed /spore-host/spored-baseline-policy-v<N>, on every run, onto a
//     found role too), creates the role when it is absent (lagotto's own), and
//     adds the role to the profile when it is empty. Since spawn v0.181.0 it
//     first creates spawn's permissions boundary,
//     /spore-host/spawn-instance-boundary, when the account has none, and
//     sets it on the role. Both policies are spawn's (tagged
//     spore-host:managed-by=spawn; the boundary spore-host:permanent=true, so
//     only `spawn setup-account --remove` removes it), and lagotto's teardown
//     never deletes them (#387).
//  3. runtimeiam.EnsureInstanceRoleTags adds the spore.host tags (#324) to
//     what an older lagotto created without them, and only to that: never to
//     an administrator's role, nor to a profile lagotto did not create or that
//     carries another tool's ownership tags.
//
// An administrator's role (one authorized with --instance-role, not
// lagotto-instance-role) is passed as spawn's AdministratorRole (spawn#1780,
// v0.182.0): spawn writes only its spored baseline and SSM onto it, and sets
// no boundary and no tags, on the role or its profile. lagotto's own role gets
// spawn's boundary, and spawn's tag convergence only when it already carries
// spore.host's tags. TestSetup_NeverClaimsAFoundProfile,
// TestSetup_BackfillsTagsOntoWhatAnOlderLagottoCreated and
// TestSetup_LeavesAnAdministratorsBoundary hold lagotto#341 (#387).
func (p spawnProfileSetup) EnsureInstanceProfile(ctx context.Context, roleName string) error {
	client := iam.NewFromConfig(p.cfg)
	if _, err := runtimeiam.CreateInstanceProfile(ctx, client, roleName, setupStamp); err != nil {
		return err
	}
	admin := roleName != runtimeiam.InstanceRoleName
	cfg := spawnaws.IAMRoleConfig{RoleName: roleName, AdministratorRole: admin}
	if !admin {
		// lagotto's own role, which spawn may create; the profile exists by
		// now, so spawn does not create it.
		cfg.Tags = runtimeiam.InstanceProfileTags(setupStamp)
	}
	if _, err := spawnaws.NewClientFromConfig(p.cfg).CreateOrGetInstanceProfile(ctx, cfg); err != nil {
		return err
	}
	return runtimeiam.EnsureInstanceRoleTags(ctx, client, roleName, setupStamp)
}

// RemoveSpawnTags removes spawn:managed, spawn:created-by, spawn:created-at
// and spawn:created, which spawn's library added before spawn v0.186.0, from
// lagotto's own role and profile, and from the profile setup created for an
// administrator's role, each when it is tagged spore-host:managed-by=lagotto
// (lagotto#409). An administrator's role is never touched.
func (p spawnProfileSetup) RemoveSpawnTags(ctx context.Context, roleName string) error {
	return runtimeiam.RemoveSpawnLegacyTags(ctx, iam.NewFromConfig(p.cfg), roleName)
}

func (p spawnProfileSetup) DeleteManagedProfile(ctx context.Context, roleName string) (bool, error) {
	return runtimeiam.DeleteManagedInstanceProfile(ctx, iam.NewFromConfig(p.cfg), roleName)
}

// setupStamp is the owner and clock of the spore.host tags (#324) on what
// this run of setup creates. runSetup sets it; its zero value omits the owner.
var setupStamp managedtags.Stamp

// setupCallerOwner is the caller's aws:userid, for spore-host:owner. Best
// effort: "" (no owner tag) when it cannot be read. A seam for tests.
var setupCallerOwner = func(ctx context.Context, cfg aws.Config) string {
	out, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return ""
	}
	return aws.ToString(out.UserId)
}

// setupCallerAccount and newSetupIAMClient are setup's AWS clients, seams so
// ensureRuntimePolicy is tested without AWS.
var setupCallerAccount = func(ctx context.Context, cfg aws.Config) (string, error) {
	out, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.Account), nil
}

var newSetupIAMClient = func(cfg aws.Config) runtimeiam.IAMAPI { return iam.NewFromConfig(cfg) }

// newSetupPolicyClient builds the IAM client the CLI-user policy is written
// with. A seam for tests.
var newSetupPolicyClient = func(cfg aws.Config) cliiam.PolicyAPI { return iam.NewFromConfig(cfg) }

// applyCLIUserPolicy writes the lagotto-cli-user managed policy (#232) of
// accountID, in partition, carrying the config buckets the deployed version
// grants forward, and tells the administrator how to attach it.
func applyCLIUserPolicy(ctx context.Context, client cliiam.PolicyAPI, partition, accountID string, out io.Writer) error {
	buckets, err := resolveConfigBuckets(ctx, client, partition, accountID, out)
	if err != nil {
		return err
	}
	doc, err := cliiam.PolicyDocument(partition, accountID, buckets)
	if err != nil {
		return err
	}
	res, err := cliiam.EnsurePolicy(ctx, client, partition, accountID, doc, setupStamp)
	if res.DeletedVersion != "" {
		_, _ = fmt.Fprintf(out, "Deleted the oldest version (%s) of IAM policy %s to stay within IAM's five versions.\n",
			res.DeletedVersion, cliiam.PolicyName)
	}
	if err != nil {
		return fmt.Errorf("write the CLI-user IAM policy: %w", err)
	}
	switch {
	case res.Created:
		_, _ = fmt.Fprintf(out, "Created IAM policy %s (%s).\n", cliiam.PolicyName, res.ARN)
	case res.Updated:
		_, _ = fmt.Fprintf(out, "Updated IAM policy %s with a new default version.\n", cliiam.PolicyName)
	default:
		_, _ = fmt.Fprintf(out, "IAM policy %s is up to date.\n", cliiam.PolicyName)
	}
	if len(buckets) > 0 {
		_, _ = fmt.Fprintf(out, "  s3:// spawn configs readable from: %s\n", strings.Join(buckets, ", "))
	}
	_, _ = fmt.Fprintf(out, "  Attach it to whoever runs lagotto's everyday commands, for example:\n"+
		"    aws iam attach-group-policy --group-name <group> --policy-arn %s\n", res.ARN)
	return nil
}

// resolveConfigBuckets computes the s3:// config buckets to grant: those the
// deployed policy grants, plus --config-bucket, minus --revoke-config-bucket.
// Revoke wins for the same name. A deployed policy that cannot be read is an
// error, never "no buckets": guessing would narrow the grant being written.
func resolveConfigBuckets(ctx context.Context, client cliiam.PolicyAPI, partition, accountID string, out io.Writer) ([]string, error) {
	for _, name := range append(append([]string{}, setupConfigBuckets...), setupRevokeConfigBuckets...) {
		if err := cliiam.ValidateConfigBucketName(name); err != nil {
			return nil, err
		}
	}
	var current []string
	doc, found, err := cliiam.ReadPolicy(ctx, client, partition, accountID)
	if err != nil {
		return nil, fmt.Errorf("read the deployed %s policy (needed to keep its config buckets): %w", cliiam.PolicyName, err)
	}
	if found {
		if current, err = cliiam.ConfigBuckets(doc); err != nil {
			return nil, fmt.Errorf("parse the deployed %s policy: %w", cliiam.PolicyName, err)
		}
	}
	revoked := map[string]bool{}
	for _, n := range setupRevokeConfigBuckets {
		n = strings.TrimSpace(n)
		revoked[n] = true
		if !containsString(current, n) {
			_, _ = fmt.Fprintf(out, "note: config bucket %q was not granted; nothing to revoke.\n", n)
		}
	}
	var keep []string
	for _, n := range append(current, setupConfigBuckets...) {
		if n = strings.TrimSpace(n); !revoked[n] {
			keep = append(keep, n)
		}
	}
	return cliiam.NormalizeConfigBuckets(keep), nil
}

// applySetupRoles is the IAM half of setup, separated so it is tested against a
// fake IAM: carry the authorized instance roles forward, ensure both roles and
// their policies, and report what was created and applied.
func applySetupRoles(ctx context.Context, iamClient runtimeiam.IAMAPI, profiles instanceProfileSetup, region, accountID string, out io.Writer) error {
	// Authorized instance roles (#170) are carried forward from the DEPLOYED policy
	// before being re-applied. The policy is written with a wholesale
	// PutRolePolicy, so without this a plain `lagotto setup` would silently revoke
	// every authorization — the same footgun as an older binary's setup reverting
	// newer grants, which is exactly how #170's reporter ended up with watches that
	// matched capacity and then died.
	roles, err := resolveAuthorizedInstanceRoles(ctx, iamClient, out)
	if err != nil {
		return err
	}
	smRoles, err := resolveAuthorizedSageMakerRoles(ctx, iamClient, awsarn.PartitionOrAWS(region), accountID, out)
	if err != nil {
		return err
	}
	// An authorized role must already exist: its permissions are the
	// administrator's decision, and lagotto cannot guess them. Checked before
	// anything is written.
	for _, name := range roles {
		ok, err := runtimeiam.RoleExists(ctx, iamClient, name)
		if err != nil {
			return fmt.Errorf("check instance role %s: %w", name, err)
		}
		if !ok {
			return fmt.Errorf("instance role %q does not exist. Create it with the permissions the workload needs "+
				"(trusting ec2.amazonaws.com), then re-run setup; or revoke it with --revoke-instance-role %s", name, name)
		}
	}

	// Both CLI-owned roles (#229), not only the poller's: the Scheduler invoke role
	// is what the poller schedule (and a CloudFormation stack's PollerSchedule)
	// assumes, so without it nothing ever invokes the poller. Before #229 only
	// `lagotto deploy` created it.
	created, err := runtimeiam.EnsureSetupRoles(ctx, iamClient, region, accountID,
		runtimeiam.Authorizations{InstanceRoles: roles, SageMakerRoles: smRoles}, setupStamp)
	for _, name := range created {
		_, _ = fmt.Fprintf(out, "Created IAM role %s\n", name)
	}
	if err != nil {
		return fmt.Errorf("ensure poller IAM roles/policies: %w", err)
	}

	// The instance profiles the poller launches with. The poller creates none
	// itself, so setup provides every one it may use: lagotto's own role, and
	// a profile for each authorized role.
	if err := profiles.EnsureInstanceProfile(ctx, runtimeiam.InstanceRoleName); err != nil {
		return fmt.Errorf("ensure instance role %s: %w", runtimeiam.InstanceRoleName, err)
	}
	warnSpawnTags(ctx, profiles, runtimeiam.InstanceRoleName, out)
	_, _ = fmt.Fprintf(out, "Ensured instance role and profile %s (spawn's spored/SSM baseline only).\n", runtimeiam.InstanceRoleName)
	for _, name := range roles {
		if err := profiles.EnsureInstanceProfile(ctx, name); err != nil {
			return fmt.Errorf("ensure instance profile for %s: %w", name, err)
		}
		warnSpawnTags(ctx, profiles, name, out)
	}
	for _, name := range setupRevokeRoles {
		name = strings.TrimSpace(name)
		if containsString(roles, name) {
			continue
		}
		// The authorization is revoked by now (the runtime policy above no
		// longer names the role). The profile goes only when it is
		// lagotto's and setup made it (lagotto#412); one that is not is
		// left, with why and how to delete it by hand. The role itself is
		// the administrator's and is never changed.
		gone, err := profiles.DeleteManagedProfile(ctx, name)
		if errors.Is(err, runtimeiam.ErrClaimedByAnotherTool) || errors.Is(err, runtimeiam.ErrNotLagottos) {
			_, _ = fmt.Fprintf(out, "warning: %v\n", err)
			continue
		}
		if err != nil {
			return fmt.Errorf("delete the instance profile setup created for %s: %w", name, err)
		}
		if gone {
			_, _ = fmt.Fprintf(out, "Deleted instance profile %s (created by setup).\n", name)
		}
	}
	_, _ = fmt.Fprintf(out, "Applied runtime IAM policy %q to role %q.\n", runtimeiam.PolicyName, runtimeiam.RoleName)
	_, _ = fmt.Fprintf(out, "Applied invoke policy %q to role %q.\n", runtimeiam.SchedulerInvokePolicyName, runtimeiam.SchedulerInvokeRoleName)
	if len(roles) > 0 {
		_, _ = fmt.Fprintf(out, "Authorized instance role(s) for hosted spawns: %s\n", strings.Join(roles, ", "))
		_, _ = fmt.Fprintln(out, "  The poller may pass these roles to EC2, and nothing else: any lagotto user can launch with them.")
	}
	if len(smRoles) > 0 {
		_, _ = fmt.Fprintf(out, "Authorized SageMaker execution role(s): %s\n", strings.Join(smRoles, ", "))
	}
	return nil
}

// warnSpawnTags runs profiles.RemoveSpawnTags for roleName and prints its
// error as a warning (lagotto#409): the role and profile work with spawn's
// legacy tags on them, so setup goes on.
func warnSpawnTags(ctx context.Context, profiles instanceProfileSetup, roleName string, out io.Writer) {
	if err := profiles.RemoveSpawnTags(ctx, roleName); err != nil {
		_, _ = fmt.Fprintf(out, "warning: %v\n", err)
	}
}

// resolveAuthorizedSageMakerRoles is resolveAuthorizedInstanceRoles for the
// SageMaker execution roles (--sagemaker-role / --revoke-sagemaker-role).
// The old blanket PassRole-to-SageMaker on "*" names no role and is not
// carried forward.
func resolveAuthorizedSageMakerRoles(ctx context.Context, client runtimeiam.IAMAPI, partition, accountID string, out io.Writer) ([]string, error) {
	// A role to authorize must be in the region's partition (lagotto#347); one
	// to revoke may be in any (an older policy's, which setup drops anyway).
	for _, a := range setupSageMakerRoles {
		if err := runtimeiam.ValidateSageMakerRoleARN(a, partition, accountID); err != nil {
			return nil, err
		}
	}
	for _, a := range setupRevokeSageMaker {
		if err := runtimeiam.ValidateSageMakerRoleARN(a, "", accountID); err != nil {
			return nil, err
		}
	}
	existing, err := runtimeiam.ReadRuntimePolicy(ctx, client)
	switch {
	case err == nil:
	case errors.Is(err, runtimeiam.ErrRoleNotFound), errors.Is(err, runtimeiam.ErrPolicyNotFound):
		existing = ""
	default:
		return nil, fmt.Errorf("read deployed runtime policy (needed to preserve authorized SageMaker roles): %w", err)
	}
	var current []string
	if existing != "" {
		if current, err = runtimeiam.AuthorizedSageMakerRoles(existing); err != nil {
			return nil, err
		}
	}
	revoked := map[string]bool{}
	for _, a := range setupRevokeSageMaker {
		a = strings.TrimSpace(a)
		revoked[a] = true
		if !containsString(current, a) {
			_, _ = fmt.Fprintf(out, "note: SageMaker role %q was not authorized; nothing to revoke.\n", a)
		}
	}
	keep := map[string]bool{}
	for _, a := range append(current, setupSageMakerRoles...) {
		if a = strings.TrimSpace(a); a != "" && !revoked[a] {
			keep[a] = true
		}
	}
	// A carried-forward role the policy cannot keep, in another partition or
	// account, is dropped, and said (lagotto#347): the policy builder drops it
	// anyway, so listing it as authorized would be false.
	for _, a := range current {
		if !keep[a] {
			continue
		}
		if err := runtimeiam.ValidateSageMakerRoleARN(a, partition, accountID); err != nil {
			delete(keep, a)
			_, _ = fmt.Fprintf(out, "warning: dropping the authorized SageMaker role %s from the runtime policy: %v\n", a, err)
		}
	}
	final := make([]string, 0, len(keep))
	for a := range keep {
		final = append(final, a)
	}
	sort.Strings(final)
	return final, nil
}

// resolveAuthorizedInstanceRoles computes the instance-role authorizations to
// write: whatever the deployed policy already has, plus --instance-role, minus
// --revoke-instance-role.
//
// Revoke wins over authorize for the same name, so a scripted invocation that
// passes both is unambiguous rather than order-dependent.
func resolveAuthorizedInstanceRoles(ctx context.Context, client runtimeiam.IAMAPI, out io.Writer) ([]string, error) {
	for _, name := range append(append([]string{}, setupInstanceRoles...), setupRevokeRoles...) {
		if err := runtimeiam.ValidateInstanceRoleName(name); err != nil {
			return nil, err
		}
	}

	existing, err := runtimeiam.ReadRuntimePolicy(ctx, client)
	switch {
	case err == nil:
		// fall through: carry existing authorizations forward
	case errors.Is(err, runtimeiam.ErrRoleNotFound), errors.Is(err, runtimeiam.ErrPolicyNotFound):
		existing = "" // nothing deployed yet; start from just the flags
	default:
		// Never guess here: an AccessDenied reported as "no authorizations" would
		// make setup silently narrow the policy it is about to write.
		return nil, fmt.Errorf("read deployed runtime policy (needed to preserve authorized instance roles): %w", err)
	}

	var current []string
	if existing != "" {
		if current, err = runtimeiam.AuthorizedInstanceRoles(existing); err != nil {
			return nil, err
		}
	}

	revoked := map[string]bool{}
	for _, n := range setupRevokeRoles {
		revoked[strings.TrimSpace(n)] = true
	}

	keep := map[string]bool{}
	for _, n := range append(current, setupInstanceRoles...) {
		n = strings.TrimSpace(n)
		if n != "" && !revoked[n] {
			keep[n] = true
		}
	}

	final := make([]string, 0, len(keep))
	for n := range keep {
		final = append(final, n)
	}
	sort.Strings(final)

	for _, n := range setupRevokeRoles {
		n = strings.TrimSpace(n)
		if !containsString(current, n) {
			_, _ = fmt.Fprintf(out, "note: instance role %q was not authorized; nothing to revoke.\n", n)
		}
	}
	return final, nil
}

func containsString(ss []string, s string) bool {
	for _, v := range ss {
		if v == s {
			return true
		}
	}
	return false
}
