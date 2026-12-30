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
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/watcher"
	"github.com/spore-host/libs/tags"
)

var (
	deployStackName string
	deployRegion    string
	deployVersion   string
	deployEnv       string
	deployBucket    string
	deployTeardown  bool
	deployMigrate   bool
	deployYes       bool
)

var deployCmd = &cobra.Command{
	Use:         "deploy",
	Annotations: level(levelAdvanced),
	Short:       "Deploy the hosted capacity poller into your own AWS account",
	Long: `Stand up lagotto's hosted capacity poller (DynamoDB, SNS, Lambda, EventBridge
Scheduler) in your OWN AWS account, so watches are serviced server-side — armed
once, then hands-off — instead of depending on a foreground 'poll --daemon' that
dies when your laptop sleeps.

It downloads the published capacity-poller Lambda artifact for the given
--version, uploads it to a bucket in your account, and then creates or converges
the three poller resources with direct AWS API calls (#154): the SNS alerts
topic, the poller Lambda and its EventBridge schedule. Re-runs are incremental —
a --version bump is a fast code-only update — and a deploy never switches the
schedule off, so it can't stop a running poller.

The poller schedule is created ENABLED at the idle cadence, once an hour (about
720 invocations a month): the poller is also the region's idle backstop, which
judges the region idle and, after the 24 h grace, removes lagotto there, itself
included (lagotto#348, lagotto#328); a deploy restarts that grace. The first
'lagotto watch' sets it to every 5 minutes. When no
active watches or pending scheduled launches remain, the poller slows it back to
once an hour rather than disabling it, and arming a watch sets it back to every
5 minutes (lagotto#323). A schedule an older lagotto left DISABLED (deployed,
never watched) is switched on. A deploy that has to write the schedule (to
switch it on, update its target or move it) writes it every 5 minutes, whatever
cadence it read, so it never slows a watch armed while it ran; the poller's
next run slows it to hourly if nothing is watched.

CloudFormation is no longer used. The template is still shipped as an optional
declarative path for IaC/enterprise consumers — see DEPLOYMENT.md. If you have an
older CloudFormation-deployed stack, this command adopts its resources
automatically (they all have fixed names) and tells you how to detach the stack
with --migrate-from-cloudformation.

Deploy refuses, before it changes anything, when the poller role's
lagotto-runtime-policy does not grant the teardown lease (lagotto#363): this
release's poller refuses every scheduled launch it cannot mark, and a one-shot
that fired meanwhile would be lost. Run 'lagotto setup' as an administrator
first. A first deploy, before any setup wrote that policy, goes ahead.

Deploy also creates the poller's CloudWatch Logs log group
/aws/lambda/lagotto-capacity-poller before the function, with a 30-day retention
and the lagotto:managed=cli tag, so Lambda never creates an unowned one. A group
that already exists is tagged, and given the retention only if it has none.

Everything deploy creates is tagged spore-host:managed-by=lagotto (with
spore-host:scope, :created, :schema, :component and :owner, your aws:userid),
and resources an older lagotto created without those tags gain them. Schedules
cannot be tagged, so the poller schedule lives in the tagged EventBridge
Scheduler schedule group "lagotto", which deploy creates. A schedule an older
lagotto left in the "default" group is moved: created in "lagotto", then deleted
from "default". It stays in "default" (deploy says why) while a legacy
CloudFormation stack owns it or the IAM policies predate the group: run 'lagotto
setup' and then deploy again.

Use --teardown to delete the poller's schedule, Lambda, log group and SNS topic
in this region, then the schedule group once nothing is left in it, and then the
default artifact bucket lagotto-lambda-<account>-<region> with every object
version in it. Each is deleted only when its tags say it is lagotto's: tagged
spore-host:managed-by=lagotto, and not spore-host:role=service, spore.host's own
service (lagotto#412). A name alone is not lagotto's, and one that only has
lagotto's name is left in place and reported, with the command to delete it
yourself. A schedule takes no tags and carries its schedule group's, so the
poller schedule in the "lagotto" group goes when the group is lagotto's, and one
still in the "default" group (made before lagotto#324) is left: 'lagotto deploy'
moves it. The function's tags are read with lambda:ListTags. A log group with no
tags at all also goes with lagotto's function, since Lambda recreates a deleted
one untagged. What something left in place depends on is left too: a schedule
left keeps the function it invokes, and a function left keeps its log group and
topic. One whose tags cannot be read is left, the rest of the poller is
deleted, the bucket waits for a re-run, and the command fails naming it. The
bucket is deleted only when this account owns it
and it also carries the lagotto:managed=cli tag; deploy writes both when it
creates the bucket and back-fills them on an existing default-named bucket. A
--lambda-bucket you supplied is never tagged or deleted. --teardown deletes nothing in a region a
CloudFormation stack owns: one where any of lagotto's resources (the poller
function, its topic or log group, the artifact bucket or a table) is tagged
aws:cloudformation:stack-name by a stack that is not gone, or by one that cannot
be read. Delete the stack, then run 'lagotto teardown' (lagotto#348). It also
refuses when it cannot read the tags of the poller function, its log group or
topic. A default bucket whose tags it cannot read is kept, with the reason, and
the rest is deleted; one another account owns is not this account's to delete
(lagotto#368).`,
	RunE: runDeploy,
}

func init() {
	rootCmd.AddCommand(deployCmd)
	f := deployCmd.Flags()
	// Rescoped by #154: deploy no longer creates a stack, so this names only the
	// LEGACY stack to detect (and optionally migrate away from).
	f.StringVar(&deployStackName, "stack-name", "lagotto", "Legacy CloudFormation stack to detect/migrate from (the poller's own resources have fixed names)")
	f.StringVar(&deployRegion, "region", "", "AWS region (default: from your AWS config)")
	f.StringVar(&deployVersion, "version", Version, "lagotto release version to pull the poller Lambda from")
	f.StringVar(&deployEnv, "environment", "production", "Environment tag (production, staging, development)")
	f.StringVar(&deployBucket, "lambda-bucket", "", "S3 bucket for the Lambda artifact (default: lagotto-lambda-<account>-<region>, created if absent)")
	f.BoolVar(&deployTeardown, "teardown", false, "Delete the poller, its log group, SNS topic, schedule and lagotto-managed artifact bucket instead of deploying them")
	f.BoolVar(&deployMigrate, "migrate-from-cloudformation", false, "Detach the legacy --stack-name stack from every resource it owns (retain-only change set, verify, delete) before deploying")
	f.BoolVarP(&deployYes, "yes", "y", false, "Skip the confirmation prompt")
}

func runDeploy(cmd *cobra.Command, args []string) error {
	ctx, stop := commandContext(cmd)
	defer stop()
	out := cmd.OutOrStdout()

	if deployTeardown && deployMigrate {
		return fmt.Errorf("--teardown and --migrate-from-cloudformation are contradictory: " +
			"migration exists to keep the poller alive while detaching the stack, and teardown deletes the poller. " +
			"If you want both gone, delete the stack ('aws cloudformation delete-stack', after " +
			"'aws cloudformation list-stack-resources' shows what it owns), then run 'lagotto teardown'")
	}

	// --region wins; otherwise the shared config's region (then ambient).
	cfg, err := awscfg.Load(ctx, deployRegion)
	if err != nil {
		return fmt.Errorf("load AWS config: %w", err)
	}
	region := cfg.Region
	if region == "" {
		return fmt.Errorf("no AWS region set; pass --region or configure one")
	}
	// A deploy creates; --teardown only removes, so it runs anywhere.
	if !deployTeardown {
		if err := refuseUnsupportedRegion(region, "deploy the poller", true); err != nil {
			return err
		}
	}

	acctID, owner, callerARN := "", "", ""
	if id, ierr := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{}); ierr == nil && id.Account != nil {
		acctID = *id.Account
		// spore-host:owner on what this deploy creates (#324).
		owner = aws.ToString(id.UserId)
		callerARN = aws.ToString(id.Arn)
	}
	stamp := managedtags.Stamp{Owner: owner}

	d := deploy.New(cfg)

	confirm := func(prompt string) bool {
		if deployYes {
			return true
		}
		fmt.Fprintf(os.Stderr, "%s [y/N] ", prompt)
		return readYesCtx(ctx, os.Stdin)
	}

	// Every poller resource name is derived from the account ID, so nothing below
	// this point works without it.
	if acctID == "" {
		return fmt.Errorf("could not resolve AWS account ID (the poller's roles and ARNs are derived from it); check your credentials")
	}

	if deployTeardown {
		// The ARNs it deletes by (the topic's) are in the account's
		// partition: the region's, or in an ISO partition or the European
		// Sovereign Cloud the caller's (lagotto#347).
		callerPartition, _ := awsarn.PartitionOfARN(callerARN)
		partition, perr := teardownPartition(region, callerPartition)
		if perr != nil {
			return fmt.Errorf("not deleting anything: %w", perr)
		}
		d.SetPartition(partition)
		// A region a CloudFormation stack owns is the stack's to remove
		// (lagotto#348), before anything is asked or deleted.
		rs := deployRegionStack(ctx, d, region, acctID)
		if err := refuseStackRegion(region, rs, deployTeardownDeletes()); err != nil {
			return err
		}
		// A default artifact bucket whose tags could not be read is kept, and
		// the rest goes (lagotto#368).
		bucketUnread := rs.Unread[deploy.BucketResource]
		// Say exactly what survives. Each of these has burned somebody: the tables
		// hold the watches, the IAM roles are shared with per-launch schedules
		// (#146) and with the poller in every OTHER region of the account (#218 —
		// teardown is per-region, so it never touches them). The artifact bucket
		// is deleted only when lagotto manages it (#264).
		if !confirm(deployTeardownPrompt(region, acctID, deployBucket, bucketUnread)) {
			_, _ = fmt.Fprintln(out, "Aborted.")
			return nil
		}
		fmt.Fprintf(os.Stderr, "Deleting the poller in %s / %s...\n", acctID, region)
		tres, terr := d.Teardown(ctx, region, acctID)
		reportDeployTeardown(out, tres, terr)
		if terr != nil {
			// Something was left that this teardown could not judge or
			// delete, so the poller may not be gone: the bucket waits too.
			_, _ = fmt.Fprintf(out, "Artifact bucket %s is retained: it goes only after the poller is gone (#264); "+
				"re-run the teardown once the error below is resolved.\n", deploy.DefaultBucketName(acctID, region))
			return terr
		}
		// The artifact bucket goes last (#264), and only after the poller is gone:
		// DeleteArtifactBucket deletes the DEFAULT bucket alone, and only when this
		// account owns it and it is tagged spore-host:managed-by=lagotto (not
		// spore-host:role=service) and lagotto:managed=cli (lagotto#412).
		bt, berr := teardownArtifactBucket(ctx, d, region, acctID, deployBucket, bucketUnread)
		reportArtifactBucketTeardown(out, bt, deployBucket, region)
		_, _ = fmt.Fprintf(out, "DynamoDB tables %s are retained; 'lagotto teardown' deletes them.\n", strings.Join(cliTables(), ", "))
		if berr != nil {
			return berr
		}
		printLegacyStackNote(ctx, out, d, deploy.LegacyStackTeardownWarning(deployStackName))
		return nil
	}

	if deployVersion == "" || deployVersion == "dev" {
		return fmt.Errorf("--version is required (a released version like 0.44.0); the dev build has no published poller artifact")
	}

	// This release's poller refuses every launch it cannot mark (lagotto#363),
	// and a one-shot's schedule removes itself when it fires, so a poller
	// deployed before its role is granted the lease loses every one-shot
	// that fires meanwhile: refuse before anything is changed.
	doc, rerr := readPollerRuntimePolicy(ctx, cfg)
	if err := refuseUnleasedPoller(doc, rerr, awsarn.PartitionOrAWS(region), region, acctID); err != nil {
		return err
	}

	if !confirm(fmt.Sprintf("Deploy the lagotto poller (v%s) into account %s / %s?", deployVersion, acctID, region)) {
		_, _ = fmt.Fprintln(out, "Aborted.")
		return nil
	}

	// Mark lagotto active in the region before anything is created or
	// changed (lagotto#326): a teardown holding the lease there is waited
	// out, and refuses the deploy if it does not finish.
	markDone, err := markCreating(ctx, cfg, callerARN, region, "deploy the poller", creatorDeploy, os.Stderr)
	if err != nil {
		return err
	}
	defer markDone()
	// The region's pending teardown jobs are settled on every path, under
	// the marks (lagotto#340): a deploy that fails before its schedule stands
	// leaves them to finish the region's teardown.
	settled := false
	defer func() {
		if !settled {
			sctx, cancel := freshCtx(ctx) // also after an interrupt
			defer cancel()
			if serr := settleDeployJobs(sctx, cfg, region, false, os.Stderr); serr != nil {
				fmt.Fprintf(os.Stderr, "warning: %v\n", serr)
			}
		}
	}()

	// Migration runs BEFORE the deploy, deliberately. The retain-update carries the
	// stack's previous parameters across — including LambdaCodeKey — so a migration
	// run after a --version bump would push the OLD zip back onto the function. This
	// way the stack is detached first and the deploy below converges to --version.
	if deployMigrate {
		fmt.Fprintf(os.Stderr, "Detaching CloudFormation stack %s from the poller resources...\n", deployStackName)
		report, merr := d.MigrateFromStack(ctx, deployStackName, iam.NewFromConfig(cfg))
		if merr != nil {
			return merr
		}
		_, _ = fmt.Fprintf(out, "CloudFormation stack %s detached and deleted. Retained, and verified unchanged:\n", deployStackName)
		for _, r := range report.Retained {
			_, _ = fmt.Fprintf(out, "  %-28s %-26s %s\n", r.LogicalID, r.Type, r.PhysicalID)
		}
	}

	// Ensure the CLI-owned DynamoDB tables exist before deploying (#59). The poller
	// is wired to them by name and never creates them, so deploying against an
	// account that already ran `lagotto watch`/`launch` (tables present) — or a
	// fresh account (tables absent) — both work. EnsureTables is idempotent.
	store := watcher.NewStore(cfg, watchesTable, historyTable)
	store.SetTagStamp(stamp)
	if created, terr := store.EnsureTables(ctx); terr != nil {
		return fmt.Errorf("ensure watches/history tables: %w", terr)
	} else if len(created) > 0 {
		fmt.Fprintf(os.Stderr, "Created DynamoDB table(s): %v\n", created)
	}
	if name, terr := store.EnsureScheduledTable(ctx); terr != nil {
		return fmt.Errorf("ensure scheduled-launches table: %w", terr)
	} else if name != "" {
		fmt.Fprintf(os.Stderr, "Created DynamoDB table: %s\n", name)
	}
	// Tables an older lagotto created gain the spore.host tags (#324).
	if tagged, terr := store.EnsureTableTags(ctx); terr != nil {
		return fmt.Errorf("tag DynamoDB tables: %w", terr)
	} else if len(tagged) > 0 {
		fmt.Fprintf(os.Stderr, "Tagged DynamoDB table(s) %s=%s: %v\n", tags.ManagedBy, tags.ToolLagotto, tagged)
	}

	// Ensure the CLI-owned IAM roles exist before deploying (#145/#146), exactly as
	// the tables above: the Lambda's execution role and the role EventBridge
	// Scheduler assumes to invoke it. Idempotent.
	iamClient := iam.NewFromConfig(cfg)
	if rerr := runtimeiam.EnsureRoles(ctx, iamClient, region, acctID, stamp); rerr != nil {
		return fmt.Errorf("ensure poller IAM roles: %w", rerr)
	}

	// Whether the poller schedule may move into lagotto's schedule group yet
	// (#324): not while a legacy stack owns it, nor before the IAM policies
	// grant the group.
	hold := scheduleMoveHold(ctx, d, iamClient, awsarn.PartitionOrAWS(region), acctID, deployStackName)
	if hold != "" {
		fmt.Fprintf(os.Stderr, "Keeping the poller schedule in the default schedule group: %s.\n", hold)
	}

	fmt.Fprintf(os.Stderr, "Deploying the poller (v%s) into %s / %s...\n", deployVersion, acctID, region)
	res, err := d.Deploy(ctx, deploy.Options{
		StackName:        deployStackName,
		Region:           region,
		Version:          deployVersion,
		Environment:      deployEnv,
		Bucket:           deployBucket,
		AccountID:        acctID,
		WatchesTable:     watchesTable,
		HistoryTable:     historyTable,
		ScheduledTable:   store.ScheduledTable(),
		Owner:            owner,
		HoldScheduleMove: hold,
	})
	if err != nil {
		return err
	}
	settled = true
	if err := settleDeployJobs(ctx, cfg, region, true, os.Stderr); err != nil {
		return err
	}

	_, _ = fmt.Fprintf(out, "\nPoller deployed into %s / %s.\n", acctID, region)
	keys := make([]string, 0, len(res.Outputs))
	for k := range res.Outputs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		_, _ = fmt.Fprintf(out, "  %s: %s\n", k, res.Outputs[k])
	}
	if len(res.Actions) > 0 {
		_, _ = fmt.Fprintln(out)
		for _, a := range res.Actions {
			_, _ = fmt.Fprintf(out, "  %s\n", a)
		}
	}
	_, _ = fmt.Fprintln(out, "\nThe poller runs hourly until a watch is armed ('lagotto watch …'), then every 5 minutes.")

	// Legacy-stack detection runs LAST, after the deploy has succeeded, so a
	// DescribeStacks failure can never be what the user sees instead of a real
	// deploy error. Skipped when we just migrated the stack away.
	if !deployMigrate {
		printLegacyStackNote(ctx, out, d, deploy.LegacyStackAdoptionWarning(deployStackName, acctID, region))
	}
	return nil
}

// printLegacyStackNote prints note when a legacy CloudFormation stack is still
// present. Advisory only: a detection failure is reported as a one-line aside, not
// as a command failure, because by the time it runs the real work has succeeded.
func printLegacyStackNote(ctx context.Context, out io.Writer, d *deploy.Deployer, note string) {
	exists, _, err := d.LegacyStackState(ctx, deployStackName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Note: could not check for a legacy CloudFormation stack %q: %v\n", deployStackName, err)
		return
	}
	if !exists {
		return
	}
	_, _ = fmt.Fprintf(out, "\n%s\n", note)
}

// deployRegionStack is deploy.Deployer.RegionStack over the CLI's tables.
// A seam for tests.
var deployRegionStack = func(ctx context.Context, d *deploy.Deployer, region, acctID string) deploy.RegionStackRead {
	return d.RegionStack(ctx, region, acctID, cliTables())
}

// deployTeardownDeletes are the resources `lagotto deploy --teardown` deletes
// that RegionStack reads and whose unread tags refuse it: the poller
// function, its log group and topic. The default artifact bucket is not
// among them (lagotto#368): one whose tags could not be read is kept alone
// (teardownArtifactBucket), and the rest goes.
func deployTeardownDeletes() []string {
	return []string{deploy.FunctionResource, deploy.LogGroupResource, deploy.TopicResource}
}

// refuseStackRegion refuses a teardown of region when a CloudFormation stack
// owns lagotto's resources there (lagotto#348, deploy.OwningStack), when one
// is tagged as a stack's that could not be read, or when the tags of one it
// deletes (deletes) could not be read: the stack's poller uses the whole
// region, and deleting any of it outside CloudFormation leaves the stack
// broken. A resource it does not delete whose tags could not be read does
// not stop it, unless they went unread for want of the account
// (deploy.ErrAccountUnknown, lagotto#368 review).
func refuseStackRegion(region string, rs deploy.RegionStackRead, deletes []string) error {
	o := rs.Owner
	switch {
	case o.Owned() && o.Unread:
		return fmt.Errorf("not deleting anything in %s: lagotto's resources there are tagged as CloudFormation stack %s's, "+
			"and the stack could not be read (%v). If it is there, the %s", region, o.Name, rs.StackErr, deploy.StackRegionReason(o.Name))
	case o.Owned():
		return fmt.Errorf("not deleting anything in %s: %s. Check what else the stack owns first: "+
			"aws cloudformation list-stack-resources --stack-name %s --region %s", region, deploy.StackRegionReason(o.Name), o.Name, region)
	}
	// The topic, log group and bucket go unread with no account: they are
	// what say a stack owns the region when no table does (lagotto#368
	// review), so their loss refuses whatever this deletes.
	unread := make([]string, 0, len(rs.Unread))
	for what := range rs.Unread {
		unread = append(unread, what)
	}
	sort.Strings(unread)
	for _, what := range unread {
		if errors.Is(rs.Unread[what], deploy.ErrAccountUnknown) {
			return fmt.Errorf("not deleting anything in %s: could not read the tags of %s to tell whether a CloudFormation stack owns the region: %w",
				region, what, rs.Unread[what])
		}
	}
	for _, what := range deletes {
		if err := rs.Unread[what]; err != nil {
			return fmt.Errorf("not deleting anything in %s: could not read the tags of %s, which this deletes, "+
				"to tell whether a CloudFormation stack owns it: %w", region, what, err)
		}
	}
	return nil
}

// cliTables names the three DynamoDB tables `lagotto deploy` creates and
// `lagotto teardown` deletes, in the order watches, history, scheduled launches.
func cliTables() []string {
	return []string{watchesTable, historyTable, watcher.DefaultScheduledTable}
}

// artifactBucketDeleter is the part of *deploy.Deployer deploy --teardown uses
// for the artifact bucket.
type artifactBucketDeleter interface {
	DeleteArtifactBucket(ctx context.Context, region, accountID string) (deploy.BucketTeardown, error)
}

// teardownArtifactBucket deletes the default artifact bucket when lagotto
// manages it (#264). A --lambda-bucket spelled exactly like the default still
// counts as user-supplied, so then nothing is deleted. tagsUnread is why
// RegionStack could not read the bucket's tags, if it could not: then
// whether a CloudFormation stack owns it is unknown, so it is kept, and the
// error says why (lagotto#368).
func teardownArtifactBucket(ctx context.Context, d artifactBucketDeleter, region, acctID, userBucket string, tagsUnread error) (deploy.BucketTeardown, error) {
	def := deploy.DefaultBucketName(acctID, region)
	if userBucket == def {
		return deploy.BucketTeardown{}, nil
	}
	if tagsUnread != nil {
		return deploy.BucketTeardown{Bucket: def}, fmt.Errorf("artifact bucket %s retained: could not read its tags to tell whether a CloudFormation stack owns it (%w); "+
			"the rest of the poller is deleted. Once its tags can be read, re-run 'lagotto deploy --teardown --region %s' to delete it", def, tagsUnread, region)
	}
	return d.DeleteArtifactBucket(ctx, region, acctID)
}

// reportDeployTeardown says what deploy.Teardown deleted and what it left in
// place, and why (lagotto#412). err is its error, which names whatever it
// could not judge or delete; the caller returns it.
func reportDeployTeardown(out io.Writer, res deploy.TeardownResult, err error) {
	for _, what := range res.Deleted {
		_, _ = fmt.Fprintf(out, "Deleted %s\n", what)
	}
	for _, l := range res.Left {
		_, _ = fmt.Fprintf(out, "Left %s in place: %s.\n", l.What, l.Why)
	}
	if err == nil && len(res.Deleted)+len(res.Left) == 0 {
		_, _ = fmt.Fprintln(out, "Nothing to delete — the poller, log group, topic and schedule are already gone.")
	}
}

// reportArtifactBucketTeardown says what happened to the artifact bucket (#264),
// and names a user-supplied --lambda-bucket as retained.
func reportArtifactBucketTeardown(out io.Writer, bt deploy.BucketTeardown, userBucket, region string) {
	switch bt.Outcome {
	case deploy.BucketDeleted:
		_, _ = fmt.Fprintf(out, "Deleted artifact bucket %s (%d object version(s) removed first)\n", bt.Bucket, bt.Versions)
	case deploy.BucketRetainedUntagged:
		why := bt.Why
		if why == "" {
			why = fmt.Sprintf("it is not tagged %s=%s with %s=%s", tags.ManagedBy, tags.ToolLagotto, deploy.ManagedTagKey, deploy.ManagedTagValue)
		}
		_, _ = fmt.Fprintf(out, "Artifact bucket %s is retained: %s, so lagotto cannot tell it created it (lagotto#412). "+
			"'lagotto deploy --region %s' tags a default-named bucket this account owns (never one tagged %s=%s); then re-run the teardown, "+
			"or delete it by hand if it is yours (every object version, then the bucket).\n",
			bt.Bucket, why, region, tags.Role, tags.RoleService)
	}
	if userBucket != "" {
		_, _ = fmt.Fprintf(out, "Artifact bucket %s is retained: you supplied it with --lambda-bucket, and lagotto never deletes those.\n", userBucket)
	}
}

// deployTeardownPrompt is the `deploy --teardown` confirmation. It says exactly
// what survives, naming each table so the user knows what 'lagotto teardown'
// will remove (#250).
//
// The per-launch schedules are retained, not deleted (#260): each one fires a
// scheduled launch recorded in the retained scheduled-launches table, so they
// live and die with that table. Deleting them here would leave those records
// "pending" with nothing to fire them, and the poller keeps the account's infra
// alive while a launch is pending. A redeployed poller fires them again.
// 'lagotto teardown' deletes the schedules and the table together.
//
// The artifact bucket (#264): the default one is deleted when lagotto manages
// it; a user-supplied --lambda-bucket (userBucket) is named as retained.
func deployTeardownPrompt(region, acctID, userBucket string, bucketUnread error) string {
	def := deploy.DefaultBucketName(acctID, region)
	bucketLine := fmt.Sprintf(",\nthen the artifact bucket %s and every object version in it, IF this account owns it and it is also tagged %s=%s (an untagged one is retained).\n",
		def, deploy.ManagedTagKey, deploy.ManagedTagValue)
	if bucketUnread != nil {
		bucketLine = fmt.Sprintf(".\nRETAINED: the artifact bucket %s: its tags could not be read, so lagotto cannot tell whether a CloudFormation stack owns it (%v),\n",
			def, bucketUnread)
	}
	retainedUser := ""
	if userBucket != "" {
		retainedUser = fmt.Sprintf("RETAINED: your --lambda-bucket %s (lagotto never deletes a bucket you supplied),\n", userBucket)
		if userBucket == def {
			bucketLine = ".\n"
		}
	}
	return fmt.Sprintf(`Delete the lagotto poller in %s (account %s)?
This deletes the schedule %s, the Lambda %s, its log group %s, the SNS topic %s and the schedule group %s if nothing is left in it,
each only when it is tagged %s=%s (a schedule carries its schedule group's tags; one of these names alone is left in place)%s`+`RETAINED: the DynamoDB tables %s ('lagotto teardown' deletes those),
RETAINED: the IAM roles %s and %s (CLI-owned, IAM-global: shared by every region's poller and by per-launch scheduled launches),
%sRETAINED: any per-launch 'lagotto-launch-sl-*' schedules: they belong to the scheduled launches in those tables ('lagotto teardown' deletes both).
Continue?`,
		region, acctID,
		deploy.PollerScheduleName, deploy.PollerFunctionName, deploy.PollerLogGroupName, deploy.AlertsTopicName, deploy.ScheduleGroupName,
		tags.ManagedBy, tags.ToolLagotto, bucketLine,
		strings.Join(cliTables(), ", "),
		runtimeiam.RoleName, runtimeiam.SchedulerInvokeRoleName,
		retainedUser)
}

// readPollerRuntimePolicy reads the poller role's lagotto-runtime-policy
// (runtimeiam.ReadRuntimePolicy). A seam for tests.
var readPollerRuntimePolicy = func(ctx context.Context, cfg aws.Config) (string, error) {
	return runtimeiam.ReadRuntimePolicy(ctx, iam.NewFromConfig(cfg))
}

// pollerLeaseActions are what the poller's mark on the spore-host-lifecycle
// table needs, as a CLI creator's does (lagotto#326): cliiam.LeaseActions
// and the closing sentinel's DeleteItem.
func pollerLeaseActions() []string {
	return append(append([]string(nil), cliiam.LeaseActions...), cliiam.LeaseSentinelAction)
}

// refuseUnleasedPoller refuses `lagotto deploy` when the poller role's
// runtime policy (doc, read with readErr) does not grant the poller the
// lease on region's spore-host-lifecycle table (lagotto#363 review). This
// release's poller refuses every scheduled launch it cannot mark, and a
// one-shot's schedule removes itself when it fires, so such a launch would be
// lost until an administrator's `lagotto setup`, which writes that policy
// (deploy never does: the #16 division). A role or policy that is not there
// yet is a first deploy, which `lagotto setup` follows (DEPLOYMENT.md,
// Deploy): no poller could have fired a launch. A policy that cannot be read
// refuses too: every doubt holds.
func refuseUnleasedPoller(doc string, readErr error, partition, region, acctID string) error {
	fix := "Run 'lagotto setup' as an administrator first (it writes the poller role's " + runtimeiam.PolicyName +
		"), then 'lagotto deploy' again. Nothing was changed"
	switch {
	case errors.Is(readErr, runtimeiam.ErrRoleNotFound), errors.Is(readErr, runtimeiam.ErrPolicyNotFound):
		return nil
	case readErr != nil:
		return fmt.Errorf("not deploying: could not read the poller role's %s to check that it grants the teardown lease: %w. %s",
			runtimeiam.PolicyName, readErr, fix)
	}
	grants, err := runtimeiam.ParsePolicy(doc)
	if err != nil {
		return fmt.Errorf("not deploying: could not parse the poller role's %s to check that it grants the teardown lease: %w. %s",
			runtimeiam.PolicyName, err, fix)
	}
	table := fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", partition, region, acctID, runtimeiam.LifecycleTableName)
	var missing []string
	for _, a := range pollerLeaseActions() {
		if !runtimeiam.Allows(grants, a, table) {
			missing = append(missing, a)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("not deploying: the poller role's %s does not grant the teardown lease (%s on %s). "+
		"This release's poller refuses every scheduled launch it cannot mark, and a one-shot's schedule removes itself when it fires, "+
		"so a one-shot firing before the policy is updated would be lost (lagotto#363). %s",
		runtimeiam.PolicyName, strings.Join(missing, ", "), table, fix)
}

// scheduleMoveHold says why `lagotto deploy` must keep the poller schedule in
// the default schedule group rather than move it into lagotto's tagged group
// (#324), or "" when it may move it. Every doubt holds it: a moved schedule
// the poller's role cannot read or update would freeze the poller's cadence,
// and one the lagotto-cli-user policy does not cover would make 'lagotto watch'
// refuse to arm watches.
//
//   - A legacy CloudFormation stack still exists: it owns the schedule in the
//     default group, and moving it would delete the stack's resource.
//   - The poller's runtime policy, or the lagotto-cli-user policy, predates the
//     group: re-running 'lagotto setup' rewrites both. An absent policy is no
//     reason to hold (setup writes the current one when it runs).
func scheduleMoveHold(ctx context.Context, d legacyStackChecker, client scheduleMoveIAM, partition, accountID, stackName string) string {
	if stackName != "" {
		exists, _, err := d.LegacyStackState(ctx, stackName)
		switch {
		case err != nil:
			return fmt.Sprintf("could not check for the legacy CloudFormation stack %s (%v)", stackName, err)
		case exists:
			return fmt.Sprintf("the legacy CloudFormation stack %s owns it; detach the stack with 'lagotto deploy --migrate-from-cloudformation', then deploy again", stackName)
		}
	}
	setupFix := "run 'lagotto setup', then 'lagotto deploy' again"
	doc, err := runtimeiam.ReadRuntimePolicy(ctx, client)
	switch {
	case errors.Is(err, runtimeiam.ErrRoleNotFound), errors.Is(err, runtimeiam.ErrPolicyNotFound):
	case err != nil:
		return fmt.Sprintf("could not read the poller's runtime policy (%v)", err)
	case !grantsScheduleGroup(doc):
		return "the poller's runtime IAM policy does not grant schedule group " + deploy.ScheduleGroupName + " yet; " + setupFix
	}
	doc, found, err := cliiam.ReadPolicy(ctx, client, partition, accountID)
	switch {
	case errors.Is(err, cliiam.ErrUnmanagedPolicy), err == nil && !found:
	case err != nil:
		return fmt.Sprintf("could not read the %s policy (%v)", cliiam.PolicyName, err)
	case !grantsScheduleGroup(doc):
		return "the " + cliiam.PolicyName + " IAM policy does not grant schedule group " + deploy.ScheduleGroupName + " yet; " + setupFix
	}
	return ""
}

// scheduleMoveIAM is the IAM scheduleMoveHold reads both policies with.
// *iam.Client satisfies it.
type scheduleMoveIAM interface {
	runtimeiam.IAMAPI
	cliiam.PolicyAPI
}

// legacyStackChecker is the part of *deploy.Deployer scheduleMoveHold uses.
type legacyStackChecker interface {
	LegacyStackState(ctx context.Context, stackName string) (bool, string, error)
}

// grantsScheduleGroup reports whether a policy document lets its holder update
// the poller schedule in lagotto's schedule group (#324).
func grantsScheduleGroup(doc string) bool {
	grants, err := runtimeiam.ParsePolicy(doc)
	if err != nil {
		return false
	}
	want := ":schedule/" + deploy.ScheduleGroupName + "/" + deploy.PollerScheduleName
	for _, g := range grants {
		if strings.EqualFold(g.Effect, "Allow") && g.Action == "scheduler:UpdateSchedule" && strings.HasSuffix(g.Resource, want) {
			return true
		}
	}
	return false
}
