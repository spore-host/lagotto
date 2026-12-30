package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/spf13/cobra"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/schedgroup"
	"github.com/spore-host/lagotto/pkg/watcher"
)

var (
	teardownForce    bool
	teardownIAMRoles bool
)

var teardownCmd = &cobra.Command{
	Use:         "teardown",
	Annotations: level(levelAdvanced),
	Short:       "Delete lagotto's DynamoDB tables and per-launch schedules",
	Long: `Delete the DynamoDB tables lagotto uses in one region (--region, else your
configured region): lagotto-watches, lagotto-match-history and
lagotto-scheduled-launches. 'lagotto deploy' creates all three with the poller;
'lagotto watch --local' creates the first two in a region with no poller (for a
local 'lagotto poll --daemon'). 'watch', 'launch' and 'setup' create none in a
region with no poller (lagotto#325).

A deployed poller deletes these tables itself (lagotto#326, lagotto#328): once
nothing lagotto manages has been active in its region for 24 h, its idle
teardown removes them, whatever they hold, with the rest of lagotto in that
region (the artifact bucket, the topic, the poller's schedule and, by one-shot
jobs, the poller and its log group). A watch, a launch or a redeploy there
restarts the 24 h. In a region with no poller (where only 'lagotto watch
--local' ran) nothing deletes them automatically. AUTO_DELETE_TABLES=true, set
on the poller's function by hand ('lagotto deploy' never sets it), is an older
opt-in that deletes the tables alone as soon as they are empty, with no grace
and no teardown lease, and leaves the poller running. Run this to remove them
sooner, or where there is no poller. The match history is deleted with them:
keep it with 'lagotto history export' first.

It deletes nothing in a region a CloudFormation stack owns (lagotto#348): one
where any of lagotto's resources, the poller function, its topic or log group,
the artifact bucket or a table, is tagged aws:cloudformation:stack-name by a
stack that is not gone, or by one that cannot be read. The stack's poller uses
these tables. Delete the stack, then run this. It also refuses when it cannot
read a table's tags, or cannot resolve the AWS account or its partition, which
name the topic, log group and bucket whose tags it reads.

By default it refuses to delete tables that still hold records, so you don't lose
match history or a pending scheduled launch; pass --force to delete regardless.
A table is deleted only when it is tagged spore-host:managed-by=lagotto and not
spore-host:role=service (spore.host's own service): one that only has
lagotto's name is not lagotto's, and is left in place and reported
(lagotto#329). 'lagotto setup' tags the tables an older lagotto made. A table
that does not exist is skipped.

Before deleting the tables it deletes the per-launch EventBridge Scheduler
schedules 'lagotto launch' creates (lagotto-launch-sl-*): every one a
scheduled-launch record names, and the poller's retries of it, in lagotto's
schedule group "lagotto" or the "default" group (where schedules created before
lagotto#324 are), and every one with that prefix in "lagotto", including any
whose record is gone. One in "default" that no record names is left in place
and reported: a schedule takes no tags, so it has only lagotto's name, which is
not lagotto's to go by (lagotto#329). Then it deletes the "lagotto" schedule
group if nothing is left in it (a deployed poller's schedule keeps it). The scheduled-launches table is the only record of those schedules, and a
cron schedule never removes itself, so deleting the table first would leave it
firing indefinitely. A schedule that no longer exists is reported, not an error.
With --force this cancels any pending scheduled launch. If the schedules cannot
be listed or deleted (scheduler:ListSchedules, scheduler:DeleteSchedule,
scheduler:DeleteScheduleGroup), teardown stops before deleting any table.

--iam-roles also deletes the two IAM roles 'lagotto setup' and 'lagotto deploy'
create (lagotto-capacity-poller-role and lagotto-capacity-poller-scheduler-invoke),
with their policies, and the instance role 'lagotto setup' creates for launches
(lagotto-instance-role, with its instance profile), plus the instance profile setup
created for each role authorized with --instance-role (the role itself is yours and
is left in place). The roles are account-global and shared by the poller in every
region, so this first checks every region enabled in the account and refuses, before
deleting anything, while a poller still exists in any of them (remove each with
'lagotto deploy --teardown --region <region>') or when a region cannot be checked.
--force does not override that check.

--iam-roles also deletes the customer-managed policy lagotto-cli-user that
'lagotto setup' writes for the people who run lagotto (lagotto#232), once nothing
is attached to it: while any user, group or role has it, it is kept and reported
(detach it yourself first if you mean to remove it). A policy of that name not
tagged spore-host:managed-by=lagotto, or without lagotto's lagotto:managed=cli
tag, is left in place and reported.

--iam-roles also deletes each region's empty lagotto-teardown schedule group
(lagotto#382). A poller's idle teardown leaves it: its one-shot jobs, which
remove the poller's function and log group, run from it as the invoke role.
Only a group tagged spore-host:managed-by=lagotto is deleted, and only once no
schedule is left in it, listed again right before the delete (deleting a group
deletes its schedules). A job still pending in any region refuses the whole
run, the IAM roles included; a group of that name without lagotto's tag is left
in place and reported. It then waits, up to 2 minutes, until each deleted
group is gone rather than DELETING, so that 'lagotto footprint' no longer
lists it; one still DELETING then is reported, and EventBridge Scheduler
finishes it.

The account-wide resources are removed by one code path, the same one the lazy
last mile uses (lagotto#340, #346): under lagotto's global teardown lease
(tool#lagotto#global in the spore-host-lifecycle table of the partition's control
region: us-east-1, or us-gov-west-1 in GovCloud), and only while
no region has a poller, a pending one-shot teardown job, or a lagotto lifecycle
item that is in use or held by a live teardown, all re-checked before each
delete; and never while a setup, deploy, watch or launch is running (one that
starts meanwhile waits for it, and the re-check then gives the lease back).
That check also runs before anything is deleted, so a refusal changes nothing.
A run that fails partway leaves the teardown marked incomplete, with no lease:
nothing waits for it, and the next run carries it on.

Once the tables are gone, and no poller is left in the region, teardown also
finishes lagotto's item in that region's spore-host-lifecycle table (left
ACTIVE by deploy and watch), which would otherwise keep the account-wide
resources.

--plan <file|-> takes the other path (lagotto#325): it executes a footprint,
the JSON 'lagotto footprint -o json' writes, through the shared spore.host
teardown executor, and none of the above applies (--force and --iam-roles are
refused with it). It first takes the footprint again, of the plan's regions (of
every region when the plan names an account-wide resource), and keeps whatever
is active in either, and everything an active resource depends on: a pending
launch's schedule group, the role an active poller runs as. The rest is deleted
in dependency order (a profile before its role, a schedule before its group,
the poller before its role, topic and tables, each log group after every
function), each one re-checked first: one that is gone is skipped, and one
whose tags or class changed since the plan is refused. Only a resource tagged
spore-host:managed-by=lagotto, with lagotto's name, is ever deleted; never one
tagged spore-host:role=service or spore-host:permanent=true, a foreign one (one
with only lagotto's name among them, lagotto#329), a capacity reservation, a
training job or the legacy stack. When one is not removed, nothing it depends
on is tried.

--mode report, the default, deletes nothing and says what reap would delete.
--mode reap deletes and needs --yes. It first takes the teardown lease
(lagotto#326) in every region it deletes in, so another user's deploy, watch or
launch there waits for it, or stops it before its next delete. A region where
something is in use, or another teardown holds the lease, refuses the whole
run before anything is deleted. The plan's account-wide steps run last, through
the account-wide teardown described above for --iam-roles: while any region
still has a poller, a pending one-shot job or a live lifecycle item they are
kept, and reported as such. Use -o json for the outcome of every step.`,
	RunE: runTeardown,
}

func init() {
	rootCmd.AddCommand(teardownCmd)
	teardownCmd.Flags().BoolVar(&teardownForce, "force", false, "Delete even if the tables still contain records")
	teardownCmd.Flags().BoolVar(&teardownIAMRoles, "iam-roles", false,
		"Also delete lagotto's account-global IAM roles (the poller's two and its instance role), the lagotto-cli-user policy (once nothing is attached to it) "+
			"and each region's empty lagotto-teardown schedule group, "+
			"under the global teardown lease; refused while a poller, a pending teardown job or a live lifecycle item exists in any region")
}

func runTeardown(cmd *cobra.Command, args []string) error {
	if err := checkTeardownFlags(cmd); err != nil {
		return err
	}
	if teardownPlan != "" {
		return runTeardownPlan(cmd)
	}
	ctx, stop := commandContext(cmd)
	defer stop()

	cfg, err := awscfg.Load(ctx, "")
	if err != nil {
		return fmt.Errorf("load AWS config: %w", err)
	}

	// A region a CloudFormation stack owns keeps its tables and launch
	// schedules too: the stack's poller uses them (lagotto#348).
	rs, err := teardownRegionStack(ctx, cfg)
	if err != nil {
		return err
	}
	if err := refuseStackRegion(cfg.Region, rs, teardownDeletes()); err != nil {
		return err
	}

	store := newTeardownStore(cfg)
	out := cmd.OutOrStdout()

	// The role check runs before anything is deleted, so a refusal leaves the
	// account exactly as it was.
	var acct string
	noGlobalScope := false
	if teardownIAMRoles {
		if err := checkNoPollerAnywhere(ctx, cfg); err != nil {
			return err
		}
		// The CLI-user policy's ARN is account-scoped (#232).
		if acct, err = setupCallerAccount(ctx, cfg); err != nil {
			return fmt.Errorf("not deleting anything: resolve the account ID (the %s policy's ARN needs it): %w", cliiam.PolicyName, err)
		}
		// So are the account-wide resources' partition (lagotto#347).
		if err := refuseUnknownPartition(cfg.Region); err != nil {
			return fmt.Errorf("not deleting anything: %w", err)
		}
		// The account-wide teardown's own check, in report mode, before
		// anything regional goes: what this region holds (its tables and
		// lifecycle item) is this teardown's to remove first.
		switch r := teardownAccountWideCheck(ctx, cfg, acct, cfg.Region); {
		case r.Outcome == idle.AccountWideWould && r.Err != nil:
			// It would go ahead, but its plan failed: nothing is deleted.
			return fmt.Errorf("not deleting anything: the account-wide check could not plan its deletes: %w", r.Err)
		case r.Outcome == idle.AccountWideWould, r.Outcome == idle.AccountWideNothing:
		case r.Outcome == idle.AccountWideSkipped:
			// Outside aws and aws-us-gov (aws-cn, not yet supported, the
			// ISO partitions, the European Sovereign Cloud) there is no global scope
			// (lagotto#347): the account-wide resources go as before
			// lagotto#340, once no poller is left anywhere (checked above),
			// with no lease.
			noGlobalScope = true
		default:
			return fmt.Errorf("not deleting anything: %w", accountWideError(r))
		}
	}

	if !teardownForce {
		nonEmpty, err := store.NonEmptyTables(ctx)
		if err != nil {
			return fmt.Errorf("check tables: %w", err)
		}
		if len(nonEmpty) > 0 {
			return fmt.Errorf("table(s) still contain records: %s — "+
				"re-run with --force to delete anyway, or wait for them to age out via TTL", strings.Join(nonEmpty, ", "))
		}
	}

	// Schedules before tables (#260): the scheduled-launches table is the only
	// record of which schedules exist, so it must outlive their deletion.
	if err := deleteLaunchSchedules(ctx, store, newLaunchScheduleDeleter(cfg), out); err != nil {
		return err
	}

	res, err := store.DeleteTables(ctx)
	for _, name := range res.Deleted {
		_, _ = fmt.Fprintf(out, "Deleted table %s\n", name)
	}
	if err != nil {
		return fmt.Errorf("delete tables: %w", err)
	}
	if len(res.Absent) > 0 {
		_, _ = fmt.Fprintf(out, "Already absent: %s\n", strings.Join(res.Absent, ", "))
	}
	for _, name := range res.Unmanaged {
		_, _ = fmt.Fprintf(out, "Left table %s in place: it is not tagged %s=%s (or it is tagged %s=%s, spore.host's own service), "+
			"so it is not lagotto's: only its name is. 'lagotto setup' tags the tables an older lagotto made; "+
			"delete it yourself if it is yours.\n", name, tags.ManagedBy, tags.ToolLagotto, tags.Role, tags.RoleService)
	}
	// The region's lagotto lifecycle item: with its tables gone and no poller
	// left, nothing will ever carry it on, and while it is in use it keeps the
	// account-wide resources (lagotto#340).
	finishRegionItem(ctx, cfg, out)
	if teardownIAMRoles {
		// The one account-wide teardown (lagotto#340, #346): under the
		// global lease, and only while no region has a poller, a pending
		// one-shot job or a live lifecycle item, each re-checked before each
		// delete.
		logf := func(f string, a ...any) {
			if verbose {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "debug: "+f+"\n", a...)
			}
		}
		run := teardownAccountWide
		if noGlobalScope {
			_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s has no global teardown lease (outside the aws and aws-us-gov partitions); "+
				"deleting lagotto's account-wide resources without one, now that no poller is left in any region\n", cfg.Region)
			run = teardownAccountWideUnfenced
		}
		r := run(ctx, cfg, acct, nil, logf)
		writeAccountWide(out, r)
		// Each lagotto-teardown group it deleted is DELETING for a while,
		// and listed by the footprint until it is gone (lagotto#382).
		waitDeletedGroups(ctx, cfg, r, out)
		if err := accountWideError(r); err != nil {
			return err
		}
	}
	_, _ = fmt.Fprintln(out, "Teardown complete.")
	return nil
}

// teardownTables is the slice of the store teardown uses; *watcher.Store
// satisfies it.
type teardownTables interface {
	NonEmptyTables(ctx context.Context) ([]string, error)
	DeleteTables(ctx context.Context) (watcher.TableTeardown, error)
	ScheduledLaunchScheduleNames(ctx context.Context) ([]string, error)
}

// launchScheduleDeleter deletes the per-launch schedules; *deploy.Deployer
// satisfies it.
type launchScheduleDeleter interface {
	DeleteLaunchSchedules(ctx context.Context, recorded []string) (deploy.LaunchScheduleTeardown, error)
}

// newLaunchScheduleDeleter builds the scheduler teardown uses. A seam for tests.
var newLaunchScheduleDeleter = func(cfg aws.Config) launchScheduleDeleter { return deploy.New(cfg) }

// deleteLaunchSchedules deletes the per-launch schedules, those the
// scheduled-launch records name and those found by prefix in lagotto's
// group, and reports each, and each it left in the default group
// (lagotto#329).
// Any failure is returned before a table is touched, so the records survive
// for a retry.
func deleteLaunchSchedules(ctx context.Context, store teardownTables, sched launchScheduleDeleter, out io.Writer) error {
	recorded, err := store.ScheduledLaunchScheduleNames(ctx)
	if err != nil {
		return fmt.Errorf("read the scheduled launches' schedule names (no table was deleted): %w", err)
	}
	res, err := sched.DeleteLaunchSchedules(ctx, recorded)
	for _, name := range res.Deleted {
		_, _ = fmt.Fprintf(out, "Deleted schedule %s\n", name)
	}
	if err != nil {
		return fmt.Errorf("delete per-launch %s* schedules (no table was deleted; "+
			"teardown needs scheduler:ListSchedules, scheduler:DeleteSchedule and scheduler:DeleteScheduleGroup): %w", deploy.LaunchSchedulePrefix, err)
	}
	if len(res.Absent) > 0 {
		_, _ = fmt.Fprintf(out, "Schedules already absent: %s\n", strings.Join(res.Absent, ", "))
	}
	for _, name := range res.Left {
		_, _ = fmt.Fprintf(out, "Left schedule %s in the %q schedule group in place: no scheduled-launch record names it, "+
			"and a schedule takes no tags, so only its name is lagotto's (lagotto#329). "+
			"Delete it yourself if it is yours: aws scheduler delete-schedule --group-name %s --name %s\n",
			name, schedgroup.Default, schedgroup.Default, name)
	}
	if res.GroupDeleted {
		_, _ = fmt.Fprintf(out, "Deleted schedule group %s (nothing was left in it)\n", deploy.ScheduleGroupName)
	}
	return nil
}

// newTeardownStore builds the store teardown deletes from. A seam for tests.
var newTeardownStore = func(cfg aws.Config) teardownTables {
	return watcher.NewStore(cfg, watchesTable, historyTable)
}

// regionLister and functionGetter are the EC2 and Lambda calls the poller
// search makes; *ec2.Client and *lambda.Client satisfy them.
type regionLister interface {
	DescribeRegions(ctx context.Context, in *ec2.DescribeRegionsInput, optFns ...func(*ec2.Options)) (*ec2.DescribeRegionsOutput, error)
}

type functionGetter interface {
	GetFunction(ctx context.Context, in *lambda.GetFunctionInput, optFns ...func(*lambda.Options)) (*lambda.GetFunctionOutput, error)
}

// findPollerRegions returns the regions of this account in which the poller
// function exists. A seam so tests run without AWS.
var findPollerRegions = func(ctx context.Context, cfg aws.Config) ([]string, error) {
	return pollerRegions(ctx, ec2.NewFromConfig(cfg), func(region string) functionGetter {
		return lambda.NewFromConfig(cfg, func(o *lambda.Options) { o.Region = region })
	})
}

// pollerRegions asks every region enabled for the account whether the poller
// function exists there. Without AllRegions, DescribeRegions returns only the
// enabled regions: the only ones a poller can be deployed in. A region that
// cannot be answered is an error naming it, never "no poller".
func pollerRegions(ctx context.Context, regions regionLister, lambdaIn func(region string) functionGetter) ([]string, error) {
	out, err := regions.DescribeRegions(ctx, &ec2.DescribeRegionsInput{})
	if err != nil {
		return nil, fmt.Errorf("list the account's regions: %w", err)
	}
	if len(out.Regions) == 0 {
		return nil, fmt.Errorf("list the account's regions: none returned")
	}
	var found, unchecked []string
	for _, r := range out.Regions {
		region := aws.ToString(r.RegionName)
		_, gerr := lambdaIn(region).GetFunction(ctx, &lambda.GetFunctionInput{FunctionName: aws.String(deploy.PollerFunctionName)})
		var notFound *lambdatypes.ResourceNotFoundException
		switch {
		case gerr == nil:
			found = append(found, region)
		case errors.As(gerr, &notFound):
		default:
			unchecked = append(unchecked, fmt.Sprintf("%s (%v)", region, gerr))
		}
	}
	if len(unchecked) > 0 {
		return found, fmt.Errorf("could not check for a poller in: %s", strings.Join(unchecked, "; "))
	}
	sort.Strings(found)
	return found, nil
}

// checkNoPollerAnywhere refuses `teardown --iam-roles` while any region runs a
// poller, or when it cannot tell: the roles are shared by every region's
// poller, so deleting them under a live one leaves it unable to run or be
// invoked, with nothing reporting it.
func checkNoPollerAnywhere(ctx context.Context, cfg aws.Config) error {
	regions, err := findPollerRegions(ctx, cfg)
	if err != nil {
		return fmt.Errorf("not deleting the IAM roles: %w. They are shared by the poller in every region, "+
			"so --iam-roles needs to see that none is left (lambda:GetFunction and ec2:DescribeRegions)", err)
	}
	if len(regions) > 0 {
		fixes := make([]string, len(regions))
		for i, r := range regions {
			fixes[i] = "lagotto deploy --teardown --region " + r
		}
		return fmt.Errorf("not deleting the IAM roles: the poller %s still exists in %s and runs as them. "+
			"Remove it first:\n  %s", deploy.PollerFunctionName, strings.Join(regions, ", "), strings.Join(fixes, "\n  "))
	}
	return nil
}

// teardownRegionStack is deploy.Deployer.RegionStack in cfg's region, over
// the CLI's tables, with the caller's account and the partition its ARNs are
// in, as `deploy --teardown` resolves them (lagotto#347). Without either it
// refuses (lagotto#368 review): the topic's, log group's and bucket's tags
// are read by ARN, and they are what say a stack owns the region when no
// table does.
var teardownRegionStack = func(ctx context.Context, cfg aws.Config) (deploy.RegionStackRead, error) {
	acct, err := setupCallerAccount(ctx, cfg)
	if err == nil && acct == "" {
		err = errors.New("STS reported none")
	}
	if err != nil {
		return deploy.RegionStackRead{}, fmt.Errorf("not deleting anything in %s: could not resolve the AWS account (%v), "+
			"which names the SNS topic, log group and artifact bucket whose tags tell whether a CloudFormation stack owns the region", cfg.Region, err)
	}
	partition, err := observedTeardownPartition(cfg.Region)
	if err != nil {
		return deploy.RegionStackRead{}, fmt.Errorf("not deleting anything in %s: %w", cfg.Region, err)
	}
	return teardownReadRegionStack(ctx, cfg, partition, acct), nil
}

// teardownReadRegionStack reads RegionStack in partition with accountID. A
// seam for tests.
var teardownReadRegionStack = func(ctx context.Context, cfg aws.Config, partition, accountID string) deploy.RegionStackRead {
	d := deploy.New(cfg)
	d.SetPartition(partition)
	return d.RegionStack(ctx, cfg.Region, accountID, cliTables())
}

// teardownDeletes are the resources RegionStack reads that `lagotto
// teardown` deletes: the CLI's tables.
func teardownDeletes() []string {
	var out []string
	for _, t := range cliTables() {
		out = append(out, deploy.TableResource(t))
	}
	return out
}

// teardownPollerExists reports whether the poller runs in cfg's region. A
// seam for tests.
var teardownPollerExists = func(ctx context.Context, cfg aws.Config) (bool, error) {
	info, err := deploy.New(cfg).InspectPoller(ctx)
	return info.Exists, err
}

// finishRegionItem finishes lagotto's lifecycle item in cfg's region (and
// closes the region's table if no tool is left in it) once `lagotto
// teardown` has deleted the tables, unless a poller is still there or it
// cannot tell. Anything that fails is a warning: the item only keeps the
// account-wide resources, and running teardown again finishes it.
func finishRegionItem(ctx context.Context, cfg aws.Config, out io.Writer) {
	warn := func(err error) {
		_, _ = fmt.Fprintf(out, "warning: lagotto's %s item in %s was left in place: %v; it keeps the account-wide resources until 'lagotto teardown' runs here again\n",
			lifecycle.TableName, cfg.Region, err)
	}
	if exists, err := teardownPollerExists(ctx, cfg); err != nil || exists {
		if err == nil {
			return // the poller carries it on
		}
		warn(fmt.Errorf("could not tell whether the poller is still deployed: %w", err))
		return
	}
	c, err := newLifecycleClient(cfg, runOwner(teardownOwner))
	if err != nil {
		warn(err)
		return
	}
	if _, ok, err := c.Get(ctx, inventory.Tool, cfg.Region); err != nil || !ok {
		if err != nil {
			warn(err)
		}
		return
	}
	// As judged: a creator's live mark there (a watch --local, a deploy
	// under way) refuses it, and is never erased.
	l, err := idle.ClaimJudged(ctx, c, cfg.Region, true)
	if err != nil {
		warn(err)
		return
	}
	if err := l.Finish(ctx); err != nil {
		// Given back, so no creator waits for a teardown that has stopped.
		rctx, cancel := freshCtx(ctx)
		defer cancel()
		if rerr := l.Release(rctx); rerr != nil && !errors.Is(rerr, lifecycle.ErrLeaseLost) {
			err = errors.Join(err, fmt.Errorf("giving the lease back: %w (it goes stale in 20 min)", rerr))
		}
		warn(err)
		return
	}
	if _, err := c.CloseTableIfEmpty(ctx, cfg.Region); err != nil {
		_, _ = fmt.Fprintf(out, "warning: could not remove the empty %s table in %s: %v\n", lifecycle.TableName, cfg.Region, err)
	}
	_, _ = fmt.Fprintf(out, "Finished lagotto's %s item in %s\n", lifecycle.TableName, cfg.Region)
}
