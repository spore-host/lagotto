// Package doctor implements `lagotto doctor`: a strictly READ-ONLY health check
// that reports drift between the hosted capacity poller deployed in an account
// and what the running lagotto binary expects (#156).
//
// # The class of bug this exists for
//
// `lagotto setup` applies the poller's runtime permissions with PutRolePolicy,
// which REPLACES lagotto-runtime-policy wholesale with whatever grants are
// compiled into that binary's runtimeiam.PolicyDocument. So:
//
//   - upgrade lagotto and forget `setup` → the deployed poller keeps the OLD
//     policy, and new code that needs a new permission degrades silently;
//   - run an OLDER lagotto's `setup` → it REVERTS the newer grants.
//
// Neither produces a signal until a watch fails, and for the hosted poller that
// failure is only visible in /aws/lambda/lagotto-capacity-poller's CloudWatch
// Logs. That has bitten four times: #149 (iam:* on spawn-instance*, every hosted
// auto-spawn terminal in ~46s), #151 (pricing:GetProducts, 11/12 GPU watches
// terminal before any capacity check), #150, #153 (servicequotas). doctor is the
// structural answer: report the drift instead of letting it be discovered as a
// silent degradation.
//
// # Shape
//
// The command is split in two so the logic is testable without AWS at all:
//
//	Gather(ctx, Options) State   — the ONLY part that talks to AWS; all reads.
//	Evaluate(State) *Report      — pure; every PASS/WARN/FAIL decision lives here.
//
// Gather never fails as a whole: each read's error is recorded on its own State
// field, so one AccessDenied degrades one check to WARN instead of denying the
// user the other eight. And every AWS dependency arrives through an interface or
// a function field, so Gather itself is unit-testable against fakes.
//
// There is deliberately NO --fix. doctor is the command you run when you already
// suspect the account is wrong; it must never be the thing that changed it.
package doctor

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/pollcadence"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// Status is a check outcome. Only FAIL makes the command exit non-zero: a WARN is
// something to know about, not something that is broken, and a doctor that exits
// non-zero on warnings can't be used as a CI gate (people just stop running it).
type Status string

const (
	// StatusPass — checked, and correct.
	StatusPass Status = "PASS"
	// StatusWarn — worth knowing, nothing is broken, exit code unaffected.
	StatusWarn Status = "WARN"
	// StatusFail — the account is wrong in a way that degrades the poller.
	StatusFail Status = "FAIL"
)

// Check names, fixed so `lagotto doctor -o json` output can be asserted against
// and grepped for.
const (
	CheckRuntimePolicy = "runtime-policy"
	CheckPollerVersion = "poller-version"
	CheckTables        = "tables"
	CheckIAMRoles      = "iam-roles"
	CheckInvokePolicy  = "invoke-policy"
	CheckPollerLambda  = "poller-lambda"
	CheckAlertsTopic   = "alerts-topic"
	CheckSchedule      = "schedule"
	CheckScheduleState = "schedule-state"
	CheckSchedulerErrs = "scheduler-errors"
	CheckLegacyStack   = "legacy-stack"
	CheckEmailSubs     = "email-subscriptions"
	CheckSubnetCover   = "subnet-coverage"
)

// Check is one diagnostic line.
type Check struct {
	Name    string   `json:"name"`
	Status  Status   `json:"status"`
	Summary string   `json:"summary"`
	Detail  []string `json:"detail,omitempty"`
	// Fix holds the command(s) that resolve the finding, verbatim, so the report
	// ends with something copy-pasteable rather than advice.
	Fix []string `json:"fix,omitempty"`
}

// Report is the whole diagnosis.
type Report struct {
	Region     string  `json:"region"`
	AccountID  string  `json:"account_id"`
	CLIVersion string  `json:"cli_version"`
	Checks     []Check `json:"checks"`
	// PolicyDrift is the machine-readable form of the headline check, for
	// `-o json` consumers that want the exact grants rather than the prose.
	PolicyDrift *runtimeiam.PolicyDiff `json:"policy_drift,omitempty"`
}

// Failed reports whether any check FAILed — the command's exit-code condition.
func (r *Report) Failed() bool {
	for _, c := range r.Checks {
		if c.Status == StatusFail {
			return true
		}
	}
	return false
}

// Counts returns the number of passing, warning and failing checks.
func (r *Report) Counts() (pass, warn, fail int) {
	for _, c := range r.Checks {
		switch c.Status {
		case StatusPass:
			pass++
		case StatusWarn:
			warn++
		case StatusFail:
			fail++
		}
	}
	return
}

// --- gathering --------------------------------------------------------------

// TableAPI is the read-only slice of DynamoDB doctor needs: does the table exist.
// Narrow on purpose — doctor must not be able to touch a table's contents.
type TableAPI interface {
	DescribeTable(ctx context.Context, in *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
}

// Infra is the read-only slice of pkg/deploy doctor needs. *deploy.Deployer
// satisfies it; a test supplies a fake.
type Infra interface {
	InspectPoller(ctx context.Context) (deploy.PollerInfo, error)
	InspectPollerSchedule(ctx context.Context) (deploy.ScheduleInfo, error)
	AlertsTopicPresent(ctx context.Context, region, accountID string) (bool, error)
	LegacyStackState(ctx context.Context, stackName string) (bool, string, error)
}

// MetricsAPI is the read-only slice of CloudWatch doctor needs, for the
// best-effort Scheduler target-error count. *cloudwatch.Client satisfies it.
type MetricsAPI interface {
	GetMetricStatistics(ctx context.Context, in *cloudwatch.GetMetricStatisticsInput, optFns ...func(*cloudwatch.Options)) (*cloudwatch.GetMetricStatisticsOutput, error)
}

// Scheduler target-error lookup (#218). EventBridge Scheduler publishes its
// metrics per account and per schedule GROUP, not per schedule, so this counts
// every schedule in the poller schedule's group: lagotto's own (#324), which
// holds the poller's and lagotto's per-launch lagotto-launch-* schedules, or,
// for a poller deployed before #324, the default group and anything else the
// account keeps there.
const (
	schedulerMetricsNamespace = "AWS/Scheduler"
	schedulerTargetErrors     = "TargetErrorCount"
	schedulerGroupDimension   = "ScheduleGroup"
	// SchedulerErrorsWindow is how far back the target-error count looks.
	SchedulerErrorsWindow = 24 * time.Hour
)

// SchedulerErrorsQuery is the GetMetricStatistics request doctor makes: the Sum
// of TargetErrorCount for the poller's schedule group, group, over the last
// SchedulerErrorsWindow, in hourly buckets.
func SchedulerErrorsQuery(now time.Time, group string) *cloudwatch.GetMetricStatisticsInput {
	return &cloudwatch.GetMetricStatisticsInput{
		Namespace:  aws.String(schedulerMetricsNamespace),
		MetricName: aws.String(schedulerTargetErrors),
		Dimensions: []cwtypes.Dimension{{Name: aws.String(schedulerGroupDimension), Value: aws.String(group)}},
		StartTime:  aws.Time(now.Add(-SchedulerErrorsWindow)),
		EndTime:    aws.Time(now),
		Period:     aws.Int32(3600),
		Statistics: []cwtypes.Statistic{cwtypes.StatisticSum},
	}
}

// Options is everything Gather needs. Every AWS dependency is an interface or a
// function field so the whole command runs offline in tests.
type Options struct {
	Region     string
	AccountID  string
	CLIVersion string
	// LegacyStackName is the CloudFormation stack to look for (`--stack-name`).
	LegacyStackName string
	// Tables are the three CLI-owned DynamoDB tables, in the order
	// watches/history/scheduled.
	Tables []string

	IAM      runtimeiam.IAMAPI
	DynamoDB TableAPI
	Infra    Infra
	// ActiveWatches counts the watches currently in the active state. A function
	// field rather than an interface because watcher.Store wraps a concrete
	// DynamoDB client; the CLI passes a closure over store.ListActiveWatches.
	ActiveWatches func(ctx context.Context) (int, error)
	// Metrics, when set, is read for the Scheduler target-error count. Best
	// effort: it needs cloudwatch:GetMetricStatistics on the caller's
	// credentials, which a user running doctor may well not have.
	Metrics MetricsAPI
	// Now is the clock for the metrics window (time.Now when nil).
	Now func() time.Time
	// EmailAudit, when set, reads the alerts topic's email subscriptions
	// against the active watches' addresses (#240). Read-only.
	EmailAudit func(ctx context.Context) (watcher.EmailAudit, error)
	// SubnetCoverage, when set, checks every active spawn/hold watch's
	// default-subnet coverage (#256), returning one result per watch it
	// applies to. Read-only.
	SubnetCoverage func(ctx context.Context) ([]*watcher.SubnetCoverage, error)
}

// State is the raw, read-only observation Evaluate turns into a Report. Each
// field carries its own error so a single unreadable resource costs one check,
// not the whole run.
type State struct {
	Region     string
	AccountID  string
	CLIVersion string
	// LegacyStackName is echoed through so remediation text can name it.
	LegacyStackName string

	// PolicyDoc is the deployed inline policy document (decoded JSON).
	// PolicyErr is runtimeiam.ErrRoleNotFound / ErrPolicyNotFound when it's
	// definitively absent, or a read failure.
	PolicyDoc string
	PolicyErr error

	// InvokePolicyDoc is the Scheduler invoke role's InvokeLambda policy
	// (decoded JSON); InvokePolicyErr is runtimeiam.ErrInvokeRoleNotFound /
	// ErrInvokePolicyNotFound when definitively absent, or a read failure.
	InvokePolicyDoc string
	InvokePolicyErr error

	// Roles maps role name → present. RoleErrs maps role name → read failure.
	Roles    map[string]bool
	RoleErrs map[string]error

	// Tables maps table name → present. TableErrs maps table name → read failure.
	Tables     map[string]bool
	TableOrder []string
	TableErrs  map[string]error

	Poller    deploy.PollerInfo
	PollerErr error

	Schedule    deploy.ScheduleInfo
	ScheduleErr error

	TopicPresent bool
	TopicErr     error

	ActiveWatches    int
	ActiveWatchesErr error

	// SchedulerErrors is the best-effort Scheduler target-error count.
	SchedulerErrors SchedulerErrors

	// Email is the email-subscription audit (#240); EmailChecked is false
	// when no audit was supplied.
	Email        watcher.EmailAudit
	EmailErr     error
	EmailChecked bool

	// Subnets is the default-subnet coverage of each active spawn/hold watch
	// (#256); SubnetsChecked is false when no check was supplied.
	Subnets        []*watcher.SubnetCoverage
	SubnetsErr     error
	SubnetsChecked bool

	LegacyStack       bool
	LegacyStackStatus string
	LegacyStackErr    error
}

// SchedulerErrors is the observed TargetErrorCount for the poller's schedule
// group. Checked is false when no metrics client was supplied.
type SchedulerErrors struct {
	Checked bool
	Count   float64
	Err     error
}

// Gather performs every read. It makes no mutating call of any kind.
func Gather(ctx context.Context, o Options) State {
	st := State{
		Region:          o.Region,
		AccountID:       o.AccountID,
		CLIVersion:      o.CLIVersion,
		LegacyStackName: o.LegacyStackName,
		Roles:           map[string]bool{},
		RoleErrs:        map[string]error{},
		Tables:          map[string]bool{},
		TableErrs:       map[string]error{},
	}

	// 1. The headline: the deployed runtime policy.
	if o.IAM != nil {
		st.PolicyDoc, st.PolicyErr = runtimeiam.ReadRuntimePolicy(ctx, o.IAM)

		// 2. Both CLI-owned roles.
		for _, name := range []string{runtimeiam.RoleName, runtimeiam.SchedulerInvokeRoleName} {
			present, err := runtimeiam.RoleExists(ctx, o.IAM, name)
			if err != nil {
				st.RoleErrs[name] = err
				continue
			}
			st.Roles[name] = present
		}

		// 2b. Does the shared invoke role's policy let Scheduler invoke THIS
		// region's poller (#218)?
		st.InvokePolicyDoc, st.InvokePolicyErr = runtimeiam.ReadSchedulerInvokePolicy(ctx, o.IAM)
	}

	// 3. The three CLI-owned tables.
	for _, name := range o.Tables {
		if name == "" {
			continue
		}
		st.TableOrder = append(st.TableOrder, name)
		if o.DynamoDB == nil {
			continue
		}
		_, err := o.DynamoDB.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
		if err == nil {
			st.Tables[name] = true
			continue
		}
		var notFound *dynamodbtypes.ResourceNotFoundException
		if errors.As(err, &notFound) {
			st.Tables[name] = false
			continue
		}
		st.TableErrs[name] = err
	}

	// 4. The poller, its schedule, the topic, and the legacy stack.
	if o.Infra != nil {
		st.Poller, st.PollerErr = o.Infra.InspectPoller(ctx)
		st.Schedule, st.ScheduleErr = o.Infra.InspectPollerSchedule(ctx)
		st.TopicPresent, st.TopicErr = o.Infra.AlertsTopicPresent(ctx, o.Region, o.AccountID)
		if o.LegacyStackName != "" {
			st.LegacyStack, st.LegacyStackStatus, st.LegacyStackErr = o.Infra.LegacyStackState(ctx, o.LegacyStackName)
		}
	}

	// 5. Are any watches actually armed?
	if o.ActiveWatches != nil {
		st.ActiveWatches, st.ActiveWatchesErr = o.ActiveWatches(ctx)
	}

	// 5b. Who receives email, and who is still to confirm (#240)?
	if o.EmailAudit != nil {
		st.EmailChecked = true
		st.Email, st.EmailErr = o.EmailAudit(ctx)
	}

	// 5c. Can each spawn/hold watch land in the AZs it hunts (#256)?
	if o.SubnetCoverage != nil {
		st.SubnetsChecked = true
		st.Subnets, st.SubnetsErr = o.SubnetCoverage(ctx)
	}

	// 6. Best effort: is Scheduler failing to invoke its targets?
	if o.Metrics != nil {
		now := time.Now
		if o.Now != nil {
			now = o.Now
		}
		st.SchedulerErrors.Checked = true
		out, err := o.Metrics.GetMetricStatistics(ctx, SchedulerErrorsQuery(now(), st.scheduleGroup()))
		if err != nil {
			st.SchedulerErrors.Err = err
		} else {
			for _, dp := range out.Datapoints {
				st.SchedulerErrors.Count += aws.ToFloat64(dp.Sum)
			}
		}
	}
	return st
}

// --- evaluation (pure) ------------------------------------------------------

// Evaluate turns an observed State into a Report. Pure: no AWS, no clock, no
// environment — so every PASS/WARN/FAIL rule is directly unit-testable.
func Evaluate(st State) *Report {
	r := &Report{Region: st.Region, AccountID: st.AccountID, CLIVersion: st.CLIVersion}

	policyCheck, drift := evalRuntimePolicy(st)
	r.Checks = append(r.Checks, policyCheck)
	r.PolicyDrift = drift

	if c, ok := evalPollerVersion(st); ok {
		r.Checks = append(r.Checks, c)
	}
	r.Checks = append(r.Checks,
		evalTables(st),
		evalRoles(st),
	)
	if c, ok := evalInvokePolicy(st); ok {
		r.Checks = append(r.Checks, c)
	}
	r.Checks = append(r.Checks,
		evalPollerLambda(st),
		evalAlertsTopic(st),
		evalSchedule(st),
	)
	if c, ok := evalScheduleState(st); ok {
		r.Checks = append(r.Checks, c)
	}
	if c, ok := evalSchedulerErrors(st); ok {
		r.Checks = append(r.Checks, c)
	}
	if c, ok := evalEmailSubscriptions(st); ok {
		r.Checks = append(r.Checks, c)
	}
	if c, ok := evalSubnetCoverage(st); ok {
		r.Checks = append(r.Checks, c)
	}
	if c, ok := evalLegacyStack(st); ok {
		r.Checks = append(r.Checks, c)
	}
	return r
}

// evalEmailSubscriptions reports email delivery (#240): addresses active
// watches name that have not confirmed their subscription (so receive
// nothing yet) or have none at all, subscriptions no watch needs, and any
// subscription with no filter policy, which receives every user's email
// events. All WARN: an inbox that has not clicked a link yet is not a broken
// poller, and doctor is a CI gate.
//
// ok is false when there is nothing to say: no audit, or no email channel on
// any active watch and no email subscription on the topic.
func evalEmailSubscriptions(st State) (Check, bool) {
	if !st.EmailChecked {
		return Check{}, false
	}
	e := st.Email
	c := Check{Name: CheckEmailSubs}
	if st.EmailErr != nil {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not read the alerts topic's email subscriptions (needs sns:ListSubscriptionsByTopic and sns:GetSubscriptionAttributes): %v", st.EmailErr)
		return c, true
	}
	if len(e.Confirmed)+len(e.Pending)+len(e.Missing)+len(e.Unused)+len(e.PendingUnused)+len(e.Unfiltered) == 0 {
		return Check{}, false
	}
	if e.NoTopic {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("%d address(es) on active watches get no email: there is no alerts topic", len(e.Missing))
		c.Detail = prefixed("no topic: ", e.Missing)
		c.Fix = []string{"lagotto deploy --version <release>", "lagotto notify-gc --resubscribe"}
		return c, true
	}
	var problems []string
	for _, a := range e.Pending {
		c.Detail = append(c.Detail, "pending confirmation: "+a+" (check the inbox for the AWS Notification confirmation email; SNS deletes an unconfirmed subscription within 3 days)")
	}
	if len(e.Pending) > 0 {
		problems = append(problems, fmt.Sprintf("%d pending confirmation", len(e.Pending)))
	}
	for _, a := range e.Missing {
		c.Detail = append(c.Detail, "not subscribed: "+a+" (nothing is delivered to it)")
	}
	if len(e.Missing) > 0 {
		problems = append(problems, fmt.Sprintf("%d not subscribed", len(e.Missing)))
		c.Fix = append(c.Fix, "lagotto notify-gc --resubscribe")
	}
	for _, a := range e.Unused {
		c.Detail = append(c.Detail, "unused: "+a+" (no active watch names it; the poller's next sweep or `lagotto notify-gc` unsubscribes it)")
	}
	if len(e.Unused) > 0 {
		problems = append(problems, fmt.Sprintf("%d unused", len(e.Unused)))
		c.Fix = append(c.Fix, "lagotto notify-gc")
	}
	for _, a := range e.PendingUnused {
		c.Detail = append(c.Detail, "unused, pending: "+a+" (cannot be unsubscribed until confirmed; SNS deletes it within 3 days)")
	}
	for _, s := range e.Unfiltered {
		c.Detail = append(c.Detail, fmt.Sprintf("NO FILTER POLICY: %s (%s) receives every email event on this topic, other users' watches included", s.Address, s.SubscriptionArn))
		c.Fix = append(c.Fix, fmt.Sprintf("aws sns unsubscribe --region %s --subscription-arn %s  # then: lagotto notify-gc --resubscribe", st.Region, s.SubscriptionArn))
	}
	if len(e.Unfiltered) > 0 {
		problems = append(problems, fmt.Sprintf("%d with no filter policy", len(e.Unfiltered)))
	}
	if len(problems) == 0 {
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("%d email address(es) on active watches, all confirmed", len(e.Confirmed))
		return c, true
	}
	c.Status = StatusWarn
	c.Summary = fmt.Sprintf("email subscriptions: %s (%d confirmed)", strings.Join(problems, ", "), len(e.Confirmed))
	return c, true
}

// evalSubnetCoverage reports active spawn/hold watches that hunt AZs they can
// never land in (#256): an AZ offers the watch's type but has no default
// subnet, so the poller skips it, and EC2 may be telling it that AZ is the one
// with capacity. WARN, as the issue asks and as doctor is a CI gate; a watch
// with no launchable AZ at all is called out in the summary.
//
// ok is false when there is nothing to say: no check supplied, or no active
// spawn/hold watch.
func evalSubnetCoverage(st State) (Check, bool) {
	if !st.SubnetsChecked {
		return Check{}, false
	}
	c := Check{Name: CheckSubnetCover}
	if st.SubnetsErr != nil {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not list active watches to check their default-subnet coverage: %v", st.SubnetsErr)
		return c, true
	}
	if len(st.Subnets) == 0 {
		return Check{}, false
	}
	affected, blocked := 0, 0
	seenFix := map[string]bool{}
	for _, cov := range st.Subnets {
		if cov == nil {
			continue
		}
		label := fmt.Sprintf("%s (%s %s)", cov.WatchID, cov.Action, cov.Pattern)
		warnings := cov.Warnings()
		if len(warnings) == 0 {
			continue
		}
		if cov.HasUnreachable() {
			affected++
		}
		if cov.Refusal() != nil {
			blocked++
			c.Detail = append(c.Detail, label+": can never launch: no AZ that offers its type has a default subnet")
		}
		for _, wline := range warnings {
			c.Detail = append(c.Detail, label+": "+wline)
		}
		for _, f := range cov.FixCommands() {
			if !seenFix[f] {
				seenFix[f] = true
				c.Fix = append(c.Fix, f)
			}
		}
	}
	if len(c.Detail) == 0 {
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("%d spawn/hold watch(es): every AZ offering their types has a default subnet", len(st.Subnets))
		return c, true
	}
	c.Status = StatusWarn
	switch {
	case blocked > 0:
		c.Summary = fmt.Sprintf("%d of %d spawn/hold watch(es) hunt AZs with no default subnet, %d of them with no AZ they can launch in", affected, len(st.Subnets), blocked)
	case affected > 0:
		c.Summary = fmt.Sprintf("%d of %d spawn/hold watch(es) hunt AZs with no default subnet (the poller skips them)", affected, len(st.Subnets))
	default:
		c.Summary = "default-subnet coverage could not be fully checked"
	}
	return c, true
}

func prefixed(prefix string, items []string) []string {
	out := make([]string, len(items))
	for i, s := range items {
		out[i] = prefix + s
	}
	return out
}

// evalRuntimePolicy is the check this command exists for.
//
// The asymmetry between the two halves of the drift is deliberate:
//
//   - grants this binary expects but the deployed policy LACKS → FAIL. The
//     poller cannot do something the code assumes it can, and the failure mode is
//     a watch dying with an AccessDenied that classifies terminal.
//   - grants the deployed policy has that this binary does not KNOW → WARN. A
//     newer lagotto applied that policy; nothing is broken, but running THIS
//     binary's `setup` would revert them.
//
// A read failure that isn't a definitive NoSuchEntity is a WARN, never a FAIL: we
// don't know whether there's drift, and "your policy is wrong" is the wrong thing
// to tell someone whose real problem is a missing iam:GetRolePolicy permission.
func evalRuntimePolicy(st State) (Check, *runtimeiam.PolicyDiff) {
	c := Check{Name: CheckRuntimePolicy}
	switch {
	case errors.Is(st.PolicyErr, runtimeiam.ErrRoleNotFound):
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("the poller execution role %s does not exist — the hosted poller was never deployed in this account/region", runtimeiam.RoleName)
		c.Fix = []string{"lagotto deploy --version <release>", "lagotto setup"}
		return c, nil
	case errors.Is(st.PolicyErr, runtimeiam.ErrPolicyNotFound):
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("role %s exists but carries no %s — the poller can only NOTIFY; it cannot spawn, hold or submit", runtimeiam.RoleName, runtimeiam.PolicyName)
		c.Fix = []string{"lagotto setup"}
		return c, nil
	case st.PolicyErr != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not read %s: %v", runtimeiam.PolicyName, st.PolicyErr)
		c.Detail = []string{"this is not a drift finding — doctor could not tell either way (iam:GetRolePolicy / iam:GetRole are needed)"}
		return c, nil
	}

	diff, err := runtimeiam.DiffRuntimePolicy(st.PolicyDoc, st.Region, st.AccountID)
	if err != nil {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not compare the deployed %s: %v", runtimeiam.PolicyName, err)
		return c, nil
	}
	if diff.Empty() {
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("deployed %s matches this lagotto (%s)", runtimeiam.PolicyName, displayVersion(st.CLIVersion))
		return c, diff
	}
	if len(diff.Missing) > 0 {
		// The consequence is reported PER GRANT, not asserted for all of them
		// (#170). Claiming "the watch dies" for a grant that fails open is a
		// confident, nearly-right diagnosis, and it sent #170's reporter after the
		// wrong cause for a day while a different AccessDenied killed their watches.
		required, reportingOnly := runtimeiam.PartitionByCriticality(diff.Missing)

		if len(required) > 0 {
			c.Status = StatusFail
			c.Summary = fmt.Sprintf("the deployed %s is BEHIND this lagotto: %d required grant(s) are missing",
				runtimeiam.PolicyName, len(required))
		} else {
			// Nothing load-bearing is missing, so nothing is broken: a watch still
			// matches and launches. WARN, not FAIL.
			c.Status = StatusWarn
			c.Summary = fmt.Sprintf("the deployed %s lacks %d reporting-only grant(s); watches still match and launch",
				runtimeiam.PolicyName, len(reportingOnly))
		}

		if len(required) > 0 {
			c.Detail = append(c.Detail, "REQUIRED, missing: "+strings.Join(runtimeiam.DistinctActions(required), ", "))
			for _, line := range runtimeiam.Summarize(required) {
				c.Detail = append(c.Detail, "  - "+line)
			}
			c.Detail = append(c.Detail,
				"the poller fails these with AccessDenied, which classifies TERMINAL — the watch dies instead of waiting for capacity")
		}
		if len(reportingOnly) > 0 {
			c.Detail = append(c.Detail, "reporting only, missing: "+strings.Join(runtimeiam.DistinctActions(reportingOnly), ", "))
			for _, line := range runtimeiam.Summarize(reportingOnly) {
				c.Detail = append(c.Detail, "  - "+line)
			}
			c.Detail = append(c.Detail,
				"these only enrich quota-cap reports with real vCPU numbers; the lookup fails open, so watches are unaffected")
		}
		c.Fix = []string{"lagotto setup"}
		if hasRegionalGrant(diff.Missing) {
			c.Detail = append(c.Detail,
				"the role is IAM-global and shared by every region's poller; a 'lagotto setup' older than v0.65.1 in ANOTHER region scopes this policy to that region alone (lagotto#219)",
				"one 'lagotto setup' with this lagotto, in any region, repairs every region")
		}
	}
	if len(diff.RegionOnly) > 0 {
		// Correct here, broken for a poller in any other region: nothing in THIS
		// region is degraded, so WARN, never FAIL on its own (#219).
		if c.Status == "" {
			c.Status = StatusWarn
			c.Summary = fmt.Sprintf("the deployed %s covers this region only: %d grant(s) are scoped to %s",
				runtimeiam.PolicyName, len(diff.RegionOnly), st.Region)
			c.Fix = []string{"lagotto setup   # in any one region; it rewrites the shared policy for all of them"}
		}
		c.Detail = append(c.Detail,
			"the role is IAM-global and shared by every region's poller; a poller in any OTHER region of this account lacks these (lagotto#219)",
			"written by a 'lagotto setup' older than v0.65.1",
			"this region only: "+strings.Join(runtimeiam.DistinctActions(diff.RegionOnly), ", "))
	}
	if len(diff.Extra) > 0 {
		if c.Status == "" {
			c.Status = StatusWarn
			c.Summary = fmt.Sprintf("the deployed %s is AHEAD of this lagotto: %d grant(s) this binary does not know about",
				runtimeiam.PolicyName, len(diff.Extra))
			c.Detail = append(c.Detail,
				fmt.Sprintf("a NEWER lagotto applied this policy; running THIS binary's 'lagotto setup' (%s) would REVERT those grants",
					displayVersion(st.CLIVersion)))
			c.Fix = []string{"upgrade lagotto before running 'lagotto setup' again"}
		} else {
			c.Detail = append(c.Detail,
				fmt.Sprintf("and %d grant(s) this binary does not know about (a newer lagotto applied them; this binary's 'setup' would revert them)", len(diff.Extra)))
		}
		c.Detail = append(c.Detail, "extra actions: "+strings.Join(diff.ExtraActions(), ", "))
		for _, line := range diff.ExtraSummary() {
			c.Detail = append(c.Detail, "  + extra: "+line)
		}
	}
	return c, diff
}

// hasRegionalGrant reports whether any grant names one of lagotto's any-region
// resources (arn:<partition>:<svc>:*:…) — i.e. the drift is the #219 shape.
func hasRegionalGrant(grants []runtimeiam.Grant) bool {
	for _, g := range grants {
		if parts := strings.SplitN(g.Resource, ":", 6); len(parts) == 6 && parts[0] == "arn" && parts[3] == "*" {
			return true
		}
	}
	return false
}

// evalPollerVersion compares the deployed poller artifact's version with this
// CLI's. Reported as WARN at worst: a stale poller is real drift, but it is the
// kind you fix with a deploy, and it does not mean anything is broken right now.
//
// ok is false when there is no function to talk about — the poller-lambda check
// already reports that, and a second line saying the same thing is noise.
func evalPollerVersion(st State) (Check, bool) {
	if st.PollerErr != nil || !st.Poller.Exists {
		return Check{}, false
	}
	c := Check{Name: CheckPollerVersion}
	if err := st.Poller.TagsErr; err != nil {
		// Unread is not untagged (lagotto#417): a redeploy is not the fix,
		// and the version is not known to be missing.
		c.Status = StatusWarn
		c.Summary = "the deployed poller's version could not be read: its tags (where the version is stamped) were not returned"
		c.Detail = []string{
			err.Error(),
			"this is not a poller without a Version tag: doctor cannot tell whether it has one",
		}
		c.Fix = []string{"lagotto setup   # an administrator: lagotto-cli-user grants lambda:ListTags on the poller; otherwise grant it to this identity"}
		return c, true
	}
	deployed := st.Poller.Version
	if deployed == "" {
		c.Status = StatusWarn
		c.Summary = "the deployed poller's version is UNKNOWN (no Version tag on the Lambda)"
		c.Detail = []string{
			"a poller deployed by lagotto before the Version tag existed carries no version stamp, and nothing else on a Lambda reveals which release its code came from (Code.Location is an internal presigned URL, not the artifact key)",
			"doctor will not guess: a wrong version claim is worse than none",
			"re-deploying stamps the tag, after which this check becomes meaningful",
		}
		c.Fix = []string{fmt.Sprintf("lagotto deploy --version %s", strings.TrimPrefix(st.CLIVersion, "v"))}
		return c, true
	}
	cmp, ok := compareVersions(deployed, st.CLIVersion)
	if !ok {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("cannot compare the deployed poller (v%s) with this CLI (%s)", deployed, displayVersion(st.CLIVersion))
		c.Detail = []string{"one of the two versions is not a release version (a dev build, say), so there is nothing meaningful to compare"}
		return c, true
	}
	switch {
	case cmp < 0:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("the deployed poller is OLDER than this CLI (poller v%s, CLI v%s)", deployed, strings.TrimPrefix(st.CLIVersion, "v"))
		c.Detail = []string{"the hosted poller runs its own copy of lagotto's code; a CLI upgrade does not update it"}
		c.Fix = []string{fmt.Sprintf("lagotto deploy --version %s", strings.TrimPrefix(st.CLIVersion, "v"))}
	case cmp > 0:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("the deployed poller is NEWER than this CLI (poller v%s, CLI v%s)", deployed, strings.TrimPrefix(st.CLIVersion, "v"))
		c.Detail = []string{"upgrade this CLI rather than deploying it backwards — and do not run 'lagotto setup' from this binary, which could revert the newer poller's permissions"}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("the deployed poller matches this CLI (v%s)", deployed)
	}
	return c, true
}

func evalTables(st State) Check {
	c := Check{Name: CheckTables}
	var missing, unreadable []string
	for _, name := range st.TableOrder {
		if err, bad := st.TableErrs[name]; bad {
			unreadable = append(unreadable, fmt.Sprintf("%s (%v)", name, err))
			continue
		}
		if !st.Tables[name] {
			missing = append(missing, name)
		}
	}
	switch {
	case len(missing) > 0:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("%d of %d CLI-owned DynamoDB table(s) missing: %s", len(missing), len(st.TableOrder), strings.Join(missing, ", "))
		c.Fix = []string{"lagotto setup"}
	case len(unreadable) > 0:
		c.Status = StatusWarn
		c.Summary = "could not check table(s): " + strings.Join(unreadable, "; ")
	case len(st.TableOrder) == 0:
		c.Status = StatusWarn
		c.Summary = "no table names were supplied to check"
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("all %d CLI-owned DynamoDB tables exist (%s)", len(st.TableOrder), strings.Join(st.TableOrder, ", "))
	}
	if len(unreadable) > 0 && c.Status == StatusFail {
		c.Detail = append(c.Detail, "also could not check: "+strings.Join(unreadable, "; "))
	}
	return c
}

func evalRoles(st State) Check {
	c := Check{Name: CheckIAMRoles}
	want := []string{runtimeiam.RoleName, runtimeiam.SchedulerInvokeRoleName}
	var missing, unreadable []string
	for _, name := range want {
		if err, bad := st.RoleErrs[name]; bad {
			unreadable = append(unreadable, fmt.Sprintf("%s (%v)", name, err))
			continue
		}
		if !st.Roles[name] {
			missing = append(missing, name)
		}
	}
	switch {
	case len(missing) > 0:
		c.Status = StatusFail
		c.Summary = "CLI-owned IAM role(s) missing: " + strings.Join(missing, ", ")
		c.Detail = []string{"both roles are created by the CLI, not by the stack; the Scheduler invoke role is also what per-launch scheduled launches use"}
		c.Fix = []string{"lagotto setup   # creates both roles in any one region; they are account-global (#229)"}
	case len(unreadable) > 0:
		c.Status = StatusWarn
		c.Summary = "could not check IAM role(s): " + strings.Join(unreadable, "; ")
	default:
		c.Status = StatusPass
		c.Summary = "both CLI-owned IAM roles exist (" + strings.Join(want, ", ") + ")"
	}
	return c
}

// evalInvokePolicy checks that the Scheduler invoke role's policy actually lets
// Scheduler invoke THIS region's poller (#218), evaluated locally against the
// function ARN — no call to IAM's policy simulator.
//
// The role is IAM-global and shared by every region's poller. Before v0.65.1,
// deploy wrote it with only the deploying region's function, so the iam-roles
// check passed while every scheduled run in every other region failed with a
// Scheduler target error, and the poller there was never invoked:
//
//   - this region's function not allowed → FAIL (the #218 case);
//   - allowed here but only here → WARN: correct in this region, broken in any
//     other region this account runs a poller in;
//   - allowed in every region → PASS.
//
// ok is false when the role itself is absent (iam-roles reports that) or the
// policy was not read at all.
func evalInvokePolicy(st State) (Check, bool) {
	if errors.Is(st.InvokePolicyErr, runtimeiam.ErrInvokeRoleNotFound) ||
		(st.InvokePolicyErr == nil && st.InvokePolicyDoc == "") { // not observed (no IAM client)
		return Check{}, false
	}
	c := Check{Name: CheckInvokePolicy}
	fnARN := deploy.PollerFunctionARN(st.Region, st.AccountID)
	redeploy := fmt.Sprintf("lagotto deploy --version %s   # in any one region; it rewrites the shared policy for all of them", deployVersionHint(st.CLIVersion))
	switch {
	case errors.Is(st.InvokePolicyErr, runtimeiam.ErrInvokePolicyNotFound):
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("role %s carries no %s policy — EventBridge Scheduler cannot invoke the poller, so every scheduled run fails",
			runtimeiam.SchedulerInvokeRoleName, runtimeiam.SchedulerInvokePolicyName)
		c.Fix = []string{redeploy}
		return c, true
	case st.InvokePolicyErr != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not read %s on %s: %v", runtimeiam.SchedulerInvokePolicyName, runtimeiam.SchedulerInvokeRoleName, st.InvokePolicyErr)
		c.Detail = []string{"doctor could not tell whether Scheduler may invoke the poller (iam:GetRolePolicy is needed)"}
		return c, true
	}
	cov, err := runtimeiam.EvaluateInvokePolicy(st.InvokePolicyDoc, fnARN)
	if err != nil {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not evaluate %s on %s: %v", runtimeiam.SchedulerInvokePolicyName, runtimeiam.SchedulerInvokeRoleName, err)
		return c, true
	}
	switch {
	case !cov.ThisRegion:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("%s does not allow invoking this region's poller %s — every scheduled run here fails and the poller is never invoked",
			runtimeiam.SchedulerInvokeRoleName, fnARN)
		c.Detail = []string{
			"the role is IAM-global and shared by every region's poller schedule and every per-launch schedule",
			"a 'lagotto deploy' in another region by lagotto older than v0.65.1 scoped it to that region alone (lagotto#218)",
			"nothing reports this: the schedule stays ENABLED, watches look armed, and Scheduler logs only a target error",
		}
		c.Fix = []string{redeploy}
	case !cov.AllRegions:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("%s allows invoking the poller in this region only", runtimeiam.SchedulerInvokeRoleName)
		c.Detail = []string{
			"the role is shared by every region's poller; a poller in any OTHER region of this account is not being invoked (lagotto#218)",
			"written by a 'lagotto deploy' older than v0.65.1",
		}
		c.Fix = []string{redeploy}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("%s allows Scheduler to invoke the poller in every region, including this one", runtimeiam.SchedulerInvokeRoleName)
	}
	return c, true
}

// evalSchedulerErrors surfaces EventBridge Scheduler target errors (#218): the
// one place a schedule that cannot invoke its target shows up at all. Best
// effort by design — doctor runs on the user's credentials, which may lack
// cloudwatch:GetMetricStatistics — so a read failure is a WARN that says so, and
// a non-zero count is a WARN too: the metric is per schedule GROUP (EventBridge
// Scheduler publishes nothing per schedule), so it may be another schedule's.
// invoke-policy is the check that FAILs when the cause is lagotto's.
//
// ok is false when no metrics client was supplied, or there is no poller
// schedule to talk about.
func evalSchedulerErrors(st State) (Check, bool) {
	se := st.SchedulerErrors
	if !se.Checked || st.ScheduleErr != nil || !st.Schedule.Exists {
		return Check{}, false
	}
	c := Check{Name: CheckSchedulerErrs}
	window := fmt.Sprintf("%dh", int(SchedulerErrorsWindow.Hours()))
	switch {
	case se.Err != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not read Scheduler target errors (best effort; needs cloudwatch:GetMetricStatistics on your credentials): %v", se.Err)
	case se.Count > 0:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("EventBridge Scheduler reported %.0f target error(s) in schedule group %q in the last %s",
			se.Count, st.scheduleGroup(), window)
		c.Detail = []string{
			"a target error means a schedule fired and could not invoke its target — for the poller, that run never happened",
			fmt.Sprintf("the metric (%s %s) is per schedule group, not per schedule: it includes per-launch lagotto-launch-* schedules and any other schedule in %q",
				schedulerMetricsNamespace, schedulerTargetErrors, st.scheduleGroup()),
			"if invoke-policy above FAILs, that is the cause",
		}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("no Scheduler target errors in schedule group %q in the last %s", st.scheduleGroup(), window)
	}
	return c, true
}

// deployVersionHint is the --version to suggest in a deploy fix line.
func deployVersionHint(cliVersion string) string {
	v := strings.TrimPrefix(cliVersion, "v")
	if v == "" || v == "dev" {
		return "<release>"
	}
	return v
}

func evalPollerLambda(st State) Check {
	c := Check{Name: CheckPollerLambda}
	switch {
	case st.PollerErr != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not check the poller Lambda: %v", st.PollerErr)
	case !st.Poller.Exists:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("the poller Lambda %s is not deployed — no watch is serviced server-side", deploy.PollerFunctionName)
		c.Fix = []string{"lagotto deploy --version <release>"}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("the poller Lambda %s is deployed", deploy.PollerFunctionName)
		if st.Poller.RoleARN != "" {
			c.Detail = []string{"execution role: " + st.Poller.RoleARN}
		}
	}
	return c
}

func evalAlertsTopic(st State) Check {
	c := Check{Name: CheckAlertsTopic}
	switch {
	case st.TopicErr != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not check the SNS alerts topic: %v", st.TopicErr)
	case !st.TopicPresent:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("the SNS alerts topic %s does not exist — a matching watch cannot notify anyone", deploy.AlertsTopicName)
		c.Fix = []string{"lagotto deploy --version <release>"}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("the SNS alerts topic %s exists", deploy.AlertsTopicName)
	}
	return c
}

func evalSchedule(st State) Check {
	c := Check{Name: CheckSchedule}
	switch {
	case st.ScheduleErr != nil:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("could not check the EventBridge schedule: %v", st.ScheduleErr)
	case !st.Schedule.Exists:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("the EventBridge schedule %s does not exist — nothing ever invokes the poller", deploy.PollerScheduleName)
		c.Fix = []string{"lagotto deploy --version <release>"}
	case st.Schedule.Duplicate:
		// #324: a move into lagotto's group whose delete of the old copy failed.
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("the EventBridge schedule %s is in both schedule group %s and %s, so the poller runs twice per tick",
			deploy.PollerScheduleName, deploy.ScheduleGroupName, schedgroup.Default)
		c.Fix = []string{"lagotto deploy --version <release>   # deletes the copy in the default group"}
	default:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("the EventBridge schedule %s exists (%s, %s)", deploy.PollerScheduleName, st.Schedule.State, st.Schedule.Expression)
		if g := st.scheduleGroup(); g != deploy.ScheduleGroupName {
			// Deployed before #324, or held there by deploy (a legacy stack, or
			// IAM policies that predate the group).
			c.Detail = []string{fmt.Sprintf("in schedule group %s, which cannot be tagged; 'lagotto setup' then 'lagotto deploy' move it into lagotto's tagged group %s",
				g, deploy.ScheduleGroupName)}
		}
	}
	return c
}

// scheduleGroup is the poller schedule's group, the default one when unknown.
func (st State) scheduleGroup() string {
	if st.Schedule.Group != "" {
		return st.Schedule.Group
	}
	return schedgroup.Default
}

// evalScheduleState is the silent-death check.
//
// The schedule's state and cadence are owned out of band: arming a watch
// (`watch`/`extend`/`update`) sets it ENABLED every 5 minutes, and an idle
// poller slows it to once an hour (#323; a poller older than that disabled it
// instead). So the invariant is "ENABLED at the normal cadence iff work is
// active", and the ways to break it are not equally serious:
//
//   - ENABLED every 5 minutes with no active watches → WARN. Harmless: the
//     poller's next run finds nothing and slows to hourly.
//   - ENABLED hourly with active watches → WARN. The poller's next run, within
//     the hour, restores 5 minutes; until then the watches are polled late.
//   - DISABLED with active watches → FAIL. This is the silent death: watches
//     exist, the user believes they're armed, and NOTHING IS POLLING THEM. No
//     error is produced anywhere, ever — the watches simply expire unserviced.
//     A poller from #323 on never disables the schedule; an older one, or a
//     re-created schedule, still can.
//   - DISABLED with no active watches → WARN (lagotto#348). Nothing is lost,
//     but no poller runs, so nothing judges the region idle or removes
//     lagotto from it: a deploy older than #348 created the schedule so, as
//     does a CloudFormation template older than #348 (stackScheduleFix), and
//     `lagotto deploy` now switches it on.
//
// ok is false when there's no schedule to reason about (evalSchedule covers that)
// or the active-watch count is unknown.
func evalScheduleState(st State) (Check, bool) {
	if st.ScheduleErr != nil || !st.Schedule.Exists {
		return Check{}, false
	}
	c := Check{Name: CheckScheduleState}
	if st.ActiveWatchesErr != nil {
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("schedule is %s, but the active-watch count could not be read: %v", st.Schedule.State, st.ActiveWatchesErr)
		return c, true
	}
	enabled := st.Schedule.Enabled()
	idleCadence := st.Schedule.Expression == pollcadence.IdleExpression
	switch {
	case enabled && st.ActiveWatches > 0 && idleCadence:
		c.Status = StatusWarn
		c.Summary = fmt.Sprintf("%d watch(es) are active but the schedule is at the idle cadence (%s)", st.ActiveWatches, pollcadence.IdleExpression)
		c.Detail = []string{
			"the poller's next run, within the hour, finds the watches and sets the schedule back to every 5 minutes; until then they are polled late",
			"a watch armed by a lagotto older than #323 does not set the schedule back itself",
		}
		c.Fix = []string{
			"lagotto extend <watch-id> --ttl <duration>   # sets the schedule back to every 5 minutes",
		}
	case enabled && st.ActiveWatches > 0:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("schedule is ENABLED and %d watch(es) are active", st.ActiveWatches)
	case enabled && idleCadence:
		c.Status = StatusPass
		c.Summary = fmt.Sprintf("schedule is ENABLED at the idle cadence (%s) and no watches are active", pollcadence.IdleExpression)
		c.Detail = []string{"an idle poller runs once an hour (about 720 invocations a month); arming a watch sets it back to every 5 minutes"}
	case enabled:
		c.Status = StatusWarn
		c.Summary = "schedule is ENABLED but no watches are active"
		c.Detail = []string{"harmless — the poller's next run finds nothing to do and slows the schedule to once an hour"}
	case st.ActiveWatches > 0:
		c.Status = StatusFail
		c.Summary = fmt.Sprintf("%d watch(es) are ACTIVE but the schedule is DISABLED — nothing is polling them", st.ActiveWatches)
		c.Detail = []string{
			"this is the silent-death case: the watches look armed in 'lagotto list', no error is reported anywhere, and they will simply expire unserviced",
			"a CloudFormation template older than lagotto#348 declares the schedule DISABLED (a stack created or updated from one leaves it so), a deploy older than lagotto#348 created it DISABLED, and a poller older than #323 disabled it when idle, so this is the state to check with an old stack, deploy or poller",
		}
		c.Fix = []string{
			"lagotto extend <watch-id> --ttl <duration>   # re-enables the schedule",
			"lagotto watch …                              # arming any watch also enables it",
		}
		if stackScheduleFix(st) != nil {
			// The watches are polled again at once. The stack's update is
			// for later: this release's template declares the schedule at
			// rate(1 hour), so updating the stack now would slow the armed
			// watches until their poller sets it back (lagotto#348).
			c.Detail = append(c.Detail, fmt.Sprintf("the schedule is CloudFormation stack %s's: once no watch is active, update the stack with this release's template, "+
				"which declares it ENABLED (lagotto#348); not before, since the template's rate(1 hour) would slow the armed watches until their poller sets it back to every 5 minutes",
				st.LegacyStackName))
		} else {
			c.Fix = append(c.Fix, "lagotto deploy --region <region>             # a deploy switches it on too (lagotto#348)")
		}
	default:
		c.Status = StatusWarn
		c.Summary = "schedule is DISABLED and no watches are active, so no poller runs here and nothing judges the region idle or removes lagotto from it"
		c.Detail = []string{
			"a deploy older than lagotto#348 created the schedule DISABLED and only a watch enabled it; a poller older than #323 disabled it when idle; a CloudFormation template older than lagotto#348 declares it DISABLED",
			"a deploy now switches it on, at the idle cadence once its first run finds nothing to poll (about 720 invocations a month), so the region has its idle backstop; this release's CloudFormation template declares it ENABLED, hourly",
		}
		c.Fix = []string{
			"lagotto deploy --region <region>             # switches the schedule on (lagotto#348)",
			"lagotto deploy --teardown --region <region>  # or remove the poller from this region",
		}
		if fix := stackScheduleFix(st); fix != nil {
			c.Fix = fix
		}
	}
	return c, true
}

// stackScheduleFix is the stack's fix for a DISABLED schedule where doctor
// found the CloudFormation stack (lagotto#348): update the stack with this
// release's template, which declares the schedule ENABLED, or delete the
// stack. It is the whole fix with no active watches. With active watches the
// watch commands, which re-enable the schedule at once, are the fix, and
// the stack's update waits until no watch is active (the template's rate(1
// hour) would slow them). A deploy and a deploy --teardown are not offered:
// they would change or delete the stack's resources outside CloudFormation,
// and lagotto removes nothing in a stack's region (`deploy --teardown` and
// `teardown` refuse it).
//
// Nil when no stack was found (or none looked for), and when the schedule
// is not in the default group, the one the template declares it in: a
// schedule in lagotto's group is deploy's (a deploy older than lagotto#348
// that adopted the stack's resources moved it there), and a deploy is its
// fix. The Detail names the template for a stack of another name.
func stackScheduleFix(st State) []string {
	if st.LegacyStackName == "" || st.LegacyStackErr != nil || !st.LegacyStack || st.scheduleGroup() != schedgroup.Default {
		return nil
	}
	return []string{
		fmt.Sprintf("aws cloudformation deploy --stack-name %s --template-file lagotto-stack.yaml …   # this release's template declares the schedule ENABLED (lagotto#348)", st.LegacyStackName),
		fmt.Sprintf("aws cloudformation delete-stack --stack-name %s --region %s   # or remove the region: check 'aws cloudformation list-stack-resources --stack-name %s --region %s' first, then run 'lagotto teardown'",
			st.LegacyStackName, st.Region, st.LegacyStackName, st.Region),
	}
}

// evalLegacyStack reports a leftover CloudFormation stack, reusing pkg/deploy's
// #154 warning text rather than inventing a second wording for it.
//
// ok is false when there is nothing to say — no stack, or no stack name to look
// for. A detection FAILURE is also silent here by design: it's advisory, exactly
// as in `lagotto deploy`, and it must not be what a user reads instead of the
// checks they came for.
func evalLegacyStack(st State) (Check, bool) {
	if st.LegacyStackName == "" || st.LegacyStackErr != nil || !st.LegacyStack {
		return Check{}, false
	}
	c := Check{
		Name:    CheckLegacyStack,
		Status:  StatusWarn,
		Summary: fmt.Sprintf("a legacy CloudFormation stack %q still exists (%s)", st.LegacyStackName, st.LegacyStackStatus),
		Detail: append(strings.Split(
			deploy.LegacyStackAdoptionWarning(st.LegacyStackName, st.AccountID, st.Region), "\n"),
			stackRemovalDetail(st.LegacyStackName)...),
		Fix: []string{"lagotto deploy --migrate-from-cloudformation"},
	}
	return c, true
}

// stackRemovalDetail says how a region a CloudFormation stack deployed is
// removed (lagotto#348): lagotto removes nothing in it, so its poller reports
// the region's idle verdict but never removes it.
func stackRemovalDetail(stack string) []string {
	return []string{
		"lagotto removes nothing in a region a CloudFormation stack deployed: while the stack is there, this",
		"region's poller reports its idle verdict but never removes the region, the last mile counts its",
		"poller as deployed, and 'lagotto deploy --teardown' and 'lagotto teardown' refuse the region.",
		"To remove the region, delete the stack, after checking what else it owns:",
		"    aws cloudformation list-stack-resources --stack-name " + stack,
		"and then run 'lagotto teardown'.",
	}
}

// --- version comparison -----------------------------------------------------

// compareVersions compares two dotted release versions, returning -1/0/1 and
// whether the comparison was possible at all. ok is false for "dev", an empty
// string, or anything whose first component isn't a number — in which case the
// caller must say "unknown" rather than pick a side.
//
// Deliberately local and tiny: the only versions involved are lagotto release
// tags (X.Y.Z, optionally v-prefixed, optionally with a pre-release suffix), and
// libs' equivalent helper is unexported.
func compareVersions(a, b string) (int, bool) {
	av, aok := parseVersion(a)
	bv, bok := parseVersion(b)
	if !aok || !bok {
		return 0, false
	}
	for i := 0; i < 3; i++ {
		if av[i] != bv[i] {
			if av[i] < bv[i] {
				return -1, true
			}
			return 1, true
		}
	}
	return 0, true
}

// CompareVersions is compareVersions, exported so the CLI can hold the deployed
// poller to a feature's minimum release by the same rules as the poller-version
// check (#239: until-landed reminders, watcher.MinReminderPollerVersion).
func CompareVersions(a, b string) (int, bool) {
	return compareVersions(a, b)
}

func parseVersion(v string) ([3]int, bool) {
	var out [3]int
	v = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v), "v"))
	if v == "" || v == "dev" {
		return out, false
	}
	parts := strings.SplitN(v, ".", 3)
	for i := 0; i < len(parts) && i < 3; i++ {
		// Drop any pre-release/build suffix on the last component ("1-rc1" → "1").
		num := strings.SplitN(strings.SplitN(parts[i], "-", 2)[0], "+", 2)[0]
		n, err := strconv.Atoi(num)
		if err != nil {
			return [3]int{}, false
		}
		out[i] = n
	}
	return out, true
}

// displayVersion renders a CLI version for prose, making a dev build explicit
// rather than printing a bare "dev" that reads like a version number.
func displayVersion(v string) string {
	if v == "" || v == "dev" {
		return "dev build"
	}
	return "v" + strings.TrimPrefix(v, "v")
}
