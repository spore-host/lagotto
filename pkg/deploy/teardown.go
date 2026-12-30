package deploy

// `lagotto deploy --teardown`: the poller's resources in one region, each
// deleted only when its tags say it is lagotto's (lagotto#412).

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/spore-host/libs/tags/schedulertags"

	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

// TeardownResult is what Teardown did in a region.
type TeardownResult struct {
	// Deleted describes each resource Teardown removed, in the order it
	// removed them.
	Deleted []string
	// Left is each resource Teardown found and left in place, and why. One
	// whose tags could not be read, or whose delete failed, is in the error
	// Teardown returns instead.
	Left []TeardownLeft
}

// TeardownLeft is a resource Teardown found and did not delete.
type TeardownLeft struct {
	// What names it as Deleted would ("function lagotto-capacity-poller").
	What string
	// Why is the reason, ending with how to remove it where lagotto will not.
	Why string
}

// Teardown deletes the poller's resources in region, in the order
// schedule → function → log group → topic → schedule group, each only when
// its tags say it is lagotto's (managedtags.IsLagottos: tagged
// spore-host:managed-by=lagotto, and not spore-host:role=service), and
// reports each one it removed and each one it left (lagotto#412). Until
// lagotto#412 it deleted each by its fixed name, so in an account where
// spore.host's own service, or anyone else, had a resource of one of those
// names, it deleted that.
//
//   - A schedule takes no tags, so the poller schedule carries its schedule
//     group's (#324): the one in lagotto's group goes when the group is
//     lagotto's. The one in the default group, which carries none of
//     lagotto's tags, is left: it was made before #324 and has only
//     lagotto's name, and `lagotto deploy` moves it into lagotto's group.
//   - The function (read with lambda:ListTags), the topic and the log group
//     are judged by their own tags. A log group with no tags at all also goes
//     when this teardown deletes lagotto's function: Lambda's log delivery
//     recreates a deleted group untagged (lagotto#326), and the poller's own
//     teardown allows the same.
//   - The schedule group goes when it is lagotto's and nothing is left in it.
//
// What a resource left in place depends on is left too, as in every
// teardown planned from the footprint: a poller schedule left keeps the
// function it invokes, and a function left keeps its log group and topic.
// The order matters for the same reason: the schedule goes first so nothing
// fires into a half-deleted poller, and the log group after the function,
// which Lambda would otherwise recreate it for (#305).
//
// A resource whose tags cannot be read, or whose existence check or delete
// fails, is left in place (fail closed), and Teardown goes on with the
// rest; the error, returned once everything else was tried, names each one.
// A resource that is not there is skipped, so Teardown is idempotent:
// running it twice, or after a partial failure, reports fewer deletions.
//
// Deliberately NOT deleted (each is stated in the CLI's confirmation prompt):
//
//   - The three DynamoDB tables. They hold watches and match history; `lagotto
//     teardown` owns those.
//   - Both IAM roles. runtimeiam owns them since #146 and the Scheduler invoke
//     role is shared with the #49 per-launch schedules, so deleting it here would
//     break a pending `lagotto launch --at`.
//   - The artifact bucket. DeleteArtifactBucket (bucket.go, #264) is its
//     deleter, called separately by `deploy --teardown` after this, and only
//     for a lagotto-managed default bucket.
//   - Per-launch lagotto-launch-sl-* schedules. Each belongs to a scheduled
//     launch recorded in the retained scheduled-launches table, and a
//     redeployed poller fires them again; deleting them here would strand
//     those records as "pending" forever. `lagotto teardown` deletes the
//     schedules together with the table (DeleteLaunchSchedules, #260).
func (d *Deployer) Teardown(ctx context.Context, region, accountID string) (TeardownResult, error) {
	if region == "" || accountID == "" {
		return TeardownResult{}, fmt.Errorf("teardown: region and accountID are required (the topic ARN is derived from them)")
	}
	t := &regionTeardown{d: d, region: region, accountID: accountID}
	scheduleKept := t.schedules(ctx)
	fnKept, fnDeleted := t.function(ctx, scheduleKept)
	t.logGroup(ctx, fnKept, fnDeleted)
	t.topic(ctx, fnKept)
	t.scheduleGroup(ctx)
	return t.res, errors.Join(t.errs...)
}

// regionTeardown is one Teardown's state.
type regionTeardown struct {
	d                 *Deployer
	region, accountID string
	res               TeardownResult
	errs              []error
}

func (t *regionTeardown) deleted(what string) { t.res.Deleted = append(t.res.Deleted, what) }

func (t *regionTeardown) left(what, why string) {
	t.res.Left = append(t.res.Left, TeardownLeft{What: what, Why: why})
}

// fail records what as left in place for err.
func (t *regionTeardown) fail(what string, err error) {
	t.errs = append(t.errs, fmt.Errorf("left %s in place: %w", what, err))
}

// tagsUnread is the error for a resource whose tags could not be read.
func tagsUnread(action string, err error) error {
	return fmt.Errorf("could not read its tags (%s) to tell whether it is lagotto's: %w", action, err)
}

// pollerScheduleWhat names the poller schedule in group as Teardown reports it.
func pollerScheduleWhat(group string) string {
	what := "schedule " + PollerScheduleName
	if group != schedgroup.Name {
		what += " (schedule group " + group + ")"
	}
	return what
}

// schedules deletes the poller schedule from each group it is lagotto's in
// and returns the one it left in place, "" when none: a schedule left, or
// one whose existence or group could not be read, may still invoke the
// function.
func (t *regionTeardown) schedules(ctx context.Context) string {
	kept := ""
	keep := func(what string) {
		if kept == "" {
			kept = what
		}
	}
	for _, group := range schedgroup.Groups {
		what := pollerScheduleWhat(group)
		exists, err := t.d.pollerScheduleExists(ctx, group)
		switch {
		case err != nil:
			t.fail(what, err)
			keep(what)
			continue
		case !exists:
			continue
		}
		deleteCmd := fmt.Sprintf("aws scheduler delete-schedule --group-name %s --name %s --region %s", group, PollerScheduleName, t.region)
		if group == schedgroup.Default {
			t.left(what, fmt.Sprintf("a schedule takes no tags and carries its schedule group's, and the %s group carries none of lagotto's, "+
				"so only its name is lagotto's (lagotto#329; it was made before lagotto#324). 'lagotto deploy --region %s' moves it into "+
				"lagotto's tagged schedule group %s (run 'lagotto setup' first if deploy says the IAM policies predate the group); "+
				"then run the teardown again. Or delete it yourself if it is yours: %s",
				group, t.region, schedgroup.Name, deleteCmd))
			keep(what)
			continue
		}
		have, err := t.d.scheduleGroupTagsIfAny(ctx, t.region, t.accountID)
		switch {
		case err != nil:
			t.fail(what, fmt.Errorf("could not read the tags of its schedule group %s (scheduler:ListTagsForResource), which a schedule carries, "+
				"to tell whether it is lagotto's: %w", group, err))
			keep(what)
			continue
		case have == nil:
			t.fail(what, fmt.Errorf("its schedule group %s, whose tags a schedule carries, was not found when its tags were read", group))
			keep(what)
			continue
		case !managedtags.IsLagottos(have):
			t.left(what, fmt.Sprintf("a schedule takes no tags and carries its schedule group's, and of its group %s, %s. "+
				"Delete it yourself if it is yours: %s", group, managedtags.NotLagottos(have), deleteCmd))
			keep(what)
			continue
		}
		if err := t.d.deletePollerSchedule(ctx, group); err != nil {
			t.fail(what, err)
			keep(what)
			continue
		}
		t.deleted(what)
	}
	return kept
}

// function deletes the poller function when it is lagotto's and no poller
// schedule was left to invoke it (scheduleKept). kept: it is still there
// (or may be); deleted: this teardown deleted it.
func (t *regionTeardown) function(ctx context.Context, scheduleKept string) (kept, deleted bool) {
	what := "function " + PollerFunctionName
	present, have, err := t.d.pollerFunctionTags(ctx, t.region, t.accountID)
	switch {
	case err != nil:
		t.fail(what, err)
		return true, false
	case !present:
		return false, false
	case !managedtags.IsLagottos(have):
		t.left(what, fmt.Sprintf("%s. Delete it yourself if it is yours: aws lambda delete-function --function-name %s --region %s",
			managedtags.NotLagottos(have), PollerFunctionName, t.region))
		return true, false
	case scheduleKept != "":
		t.left(what, fmt.Sprintf("the %s, which this teardown did not delete, invokes it, and deleting the function would leave "+
			"that schedule firing into nothing; it goes with a teardown once that schedule is gone", scheduleKept))
		return true, false
	}
	if err := t.d.deletePollerFunction(ctx); err != nil {
		t.fail(what, err)
		return true, false
	}
	t.deleted(what)
	return false, true
}

// logGroup deletes the poller's log group when it is lagotto's, or carries
// no tags at all and this teardown deleted lagotto's function, and the
// function is not still there to write to it (fnKept).
func (t *regionTeardown) logGroup(ctx context.Context, fnKept, fnDeleted bool) {
	what := "log group " + PollerLogGroupName
	have, err := t.d.logGroupTagsIfAny(ctx, t.region, t.accountID)
	switch {
	case err != nil:
		t.fail(what, tagsUnread("logs:ListTagsForResource", err))
		return
	case have == nil:
		return
	case fnKept:
		t.left(what, "the function "+PollerFunctionName+", which this teardown did not delete, writes to it, and Lambda recreates it while the function is there")
		return
	case managedtags.IsLagottos(have):
	case len(have) == 0 && fnDeleted:
		// The log group of lagotto's function, deleted above: Lambda's log
		// delivery recreates a deleted one untagged (lagotto#326).
	default:
		why := managedtags.NotLagottos(have)
		if len(have) == 0 {
			why += "; it has no tags at all, as Lambda leaves a function's log group it recreates, so it may be a lagotto poller's " +
				"recreated after an earlier teardown"
		}
		t.left(what, fmt.Sprintf("%s. Delete it yourself if it is yours: aws logs delete-log-group --log-group-name %s --region %s",
			why, PollerLogGroupName, t.region))
		return
	}
	gone, err := t.d.deletePollerLogGroup(ctx, t.region)
	switch {
	case err != nil:
		t.fail(what, err)
	case gone:
		t.deleted(what)
	}
}

// topic deletes the alerts topic when it is lagotto's and the function that
// publishes to it is not still there (fnKept).
func (t *regionTeardown) topic(ctx context.Context, fnKept bool) {
	what := "SNS topic " + AlertsTopicName
	exists, err := t.d.alertsTopicExists(ctx, t.region, t.accountID)
	switch {
	case err != nil:
		t.fail(what, err)
		return
	case !exists:
		return
	}
	have, err := t.d.topicTagsIfAny(ctx, t.region, t.accountID)
	switch {
	case err != nil:
		t.fail(what, tagsUnread("sns:ListTagsForResource", err))
		return
	case have == nil:
		return
	case !managedtags.IsLagottos(have):
		t.left(what, fmt.Sprintf("%s. Delete it yourself if it is yours: aws sns delete-topic --topic-arn %s --region %s",
			managedtags.NotLagottos(have), t.d.arn("sns", t.region, t.accountID, AlertsTopicName), t.region))
		return
	case fnKept:
		t.left(what, "the function "+PollerFunctionName+", which this teardown did not delete, publishes to it")
		return
	}
	if err := t.d.deleteAlertsTopic(ctx, t.region, t.accountID); err != nil {
		t.fail(what, err)
		return
	}
	t.deleted(what)
}

// scheduleGroup deletes lagotto's schedule group when it is lagotto's and
// no schedule is left in it. A group that still holds one (a pending
// per-launch schedule, which this teardown retains) is kept without a word,
// as before.
func (t *regionTeardown) scheduleGroup(ctx context.Context) {
	what := "schedule group " + ScheduleGroupName
	have, err := t.d.scheduleGroupTagsIfAny(ctx, t.region, t.accountID)
	switch {
	case err != nil:
		t.fail(what, tagsUnread("scheduler:ListTagsForResource", err))
		return
	case have == nil:
		return
	case !managedtags.IsLagottos(have):
		t.left(what, fmt.Sprintf("%s. Delete it yourself if it is yours, once nothing is left in it (deleting a group deletes its schedules): "+
			"aws scheduler delete-schedule-group --name %s --region %s", managedtags.NotLagottos(have), ScheduleGroupName, t.region))
		return
	}
	gone, err := t.d.deleteScheduleGroupIfEmpty(ctx)
	switch {
	case err != nil:
		t.fail(what, err)
	case gone:
		t.deleted(what)
	}
}

// pollerFunctionTags reports whether the poller function is there, and its
// tags, read with lambda:ListTags. A function that is not there is
// (false, nil, nil); one whose tags cannot be read is (true, nil, err).
func (d *Deployer) pollerFunctionTags(ctx context.Context, region, accountID string) (bool, map[string]string, error) {
	var notFound *lambdatypes.ResourceNotFoundException
	out, err := d.lambda.GetFunction(ctx, &lambda.GetFunctionInput{FunctionName: aws.String(PollerFunctionName)})
	if err != nil {
		if errors.As(err, &notFound) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("check whether function %s exists: %w", PollerFunctionName, err)
	}
	arn := d.arn("lambda", region, accountID, "function:"+PollerFunctionName)
	if out != nil && out.Configuration != nil && aws.ToString(out.Configuration.FunctionArn) != "" {
		arn = aws.ToString(out.Configuration.FunctionArn)
	}
	lt, err := d.lambda.ListTags(ctx, &lambda.ListTagsInput{Resource: aws.String(arn)})
	if err != nil {
		if errors.As(err, &notFound) {
			return false, nil, nil
		}
		return true, nil, tagsUnread("lambda:ListTags", err)
	}
	have := map[string]string{}
	for k, v := range lt.Tags {
		have[k] = v
	}
	return true, have, nil
}

// scheduleGroupTagsIfAny is the tags of lagotto's schedule group in region,
// nil when there is no such group.
func (d *Deployer) scheduleGroupTagsIfAny(ctx context.Context, region, accountID string) (map[string]string, error) {
	out, err := d.sched.ListTagsForResource(ctx, &scheduler.ListTagsForResourceInput{
		ResourceArn: aws.String(d.arn("scheduler", region, accountID, "schedule-group/"+schedgroup.Name)),
	})
	if err != nil {
		if schedgroup.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	have := schedulertags.ToMap(out.Tags)
	if have == nil {
		have = map[string]string{}
	}
	return have, nil
}
