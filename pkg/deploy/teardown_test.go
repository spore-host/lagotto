package deploy

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"

	"github.com/spore-host/lagotto/pkg/managedtags"
)

// lagotto#412: `deploy --teardown` deletes the poller's resources only when
// their tags say they are lagotto's, never by their fixed names alone.

// lagottoTags are the tags lagotto puts on the poller's resources.
func lagottoTags() map[string]string {
	return managedtags.Infrastructure("us-east-1", "AIDAX", managedtags.ComponentPoller, time.Unix(0, 0))
}

func with(t map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range t {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

// pollerFakes are the fakes of a deployed poller, every resource of it
// tagged lagotto's, its schedule in lagotto's group.
type pollerFakes struct {
	l  *fakeLambda
	sn *fakeSNS
	sc *fakeScheduler
	lg *fakeLogs
}

func ownedPoller(log *callLog) (*Deployer, pollerFakes) {
	f := pollerFakes{
		l: &fakeLambda{log: log, tags: lagottoTags(), getOut: &lambda.GetFunctionOutput{
			Configuration: &lambdatypes.FunctionConfiguration{
				FunctionArn: aws.String(PollerFunctionARN("us-east-1", "123456789012")),
				State:       lambdatypes.StateActive,
			},
		}},
		sn: &fakeSNS{log: log, arn: AlertsTopicARN("us-east-1", "123456789012"), tags: lagottoTags()},
		sc: &fakeScheduler{log: log, groupExists: true, groupTags: lagottoTags(), schedules: map[string]*scheduler.GetScheduleOutput{
			"lagotto": {Name: aws.String(PollerScheduleName)},
		}},
		lg: &fakeLogs{log: log, exists: true, tags: with(lagottoTags(), ManagedTagKey, ManagedTagValue)},
	}
	d, _ := testDeployer(f.l, f.sn, f.sc)
	d.logs = f.lg
	return d, f
}

// left is res.Left by What.
func leftByWhat(res TeardownResult) map[string]string {
	out := map[string]string{}
	for _, l := range res.Left {
		out[l.What] = l.Why
	}
	return out
}

const (
	whatSchedule        = "schedule " + PollerScheduleName
	whatDefaultSchedule = "schedule " + PollerScheduleName + " (schedule group default)"
	whatFunction        = "function " + PollerFunctionName
	whatLogGroup        = "log group " + PollerLogGroupName
	whatTopic           = "SNS topic " + AlertsTopicName
	whatGroup           = "schedule group " + ScheduleGroupName
)

// TestTeardown_LeavesWhatIsNotLagottos: each resource that is not tagged
// spore-host:managed-by=lagotto (name only, or only the legacy
// lagotto:managed), or is tagged spore-host:role=service, or another tool's,
// is left in place with the reason and how to delete it, and is never
// deleted. What it depends on is left too: a schedule left keeps the
// function it invokes, and a function left keeps its log group and topic.
// The rest still goes.
func TestTeardown_LeavesWhatIsNotLagottos(t *testing.T) {
	service := with(lagottoTags(), "spore-host:role", "service")
	for _, c := range []struct {
		name    string
		set     func(f pollerFakes)
		deleted []string
		left    map[string]string // what -> part of why
	}{
		{"everything only by name", func(f pollerFakes) {
			f.l.tags, f.sn.tags, f.lg.tags, f.sc.groupTags = map[string]string{}, nil, map[string]string{ManagedTagKey: ManagedTagValue}, nil
		}, nil, map[string]string{
			whatSchedule: "of its group lagotto, it is not tagged spore-host:managed-by=lagotto", whatFunction: "not tagged spore-host:managed-by=lagotto",
			whatLogGroup: "the function lagotto-capacity-poller, which this teardown did not delete, writes to it",
			whatTopic:    "not tagged spore-host:managed-by=lagotto", whatGroup: "not tagged spore-host:managed-by=lagotto",
		}},
		{"the function is the service's", func(f pollerFakes) { f.l.tags = service },
			[]string{whatSchedule, whatGroup}, map[string]string{
				whatFunction: "spore-host:role=service", whatLogGroup: "which this teardown did not delete, writes to it",
				whatTopic: "which this teardown did not delete, publishes to it",
			}},
		{"the topic is the service's", func(f pollerFakes) { f.sn.tags = service },
			[]string{whatSchedule, whatFunction, whatLogGroup, whatGroup}, map[string]string{whatTopic: "spore-host:role=service"}},
		{"the log group is the service's", func(f pollerFakes) { f.lg.tags = service },
			[]string{whatSchedule, whatFunction, whatTopic, whatGroup}, map[string]string{whatLogGroup: "spore-host:role=service"}},
		{"the schedule group is the service's", func(f pollerFakes) { f.sc.groupTags = service },
			nil, map[string]string{
				whatSchedule: "spore-host:role=service", whatFunction: "which this teardown did not delete, invokes it",
				whatLogGroup: "writes to it", whatTopic: "publishes to it", whatGroup: "spore-host:role=service",
			}},
		{"the topic is another tool's", func(f pollerFakes) { f.sn.tags = map[string]string{"spore-host:managed-by": "spawn"} },
			[]string{whatSchedule, whatFunction, whatLogGroup, whatGroup}, map[string]string{whatTopic: "names spawn, not lagotto"}},
		{"the schedule is in the default group", func(f pollerFakes) {
			f.sc.schedules = map[string]*scheduler.GetScheduleOutput{"default": {Name: aws.String(PollerScheduleName)}}
		}, []string{whatGroup}, map[string]string{
			whatDefaultSchedule: "the default group carries none of lagotto's", whatFunction: "(schedule group default), which this teardown did not delete, invokes it",
			whatLogGroup: "writes to it", whatTopic: "publishes to it",
		}},
		{"an interrupted #324 move", func(f pollerFakes) {
			f.sc.schedules["default"] = &scheduler.GetScheduleOutput{Name: aws.String(PollerScheduleName)}
		}, []string{whatSchedule, whatGroup}, map[string]string{
			whatDefaultSchedule: "'lagotto deploy --region us-east-1' moves it", whatFunction: "invokes it",
			whatLogGroup: "writes to it", whatTopic: "publishes to it",
		}},
	} {
		log := &callLog{}
		d, f := ownedPoller(log)
		c.set(f)
		res, err := d.Teardown(context.Background(), "us-east-1", "123456789012")
		if err != nil {
			t.Errorf("%s: Teardown: %v", c.name, err)
			continue
		}
		if strings.Join(res.Deleted, "|") != strings.Join(c.deleted, "|") {
			t.Errorf("%s: deleted %v, want %v", c.name, res.Deleted, c.deleted)
		}
		got := leftByWhat(res)
		if len(got) != len(c.left) {
			t.Errorf("%s: left %v, want %d left", c.name, res.Left, len(c.left))
		}
		for what, why := range c.left {
			if !strings.Contains(got[what], why) {
				t.Errorf("%s: %s left saying %q, want it to say %q", c.name, what, got[what], why)
			}
		}
		// Each resource left for its own tags says how to delete it by hand.
		for what, why := range got {
			if strings.Contains(why, "managed-by") || strings.Contains(why, "role=service") || strings.Contains(why, "none of lagotto's") {
				if !strings.Contains(why, "it yourself if it is yours") || !strings.Contains(why, ": aws ") {
					t.Errorf("%s: %s left without how to delete it: %q", c.name, what, why)
				}
			}
		}
		for _, call := range log.calls {
			for what := range c.left {
				if strings.Contains(what, "default") && call == "DeleteSchedule default" ||
					what == whatSchedule && call == "DeleteSchedule lagotto" ||
					what == whatFunction && call == "DeleteFunction" || what == whatLogGroup && call == "DeleteLogGroup" ||
					what == whatTopic && call == "DeleteTopic" || what == whatGroup && call == "DeleteScheduleGroup" {
					t.Errorf("%s: %s was left but %s was called", c.name, what, call)
				}
			}
		}
	}
}

// TestTeardown_UnreadableTagsFailClosed: a resource whose tags cannot be read
// is left in place, not deleted, and the teardown goes on with the rest and
// returns an error naming it and the read that failed. What it depends on is
// left too.
func TestTeardown_UnreadableTagsFailClosed(t *testing.T) {
	denied := errors.New("AccessDeniedException: not authorized")
	for _, c := range []struct {
		name, errWant string
		set           func(f pollerFakes)
		deleted       []string
		left          []string
	}{
		{"the function's", "left function lagotto-capacity-poller in place: could not read its tags (lambda:ListTags)",
			func(f pollerFakes) { f.l.listTagsErr = denied },
			[]string{whatSchedule, whatGroup}, []string{whatLogGroup, whatTopic}},
		{"the topic's", "left SNS topic lagotto-capacity-alerts in place: could not read its tags (sns:ListTagsForResource)",
			func(f pollerFakes) { f.sn.listTagsErr = denied },
			[]string{whatSchedule, whatFunction, whatLogGroup, whatGroup}, nil},
		{"the log group's", "left log group /aws/lambda/lagotto-capacity-poller in place: could not read its tags (logs:ListTagsForResource)",
			func(f pollerFakes) { f.lg.listTagsErr = denied },
			[]string{whatSchedule, whatFunction, whatTopic, whatGroup}, nil},
		{"the schedule group's", "left schedule lagotto-capacity-poller in place: could not read the tags of its schedule group lagotto",
			func(f pollerFakes) { f.sc.groupTagsErr = denied },
			nil, []string{whatFunction, whatLogGroup, whatTopic}},
		{"the schedule's existence", "left schedule lagotto-capacity-poller in place: check whether schedule",
			func(f pollerFakes) { f.sc.getErr = denied },
			nil, []string{whatFunction, whatLogGroup, whatTopic}},
	} {
		log := &callLog{}
		d, f := ownedPoller(log)
		c.set(f)
		res, err := d.Teardown(context.Background(), "us-east-1", "123456789012")
		if err == nil || !strings.Contains(err.Error(), c.errWant) || !errors.Is(err, denied) {
			t.Errorf("%s: err = %v, want one saying %q", c.name, err, c.errWant)
		}
		if strings.Join(res.Deleted, "|") != strings.Join(c.deleted, "|") {
			t.Errorf("%s: deleted %v, want %v", c.name, res.Deleted, c.deleted)
		}
		got := leftByWhat(res)
		for _, what := range c.left {
			if _, ok := got[what]; !ok {
				t.Errorf("%s: %s not left (left %v)", c.name, what, res.Left)
			}
		}
	}
}

// TestTeardown_UntaggedLogGroupGoesWithLagottosFunction: Lambda's log
// delivery recreates a deleted function's log group with no tags
// (lagotto#326), so one with no tags at all goes when this teardown deletes
// lagotto's function, and only then. One with tags that are not lagotto's
// does not.
func TestTeardown_UntaggedLogGroupGoesWithLagottosFunction(t *testing.T) {
	log := &callLog{}
	d, f := ownedPoller(log)
	f.lg.tags = nil
	res, err := d.Teardown(context.Background(), "us-east-1", "123456789012")
	if err != nil || !strings.Contains(strings.Join(res.Deleted, "|"), whatLogGroup) || f.lg.exists {
		t.Errorf("untagged log group of lagotto's function: deleted %v, err %v", res.Deleted, err)
	}

	d, f = ownedPoller(&callLog{})
	f.lg.tags = map[string]string{"team": "data"}
	res, err = d.Teardown(context.Background(), "us-east-1", "123456789012")
	if err != nil || !f.lg.exists || !strings.Contains(leftByWhat(res)[whatLogGroup], "not tagged spore-host:managed-by=lagotto") {
		t.Errorf("log group with someone's tags: deleted %v, left %v, err %v", res.Deleted, res.Left, err)
	}
}
