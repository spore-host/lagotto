package deploy

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/permission"
)

// probeScheduler answers as Scheduler does for a group that does not exist,
// unless answer says otherwise, and records each call's group.
type probeScheduler struct {
	schedulerAPI
	answer map[string]error
	calls  []string
	groups []string
}

func (p *probeScheduler) do(op string, group *string) error {
	p.calls, p.groups = append(p.calls, op), append(p.groups, aws.ToString(group))
	if err, ok := p.answer[op]; ok {
		return err
	}
	return &schedulertypes.ResourceNotFoundException{Message: aws.String("Schedule group not found")}
}

func (p *probeScheduler) ListSchedules(_ context.Context, in *scheduler.ListSchedulesInput, _ ...func(*scheduler.Options)) (*scheduler.ListSchedulesOutput, error) {
	return &scheduler.ListSchedulesOutput{}, p.do("ListSchedules", in.GroupName)
}

func (p *probeScheduler) DeleteScheduleGroup(_ context.Context, in *scheduler.DeleteScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleGroupOutput, error) {
	return &scheduler.DeleteScheduleGroupOutput{}, p.do("DeleteScheduleGroup", in.Name)
}

// TestCanDeleteScheduleGroup (libs#79): DeleteScheduleGroup's calls, on a
// group that cannot exist under the group's name, for lagotto's groups only.
func TestCanDeleteScheduleGroup(t *testing.T) {
	ctx := context.Background()
	p := &probeScheduler{}
	d := &Deployer{sched: p}
	if err := d.CanDeleteScheduleGroup(ctx, "lagotto-teardown"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(p.calls, ","); got != "ListSchedules,DeleteScheduleGroup" {
		t.Errorf("calls %s", got)
	}
	for _, g := range p.groups {
		if !strings.HasPrefix(g, "lagotto-teardown-") || !permission.IsProbeName(g) || len(g) > 64 {
			t.Errorf("probed group %q", g)
		}
	}
	// An empty list is an allowed read.
	p = &probeScheduler{answer: map[string]error{"ListSchedules": nil}}
	if err := (&Deployer{sched: p}).CanDeleteScheduleGroup(ctx, "lagotto"); err != nil {
		t.Errorf("an empty list: %v", err)
	}
	p = &probeScheduler{answer: map[string]error{"DeleteScheduleGroup": &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "no"}}}
	if err := (&Deployer{sched: p}).CanDeleteScheduleGroup(ctx, "lagotto-teardown"); !permission.Denied(err) {
		t.Errorf("denied: %v", err)
	}
	p = &probeScheduler{}
	if err := (&Deployer{sched: p}).CanDeleteScheduleGroup(ctx, "default"); err == nil || len(p.calls) != 0 {
		t.Errorf("the default group: %v, %d calls", err, len(p.calls))
	}
}
