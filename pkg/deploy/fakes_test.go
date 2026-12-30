package deploy

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
)

// In-package fakes that record every call, patterned on
// pkg/runtimeiam/runtimeiam_test.go's fakeIAM. They're in-package because
// lambdaAPI/snsAPI/schedulerAPI are unexported — which is deliberate: the seams
// are for tests, not for the package's public surface.

// callLog records an ORDERED trace across several fakes. Teardown's guarantee is
// about sequence (schedule → function → topic), and per-fake counters can't
// express a sequence that spans three services.
type callLog struct{ calls []string }

func (c *callLog) add(s string) {
	if c != nil {
		c.calls = append(c.calls, s)
	}
}

// fakeLambda records Lambda calls and answers from scripted state.
type fakeLambda struct {
	// getOut is returned by GetFunction; getErr takes precedence when non-nil.
	getOut *lambda.GetFunctionOutput
	getErr error
	// getSeq, when non-empty, is consumed one entry per GetFunction call (the
	// last entry repeats), so a test can script a function that settles.
	getSeq []getResult

	// createErrs is consumed one per CreateFunction call; a nil entry (or
	// running off the end) means success.
	createErrs []error
	// codeErrs / configErrs work the same way for the two update calls.
	codeErrs   []error
	configErrs []error

	createCalls []*lambda.CreateFunctionInput
	codeCalls   []*lambda.UpdateFunctionCodeInput
	configCalls []*lambda.UpdateFunctionConfigurationInput
	tagCalls    []*lambda.TagResourceInput
	deleteCalls int
	getCalls    int
	deleteErr   error
	log         *callLog

	// tags are what ListTags answers (lagotto#412), or getOut's when nil;
	// listTagsErr fails it.
	tags        map[string]string
	listTagsErr error
}

type getResult struct {
	out *lambda.GetFunctionOutput
	err error
}

func (f *fakeLambda) GetFunction(_ context.Context, _ *lambda.GetFunctionInput, _ ...func(*lambda.Options)) (*lambda.GetFunctionOutput, error) {
	f.getCalls++
	if len(f.getSeq) > 0 {
		i := f.getCalls - 1
		if i >= len(f.getSeq) {
			i = len(f.getSeq) - 1
		}
		return f.getSeq[i].out, f.getSeq[i].err
	}
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.getOut, nil
}

func (f *fakeLambda) CreateFunction(_ context.Context, in *lambda.CreateFunctionInput, _ ...func(*lambda.Options)) (*lambda.CreateFunctionOutput, error) {
	f.createCalls = append(f.createCalls, in)
	f.log.add("CreateFunction")
	if err := nextErr(f.createErrs, len(f.createCalls)-1); err != nil {
		return nil, err
	}
	// A successful create means a subsequent GetFunction (the active waiter) must
	// see an Active function.
	f.getOut = &lambda.GetFunctionOutput{Configuration: &lambdatypes.FunctionConfiguration{
		FunctionArn: strptr(PollerFunctionARN("us-east-1", "123456789012")),
		State:       lambdatypes.StateActive,
	}}
	f.getSeq = nil
	f.getErr = nil
	return &lambda.CreateFunctionOutput{FunctionArn: f.getOut.Configuration.FunctionArn}, nil
}

func (f *fakeLambda) UpdateFunctionCode(_ context.Context, in *lambda.UpdateFunctionCodeInput, _ ...func(*lambda.Options)) (*lambda.UpdateFunctionCodeOutput, error) {
	f.codeCalls = append(f.codeCalls, in)
	if err := nextErr(f.codeErrs, len(f.codeCalls)-1); err != nil {
		return nil, err
	}
	return &lambda.UpdateFunctionCodeOutput{}, nil
}

func (f *fakeLambda) UpdateFunctionConfiguration(_ context.Context, in *lambda.UpdateFunctionConfigurationInput, _ ...func(*lambda.Options)) (*lambda.UpdateFunctionConfigurationOutput, error) {
	f.configCalls = append(f.configCalls, in)
	if err := nextErr(f.configErrs, len(f.configCalls)-1); err != nil {
		return nil, err
	}
	return &lambda.UpdateFunctionConfigurationOutput{}, nil
}

func (f *fakeLambda) DeleteFunction(_ context.Context, _ *lambda.DeleteFunctionInput, _ ...func(*lambda.Options)) (*lambda.DeleteFunctionOutput, error) {
	f.deleteCalls++
	f.log.add("DeleteFunction")
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &lambda.DeleteFunctionOutput{}, nil
}

func (f *fakeLambda) ListTags(_ context.Context, _ *lambda.ListTagsInput, _ ...func(*lambda.Options)) (*lambda.ListTagsOutput, error) {
	if f.listTagsErr != nil {
		return nil, f.listTagsErr
	}
	t := f.tags
	if t == nil && f.getOut != nil {
		t = f.getOut.Tags
	}
	return &lambda.ListTagsOutput{Tags: t}, nil
}

func (f *fakeLambda) TagResource(_ context.Context, in *lambda.TagResourceInput, _ ...func(*lambda.Options)) (*lambda.TagResourceOutput, error) {
	f.tagCalls = append(f.tagCalls, in)
	return &lambda.TagResourceOutput{}, nil
}

// fakeSNS records SNS calls over a single in-memory topic.
//
// The topic exists unless absent is set; CreateTopic creates it. tags are
// its tags, written by CreateTopic and TagResource.
type fakeSNS struct {
	arn        string
	attributes map[string]string
	absent     bool
	tags       map[string]string

	createCalls []*sns.CreateTopicInput
	setCalls    []*sns.SetTopicAttributesInput
	tagCalls    []*sns.TagResourceInput
	deleteCalls int
	getCalls    int

	createErr   error
	getErr      error
	deleteErr   error
	listTagsErr error
	log         *callLog
}

func (f *fakeSNS) CreateTopic(_ context.Context, in *sns.CreateTopicInput, _ ...func(*sns.Options)) (*sns.CreateTopicOutput, error) {
	f.createCalls = append(f.createCalls, in)
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.absent {
		f.absent = false
		f.tags = map[string]string{}
		for _, t := range in.Tags {
			f.tags[deref(t.Key)] = deref(t.Value)
		}
	}
	return &sns.CreateTopicOutput{TopicArn: strptr(f.arn)}, nil
}

func (f *fakeSNS) ListTagsForResource(_ context.Context, _ *sns.ListTagsForResourceInput, _ ...func(*sns.Options)) (*sns.ListTagsForResourceOutput, error) {
	if f.listTagsErr != nil {
		return nil, f.listTagsErr
	}
	out := &sns.ListTagsForResourceOutput{}
	for k, v := range f.tags {
		out.Tags = append(out.Tags, snstypes.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out, nil
}

func (f *fakeSNS) GetTopicAttributes(_ context.Context, _ *sns.GetTopicAttributesInput, _ ...func(*sns.Options)) (*sns.GetTopicAttributesOutput, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	if f.absent {
		return nil, &snstypes.NotFoundException{Message: aws.String("Topic does not exist")}
	}
	attrs := map[string]string{"TopicArn": f.arn}
	for k, v := range f.attributes {
		attrs[k] = v
	}
	return &sns.GetTopicAttributesOutput{Attributes: attrs}, nil
}

func (f *fakeSNS) SetTopicAttributes(_ context.Context, in *sns.SetTopicAttributesInput, _ ...func(*sns.Options)) (*sns.SetTopicAttributesOutput, error) {
	f.setCalls = append(f.setCalls, in)
	if f.attributes == nil {
		f.attributes = map[string]string{}
	}
	f.attributes[deref(in.AttributeName)] = deref(in.AttributeValue)
	return &sns.SetTopicAttributesOutput{}, nil
}

func (f *fakeSNS) TagResource(_ context.Context, in *sns.TagResourceInput, _ ...func(*sns.Options)) (*sns.TagResourceOutput, error) {
	f.tagCalls = append(f.tagCalls, in)
	if f.tags == nil {
		f.tags = map[string]string{}
	}
	for _, t := range in.Tags {
		f.tags[deref(t.Key)] = deref(t.Value)
	}
	return &sns.TagResourceOutput{}, nil
}

func (f *fakeSNS) DeleteTopic(_ context.Context, _ *sns.DeleteTopicInput, _ ...func(*sns.Options)) (*sns.DeleteTopicOutput, error) {
	f.deleteCalls++
	f.log.add("DeleteTopic")
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &sns.DeleteTopicOutput{}, nil
}

// fakeScheduler records Scheduler calls.
//
// The poller schedule is getOut, in schedule group group (lagotto's when
// empty), unless schedules is set: then it holds the schedule per group, and
// CreateSchedule and DeleteSchedule change it. getErr fails every read.
type fakeScheduler struct {
	getOut    *scheduler.GetScheduleOutput
	getErr    error
	group     string
	schedules map[string]*scheduler.GetScheduleOutput
	getGroups []string

	// The schedule group (#324).
	groupExists      bool
	groupTags        map[string]string
	groupCreateCalls []*scheduler.CreateScheduleGroupInput
	groupTagCalls    []*scheduler.TagResourceInput
	groupDeletes     int
	groupCreateErr   error
	// groupTagsErr fails ListTagsForResource on the group (lagotto#412).
	groupTagsErr error

	// listByGroup, when set, are the ListSchedules pages per group; otherwise
	// listPages are the default group's and every other group is empty.
	listByGroup map[string][][]string
	// deleteByGroup fails DeleteSchedule in one group ("group/name" -> err).
	deleteByGroup map[string]error
	deletedRefs   []string // "group/name"

	createErr error

	createCalls []*scheduler.CreateScheduleInput
	updateCalls []*scheduler.UpdateScheduleInput
	deleteCalls int
	getCalls    int
	deleteErr   error
	log         *callLog

	// Per-launch schedules (#260): listPages are the ListSchedules pages, in
	// order; deleted records each DeleteSchedule name; deleteErrs fails one.
	listPages  [][]string
	listErr    error
	listInputs []*scheduler.ListSchedulesInput
	deleted    []string
	deleteErrs map[string]error

	// beforeWrite, when set, runs once, just before the first CreateSchedule
	// or UpdateSchedule is applied: the point another program (a `lagotto
	// watch` arming the schedule) can act between a deploy's read and its
	// write.
	beforeWrite func()
}

// interleave runs and clears beforeWrite.
func (f *fakeScheduler) interleave() {
	if h := f.beforeWrite; h != nil {
		f.beforeWrite = nil
		h()
	}
}

func (f *fakeScheduler) ListSchedules(_ context.Context, in *scheduler.ListSchedulesInput, _ ...func(*scheduler.Options)) (*scheduler.ListSchedulesOutput, error) {
	f.listInputs = append(f.listInputs, in)
	if f.listErr != nil {
		return nil, f.listErr
	}
	group := aws.ToString(in.GroupName)
	pages := f.listByGroup[group]
	if f.listByGroup == nil {
		if group == "lagotto" && !f.groupExists && f.schedules == nil {
			return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("Schedule group lagotto does not exist.")}
		}
		if group != "default" {
			// The poller schedule, when the fake models one, lives here.
			if s := f.schedules[group]; s != nil && in.NamePrefix == nil {
				return &scheduler.ListSchedulesOutput{Schedules: []schedulertypes.ScheduleSummary{{Name: s.Name}}}, nil
			}
			return &scheduler.ListSchedulesOutput{}, nil
		}
		pages = f.listPages
	}
	page := 0
	if in.NextToken != nil {
		_, _ = fmt.Sscanf(*in.NextToken, "page-%d", &page)
	}
	out := &scheduler.ListSchedulesOutput{}
	if page < len(pages) {
		for _, n := range pages[page] {
			out.Schedules = append(out.Schedules, schedulertypes.ScheduleSummary{Name: aws.String(n)})
		}
	}
	if page+1 < len(pages) {
		out.NextToken = aws.String(fmt.Sprintf("page-%d", page+1))
	}
	return out, nil
}

func (f *fakeScheduler) GetSchedule(_ context.Context, in *scheduler.GetScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.GetScheduleOutput, error) {
	f.getCalls++
	group := aws.ToString(in.GroupName)
	if group == "" {
		group = "default"
	}
	f.getGroups = append(f.getGroups, group)
	if f.getErr != nil {
		return nil, f.getErr
	}
	notFound := &schedulertypes.ResourceNotFoundException{Message: aws.String("Schedule " + aws.ToString(in.Name) + " does not exist.")}
	if f.schedules != nil {
		s := f.schedules[group]
		if s == nil {
			return nil, notFound
		}
		cp := *s
		cp.GroupName = aws.String(group)
		return &cp, nil
	}
	want := f.group
	if want == "" {
		want = "lagotto"
	}
	if group != want || f.getOut == nil {
		return nil, notFound
	}
	return f.getOut, nil
}

func (f *fakeScheduler) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	f.interleave()
	f.createCalls = append(f.createCalls, in)
	f.log.add("CreateSchedule " + aws.ToString(in.GroupName))
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.schedules != nil {
		group := aws.ToString(in.GroupName)
		if f.schedules[group] != nil {
			return nil, &schedulertypes.ConflictException{Message: aws.String("exists")}
		}
		f.schedules[group] = &scheduler.GetScheduleOutput{
			Name: in.Name, Description: in.Description, ScheduleExpression: in.ScheduleExpression,
			FlexibleTimeWindow: in.FlexibleTimeWindow, Target: in.Target, State: in.State,
			ScheduleExpressionTimezone: in.ScheduleExpressionTimezone, KmsKeyArn: in.KmsKeyArn,
			StartDate: in.StartDate, EndDate: in.EndDate, ActionAfterCompletion: in.ActionAfterCompletion,
		}
	}
	return &scheduler.CreateScheduleOutput{}, nil
}

func (f *fakeScheduler) CreateScheduleGroup(_ context.Context, in *scheduler.CreateScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleGroupOutput, error) {
	f.groupCreateCalls = append(f.groupCreateCalls, in)
	f.log.add("CreateScheduleGroup")
	if f.groupCreateErr != nil {
		return nil, f.groupCreateErr
	}
	if f.groupExists {
		return nil, &schedulertypes.ConflictException{Message: aws.String("exists")}
	}
	f.groupExists, f.groupTags = true, map[string]string{}
	for _, t := range in.Tags {
		f.groupTags[deref(t.Key)] = deref(t.Value)
	}
	return &scheduler.CreateScheduleGroupOutput{}, nil
}

func (f *fakeScheduler) DeleteScheduleGroup(_ context.Context, _ *scheduler.DeleteScheduleGroupInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleGroupOutput, error) {
	f.groupDeletes++
	f.log.add("DeleteScheduleGroup")
	if !f.groupExists {
		return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("no group")}
	}
	f.groupExists = false
	return &scheduler.DeleteScheduleGroupOutput{}, nil
}

func (f *fakeScheduler) ListTagsForResource(_ context.Context, _ *scheduler.ListTagsForResourceInput, _ ...func(*scheduler.Options)) (*scheduler.ListTagsForResourceOutput, error) {
	if f.groupTagsErr != nil {
		return nil, f.groupTagsErr
	}
	if !f.groupExists {
		return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("Schedule group lagotto does not exist.")}
	}
	out := &scheduler.ListTagsForResourceOutput{}
	for k, v := range f.groupTags {
		out.Tags = append(out.Tags, schedulertypes.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out, nil
}

func (f *fakeScheduler) TagResource(_ context.Context, in *scheduler.TagResourceInput, _ ...func(*scheduler.Options)) (*scheduler.TagResourceOutput, error) {
	f.groupTagCalls = append(f.groupTagCalls, in)
	if f.groupTags == nil {
		f.groupTags = map[string]string{}
	}
	for _, t := range in.Tags {
		f.groupTags[deref(t.Key)] = deref(t.Value)
	}
	return &scheduler.TagResourceOutput{}, nil
}

func (f *fakeScheduler) UpdateSchedule(_ context.Context, in *scheduler.UpdateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.UpdateScheduleOutput, error) {
	f.interleave()
	f.updateCalls = append(f.updateCalls, in)
	if f.schedules != nil {
		// A full PUT, as in the service: the stored schedule becomes the input.
		group := aws.ToString(in.GroupName)
		if group == "" {
			group = "default"
		}
		if f.schedules[group] == nil {
			return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("no such schedule")}
		}
		f.schedules[group] = &scheduler.GetScheduleOutput{
			Name: in.Name, Description: in.Description, ScheduleExpression: in.ScheduleExpression,
			FlexibleTimeWindow: in.FlexibleTimeWindow, Target: in.Target, State: in.State,
			ScheduleExpressionTimezone: in.ScheduleExpressionTimezone, KmsKeyArn: in.KmsKeyArn,
			StartDate: in.StartDate, EndDate: in.EndDate, ActionAfterCompletion: in.ActionAfterCompletion,
		}
	}
	return &scheduler.UpdateScheduleOutput{}, nil
}

func (f *fakeScheduler) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	f.deleteCalls++
	group := aws.ToString(in.GroupName)
	f.log.add("DeleteSchedule " + group)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	if err := f.deleteErrs[aws.ToString(in.Name)]; err != nil {
		return nil, err
	}
	if err := f.deleteByGroup[group+"/"+aws.ToString(in.Name)]; err != nil {
		return nil, err
	}
	if f.schedules != nil {
		if f.schedules[group] == nil {
			return nil, &schedulertypes.ResourceNotFoundException{Message: aws.String("no such schedule")}
		}
		delete(f.schedules, group)
	}
	f.deleted = append(f.deleted, aws.ToString(in.Name))
	f.deletedRefs = append(f.deletedRefs, group+"/"+aws.ToString(in.Name))
	return &scheduler.DeleteScheduleOutput{}, nil
}

// fakeCFN is a tiny CloudFormation state machine: one stack, whose status and
// stored template body move as UpdateStack/DeleteStack are called. That is enough
// for MigrateFromStack, which is a sequence of five calls whose ORDER and
// PRECONDITIONS are the thing worth testing — in particular that DeleteStack is
// never reached when the read-back template doesn't show the retain policies.
type fakeCFN struct {
	stackName string
	status    cfntypes.StackStatus
	params    []cfntypes.Parameter
	outputs   []cfntypes.Output
	tags      []cfntypes.Tag
	// template is what GetTemplate returns; UpdateStack replaces it, exactly as
	// CloudFormation would.
	template string
	// missing makes DescribeStacks answer the way CloudFormation does for an absent
	// stack — a ValidationError whose message contains "does not exist".
	missing bool

	describeErr    error
	updateErr      error
	getTemplateErr error
	deleteErr      error

	describeCalls    int
	createCalls      []*cloudformation.CreateStackInput
	updateCalls      []*cloudformation.UpdateStackInput
	getTemplateCalls []*cloudformation.GetTemplateInput
	deleteCalls      []*cloudformation.DeleteStackInput

	// --- the #226 migration surface ---

	// resources is what ListStackResources reports. CloudFormation semantics are
	// modelled on it: a resource the PROCESSED template stops declaring is deleted
	// by an update/execute, and one whose processed DeletionPolicy isn't Retain is
	// deleted by DeleteStack. Each deletion calls onDeleteResource.
	resources        []cfntypes.StackResourceSummary
	onDeleteResource func(r cfntypes.StackResourceSummary)
	// process is the transform (SAM): body -> processed body. nil = identity.
	process func(body string) string
	// changes is what DescribeChangeSet reports; csStatus/csReason its status
	// (default CREATE_COMPLETE).
	changes  []cfntypes.Change
	csStatus cfntypes.ChangeSetStatus
	csReason string
	csBody   string
	// onExecute runs when the change set executes (a Dynamic re-evaluation that
	// touches a live resource, say).
	onExecute func()
	// drifts is what DescribeStackResourceDrifts reports.
	drifts      []cfntypes.StackResourceDrift
	driftStatus cfntypes.StackDriftDetectionStatus

	createCSCalls    []*cloudformation.CreateChangeSetInput
	executeCSCalls   int
	deleteCSCalls    int
	detectDriftCalls []*cloudformation.DetectStackDriftInput
}

func (f *fakeCFN) processed(body string) string {
	if f.process == nil {
		return body
	}
	return f.process(body)
}

// applyTemplate is an update to body: resources the processed body no longer
// declares are deleted, as CloudFormation does.
func (f *fakeCFN) applyTemplate(body string) {
	declared := declaredResources(f.processed(body))
	var kept []cfntypes.StackResourceSummary
	for _, r := range f.resources {
		if declared[deref(r.LogicalResourceId)] {
			kept = append(kept, r)
			continue
		}
		if f.onDeleteResource != nil {
			f.onDeleteResource(r)
		}
	}
	f.resources = kept
	f.template = body
	f.status = cfntypes.StackStatusUpdateComplete
}

// declaredResources is the logical IDs a template body declares.
func declaredResources(body string) map[string]bool {
	ids := map[string]bool{}
	res, err := yamlResources(body)
	if err != nil {
		return ids
	}
	for i := 0; i+1 < len(res.Content); i += 2 {
		ids[res.Content[i].Value] = true
	}
	return ids
}

func (f *fakeCFN) ListStackResources(_ context.Context, _ *cloudformation.ListStackResourcesInput, _ ...func(*cloudformation.Options)) (*cloudformation.ListStackResourcesOutput, error) {
	return &cloudformation.ListStackResourcesOutput{StackResourceSummaries: f.resources}, nil
}

func (f *fakeCFN) CreateChangeSet(_ context.Context, in *cloudformation.CreateChangeSetInput, _ ...func(*cloudformation.Options)) (*cloudformation.CreateChangeSetOutput, error) {
	f.createCSCalls = append(f.createCSCalls, in)
	f.csBody = deref(in.TemplateBody)
	return &cloudformation.CreateChangeSetOutput{}, nil
}

func (f *fakeCFN) DescribeChangeSet(_ context.Context, _ *cloudformation.DescribeChangeSetInput, _ ...func(*cloudformation.Options)) (*cloudformation.DescribeChangeSetOutput, error) {
	st := f.csStatus
	if st == "" {
		st = cfntypes.ChangeSetStatusCreateComplete
	}
	return &cloudformation.DescribeChangeSetOutput{Status: st, StatusReason: strptr(f.csReason), Changes: f.changes}, nil
}

func (f *fakeCFN) ExecuteChangeSet(_ context.Context, _ *cloudformation.ExecuteChangeSetInput, _ ...func(*cloudformation.Options)) (*cloudformation.ExecuteChangeSetOutput, error) {
	f.executeCSCalls++
	f.applyTemplate(f.csBody)
	if f.onExecute != nil {
		f.onExecute()
	}
	return &cloudformation.ExecuteChangeSetOutput{}, nil
}

func (f *fakeCFN) DeleteChangeSet(_ context.Context, _ *cloudformation.DeleteChangeSetInput, _ ...func(*cloudformation.Options)) (*cloudformation.DeleteChangeSetOutput, error) {
	f.deleteCSCalls++
	return &cloudformation.DeleteChangeSetOutput{}, nil
}

func (f *fakeCFN) DetectStackDrift(_ context.Context, in *cloudformation.DetectStackDriftInput, _ ...func(*cloudformation.Options)) (*cloudformation.DetectStackDriftOutput, error) {
	f.detectDriftCalls = append(f.detectDriftCalls, in)
	return &cloudformation.DetectStackDriftOutput{StackDriftDetectionId: strptr("drift-1")}, nil
}

func (f *fakeCFN) DescribeStackDriftDetectionStatus(_ context.Context, _ *cloudformation.DescribeStackDriftDetectionStatusInput, _ ...func(*cloudformation.Options)) (*cloudformation.DescribeStackDriftDetectionStatusOutput, error) {
	st := f.driftStatus
	if st == "" {
		st = cfntypes.StackDriftDetectionStatusDetectionComplete
	}
	return &cloudformation.DescribeStackDriftDetectionStatusOutput{DetectionStatus: st}, nil
}

func (f *fakeCFN) DescribeStackResourceDrifts(_ context.Context, _ *cloudformation.DescribeStackResourceDriftsInput, _ ...func(*cloudformation.Options)) (*cloudformation.DescribeStackResourceDriftsOutput, error) {
	return &cloudformation.DescribeStackResourceDriftsOutput{StackResourceDrifts: f.drifts}, nil
}

func (f *fakeCFN) DescribeStacks(_ context.Context, _ *cloudformation.DescribeStacksInput, _ ...func(*cloudformation.Options)) (*cloudformation.DescribeStacksOutput, error) {
	f.describeCalls++
	if f.describeErr != nil {
		return nil, f.describeErr
	}
	if f.missing {
		return nil, fmt.Errorf("ValidationError: Stack with id %s does not exist", f.stackName)
	}
	return &cloudformation.DescribeStacksOutput{Stacks: []cfntypes.Stack{{
		StackName:   strptr(f.stackName),
		StackStatus: f.status,
		Parameters:  f.params,
		Outputs:     f.outputs,
		Tags:        f.tags,
	}}}, nil
}

func (f *fakeCFN) GetTemplate(_ context.Context, in *cloudformation.GetTemplateInput, _ ...func(*cloudformation.Options)) (*cloudformation.GetTemplateOutput, error) {
	f.getTemplateCalls = append(f.getTemplateCalls, in)
	if f.getTemplateErr != nil {
		return nil, f.getTemplateErr
	}
	body := f.template
	if in.ChangeSetName != nil {
		body = f.csBody
	}
	if in.TemplateStage == cfntypes.TemplateStageProcessed {
		body = f.processed(body)
	}
	return &cloudformation.GetTemplateOutput{TemplateBody: strptr(body)}, nil
}

func (f *fakeCFN) CreateStack(_ context.Context, in *cloudformation.CreateStackInput, _ ...func(*cloudformation.Options)) (*cloudformation.CreateStackOutput, error) {
	f.createCalls = append(f.createCalls, in)
	f.missing = false
	f.status = cfntypes.StackStatusCreateComplete
	f.template = deref(in.TemplateBody)
	return &cloudformation.CreateStackOutput{}, nil
}

func (f *fakeCFN) UpdateStack(_ context.Context, in *cloudformation.UpdateStackInput, _ ...func(*cloudformation.Options)) (*cloudformation.UpdateStackOutput, error) {
	f.updateCalls = append(f.updateCalls, in)
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	f.applyTemplate(deref(in.TemplateBody))
	return &cloudformation.UpdateStackOutput{}, nil
}

func (f *fakeCFN) DeleteStack(_ context.Context, in *cloudformation.DeleteStackInput, _ ...func(*cloudformation.Options)) (*cloudformation.DeleteStackOutput, error) {
	f.deleteCalls = append(f.deleteCalls, in)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	// Every resource without a processed DeletionPolicy: Retain goes with it.
	retained := map[string]bool{}
	if missing, err := resourcesMissingRetain(f.processed(f.template), nil); err == nil {
		for id := range declaredResources(f.processed(f.template)) {
			retained[id] = true
		}
		for _, id := range missing {
			retained[id] = false
		}
	}
	for _, r := range f.resources {
		if !retained[deref(r.LogicalResourceId)] && f.onDeleteResource != nil {
			f.onDeleteResource(r)
		}
	}
	f.resources = nil
	// The SDK's delete waiter matches on DELETE_COMPLETE.
	f.status = cfntypes.StackStatusDeleteComplete
	return &cloudformation.DeleteStackOutput{}, nil
}

// --- helpers ----------------------------------------------------------------

func strptr(s string) *string { return &s }

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func nextErr(errs []error, i int) error {
	if i < len(errs) {
		return errs[i]
	}
	return nil
}

// fakeSleeper records how long the code under test asked to sleep, and never
// actually sleeps — so retry/poll loops run instantly.
type fakeSleeper struct {
	calls []time.Duration
}

func (s *fakeSleeper) sleep(d time.Duration) { s.calls = append(s.calls, d) }

// testDeployer builds a Deployer wired to the given fakes with an instant sleep.
func testDeployer(l lambdaAPI, sn snsAPI, sc schedulerAPI) (*Deployer, *fakeSleeper) {
	sl := &fakeSleeper{}
	return &Deployer{lambda: l, sns: sn, sched: sc, logs: &fakeLogs{}, sleep: sl.sleep}, sl
}
