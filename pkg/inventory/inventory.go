// Package inventory is lagotto's footprint (lagotto#325, part of
// leave-no-trace, spore-host/spore-host#752): every AWS resource lagotto has
// in an account, attributed and classified in the shared schema of
// github.com/spore-host/libs/footprint, which `lagotto footprint -o json`
// emits and `lagotto teardown --plan` executes.
//
// It is in three parts. [Gather] reads what is there through a [Source] into
// [Facts], and is the only part that calls AWS. [Classify] turns Facts into a
// footprint.Report without calling anything, so every classification rule is
// a pure function a test can pin. [Deleter] deletes a planned resource with
// lagotto's existing deleters, after re-checking it against a fresh
// footprint.
//
// # What it lists
//
// In each region: the three DynamoDB tables (with their record counts, and
// whether any watch is active or any scheduled launch armed), the artifact
// bucket, the alerts topic, the poller Lambda and its log group, the schedule
// groups "lagotto" and "lagotto-teardown" and their schedules, schedules named
// lagotto-* in the "default" group (from before lagotto#324), the capacity
// reservations a hold watch holds and the SageMaker training jobs running for
// a watch, and the legacy CloudFormation stack. Account-wide: the poller's two
// IAM roles, lagotto's instance role and its instance profiles, the profile
// `setup` created for each authorized instance role (and that role, as
// foreign), and the lagotto-cli-user policy with its attachment count.
//
// # Ownership
//
// Only the tag says a resource is lagotto's (lagotto#329): one tagged
// spore-host:managed-by=lagotto is "tagged", and everything else listed is
// "foreign", never deleted. A name is never ownership: a resource that has
// only lagotto's name (an older lagotto's, made before lagotto#324 tagged
// everything, or anyone else's) is foreign, as is an administrator's
// authorized instance role. One is still listed because it holds a name
// lagotto uses, and because what it depends on is kept while it stays: the
// delete guard refuses it, and a teardown then deletes nothing it depends on.
//
// A resource whose tags could not be read is not judged by them (lagotto#417):
// the poller function, which GetFunction returns without its tags to a caller
// not allowed lambda:ListTags. It is listed, never deletable, with a reason
// saying its tags could not be read (TagsUnreadReason), and its region's read
// is incomplete, so the region is active.
//
// A resource tagged spore-host:role=service belongs to spore.host's own live
// service (the infra account's service tables have lagotto's table names)
// and is never lagotto's, whatever else it carries. It is not listed, unless
// it also carries lagotto's tag, a claim of two owners that is listed as
// foreign. Its activity, a table's watches, still counts: that only ever
// keeps what lagotto has.
//
// A schedule cannot be tagged, so it carries its group's tags: tagged in
// lagotto's groups when the group is, foreign in the default group (a
// lagotto-* schedule there was made before lagotto#324 and has only
// lagotto's name). It keeps its class and what it depends on, so a pending
// launch's schedule there still keeps the table that records it.
//
// The legacy tags are not ownership either. lagotto:managed is still
// written, and the deleters that check it check it in addition to the
// footprint's verdict; lagotto:managed=true still finds a capacity
// reservation or training job as activity (which only keeps things).
// spawn's legacy ownership tags count only against lagotto: a profile for an
// authorized role that carries them is foreign (managedtags.ForeignOwner).
//
// # Class
//
// A region is active when a watch in it is active, a scheduled launch is
// armed, a hold watch holds a capacity reservation, a training job runs, or
// its activity could not be read. Then:
//
//   - active: the tables, poller, topic and artifact bucket of an active
//     region; a per-launch schedule a scheduled-launch record names; the
//     poller's schedule of an active poller; a teardown job's schedule; a
//     group holding an active schedule; held reservations and running jobs;
//     the poller role while an active poller runs as it; the instance role,
//     its profiles and the authorized profiles while any region is active;
//     the lagotto-cli-user policy while anything is attached to it (an owner
//     decision: it is litter only at zero attachments).
//   - residue: the Scheduler invoke role, which every region's schedules
//     share, and a poller log group whose function is gone (Lambda recreated
//     it, lagotto#326).
//   - permanent: only what is tagged spore-host:permanent=true. lagotto owns
//     nothing permanent of its own.
//   - user-data: nothing. The match history is deleted with the teardown (an
//     owner decision, spore-host/spore-host#752); `lagotto history export` keeps it
//     first.
//   - litter: everything else.
//
// The account-wide resources serve every region, so they can be classified
// only from a footprint of every region (--all-regions). From fewer regions
// they are classed active, with a warning saying why.
//
// # Order
//
// DependsOn says what must outlive a resource: an instance profile depends on
// its role, a schedule on its group, the invoke role, its target and (a
// per-launch one) the scheduled-launches table, and the poller on its role,
// topic, tables and log group. The log groups are listed last, so a plan
// deletes each one after every function: deleted earlier, Lambda would
// recreate it on the next invocation.
package inventory

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/awsarn"
	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/managedtags"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// Tool is the managed-by value lagotto's resources carry.
const Tool = tags.ToolLagotto

// Global is the Region of an account-wide (IAM) resource.
const Global = "global"

// Resource types, as CloudFormation type names.
const (
	TypeTable               = "AWS::DynamoDB::Table"
	TypeBucket              = "AWS::S3::Bucket"
	TypeTopic               = "AWS::SNS::Topic"
	TypeFunction            = "AWS::Lambda::Function"
	TypeLogGroup            = "AWS::Logs::LogGroup"
	TypeScheduleGroup       = "AWS::Scheduler::ScheduleGroup"
	TypeSchedule            = "AWS::Scheduler::Schedule"
	TypeCapacityReservation = "AWS::EC2::CapacityReservation"
	TypeTrainingJob         = "AWS::SageMaker::TrainingJob"
	TypeStack               = "AWS::CloudFormation::Stack"
	TypeRole                = "AWS::IAM::Role"
	TypeInstanceProfile     = "AWS::IAM::InstanceProfile"
	TypePolicy              = "AWS::IAM::ManagedPolicy"
)

// Options names what lagotto calls its resources where a flag can rename
// them. The zero value means the defaults.
type Options struct {
	WatchesTable, HistoryTable, ScheduledTable string
	// StackName is the legacy CloudFormation stack (default "lagotto").
	StackName string
}

func (o Options) withDefaults() Options {
	if o.WatchesTable == "" {
		o.WatchesTable = deploy.DefaultWatchesTable
	}
	if o.HistoryTable == "" {
		o.HistoryTable = deploy.DefaultHistoryTable
	}
	if o.ScheduledTable == "" {
		o.ScheduledTable = watcher.DefaultScheduledTable
	}
	if o.StackName == "" {
		o.StackName = "lagotto"
	}
	return o
}

// Tables are the three table names, in the order watches, history, scheduled.
func (o Options) Tables() []string {
	o = o.withDefaults()
	return []string{o.WatchesTable, o.HistoryTable, o.ScheduledTable}
}

// Patterns are lagotto's resource names, what footprint.Deletable requires a
// deleted resource's name to match. The capacity reservations, training jobs
// and the legacy stack have none: teardown never deletes them (`lagotto
// cancel` releases a hold; a stack still owning adopted resources is deleted
// by hand, see `lagotto doctor`).
func Patterns(o Options) []fp.NamePattern {
	o = o.withDefaults()
	alt := func(names ...string) string {
		q := make([]string, len(names))
		for i, n := range names {
			q[i] = regexp.QuoteMeta(n)
		}
		return strings.Join(q, "|")
	}
	return []fp.NamePattern{
		fp.MustPattern(TypeTable, alt(o.Tables()...)),
		fp.MustPattern(TypeBucket, regexp.QuoteMeta(strings.TrimSuffix(deploy.DefaultBucketName("", ""), "--"))+`-[0-9]{12}-[a-z0-9-]+`),
		fp.MustPattern(TypeTopic, alt(deploy.AlertsTopicName)),
		fp.MustPattern(TypeFunction, alt(deploy.PollerFunctionName)),
		fp.MustPattern(TypeLogGroup, alt(deploy.PollerLogGroupName)),
		fp.MustPattern(TypeScheduleGroup, alt(deploy.ScheduleGroups...)),
		fp.MustPattern(TypeSchedule, regexp.QuoteMeta(deploy.SchedulePrefix)+`[0-9A-Za-z_.-]+`),
		fp.MustPattern(TypeRole, alt(runtimeiam.LagottoRoles...)),
		// An authorized role's profile is named after the administrator's
		// role, so any name: its deleter also requires the
		// lagotto:managed=instance-profile tag setup puts on it.
		fp.MustPattern(TypeInstanceProfile, `[A-Za-z0-9+=,.@_-]{1,128}`),
		fp.MustPattern(TypePolicy, alt(cliiam.PolicyName)),
	}
}

// Item is one resource as read: its ARN, name and tags.
type Item struct {
	ARN  string
	Name string
	Tags map[string]string
	// IdleGrace is set on the poller function only: its LAGOTTO_IDLE_GRACE,
	// "" when unset (lagotto#340 judges another region's idleness by it).
	IdleGrace string
	// TagsErr is set when the resource is there but its tags could not be
	// read, so Tags says nothing (the poller function, which GetFunction
	// returns without its tags to a caller not allowed lambda:ListTags,
	// lagotto#417). Gather counts it a failed read, so its region is active,
	// and Classify lists it, never deletable (TagsUnreadReason).
	TagsErr error
}

// Table is one of lagotto's tables that exists.
type Table struct {
	Item
	// Records is how many items it holds (a Select=COUNT scan), not counting
	// the poller-control item of the watches table.
	Records int64
}

// Schedule is one EventBridge Scheduler schedule.
type Schedule struct {
	Group     string
	Name      string
	State     string
	TargetARN string
}

// Region is what one region holds. A nil pointer is a resource that is not
// there.
type Region struct {
	Region string
	Tables []Table
	// ActiveWatches and ArmedLaunches are the region's activity: active
	// watches, and scheduled launches that can still fire.
	ActiveWatches int
	ArmedLaunches int
	// ActivityUnknown is set when the activity could not be read. The region
	// is then treated as active.
	ActivityUnknown bool
	// RecordedSchedules are the schedule names the scheduled-launch records
	// hold.
	RecordedSchedules []string
	Bucket            *Item
	Topic             *Item
	Function          *Item
	// FunctionRole is the poller's execution role ARN.
	FunctionRole string
	LogGroup     *Item
	// Groups are the schedule groups of deploy.ScheduleGroups that exist.
	Groups    []Item
	Schedules []Schedule
	// Holds are the active or pending capacity reservations lagotto holds;
	// Jobs the training jobs in progress for a watch.
	Holds []Item
	Jobs  []Item
	Stack *Item
	// Stacks are the CloudFormation stacks the region's resources'
	// StackNameTag names, read in the region (Gather): whether each is still
	// there, by deploy.StackRef.Key. A stack missing could not be read.
	Stacks deploy.StackStates
}

// taggedResources are the tags of every resource read in the region that
// carries tags: what deploy.OwningStack judges the region by (lagotto#348).
func (r *Region) taggedResources() []map[string]string {
	var out []map[string]string
	add := func(it *Item) {
		if it != nil {
			out = append(out, it.Tags)
		}
	}
	for i := range r.Tables {
		add(&r.Tables[i].Item)
	}
	add(r.Bucket)
	add(r.Topic)
	add(r.Function)
	add(r.LogGroup)
	for _, list := range [][]Item{r.Groups, r.Holds, r.Jobs} {
		for i := range list {
			add(&list[i])
		}
	}
	return out
}

// Active reports whether anything lagotto manages in the region is in use: an
// active watch, a scheduled launch that can still fire (pending or retrying),
// a capacity reservation a hold watch holds, a training job running for a
// watch, or activity that could not be read. It is the one definition of a
// region in use: the footprint classes by it, and the poller's idle verdict
// (lagotto#326, [GatherActivity]) is it.
func (r *Region) Active() bool {
	return r.ActivityUnknown || r.ActiveWatches > 0 || r.ArmedLaunches > 0 || len(r.Holds) > 0 || len(r.Jobs) > 0
}

// ActiveReasons says why [Region.Active] is true, one phrase per signal, or
// nothing when the region is idle.
func (r *Region) ActiveReasons() []string {
	var out []string
	if r.ActivityUnknown {
		out = append(out, "activity could not be read")
	}
	if r.ActiveWatches > 0 {
		out = append(out, fmt.Sprintf("%d active watch(es)", r.ActiveWatches))
	}
	if r.ArmedLaunches > 0 {
		out = append(out, fmt.Sprintf("%d pending or retrying scheduled launch(es)", r.ArmedLaunches))
	}
	if len(r.Holds) > 0 {
		out = append(out, fmt.Sprintf("%d capacity reservation(s) held", len(r.Holds)))
	}
	if len(r.Jobs) > 0 {
		out = append(out, fmt.Sprintf("%d SageMaker training job(s) running", len(r.Jobs)))
	}
	return out
}

// Profile is an instance profile and the roles in it.
type Profile struct {
	Item
	Roles []string
}

// Account is what lagotto holds account-wide.
type Account struct {
	// Roles are lagotto's own roles (runtimeiam.LagottoRoles) that exist.
	Roles []Item
	// InstanceProfiles are the profiles holding lagotto's instance role.
	InstanceProfiles []Profile
	// AuthorizedRoles are the administrator's roles the poller policy
	// authorizes as instance roles, and AuthorizedProfiles the profile setup
	// created for each.
	AuthorizedRoles    []Item
	AuthorizedProfiles []Profile
	// Policy is lagotto-cli-user, attached to PolicyAttachments principals.
	Policy            *Item
	PolicyAttachments int32
	// Stacks are the CloudFormation stacks the account-wide resources'
	// StackIDTag names, read in each stack's own region: whether each is
	// still there, by ID. A stack missing could not be read.
	Stacks deploy.StackStates
}

// Facts are what Gather read.
type Facts struct {
	AccountID string
	// AllRegions is set when Regions covers every region enabled for the
	// account; the account-wide resources are classified only then.
	AllRegions bool
	Regions    []Region
	Account    Account
	// AccountIncomplete is set when an account-wide resource could not be
	// read; they are then all classed active.
	AccountIncomplete bool
	// Warnings are what could not be read.
	Warnings []string
}

// RegionReadErrors are the warnings about what in region could not be read,
// and why, without the "<region>: " they begin with. A blocker that says a
// region could not be read in full carries them, so the reason is in the
// log line that reports the run blocked (lagotto#398).
func (f Facts) RegionReadErrors(region string) []string {
	var out []string
	for _, w := range f.Warnings {
		if rest, ok := strings.CutPrefix(w, region+": "); ok {
			out = append(out, rest)
		}
	}
	return out
}

// AccountReadErrors are the warnings that belong to no one region of
// Regions: the account-wide reads (IAM, the region list, the bucket list).
func (f Facts) AccountReadErrors() []string {
	regions := make(map[string]bool, len(f.Regions))
	for _, r := range f.Regions {
		regions[r.Region] = true
	}
	var out []string
	for _, w := range f.Warnings {
		if k, _, ok := strings.Cut(w, ": "); ok && regions[k] {
			continue
		}
		out = append(out, w)
	}
	return out
}

// WithReadErrors is text followed by the read errors in parentheses, or text
// alone when there are none.
func WithReadErrors(text string, errs []string) string {
	if len(errs) == 0 {
		return text
	}
	return text + " (" + strings.Join(errs, "; ") + ")"
}

// ScheduleARN is a schedule's ARN, in region's partition (lagotto#347), as
// are the ARNs of a region's other resources below.
func ScheduleARN(region, accountID, group, name string) string {
	return awsarn.InRegion("scheduler", region, accountID, "schedule/"+group+"/"+name)
}

// ScheduleGroupARN is a schedule group's ARN.
func ScheduleGroupARN(region, accountID, name string) string {
	return awsarn.InRegion("scheduler", region, accountID, "schedule-group/"+name)
}

// TableARN is a table's ARN.
func TableARN(region, accountID, name string) string {
	return awsarn.InRegion("dynamodb", region, accountID, "table/"+name)
}

// BucketARN is a bucket's ARN in partition.
func BucketARN(partition, name string) string { return awsarn.S3(partition, name) }

// IAMARN is the ARN of an IAM role, instance profile or policy (kind "role",
// "instance-profile", "policy") at the root path, in partition.
func IAMARN(partition, accountID, kind, name string) string {
	return awsarn.IAM(partition, accountID, kind+"/"+name)
}

// partition is the partition of f's account: that of an ARN IAM returned for
// one of its account-wide resources, the ones the dependencies built here must
// match; failing that, that of the regions f read (every region an account
// lists is in its partition); aws when it read neither.
func (f Facts) partition() string {
	a := f.Account
	var arns []string
	for _, it := range append(append([]Item{}, a.Roles...), a.AuthorizedRoles...) {
		arns = append(arns, it.ARN)
	}
	for _, p := range append(append([]Profile{}, a.InstanceProfiles...), a.AuthorizedProfiles...) {
		arns = append(arns, p.ARN)
	}
	if a.Policy != nil {
		arns = append(arns, a.Policy.ARN)
	}
	for _, arn := range arns {
		if p, err := awsarn.PartitionOfARN(arn); err == nil {
			return p
		}
	}
	if len(f.Regions) > 0 {
		return awsarn.PartitionOrAWS(f.Regions[0].Region)
	}
	return awsarn.AWS
}

// LaunchScheduleRecorded reports whether a per-launch schedule belongs to a
// scheduled-launch record: it is a recorded schedule name, or one of the
// poller's boundary retries of one (<name>-r<n>, #62). One that does not is an
// orphan nothing lists or cancels. `lagotto doctor`'s launch-schedule check
// (#260) and the footprint both decide it here.
func LaunchScheduleRecorded(schedule string, recorded []string) bool {
	return deploy.LaunchScheduleRecorded(schedule, recorded)
}

// ownership attributes a listed resource by its tags alone (lagotto#329):
// tagged when it carries spore-host:managed-by=lagotto and is not part of
// spore.host's own service (spore-host:role=service), foreign otherwise.
// Its name, which is how most of them were found, says nothing.
func ownership(t map[string]string) fp.Ownership {
	if tags.IsManagedBy(t, Tool) && !tags.IsService(t) {
		return fp.OwnershipTagged
	}
	return fp.OwnershipForeign
}

// serviceOnly reports whether t marks a resource of spore.host's own live
// service (spore-host:role=service) that makes no claim of lagotto's: not
// lagotto's, and not listed (see the package documentation).
func serviceOnly(t map[string]string) bool {
	return tags.IsService(t) && !tags.IsManagedBy(t, Tool)
}

// class applies the one rule above every other: anything tagged permanent is
// permanent.
func class(t map[string]string, c fp.Class) fp.Class {
	if tags.IsPermanent(t) {
		return fp.ClassPermanent
	}
	return c
}

func activeOr(active bool, otherwise fp.Class) fp.Class {
	if active {
		return fp.ClassActive
	}
	return otherwise
}

// Classify builds the footprint report for f: every resource attributed,
// classified and judged by footprint.Deletable, in plan input order (see the
// package documentation), stamped now.
func Classify(f Facts, o Options, now time.Time) *fp.Report {
	o = o.withDefaults()
	rep := fp.NewReport(Tool, f.AccountID, now)
	rep.Warnings = append(rep.Warnings, f.Warnings...)
	acct := f.AccountID
	// The account-wide ARNs a resource depends on are built in the account's
	// partition, so they match the ones IAM returned (lagotto#347): one that
	// did not would leave an active schedule's invoke role unprotected.
	part := f.partition()
	invokeRole := runtimeiam.SchedulerInvokeRoleARN(part, acct)
	// The regional ARNs it builds (for what has none read) are in that
	// partition too: in an ISO partition no region's name gives it.
	inRegion := func(service, region, resource string) string {
		return awsarn.Regional(part, service, region, acct, resource)
	}

	var regional, logGroups []fp.Resource
	tagsUnread := map[string]error{} // ARN -> why its tags are unread (Item.TagsErr)
	add := func(dst *[]fp.Resource, region, typ string, it Item, own fp.Ownership, c fp.Class, deps ...string) {
		if it.TagsErr != nil {
			tagsUnread[it.ARN] = it.TagsErr
		}
		*dst = append(*dst, fp.Resource{
			ARN: it.ARN, Type: typ, Region: region, Scope: it.Tags[tags.Scope], Name: it.Name,
			Ownership: own, Class: class(it.Tags, c), DependsOn: compact(deps), Tags: it.Tags,
		})
	}
	// found adds a resource found by one of lagotto's names (or its tags),
	// attributed by its tags alone; spore.host's own service's is not listed.
	found := func(dst *[]fp.Resource, region, typ string, it Item, c fp.Class, deps ...string) {
		if serviceOnly(it.Tags) {
			return
		}
		add(dst, region, typ, it, ownership(it.Tags), c, deps...)
	}

	anyActive := false
	pollerRoleActive := false
	for i := range f.Regions {
		r := &f.Regions[i]
		reg := r.Region
		active := r.Active()
		anyActive = anyActive || active
		if r.Function != nil && active {
			pollerRoleActive = true
		}

		var tableARNs []string
		scheduledARN := inRegion("dynamodb", reg, "table/"+o.ScheduledTable)
		for _, t := range r.Tables {
			found(&regional, reg, TypeTable, t.Item, activeOr(active, fp.ClassLitter))
			tableARNs = append(tableARNs, t.ARN)
			if t.Name == o.ScheduledTable {
				scheduledARN = t.ARN
			}
		}
		if r.Bucket != nil {
			found(&regional, reg, TypeBucket, *r.Bucket, activeOr(active && r.Function != nil, fp.ClassLitter))
		}
		if r.Topic != nil {
			found(&regional, reg, TypeTopic, *r.Topic, activeOr(active, fp.ClassLitter))
		}
		fnClass := activeOr(active, fp.ClassLitter)
		fnARN := inRegion("lambda", reg, "function:"+deploy.PollerFunctionName)
		if r.Function != nil {
			fnARN = r.Function.ARN
			role := r.FunctionRole
			if role == "" {
				role = runtimeiam.RoleARN(part, acct)
			}
			deps := append([]string{role}, tableARNs...)
			if r.Topic != nil {
				deps = append(deps, r.Topic.ARN)
			}
			if r.LogGroup != nil {
				deps = append(deps, r.LogGroup.ARN)
			}
			found(&regional, reg, TypeFunction, *r.Function, fnClass, deps...)
		}

		// Schedules first, so each group's class can follow theirs.
		groupTags := map[string]map[string]string{}
		groupARN := map[string]string{}
		for _, g := range r.Groups {
			groupTags[g.Name], groupARN[g.Name] = g.Tags, g.ARN
		}
		groupActive := map[string]bool{}
		for _, s := range r.Schedules {
			var c fp.Class
			var deps []string
			switch {
			case s.Group == runtimeiam.TeardownScheduleGroup:
				c = fp.ClassActive // a teardown job still to run
			case s.Name == deploy.PollerScheduleName:
				c = fp.ClassLitter // firing into a function that is gone
				if r.Function != nil {
					c = fnClass
				}
				deps = append(deps, fnARN)
			case deploy.IsLaunchSchedule(s.Name):
				c = activeOr(LaunchScheduleRecorded(s.Name, r.RecordedSchedules), fp.ClassLitter)
				deps = append(deps, scheduledARN)
			default:
				c = fp.ClassLitter
			}
			if s.TargetARN != "" && s.TargetARN != fnARN {
				deps = append(deps, s.TargetARN)
			}
			deps = append(deps, groupARN[s.Group], invokeRole)
			// A schedule carries its group's tags. One in the default group
			// (made before lagotto#324) carries none: it has only lagotto's
			// name, so it is foreign, reported and never deleted, and it
			// still keeps what it depends on (lagotto#329).
			t := groupTags[s.Group]
			if s.Group == schedgroup.Default {
				t = nil
			}
			c = class(t, c)
			groupActive[s.Group] = groupActive[s.Group] || c == fp.ClassActive
			found(&regional, reg, TypeSchedule, Item{ARN: inRegion("scheduler", reg, "schedule/"+s.Group+"/"+s.Name), Name: s.Name, Tags: copyTags(t)}, c, deps...)
		}
		for _, g := range r.Groups {
			found(&regional, reg, TypeScheduleGroup, g, activeOr(groupActive[g.Name], fp.ClassLitter))
		}
		for _, h := range r.Holds {
			found(&regional, reg, TypeCapacityReservation, h, fp.ClassActive)
		}
		for _, j := range r.Jobs {
			found(&regional, reg, TypeTrainingJob, j, fp.ClassActive)
		}
		if r.Stack != nil {
			found(&regional, reg, TypeStack, *r.Stack, fp.ClassLitter)
		}
		if r.LogGroup != nil {
			c := fp.ClassResidue // its function is gone: Lambda recreated it
			if r.Function != nil {
				c = fnClass
			}
			found(&logGroups, reg, TypeLogGroup, *r.LogGroup, c)
		}
	}

	// Account-wide resources serve every region: without all of them, they
	// are in use as far as this footprint can tell.
	known := f.AllRegions && !f.AccountIncomplete
	if !f.AllRegions && (len(f.Account.Roles) > 0 || len(f.Account.InstanceProfiles) > 0 || len(f.Account.AuthorizedProfiles) > 0) {
		rep.Warnings = append(rep.Warnings, "the account-wide IAM resources are classed active: they serve every region, "+
			"and this footprint did not read every region (use --all-regions)")
	}
	everywhereActive := anyActive || !known
	var global []fp.Resource
	for _, p := range f.Account.InstanceProfiles {
		found(&global, Global, TypeInstanceProfile, p.Item, activeOr(everywhereActive, fp.ClassLitter), roleARNs(part, acct, p.Roles)...)
	}
	for _, p := range f.Account.AuthorizedProfiles {
		own := ownership(p.Tags)
		if managedtags.ForeignOwner(p.Tags) != "" {
			// Another tool's ownership tags too (lagotto#341): not lagotto's
			// to delete, whatever lagotto's own tags say.
			own = fp.OwnershipForeign
		}
		// It goes before the poller role, whose policy is how it is found:
		// a profile delete that fails keeps the role (and so the profile
		// findable) for the next run.
		deps := append(roleARNs(part, acct, p.Roles), runtimeiam.RoleARN(part, acct))
		add(&global, Global, TypeInstanceProfile, p.Item, own, activeOr(everywhereActive, fp.ClassLitter), deps...)
	}
	for _, role := range f.Account.Roles {
		var c fp.Class
		switch role.Name {
		case runtimeiam.SchedulerInvokeRoleName:
			c = activeOr(!known, fp.ClassResidue)
		case runtimeiam.RoleName:
			c = activeOr(pollerRoleActive || !known, fp.ClassLitter)
		default:
			c = activeOr(everywhereActive, fp.ClassLitter)
		}
		found(&global, Global, TypeRole, role, c)
	}
	for _, role := range f.Account.AuthorizedRoles {
		add(&global, Global, TypeRole, role, fp.OwnershipForeign, activeOr(everywhereActive, fp.ClassLitter))
	}
	if p := f.Account.Policy; p != nil {
		found(&global, Global, TypePolicy, *p, activeOr(f.Account.PolicyAttachments > 0, fp.ClassLitter))
	}

	rep.Resources = append(append(append(rep.Resources, regional...), global...), logGroups...)
	patterns := Patterns(o)
	stacks := map[string]deploy.StackStates{Global: f.Account.Stacks} // the stack reads, by Region
	for i := range f.Regions {
		stacks[f.Regions[i].Region] = f.Regions[i].Stacks
	}
	for i := range rep.Resources {
		r := &rep.Resources[i]
		// footprint.Deletable holds whatever a stack's tags name (libs#100),
		// and nothing removes those tags: a stack deleted with its resources
		// retained (`deploy --migrate-from-cloudformation`) leaves them for
		// good. A read that found the stack gone releases them.
		r.StackReleased = stackReleased(r.Tags, stacks[r.Region])
		r.Deletable, r.Reason = fp.Deletable(*r, Tool, patterns)
		if err, ok := tagsUnread[r.ARN]; ok {
			// Its tags are unread, not absent (lagotto#417): what the guard
			// said of them (not tagged, so foreign) is not known.
			r.Deletable, r.Reason = false, TagsUnreadReason(err)
		}
		if r.Region == Global {
			if owner := deploy.OwningStack([]map[string]string{r.Tags}, f.Account.Stacks); owner.Owned() {
				r.Deletable, r.Reason = false, StackOwnedReason(owner.Name)
			}
		}
	}
	// The regions a CloudFormation stack owns: any of lagotto's resources
	// there tagged by a stack that is not gone (deploy.OwningStack, the rule
	// `lagotto teardown` and `deploy --teardown` keep too).
	stackRegion := map[string]string{} // region -> the stack that owns it
	for i := range f.Regions {
		rf := &f.Regions[i]
		if owner := deploy.OwningStack(rf.taggedResources(), rf.Stacks); owner.Owned() {
			stackRegion[rf.Region] = owner.Name
		}
	}
	// A region a stack owns is kept whole (lagotto#348): the stack's poller
	// runs, hourly, against the region's tables, bucket and log group too,
	// and its schedule, which carries no tags, fires it. So are the roles it
	// runs as and its schedule assumes, while any such region is left.
	var first string
	for reg := range stackRegion {
		if first == "" || reg < first {
			first = reg
		}
	}
	for i := range rep.Resources {
		r := &rep.Resources[i]
		if stack, ok := stackRegion[r.Region]; ok {
			r.Deletable, r.Reason = false, StackRegionReason(stack)
			continue
		}
		if first != "" && r.Region == Global && r.Type == TypeRole && !IsStackKept(*r) &&
			(r.Name == runtimeiam.RoleName || r.Name == runtimeiam.SchedulerInvokeRoleName) {
			r.Deletable, r.Reason = false, StackRolesReason(stackRegion[first], first)
		}
	}
	return rep
}

// stackReleased is the stack tags name, by its deploy.StackRef.Key (the ID
// when they carry one, as footprint.OwningStack matches it), when states
// says a read found it gone: footprint.Resource.StackReleased. It is "" when
// they name no stack, or its read found it there, or failed (a stack that
// could not be read holds what it tags, as deploy.OwningStack judges it).
func stackReleased(tags map[string]string, states deploy.StackStates) string {
	ref, ok := deploy.TaggedStack(tags)
	if !ok {
		return ""
	}
	if there, read := states[ref.Key()]; read && !there {
		return ref.Key()
	}
	return ""
}

// StackNameTag is the tag CloudFormation puts on what a stack creates (and
// StackIDTag the stack's ARN). Nobody but CloudFormation can set or remove
// either.
const (
	StackNameTag = deploy.StackNameTag
	StackIDTag   = deploy.StackIDTag
)

// StackOwnedReason is why a resource a CloudFormation stack owns is not
// deletable: lagotto removing it would leave the stack broken (lagotto#348,
// now that the template's schedule runs the poller). footprint.Deletable
// holds it too (libs#100), with footprint.StackReason, unless StackReleased
// lets it go; Classify gives an account-wide one this reason instead, and a
// regional one StackRegionReason.
func StackOwnedReason(stack string) string {
	return stackOwnedPrefix + stack + stackOwnedSuffix
}

// StackRegionReason is why everything in a region a stack owns is kept
// (lagotto#348): the stack's poller uses it all.
func StackRegionReason(stack string) string { return deploy.StackRegionReason(stack) }

// StackOfRegionReason is the stack why, a reason a resource is kept, names
// when it is a StackRegionReason.
func StackOfRegionReason(why string) (string, bool) {
	if !strings.HasPrefix(why, stackRegionPrefix) || !strings.HasSuffix(why, stackThenTeardown) {
		return "", false
	}
	return strings.TrimSuffix(strings.TrimPrefix(why, stackRegionPrefix), stackThenTeardown), true
}

// StackRolesReason is why the poller's two roles are kept while a stack's
// poller (in region) is left: it runs as one, and its schedule assumes the
// other.
func StackRolesReason(stack, region string) string {
	return stackRolesPrefix + stack + " deployed in " + region + " uses it" + stackThenTeardown
}

const (
	stackOwnedPrefix  = "owned by CloudFormation stack "
	stackOwnedSuffix  = "; delete the stack to remove it"
	guardStackSuffix  = "; delete or update the stack" // footprint.StackReason's
	stackRegionPrefix = "region deployed by CloudFormation stack "
	stackRolesPrefix  = "the poller CloudFormation stack "
	stackThenTeardown = "; delete the stack, then run `lagotto teardown`"
)

// InUse reports whether the delete guard refuses r only because it is in use
// (class active: footprint.ReasonInUse, libs#99): it goes once idle, unlike
// what the guard refuses on a rule that holds whatever uses it (not
// lagotto's, permanent, a stack's), which it keeps for good.
func InUse(r fp.Resource) bool {
	return !r.Deletable && r.Class == fp.ClassActive && r.Reason == fp.ReasonInUse
}

// IsStackKept reports whether r was kept for a CloudFormation stack
// (StackOwnedReason, StackRegionReason or StackRolesReason, or the delete
// guard's footprint.StackReason): no teardown plans it (PlanTeardown).
func IsStackKept(r fp.Resource) bool {
	if r.Deletable {
		return false
	}
	why := r.Reason
	return strings.HasPrefix(why, stackOwnedPrefix) && (strings.HasSuffix(why, stackOwnedSuffix) || strings.HasSuffix(why, guardStackSuffix)) ||
		(strings.HasPrefix(why, stackRegionPrefix) || strings.HasPrefix(why, stackRolesPrefix)) && strings.HasSuffix(why, stackThenTeardown)
}

// tagsUnreadPrefix begins TagsUnreadReason.
const tagsUnreadPrefix = "its tags could not be read, so it is not known to be lagotto's: "

// TagsUnreadReason is why a resource whose tags could not be read
// (Item.TagsErr) is not deletable (lagotto#417): whether it is lagotto's,
// and whether a stack owns it, is not known. err says why, and what is
// needed to read them: the poller function's, lambda:ListTags
// (deploy.FunctionTagsNeedListTags).
func TagsUnreadReason(err error) string { return tagsUnreadPrefix + err.Error() }

// TagsUnread reports whether r is kept because its tags could not be read
// (TagsUnreadReason). Its region's read is incomplete too, which blocks what
// would act on it; it is not known to be another's, or lagotto's.
func TagsUnread(r fp.Resource) bool {
	return !r.Deletable && strings.HasPrefix(r.Reason, tagsUnreadPrefix)
}

func roleARNs(partition, acct string, names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = IAMARN(partition, acct, "role", n)
	}
	return out
}

// compact drops empty and repeated ARNs, keeping the first of each.
func compact(arns []string) []string {
	var out []string
	seen := map[string]bool{}
	for _, a := range arns {
		if a != "" && !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	return out
}

func copyTags(t map[string]string) map[string]string {
	if t == nil {
		return nil
	}
	out := make(map[string]string, len(t))
	for k, v := range t {
		out[k] = v
	}
	return out
}

// Summary counts a report's resources by class, for a one-line summary.
func Summary(rep *fp.Report) map[fp.Class]int {
	out := map[fp.Class]int{}
	for _, r := range rep.Resources {
		out[r.Class]++
	}
	return out
}
