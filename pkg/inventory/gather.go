package inventory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/spore-host/lagotto/pkg/awsarn"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// Source reads what lagotto has in an account. AWSSource is the real one;
// tests fake it.
type Source interface {
	ArtifactBucketLister
	// EnabledRegions lists every region enabled for the account.
	EnabledRegions(ctx context.Context) ([]string, error)
	// Region reads one region.
	Region(region string) RegionSource
	// Account reads the account-wide (IAM) resources.
	Account() AccountSource
}

// Activity is what a region's tables say is in use.
type Activity struct {
	ActiveWatches int
	ArmedLaunches int
	// Recorded are the schedule names the scheduled-launch records hold.
	Recorded []string
}

// RegionSource reads one region. Each method returns nil (or empty) and a nil
// error for what is not there; an error means it could not be read.
type RegionSource interface {
	// Tables returns those of o's tables that exist, with their record
	// counts.
	Tables(ctx context.Context, o Options) ([]Table, error)
	Activity(ctx context.Context, watchesTable, scheduledTable string) (Activity, error)
	// Poller returns the poller Lambda and its execution role ARN.
	Poller(ctx context.Context) (*Item, string, error)
	Topic(ctx context.Context) (*Item, error)
	LogGroup(ctx context.Context) (*Item, error)
	// ScheduleGroups returns those of deploy.ScheduleGroups that exist.
	ScheduleGroups(ctx context.Context) ([]Item, error)
	// Schedules returns every schedule in lagotto's groups and every
	// lagotto-* one in the default group.
	Schedules(ctx context.Context) ([]Schedule, error)
	// TeardownJobs returns the schedules in the lagotto-teardown group: the
	// poller's pending one-shot teardown jobs, which the account-wide
	// teardown re-checks before each delete (one list, of the three
	// Schedules makes).
	TeardownJobs(ctx context.Context) ([]Schedule, error)
	Holds(ctx context.Context) ([]Item, error)
	Jobs(ctx context.Context) ([]Item, error)
	LegacyStack(ctx context.Context, name string) (*Item, error)
	// BucketTags returns the tags of the region's default artifact bucket.
	BucketTags(ctx context.Context, region, accountID string) (map[string]string, error)
}

// AccountSource reads the account-wide resources.
type AccountSource interface {
	// Role returns the role, or nil when there is none.
	Role(ctx context.Context, name string) (*Item, error)
	// InstanceProfilesForRole returns every profile holding the role.
	InstanceProfilesForRole(ctx context.Context, role string) ([]Profile, error)
	// InstanceProfile returns the profile, or nil when there is none.
	InstanceProfile(ctx context.Context, name string) (*Profile, error)
	// AuthorizedRoles are the instance roles the poller policy authorizes.
	AuthorizedRoles(ctx context.Context) ([]string, error)
	// TaggedInstanceProfiles are the instance profiles setup made and
	// tagged (lagotto:managed=instance-profile), other than lagotto's own
	// instance role's: how an authorized role's profile is still found
	// once the poller role, whose policy names the roles, is gone.
	TaggedInstanceProfiles(ctx context.Context) ([]Profile, error)
	// CLIPolicy returns lagotto-cli-user and how many principals it is
	// attached to, or nil when there is none.
	CLIPolicy(ctx context.Context) (*Item, int32, error)
}

// Scope is which regions Gather reads.
type Scope struct {
	// AllRegions reads every region enabled for the account. Otherwise
	// Regions are read.
	AllRegions bool
	Regions    []string
}

// MaxParallelRegions bounds how many regions are read at once: Gather's
// region reads, and the account-wide teardown's re-checks of every region
// (lagotto#393). It is above the region count of any partition, so every
// enabled region is read at once. That adds no load to any endpoint: each
// region's reads go to that region's own endpoints, and the bound caps only
// the goroutines and connections. (Eight at a time, the 17 regions AWS
// enables by default took three rounds, 13 s; all at once, they take one,
// the slowest region's time.)
const MaxParallelRegions = 64

// Gather reads lagotto's footprint in the account: the regions of scope, then
// the artifact buckets of those regions, and alongside them the account-wide
// resources. What cannot be read is a warning in Facts; a region with any
// such warning is classed active throughout (Region.ActivityUnknown), and so
// are the account-wide resources when one of them could not be read. Only
// failing to list the regions is an error.
//
// The account-wide (IAM) reads stay one at a time, as before: IAM's limits
// are the account's, shared by every caller in it. They go to IAM's endpoint,
// not the regions', so they run alongside the region reads (lagotto#393), and
// a footprint takes about the longer of the two rather than their sum.
func Gather(ctx context.Context, src Source, accountID string, scope Scope, o Options) (Facts, error) {
	o = o.withDefaults()
	f := Facts{AccountID: accountID, AllRegions: scope.AllRegions}
	regions := scope.Regions
	if scope.AllRegions {
		var err error
		if regions, err = src.EnabledRegions(ctx); err != nil {
			return f, fmt.Errorf("list the account's regions: %w", err)
		}
	}
	if len(regions) == 0 {
		return f, fmt.Errorf("no region to read")
	}
	regions = append([]string(nil), regions...)
	sort.Strings(regions)

	// The account-wide resources, alongside the regions; their warnings
	// follow the regions' as before, and a panic in them is Gather's own, as
	// it was when they were read here.
	var account Account
	var accountIncomplete bool
	var accountWarnings []string
	var accountPanic any
	accountDone := make(chan struct{})
	go func() {
		defer close(accountDone)
		defer func() { accountPanic = recover() }()
		account, accountIncomplete, accountWarnings = gatherAccount(ctx, src.Account(), nil)
		account.Stacks, accountWarnings = gatherStacks(ctx, src, account, accountWarnings)
	}()

	f.Regions = make([]Region, len(regions))
	warnings := make([][]string, len(regions))
	unsent := make([]bool, len(regions)) // a read failed before AWS answered
	var wg sync.WaitGroup
	sem := make(chan struct{}, MaxParallelRegions)
	for i, region := range regions {
		wg.Add(1)
		go func(i int, region string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			f.Regions[i], warnings[i], unsent[i] = gatherRegionSafely(ctx, src, region, o)
		}(i, region)
	}
	wg.Wait()
	// A region with a read that never reached AWS is read once more, now that
	// the others are done (lagotto#398). On a cold DNS cache a footprint's
	// first burst of lookups, two hundred or more at once across the regions,
	// can fail one ("lookup api.sagemaker.ap-northeast-1.amazonaws.com: no such
	// host"), which the SDK does not retry. Counting that region unreadable is
	// the safe answer, but it blocked the last mile's whole account-wide
	// teardown until its next run, hours later, every time the cache was cold.
	// A read AWS answered, even with an error, is not repeated: AccessDenied
	// would only be answered again.
	var again []int
	for i := range regions {
		if unsent[i] {
			again = append(again, i)
		}
	}
	for _, i := range again {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			f.Regions[i], warnings[i], _ = gatherRegionSafely(ctx, src, regions[i], o)
		}(i)
	}
	wg.Wait()
	for _, w := range warnings {
		f.Warnings = append(f.Warnings, w...)
	}

	// The artifact buckets, with doctor's own reader (#264): one account-wide
	// listing, kept to the regions read.
	byRegion := map[string]*Region{}
	for i := range f.Regions {
		byRegion[f.Regions[i].Region] = &f.Regions[i]
	}
	buckets, err := GatherArtifactBuckets(ctx, accountID, regionFilter{src, byRegion}, factsProbe{src, byRegion}, true)
	if err != nil {
		f.Warnings = append(f.Warnings, fmt.Sprintf("could not list the artifact buckets (s3:ListAllMyBuckets): %v", err))
	}
	for _, b := range buckets {
		r := byRegion[b.Region]
		if b.Err != nil {
			f.Warnings = append(f.Warnings, fmt.Sprintf("%s: could not read artifact bucket %s: %v", b.Region, b.Name, b.Err))
			r.ActivityUnknown = true
			continue
		}
		r.Bucket = &Item{ARN: BucketARN(awsarn.PartitionOrAWS(b.Region), b.Name), Name: b.Name, Tags: b.Tags}
	}

	for i := range f.Regions {
		r := &f.Regions[i]
		var w []string
		r.Stacks, w = gatherRegionStacks(ctx, src.Region(r.Region), r)
		f.Warnings = append(f.Warnings, w...)
	}

	<-accountDone
	if accountPanic != nil {
		panic(accountPanic)
	}
	f.Account, f.AccountIncomplete = account, accountIncomplete
	f.Warnings = append(f.Warnings, accountWarnings...)
	return f, nil
}

// gatherRegionStacks reads each CloudFormation stack r's resources'
// StackNameTag names, in r's region, whatever its name (lagotto#348): one
// DescribeStacks each, by ID when the tags carry one. A stack that cannot be
// read is left out, so the region stays its (deploy.OwningStack).
func gatherRegionStacks(ctx context.Context, rs RegionSource, r *Region) (deploy.StackStates, []string) {
	var stacks deploy.StackStates
	var warnings []string
	tried := map[string]bool{}
	for _, t := range r.taggedResources() {
		ref, ok := deploy.TaggedStack(t)
		if !ok || tried[ref.Key()] {
			continue
		}
		tried[ref.Key()] = true
		st, err := rs.LegacyStack(ctx, ref.Key())
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("%s: could not read CloudFormation stack %s, whose tags lagotto's resources there carry: %v", r.Region, ref.Key(), err))
			continue
		}
		if stacks == nil {
			stacks = deploy.StackStates{}
		}
		stacks[ref.Key()] = st != nil
	}
	return stacks, warnings
}

// gatherStacks reads each CloudFormation stack an account-wide resource's
// StackIDTag names, in the stack's own region, whether or not Gather read
// that region (lagotto#348): one DescribeStacks by ID each. A stack that
// cannot be read is left out, so what it tags stays its
// (deploy.OwningStack).
func gatherStacks(ctx context.Context, src Source, a Account, warnings []string) (deploy.StackStates, []string) {
	items := append(append([]Item(nil), a.Roles...), a.AuthorizedRoles...)
	for _, p := range append(append([]Profile(nil), a.InstanceProfiles...), a.AuthorizedProfiles...) {
		items = append(items, p.Item)
	}
	if a.Policy != nil {
		items = append(items, *a.Policy)
	}
	var stacks deploy.StackStates
	tried := map[string]bool{}
	for _, it := range items {
		ref, ok := deploy.TaggedStack(it.Tags)
		id := ref.ID
		if !ok || id == "" || tried[id] {
			continue // with no stack ID, no region to read it in: it stays the stack's
		}
		tried[id] = true
		parts := strings.Split(id, ":")
		if len(parts) < 6 || parts[3] == "" {
			warnings = append(warnings, fmt.Sprintf("global: %s's %s tag %q names no region", it.Name, StackIDTag, id))
			continue
		}
		st, err := src.Region(parts[3]).LegacyStack(ctx, id)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("global: could not read CloudFormation stack %s (%s's %s): %v", id, it.Name, StackIDTag, err))
			continue
		}
		if stacks == nil {
			stacks = deploy.StackStates{}
		}
		stacks[id] = st != nil
	}
	return stacks, warnings
}

// gatherRegionSafely is gatherRegion on src's region, with a panic outside
// its reads (in src.Region, say) a failure to read the region, as a panic in
// one of them is a failure of that read: on a goroutine of its own, a panic
// would end the command after its output (lagotto#393).
//
// unsent reports that a read failed before AWS answered it (sendFailed), so
// reading the region again may succeed; a panic is not.
func gatherRegionSafely(ctx context.Context, src Source, region string, o Options) (r Region, warnings []string, unsent bool) {
	var err error
	defer func() {
		if err != nil {
			r = Region{Region: region, ActivityUnknown: true}
			warnings = []string{fmt.Sprintf("%s: could not read the region: %v", region, err)}
			unsent = false
		}
	}()
	defer recovered(&err)
	return gatherRegion(ctx, src.Region(region), region, o)
}

// recovered makes a panic in a read the read's error. It must be deferred
// directly.
func recovered(err *error) {
	if p := recover(); p != nil {
		*err = fmt.Errorf("internal error (a panic, recovered): %v", p)
	}
}

// gatherRegion reads one region. Any failure makes the region's activity
// unknown, so nothing in it is classed removable on a partial read; a read
// that panics has failed.
//
// Its reads go to different services' endpoints (DynamoDB, Lambda, SNS,
// CloudWatch Logs, Scheduler, EC2, SageMaker, CloudFormation), so they run at
// once (lagotto#393), each read's own requests one after another as before,
// and the activity after the tables it is read from: a region takes about
// its longest read rather than the sum of them. What they found, and what
// failed, are applied in the order they were read before.
func gatherRegion(ctx context.Context, rs RegionSource, region string, o Options) (Region, []string, bool) {
	r := Region{Region: region}
	var warnings []string
	unsent := false
	fail := func(what string, err error) bool {
		if err == nil {
			return false
		}
		warnings = append(warnings, fmt.Sprintf("%s: could not read %s: %v", region, what, err))
		r.ActivityUnknown = true
		unsent = unsent || sendFailed(err)
		return true
	}
	var (
		act                                                   Activity
		actRead                                               bool
		tablesErr, actErr, fnErr, topicErr, logErr, groupsErr error
		schedulesErr, holdsErr, jobsErr, stackErr             error
		wg                                                    sync.WaitGroup
	)
	read := func(err *error, f func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer recovered(err)
			f()
		}()
	}
	read(&tablesErr, func() {
		r.Tables, tablesErr = rs.Tables(ctx, o)
		present := map[string]bool{}
		for _, t := range r.Tables {
			present[t.Name] = true
		}
		if len(r.Tables) > 0 || tablesErr != nil {
			watches, scheduled := o.WatchesTable, o.ScheduledTable
			if !present[watches] && tablesErr == nil {
				watches = ""
			}
			if !present[scheduled] && tablesErr == nil {
				scheduled = ""
			}
			actRead = true
			func() {
				defer recovered(&actErr)
				act, actErr = rs.Activity(ctx, watches, scheduled)
			}()
		}
	})
	read(&fnErr, func() { r.Function, r.FunctionRole, fnErr = rs.Poller(ctx) })
	read(&topicErr, func() { r.Topic, topicErr = rs.Topic(ctx) })
	read(&logErr, func() { r.LogGroup, logErr = rs.LogGroup(ctx) })
	read(&groupsErr, func() { r.Groups, groupsErr = rs.ScheduleGroups(ctx) })
	read(&schedulesErr, func() { r.Schedules, schedulesErr = rs.Schedules(ctx) })
	read(&holdsErr, func() { r.Holds, holdsErr = rs.Holds(ctx) })
	read(&jobsErr, func() { r.Jobs, jobsErr = rs.Jobs(ctx) })
	read(&stackErr, func() { r.Stack, stackErr = rs.LegacyStack(ctx, o.StackName) })
	wg.Wait()

	fail("lagotto's tables", tablesErr)
	if actRead && !fail("the active watches and scheduled launches", actErr) {
		r.ActiveWatches, r.ArmedLaunches, r.RecordedSchedules = act.ActiveWatches, act.ArmedLaunches, act.Recorded
	}
	fail("the poller "+deploy.PollerFunctionName, fnErr)
	if r.Function != nil {
		// Found, but its tags unread (lagotto#417): as for a topic whose
		// tags cannot be read, the region's read is incomplete.
		fail("the tags of the poller "+deploy.PollerFunctionName, r.Function.TagsErr)
	}
	fail("the topic "+deploy.AlertsTopicName, topicErr)
	fail("the log group "+deploy.PollerLogGroupName, logErr)
	fail("the schedule groups", groupsErr)
	fail("the schedules", schedulesErr)
	fail("the capacity reservations lagotto holds", holdsErr)
	fail("the SageMaker training jobs", jobsErr)
	fail("the legacy CloudFormation stack "+o.StackName, stackErr)
	return r, warnings, unsent
}

// sendFailed reports that err is a request that failed before AWS answered
// it: a DNS lookup, a connection or a TLS handshake that failed. The SDK
// wraps every such failure in a smithyhttp.RequestSendError; an error AWS
// returned (AccessDenied, throttling) is not one.
func sendFailed(err error) bool {
	var send *smithyhttp.RequestSendError
	return errors.As(err, &send)
}

// gatherAccount reads the account-wide resources. incomplete reports that one
// could not be read.
func gatherAccount(ctx context.Context, as AccountSource, warnings []string) (Account, bool, []string) {
	var a Account
	incomplete := false
	fail := func(what string, err error) bool {
		if err == nil {
			return false
		}
		warnings = append(warnings, fmt.Sprintf("global: could not read %s: %v", what, err))
		incomplete = true
		return true
	}
	for _, name := range runtimeiam.LagottoRoles {
		role, err := as.Role(ctx, name)
		if !fail("IAM role "+name, err) && role != nil {
			a.Roles = append(a.Roles, *role)
		}
	}
	profiles, err := as.InstanceProfilesForRole(ctx, runtimeiam.InstanceRoleName)
	if !fail("the instance profiles of "+runtimeiam.InstanceRoleName, err) {
		a.InstanceProfiles = profiles
	}
	authorized, err := as.AuthorizedRoles(ctx)
	if !fail("the authorized instance roles (the poller policy)", err) {
		for _, name := range authorized {
			if name == runtimeiam.InstanceRoleName {
				continue
			}
			role, err := as.Role(ctx, name)
			if !fail("authorized role "+name, err) && role != nil {
				a.AuthorizedRoles = append(a.AuthorizedRoles, *role)
			}
			p, err := as.InstanceProfile(ctx, name)
			if !fail("instance profile "+name, err) && p != nil {
				a.AuthorizedProfiles = append(a.AuthorizedProfiles, *p)
			}
		}
	}
	a.Policy, a.PolicyAttachments, err = as.CLIPolicy(ctx)
	fail("IAM policy lagotto-cli-user", err)
	// With the poller role gone, its policy names no authorized role: a
	// profile setup made for one (left by a teardown that stopped) is found
	// by setup's tag, while anything else account-wide of lagotto's is left
	// (after a full teardown, nothing is listed).
	hasPollerRole := false
	for _, r := range a.Roles {
		hasPollerRole = hasPollerRole || r.Name == runtimeiam.RoleName
	}
	if !hasPollerRole && (len(a.Roles) > 0 || len(a.InstanceProfiles) > 0 || a.Policy != nil) {
		tagged, err := as.TaggedInstanceProfiles(ctx)
		if !fail("the instance profiles setup tagged", err) {
			known := map[string]bool{}
			for _, p := range a.AuthorizedProfiles {
				known[p.Name] = true
			}
			for _, p := range tagged {
				if !known[p.Name] && p.Name != runtimeiam.InstanceRoleName {
					a.AuthorizedProfiles = append(a.AuthorizedProfiles, p)
				}
			}
		}
	}
	return a, incomplete, warnings
}

// regionFilter lists the artifact buckets of the regions read only.
type regionFilter struct {
	ArtifactBucketLister
	read map[string]*Region
}

func (l regionFilter) ArtifactBucketRegions(ctx context.Context, accountID string) ([]string, error) {
	all, err := l.ArtifactBucketLister.ArtifactBucketRegions(ctx, accountID)
	var out []string
	for _, r := range all {
		if l.read[r] != nil {
			out = append(out, r)
		}
	}
	return out, err
}

// factsProbe answers the bucket probe from what the region read found.
type factsProbe struct {
	src  Source
	read map[string]*Region
}

func (p factsProbe) PollerExists(_ context.Context, region string) (bool, error) {
	return p.read[region].Function != nil, nil
}

func (p factsProbe) BucketTags(ctx context.Context, region, accountID string) (map[string]string, error) {
	return p.src.Region(region).BucketTags(ctx, region, accountID)
}

// ArtifactBucket is one default-named lagotto-lambda-<account>-<region>
// bucket and what is known about its region.
type ArtifactBucket struct {
	Region string
	Name   string
	// Poller is whether the poller Lambda exists in Region.
	Poller bool
	// Managed is whether the bucket carries lagotto's lagotto:managed=cli
	// tag, which is what lets `deploy --teardown` delete it, and Tags are all
	// of its tags. Read for an orphan, or for every bucket when asked.
	Managed bool
	Tags    map[string]string
	// Err is a failed poller or tag lookup; the bucket is then unclassified.
	Err error
}

// Orphan reports whether the bucket is in a region with no poller: left by a
// `deploy --teardown` from before #264, or by a deploy that never finished.
func (b ArtifactBucket) Orphan() bool { return b.Err == nil && !b.Poller }

// ArtifactBucketLister lists the regions of the account's default-named
// artifact buckets; *deploy.Deployer satisfies it.
type ArtifactBucketLister interface {
	ArtifactBucketRegions(ctx context.Context, accountID string) ([]string, error)
}

// ArtifactBucketProbe reports, for one region, whether the poller exists and
// the tags of that region's bucket.
type ArtifactBucketProbe interface {
	PollerExists(ctx context.Context, region string) (bool, error)
	BucketTags(ctx context.Context, region, accountID string) (map[string]string, error)
}

// GatherArtifactBuckets reads every default-named artifact bucket of the
// account and its region's poller. A bucket's tags are read when it is an
// orphan, or for every bucket with everyTag. It is the one reader of the
// buckets: `lagotto doctor`'s orphan-bucket check (#264) and the footprint
// both use it.
func GatherArtifactBuckets(ctx context.Context, accountID string, lister ArtifactBucketLister, probe ArtifactBucketProbe, everyTag bool) ([]ArtifactBucket, error) {
	regions, err := lister.ArtifactBucketRegions(ctx, accountID)
	var buckets []ArtifactBucket
	for _, r := range regions {
		b := ArtifactBucket{Region: r, Name: deploy.DefaultBucketName(accountID, r)}
		b.Poller, b.Err = probe.PollerExists(ctx, r)
		if b.Err == nil && (!b.Poller || everyTag) {
			b.Tags, b.Err = probe.BucketTags(ctx, r, accountID)
			b.Managed = b.Tags[deploy.ManagedTagKey] == deploy.ManagedTagValue
		}
		buckets = append(buckets, b)
	}
	return buckets, err
}
