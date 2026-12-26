package cmd

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/spore-host/libs/lastmile"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// The latency model of the lazy last mile in an account with the 17 regions
// AWS enables by default (lagotto#393, from the libs#79 pre-flight, dev
// account, 2026-12-26). Every AWS call the last mile makes is answered by an
// in-memory fake after the time that call takes from a laptop, so the hook
// runs its real code (lastmile.Run, inventory.Gather, the account-wide
// teardown's checks, probes, claim and deletes) against real deadlines.
//
// The latencies are the live ones:
//
//   - A lifecycle call (DynamoDB) takes lmCallLatency[region]: 0.2 s in the
//     US, up to 0.36 s in Asia, so that lastmile.Run's sweep (a GetItem and a
//     Scan in each region, then the global item) takes about the 9.25 s it
//     took live, at 0.4-0.72 s a region (live: 0.4-0.8 s).
//   - A footprint read is one call per AWS request the real reader makes
//     (lmRegionCalls: 14 in an empty region), each lmGatherFactor times a
//     lifecycle call there (they reach a dozen services' endpoints, each
//     cold), so that a gather of the 17 regions 8 at a time, then the
//     account's IAM, takes about 13 s (live: 12.9-13.8 s).
//   - An IAM call takes lmIAMLatency (0.2 s), as us-east-1's do: the 4.7 s
//     a one-region footprint took live is about 22 such calls plus the CLI's
//     start. Each probe and each delete is the number of IAM calls the real
//     one makes (lmProbeCalls, lmDeleteCalls).
//
// The account is cycle A's, after the poller removed its region: the global
// item ACTIVE from a deploy long past its grace, spawn's global item beside
// it, no regional item, and the documented six left (the poller role, the
// invoke role, lagotto-instance-role and its profile, the lagotto-cli-user
// policy, and us-east-1's lagotto-teardown group).

// lmAWSDefaultRegions are the 17 regions AWS enables for a new account.
var lmAWSDefaultRegions = []string{
	"ap-northeast-1", "ap-northeast-2", "ap-northeast-3", "ap-south-1", "ap-southeast-1", "ap-southeast-2",
	"ca-central-1", "eu-central-1", "eu-north-1", "eu-west-1", "eu-west-2", "eu-west-3",
	"sa-east-1", "us-east-1", "us-east-2", "us-west-1", "us-west-2",
}

// lmCallLatency is one lifecycle (DynamoDB) call's time in each region.
var lmCallLatency = map[string]time.Duration{
	"us-east-1": 200 * time.Millisecond, "us-east-2": 200 * time.Millisecond,
	"us-west-1": 200 * time.Millisecond, "us-west-2": 200 * time.Millisecond,
	"ca-central-1": 220 * time.Millisecond,
	"eu-west-1":    260 * time.Millisecond, "eu-west-2": 260 * time.Millisecond, "eu-west-3": 270 * time.Millisecond,
	"eu-central-1": 270 * time.Millisecond, "eu-north-1": 280 * time.Millisecond,
	"ap-northeast-1": 300 * time.Millisecond, "ap-northeast-2": 320 * time.Millisecond, "ap-northeast-3": 310 * time.Millisecond,
	"ap-southeast-1": 340 * time.Millisecond, "ap-southeast-2": 320 * time.Millisecond, "ap-south-1": 360 * time.Millisecond,
	"sa-east-1": 300 * time.Millisecond,
}

// lmGatherFactor is how much longer a footprint call takes than a lifecycle
// call in the same region.
const lmGatherFactor = 1.15

// lmIAMLatency is one IAM call's time (IAM's endpoint is in us-east-1).
const lmIAMLatency = 200 * time.Millisecond

// lmRegionCalls is how many AWS requests each of a region's footprint reads
// makes in a region holding nothing (inventory.awsRegion): a DescribeTable
// per table, GetFunction, GetTopicAttributes, DescribeLogGroups, a
// GetScheduleGroup per group (and its tags when there is one), a
// ListSchedules per group and the default group's, and one each for the
// holds, the training jobs and the legacy stack.
var lmRegionCalls = map[string]int{
	"Tables": 3, "Activity": 2, "Poller": 1, "Topic": 1, "LogGroup": 1,
	"ScheduleGroups": len(deploy.ScheduleGroups), "Schedules": len(deploy.ScheduleGroups) + 1,
	"TeardownJobs": 1, "Holds": 1, "Jobs": 1, "LegacyStack": 1, "BucketTags": 1,
}

// lmProbeCalls and lmDeleteCalls are the IAM (or, for the group, Scheduler)
// requests each probe and each delete makes: runtimeiam.CanDeleteRole's
// five, and deleteRole's list, inline-policy delete, list and delete; and so
// on.
var (
	lmProbeCalls  = map[string]int{"role": 5, "profile": 3, "policy": 5, "group": 2}
	lmDeleteCalls = map[string]int{"role": 4, "profile": 3, "policy": 4, "group": 2}
)

// lmSleep waits d, or until ctx ends, and then returns ctx's error, as an
// SDK call cut off by its context does.
func lmSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// lmLatencyModel is the account at its live latencies.
type lmLatencyModel struct {
	t      *testing.T
	w      *lmWorld
	tables map[string]*lifecycletest.Fake
	src    *inventorytest.Source

	mu      sync.Mutex
	gathers []time.Duration
	deleted []string
	probed  []string
}

func (m *lmLatencyModel) call(region string) time.Duration { return lmCallLatency[region] }

func (m *lmLatencyModel) footprintCall(region string, n int) time.Duration {
	return time.Duration(float64(n) * lmGatherFactor * float64(lmCallLatency[region]))
}

// newLatencyModel installs the model in w's seams, with reap switched on.
func newLatencyModel(t *testing.T, w *lmWorld) *lmLatencyModel {
	t.Helper()
	m := &lmLatencyModel{t: t, w: w, tables: map[string]*lifecycletest.Fake{}}
	for _, r := range lmAWSDefaultRegions {
		m.tables[r] = lifecycletest.New()
	}
	w.regions = append([]string(nil), lmAWSDefaultRegions...)
	m.src = inventorytest.New(lmAWSDefaultRegions...)
	m.src.SetAccount(inventorytest.Account(lmAccount))
	m.src.SetRegion(inventory.Region{Region: lmEast, Groups: []inventory.Item{{
		ARN: inventory.ScheduleGroupARN(lmEast, lmAccount, runtimeiam.TeardownScheduleGroup), Name: runtimeiam.TeardownScheduleGroup,
		Tags: inventorytest.Tags(lmEast)}}})

	restoreVar := func(p *func(aws.Config, string) inventory.Source) {
		old := *p
		t.Cleanup(func() { *p = old })
	}
	restoreVar(&accountWideSource)
	oldClient := newLifecycleClient
	t.Cleanup(func() { newLifecycleClient = oldClient })

	lastMileReap = true
	lastMileBudget = lastmile.DefaultBudget
	lastMileRegions = func(ctx context.Context, _ aws.Config, _ string) ([]string, error) {
		if err := lmSleep(ctx, m.call(lmEast)); err != nil { // DescribeRegions
			return nil, err
		}
		return append([]string(nil), lmAWSDefaultRegions...), nil
	}
	w.api = func(region string) lifecycle.API { return lmTable{Fake: m.tables[region], d: m.call(region)} }
	newLifecycleClient = func(_ aws.Config, owner string) (*lifecycle.Client, error) {
		return lifecycle.New(lifecycle.Options{
			DynamoDB:      func(r string) (lifecycle.API, error) { return lmTable{Fake: m.tables[r], d: m.call(r)}, nil },
			ControlRegion: lmEast, Owner: owner, Now: w.clock,
		})
	}
	accountWideSource = func(aws.Config, string) inventory.Source { return m.source() }
	gatherFootprint = func(ctx context.Context, _ aws.Config, account string, scope inventory.Scope) (inventory.Facts, error) {
		start := time.Now()
		f, err := inventory.Gather(ctx, m.source(), account, scope, footprintOptions())
		m.mu.Lock()
		m.gathers = append(m.gathers, time.Since(start))
		m.mu.Unlock()
		return f, err
	}
	lastMileDeleters = func(aws.Config, string) inventory.Deleters {
		return inventory.Deleters{AccountID: lmAccount,
			Region:  func(r string) inventory.RegionDeleter { return lmRegionDeleter{m: m, region: r} },
			Account: lmAccountDeleter{m: m}}
	}

	// The global item: ACTIVE from a deploy whose mark ended past the grace
	// (cycle A: set up and deployed, then the poller removed its region),
	// and spawn's global item in the same table.
	creator := func(owner string) *lifecycle.Client {
		c, err := lifecycle.New(lifecycle.Options{
			DynamoDB:      func(r string) (lifecycle.API, error) { return m.tables[r], nil },
			ControlRegion: lmEast, Owner: owner, Now: w.clock,
		})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	past := idle.DefaultGrace + idle.CreatorMarkBound + time.Hour
	w.advance(-past)
	if err := idle.MarkActive(context.Background(), creator("an earlier deploy"), lifecycle.ScopeGlobal, "deploy"); err != nil {
		t.Fatal(err)
	}
	if err := creator("spawn").MarkActive(context.Background(), tags.ToolSpawn, lifecycle.ScopeGlobal); err != nil {
		t.Fatal(err)
	}
	w.advance(past)
	return m
}

func (m *lmLatencyModel) source() inventory.Source { return lmSource{Source: m.src, m: m} }

func (m *lmLatencyModel) record(list *[]string, what string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	*list = append(*list, what)
}

// lmTable is a region's lifecycle table, each call lmCallLatency long.
type lmTable struct {
	*lifecycletest.Fake
	d time.Duration
}

func (t lmTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, o ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.GetItem(ctx, in, o...)
}

func (t lmTable) Scan(ctx context.Context, in *dynamodb.ScanInput, o ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.Scan(ctx, in, o...)
}

func (t lmTable) DescribeTable(ctx context.Context, in *dynamodb.DescribeTableInput, o ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.DescribeTable(ctx, in, o...)
}

func (t lmTable) CreateTable(ctx context.Context, in *dynamodb.CreateTableInput, o ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.CreateTable(ctx, in, o...)
}

func (t lmTable) DeleteTable(ctx context.Context, in *dynamodb.DeleteTableInput, o ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.DeleteTable(ctx, in, o...)
}

func (t lmTable) PutItem(ctx context.Context, in *dynamodb.PutItemInput, o ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.PutItem(ctx, in, o...)
}

func (t lmTable) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, o ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.UpdateItem(ctx, in, o...)
}

func (t lmTable) DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, o ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.DeleteItem(ctx, in, o...)
}

func (t lmTable) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, o ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if err := lmSleep(ctx, t.d); err != nil {
		return nil, err
	}
	return t.Fake.TransactWriteItems(ctx, in, o...)
}

// lmSource is the account's footprint at its live latencies.
type lmSource struct {
	*inventorytest.Source
	m *lmLatencyModel
}

func (s lmSource) EnabledRegions(ctx context.Context) ([]string, error) {
	if err := lmSleep(ctx, s.m.call(lmEast)); err != nil { // DescribeRegions
		return nil, err
	}
	return s.Source.EnabledRegions(ctx)
}

func (s lmSource) ArtifactBucketRegions(ctx context.Context, acct string) ([]string, error) {
	if err := lmSleep(ctx, s.m.footprintCall(lmEast, 1)); err != nil { // ListBuckets
		return nil, err
	}
	return s.Source.ArtifactBucketRegions(ctx, acct)
}

func (s lmSource) Region(r string) inventory.RegionSource {
	return lmRegion{RegionSource: s.Source.Region(r), m: s.m, region: r}
}

func (s lmSource) Account() inventory.AccountSource {
	return lmAccountSource{AccountSource: s.Source.Account()}
}

// lmRegion is one region's footprint reads, each as many calls as the real
// reader makes (lmRegionCalls).
type lmRegion struct {
	inventory.RegionSource
	m      *lmLatencyModel
	region string
}

func (r lmRegion) wait(ctx context.Context, method string, extra int) error {
	return lmSleep(ctx, r.m.footprintCall(r.region, lmRegionCalls[method]+extra))
}

func (r lmRegion) Tables(ctx context.Context, o inventory.Options) ([]inventory.Table, error) {
	if err := r.wait(ctx, "Tables", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.Tables(ctx, o)
}

func (r lmRegion) Activity(ctx context.Context, watches, scheduled string) (inventory.Activity, error) {
	if err := r.wait(ctx, "Activity", 0); err != nil {
		return inventory.Activity{}, err
	}
	return r.RegionSource.Activity(ctx, watches, scheduled)
}

func (r lmRegion) Poller(ctx context.Context) (*inventory.Item, string, error) {
	if err := r.wait(ctx, "Poller", 0); err != nil {
		return nil, "", err
	}
	return r.RegionSource.Poller(ctx)
}

func (r lmRegion) Topic(ctx context.Context) (*inventory.Item, error) {
	if err := r.wait(ctx, "Topic", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.Topic(ctx)
}

func (r lmRegion) LogGroup(ctx context.Context) (*inventory.Item, error) {
	if err := r.wait(ctx, "LogGroup", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.LogGroup(ctx)
}

func (r lmRegion) ScheduleGroups(ctx context.Context) ([]inventory.Item, error) {
	groups, err := r.RegionSource.ScheduleGroups(ctx)
	if werr := r.wait(ctx, "ScheduleGroups", len(groups)); werr != nil { // and each group's tags
		return nil, werr
	}
	return groups, err
}

func (r lmRegion) Schedules(ctx context.Context) ([]inventory.Schedule, error) {
	if err := r.wait(ctx, "Schedules", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.Schedules(ctx)
}

func (r lmRegion) TeardownJobs(ctx context.Context) ([]inventory.Schedule, error) {
	if err := r.wait(ctx, "TeardownJobs", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.TeardownJobs(ctx)
}

func (r lmRegion) Holds(ctx context.Context) ([]inventory.Item, error) {
	if err := r.wait(ctx, "Holds", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.Holds(ctx)
}

func (r lmRegion) Jobs(ctx context.Context) ([]inventory.Item, error) {
	if err := r.wait(ctx, "Jobs", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.Jobs(ctx)
}

func (r lmRegion) LegacyStack(ctx context.Context, name string) (*inventory.Item, error) {
	if err := r.wait(ctx, "LegacyStack", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.LegacyStack(ctx, name)
}

func (r lmRegion) BucketTags(ctx context.Context, region, acct string) (map[string]string, error) {
	if err := r.wait(ctx, "BucketTags", 0); err != nil {
		return nil, err
	}
	return r.RegionSource.BucketTags(ctx, region, acct)
}

// lmAccountSource is the account's IAM reads, each an IAM call (two for a
// role's profiles: the list, then each profile, which carries its tags).
type lmAccountSource struct{ inventory.AccountSource }

func (a lmAccountSource) Role(ctx context.Context, name string) (*inventory.Item, error) {
	if err := lmSleep(ctx, lmIAMLatency); err != nil {
		return nil, err
	}
	return a.AccountSource.Role(ctx, name)
}

func (a lmAccountSource) InstanceProfilesForRole(ctx context.Context, role string) ([]inventory.Profile, error) {
	p, err := a.AccountSource.InstanceProfilesForRole(ctx, role)
	if werr := lmSleep(ctx, time.Duration(1+len(p))*lmIAMLatency); werr != nil {
		return nil, werr
	}
	return p, err
}

func (a lmAccountSource) InstanceProfile(ctx context.Context, name string) (*inventory.Profile, error) {
	if err := lmSleep(ctx, lmIAMLatency); err != nil {
		return nil, err
	}
	return a.AccountSource.InstanceProfile(ctx, name)
}

func (a lmAccountSource) AuthorizedRoles(ctx context.Context) ([]string, error) {
	if err := lmSleep(ctx, lmIAMLatency); err != nil { // GetRolePolicy
		return nil, err
	}
	return a.AccountSource.AuthorizedRoles(ctx)
}

func (a lmAccountSource) TaggedInstanceProfiles(ctx context.Context) ([]inventory.Profile, error) {
	p, err := a.AccountSource.TaggedInstanceProfiles(ctx)
	if werr := lmSleep(ctx, time.Duration(1+len(p))*lmIAMLatency); werr != nil {
		return nil, werr
	}
	return p, err
}

func (a lmAccountSource) CLIPolicy(ctx context.Context) (*inventory.Item, int32, error) {
	if err := lmSleep(ctx, lmIAMLatency); err != nil {
		return nil, 0, err
	}
	return a.AccountSource.CLIPolicy(ctx)
}

// lmAccountDeleter is lagotto's IAM deleters and their probes, each as many
// IAM calls as the real one makes.
type lmAccountDeleter struct{ m *lmLatencyModel }

func (d lmAccountDeleter) iam(ctx context.Context, n int) error {
	return lmSleep(ctx, time.Duration(n)*lmIAMLatency)
}

func (d lmAccountDeleter) CanDeleteRole(ctx context.Context, n string) error {
	d.m.record(&d.m.probed, "role "+n)
	return d.iam(ctx, lmProbeCalls["role"])
}

func (d lmAccountDeleter) CanDeleteInstanceProfile(ctx context.Context, n string) error {
	d.m.record(&d.m.probed, "profile "+n)
	return d.iam(ctx, lmProbeCalls["profile"])
}

func (d lmAccountDeleter) CanDeletePolicy(ctx context.Context) error {
	d.m.record(&d.m.probed, "policy")
	return d.iam(ctx, lmProbeCalls["policy"])
}

func (d lmAccountDeleter) DeleteRole(ctx context.Context, n string) (bool, error) {
	if err := d.iam(ctx, lmDeleteCalls["role"]); err != nil {
		return false, err
	}
	d.m.record(&d.m.deleted, "role "+n)
	return true, nil
}

func (d lmAccountDeleter) DeleteInstanceProfile(ctx context.Context, n string) (bool, error) {
	if err := d.iam(ctx, lmDeleteCalls["profile"]); err != nil {
		return false, err
	}
	d.m.record(&d.m.deleted, "profile "+n)
	return true, nil
}

func (d lmAccountDeleter) DeletePolicy(ctx context.Context) (cliiam.Deletion, error) {
	if err := d.iam(ctx, lmDeleteCalls["policy"]); err != nil {
		return cliiam.Deletion{}, err
	}
	d.m.record(&d.m.deleted, "policy")
	return cliiam.Deletion{Deleted: true}, nil
}

// lmRegionDeleter is a region's deleters: the account-wide teardown deletes
// only the lagotto-teardown group, as Scheduler calls in its region.
type lmRegionDeleter struct {
	m      *lmLatencyModel
	region string
}

func (d lmRegionDeleter) CanDeleteScheduleGroup(ctx context.Context, n string) error {
	d.m.record(&d.m.probed, d.region+" group "+n)
	return lmSleep(ctx, d.m.footprintCall(d.region, lmProbeCalls["group"]))
}

func (d lmRegionDeleter) DeleteScheduleGroup(ctx context.Context, n string) (bool, error) {
	if err := lmSleep(ctx, d.m.footprintCall(d.region, lmDeleteCalls["group"])); err != nil {
		return false, err
	}
	d.m.record(&d.m.deleted, d.region+" group "+n)
	return true, nil
}

func (d lmRegionDeleter) DeleteTable(context.Context, string) (watcher.TableOutcome, error) {
	return "", fmt.Errorf("the account-wide teardown deletes no table")
}

func (d lmRegionDeleter) DeleteArtifactBucket(context.Context, string, string) (deploy.BucketTeardown, error) {
	return deploy.BucketTeardown{}, fmt.Errorf("the account-wide teardown deletes no bucket")
}

func (d lmRegionDeleter) DeleteAlertsTopic(context.Context, string, string) (bool, error) {
	return false, fmt.Errorf("the account-wide teardown deletes no topic")
}

func (d lmRegionDeleter) DeletePollerFunction(context.Context) (bool, error) {
	return false, fmt.Errorf("the account-wide teardown deletes no function")
}

func (d lmRegionDeleter) DeletePollerLogGroup(context.Context, string) (bool, error) {
	return false, fmt.Errorf("the account-wide teardown deletes no log group")
}

func (d lmRegionDeleter) DeleteSchedule(context.Context, string, string) (bool, error) {
	return false, fmt.Errorf("the account-wide teardown deletes no schedule")
}

// lmStamped is the hook's --verbose output, each line with when it was
// written.
type lmStamped struct {
	mu    sync.Mutex
	start time.Time
	lines []lmLine
}

type lmLine struct {
	at   time.Duration
	text string
}

func (s *lmStamped) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at := time.Since(s.start)
	for _, l := range strings.Split(strings.TrimRight(string(p), "\n"), "\n") {
		s.lines = append(s.lines, lmLine{at, l})
	}
	return len(p), nil
}

// first is the first line containing sub, and when it was written.
func (s *lmStamped) first(sub string) (lmLine, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.lines {
		if strings.Contains(l.text, sub) {
			return l, true
		}
	}
	return lmLine{}, false
}

func (s *lmStamped) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b bytes.Buffer
	for _, l := range s.lines {
		fmt.Fprintf(&b, "%7.3fs %s\n", l.at.Seconds(), l.text)
	}
	return b.String()
}

// lmPoolTime is how long reading every region takes, at most n at a time,
// in the order Gather starts them, each region taking each(region).
func lmPoolTime(n int, each func(string) time.Duration) time.Duration {
	regions := append([]string(nil), lmAWSDefaultRegions...)
	sort.Strings(regions)
	free := make([]time.Duration, n) // when each of n readers is next free
	var end time.Duration
	for _, r := range regions {
		i := 0
		for j := range free {
			if free[j] < free[i] {
				i = j
			}
		}
		free[i] += each(r)
		end = max(end, free[i])
	}
	return end
}

// TestLastMileAccountWideAtLiveLatency (lagotto#393): with reap switched on,
// in an account with AWS's 17 default regions and the latencies the libs#79
// pre-flight measured, a last mile whose global scope is past its grace
// claims the global lease and removes the account-wide resources inside the
// hook's budget (lastmile.DefaultBudget), with every check it makes before
// and under the lease.
func TestLastMileAccountWideAtLiveLatency(t *testing.T) {
	// The model is the live account's, calibrated against the live
	// numbers: lastmile.Run's sweep, one region after another, and a
	// footprint of the 17 regions 8 at a time, then the account's IAM.
	sweep := lmCallLatency[lmEast] // the global item, its table already read
	for _, r := range lmAWSDefaultRegions {
		sweep += 2 * lmCallLatency[r] // the item, the table's scan
	}
	m0 := &lmLatencyModel{}
	empty := 0 // the requests of a region's footprint, in a region holding nothing
	for _, k := range []string{"Tables", "Poller", "Topic", "LogGroup", "ScheduleGroups", "Schedules", "Holds", "Jobs", "LegacyStack"} {
		empty += lmRegionCalls[k]
	}
	gather8 := m0.call(lmEast) + lmPoolTime(8, func(r string) time.Duration { return m0.footprintCall(r, empty) }) +
		m0.footprintCall(lmEast, 1) + time.Duration(len(runtimeiam.LagottoRoles)+4)*lmIAMLatency
	if sweep < 8500*time.Millisecond || sweep > 10*time.Second || gather8 < 12*time.Second || gather8 > 14*time.Second {
		t.Fatalf("the model is off the live numbers: a sweep of %s (live 9.25 s), a gather 8 at a time of %s (live 12.9-13.8 s)", sweep, gather8)
	}

	w := newLMWorld(t)
	m := newLatencyModel(t, w)
	verbose = true
	out := &lmStamped{}
	cmd := listCmdForTest(t)
	cmd.SetErr(out)
	t.Cleanup(func() { cmd.SetErr(nil) })

	out.start = time.Now()
	runLastMile(cmd)
	took := time.Since(out.start)
	lastMileInFlight.Wait()
	t.Logf("model: sweep %s, gather 8 at a time %s; the hook took %s; lastmile.Run %s; gathers %v\n%s",
		sweep, gather8, took.Round(time.Millisecond), w.result.Duration.Round(time.Millisecond), m.gathers, out)

	claim, claimed := out.first("account-wide REAP claim=ok")
	done, removed := out.first("account-wide REAP outcome=removed")
	if !claimed || !removed {
		end, _ := out.first("account-wide REAP outcome=")
		t.Fatalf("not claimed and removed (%s at %s)", end.text, end.at.Round(time.Millisecond))
	}
	if done.at >= lastmile.DefaultBudget || took > lastmile.DefaultBudget {
		t.Errorf("removed at %s, the hook done at %s: over the %s budget", done.at, took, lastmile.DefaultBudget)
	}
	t.Logf("claim=ok at %s, removed at %s", claim.at.Round(time.Millisecond), done.at.Round(time.Millisecond))
	// What it budgeted before the claim covers what the run under the lease
	// took: the claim is only of what it can finish.
	_, after, _ := strings.Cut(claim.text, " need=")
	need, err := time.ParseDuration(after)
	if err != nil {
		t.Fatalf("no need on the claim line %q: %v", claim.text, err)
	}
	if under := done.at - claim.at; under > need {
		t.Errorf("the run under the lease took %s, over the %s budgeted for it", under.Round(time.Millisecond), need)
	}
	sort.Strings(m.deleted)
	want := []string{"policy", "profile " + runtimeiam.InstanceRoleName, "role " + runtimeiam.InstanceRoleName,
		"role " + runtimeiam.RoleName, "role " + runtimeiam.SchedulerInvokeRoleName, lmEast + " group " + runtimeiam.TeardownScheduleGroup}
	sort.Strings(want)
	if strings.Join(m.deleted, ",") != strings.Join(want, ",") {
		t.Errorf("deleted %v, want %v", m.deleted, want)
	}
	if len(m.probed) != len(want) {
		t.Errorf("probed %v, want each of the %d deletes once", m.probed, len(want))
	}
	if g := m.tables[lmEast].Item(lifecycle.TableName, lifecycle.ItemKey(tags.ToolLagotto, lifecycle.ScopeGlobal)); g != nil {
		t.Errorf("the global item is left: %v", g)
	}
	if strings.Contains(out.String(), "not finished within its") {
		t.Errorf("the hook stopped waiting:\n%s", out)
	}
}
