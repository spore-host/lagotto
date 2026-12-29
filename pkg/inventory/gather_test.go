package inventory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	fp "github.com/spore-host/libs/footprint"

	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// fakeSource answers Gather from a set of Regions and an Account.
type fakeSource struct {
	enabled    []string
	regions    map[string]Region
	account    Account
	authorized []string
	errs       map[string]error // "<region> <method>" or "global <method>"
	bucketsErr error
}

func (s *fakeSource) EnabledRegions(context.Context) ([]string, error) { return s.enabled, nil }

func (s *fakeSource) ArtifactBucketRegions(context.Context, string) ([]string, error) {
	var out []string
	for _, r := range s.enabled {
		if s.regions[r].Bucket != nil {
			out = append(out, r)
		}
	}
	return out, s.bucketsErr
}

func (s *fakeSource) Region(region string) RegionSource {
	r := s.regions[region]
	return &fakeRegionSource{r: r, err: func(m string) error { return s.errs[region+" "+m] }}
}

func (s *fakeSource) Account() AccountSource { return &fakeAccountSource{s} }

type fakeRegionSource struct {
	r   Region
	err func(string) error
}

func (f *fakeRegionSource) Tables(context.Context, Options) ([]Table, error) {
	return f.r.Tables, f.err("Tables")
}
func (f *fakeRegionSource) Activity(context.Context, string, string) (Activity, error) {
	return Activity{ActiveWatches: f.r.ActiveWatches, ArmedLaunches: f.r.ArmedLaunches, Recorded: f.r.RecordedSchedules}, f.err("Activity")
}
func (f *fakeRegionSource) Poller(context.Context) (*Item, string, error) {
	return f.r.Function, f.r.FunctionRole, f.err("Poller")
}
func (f *fakeRegionSource) Topic(context.Context) (*Item, error) { return f.r.Topic, f.err("Topic") }
func (f *fakeRegionSource) LogGroup(context.Context) (*Item, error) {
	return f.r.LogGroup, f.err("LogGroup")
}
func (f *fakeRegionSource) ScheduleGroups(context.Context) ([]Item, error) {
	return f.r.Groups, f.err("ScheduleGroups")
}
func (f *fakeRegionSource) Schedules(context.Context) ([]Schedule, error) {
	return f.r.Schedules, f.err("Schedules")
}
func (f *fakeRegionSource) TeardownJobs(context.Context) ([]Schedule, error) {
	var out []Schedule
	for _, s := range f.r.Schedules {
		if s.Group == runtimeiam.TeardownScheduleGroup {
			out = append(out, s)
		}
	}
	return out, f.err("TeardownJobs")
}
func (f *fakeRegionSource) Holds(context.Context) ([]Item, error) { return f.r.Holds, f.err("Holds") }
func (f *fakeRegionSource) Jobs(context.Context) ([]Item, error)  { return f.r.Jobs, f.err("Jobs") }
func (f *fakeRegionSource) LegacyStack(_ context.Context, name string) (*Item, error) {
	if f.r.Stack == nil || (strings.HasPrefix(name, "arn:") && f.r.Stack.ARN != name) ||
		(!strings.HasPrefix(name, "arn:") && f.r.Stack.Name != name) {
		return nil, f.err("LegacyStack") // read by ID or name: not this one
	}
	return f.r.Stack, f.err("LegacyStack")
}
func (f *fakeRegionSource) BucketTags(context.Context, string, string) (map[string]string, error) {
	if f.r.Bucket == nil {
		return nil, errors.New("no bucket")
	}
	return f.r.Bucket.Tags, f.err("BucketTags")
}

type fakeAccountSource struct{ s *fakeSource }

func (a *fakeAccountSource) Role(_ context.Context, name string) (*Item, error) {
	for _, r := range append(append([]Item{}, a.s.account.Roles...), a.s.account.AuthorizedRoles...) {
		if r.Name == name {
			r := r
			return &r, a.s.errs["global Role "+name]
		}
	}
	return nil, a.s.errs["global Role "+name]
}
func (a *fakeAccountSource) InstanceProfilesForRole(context.Context, string) ([]Profile, error) {
	return a.s.account.InstanceProfiles, nil
}
func (a *fakeAccountSource) InstanceProfile(_ context.Context, name string) (*Profile, error) {
	for _, p := range a.s.account.AuthorizedProfiles {
		if p.Name == name {
			p := p
			return &p, nil
		}
	}
	return nil, nil
}
func (a *fakeAccountSource) TaggedInstanceProfiles(context.Context) ([]Profile, error) {
	return nil, a.s.errs["global TaggedInstanceProfiles"]
}
func (a *fakeAccountSource) AuthorizedRoles(context.Context) ([]string, error) {
	return a.s.authorized, nil
}
func (a *fakeAccountSource) CLIPolicy(context.Context) (*Item, int32, error) {
	return a.s.account.Policy, a.s.account.PolicyAttachments, nil
}

// realAccount is the shape of the #749 account: two regions with a poller
// (one of them active), and orphan tables in two regions with none.
func realAccount() *fakeSource {
	active := deployed("us-east-1")
	active.ActiveWatches = 3
	return &fakeSource{
		enabled: []string{"us-east-1", "us-west-2", "eu-west-1", "ap-southeast-2"},
		regions: map[string]Region{
			"us-east-1":      active,
			"us-west-2":      deployed("us-west-2"),
			"eu-west-1":      tablesOnly("eu-west-1"),
			"ap-southeast-2": tablesOnly("ap-southeast-2"),
		},
		account:    account(0),
		authorized: []string{runtimeiam.InstanceRoleName, "team-gpu"},
	}
}

// TestGatherAllRegionsOrphanTables: --all-regions reads every enabled region,
// and the tables of a region with no poller and nothing active are litter
// while the active region's are not; the artifact buckets are read by the
// reader doctor uses.
func TestGatherAllRegionsOrphanTables(t *testing.T) {
	src := realAccount()
	f, err := Gather(context.Background(), src, acct, Scope{AllRegions: true}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Regions) != 4 || f.Regions[0].Region != "ap-southeast-2" {
		t.Fatalf("regions %+v", f.Regions)
	}
	rep := Classify(f, Options{}, now)
	for _, region := range []string{"eu-west-1", "ap-southeast-2"} {
		for _, name := range (Options{}).Tables() {
			if r := wantClass(t, rep, TypeTable, region, name, fp.ClassLitter); !r.Deletable {
				t.Errorf("orphan %s in %s: %s", name, region, r.Reason)
			}
		}
	}
	wantClass(t, rep, TypeTable, "us-east-1", "lagotto-watches", fp.ClassActive)
	wantClass(t, rep, TypeTable, "us-west-2", "lagotto-watches", fp.ClassLitter)
	wantClass(t, rep, TypeBucket, "us-east-1", "lagotto-lambda-"+acct+"-us-east-1", fp.ClassActive)
	wantClass(t, rep, TypeBucket, "us-west-2", "lagotto-lambda-"+acct+"-us-west-2", fp.ClassLitter)
	wantClass(t, rep, TypeRole, Global, runtimeiam.RoleName, fp.ClassActive)
	wantClass(t, rep, TypePolicy, Global, cliiam.PolicyName, fp.ClassLitter)
	find(t, rep, TypeInstanceProfile, Global, "team-gpu")
	find(t, rep, TypeRole, Global, "team-gpu")
	if len(rep.Warnings) != 0 {
		t.Errorf("warnings %v", rep.Warnings)
	}
}

// TestGatherOneRegion reads only the region asked for, and its bucket only.
func TestGatherOneRegion(t *testing.T) {
	f, err := Gather(context.Background(), realAccount(), acct, Scope{Regions: []string{"us-west-2"}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Regions) != 1 || f.Regions[0].Bucket == nil || f.AllRegions {
		t.Fatalf("facts %+v", f)
	}
}

// TestGatherFailsClosed: a region where anything cannot be read is active
// throughout, and an unreadable account-wide resource makes them all active.
func TestGatherFailsClosed(t *testing.T) {
	src := realAccount()
	src.errs = map[string]error{"eu-west-1 Schedules": errors.New("AccessDenied"), "global Role team-gpu": errors.New("AccessDenied")}
	f, err := Gather(context.Background(), src, acct, Scope{AllRegions: true}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rep := Classify(f, Options{}, now)
	wantClass(t, rep, TypeTable, "eu-west-1", "lagotto-watches", fp.ClassActive)
	wantClass(t, rep, TypeTable, "ap-southeast-2", "lagotto-watches", fp.ClassLitter)
	wantClass(t, rep, TypeRole, Global, runtimeiam.SchedulerInvokeRoleName, fp.ClassActive)
	joined := strings.Join(rep.Warnings, "\n")
	if !strings.Contains(joined, "eu-west-1: could not read the schedules") || !strings.Contains(joined, "global: could not read authorized role team-gpu") {
		t.Errorf("warnings:\n%s", joined)
	}
}

// TestGatherArtifactBucketsTagsOnlyOrphans: doctor's mode reads a bucket's
// tags only when it is an orphan; the footprint's reads every one.
func TestGatherArtifactBucketsTagsOnlyOrphans(t *testing.T) {
	src := realAccount()
	src.regions["eu-west-1"] = func() Region { r := src.regions["eu-west-1"]; r.Bucket = deployed("eu-west-1").Bucket; return r }()
	byRegion := map[string]*Region{}
	for _, name := range src.enabled {
		r := src.regions[name]
		byRegion[name] = &r
	}
	probe := &countingProbe{factsProbe: factsProbe{src, byRegion}}
	buckets, err := GatherArtifactBuckets(context.Background(), acct, src, probe, false)
	if err != nil || len(buckets) != 3 {
		t.Fatalf("buckets %+v, %v", buckets, err)
	}
	if probe.tagReads != 1 {
		t.Errorf("read the tags of %d buckets, want only the orphan's", probe.tagReads)
	}
	for _, b := range buckets {
		if b.Orphan() != (b.Region == "eu-west-1") || (b.Orphan() && !b.Managed) {
			t.Errorf("bucket %+v", b)
		}
	}
	probe.tagReads = 0
	if _, err := GatherArtifactBuckets(context.Background(), acct, src, probe, true); err != nil || probe.tagReads != 3 {
		t.Errorf("everyTag read %d, err %v", probe.tagReads, err)
	}
}

type countingProbe struct {
	factsProbe
	tagReads int
}

func (p *countingProbe) BucketTags(ctx context.Context, region, accountID string) (map[string]string, error) {
	p.tagReads++
	return p.factsProbe.BucketTags(ctx, region, accountID)
}

// TestGatherReadFailures: failing to list the regions, or being given none,
// is an error; a failed bucket listing is a warning; a bucket whose tags
// cannot be read makes its region active.
func TestGatherReadFailures(t *testing.T) {
	ctx := context.Background()
	src := realAccount()
	src.enabled = nil
	if _, err := Gather(ctx, &regionsFail{src}, acct, Scope{AllRegions: true}, Options{}); err == nil {
		t.Error("a failed region listing was not an error")
	}
	if _, err := Gather(ctx, realAccount(), acct, Scope{}, Options{}); err == nil {
		t.Error("an empty scope was not an error")
	}

	src = realAccount()
	src.bucketsErr = errors.New("AccessDenied: s3:ListAllMyBuckets")
	f, err := Gather(ctx, src, acct, Scope{AllRegions: true}, Options{})
	if err != nil || !strings.Contains(strings.Join(f.Warnings, "\n"), "s3:ListAllMyBuckets") {
		t.Errorf("bucket listing failure: %v, warnings %v", err, f.Warnings)
	}

	src = realAccount()
	src.errs = map[string]error{"us-west-2 BucketTags": errors.New("AccessDenied")}
	f, err = Gather(ctx, src, acct, Scope{AllRegions: true}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rep := Classify(f, Options{}, now)
	wantClass(t, rep, TypeTable, "us-west-2", "lagotto-watches", fp.ClassActive)
	if !strings.Contains(strings.Join(rep.Warnings, "\n"), "could not read artifact bucket") {
		t.Errorf("warnings %v", rep.Warnings)
	}
}

type regionsFail struct{ *fakeSource }

func (regionsFail) EnabledRegions(context.Context) ([]string, error) {
	return nil, errors.New("AccessDenied: ec2:DescribeRegions")
}

// recordingRegionSource records which tables Activity was asked to read.
type recordingRegionSource struct {
	fakeRegionSource
	asked *[2]string
}

func (r *recordingRegionSource) Activity(ctx context.Context, w, s string) (Activity, error) {
	r.asked[0], r.asked[1] = w, s
	return r.fakeRegionSource.Activity(ctx, w, s)
}

// TestGatherRegionReadsOnlyPresentTables: activity is read only from the
// tables that exist, and not at all where there are none.
func TestGatherRegionReadsOnlyPresentTables(t *testing.T) {
	reg := tablesOnly("us-east-1")
	reg.Tables = reg.Tables[2:] // only the scheduled-launches table
	var asked [2]string
	rs := &recordingRegionSource{fakeRegionSource: fakeRegionSource{r: reg, err: func(string) error { return nil }}, asked: &asked}
	if _, w, _ := gatherRegion(context.Background(), rs, "us-east-1", Options{}.withDefaults()); len(w) != 0 {
		t.Fatalf("warnings %v", w)
	}
	if asked != [2]string{"", "lagotto-scheduled-launches"} {
		t.Errorf("Activity asked for %q", asked)
	}
	asked = [2]string{"unset", "unset"}
	rs.r = Region{Region: "us-east-1"}
	gatherRegion(context.Background(), rs, "us-east-1", Options{}.withDefaults())
	if asked[0] != "unset" {
		t.Errorf("Activity read in a region with no tables: %q", asked)
	}
}

// TestGatherReadsRegionStacks (lagotto#348 review): the stack a region's
// resources' tags name, of whatever name, is read in the region, by ID when
// the tags carry one, else by name: there, gone (a stack recreated under the
// name is another), or (unreadable) left out, with a warning. One read per
// stack.
func TestGatherReadsRegionStacks(t *testing.T) {
	const id = "arn:aws:cloudformation:us-east-1:" + acct + ":stack/lagotto-prod/1"
	for _, tc := range []struct {
		name      string
		byName    bool
		stack     *Item
		err       error
		there, ok bool
	}{
		{"there", false, &Item{ARN: id, Name: "lagotto-prod"}, nil, true, true},
		{"recreated under the name", false, &Item{ARN: "arn:aws:cloudformation:us-east-1:" + acct + ":stack/lagotto-prod/2", Name: "lagotto-prod"}, nil, false, true},
		{"gone", false, nil, nil, false, true},
		{"unreadable", false, nil, errors.New("AccessDenied"), false, false},
		{"by name, there", true, &Item{ARN: id, Name: "lagotto-prod"}, nil, true, true},
		{"by name, gone", true, nil, nil, false, true},
	} {
		src := realAccount()
		east := src.regions["us-east-1"]
		key := id
		for _, it := range []*Item{east.Function, &east.Tables[0].Item} {
			it.Tags = with(it.Tags, StackNameTag, "lagotto-prod")
			if !tc.byName {
				it.Tags[StackIDTag] = id
			}
		}
		if tc.byName {
			key = "lagotto-prod"
		}
		east.Stack = tc.stack
		src.regions["us-east-1"] = east
		src.errs = map[string]error{"us-east-1 LegacyStack": tc.err}
		f, err := Gather(context.Background(), src, acct, Scope{Regions: []string{"us-east-1"}}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		there, ok := f.Regions[0].Stacks[key]
		if there != tc.there || ok != tc.ok || len(f.Regions[0].Stacks) > 1 {
			t.Errorf("%s: Stacks = %v; want [%s] %t, %t", tc.name, f.Regions[0].Stacks, key, tc.there, tc.ok)
		}
		if warned := strings.Contains(strings.Join(f.Warnings, "\n"), "could not read CloudFormation stack "+key); warned == tc.ok {
			t.Errorf("%s: warnings %v", tc.name, f.Warnings)
		}
	}
}

// TestGatherReadsAccountWideStacksByID (lagotto#348 review): the stack an
// account-wide resource's stack-id tag names is read in its own region, by
// ID, even when Gather was not asked to read that region (a poller reads
// only its own): there, gone, or (unreadable) left out, with a warning.
func TestGatherReadsAccountWideStacksByID(t *testing.T) {
	const id = "arn:aws:cloudformation:us-west-2:" + acct + ":stack/lagotto/1"
	for _, tc := range []struct {
		name      string
		stack     *Item
		err       error
		there, ok bool
	}{
		{"there", &Item{ARN: id, Name: "lagotto"}, nil, true, true},
		{"another stack of the name, recreated", &Item{ARN: "arn:aws:cloudformation:us-west-2:" + acct + ":stack/lagotto/2", Name: "lagotto"}, nil, false, true},
		{"gone", nil, nil, false, true},
		{"unreadable", nil, errors.New("AccessDenied"), false, false},
	} {
		src := realAccount()
		src.account.Roles[0].Tags = with(src.account.Roles[0].Tags, StackNameTag, "lagotto")
		src.account.Roles[0].Tags[StackIDTag] = id
		west := src.regions["us-west-2"]
		west.Stack = tc.stack
		src.regions["us-west-2"] = west
		src.errs = map[string]error{"us-west-2 LegacyStack": tc.err}
		f, err := Gather(context.Background(), src, acct, Scope{Regions: []string{"us-east-1"}}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		there, ok := f.Account.Stacks[id]
		if there != tc.there || ok != tc.ok {
			t.Errorf("%s: Stacks[id] = %t, %t; want %t, %t", tc.name, there, ok, tc.there, tc.ok)
		}
		if warned := strings.Contains(strings.Join(f.Warnings, "\n"), "could not read CloudFormation stack "+id); warned == tc.ok {
			t.Errorf("%s: warnings %v", tc.name, f.Warnings)
		}
	}
}

// slowReads is a RegionSource whose every read takes each.
type slowReads struct {
	RegionSource
	each time.Duration
}

func (r slowReads) wait() { time.Sleep(r.each) }
func (r slowReads) Tables(ctx context.Context, o Options) ([]Table, error) {
	r.wait()
	return r.RegionSource.Tables(ctx, o)
}
func (r slowReads) Activity(ctx context.Context, w, s string) (Activity, error) {
	r.wait()
	return r.RegionSource.Activity(ctx, w, s)
}
func (r slowReads) Poller(ctx context.Context) (*Item, string, error) {
	r.wait()
	return r.RegionSource.Poller(ctx)
}
func (r slowReads) Topic(ctx context.Context) (*Item, error) {
	r.wait()
	return r.RegionSource.Topic(ctx)
}
func (r slowReads) LogGroup(ctx context.Context) (*Item, error) {
	r.wait()
	return r.RegionSource.LogGroup(ctx)
}
func (r slowReads) ScheduleGroups(ctx context.Context) ([]Item, error) {
	r.wait()
	return r.RegionSource.ScheduleGroups(ctx)
}
func (r slowReads) Schedules(ctx context.Context) ([]Schedule, error) {
	r.wait()
	return r.RegionSource.Schedules(ctx)
}
func (r slowReads) Holds(ctx context.Context) ([]Item, error) {
	r.wait()
	return r.RegionSource.Holds(ctx)
}
func (r slowReads) Jobs(ctx context.Context) ([]Item, error) {
	r.wait()
	return r.RegionSource.Jobs(ctx)
}
func (r slowReads) LegacyStack(ctx context.Context, name string) (*Item, error) {
	r.wait()
	return r.RegionSource.LegacyStack(ctx, name)
}

type slowRegions struct {
	*fakeSource
	each time.Duration
}

func (s slowRegions) Region(region string) RegionSource {
	return slowReads{s.fakeSource.Region(region), s.each}
}

// TestGatherReadsAtOnce (lagotto#393): every region is read at once, and so
// is every read in a region (activity after the tables it reads), so a
// footprint of 20 regions takes about two reads' time, not 20 regions' worth
// of a dozen reads each (8 regions at a time, one read after another, took
// 13 s live). The warnings are in the same order every time.
func TestGatherReadsAtOnce(t *testing.T) {
	src := &fakeSource{regions: map[string]Region{}, account: account(0)}
	for i := range 20 {
		r := fmt.Sprintf("xx-test-%d", i)
		src.enabled = append(src.enabled, r)
		src.regions[r] = deployed(r)
	}
	src.errs = map[string]error{
		"xx-test-3 Poller":    errors.New("throttled"),
		"xx-test-3 Topic":     errors.New("throttled"),
		"xx-test-3 Schedules": errors.New("throttled"),
	}
	const each = 50 * time.Millisecond
	start := time.Now()
	f, err := Gather(context.Background(), slowRegions{src, each}, acct, Scope{AllRegions: true}, Options{})
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	// One read after another, 8 regions at a time, it is 3 rounds of 10
	// reads: 1.5 s.
	if took > 12*each {
		t.Errorf("the footprint took %s, over %s: not read at once", took, 12*each)
	}
	var got []string
	for _, w := range f.Warnings {
		if strings.Contains(w, "xx-test-3") {
			got = append(got, w)
		}
	}
	if len(got) != 3 || !strings.Contains(got[0], "poller") || !strings.Contains(got[1], "topic") || !strings.Contains(got[2], "schedules") {
		t.Errorf("warnings %q, want the poller's, the topic's and the schedules', in that order", got)
	}
}

// panickyAccount is a Source whose account-wide reads panic.
type panickyAccount struct{ *fakeSource }

func (panickyAccount) Account() AccountSource { return panickyAccountSource{} }

type panickyAccountSource struct{ AccountSource }

func (panickyAccountSource) Role(context.Context, string) (*Item, error) { panic("boom") }

// TestGatherAccountPanicIsTheCallers (lagotto#393): the account-wide reads
// run alongside the regions, and a panic in them still reaches Gather's
// caller, which can recover it (the last mile does), as when they ran on its
// goroutine.
func TestGatherAccountPanicIsTheCallers(t *testing.T) {
	defer func() {
		if p := recover(); p != "boom" {
			t.Errorf("recovered %v, want the account read's panic", p)
		}
	}()
	_, _ = Gather(context.Background(), panickyAccount{realAccount()}, acct, Scope{AllRegions: true}, Options{})
	t.Error("Gather returned")
}

// panickyRegions is a Source whose region reads panic: what panics names the
// read ("<region> <method>"), or the region's source itself ("<region>").
type panickyRegions struct {
	*fakeSource
	panics map[string]bool
}

func (s panickyRegions) Region(region string) RegionSource {
	if s.panics[region] {
		panic("no source for " + region)
	}
	return panickyRegion{RegionSource: s.fakeSource.Region(region), region: region, panics: s.panics}
}

type panickyRegion struct {
	RegionSource
	region string
	panics map[string]bool
}

func (r panickyRegion) Poller(ctx context.Context) (*Item, string, error) {
	if r.panics[r.region+" Poller"] {
		panic("poller boom")
	}
	return r.RegionSource.Poller(ctx)
}

func (r panickyRegion) Activity(ctx context.Context, watches, scheduled string) (Activity, error) {
	if r.panics[r.region+" Activity"] {
		panic("activity boom")
	}
	return r.RegionSource.Activity(ctx, watches, scheduled)
}

// TestGatherRegionPanicIsAFailedRead (lagotto#393 review): a region's reads
// run on goroutines of their own, where a panic would end the command after
// its output; a read that panics has failed instead (a warning, the region's
// activity unknown), and the other regions are read as before.
func TestGatherRegionPanicIsAFailedRead(t *testing.T) {
	for _, c := range []struct{ panics, warning string }{
		{"us-west-2 Poller", "us-west-2: could not read the poller " + deploy.PollerFunctionName + ": internal error (a panic, recovered): poller boom"},
		{"us-west-2 Activity", "us-west-2: could not read the active watches and scheduled launches: internal error (a panic, recovered): activity boom"},
	} {
		t.Run(c.panics, func(t *testing.T) {
			f, err := Gather(context.Background(), panickyRegions{realAccount(), map[string]bool{c.panics: true}}, acct, Scope{AllRegions: true}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(f.Warnings, c.warning) {
				t.Errorf("warnings %q, want %q", f.Warnings, c.warning)
			}
			for _, r := range f.Regions {
				if r.ActivityUnknown != (r.Region == "us-west-2") {
					t.Errorf("%s: ActivityUnknown %t", r.Region, r.ActivityUnknown)
				}
			}
			if len(f.Regions) != 4 || f.Regions[3].Region != "us-west-2" {
				t.Errorf("regions %+v", f.Regions)
			}
		})
	}
	// A panic outside the reads, on the region's goroutine, is a failure to
	// read the region. (Gather's caller reads each region's stacks itself,
	// on its own goroutine: a panic there is the caller's, as before.)
	r, w, _ := gatherRegionSafely(context.Background(), panickyRegions{realAccount(), map[string]bool{"us-west-2": true}}, "us-west-2", Options{})
	want := "us-west-2: could not read the region: internal error (a panic, recovered): no source for us-west-2"
	if !r.ActivityUnknown || r.Region != "us-west-2" || len(w) != 1 || w[0] != want {
		t.Errorf("%+v %q, want the region unknown and %q", r, w, want)
	}
}
