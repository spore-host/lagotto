package cmd

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/cliiam"
	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
)

// emptyLeaseTable answers the lifecycle table's reads: no item.
type emptyLeaseTable struct{ gets int }

func (e *emptyLeaseTable) GetItem(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
	e.gets++
	return &dynamodb.GetItemOutput{}, nil
}

// TestDefaultLifecycleClient: the commands' lease client reaches the table
// with the command's own credentials (real SDK clients, answered here).
func TestDefaultLifecycleClient(t *testing.T) {
	fake := &emptyLeaseTable{}
	c, err := newLifecycleClient(answering(fake), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.Get(context.Background(), inventory.Tool, "us-east-1"); ok || err != nil || fake.gets != 1 {
		t.Errorf("Get = %v, %v after %d reads", ok, err, fake.gets)
	}
}

// TestMarkActiveOwnerAndClientFailure: a caller with no ARN is named
// lagotto-cli in the table, and a client that cannot be built refuses the
// command with nothing created.
func TestMarkActiveOwnerAndClientFailure(t *testing.T) {
	prev := newLifecycleClient
	t.Cleanup(func() { newLifecycleClient = prev })
	var owner string
	newLifecycleClient = func(_ aws.Config, o string) (*lifecycle.Client, error) {
		owner = o
		return nil, errors.New("no DynamoDB client")
	}
	_, err := markCreating(context.Background(), aws.Config{}, "", "us-east-1", "create watch w-1", creatorLocal, &bytes.Buffer{})
	if owner != "lagotto-cli" || err == nil || !strings.Contains(err.Error(), "refusing to create watch w-1") ||
		!strings.Contains(err.Error(), "Nothing was created") {
		t.Errorf("owner %q, err %v", owner, err)
	}
}

// TestCreatorRefusesWithoutLeaseAccess: a caller with old IAM is refused,
// warned of nothing, and its region mark is never written (lagotto#363).
func TestCreatorRefusesWithoutLeaseAccess(t *testing.T) {
	table := lifecycletest.New()
	table.Err = func(string, any) error {
		return &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not authorized"}
	}
	installFakeLeases(t, table)
	var out bytes.Buffer
	done, err := markCreating(context.Background(), aws.Config{}, "arn:aws:iam::1:user/a", "us-east-1", "create watch w-1", creatorLocal, &out)
	if !errors.Is(err, idle.ErrLeaseUnavailable) || !strings.Contains(err.Error(), "refusing to create watch w-1") ||
		!strings.Contains(err.Error(), idle.LeaseFix) {
		t.Fatalf("err = %v", err)
	}
	done()
	if out.Len() != 0 {
		t.Errorf("a refusal also warned: %q", out.String())
	}
}

// orphanFacts: two regions with orphan tables, nothing active, and the
// unattached CLI policy.
func orphanFacts() inventory.Facts {
	return inventory.Facts{
		AccountID: fpAcct, AllRegions: true,
		Regions: []inventory.Region{
			{Region: "eu-west-1", Tables: fpTables("eu-west-1")},
			{Region: "ap-southeast-2", Tables: fpTables("ap-southeast-2")},
		},
		Account: inventory.Account{Policy: &inventory.Item{ARN: cliiam.PolicyARN("aws", fpAcct), Name: cliiam.PolicyName, Tags: fpTags("global")}},
	}
}

// reapPlan runs teardown --plan --mode reap --yes over facts with table as
// the lifecycle table.
func reapPlan(t *testing.T, facts func() inventory.Facts, table *lifecycletest.Fake) (*recordingDeleters, string, error) {
	t.Helper()
	_, rec, _ := stubPlanTeardown(t, facts)
	installFakeLeases(t, table)
	teardownMode, teardownYes = "reap", true
	out, err := runTeardownPlanForTest(t, "")
	return rec, out, err
}

func leaseItem(t *testing.T, table *lifecycletest.Fake, region string) (lifecycle.Item, bool) {
	t.Helper()
	c, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil }})
	it, ok, err := c.Get(context.Background(), inventory.Tool, region)
	if err != nil {
		t.Fatal(err)
	}
	return it, ok
}

// TestTeardownPlanReapTwoRegionsAndIAM: each region's tables under its own
// lease, the policy under both, and both leases finished.
func TestTeardownPlanReapTwoRegionsAndIAM(t *testing.T) {
	table := lifecycletest.New()
	rec, out, err := reapPlan(t, orphanFacts, table)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if len(rec.calls) != 7 {
		t.Errorf("deleted %v, want 6 tables and the policy", rec.calls)
	}
	for _, r := range []string{"eu-west-1", "ap-southeast-2"} {
		if _, ok := leaseItem(t, table, r); ok {
			t.Errorf("%s: the lease was not finished", r)
		}
	}
}

// TestTeardownPlanReapSecondRegionRefused: the second region's lease is held
// by another teardown. Nothing is deleted, and the first region's lease is
// given back rather than left to go stale: released when its item was there
// before the run, and finished when the run made it, so the run leaves no
// item of its own (lagotto#377).
func TestTeardownPlanReapSecondRegionRefused(t *testing.T) {
	for _, before := range []bool{true, false} {
		table := lifecycletest.New()
		holder, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil }, Owner: "bob"})
		ctx := context.Background()
		if _, _, err := holder.Observe(ctx, inventory.Tool, "eu-west-1", false); err != nil {
			t.Fatal(err)
		}
		if _, err := holder.Claim(ctx, inventory.Tool, "eu-west-1", 0); err != nil {
			t.Fatal(err)
		}
		if before {
			if _, _, err := holder.Observe(ctx, inventory.Tool, "ap-southeast-2", false); err != nil {
				t.Fatal(err)
			}
		}
		rec, _, err := reapPlan(t, orphanFacts, table)
		if err == nil || !strings.Contains(err.Error(), "could not take the teardown lease in eu-west-1") || len(rec.calls) != 0 {
			t.Fatalf("err %v, deleted %v", err, rec.calls)
		}
		it, ok := leaseItem(t, table, "ap-southeast-2")
		switch {
		case before && (!ok || it.Lease != nil):
			t.Errorf("ap-southeast-2's lease was not given back: %+v", it)
		case !before && ok:
			t.Errorf("ap-southeast-2: the item the run made is left: %+v", it)
		}
		if it, ok := leaseItem(t, table, "eu-west-1"); !ok || it.Lease == nil || it.Lease.Owner != "bob" {
			t.Errorf("eu-west-1: the other teardown's lease: %+v", it)
		}
	}
}

// TestTeardownPlanReapGiveUpClosesItsTables (lagotto#377): a run that gives
// up closes a lifecycle table it made in a region that had none, once its
// own item there is gone: one made by a claim that was taken (and then given
// back when a later region refused), one made by a claim that failed after
// making it (its idle write refused), and one whose claim applied but whose
// answer was lost (the lease, adopted in the run's own name, is finished,
// not given back, which would leave the item ACTIVE). A table it did not
// make, holding another run's lease, is left as it was. With
// --i-understand-no-lease the run goes on, and closes the failed claim's
// table after its deletes.
func TestTeardownPlanReapGiveUpClosesItsTables(t *testing.T) {
	ctx := context.Background()
	// failWrites fails the idle write once the claim has made the table, as
	// a table that is ACTIVE but not yet accepting writes did (libs#103).
	failWrites := func(tb *lifecycletest.Fake) func(string, any) error {
		return func(op string, _ any) error {
			if op == "TransactWriteItems" && tb.Calls("CreateTable") > 0 {
				return errors.New("connection reset")
			}
			return nil
		}
	}
	// loseAnswer applies the claim's write and loses its answer: the lease
	// it took, in the run's own name, is adopted and finished.
	loseAnswer := func(tb *lifecycletest.Fake) func(string, any) error {
		return func(op string, in any) error {
			if op != "UpdateItem" {
				return nil
			}
			tb.Err = nil
			if _, err := tb.UpdateItem(ctx, in.(*dynamodb.UpdateItemInput)); err != nil {
				t.Error(err)
			}
			return errors.New("connection reset by peer")
		}
	}
	for _, tc := range []struct {
		name    string
		failed  string // the region whose claim fails ("" for none)
		fail    func(*lifecycletest.Fake) func(string, any) error
		noLease bool
	}{
		{"a later region refused", "", nil, false},
		{"the claim failed after making the table", "ap-southeast-2", failWrites, false},
		{"the claim's answer was lost", "ap-southeast-2", loseAnswer, false},
		{"no lease: the run goes on", "ap-southeast-2", failWrites, true},
	} {
		tables := map[string]*lifecycletest.Fake{"ap-southeast-2": lifecycletest.New(), "eu-west-1": lifecycletest.New()}
		if tc.failed != "" {
			tables[tc.failed].Err = tc.fail(tables[tc.failed])
		}
		holder, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(r string) (lifecycle.API, error) { return tables[r], nil }, Owner: "bob"})
		if tc.failed == "" {
			// eu-west-1's lease is held by another teardown.
			if _, _, err := holder.Observe(ctx, inventory.Tool, "eu-west-1", false); err != nil {
				t.Fatal(err)
			}
			if _, err := holder.Claim(ctx, inventory.Tool, "eu-west-1", 0); err != nil {
				t.Fatal(err)
			}
		}
		_, rec, _ := stubPlanTeardown(t, orphanFacts)
		installFakeLeases(t, nil, func(o *lifecycle.Options) {
			o.DynamoDB = func(r string) (lifecycle.API, error) {
				if tb, ok := tables[r]; ok {
					return tb, nil
				}
				return lifecycletest.New(), nil
			}
		})
		teardownMode, teardownYes, teardownNoLease = "reap", true, tc.noLease
		_, err := runTeardownPlanForTest(t, "")
		switch {
		case tc.noLease && len(rec.calls) == 0:
			t.Errorf("%s: deleted nothing: %v", tc.name, err)
		case !tc.noLease && (err == nil || len(rec.calls) != 0):
			t.Errorf("%s: err %v, deleted %v", tc.name, err, rec.calls)
		}
		if tables["ap-southeast-2"].Calls("CreateTable") == 0 {
			t.Errorf("%s: the run made no table in ap-southeast-2: the case tests nothing", tc.name)
		}
		if st := tables["ap-southeast-2"].Status(lifecycle.TableName); st != "" {
			t.Errorf("%s: ap-southeast-2: the table the run made is left (%s), keys %v", tc.name, st, tables["ap-southeast-2"].Keys(lifecycle.TableName))
		}
		if tc.failed == "" {
			if it, ok := leaseItem(t, tables["eu-west-1"], "eu-west-1"); !ok || it.Lease == nil || it.Lease.Owner != "bob" {
				t.Errorf("%s: eu-west-1: the other teardown's lease: %+v", tc.name, it)
			}
		}
	}
}

// TestTeardownPlanReapGiveUpSaysWhatHoldsATable: a run that gives up, in a
// region where its claim found no lagotto item, finishes that item, and a
// table it then cannot close is never left silently: the warning names the
// table, the region, and what holds it (here another tool's item, which
// stays).
func TestTeardownPlanReapGiveUpSaysWhatHoldsATable(t *testing.T) {
	ctx := context.Background()
	tables := map[string]*lifecycletest.Fake{"ap-southeast-2": lifecycletest.New(), "eu-west-1": lifecycletest.New()}
	opts := func(owner string) lifecycle.Options {
		return lifecycle.Options{DynamoDB: func(r string) (lifecycle.API, error) { return tables[r], nil }, Owner: owner}
	}
	spawn, _ := lifecycle.New(opts("spawn launch"))
	if err := spawn.MarkActive(ctx, tags.ToolSpawn, "ap-southeast-2"); err != nil {
		t.Fatal(err)
	}
	bob, _ := lifecycle.New(opts("bob"))
	if _, _, err := bob.Observe(ctx, inventory.Tool, "eu-west-1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.Claim(ctx, inventory.Tool, "eu-west-1", 0); err != nil {
		t.Fatal(err)
	}
	_, rec, _ := stubPlanTeardown(t, orphanFacts)
	installFakeLeases(t, nil, func(o *lifecycle.Options) {
		o.DynamoDB = func(r string) (lifecycle.API, error) {
			if tb, ok := tables[r]; ok {
				return tb, nil
			}
			return lifecycletest.New(), nil
		}
	})
	teardownMode, teardownYes = "reap", true
	var err error
	stderr := captureStderr(t, func() { _, err = runTeardownPlanForTest(t, "") })
	if err == nil || len(rec.calls) != 0 {
		t.Fatalf("err %v, deleted %v", err, rec.calls)
	}
	if _, ok := leaseItem(t, tables["ap-southeast-2"], "ap-southeast-2"); ok {
		t.Error("ap-southeast-2: the item the run made is left")
	}
	if it, ok, err := spawn.Get(ctx, tags.ToolSpawn, "ap-southeast-2"); err != nil || !ok || it.State != lifecycle.StateActive {
		t.Errorf("ap-southeast-2: spawn's item: %v %+v %v", ok, it, err)
	}
	if want := "warning: the " + lifecycle.TableName + " table in ap-southeast-2, which this run may have made, is left: it holds spawn#ap-southeast-2"; !strings.Contains(stderr, want) {
		t.Errorf("stderr lacks %q:\n%s", want, stderr)
	}
}

// TestTableHolds: what keeps a table from being closed, as the warning says
// it: the items in it, none (another caller is closing it), no ACTIVE table,
// or a list that failed.
func TestTableHolds(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		set  func(t *testing.T, c *lifecycle.Client, tb *lifecycletest.Fake)
		want string
	}{
		{"items", func(t *testing.T, c *lifecycle.Client, _ *lifecycletest.Fake) {
			if err := c.MarkActive(ctx, tags.ToolSpawn, "us-west-2"); err != nil {
				t.Fatal(err)
			}
		}, "it holds spawn#us-west-2"},
		{"a residue marker", func(t *testing.T, c *lifecycle.Client, _ *lifecycletest.Fake) {
			// spawn's record of what its self-removal left (libs#118), the
			// table's only item: a zero Item but for ResidueOf. The
			// marker needs the table; an item finished leaves it.
			if _, _, err := c.Observe(ctx, inventory.Tool, "us-west-2", false); err != nil {
				t.Fatal(err)
			}
			l, err := c.Claim(ctx, inventory.Tool, "us-west-2", 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Finish(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.MarkResidue(ctx, tags.ToolSpawn, []string{"arn:aws:iam::" + fpAcct + ":role/spawn-reaper-teardown-invoke"}); err != nil {
				t.Fatal(err)
			}
		}, "it holds residue#spawn"},
		{"none", func(t *testing.T, c *lifecycle.Client, _ *lifecycletest.Fake) {
			// A table whose only item was finished.
			if _, _, err := c.Observe(ctx, inventory.Tool, "us-west-2", false); err != nil {
				t.Fatal(err)
			}
			l, err := c.Claim(ctx, inventory.Tool, "us-west-2", 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Finish(ctx); err != nil {
				t.Fatal(err)
			}
		}, "it holds no item"},
		{"no table", func(*testing.T, *lifecycle.Client, *lifecycletest.Fake) {}, "it is not ACTIVE"},
		{"a failed list", func(t *testing.T, c *lifecycle.Client, tb *lifecycletest.Fake) {
			if err := c.MarkActive(ctx, tags.ToolSpawn, "us-west-2"); err != nil {
				t.Fatal(err)
			}
			tb.Err = func(op string, _ any) error {
				if op == "Scan" {
					return errors.New("AccessDenied: dynamodb:Scan")
				}
				return nil
			}
		}, "it could not be listed: "},
	} {
		tb := lifecycletest.New()
		c, err := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return tb, nil }, Owner: "alice", ControlRegion: "us-west-2"})
		if err != nil {
			t.Fatal(err)
		}
		tc.set(t, c, tb)
		if got := tableHolds(ctx, c, "us-west-2"); !strings.Contains(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestTeardownPlanReapActiveRegionRefused: a plan step in a region where
// something is in use cannot take the lease there, so the run is refused.
func TestTeardownPlanReapActiveRegionRefused(t *testing.T) {
	facts := func() inventory.Facts {
		f := fpFacts()
		f.Regions[1].Stack = &inventory.Item{ARN: "arn:aws:cloudformation:us-east-1:" + fpAcct + ":stack/lagotto/1", Name: "lagotto"}
		return f
	}
	rec, _, err := reapPlan(t, facts, lifecycletest.New())
	if err == nil || !strings.Contains(err.Error(), "us-east-1 is in use") || len(rec.calls) != 0 {
		t.Fatalf("err %v, deleted %v", err, rec.calls)
	}
}

// TestTeardownPlanReapAccountOnly: a plan that deletes only account-wide
// resources takes no region's lease: the account-wide teardown runs under
// the global lease, and keeps them while a poller is left; with none, it
// removes them, finishes the global item and closes the control table.
func TestTeardownPlanReapAccountOnly(t *testing.T) {
	facts := func() inventory.Facts {
		f := fpFacts()
		f.Regions = f.Regions[1:] // only the active us-east-1
		return f
	}
	table := lifecycletest.New()
	rec, out, err := reapPlan(t, facts, table)
	if err != nil || len(rec.calls) != 0 || !strings.Contains(out, "kept") {
		t.Fatalf("err %v, deleted %v\n%s", err, rec.calls, out)
	}
	if table.Calls("CreateTable") != 0 {
		t.Errorf("a blocked run wrote (%d CreateTable)", table.Calls("CreateTable"))
	}

	idleFacts := func() inventory.Facts {
		f := orphanFacts()
		f.Regions = []inventory.Region{{Region: "us-east-1"}}
		return f
	}
	table = lifecycletest.New()
	rec, out, err = reapPlan(t, idleFacts, table)
	if err != nil || len(rec.calls) != 1 || rec.calls[0] != "global policy" {
		t.Fatalf("err %v, deleted %v\n%s", err, rec.calls, out)
	}
	if table.Item(lifecycle.TableName, "tool#lagotto#global") != nil || table.Calls("CreateTable") != 1 || table.Calls("DeleteTable") != 1 {
		t.Errorf("global item %v, %d CreateTable, %d DeleteTable", table.Item(lifecycle.TableName, "tool#lagotto#global"),
			table.Calls("CreateTable"), table.Calls("DeleteTable"))
	}
}

// TestTeardownPlanReapLeaseFailures: the lease client cannot be built, or
// the table cannot be read: nothing is deleted.
func TestTeardownPlanReapLeaseFailures(t *testing.T) {
	_, rec, _ := stubPlanTeardown(t, orphanFacts)
	prev := newLifecycleClient
	t.Cleanup(func() { newLifecycleClient = prev })
	newLifecycleClient = func(aws.Config, string) (*lifecycle.Client, error) { return nil, errors.New("no client") }
	teardownMode, teardownYes = "reap", true
	if _, err := runTeardownPlanForTest(t, ""); err == nil || !strings.Contains(err.Error(), "not deleting anything: no client") || len(rec.calls) != 0 {
		t.Errorf("no client: %v, %v", err, rec.calls)
	}

	table := lifecycletest.New()
	table.Err = func(op string, _ any) error {
		if op == "GetItem" {
			return errors.New("throttled")
		}
		return nil
	}
	rec, _, err := reapPlan(t, orphanFacts, table)
	if err == nil || !strings.Contains(err.Error(), "throttled") || len(rec.calls) != 0 {
		t.Errorf("table unreadable: %v, %v", err, rec.calls)
	}
}

// TestTeardownPlanReapAfterwards: a lease that cannot be finished fails the
// run; a lifecycle table that cannot be closed is a warning; a region with
// something left releases its lease, and a failed release fails the run.
func TestTeardownPlanReapAfterwards(t *testing.T) {
	failOn := func(match func(op string, in any) bool) *lifecycletest.Fake {
		table := lifecycletest.New()
		table.Err = func(op string, in any) error {
			if match(op, in) {
				return errors.New("throttled")
			}
			return nil
		}
		return table
	}
	_, out, err := reapPlan(t, orphanFacts, failOn(func(op string, _ any) bool { return op == "DeleteItem" }))
	if err == nil || !strings.Contains(err.Error(), "throttled") {
		t.Errorf("finish failing: %v\n%s", err, out)
	}

	var stderr bytes.Buffer
	_, rec, _ := stubPlanTeardown(t, orphanFacts)
	installFakeLeases(t, failOn(func(op string, _ any) bool { return op == "PutItem" }))
	cfg, _ := awscfg.Load(context.Background(), "")
	planned := inventory.Classify(orphanFacts(), inventory.Options{}, footprintNow())
	plan, _, err := inventory.PlanTeardown(planned, planned, inventory.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reapWithLeases(context.Background(), cfg, fpAcct, plan, planned, inventory.NewDeleter(planned, newTeardownDeleters(cfg, fpAcct)), &stderr); err != nil {
		t.Errorf("a table that cannot be closed failed the run: %v", err)
	}
	if !strings.Contains(stderr.String(), "could not remove the empty spore-host-lifecycle table") || len(rec.calls) != 7 {
		t.Errorf("stderr %q, deleted %v", stderr.String(), rec.calls)
	}

	// Something left in eu-west-1 (a table fails), and the release fails.
	_, rec, _ = stubPlanTeardown(t, orphanFacts)
	rec.failTable = "lagotto-watches"
	isRelease := func(op string, in any) bool {
		u, ok := in.(*dynamodb.UpdateItemInput)
		return op == "UpdateItem" && ok && strings.HasPrefix(aws.ToString(u.UpdateExpression), "SET #state = :active, #lastActivityAt = :now")
	}
	installFakeLeases(t, failOn(isRelease))
	teardownMode, teardownYes = "reap", true
	if _, err := runTeardownPlanForTest(t, ""); err == nil || !strings.Contains(err.Error(), "throttled") {
		t.Errorf("release failing: %v", err)
	}
}
