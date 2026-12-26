package idle

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/permission"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// awProber is awAccount with its probes (inventory.AccountProber): each
// allowed unless deny names it ("role <name>", "profile <name>", "policy").
type awProber struct {
	*awAccount
	deny   map[string]error
	probed *[]string
}

func (p awProber) can(what string) error {
	*p.probed = append(*p.probed, what)
	return p.deny[what]
}

func (p awProber) CanDeleteRole(_ context.Context, n string) error { return p.can("role " + n) }
func (p awProber) CanDeleteInstanceProfile(_ context.Context, n string) error {
	return p.can("profile " + n)
}
func (p awProber) CanDeletePolicy(context.Context) error { return p.can("policy") }

// probedRegion is recRegion with its probe (inventory.RegionProber).
type probedRegion struct {
	recRegion
	deny map[string]error
}

func (p probedRegion) CanDeleteScheduleGroup(_ context.Context, n string) error {
	return p.deny[p.region+" group "+n]
}

// finishWorld is the last mile's account-wide reap: FinishCheck, with
// probing deleters.
type finishWorld struct {
	*awWorld
	deny   map[string]error
	probed []string
}

// newFinishWorld is a world whose global scope was recorded idle 25 h ago,
// as the last mile's first reap-mode run records it (which makes the control
// region's table): its grace has passed.
func newFinishWorld(t *testing.T) *finishWorld {
	w := &finishWorld{awWorld: newAWWorld(t), deny: map[string]error{}}
	w.advance(-25 * time.Hour)
	if _, _, err := w.client("an earlier run").Observe(context.Background(), Tool, lifecycle.ScopeGlobal, false); err != nil {
		t.Fatal(err)
	}
	w.advance(25 * time.Hour)
	return w
}

// globalRaw is the global item as stored.
func (w *finishWorld) globalRaw() map[string]types.AttributeValue {
	return w.tables[region].Item(lifecycle.TableName, lifecycle.ItemKey(Tool, lifecycle.ScopeGlobal))
}

func (w *finishWorld) deps() AccountWideDeps {
	d := w.awWorld.deps()
	d.Deleters.Account = awProber{awAccount: w.acct, deny: w.deny, probed: &w.probed}
	d.Deleters.Region = func(r string) inventory.RegionDeleter { return probedRegion{recRegion{w.ev, r}, w.deny} }
	return d
}

func (w *finishWorld) reap(ctx context.Context) AccountWideResult {
	cfg := w.cfg(true, DefaultGrace)
	cfg.FinishCheck = true
	return TearDownAccountWide(ctx, cfg, w.deps())
}

func denied(what string) error { return fmt.Errorf("%s: %w", what, permission.ErrDenied) }

// TestAccountWideFinishCheckAllowed: with every probe allowed, the last
// mile's reap removes everything, as an explicit teardown does, and probed
// each delete once, before the claim.
func TestAccountWideFinishCheckAllowed(t *testing.T) {
	w := newFinishWorld(t)
	r := w.reap(context.Background())
	if r.Outcome != AccountWideRemoved {
		t.Fatalf("%+v\n%s", r, w.log())
	}
	w.deleted(t, allAccountWide...)
	if len(w.probed) != len(allAccountWide) {
		t.Errorf("probed %v, want each of the %d deletes once", w.probed, len(allAccountWide))
	}
}

// TestAccountWideFinishCheckRefuses (libs#79): each reason the caller cannot
// carry the run to its end. None claims (no global item made, no lease), none
// deletes, and the outcome says why.
func TestAccountWideFinishCheckRefuses(t *testing.T) {
	ddb := func(op, code string) func(string, any) error {
		return func(o string, _ any) error {
			if o == op {
				return &smithy.GenericAPIError{Code: code, Message: code}
			}
			return nil
		}
	}
	cases := []struct {
		name  string
		setup func(w *finishWorld) context.Context
		why   string
	}{
		{"a role delete IAM refuses", func(w *finishWorld) context.Context {
			w.deny["role "+runtimeiam.SchedulerInvokeRoleName] = denied("iam:DeleteRole")
			return context.Background()
		}, "may not delete AWS::IAM::Role"},
		{"a policy delete it cannot tell", func(w *finishWorld) context.Context {
			w.deny["policy"] = errors.New("iam:GetPolicy: cannot tell: Throttling")
			return context.Background()
		}, "cannot tell whether it may delete AWS::IAM::ManagedPolicy"},
		{"a deleter with no probe", func(w *finishWorld) context.Context { return nil }, "cannot check its permissions without deleting"},
		{"the global item's writes refused", func(w *finishWorld) context.Context {
			w.tables[region].Err = ddb("UpdateItem", "AccessDeniedException")
			return context.Background()
		}, "may not write lagotto's global lifecycle item"},
		{"the global item's writes throttled", func(w *finishWorld) context.Context {
			w.tables[region].Err = ddb("TransactWriteItems", "ThrottlingException")
			return context.Background()
		}, "cannot tell whether it may write lagotto's global lifecycle item"},
		{"a dead region's item it may not finish", func(w *finishWorld) context.Context {
			if _, _, err := w.client(PollerOwner("us-west-2")).Observe(context.Background(), Tool, "us-west-2", false); err != nil {
				t.Fatal(err)
			}
			w.tables["us-west-2"].Err = ddb("DeleteItem", "AccessDeniedException")
			return context.Background()
		}, "may not write lagotto's us-west-2 lifecycle item"},
		{"too little time before the deadline", func(w *finishWorld) context.Context {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			t.Cleanup(cancel)
			return ctx
		}, "left before the deadline, under the"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := newFinishWorld(t)
			ctx := c.setup(w)
			before := w.globalRaw()
			var r AccountWideResult
			if ctx == nil {
				// The explicit teardown's deleters, which are no probers.
				cfg := w.cfg(true, DefaultGrace)
				cfg.FinishCheck = true
				r = TearDownAccountWide(context.Background(), cfg, w.awWorld.deps())
			} else {
				r = w.reap(ctx)
			}
			if r.Outcome != AccountWideCannotFinish || !strings.HasPrefix(r.Why, "nothing claimed: ") || !strings.Contains(r.Why, c.why) {
				t.Errorf("outcome %s, why %q; want cannot-finish, %q", r.Outcome, r.Why, c.why)
			}
			if len(w.ev.list()) != 0 {
				t.Errorf("deleted %v", w.ev.list())
			}
			if after := w.globalRaw(); !reflect.DeepEqual(after, before) {
				t.Errorf("the global item was written:\n before %s\n after  %s", before, after)
			}
			if !strings.Contains(w.log(), "account-wide REAP outcome=cannot-finish") {
				t.Errorf("log:\n%s", w.log())
			}
		})
	}
}

// TestAccountWideFinishCheckOnlyWhenAsked: an explicit `lagotto teardown`
// (no FinishCheck) is not held back by a probe it never makes: it tries, and
// reports what it could not do.
func TestAccountWideFinishCheckOnlyWhenAsked(t *testing.T) {
	w := newFinishWorld(t)
	w.deny["policy"] = denied("iam:DeletePolicy")
	r := TearDownAccountWide(context.Background(), w.cfg(true, DefaultGrace), w.deps())
	if r.Outcome != AccountWideRemoved || len(w.probed) != 0 {
		t.Errorf("%+v, probed %v\n%s", r, w.probed, w.log())
	}
}

// TestAccountWideRemovesTeardownGroups (lagotto#382): a region's empty
// lagotto-teardown schedule group, which each poller leaves, goes with the
// account-wide resources, in either path; one still holding a job blocks.
func TestAccountWideRemovesTeardownGroups(t *testing.T) {
	group := func(w *awWorld, schedules ...inventory.Schedule) {
		w.src.SetRegion(inventory.Region{Region: "us-west-2",
			Groups: []inventory.Item{{ARN: inventory.ScheduleGroupARN("us-west-2", acct, runtimeiam.TeardownScheduleGroup),
				Name: runtimeiam.TeardownScheduleGroup, Tags: inventorytest.Tags("us-west-2")}},
			Schedules: schedules})
	}
	w := newAWWorld(t)
	group(w)
	r := w.run(false, 0)
	if r.Outcome != AccountWideWould || !strings.Contains(w.log(), `outcome=would-delete type=AWS::Scheduler::ScheduleGroup name="lagotto-teardown"`) {
		t.Fatalf("report: %+v\n%s", r, w.log())
	}
	if r := w.run(true, 0); r.Outcome != AccountWideRemoved {
		t.Fatalf("reap: %+v\n%s", r, w.log())
	}
	w.deleted(t, append([]string{"delete us-west-2 group lagotto-teardown"}, allAccountWide...)...)

	// Through the last mile's check: the group's delete is probed too.
	fw := newFinishWorld(t)
	group(fw.awWorld)
	fw.deny["us-west-2 group lagotto-teardown"] = denied("scheduler:DeleteScheduleGroup")
	if r := fw.reap(context.Background()); r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "AWS::Scheduler::ScheduleGroup") {
		t.Errorf("a group delete refused: %+v", r)
	}

	// A job still to run in it: blocked, and nothing deleted.
	w = newAWWorld(t)
	group(w, inventory.Schedule{Group: runtimeiam.TeardownScheduleGroup, Name: "lagotto-teardown-us-west-2-1", State: "ENABLED"})
	if r := w.run(true, 0); r.Outcome != AccountWideBlocked || len(w.ev.list()) != 0 {
		t.Errorf("a pending job: %+v, deleted %v", r, w.ev.list())
	}
	// Only the teardown group: lagotto's schedule group stays --plan's.
	if teardownGroup(fp.Resource{Type: inventory.TypeScheduleGroup, Name: "lagotto", Region: "us-west-2"}) {
		t.Error("lagotto's schedule group is the account-wide teardown's")
	}
	// A dead region with nothing but its lagotto-teardown group left has
	// nothing left the account-wide teardown does not remove; the lagotto
	// group is a regional teardown's to finish.
	if lagottoLeft(&inventory.Region{Groups: []inventory.Item{{Name: runtimeiam.TeardownScheduleGroup}}}) {
		t.Error("the lagotto-teardown group counts as left for 'lagotto teardown --plan'")
	}
	if !lagottoLeft(&inventory.Region{Groups: []inventory.Item{{Name: runtimeiam.TeardownScheduleGroup}, {Name: "lagotto"}}}) {
		t.Error("the lagotto schedule group does not count as left")
	}
}

// TestAccountWideFinishCheckBeforeTheGrace (lagotto#383 review): the grace's
// start is a write (the global item made IDLE, and the control region's
// table with it), so with FinishCheck it waits for the same checks a claim
// does, bar the time: a caller who could never end the teardown records
// nothing, and makes no table. No table yet is no reason: the write makes
// it.
func TestAccountWideFinishCheckBeforeTheGrace(t *testing.T) {
	newGraceWorld := func(t *testing.T) *finishWorld {
		return &finishWorld{awWorld: newAWWorld(t), deny: map[string]error{}}
	}
	t.Run("a delete it may not make: nothing recorded, no table", func(t *testing.T) {
		w := newGraceWorld(t)
		w.deny["role "+runtimeiam.SchedulerInvokeRoleName] = denied("iam:DeleteRole")
		r := w.reap(context.Background())
		if r.Outcome != AccountWideCannotFinish || !strings.HasPrefix(r.Why, "nothing recorded: ") || !strings.Contains(r.Why, "may not delete AWS::IAM::Role") {
			t.Errorf("%+v\n%s", r, w.log())
		}
		if _, ok := w.global(); ok || w.writes() != 0 || w.tables[region].Calls("CreateTable") != 0 {
			t.Errorf("recorded: global %v, %d writes", ok, w.writes())
		}
	})
	t.Run("everything allowed, no table yet: recorded, the table made", func(t *testing.T) {
		w := newGraceWorld(t)
		r := w.reap(context.Background())
		if r.Outcome != AccountWideWaiting || r.Why != "the global scope's grace starts now" {
			t.Fatalf("%+v\n%s", r, w.log())
		}
		if g, ok := w.global(); !ok || g.State != lifecycle.StateIdle || g.Lease != nil {
			t.Errorf("global %+v, %v", g, ok)
		}
		if len(w.probed) != len(allAccountWide) || len(w.ev.list()) != 0 {
			t.Errorf("probed %v, deleted %v", w.probed, w.ev.list())
		}
	})
	t.Run("a table there whose writes are refused: nothing recorded", func(t *testing.T) {
		w := newGraceWorld(t)
		if err := w.client("spawn").MarkActive(context.Background(), tags.ToolSpawn, lifecycle.ScopeGlobal); err != nil {
			t.Fatal(err)
		}
		keys := w.tables[region].Keys(lifecycle.TableName)
		w.tables[region].Err = func(op string, _ any) error {
			if op == "UpdateItem" {
				return &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "denied"}
			}
			return nil
		}
		r := w.reap(context.Background())
		if r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "nothing recorded: may not write lagotto's global lifecycle item") {
			t.Errorf("%+v", r)
		}
		// The probes are writes that change nothing.
		if _, ok := w.global(); ok || !reflect.DeepEqual(w.tables[region].Keys(lifecycle.TableName), keys) {
			t.Errorf("recorded: global %v, items %v", ok, w.tables[region].Keys(lifecycle.TableName))
		}
	})
	t.Run("report mode and an explicit teardown are unchanged", func(t *testing.T) {
		w := newGraceWorld(t)
		w.deny["policy"] = denied("iam:DeletePolicy")
		cfg := w.cfg(true, DefaultGrace) // no FinishCheck
		if r := TearDownAccountWide(context.Background(), cfg, w.deps()); r.Outcome != AccountWideWaiting || len(w.probed) != 0 {
			t.Errorf("%+v, probed %v", r, w.probed)
		}
	})
}

// TestAccountWideFinishCheckWritesNothingFirst (lagotto#383 review, mutant
// L-l): past the grace, an ACTIVE global item (a creator's mark long over)
// is recorded IDLE only after the check: one that refuses leaves it ACTIVE.
func TestAccountWideFinishCheckWritesNothingFirst(t *testing.T) {
	w := activeGlobalWorld(t)
	before := w.globalRaw()
	w.deny["policy"] = denied("iam:DeletePolicy")
	r := w.reap(context.Background())
	if r.Outcome != AccountWideCannotFinish || !strings.HasPrefix(r.Why, "nothing claimed: ") {
		t.Fatalf("%+v\n%s", r, w.log())
	}
	if after := w.globalRaw(); !reflect.DeepEqual(after, before) {
		t.Errorf("the global item was written before the check:\n before %s\n after  %s", before, after)
	}
}

// TestAccountWideFalsePositiveSuspends (item 9): a delete its probe allowed
// but IAM then refuses (a Deny on the exact name) deletes nothing, and
// suspends the lease: the grace is kept, not restarted by a Release.
func TestAccountWideFalsePositiveSuspends(t *testing.T) {
	w := newFinishWorld(t)
	g0, _ := w.global()
	w.src.SetAccount(inventory.Account{Policy: inventorytest.Account(acct).Policy})
	w.acct.fail["policy"] = errors.New("AccessDenied: explicit deny on policy/lagotto/lagotto-cli-user")
	r := w.reap(context.Background())
	if r.Outcome != AccountWideFailed || !strings.Contains(r.Why, "nothing was deleted, and the global lease was suspended") {
		t.Fatalf("%+v\n%s", r, w.log())
	}
	g, _ := w.global()
	if g.Lease != nil || g.State != lifecycle.StateIdle || !g.Incomplete || !g.IdleSince.Equal(g0.IdleSince) {
		t.Errorf("global %+v; want IDLE, incomplete, no lease, idle since %s", g, g0.IdleSince)
	}
}

// TestAccountWideRoomRightBeforeTheClaim (item 11): the time is checked
// again after the probes, and right before the claim: probes that take the
// room leave nothing claimed. The room counts a re-check of every region
// before each delete (item 10).
func TestAccountWideRoomRightBeforeTheClaim(t *testing.T) {
	t.Run("probes that take the room", func(t *testing.T) {
		w := activeGlobalWorld(t)
		d := w.deps()
		prober := d.Deleters.Account.(awProber)
		d.Deleters.Account = slowProber{awProber: prober, each: 300 * time.Millisecond}
		cfg := w.cfg(true, DefaultGrace)
		cfg.FinishCheck = true
		ctx, cancel := context.WithTimeout(context.Background(), accountWideLeaseRoom+time.Second)
		defer cancel()
		before := w.globalRaw()
		r := TearDownAccountWide(ctx, cfg, d)
		if r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "left before the deadline") {
			t.Errorf("%+v", r)
		}
		if len(w.ev.list()) != 0 || !reflect.DeepEqual(w.globalRaw(), before) {
			t.Errorf("deleted %v, or the global item was written", w.ev.list())
		}
	})
	t.Run("an idle record that takes the room", func(t *testing.T) {
		w := activeGlobalWorld(t)
		d := w.deps()
		w.tables[region].Err = func(op string, in any) error {
			if tx, ok := in.(*dynamodb.TransactWriteItemsInput); ok && !probeTx(tx) {
				time.Sleep(1500 * time.Millisecond) // the idle record: SetIdleIfUnchanged
			}
			return nil
		}
		cfg := w.cfg(true, DefaultGrace)
		cfg.FinishCheck = true
		ctx, cancel := context.WithTimeout(context.Background(), accountWideLeaseRoom+time.Second)
		defer cancel()
		r := TearDownAccountWide(ctx, cfg, d)
		if r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "left before the deadline") || len(w.ev.list()) != 0 {
			t.Errorf("%+v, deleted %v", r, w.ev.list())
		}
		if g, _ := w.global(); g.Lease != nil {
			t.Errorf("claimed: %+v", g)
		}
	})
	t.Run("the per-delete re-checks are counted", func(t *testing.T) {
		w := newFinishWorld(t)
		d := w.deps()
		// Every region's poller read takes 100 ms (the regions read at
		// once): the footprint read and the timed re-check take 200 ms, and
		// the five deletes' re-checks 500 ms more, past the 550 ms over the
		// room.
		d.Source = slowSource{Source: w.src, each: 100 * time.Millisecond}
		cfg := w.cfg(true, DefaultGrace)
		cfg.FinishCheck = true
		ctx, cancel := context.WithTimeout(context.Background(), accountWideLeaseRoom+550*time.Millisecond)
		defer cancel()
		r := TearDownAccountWide(ctx, cfg, d)
		if r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "left before the deadline") || len(w.ev.list()) != 0 {
			t.Errorf("%+v, deleted %v", r, w.ev.list())
		}
	})

	// lagotto#393: each part of the run under the lease is counted as long
	// as its read-only twin took. In each, the time left after the probes
	// covers the room and what the probes took, but not the part counted
	// from them as well: a check that left that part out would claim.
	roomAfter := func(t *testing.T, w *finishWorld, d AccountWideDeps, extra time.Duration) AccountWideResult {
		t.Helper()
		cfg := w.cfg(true, DefaultGrace)
		cfg.FinishCheck = true
		ctx, cancel := context.WithTimeout(context.Background(), accountWideLeaseRoom+extra)
		defer cancel()
		before := w.globalRaw()
		r := TearDownAccountWide(ctx, cfg, d)
		if r.Outcome != AccountWideCannotFinish || !strings.Contains(r.Why, "a claimed run needs") {
			t.Errorf("%+v\n%s", r, w.log())
		}
		if len(w.ev.list()) != 0 || !reflect.DeepEqual(w.globalRaw(), before) {
			t.Errorf("deleted %v, or the global item was written", w.ev.list())
		}
		return r
	}
	t.Run("the footprint read again is counted", func(t *testing.T) {
		// The footprint read takes 1 s, and the read under the lease is
		// counted as 1 s more, past the 1.5 s over the room.
		w := newFinishWorld(t)
		d := w.deps()
		cfg := w.cfg(true, DefaultGrace)
		d.Gather = func(ctx context.Context) (inventory.Facts, error) {
			time.Sleep(time.Second)
			return gatherAll(ctx, cfg, d)
		}
		roomAfter(t, w, d, 1500*time.Millisecond)
	})
	t.Run("the deletes are counted as their calls", func(t *testing.T) {
		// Five probes of 200 ms: 1 s gone, and 1.48 s more counted for the
		// deletes (the three roles' and the policy's 8/5 of their probes,
		// the profile's its probe), past the 1.2 s left over the room. A
		// delete counted as only its probe (1 s) would fit.
		w := newFinishWorld(t)
		d := w.deps()
		d.Deleters.Account = slowProber{awProber: d.Deleters.Account.(awProber), each: 200 * time.Millisecond}
		roomAfter(t, w, d, 2200*time.Millisecond)
	})
	t.Run("the deletes are counted as long as their probes", func(t *testing.T) {
		// Five probes of 200 ms: 1 s gone, and 1 s more counted for the
		// deletes, past the 1.5 s over the room.
		w := newFinishWorld(t)
		d := w.deps()
		d.Deleters.Account = slowProber{awProber: d.Deleters.Account.(awProber), each: 200 * time.Millisecond}
		roomAfter(t, w, d, 1500*time.Millisecond)
		if len(w.probed) != len(allAccountWide) {
			t.Errorf("probed %v, want the %d deletes", w.probed, len(allAccountWide))
		}
	})
	t.Run("the heartbeats are counted as long as a probe write", func(t *testing.T) {
		// The global item's probe takes 900 ms, one of its three writes
		// 300 ms: a heartbeat before each of the five deletes is 1.5 s more,
		// past the 1.8 s over the room.
		w := newFinishWorld(t)
		w.tables[region].Err = func(op string, in any) error {
			if tx, ok := in.(*dynamodb.TransactWriteItemsInput); ok && probeTx(tx) {
				time.Sleep(900 * time.Millisecond)
			}
			return nil
		}
		roomAfter(t, w, w.deps(), 1800*time.Millisecond)
	})
	t.Run("a dead region's end is counted", func(t *testing.T) {
		// us-west-2's item is dead (IDLE, no poller): its probe takes
		// 400 ms, and its end three times that, 1.2 s more, past the 1 s
		// over the room.
		w := newFinishWorld(t)
		if _, _, err := w.client(PollerOwner("us-west-2")).Observe(context.Background(), Tool, "us-west-2", false); err != nil {
			t.Fatal(err)
		}
		w.tables["us-west-2"].Err = func(op string, in any) error {
			if tx, ok := in.(*dynamodb.TransactWriteItemsInput); ok && probeTx(tx) {
				time.Sleep(400 * time.Millisecond)
			}
			return nil
		}
		roomAfter(t, w, w.deps(), time.Second)
	})
}

// activeGlobalWorld is a finishWorld whose global item is ACTIVE, from a
// creator whose mark ended past the grace: a run past the grace records it
// IDLE before it claims, so a write made before the checks shows.
func activeGlobalWorld(t *testing.T) *finishWorld {
	w := &finishWorld{awWorld: newAWWorld(t), deny: map[string]error{}}
	w.advance(-(DefaultGrace + CreatorMarkBound + time.Hour))
	if err := MarkActive(context.Background(), w.client("an old deploy"), lifecycle.ScopeGlobal, "deploy"); err != nil {
		t.Fatal(err)
	}
	w.advance(DefaultGrace + CreatorMarkBound + time.Hour)
	if g, _ := w.global(); g.State != lifecycle.StateActive {
		t.Fatalf("setup: %+v", g)
	}
	return w
}

// probeTx reports whether tx is a permission probe (lifecycle
// ProbeTeardown): a condition no item meets.
func probeTx(tx *dynamodb.TransactWriteItemsInput) bool {
	for _, it := range tx.TransactItems {
		if it.ConditionCheck != nil && strings.Contains(aws.ToString(it.ConditionCheck.ConditionExpression), "attribute_not_exists(#pk)") &&
			strings.Contains(aws.ToString(it.ConditionCheck.ConditionExpression), "attribute_exists(#pk)") {
			return true
		}
	}
	return false
}

// slowProber is awProber whose every probe takes each.
type slowProber struct {
	awProber
	each time.Duration
}

func (p slowProber) CanDeleteRole(ctx context.Context, n string) error {
	time.Sleep(p.each)
	return p.awProber.CanDeleteRole(ctx, n)
}

func (p slowProber) CanDeleteInstanceProfile(ctx context.Context, n string) error {
	time.Sleep(p.each)
	return p.awProber.CanDeleteInstanceProfile(ctx, n)
}

func (p slowProber) CanDeletePolicy(ctx context.Context) error {
	time.Sleep(p.each)
	return p.awProber.CanDeletePolicy(ctx)
}

// slowSource is a Source whose regions' poller reads each take each.
type slowSource struct {
	inventory.Source
	each time.Duration
}

func (s slowSource) Region(r string) inventory.RegionSource {
	return slowRegion{RegionSource: s.Source.Region(r), each: s.each}
}

type slowRegion struct {
	inventory.RegionSource
	each time.Duration
}

func (r slowRegion) Poller(ctx context.Context) (*inventory.Item, string, error) {
	time.Sleep(r.each)
	return r.RegionSource.Poller(ctx)
}

// TestAccountWideLeaseEnd (item 10): with LeaseEnd, a lease end that has to
// be tried again pauses LeaseEnd/8 between tries, and one that never
// answers gives up within LeaseEnd, so it fits the time the last mile's
// hook waits.
func TestAccountWideLeaseEnd(t *testing.T) {
	// A run whose only delete fails (it suspends), with the suspend
	// throttled twice.
	setup := func(t *testing.T) (*awWorld, AccountWideConfig) {
		w := newAWWorld(t)
		w.src.SetAccount(inventory.Account{Policy: inventorytest.Account(acct).Policy})
		w.acct.fail["policy"] = errors.New("DeleteConflict")
		return w, w.cfg(true, 0)
	}
	t.Run("retries pause LeaseEnd/8", func(t *testing.T) {
		w, cfg := setup(t)
		var mu sync.Mutex
		var pauses []time.Duration
		cfg.Sleep = func(_ context.Context, d time.Duration) error {
			mu.Lock()
			pauses = append(pauses, d)
			mu.Unlock()
			return nil
		}
		cfg.LeaseEnd = 2 * time.Second
		fails := 0
		armed := false
		w.acct.before = func(string) { mu.Lock(); armed = true; mu.Unlock() }
		w.tables[region].Err = func(op string, in any) error {
			mu.Lock()
			defer mu.Unlock()
			if u, ok := in.(*dynamodb.UpdateItemInput); armed && ok && strings.Contains(aws.ToString(u.UpdateExpression), "#incomplete = :true") && fails < 2 {
				fails++
				return &smithy.GenericAPIError{Code: "ThrottlingException", Message: "slow down"}
			}
			return nil
		}
		r := TearDownAccountWide(context.Background(), cfg, w.deps())
		mu.Lock()
		failed := fails
		mu.Unlock()
		if g, _ := w.global(); failed != 2 || g.Lease != nil || !g.Incomplete {
			t.Fatalf("suspend failed %d times; global %+v; %+v", failed, g, r)
		}
		mu.Lock()
		defer mu.Unlock()
		short := 0
		for _, p := range pauses {
			if p == cfg.LeaseEnd/8 {
				short++
			}
			if p > time.Second {
				t.Errorf("a pause of %s", p)
			}
		}
		if short < 2 {
			t.Errorf("pauses %v: want the suspend's two at LeaseEnd/8", pauses)
		}
	})
	t.Run("a lease end that never answers gives up within LeaseEnd", func(t *testing.T) {
		w, cfg := setup(t)
		cfg.LeaseEnd = 300 * time.Millisecond
		cfg.Sleep = sleep
		var mu sync.Mutex
		armed, cut := false, false
		w.acct.before = func(string) { mu.Lock(); armed = true; mu.Unlock() }
		// The suspend's UpdateItem waits for its context, and then fails as
		// the SDK's would: nothing written.
		w.tables[region].Hook = func(hctx context.Context, op string) {
			mu.Lock()
			a := armed
			mu.Unlock()
			if a && op == "UpdateItem" {
				<-hctx.Done()
				mu.Lock()
				cut = true
				mu.Unlock()
			}
		}
		w.tables[region].Err = func(op string, _ any) error {
			mu.Lock()
			defer mu.Unlock()
			if cut && op == "UpdateItem" {
				cut = false
				return context.DeadlineExceeded
			}
			return nil
		}
		start := time.Now()
		r := TearDownAccountWide(context.Background(), cfg, w.deps())
		if el := time.Since(start); el > cfg.LeaseEnd+500*time.Millisecond {
			t.Errorf("the lease end took %s with a LeaseEnd of %s", el, cfg.LeaseEnd)
		}
		if !strings.Contains(w.log(), "left held (the suspend failed") {
			t.Errorf("%+v\n%s", r, w.log())
		}
	})
}
