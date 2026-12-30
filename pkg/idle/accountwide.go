package idle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/permission"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// The account-wide teardown (lagotto#340, #345, #346). lagotto's account-wide
// resources (the poller role, the Scheduler invoke role, lagotto-instance-role
// and its profile, the profiles setup made for authorized instance roles, and
// lagotto-cli-user when nothing is attached to it) are removed by exactly one
// kind of actor: the CLI, from its lazy last mile or from `lagotto teardown`.
// The pollers never touch them; each removes only its own region.
//
// The actor works under the lease on lagotto's global scope (the item
// tool#lagotto#global in ControlRegion's spore-host-lifecycle table).
//
// Every creator of something account-wide (setup, deploy, watch, launch)
// marks the global scope (lifecycle Mark) before it creates anything, and
// ends its mark when it finishes (MarkDone). No writer idles an item: the
// actor judges each one from what it holds and its times (WhyInUse:
// lifecycle InUse and IdleSince, with CreatorMarkBound). While a creator's
// mark is younger than CreatorMarkBound the scope is in use; an older one is
// a creator that died, and a mark whose end failed is one of those.
//
// The actor writes to an item, global or regional, only on condition that
// it is still exactly as it judged it (lifecycle SetIdleIfUnchanged and
// ClaimIfUnchanged: epoch, state, lease, marks, last activity), so it never
// erases a creator's mark. A creator that marks while the actor holds the lease
// waits for it (lifecycle MarkActive, up to CreatorWait); the actor re-checks
// before each delete, and gives the lease back at once when something is in
// use. It may delete only while all of these hold, re-checked before each:
//
//   - no region has a poller function;
//   - no lagotto-teardown one-shot job is pending in any region (they run as
//     the Scheduler invoke role);
//   - no region's lagotto lifecycle item is in use (WhyInUse: a live
//     creator mark, a hold, a live lease, or an older lagotto's ACTIVE); a
//     dead one (below) is finished first, as judged, and then none may be
//     left;
//   - it holds the global lease, claimed at the epoch it judged.
//
// A read that fails, or a footprint that is not complete, means "don't". A
// run that has exited never makes a creator wait: one that fails before any
// delete releases the lease; one that fails partway suspends it
// (Lease.Suspend: IDLE, incomplete, no lease), and the next run resumes it
// with no grace. On success it finishes the global lease (the item is
// deleted) and closes the control region's table if nothing is left in it.
//
// The global scope's grace (AccountWideConfig.Grace) runs from when it
// stopped being in use (lifecycle IdleSince: the last creator's end, or its
// mark's bound), so a `lagotto setup` that deploys no poller is not undone
// by the next command's last mile. An explicit `lagotto teardown` uses no
// grace.
//
// A regional item not in use (its lease gone stale, its creators ended or
// dead), in a region with no poller function and no job left, is dead: nothing will carry it on. In reap mode the actor
// finishes it and closes that region's table, and the deletes go ahead.
//
// Each region's empty lagotto-teardown schedule group is the actor's too
// (lagotto#382): a poller's one-shot jobs run from it after its function is
// gone, so the poller cannot remove it, and once no poller and no job is left
// anywhere nothing else will. It goes with the account-wide resources.
// Anything else of lagotto's left in a region (tables, a bucket, the lagotto
// schedule group: a regional teardown that stopped partway) needs nothing
// account-wide, and is 'lagotto teardown --plan''s to remove. A function left
// there is a poller, and blocks.
//
// The CLI's last mile claims nothing it cannot finish (libs#79,
// AccountWideConfig.FinishCheck): before the claim it checks, changing
// nothing, that the caller's own credentials may make every delete of the
// plan and every lifecycle write the run makes.

// AccountWideConfig is one run of the account-wide teardown.
type AccountWideConfig struct {
	AccountID string
	// Owner is the lifecycle client's owner, to recognise this run's own
	// global lease after a claim whose answer was lost.
	Owner string
	// Reap deletes. False is report mode: it reads, plans, and writes
	// nothing.
	Reap bool
	// Grace is how long the global scope must have been idle before the
	// resources go: DefaultGrace from the last mile, 0 from an explicit
	// `lagotto teardown`.
	Grace time.Duration
	// Only, when set, limits the deletes to these ARNs (`teardown --plan`).
	Only map[string]bool
	// The context's deadline bounds the whole run; nothing is waited for (a
	// global lease another run holds is "later").
	Options inventory.Options
	Now     func() time.Time
	Logf    func(format string, args ...any)
	Sleep   func(ctx context.Context, d time.Duration) error

	// Excluding, when set, is a region whose lifecycle item and regional
	// resources the caller is about to remove itself (`teardown
	// --iam-roles`' check before its regional deletes, report mode): they
	// do not block. Its poller and jobs still do.
	Excluding string

	// Forecast, in report mode, reports the plan as it stands once the
	// pollers have removed their regions (lagotto#344). A region whose
	// poller will remove it (its function lagotto's, its rate schedule
	// ENABLED, no one-shot job pending, the region idle and its item not in
	// use) is pending, not a blocker (AccountWideResult.Pending), and the
	// outcome is AccountWideWouldAfterPollers. Without it the last mile's
	// report never shows the plan: in report mode no poller removes its
	// region, and each poller's report restarts its grace (Lease.Release),
	// so idle regions whose graces end hours apart are never past them at
	// once. The last mile sets it; `teardown --iam-roles`' check, which
	// needs every poller gone, does not. Reap mode ignores it.
	Forecast bool

	// FinishCheck: reap mode writes nothing (no grace started, no global
	// lease, no dead region's item) unless it can carry the run to its end
	// with the caller's own credentials (libs#79): every delete of the plan
	// would delete, is gone or is kept, and is allowed (footprint
	// Finishable, with the deleters' probes, inventory.AccountProber); and
	// every lifecycle write is allowed (lifecycle ProbeTeardown, on the global
	// item and each dead region's). Before a claim, also room before the
	// context's deadline for the work under the lease (a second footprint
	// read, a re-check of every region before each delete, the deletes and
	// their heartbeats, the dead items' finishes, each as long as its
	// read-only twin took in this run: finishCheck) and the lease's end,
	// checked before the probes, after them, and right before the claim.
	// Anything it cannot tell is a no (AccountWideCannotFinish).
	// The last mile sets it: a lease a CLI could not end would keep every
	// creator waiting until it went stale, and a grace it started but could
	// never end would leave the global item, and its table, for good. An
	// explicit `lagotto teardown` does not: it reports what it could not do.
	FinishCheck bool

	// LeaseEnd, when set, bounds each end of the global lease (Release,
	// Suspend, and the give-back of a claim whose answer was lost), with its
	// retries, which then pause LeaseEnd/8 apart rather than 1 s: the last
	// mile sets it to the time its hook waits after the run's deadline, so a
	// lease end that has to be tried again still ends before the process
	// exits. Zero is 30 s (freshContext) and 1 s pauses.
	LeaseEnd time.Duration

	// sequential reads the regions, and a region's reads, one at a time
	// (the model check's scheduler needs one step at a time per actor).
	sequential bool
}

// leaseEndContext is the context of a lease's end: ctx uncancelled, until
// LeaseEnd from now or LeaseEnd past ctx's deadline, whichever is first
// (freshContext's 30 s when LeaseEnd is unset). Every end of one run is
// made from the run's own ctx, so the ends share that one bound: one after
// another (a dead region's give-back, then the global lease's suspend),
// they still end within LeaseEnd of the run's deadline, the reserve the
// last mile's hook keeps for them (lagotto#395).
func (c AccountWideConfig) leaseEndContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.LeaseEnd <= 0 {
		return freshContext(ctx)
	}
	by := time.Now().Add(c.LeaseEnd)
	if d, ok := ctx.Deadline(); ok && d.Add(c.LeaseEnd).Before(by) {
		by = d.Add(c.LeaseEnd)
	}
	return context.WithDeadline(context.WithoutCancel(ctx), by)
}

// end is how this run's leases end when the work under them fails: on
// leaseEndContext, paced by leaseEndSleep. A dead region's give-back is one
// (finishDeadRegion), so it is bounded like the global lease's.
func (c AccountWideConfig) end() leaseEnd {
	return leaseEnd{ctx: c.leaseEndContext, sleep: c.leaseEndSleep()}
}

// leaseEndSleep is the pause between a lease end's tries: LeaseEnd/8 when
// set, so that every try fits in it, and Sleep's 1 s otherwise.
func (c AccountWideConfig) leaseEndSleep() func(context.Context, time.Duration) error {
	if c.LeaseEnd <= 0 {
		return c.Sleep
	}
	return func(ctx context.Context, d time.Duration) error { return c.Sleep(ctx, min(d, c.LeaseEnd/8)) }
}

func (c AccountWideConfig) withDefaults() AccountWideConfig {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	if c.Sleep == nil {
		c.Sleep = sleep
	}
	return c
}

// forecast reports whether this run reports the plan as it stands once the
// pollers have removed their regions (Forecast, report mode only).
func (c AccountWideConfig) forecast() bool { return c.Forecast && !c.Reap }

func (c AccountWideConfig) label() string {
	if c.Reap {
		return "REAP"
	}
	return "REPORT"
}

// AccountWideDeps are what the account-wide teardown reads and deletes with.
type AccountWideDeps struct {
	// Lifecycle needs a ControlRegion; without one the run is skipped.
	Lifecycle *lifecycle.Client
	// Source reads the footprint, and before each delete every region's
	// poller and one-shot jobs. Report mode with Regions and Gather set
	// needs none.
	Source inventory.Source
	// Regions, when set, are the account's enabled regions (the last
	// mile's); otherwise Source lists them.
	Regions []string
	// Gather, when set, is the first footprint of every region (the last
	// mile's, read once per run). The footprint read under the global lease
	// is always a fresh one from Source.
	Gather func(ctx context.Context) (inventory.Facts, error)
	// Deleters: only Account is used.
	Deleters inventory.Deleters
}

// AccountWideOutcome is what a run decided.
type AccountWideOutcome string

// Outcomes.
const (
	// AccountWideSkipped: no global scope (outside aws and aws-us-gov).
	AccountWideSkipped AccountWideOutcome = "skipped"
	// AccountWideNothing: nothing account-wide is left, and no global item.
	AccountWideNothing AccountWideOutcome = "nothing"
	// AccountWideBlocked: a condition holds the resources (Blockers).
	AccountWideBlocked AccountWideOutcome = "blocked"
	// AccountWideWaiting: the global scope's grace has not passed, or
	// another actor holds the global lease.
	AccountWideWaiting AccountWideOutcome = "waiting"
	// AccountWideWould: report mode: the resources would go now.
	AccountWideWould AccountWideOutcome = "would-remove"
	// AccountWideWouldAfterPollers: report mode with Forecast: the
	// resources would go once the pollers of the regions in Pending have
	// removed those regions, and nothing else blocks (lagotto#344).
	AccountWideWouldAfterPollers AccountWideOutcome = "would-remove-after-pollers"
	// AccountWideRemoved: reap mode removed them, and the global item.
	AccountWideRemoved AccountWideOutcome = "removed"
	// AccountWideHeld: reap mode stopped partway; the global lease is left
	// held for the next run.
	AccountWideHeld AccountWideOutcome = "held"
	// AccountWideLeaseLost: reap mode's global lease was taken over while it
	// held it (it went stale, or another run took it); it stopped. A
	// creator's mark does not take it: the mark waits for the lease, and the
	// creator's regional mark stops the run at its next re-check.
	AccountWideLeaseLost AccountWideOutcome = "lease-lost"
	// AccountWideFailed: a read failed before anything was decided.
	AccountWideFailed AccountWideOutcome = "failed"
	// AccountWideCannotFinish: reap mode with FinishCheck claimed nothing,
	// and recorded nothing: it could not tell that it could carry the run to
	// its end (Why).
	AccountWideCannotFinish AccountWideOutcome = "cannot-finish"
)

// AccountWideResult is what one run did.
type AccountWideResult struct {
	Outcome  AccountWideOutcome
	Why      string
	Blockers []string
	// Plan and Result are the deletes planned and run (report mode: re-checked
	// only).
	Plan   *fp.Plan
	Result *fp.Result
	Err    error
	// ReadFailed: a blocker is a read that failed, not something in use.
	ReadFailed bool
	// Pending (AccountWideWouldAfterPollers) are the regions whose pollers
	// remove them first, and when: one line each.
	Pending []string
	// Kept are the account-wide resources the run leaves, and why:
	// lagotto-cli-user while something is attached to it, what is not
	// lagotto's to delete, and what an active resource depends on.
	Kept []inventory.Kept
}

// TearDownAccountWide is one run of the account-wide teardown.
func TearDownAccountWide(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps) AccountWideResult {
	cfg = cfg.withDefaults()
	lc := d.Lifecycle
	var kept []inventory.Kept // as of the latest footprint read
	log := func(r AccountWideResult) AccountWideResult {
		if r.Kept == nil {
			r.Kept = kept
		}
		line := fmt.Sprintf("account-wide %s outcome=%s why=%q", cfg.label(), r.Outcome, r.Why)
		if len(r.Blockers) > 0 {
			line += fmt.Sprintf(" blockers=%q", strings.Join(r.Blockers, "; "))
		}
		if len(r.Pending) > 0 {
			line += fmt.Sprintf(" pending=%q", strings.Join(r.Pending, "; "))
		}
		if r.Err != nil {
			line += fmt.Sprintf(" error=%q", r.Err.Error())
		}
		cfg.Logf("%s", line)
		return r
	}
	// blockedResult is a blocked outcome, not yet logged (giveBack logs it
	// once the lease is given back); blocked logs it.
	blockedResult := func(why string, blockers []blocker) AccountWideResult {
		r := AccountWideResult{Outcome: AccountWideBlocked, Why: why}
		for _, b := range blockers {
			r.Blockers = append(r.Blockers, b.text)
			r.ReadFailed = r.ReadFailed || b.readFailed
		}
		return r
	}
	blocked := func(why string, blockers []blocker) AccountWideResult { return log(blockedResult(why, blockers)) }
	control, err := lc.RegionFor(lifecycle.ScopeGlobal)
	if err != nil {
		return log(AccountWideResult{Outcome: AccountWideSkipped, Why: err.Error()})
	}
	// The judgement of the global item: every write to it below is
	// conditional on exactly this (its epoch, state, lease and mark).
	g, gok, err := lc.Get(ctx, Tool, lifecycle.ScopeGlobal)
	if err != nil {
		return log(AccountWideResult{Outcome: AccountWideFailed, Why: "could not read the global item", Err: err})
	}
	if gok && g.Lease != nil && !lc.LeaseStale(g) {
		return log(AccountWideResult{Outcome: AccountWideWaiting, Why: "an account-wide teardown holds the global lease (" + g.Lease.Owner + ")"})
	}
	if why := WhyInUse(lc, g); gok && why != "" {
		// A creator (setup, deploy, watch, launch) is running: the scope is
		// idle once the last one ends its mark, or its mark is past
		// CreatorMarkBound.
		return blocked("a creator is running (lagotto's global scope is in use)", []blocker{inUse("global: " + why)})
	}

	// The regions' lifecycle items first: while lagotto is in use one of
	// them says so, and no footprint is needed.
	regions := d.Regions
	if regions == nil {
		if regions, err = d.Source.EnabledRegions(ctx); err != nil {
			return log(AccountWideResult{Outcome: AccountWideFailed, Why: "could not list the account's regions", Err: err})
		}
	}
	if b := itemBlockers(lc, excluding(regionChecks(ctx, cfg, d, regions, false), cfg.Excluding)); len(b) > 0 {
		return blocked("the account-wide resources are still needed", b)
	}
	gather := d.Gather
	if gather == nil {
		gather = func(ctx context.Context) (inventory.Facts, error) { return gatherAll(ctx, cfg, d) }
	}
	gatherStart := time.Now()
	facts, err := gather(ctx)
	if err != nil {
		return log(AccountWideResult{Outcome: AccountWideFailed, Why: "could not read the footprint", Err: err})
	}
	blockers, dead, pending := accountWideBlockers(ctx, cfg, d, facts)
	// The read and its judgement, which the run under the lease makes again.
	gatherTook := time.Since(gatherStart)
	planned, kept := accountWideResources(facts, cfg)
	if len(planned) == 0 && !gok && len(dead) == 0 && len(blockers) == 0 {
		if cfg.Reap {
			// A run that finished the global item but not the close.
			if items, exists, err := lc.ListItems(ctx, control); err == nil && exists && len(items) == 0 {
				if _, err := lc.CloseTableIfEmpty(ctx, control); err != nil {
					cfg.Logf("account-wide %s close_table=failed region=%s error=%q", cfg.label(), control, err.Error())
				}
			}
		}
		return log(AccountWideResult{Outcome: AccountWideNothing, Why: "nothing account-wide is left"})
	}
	if len(blockers) > 0 {
		return blocked("the account-wide resources are still needed", blockers)
	}

	// A run that stopped partway (suspended, or a lease gone stale) is
	// resumed at once: its grace had passed.
	if gok && (g.Incomplete || g.Lease != nil) {
		cfg.Grace = 0
	}
	// The grace runs from when the scope stopped being in use, as read
	// (lifecycle IdleSince); an absent item (an older lagotto made the IAM)
	// has not started it, and reap mode starts it now.
	since := lc.IdleSince(g, CreatorMarkBound)
	started := gok && !since.IsZero()
	if cfg.Grace > 0 && (!started || cfg.Now().Sub(since) < cfg.Grace) {
		why := "the global scope's grace has not started (reap mode would start it now)"
		if started {
			why = fmt.Sprintf("the global scope has been idle for %s of its %s grace", max(cfg.Now().Sub(since), 0).Round(time.Minute), cfg.Grace)
		} else if cfg.Reap {
			// Recorded idle from now, as judged (the item made IDLE, and
			// the control region's table with it when there is none). With
			// FinishCheck, only once it is clear the caller could carry the
			// teardown this starts to its end (every delete, every lifecycle
			// write): a grace started for a caller who could never end it
			// would leave the item, and its table, for good. No table yet is
			// no reason: the write makes it, and the claim probes it.
			if cfg.FinishCheck {
				if why, _ := finishCheck(ctx, cfg, d, facts, planned, dead, 0, false); why != "" {
					return log(AccountWideResult{Outcome: AccountWideCannotFinish, Why: "nothing recorded: " + why})
				}
			}
			if _, err := idleAsJudged(ctx, lc, lifecycle.ScopeGlobal, lifecycle.ExpectOf(g, gok)); err != nil {
				return globalWriteFailed(err, log, blocked)
			}
			why = "the global scope's grace starts now"
		}
		return log(AccountWideResult{Outcome: AccountWideWaiting, Why: why})
	}
	if !cfg.Reap {
		// Report mode writes nothing: it says what reap mode would do.
		for _, r := range dead {
			cfg.Logf("account-wide %s dead_item=would-finish region=%s", cfg.label(), r.region)
		}
		plan, res, deps, err := accountWidePlan(ctx, cfg, d, facts, planned, nil)
		kept = append(kept, deps...)
		if len(pending) > 0 {
			// The plan from this footprint is the one reap mode makes once
			// those pollers have run: an idle region's resources are not
			// active, so they keep nothing account-wide (inventory.Classify),
			// and what a poller leaves of its region (the lagotto-teardown
			// group) needs nothing account-wide.
			return log(AccountWideResult{Outcome: AccountWideWouldAfterPollers, Why: "nothing else needs them: they go once the pollers have removed their regions",
				Pending: pending, Plan: plan, Result: res, Err: err})
		}
		return log(AccountWideResult{Outcome: AccountWideWould, Why: "nothing needs them", Plan: plan, Result: res, Err: err})
	}

	// Reap. The global scope not in use and past its grace, as judged:
	// recorded IDLE if it is not (absent, or ACTIVE with no live mark), then
	// claimed, each only if it is still exactly what was read. With
	// FinishCheck, only once it is clear the run can end what it claims.
	var need time.Duration
	if cfg.FinishCheck {
		var why string
		if why, need = finishCheck(ctx, cfg, d, facts, planned, dead, gatherTook, true); why != "" {
			return log(AccountWideResult{Outcome: AccountWideCannotFinish, Why: "nothing claimed: " + why})
		}
	}
	expect, err := idleAsJudged(ctx, lc, lifecycle.ScopeGlobal, lifecycle.ExpectOf(g, gok))
	if err != nil {
		return globalWriteFailed(err, log, blocked)
	}
	if why := roomFor(ctx, need); cfg.FinishCheck && why != "" {
		// Checked again right before the claim: the idle record may have
		// taken what was left.
		return log(AccountWideResult{Outcome: AccountWideCannotFinish, Why: "nothing claimed: " + why})
	}
	gl, err := claimGlobal(ctx, cfg, lc, expect)
	if err != nil {
		var nc *lifecycle.NotClaimableError
		switch {
		case errors.As(err, &nc) && strings.HasPrefix(nc.Reason, "changed"):
			return globalWriteFailed(err, log, blocked)
		case errors.Is(err, lifecycle.ErrNotClaimable):
			return log(AccountWideResult{Outcome: AccountWideWaiting, Why: "the global lease was not taken", Err: err})
		}
		return log(AccountWideResult{Outcome: AccountWideFailed, Why: "the global lease was not taken", Err: err})
	}
	if need > 0 {
		// What FinishCheck budgeted for the run under the lease, to hold
		// against the time it takes.
		cfg.Logf("account-wide %s claim=ok lease=%s scope=%s need=%s", cfg.label(), shortToken(gl.Token()), lifecycle.ScopeGlobal, need.Round(time.Millisecond))
	} else {
		cfg.Logf("account-wide %s claim=ok lease=%s scope=%s", cfg.label(), shortToken(gl.Token()), lifecycle.ScopeGlobal)
	}
	// The lease's ends. Nothing a run that has exited leaves may make a
	// creator wait: the lease is released (nothing deleted, or something in
	// use), or suspended (an incomplete teardown, no lease, resumed by the
	// next run). Only a write that fails leaves it live, to go stale.
	// Each is tried again on failure (a throttle, a dropped connection): a
	// lease these leave live keeps every creator waiting until it is stale.
	// They run with a fresh context of their own: a run whose context was
	// cancelled (the CLI interrupted, its budget spent) still gives its
	// lease back.
	leaseWrite := func(w func(context.Context) error) error {
		wctx, cancel := cfg.leaseEndContext(ctx)
		defer cancel()
		return retryOp(wctx, Config{Sleep: cfg.leaseEndSleep()}, func() error {
			if err := w(wctx); errors.Is(err, lifecycle.ErrLeaseLost) {
				return &final{err}
			} else {
				return err
			}
		})
	}
	giveBack := func(r AccountWideResult) AccountWideResult {
		if err := leaseWrite(gl.Release); err != nil && !errors.Is(err, lifecycle.ErrLeaseLost) {
			cfg.Logf("account-wide %s lease=release-failed error=%q", cfg.label(), err.Error())
			r.Err = errors.Join(r.Err, err)
		}
		return log(r)
	}
	suspendFor := func(why string, err error, plan *fp.Plan, res *fp.Result, blockers []blocker) AccountWideResult {
		if errors.Is(err, lifecycle.ErrLeaseLost) {
			return log(AccountWideResult{Outcome: AccountWideLeaseLost, Why: why + ": the global lease was taken over; stopped", Err: err, Plan: plan, Result: res})
		}
		// Suspended, not released, even with nothing deleted: a delete
		// that failed or was refused (a probe's false positive), or a
		// footprint it could not read, is not activity, so the grace is
		// kept, not restarted (Release would make the item ACTIVE).
		lease := "suspended"
		if serr := leaseWrite(gl.Suspend); serr != nil {
			lease, err = "left held (the suspend failed: it goes stale in 20 min)", errors.Join(err, serr)
		}
		cfg.Logf("account-wide %s lease=%s reason=%q", cfg.label(), lease, why+"; the next run resumes it")
		r := AccountWideResult{Outcome: AccountWideHeld, Why: why, Err: err, Plan: plan, Result: res}
		if count(res, fp.OutcomeDeleted) == 0 && why != "could not finish the global lease" {
			r.Outcome, r.Why = AccountWideFailed, why+"; nothing was deleted, and the global lease was "+lease
		}
		for _, b := range blockers {
			r.Blockers = append(r.Blockers, b.text)
			r.ReadFailed = r.ReadFailed || b.readFailed
		}
		return log(r)
	}
	suspend := func(why string, err error, plan *fp.Plan, res *fp.Result) AccountWideResult {
		return suspendFor(why, err, plan, res, nil)
	}
	facts, err = gatherAll(ctx, cfg, d)
	if err != nil {
		return suspend("could not read the footprint under the global lease", err, nil, nil)
	}
	_, kept = accountWideResources(facts, cfg)
	if blockers, dead, _ = accountWideBlockers(ctx, cfg, d, facts); len(blockers) > 0 {
		if !anyInUse(blockers) {
			// Only reads that failed, or that the deadline cut off:
			// suspended.
			return suspendFor("could not read the footprint in full under the global lease", unreadErr(ctx, blockers), nil, nil, blockers)
		}
		// Something appeared since, deadline or not: the lease goes back
		// (its end has a context of its own).
		r := giveBack(blockedResult("the account-wide resources are needed again", blockers))
		return r
	}
	for _, r := range dead {
		switch err := finishDeadRegion(ctx, cfg, lc, r); {
		case errors.Is(err, lifecycle.ErrNotClaimable):
			// It changed since it was judged dead (a creator, a watch
			// --local, marked it): in use again, deadline or not.
			return giveBack(blockedResult("the account-wide resources are needed again", []blocker{inUse(r.region + ": its lifecycle item changed since it was judged dead")}))
		case err != nil:
			return suspend("could not finish "+r.region+"'s dead lifecycle item", err, nil, nil)
		}
	}
	planned, kept = accountWideResources(facts, cfg)
	plan, res, deps, err := accountWidePlan(ctx, cfg, d, facts, planned, gl)
	kept = append(kept, deps...)
	var be *blockedError
	if errors.As(err, &be) && !anyInUse(be.blockers) {
		// A re-check whose reads all failed, or that the deadline cut off:
		// suspended, whether or not something was deleted.
		return suspendFor("a re-check before a delete could not read every region", unreadErr(ctx, be.blockers), plan, res, be.blockers)
	}
	if errors.As(err, &be) {
		// A creator arrived mid-run: the run stopped at its re-check. With
		// nothing deleted the lease goes back at once, so the creator's
		// global mark does not wait for it; with something deleted it is
		// suspended (incomplete, no lease), so the next run, once the
		// creator is done, finishes what this one started.
		if count(res, fp.OutcomeDeleted) > 0 {
			r := blockedResult("a creator arrived mid-run", be.blockers)
			r.Outcome, r.Err, r.Plan, r.Result = AccountWideHeld, err, plan, res
			lease := "suspended"
			if serr := leaseWrite(gl.Suspend); serr != nil {
				lease, r.Err = "left held (the suspend failed: it goes stale in 20 min)", errors.Join(r.Err, serr)
			}
			cfg.Logf("account-wide %s lease=%s reason=%q", cfg.label(), lease, "a creator arrived after a delete; the next run resumes it")
			return log(r)
		}
		r := blockedResult("the account-wide resources are needed again", be.blockers)
		r.Plan, r.Result = plan, res
		return giveBack(r)
	}
	// Anything of lagotto's left (a delete that failed, stopped or was not
	// run; one refused because it changed since the plan; one skipped
	// because what depends on it is left) is incomplete.
	if err != nil || incomplete(res) {
		if err == nil {
			err = errors.New("a delete did not complete")
		}
		return suspend("a delete did not complete", err, plan, res)
	}
	if err := finishLease(ctx, cfg.Sleep, lc, lifecycle.ScopeGlobal, gl); err != nil {
		return suspend("could not finish the global lease", err, plan, res)
	}
	if _, err := lc.CloseTableIfEmpty(ctx, control); err != nil {
		cfg.Logf("account-wide %s close_table=failed region=%s error=%q", cfg.label(), control, err.Error())
	}
	return log(AccountWideResult{Outcome: AccountWideRemoved, Why: "nothing needed them", Plan: plan, Result: res})
}

func gatherAll(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps) (inventory.Facts, error) {
	return inventory.Gather(ctx, d.Source, cfg.AccountID, inventory.Scope{AllRegions: true}, cfg.Options)
}

// globalWriteFailed is the result of a write to the global item that did
// not apply: one refused because the item changed since it was judged (a
// creator marked it) is "blocked"; a closing table (a live closer's
// sentinel: the idle write takes a dead closer's over itself) and anything
// else, "failed".
func globalWriteFailed(err error, log func(AccountWideResult) AccountWideResult, blocked func(string, []blocker) AccountWideResult) AccountWideResult {
	var nc *lifecycle.NotClaimableError
	switch {
	case errors.As(err, &nc) && strings.HasPrefix(nc.Reason, "changed"):
		return blocked("lagotto's global scope changed since it was judged (a creator marked it)", []blocker{inUse("global: changed since it was judged")})
	case errors.Is(err, lifecycle.ErrTableClosing):
		return log(AccountWideResult{Outcome: AccountWideFailed, Why: "the control region's lifecycle table is closing", Err: err})
	}
	return log(AccountWideResult{Outcome: AccountWideFailed, Why: "could not record the global scope idle", Err: err})
}

// claimGlobal claims the global lease at exactly expect (the idle record
// made from the judgement), with no grace (the judgement's IdleSince was
// the grace). A throttle (not applied) is tried again;
// any other failure is not (the claim may have been applied), and a live
// lease then found in cfg.Owner's name (unique to this run) is recognised as
// this run's own claim whose answer was lost, and given back, so the run
// leaves no lease that would keep a creator waiting. Another run's claim
// since the judgement refuses it (ErrNotClaimable): nothing is waited for.
func claimGlobal(ctx context.Context, cfg AccountWideConfig, lc *lifecycle.Client, expect lifecycle.Expect) (*lifecycle.Lease, error) {
	var l *lifecycle.Lease
	err := retryOp(ctx, Config{Sleep: cfg.Sleep}, func() error {
		var err error
		l, err = lc.ClaimIfUnchanged(ctx, Tool, lifecycle.ScopeGlobal, 0, expect)
		if err != nil && !isThrottle(err) {
			return &final{err}
		}
		return err
	})
	if err != nil && cfg.Owner != "" {
		fctx, cancel := cfg.leaseEndContext(ctx) // the claim may have applied as the run was interrupted
		defer cancel()
		if ownLease(fctx, lc, lifecycle.ScopeGlobal, cfg.Owner) {
			err = fmt.Errorf("%w (%s)", err, giveBackOwn(fctx, lc, lifecycle.ScopeGlobal, cfg.leaseEndSleep()))
		}
	}
	return l, err
}

// excluding drops region's checks (see AccountWideConfig.Excluding).
// The excluded region's item is the caller's own to finish (ClaimJudged),
// so it is judged by that rule: still a blocker while a creator's mark, a
// hold or a live lease is on it, but not for an older lagotto's untimed
// ACTIVE, which the caller's explicit teardown clears.
func excluding(checks []regionCheck, region string) []regionCheck {
	if region == "" {
		return checks
	}
	out := make([]regionCheck, len(checks))
	for i, c := range checks {
		c.own = c.region == region
		out[i] = c
	}
	return out
}

// deadItem is a region's lifecycle item judged dead, as it was read.
type deadItem struct {
	region string
	expect lifecycle.Expect
}

// regionCheck is one region's state as the account-wide teardown judges it.
type regionCheck struct {
	region string
	item   lifecycle.Item
	hasItm bool
	// itemErr: the item could not be read.
	itemErr error
	// live: read again just now (fresh), the poller and the one-shot jobs.
	live    bool
	poller  bool
	jobs    []string
	liveErr error
	// own: the caller's own region (AccountWideConfig.Excluding).
	own bool
}

// regionChecks reads every region's lagotto item, and with live each
// region's poller and one-shot jobs too. Every region is read at once
// (inventory.MaxParallelRegions), and with live a region's three reads too,
// each a request to a service of its own (DynamoDB, Lambda, Scheduler):
// a check of every region before each delete takes about one request's time
// in the slowest region (lagotto#393). The model check reads one at a time.
//
// On a goroutine of its own, a read that panics has failed (its region's
// check blocks), as has a check that panics outside its reads: a panic there
// would end the command after its output, where nothing can recover it. One
// at a time, a panic is the caller's, as before (the model check's crashes).
func regionChecks(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps, regions []string, live bool) []regionCheck {
	check := func(region string) regionCheck {
		c := regionCheck{region: region, live: live}
		item := func() {
			c.itemErr = retryOp(ctx, Config{Sleep: cfg.Sleep}, func() error {
				var err error
				c.item, c.hasItm, err = d.Lifecycle.Get(ctx, Tool, region)
				return err
			})
		}
		var wg sync.WaitGroup
		read := func(err *error, f func()) {
			if cfg.sequential || !live {
				f() // on the check's goroutine: safe's, or the caller's
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer recovered(err)
				f()
			}()
		}
		if !live {
			read(&c.itemErr, item)
			return c
		}
		rs := d.Source.Region(region)
		var fn *inventory.Item
		var jobs []inventory.Schedule
		var fnErr, jobsErr error
		read(&c.itemErr, item)
		read(&fnErr, func() { fn, _, fnErr = rs.Poller(ctx) })
		read(&jobsErr, func() { jobs, jobsErr = rs.TeardownJobs(ctx) })
		wg.Wait()
		c.poller = fn != nil
		if c.liveErr = fnErr; c.liveErr == nil {
			c.liveErr = jobsErr
		}
		if c.liveErr == nil {
			for _, s := range jobs {
				if s.Group == runtimeiam.TeardownScheduleGroup {
					c.jobs = append(c.jobs, s.Name)
				}
			}
		}
		return c
	}
	safe := func(region string) (c regionCheck) {
		var err error
		defer func() {
			if err != nil {
				c = regionCheck{region: region, live: live, itemErr: err}
				if live {
					c.liveErr = err
				}
			}
		}()
		defer recovered(&err)
		return check(region)
	}
	out := make([]regionCheck, len(regions))
	if cfg.sequential {
		for i, region := range regions {
			out[i] = check(region)
		}
		return out
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, inventory.MaxParallelRegions)
	for i, region := range regions {
		wg.Add(1)
		go func(i int, region string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			out[i] = safe(region)
		}(i, region)
	}
	wg.Wait()
	return out
}

// recovered makes a panic in a read the read's error. It must be deferred
// directly.
func recovered(err *error) {
	if p := recover(); p != nil {
		*err = fmt.Errorf("internal error (a panic, recovered): %v", p)
	}
}

// itemBlockers says what in checks blocks the account-wide teardown: an item
// that cannot be read, or is in use (WhyInUse); and, for a live check (the
// one before each delete, once the dead items are finished), any item at
// all, a poller, a pending one-shot job, or a read that failed.
func itemBlockers(lc *lifecycle.Client, checks []regionCheck) []blocker {
	var out []blocker
	for _, c := range checks {
		name := c.region
		switch {
		case c.itemErr != nil:
			out = append(out, unreadable(fmt.Sprintf("%s: could not read its lifecycle item (%v)", name, c.itemErr)))
		case !c.hasItm:
		case c.live:
			out = append(out, inUse(fmt.Sprintf("%s: it has a lifecycle item (%s)", name, c.item.State)))
		default:
			// In use as judged. A backstop's activity (an active Observe)
			// is not: only its poller (a function, blocking) or the
			// footprint's activity carries that on.
			if why := WhyInUse(lc, c.item); why != "" && (!c.own || !untimedOnly(lc, c.item)) {
				out = append(out, inUse(fmt.Sprintf("%s: its lifecycle item is in use (%s; once lagotto is not in use there, "+
					"'lagotto teardown --region %s' clears it)", name, why, name)))
			}
		}
		if !c.live {
			continue
		}
		switch {
		case c.liveErr != nil:
			out = append(out, unreadable(fmt.Sprintf("%s: could not read its poller or one-shot jobs (%v)", name, c.liveErr)))
		case c.poller:
			out = append(out, inUse(name+": a poller is deployed"))
		}
		for _, j := range c.jobs {
			out = append(out, inUse(name+": one-shot job "+j+" is pending"))
		}
	}
	return sortBlockers(out)
}

// accountWideBlockers says what in facts blocks the account-wide teardown,
// which regions hold only a dead lifecycle item (its lease stale, or IDLE,
// with nothing of lagotto's left there), and, for a forecast
// (AccountWideConfig.Forecast), which regions' pollers remove them first
// instead of blocking.
func accountWideBlockers(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps, facts inventory.Facts) (blockers []blocker, dead []deadItem, pending []string) {
	if !facts.AllRegions || facts.AccountIncomplete {
		blockers = append(blockers, unreadable(inventory.WithReadErrors("the footprint could not be read in full", facts.AccountReadErrors())))
	}
	names := make([]string, len(facts.Regions))
	for i, r := range facts.Regions {
		names[i] = r.Region
	}
	checks := regionChecks(ctx, cfg, d, names, false)
	blockers = append(blockers, itemBlockers(d.Lifecycle, excluding(checks, cfg.Excluding))...)
	live := inventory.Classify(facts, cfg.Options, cfg.Now())
	for i := range facts.Regions {
		r, c := &facts.Regions[i], checks[i]
		var b []blocker
		waits := false                    // a forecast's pending region: its poller removes it
		ours := r.Region == cfg.Excluding // its item and resources are the caller's to remove
		switch {
		case ours:
		case r.ActivityUnknown:
			b = append(b, unreadable(inventory.WithReadErrors(r.Region+": could not be read in full", facts.RegionReadErrors(r.Region))))
		case r.Active():
			b = append(b, inUse(r.Region+": in use ("+strings.Join(r.ActiveReasons(), "; ")+")"))
		}
		if r.Function != nil {
			if why, ok := unremovable(live, r.Function.ARN); ok {
				// Its poller never removes it, so it never goes by itself.
				if stack, ok := inventory.StackOfRegionReason(why); ok {
					// A region a stack owns (lagotto#348): its poller runs
					// and reports, but lagotto removes nothing there.
					b = append(b, inUse(fmt.Sprintf("%s: CloudFormation stack %s owns lagotto's resources there, and lagotto removes nothing in the region; "+
						"delete the stack, then run `lagotto teardown`", r.Region, stack)))
				} else {
					b = append(b, inUse(fmt.Sprintf("%s: a function named %s is there that lagotto does not remove (%s); "+
						"remove it, or tag it as lagotto's, and run 'lagotto teardown --region %s'", r.Region, r.Function.Name, why, r.Region)))
				}
			} else if !hasPollerSchedule(r) && !hasTeardownJob(r) {
				// Nothing will remove it, or invoke it: a deploy (or a
				// deploy --teardown) that did not finish.
				b = append(b, inUse(fmt.Sprintf("%s: a poller function with no rate schedule and no teardown job (a deploy that did not finish); "+
					"run 'lagotto deploy --region %s' again, or 'lagotto deploy --teardown --region %s'", r.Region, r.Region, r.Region)))
			} else if !hasTeardownJob(r) && !pollerScheduleEnabled(r) {
				// It never runs, so it never removes its region (lagotto#348).
				b = append(b, inUse(fmt.Sprintf("%s: a poller is deployed, but its rate schedule is DISABLED, so it never runs and never removes its region; "+
					"arm a watch there (which switches it on), or run 'lagotto deploy --teardown --region %s'", r.Region, r.Region)))
			} else if cfg.forecast() && !ours && len(b) == 0 && !hasTeardownJob(r) && c.itemErr == nil &&
				len(itemBlockers(d.Lifecycle, []regionCheck{c})) == 0 {
				waits = true
				pending = append(pending, r.Region+": "+pollerPending(d.Lifecycle, r.Function, c, cfg.Now()))
			} else {
				b = append(b, inUse(r.Region+": a poller is deployed"+pollerGrace(d.Lifecycle, r.Function, c, cfg.Now())))
			}
		}
		for _, s := range r.Schedules {
			if s.Group == runtimeiam.TeardownScheduleGroup {
				b = append(b, inUse(r.Region+": one-shot job "+s.Name+" is pending"))
			}
		}
		if !ours && !waits && c.hasItm && c.itemErr == nil && len(b) == 0 && len(itemBlockers(d.Lifecycle, []regionCheck{c})) == 0 {
			// No poller is left to carry it on: dead. What else of lagotto's
			// is left there (a teardown that stopped partway) needs nothing
			// account-wide; 'lagotto teardown --plan' removes it.
			dead = append(dead, deadItem{region: r.Region, expect: lifecycle.ExpectOf(c.item, true)})
			if lagottoLeft(r) {
				cfg.Logf("account-wide %s region=%s dead_item=%s left=%q", cfg.label(), r.Region, c.item.State,
					"something of lagotto's is left there, which needs nothing account-wide; 'lagotto teardown --plan' removes it")
			}
		}
		blockers = append(blockers, b...)
	}
	sort.Strings(pending)
	return sortBlockers(blockers), dead, pending
}

// pollerGrace says when a region's poller removes its region: its own idle
// grace (LAGOTTO_IDLE_GRACE on the function, else DefaultGrace), and how long
// the region has been idle, per its item.
func pollerGrace(lc *lifecycle.Client, fn *inventory.Item, c regionCheck, now time.Time) string {
	grace, idleFor := pollerIdle(lc, fn, c, now)
	out := fmt.Sprintf(" (it removes its region once idle for %s", grace)
	if idleFor != "" {
		out += "; idle for " + idleFor
	}
	return out + ")"
}

// pollerPending is a forecast's line for a region its poller removes first
// (lagotto#344): when, as pollerGrace says it. An item that is not IDLE (a
// report-mode poller's report gives its lease back ACTIVE, which restarts
// the grace; or the poller has not run yet) has no idle time to give.
func pollerPending(lc *lifecycle.Client, fn *inventory.Item, c regionCheck, now time.Time) string {
	grace, idleFor := pollerIdle(lc, fn, c, now)
	if idleFor == "" {
		return fmt.Sprintf("its poller would remove the region once idle for %s (its idle time starts at its next run)", grace)
	}
	return fmt.Sprintf("its poller would remove the region once idle for %s (idle for %s)", grace, idleFor)
}

// pollerIdle is a region's poller's grace, and how long the region has been
// idle per its item ("" when its item is not IDLE, or is in use).
func pollerIdle(lc *lifecycle.Client, fn *inventory.Item, c regionCheck, now time.Time) (time.Duration, string) {
	grace, _ := GraceFrom(func(string) string { return fn.IdleGrace })
	if c.hasItm && c.item.State == lifecycle.StateIdle && !c.item.IdleSince.IsZero() && !lc.InUse(c.item, CreatorMarkBound) {
		return grace, c.item.IdleFor(now).Round(time.Minute).String()
	}
	return grace, ""
}

// unremovable reports whether the function arn, per live, is one lagotto
// never deletes (not its own, permanent, or a stack's), and why. One the
// delete guard refuses only because it is in use (an active region's
// poller, libs#99) is not: it goes once its region is idle. Nor is one whose
// tags could not be read (lagotto#417): it is not known to be another's, and
// its region's incomplete read blocks already.
func unremovable(live *fp.Report, arn string) (string, bool) {
	for _, r := range live.Resources {
		if r.ARN != arn {
			continue
		}
		if !r.Deletable && !inventory.InUse(r) && !inventory.TagsUnread(r) {
			return r.Reason, true
		}
		return "", false
	}
	return "", false
}

// hasPollerSchedule reports whether r has the poller's rate schedule.
func hasPollerSchedule(r *inventory.Region) bool {
	for _, s := range r.Schedules {
		if s.Name == deploy.PollerScheduleName && s.Group != runtimeiam.TeardownScheduleGroup {
			return true
		}
	}
	return false
}

// pollerScheduleEnabled reports whether r has the poller's rate schedule,
// ENABLED: a poller that runs (lagotto#348).
func pollerScheduleEnabled(r *inventory.Region) bool {
	for _, s := range r.Schedules {
		if s.Name == deploy.PollerScheduleName && s.Group != runtimeiam.TeardownScheduleGroup && s.State == string(schedulertypes.ScheduleStateEnabled) {
			return true
		}
	}
	return false
}

// hasTeardownJob reports whether r has a pending lagotto-teardown job.
func hasTeardownJob(r *inventory.Region) bool {
	for _, s := range r.Schedules {
		if s.Group == runtimeiam.TeardownScheduleGroup {
			return true
		}
	}
	return false
}

// lagottoLeft reports whether anything of lagotto's is left in r that the
// account-wide teardown does not remove (its lagotto-teardown group it does).
func lagottoLeft(r *inventory.Region) bool {
	groups := 0
	for _, g := range r.Groups {
		if g.Name != runtimeiam.TeardownScheduleGroup {
			groups++
		}
	}
	return len(r.Tables) > 0 || r.Bucket != nil || r.Topic != nil || r.Function != nil || r.LogGroup != nil ||
		groups > 0 || len(r.Schedules) > 0 || r.Stack != nil
}

// accountWideResources are the resources of facts the teardown would delete
// (the account-wide ones, and each region's lagotto-teardown schedule group:
// teardownGroup), as the footprint classifies them, limited to cfg.Only, and
// those it keeps, with why: what is in use (lagotto-cli-user while anything
// is attached to it, a group with a job still to run) or not lagotto's to
// delete (an administrator's authorized role, an untagged one), which stay
// and do not keep the global item.
func accountWideResources(facts inventory.Facts, cfg AccountWideConfig) (planned []fp.Resource, kept []inventory.Kept) {
	live := inventory.Classify(facts, cfg.Options, cfg.Now())
	for _, r := range live.Resources {
		if (r.Region != inventory.Global && !teardownGroup(r)) || (cfg.Only != nil && !cfg.Only[r.ARN]) {
			continue
		}
		// The delete guard refuses what is in use too (libs#99): that is
		// told apart first, as in use, not as never lagotto's.
		switch {
		case inventory.InUse(r) && r.Type == inventory.TypePolicy:
			kept = append(kept, inventory.Kept{Resource: r, Reason: fmt.Sprintf("in use: attached to %d user(s), group(s) or role(s)", facts.Account.PolicyAttachments)})
		case inventory.InUse(r):
			kept = append(kept, inventory.Kept{Resource: r, Reason: "in use"})
		case !r.Deletable:
			kept = append(kept, inventory.Kept{Resource: r, Reason: "not lagotto's to delete: " + r.Reason})
		default:
			planned = append(planned, r)
		}
	}
	return planned, kept
}

// teardownGroup reports whether r is a region's lagotto-teardown schedule
// group, which the account-wide teardown removes (lagotto#382).
func teardownGroup(r fp.Resource) bool {
	return r.Type == inventory.TypeScheduleGroup && r.Name == runtimeiam.TeardownScheduleGroup && r.Region != inventory.Global
}

// accountWideLeaseRoom is the time FinishCheck keeps, on top of the work
// under the lease it times (the footprint read again, the re-checks, the
// deletes and their heartbeats, the dead items' finishes), for the claim and
// the lease's end.
const accountWideLeaseRoom = 2 * time.Second

// probeWrites is how many writes lifecycle ProbeTeardown makes on an item
// (the idle record, the claim's UpdateItem, Finish's DeleteItem): one of
// them is about as long as a heartbeat on that item.
const probeWrites = 3

// deadEndProbes is how many of its probes a dead region's end is as long as:
// its nine requests (finishDeadRegion), to the probe's three.
const deadEndProbes = 3

// finishCheck is FinishCheck (libs#79): why a reap of planned (from facts,
// read in gatherTook) cannot be carried to its end with the caller's own
// credentials, or "" when it can. It changes nothing: the plan runs in
// report mode, and every write and delete is a permission probe.
//
// timed is the claim's check: room before ctx's deadline too, for the work
// under the lease and accountWideLeaseRoom, each part as long as its
// read-only twin took here, in this run (lagotto#393):
//
//   - the footprint read again, and judged again (every region's item
//     read): as long as the first read and its judgement (gatherTook);
//   - a re-check of every region before each delete: one is made here, read
//     only, as the run makes it;
//   - the deletes: each as long as its probe, which sends each kind of call
//     the delete makes, once, on a name that cannot exist, and longer by as
//     many more calls as the delete can make (deleteCalls: a role's with
//     its policies, the CLI policy's with its versions);
//   - a heartbeat on the global lease before each delete: as long as one of
//     the global item's probe writes (probeWrites);
//   - each dead region's item finished, and its table closed: three times
//     its probe's three writes (the idle record, the claim and the finish
//     each a read and a write, or a write; the close's sentinel, scan,
//     re-read and table delete).
//
// The room is checked before the probes, for what is known by then (the read
// and the re-checks), and again after them, for all of it; it is returned,
// for the caller to check once more right before the claim. Untimed is the
// check before the grace's start, which claims nothing: no room is needed,
// and no table to probe yet is no reason (the grace's start makes it; the
// claim probes it).
//
// (Until lagotto#393 the deletes were counted as long as the footprint read:
// a stand-in that held while a read took 13 s, and fell short of the deletes
// once reads took under 2 s.)
func finishCheck(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps, facts inventory.Facts, planned []fp.Resource, dead []deadItem, gatherTook time.Duration, timed bool) (string, time.Duration) {
	deletes := 0
	var plan *fp.Plan
	var res *fp.Result
	var deleter fp.Deleter
	if len(planned) > 0 {
		live := inventory.Classify(facts, cfg.Options, cfg.Now())
		scoped := *live
		scoped.Resources = planned
		var err error
		if plan, _, err = inventory.PlanTeardown(&scoped, live, cfg.Options); err != nil {
			return "could not plan: " + err.Error(), 0
		}
		deleter = inventory.NewDeleter(live, d.Deleters)
		if res, err = execute(ctx, plan, fp.ModeReport, deleter, nil); res == nil {
			return fmt.Sprintf("could not re-check the plan: %v", err), 0
		}
		deletes = res.Count(fp.OutcomeWouldDelete)
	}
	var need time.Duration
	if timed {
		recheck := time.Duration(0)
		if deletes > 0 {
			names := make([]string, len(facts.Regions))
			for i, r := range facts.Regions {
				names[i] = r.Region
			}
			start := time.Now()
			regionChecks(ctx, cfg, d, names, true)
			recheck = time.Since(start)
		}
		need = gatherTook + time.Duration(deletes)*recheck + accountWideLeaseRoom
		if why := roomFor(ctx, need); why != "" {
			return why, need
		}
	}
	probed := &timedProbes{Deleter: deleter}
	if plan != nil {
		if err := fp.Finishable(ctx, plan, res, probed); err != nil {
			return err.Error(), need
		}
	}
	scopes := []string{lifecycle.ScopeGlobal}
	for _, r := range dead {
		scopes = append(scopes, r.region)
	}
	var heartbeat, deadEnds time.Duration
	for i, sc := range scopes {
		start := time.Now()
		err := d.Lifecycle.ProbeTeardown(ctx, Tool, sc)
		switch {
		case err == nil, !timed && errors.Is(err, lifecycle.ErrNoTable):
		case permission.Denied(err):
			return fmt.Sprintf("may not write lagotto's %s lifecycle item: %v", sc, err), need
		default:
			return fmt.Sprintf("cannot tell whether it may write lagotto's %s lifecycle item: %v", sc, err), need
		}
		if took := time.Since(start); i == 0 {
			heartbeat = took / probeWrites
		} else {
			deadEnds += deadEndProbes * took
		}
	}
	if timed {
		// Again after the probes, which took their own time, with what they
		// timed.
		need += probed.deletes + time.Duration(deletes)*heartbeat + deadEnds
		return roomFor(ctx, need), need
	}
	return "", need
}

// timedProbes is a Deleter whose probes (fp.Finishable's) it times: deletes
// is how long the deletes they stand for take, each its probe's time scaled
// by deleteCalls.
type timedProbes struct {
	fp.Deleter
	deletes time.Duration
}

func (t *timedProbes) CanDelete(ctx context.Context, r fp.Resource) error {
	start := time.Now()
	err := fp.CanDelete(ctx, t.Deleter, r)
	calls, probeCalls := deleteCalls(r.Type)
	t.deletes += time.Since(start) * time.Duration(calls) / time.Duration(probeCalls)
	return err
}

// deleteCalls is how many calls a delete of a resource of type typ makes, at
// most, to its probe's (lagotto#393). A role's delete lists its inline and
// its attached policies, deletes or detaches each, and deletes the role: 8
// calls with five policies on it (lagotto's roles have two), to the probe's
// five, one of each kind. The CLI policy's reads it, lists what it is
// attached to and its versions, deletes each version but the default, and
// deletes the policy: 8 calls with five versions (IAM's limit), to the
// probe's five. An instance profile's and a schedule group's make the calls
// their probes do (a profile holds one role; a group is deleted only when
// empty).
func deleteCalls(typ string) (calls, probeCalls int) {
	switch typ {
	case inventory.TypeRole, inventory.TypePolicy:
		return 8, 5
	}
	return 1, 1
}

// roomFor says why too little is left before ctx's deadline for need, or ""
// when there is room (or no deadline).
func roomFor(ctx context.Context, need time.Duration) string {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ""
	}
	if left := time.Until(deadline); left < need {
		return fmt.Sprintf("only %s left before the deadline, under the %s a claimed run needs", left.Round(time.Millisecond), need.Round(time.Millisecond))
	}
	return ""
}

// AccountWideResources is accountWideResources for a caller with no
// global lease (`teardown --iam-roles` outside aws and aws-us-gov): the
// account-wide resources of facts to delete, limited to only when set, and
// those kept, with why.
func AccountWideResources(facts inventory.Facts, o inventory.Options, now time.Time, only map[string]bool) ([]fp.Resource, []inventory.Kept) {
	return accountWideResources(facts, AccountWideConfig{Options: o, Only: only, Now: func() time.Time { return now }})
}

// accountWidePlan plans and runs the deletes: in reap mode under gl, with
// every regional item read again before each delete; in report mode (gl
// nil) only re-checked. It returns what the plan keeps (what an active
// resource depends on), and why.
func accountWidePlan(ctx context.Context, cfg AccountWideConfig, d AccountWideDeps, facts inventory.Facts, planned []fp.Resource, gl *lifecycle.Lease) (*fp.Plan, *fp.Result, []inventory.Kept, error) {
	live := inventory.Classify(facts, cfg.Options, cfg.Now())
	scoped := *live
	scoped.Resources = planned
	plan, kept, err := inventory.PlanTeardown(&scoped, live, cfg.Options)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, k := range kept {
		cfg.Logf("account-wide %s outcome=kept type=%s name=%q reason=%q", cfg.label(), k.Resource.Type, k.Resource.Name, k.Reason)
	}
	var deleter fp.Deleter = inventory.NewDeleter(live, d.Deleters)
	var refused *blockedError
	mode := fp.ModeReport
	if gl != nil {
		mode = fp.ModeReap
		names := make([]string, len(facts.Regions))
		for i, r := range facts.Regions {
			names[i] = r.Region
		}
		// A re-check's refusal stops the run (no later step is re-checked
		// or deleted): it cancels the context Execute runs with.
		var stop context.CancelFunc
		ctx, stop = context.WithCancel(ctx)
		defer stop()
		deleter = fencedAccountDeleter{Deleter: deleter, recheck: func(rctx context.Context) error {
			if b := itemBlockers(d.Lifecycle, regionChecks(rctx, cfg, d, names, true)); len(b) > 0 {
				refused = &blockedError{blockers: b}
				stop()
				return refused
			}
			return nil
		}}
	}
	res, err := execute(ctx, plan, mode, deleter, gl)
	if refused != nil {
		err = errors.Join(refused, err) // the refusal, not the cancellation it caused
	}
	if res == nil {
		return plan, nil, kept, err
	}
	for _, a := range res.Actions {
		row := fmt.Sprintf("account-wide %s outcome=%s type=%s name=%q arn=%s", cfg.label(), a.Outcome, a.Type, a.Name, a.ARN)
		if a.Reason != "" {
			row += fmt.Sprintf(" reason=%q", a.Reason)
		}
		if a.Err != nil {
			row += fmt.Sprintf(" error=%q", a.Err.Error())
		}
		cfg.Logf("%s", row)
	}
	return plan, res, kept, err
}

// execute is footprint.Execute, which returns a nil Result with an error
// for a plan it cannot run at all (a nil plan or deleter, reap with no
// lease). A seam for tests.
var execute = fp.Execute

// incomplete reports whether r left any of the plan's resources: failed,
// stopped, not run, refused (changed since the plan) or skipped (something
// that depends on it was left).
func incomplete(r *fp.Result) bool {
	return count(r, fp.OutcomeFailed)+count(r, fp.OutcomeStopped)+count(r, fp.OutcomeNotRun)+count(r, fp.OutcomeRefused)+count(r, fp.OutcomeSkipped) > 0
}

// Incomplete is incomplete, for the unfenced path (cmd).
func Incomplete(r *fp.Result) bool { return incomplete(r) }

// count is r.Count(o), and 0 for a nil r.
func count(r *fp.Result, o fp.Outcome) int {
	if r == nil {
		return 0
	}
	return r.Count(o)
}

// errAccountWideBlocked is a re-check's refusal before a delete.
var errAccountWideBlocked = errors.New("the account-wide resources are needed again")

// blockedError is a re-check's refusal, with what blocked it.
type blockedError struct{ blockers []blocker }

func (e *blockedError) Error() string {
	texts := make([]string, len(e.blockers))
	for i, b := range e.blockers {
		texts[i] = b.text
	}
	what := errAccountWideBlocked.Error()
	if !anyInUse(e.blockers) {
		what = "the regions could not be re-checked" // a read that failed is not "needed"
	}
	return what + ": " + strings.Join(texts, "; ")
}

func (e *blockedError) Unwrap() error { return errAccountWideBlocked }

// anyInUse reports whether a blocker is something in use, not a read that
// failed. Under the global lease, one in use gives the lease back (Release:
// the item ACTIVE, its grace restarted), whenever it is found: every such
// blocker is a successful read of something real (a creator's mark, a
// watch, an armed launch, an item changed since it was judged), which a
// deadline cannot make up. Reads that failed, or that the deadline cut off,
// are not activity (lagotto#393 review): with only those, the lease is
// suspended (IDLE and incomplete, the grace kept), and the next run resumes
// it once it can read everything. Releasing on them would restart the grace
// each time, so that a run short of time every day would never remove
// anything.
func anyInUse(blockers []blocker) bool {
	for _, b := range blockers {
		if !b.readFailed {
			return true
		}
	}
	return false
}

// unreadErr is the error of a run under the lease that could not read
// everything: what it could not read, and the deadline if it passed.
func unreadErr(ctx context.Context, blockers []blocker) error {
	texts := make([]string, len(blockers))
	for i, b := range blockers {
		texts[i] = b.text
	}
	return errors.Join(errors.New(strings.Join(texts, "; ")), ctx.Err())
}

// blocker is one thing that keeps the account-wide resources: something in
// use, or a read that failed (which is not "in use", and is reported as a
// failure).
type blocker struct {
	text       string
	readFailed bool
}

func inUse(text string) blocker      { return blocker{text: text} }
func unreadable(text string) blocker { return blocker{text: text, readFailed: true} }

func sortBlockers(b []blocker) []blocker {
	sort.Slice(b, func(i, j int) bool { return b[i].text < b[j].text })
	return b
}

// fencedAccountDeleter re-reads every region's lifecycle item before each
// delete's re-check, which a creator's regional mark (every creator makes
// one, setup in its home region) stops; footprint.Execute then heartbeats
// the global lease.
type fencedAccountDeleter struct {
	fp.Deleter
	recheck func(ctx context.Context) error
}

func (f fencedAccountDeleter) Describe(ctx context.Context, r fp.Resource) (fp.Resource, error) {
	if err := f.recheck(ctx); err != nil {
		return fp.Resource{}, err
	}
	return f.Deleter.Describe(ctx, r)
}

// finishDeadRegion finishes a region's dead lifecycle item, exactly as it
// was judged (not in use: its lease stale, its creators ended or dead):
// recorded IDLE if it is not, and claimed, each only if it has not changed
// since (ErrNotClaimable: a creator, a watch --local, marked it), then
// finished, and the region's table closed if no tool is left in it. A table
// that cannot be closed is only logged.
func finishDeadRegion(ctx context.Context, cfg AccountWideConfig, lc *lifecycle.Client, r deadItem) error {
	// A closer that died left its sentinel: the idle write takes it over
	// (lifecycle SetIdleIfUnchanged); a live closer's fails it, and the
	// next run tries again.
	if err := finishAsJudged(ctx, lc, r.region, r.expect, cfg.Sleep, cfg.end()); err != nil {
		return err
	}
	if _, err := lc.CloseTableIfEmpty(ctx, r.region); err != nil {
		cfg.Logf("account-wide %s dead_item=finished region=%s close_table=failed error=%q", cfg.label(), r.region, err.Error())
		return nil
	}
	cfg.Logf("account-wide %s dead_item=finished region=%s", cfg.label(), r.region)
	return nil
}
