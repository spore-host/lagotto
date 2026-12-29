package idle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spore-host/libs/lifecycle"
)

// How lagotto judges a lifecycle item (lagotto#340). Writers never idle an
// item; whether one is in use, and since when it has been idle, is read from
// what it holds and its times (lifecycle InUse and IdleSince, with
// CreatorMarkBound), and every write the CLI makes to an item is conditional
// on it still being exactly what it judged (lifecycle SetIdleIfUnchanged
// and ClaimIfUnchanged with ExpectOf the item it read).

// WhyInUse says why lagotto's item it is in use (lifecycle InUse, with
// CreatorMarkBound), or "" when it is not.
func WhyInUse(lc *lifecycle.Client, it lifecycle.Item) string {
	if !lc.InUse(it, CreatorMarkBound) {
		return ""
	}
	switch {
	case it.Lease != nil && !lc.LeaseStale(it):
		return "a teardown holds its lease (" + it.Lease.Owner + ")"
	case len(it.Holds) > 0:
		return fmt.Sprintf("held by %v", it.Holds)
	case lc.InUse(lifecycle.Item{Marks: it.Marks, ActiveAt: it.ActiveAt, LastActivityAt: it.LastActivityAt}, CreatorMarkBound):
		// (The item's times too: a mark with no time is aged from them.)
		var at time.Time
		for _, m := range it.Marks {
			if m.At.After(at) {
				at = m.At
			}
		}
		if at.IsZero() {
			return "a creator marked it (a mark with no time, aged from the item's activation)"
		}
		return "a creator marked it at " + at.UTC().Format(time.RFC3339)
	case lc.InUse(lifecycle.Item{PulseAt: it.PulseAt}, CreatorMarkBound):
		return "marked active at " + it.PulseAt.UTC().Format(time.RFC3339)
	}
	return "it is ACTIVE from an older lagotto, which records no time to age it by"
}

// untimedOnly reports whether the only thing keeping it in use is an older
// lagotto's ACTIVE, which records no time.
func untimedOnly(lc *lifecycle.Client, it lifecycle.Item) bool {
	stamped := it
	stamped.StampState, stamped.StampEpoch = it.State, it.Epoch
	return lc.InUse(it, CreatorMarkBound) && !lc.InUse(stamped, CreatorMarkBound)
}

// idleAsJudged records scope's item idle, exactly as judged (e), when it is
// not IDLE or TEARDOWN already, and returns what the item then is: e made
// IDLE, with its marks (which the caller judged dead) and any stale lease
// removed. A creator that marked, or anything that changed it since, refuses
// it (a *lifecycle.NotClaimableError, "changed since it was judged"). A
// write that applied though its read-back failed (lifecycle ErrApplied)
// stands.
func idleAsJudged(ctx context.Context, lc *lifecycle.Client, scope string, e lifecycle.Expect) (lifecycle.Expect, error) {
	if e.Exists && (e.State == lifecycle.StateIdle || e.State == lifecycle.StateTeardown) {
		return e, nil
	}
	_, err := lc.SetIdleIfUnchanged(ctx, Tool, scope, e)
	switch {
	case errors.Is(err, lifecycle.ErrChanged):
		return e, &lifecycle.NotClaimableError{Tool: Tool, Scope: scope, Reason: "changed since it was judged"}
	case errors.Is(err, lifecycle.ErrInUse):
		return e, &lifecycle.NotClaimableError{Tool: Tool, Scope: scope, Reason: "in use: a hold or a live lease"}
	case err != nil && !errors.Is(err, lifecycle.ErrApplied):
		return e, err
	}
	// What the write made of the judged item, not a read after it (a
	// creator may have marked and finished in between).
	return lifecycle.Expect{Exists: true, Epoch: e.Epoch, State: lifecycle.StateIdle, LastActivity: e.LastActivity}, nil
}

// ClaimJudged claims lagotto's item in scope for a teardown the CLI runs
// (`lagotto teardown`, no grace), as judged: it reads the item, refuses (a
// *lifecycle.NotClaimableError) while it is in use (WhyInUse), records it
// idle as judged (creating it, and its table, when absent), and claims it as
// judged, so it never erases a creator's
// mark. acceptOlder is for an explicit `lagotto teardown`, whose own reading
// of the region is its verdict: an older lagotto's ACTIVE, which records no
// time and so never ages, does not refuse it. A closing sentinel a closer
// that died left is taken over by the idle write itself (lifecycle
// SetIdleIfUnchanged); a live closer's refuses it (ErrTableClosing).
func ClaimJudged(ctx context.Context, lc *lifecycle.Client, scope string, acceptOlder bool) (*lifecycle.Lease, error) {
	l, _, err := claimJudged(ctx, lc, scope, acceptOlder, sleep)
	return l, err
}

// ClaimJudgedFresh is ClaimJudged, and also reports whether it found no
// lagotto item in scope (fresh). The item it then claims is its own making,
// and so, when the region had no lifecycle table, is the table: a caller that
// gives up removes them (Lease.Finish, then CloseTableIfEmpty) rather than
// leave them behind (lagotto#377). fresh is reported for a claim that failed
// too, whose idle write may have made the table before it failed.
func ClaimJudgedFresh(ctx context.Context, lc *lifecycle.Client, scope string, acceptOlder bool) (*lifecycle.Lease, bool, error) {
	return claimJudged(ctx, lc, scope, acceptOlder, sleep)
}

func claimJudged(ctx context.Context, lc *lifecycle.Client, scope string, acceptOlder bool, sleep func(context.Context, time.Duration) error) (*lifecycle.Lease, bool, error) {
	it, ok, err := lc.Get(ctx, Tool, scope)
	if err != nil {
		return nil, false, err
	}
	// An absent item is judged absent: it is made IDLE (with its table)
	// only if it still is, and claimed.
	if why := WhyInUse(lc, it); why != "" && (!acceptOlder || !untimedOnly(lc, it)) {
		return nil, false, &lifecycle.NotClaimableError{Tool: Tool, Scope: scope, Reason: "in use: " + why}
	}
	e, err := idleAsJudged(ctx, lc, scope, lifecycle.ExpectOf(it, ok))
	if err != nil {
		return nil, !ok, err
	}
	l, err := claimAsJudged(ctx, lc, scope, e, !ok, defaultEnd(sleep))
	return l, !ok, err
}

// finishIfDead finishes scope's lagotto item, as judged, when it is there
// and not in use (WhyInUse; an older lagotto's untimed ACTIVE is in use):
// finishAsJudged. An absent item, or no table, is left so, with no write.
// It reports whether it finished the item, and why not.
func finishIfDead(ctx context.Context, lc *lifecycle.Client, scope string, sleep func(context.Context, time.Duration) error) (bool, string, error) {
	it, ok, err := lc.Get(ctx, Tool, scope)
	switch {
	case err != nil:
		return false, "", err
	case !ok:
		return false, "no lifecycle item", nil
	}
	if it.Lease != nil && !lc.LeaseStale(it) {
		// This very Client's own claim, from an earlier try whose finish
		// and give-back both failed: it finishes it (AdoptLease).
		if l, err := lc.AdoptLease(ctx, Tool, scope); err == nil {
			if err := finishLease(ctx, sleep, lc, scope, l); err != nil {
				if rerr := releaseLease(ctx, defaultEnd(sleep), l); rerr != nil {
					err = errors.Join(err, fmt.Errorf("giving the lease back: %w (it goes stale in 20 min)", rerr))
				}
				return false, "", err
			}
			return true, "", nil
		}
	}
	if why := WhyInUse(lc, it); why != "" {
		return false, "in use: " + why, nil
	}
	if err := finishAsJudged(ctx, lc, scope, lifecycle.ExpectOf(it, ok), sleep, defaultEnd(sleep)); err != nil {
		if errors.Is(err, lifecycle.ErrNotClaimable) {
			return false, err.Error(), nil // changed since it was judged
		}
		return false, "", err
	}
	return true, "", nil
}

// finishAsJudged finishes scope's lagotto item exactly as judged (e):
// recorded IDLE if it is not (idleAsJudged), claimed (claimAsJudged), each
// only if it has not changed since (a *lifecycle.NotClaimableError: a
// creator marked it), and finished. A finish that fails gives the lease
// back, so no creator waits for it. sleep paces the finish's tries; end is
// how the lease ends when the claim's answer is lost or the finish fails.
func finishAsJudged(ctx context.Context, lc *lifecycle.Client, scope string, e lifecycle.Expect, sleep func(context.Context, time.Duration) error, end leaseEnd) error {
	expect, err := idleAsJudged(ctx, lc, scope, e)
	if err != nil {
		return err
	}
	l, err := claimAsJudged(ctx, lc, scope, expect, false, end)
	if err != nil {
		return err
	}
	if err := finishLease(ctx, sleep, lc, scope, l); err != nil {
		if rerr := releaseLease(ctx, end, l); rerr != nil {
			err = errors.Join(err, fmt.Errorf("giving the lease back: %w (it goes stale in 20 min)", rerr))
		}
		return err
	}
	return nil
}

// claimAsJudged claims scope exactly as e (with no grace: the judgement was
// the grace). A failure other than a refusal may have applied all the same
// (an answer lost): a live lease this very Client took is then given back
// (giveBackOwn), so it leaves nothing for a creator to wait for. When fresh
// (the item was absent when judged, so idleAsJudged made the one claimed)
// it is finished instead (finishOwn), as a caller that gives up on a fresh
// claim does: given back, it would be left ACTIVE (lagotto#377).
func claimAsJudged(ctx context.Context, lc *lifecycle.Client, scope string, e lifecycle.Expect, fresh bool, end leaseEnd) (*lifecycle.Lease, error) {
	l, err := lc.ClaimIfUnchanged(ctx, Tool, scope, 0, e)
	if err != nil && !errors.Is(err, lifecycle.ErrNotClaimable) {
		fctx, cancel := end.ctx(ctx)
		defer cancel()
		if _, aerr := lc.AdoptLease(fctx, Tool, scope); aerr == nil {
			var note string
			if fresh {
				note = finishOwn(fctx, lc, scope, end.sleep)
			} else {
				note = giveBackOwn(fctx, lc, scope, end.sleep)
			}
			err = fmt.Errorf("%w (%s)", err, note)
		}
	}
	return l, err
}

// finishOwn is giveBackOwn for a lease on an item the claimant made itself
// (a fresh claim): the lease is adopted and finished, which removes the
// item, rather than given back. Finish is fenced by the lease's token, as
// Release is, and a creator's mark or hold removes the lease, so a creator
// that marked the scope since refuses it (ErrLeaseLost) and its mark stays.
// A finish that fails gives the lease back.
func finishOwn(ctx context.Context, c *lifecycle.Client, scope string, sleep func(context.Context, time.Duration) error) string {
	var l *lifecycle.Lease
	err := retryOp(ctx, Config{Sleep: sleep}, func() error {
		var err error
		if l, err = c.AdoptLease(ctx, Tool, scope); errors.Is(err, lifecycle.ErrLeaseLost) {
			return &final{err}
		}
		return err
	})
	if err == nil {
		if err = finishLease(ctx, sleep, c, scope, l); err == nil {
			return ownLeaseNote + "; it was finished, since this claim made its item"
		}
	}
	if errors.Is(err, lifecycle.ErrLeaseLost) {
		return ownLeaseNote + "; it was gone already"
	}
	if l != nil {
		if rerr := releaseOn(ctx, sleep, l); rerr == nil {
			return ownLeaseNote + "; it could not be finished (" + err.Error() + "), and was given back"
		}
	}
	return ownLeaseNote + "; it could not be finished or given back (" + err.Error() + "), and goes stale in 20 min"
}

// finishLease finishes l (lifecycle Finish), tried again on failure. A
// retry after a Finish that applied, but whose answer was lost, finds its
// lease gone (ErrLeaseLost): the item is then read, and an absent one is the
// finish done.
func finishLease(ctx context.Context, sleep func(context.Context, time.Duration) error, lc *lifecycle.Client, scope string, l *lifecycle.Lease) error {
	err := retryOp(ctx, Config{Sleep: sleep}, func() error {
		if err := l.Finish(ctx); errors.Is(err, lifecycle.ErrLeaseLost) {
			return &final{err}
		} else {
			return err
		}
	})
	if errors.Is(err, lifecycle.ErrLeaseLost) {
		if _, ok, rerr := lc.Get(ctx, Tool, scope); rerr == nil && !ok {
			return nil // finished: the first try applied
		}
	}
	return err
}

// releaseLease gives l back (lifecycle Release) on a context of end's
// (end.ctx: ctx's values, not its cancellation, and bounded), tried again
// on failure with end.sleep between tries; a lease already gone is not an
// error.
func releaseLease(ctx context.Context, end leaseEnd, l *lifecycle.Lease) error {
	ctx, cancel := end.ctx(ctx)
	defer cancel()
	return releaseOn(ctx, end.sleep, l)
}

// releaseOn is releaseLease on ctx as it is, for a caller already on a lease
// end's context (finishOwn): a context of its own would outlast that end's
// bound.
func releaseOn(ctx context.Context, sleep func(context.Context, time.Duration) error, l *lifecycle.Lease) error {
	err := retryOp(ctx, Config{Sleep: sleep}, func() error {
		if err := l.Release(ctx); errors.Is(err, lifecycle.ErrLeaseLost) {
			return &final{err}
		} else {
			return err
		}
	})
	if errors.Is(err, lifecycle.ErrLeaseLost) {
		return nil
	}
	return err
}

// leaseEnd is how a lease ends once the work under it has failed or been
// cut off: a give-back (Release), or, after a claim whose answer was lost,
// the lease adopted and given back or finished. ctx makes the context it
// runs on, which the caller's cancellation does not reach; sleep is the
// pause between its tries. defaultEnd is freshContext's 30 s with the
// caller's own sleep; the account-wide teardown bounds its ends by
// LeaseEnd, one shared end for the run (AccountWideConfig.end,
// lagotto#395).
type leaseEnd struct {
	ctx   func(context.Context) (context.Context, context.CancelFunc)
	sleep func(context.Context, time.Duration) error
}

func defaultEnd(sleep func(context.Context, time.Duration) error) leaseEnd {
	return leaseEnd{ctx: freshContext, sleep: sleep}
}

// freshContext is a short context for giving a lease back, or ending a mark,
// after ctx was cancelled (the CLI interrupted): ctx's values, not its
// cancellation, and 30 s.
func freshContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
}
