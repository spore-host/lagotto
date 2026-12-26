package idle

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spore-host/libs/lifecycle"

	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// hangSource is a Source whose regions' reads named in hang wait for their
// context to end, once on is set, as an SDK call the deadline cuts off.
type hangSource struct {
	inventory.Source
	on     *atomic.Bool
	hang   string // "Poller" or "TeardownJobs"
	region string // only there, if set
}

func (s hangSource) Region(r string) inventory.RegionSource {
	return hangRegion{RegionSource: s.Source.Region(r), s: s, region: r}
}

type hangRegion struct {
	inventory.RegionSource
	s      hangSource
	region string
}

func (r hangRegion) wait(ctx context.Context, what string) error {
	if r.s.hang != what || !r.s.on.Load() || (r.s.region != "" && r.s.region != r.region) {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (r hangRegion) Poller(ctx context.Context) (*inventory.Item, string, error) {
	if err := r.wait(ctx, "Poller"); err != nil {
		return nil, "", err
	}
	return r.RegionSource.Poller(ctx)
}

func (r hangRegion) TeardownJobs(ctx context.Context) ([]inventory.Schedule, error) {
	if err := r.wait(ctx, "TeardownJobs"); err != nil {
		return nil, err
	}
	return r.RegionSource.TeardownJobs(ctx)
}

// armedSource is a Source whose us-west-2 has a pending teardown job that
// only the re-check before each delete sees: one armed after the read under
// the lease.
type armedSource struct{ inventory.Source }

func (s armedSource) Region(r string) inventory.RegionSource {
	return armedRegion{RegionSource: s.Source.Region(r), region: r}
}

type armedRegion struct {
	inventory.RegionSource
	region string
}

func (r armedRegion) TeardownJobs(ctx context.Context) ([]inventory.Schedule, error) {
	if r.region != "us-west-2" {
		return r.RegionSource.TeardownJobs(ctx)
	}
	return []inventory.Schedule{{Group: runtimeiam.TeardownScheduleGroup, Name: "lagotto-teardown-us-west-2-9", State: "ENABLED"}}, nil
}

// panicSource is a Source whose us-west-2 one-shot jobs read panics, or,
// with inRecheck, whose regions' sources themselves panic when the re-check
// of every region (regionChecks) asks for them, and only then.
type panicSource struct {
	inventory.Source
	inRecheck bool
}

func (s panicSource) Region(r string) inventory.RegionSource {
	if s.inRecheck {
		if calledFrom("idle.regionChecks") {
			panic("no source for " + r)
		}
		return s.Source.Region(r)
	}
	return panicRegion{RegionSource: s.Source.Region(r), region: r}
}

// calledFrom reports whether fn (a package-qualified function name) is on
// the caller's stack.
func calledFrom(fn string) bool {
	pc := make([]uintptr, 64)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

type panicRegion struct {
	inventory.RegionSource
	region string
}

func (r panicRegion) TeardownJobs(ctx context.Context) ([]inventory.Schedule, error) {
	if r.region == "us-west-2" {
		panic("jobs boom")
	}
	return r.RegionSource.TeardownJobs(ctx)
}

// TestAccountWideUnreadUnderTheLeaseSuspends (lagotto#393 review): what
// blocks the run under the global lease gives the lease back (Release: the
// item ACTIVE, its grace restarted) when it is something in use, deadline or
// not. A read that failed, or one the deadline cut off, is not activity: with
// only those, the lease is suspended (IDLE and incomplete, the grace kept),
// within the lease end's own time, and the next run resumes it.
func TestAccountWideUnreadUnderTheLeaseSuspends(t *testing.T) {
	const deadline, leaseEnd = 400 * time.Millisecond, 500 * time.Millisecond
	type run struct {
		w     *awWorld
		r     AccountWideResult
		took  time.Duration
		after lifecycle.Item // the global item after it
	}
	reap := func(t *testing.T, w *awWorld, d AccountWideDeps, timeout time.Duration) run {
		t.Helper()
		cfg := w.cfg(true, 0)
		cfg.LeaseEnd = leaseEnd
		ctx := context.Background()
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		start := time.Now()
		r := TearDownAccountWide(ctx, cfg, d)
		g, _ := w.global()
		return run{w: w, r: r, took: time.Since(start), after: g}
	}
	givenBack := func(t *testing.T, got run) {
		t.Helper()
		if got.r.Outcome != AccountWideBlocked || !strings.Contains(got.r.Why, "needed again") || len(got.w.ev.list()) != 0 {
			t.Errorf("%+v\n%s", got.r, got.w.log())
		}
		if g := got.after; g.State != lifecycle.StateActive || g.Lease != nil {
			t.Errorf("the global lease was not given back: %+v", g)
		}
		if l := got.w.log(); strings.Contains(l, "could not read the footprint in full") || strings.Contains(l, "suspended") {
			t.Errorf("something in use reported as a read that failed:\n%s", l)
		}
	}
	suspended := func(t *testing.T, got run, why string) {
		t.Helper()
		if got.r.Outcome != AccountWideFailed || !strings.Contains(got.r.Why, why) || !strings.Contains(got.r.Why, "suspended") ||
			!got.r.ReadFailed || len(got.r.Blockers) == 0 {
			t.Errorf("%+v\n%s", got.r, got.w.log())
		}
		if g := got.after; g.State != lifecycle.StateIdle || !g.Incomplete || g.Lease != nil || g.IdleSince.IsZero() {
			t.Errorf("the global lease was not suspended (IDLE, incomplete, its idle time kept): %+v", g)
		}
		if len(got.w.ev.list()) != 0 {
			t.Errorf("deleted %v", got.w.ev.list())
		}
		if strings.Contains(got.w.log(), "needed again") {
			t.Errorf("an unread footprint reported as needed again:\n%s", got.w.log())
		}
	}

	t.Run("the re-read under the lease cut off by the deadline", func(t *testing.T) {
		w := newAWWorld(t)
		on := &atomic.Bool{}
		d := w.deps()
		d.Source = hangSource{Source: w.src, on: on, hang: "Poller"}
		d.Gather = func(ctx context.Context) (inventory.Facts, error) {
			f, err := gatherAll(ctx, w.cfg(true, 0), d)
			on.Store(true) // the read under the lease hangs
			return f, err
		}
		got := reap(t, w, d, deadline)
		suspended(t, got, "could not read the footprint in full under the global lease")
		if !errors.Is(got.r.Err, context.DeadlineExceeded) {
			t.Errorf("error %v, want the deadline", got.r.Err)
		}
		// The lease's end has its own time (LeaseEnd), and no more.
		if got.took > deadline+leaseEnd+300*time.Millisecond {
			t.Errorf("the run took %s, past the deadline and the lease end's %s", got.took, leaseEnd)
		}
	})
	t.Run("the first re-check cut off by the deadline", func(t *testing.T) {
		w := newAWWorld(t)
		on := &atomic.Bool{}
		on.Store(true) // only the re-check before each delete reads the jobs
		d := w.deps()
		d.Source = hangSource{Source: w.src, on: on, hang: "TeardownJobs"}
		got := reap(t, w, d, deadline)
		suspended(t, got, "a re-check before a delete could not read every region")
		if got.took > deadline+leaseEnd+300*time.Millisecond {
			t.Errorf("the run took %s, past the deadline and the lease end's %s", got.took, leaseEnd)
		}
	})
	t.Run("a read under the lease that fails", func(t *testing.T) {
		w := newAWWorld(t)
		d := w.deps()
		d.Gather = func(ctx context.Context) (inventory.Facts, error) {
			f, err := gatherAll(ctx, w.cfg(true, 0), d)
			w.src.Fail("us-west-2 Topic", errors.New("ThrottlingException"))
			return f, err
		}
		suspended(t, reap(t, w, d, 0), "could not read the footprint in full under the global lease")
		// The next run, once it can read everything, resumes it at once:
		// the grace was kept.
		w.src.Fail("us-west-2 Topic", nil)
		if r := w.run(true, DefaultGrace); r.Outcome != AccountWideRemoved {
			t.Errorf("the next run: %+v\n%s", r, w.log())
		}
	})
	t.Run("a re-check that fails before any delete", func(t *testing.T) {
		w := newAWWorld(t)
		w.src.Fail("us-west-2 TeardownJobs", errors.New("ThrottlingException"))
		suspended(t, reap(t, w, w.deps(), 0), "a re-check before a delete could not read every region")
	})

	t.Run("a re-check whose read panics", func(t *testing.T) {
		// The re-check's reads run on goroutines of their own: a panic in
		// one is a read that failed, not the end of the command.
		w := newAWWorld(t)
		d := w.deps()
		d.Source = panicSource{Source: w.src}
		got := reap(t, w, d, 0)
		suspended(t, got, "a re-check before a delete could not read every region")
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "us-west-2: could not read its poller or one-shot jobs (internal error (a panic, recovered): jobs boom)") {
			t.Errorf("blockers %q", got.r.Blockers)
		}
	})

	t.Run("a re-check that panics outside its reads", func(t *testing.T) {
		// The region's source itself panics, on the re-check's goroutine
		// for that region, before any of its reads (the footprint reads
		// get theirs): every region's check fails, and the lease is
		// suspended, not left live.
		w := newAWWorld(t)
		d := w.deps()
		d.Source = panicSource{Source: w.src, inRecheck: true}
		got := reap(t, w, d, 0)
		suspended(t, got, "a re-check before a delete could not read every region")
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "could not read its poller or one-shot jobs (internal error (a panic, recovered): no source for ") {
			t.Errorf("blockers %q", got.r.Blockers)
		}
	})

	// Something in use under the lease still gives it back, deadline or
	// not: every blocker in use is a read of something real, which a
	// deadline cannot make up, and the lease's end has a context of its
	// own.
	t.Run("something in use under the lease, past the deadline", func(t *testing.T) {
		// us-west-2 is deployed since the claim, and read so, while
		// us-east-1's read hangs past the deadline.
		w := newAWWorld(t)
		on := &atomic.Bool{}
		d := w.deps()
		d.Source = hangSource{Source: w.src, on: on, hang: "Poller", region: region}
		d.Gather = func(ctx context.Context) (inventory.Facts, error) {
			f, err := gatherAll(ctx, w.cfg(true, 0), d)
			on.Store(true)
			w.src.SetRegion(inventorytest.Deployed("us-west-2", acct))
			return f, err
		}
		got := reap(t, w, d, deadline)
		givenBack(t, got)
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "us-west-2") {
			t.Errorf("blockers %q, want us-west-2's", got.r.Blockers)
		}
		if got.took > deadline+leaseEnd+300*time.Millisecond {
			t.Errorf("the run took %s, past the deadline and the lease end's %s", got.took, leaseEnd)
		}
	})
	t.Run("a job armed before the first re-check, past the deadline", func(t *testing.T) {
		// us-west-2's job is read pending while us-east-1's jobs read
		// hangs past the deadline.
		w := newAWWorld(t)
		on := &atomic.Bool{}
		on.Store(true) // only the re-check before each delete reads the jobs
		d := w.deps()
		d.Source = armedSource{hangSource{Source: w.src, on: on, hang: "TeardownJobs", region: region}}
		got := reap(t, w, d, deadline)
		givenBack(t, got)
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "lagotto-teardown-us-west-2-9") {
			t.Errorf("blockers %q, want the armed job", got.r.Blockers)
		}
	})
	t.Run("a dead item marked again as the deadline passes", func(t *testing.T) {
		// us-west-2's item is dead (IDLE, no poller) until a watch --local
		// marks it, just before the run's claim of it, which then returns
		// past the deadline: in use again, so the lease goes back.
		w := newAWWorld(t)
		ctx := context.Background()
		if _, _, err := w.client(PollerOwner("us-west-2")).Observe(ctx, Tool, "us-west-2", false); err != nil {
			t.Fatal(err)
		}
		marked := false
		w.tables["us-west-2"].Hook = func(ctx context.Context, op string) {
			if op == "UpdateItem" && !marked { // the dead item's claim
				marked = true
				if err := w.client("watch --local").MarkActive(ctx, Tool, "us-west-2"); err != nil {
					t.Error(err)
				}
				time.Sleep(deadline + 100*time.Millisecond)
			}
		}
		got := reap(t, w, w.deps(), deadline)
		if !marked {
			t.Fatalf("the dead item was not claimed: %+v\n%s", got.r, w.log())
		}
		givenBack(t, got)
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "changed since it was judged dead") {
			t.Errorf("blockers %q", got.r.Blockers)
		}
	})
	t.Run("a job armed before the first re-check", func(t *testing.T) {
		w := newAWWorld(t)
		d := w.deps()
		d.Source = armedSource{w.src}
		givenBack(t, reap(t, w, d, 0))
	})
}
