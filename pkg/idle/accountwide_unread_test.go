package idle

import (
	"context"
	"errors"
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

// panicSource is a Source whose us-west-2 one-shot jobs read panics.
type panicSource struct{ inventory.Source }

func (s panicSource) Region(r string) inventory.RegionSource {
	return panicRegion{RegionSource: s.Source.Region(r), region: r}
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
// item ACTIVE, its grace restarted) only when it is something in use. A read
// that failed, or one the deadline cut off, is not activity: the lease is
// suspended (IDLE and incomplete, the grace kept), within the lease end's
// own time, and the next run resumes it.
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
	t.Run("the re-read cut off by the deadline, with something in use", func(t *testing.T) {
		// A read the deadline cut off can make what it did read look in use
		// (a poller with no schedule read is "a deploy that did not
		// finish"): past the deadline, nothing counts as activity.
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
		if got.r.Outcome != AccountWideFailed || !strings.Contains(got.r.Why, "suspended") {
			t.Errorf("%+v\n%s", got.r, w.log())
		}
		if g := got.after; g.State != lifecycle.StateIdle || !g.Incomplete || g.Lease != nil {
			t.Errorf("the global lease was not suspended: %+v", g)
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
		d.Source = panicSource{w.src}
		got := reap(t, w, d, 0)
		suspended(t, got, "a re-check before a delete could not read every region")
		if !strings.Contains(strings.Join(got.r.Blockers, "\n"), "us-west-2: could not read its poller or one-shot jobs (internal error (a panic, recovered): jobs boom)") {
			t.Errorf("blockers %q", got.r.Blockers)
		}
	})

	// Something in use under the lease still gives it back.
	t.Run("a job armed before the first re-check", func(t *testing.T) {
		w := newAWWorld(t)
		d := w.deps()
		d.Source = armedSource{w.src}
		got := reap(t, w, d, 0)
		if got.r.Outcome != AccountWideBlocked || !strings.Contains(got.r.Why, "needed again") || len(w.ev.list()) != 0 {
			t.Errorf("%+v\n%s", got.r, w.log())
		}
		if g := got.after; g.State != lifecycle.StateActive || g.Lease != nil {
			t.Errorf("the global lease was not given back: %+v", g)
		}
	})
}
