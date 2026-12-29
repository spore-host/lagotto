package idle

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/lifecycle/lifecycletest"
)

// stalled makes tables' UpdateItems stall once armed: each waits for its
// context to end, and then fails as the SDK's would, writing nothing. arm
// arms it.
func stalled(tables ...*lifecycletest.Fake) (arm func()) {
	var mu sync.Mutex
	armed := false
	cut := map[*lifecycletest.Fake]bool{}
	for _, f := range tables {
		f.Hook = func(hctx context.Context, op string) {
			mu.Lock()
			a := armed
			mu.Unlock()
			if a && op == "UpdateItem" {
				<-hctx.Done()
				mu.Lock()
				cut[f] = true
				mu.Unlock()
			}
		}
		prev := f.Err
		f.Err = func(op string, in any) error {
			mu.Lock()
			c := cut[f]
			if c && op == "UpdateItem" {
				cut[f] = false
			}
			mu.Unlock()
			if c && op == "UpdateItem" {
				return context.DeadlineExceeded
			}
			if prev != nil {
				return prev(op, in)
			}
			return nil
		}
	}
	return func() { mu.Lock(); armed = true; mu.Unlock() }
}

// TestAccountWideDeadRegionLeaseEnd (lagotto#395): a dead region's lease
// end is bounded by LeaseEnd as the global lease's is, and every end of a
// run shares one bound, LeaseEnd past the run's deadline.
func TestAccountWideDeadRegionLeaseEnd(t *testing.T) {
	ctx := context.Background()
	// A run with us-west-2's item dead (its lease stale), whose finish
	// always fails, so its lease is given back; the give-back stalls.
	setup := func(t *testing.T, leaseEnd time.Duration, stallGlobal bool) (*awWorld, AccountWideConfig) {
		w := newAWWorld(t)
		c := w.client(PollerOwner("us-west-2"))
		if _, _, err := c.Observe(ctx, Tool, "us-west-2", false); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Claim(ctx, Tool, "us-west-2", 0); err != nil {
			t.Fatal(err)
		}
		w.advance(21 * time.Minute)
		tables := []*lifecycletest.Fake{w.tables["us-west-2"]}
		if stallGlobal {
			tables = append(tables, w.tables[region])
		}
		var arm func()
		w.tables["us-west-2"].Err = func(op string, _ any) error {
			if op == "DeleteItem" { // the dead item's Finish
				arm()
				return &smithy.GenericAPIError{Code: "InternalServerError", Message: "boom"}
			}
			return nil
		}
		arm = stalled(tables...)
		cfg := w.cfg(true, 0)
		cfg.LeaseEnd = leaseEnd
		return w, cfg
	}

	t.Run("a dead region's give-back that never answers ends within LeaseEnd", func(t *testing.T) {
		w, cfg := setup(t, 300*time.Millisecond, false)
		start := time.Now()
		r := TearDownAccountWide(ctx, cfg, w.deps())
		if el := time.Since(start); el > cfg.LeaseEnd+500*time.Millisecond {
			t.Errorf("the run took %s with a LeaseEnd of %s: the dead region's give-back was not bounded by it", el, cfg.LeaseEnd)
		}
		if !strings.Contains(r.Why, "could not finish us-west-2's dead lifecycle item") || !errors.Is(r.Err, context.DeadlineExceeded) {
			t.Errorf("%+v\n%s", r, w.log())
		}
	})

	t.Run("its end and the global suspend share one LeaseEnd past the deadline", func(t *testing.T) {
		const deadline, leaseEnd = 250 * time.Millisecond, 600 * time.Millisecond
		w, cfg := setup(t, leaseEnd, true)
		rctx, cancel := context.WithTimeout(ctx, deadline)
		defer cancel()
		start := time.Now()
		r := TearDownAccountWide(rctx, cfg, w.deps())
		// The give-back ends LeaseEnd after it starts, past the deadline;
		// the suspend after it, at the deadline plus LeaseEnd, not
		// LeaseEnd after it starts (about 1.2 s).
		if el := time.Since(start); el > deadline+leaseEnd+200*time.Millisecond {
			t.Errorf("the run took %s: its two lease ends did not share the bound of %s past its %s deadline", el, leaseEnd, deadline)
		}
		if !strings.Contains(w.log(), "left held (the suspend failed") {
			t.Errorf("the global suspend did not run (or did not stall): %+v\n%s", r, w.log())
		}
	})
}
