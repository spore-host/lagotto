package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/lifecycle/lifecycletest"

	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
)

// The teardown lease (lagotto#326): every creating command marks lagotto
// active in its region before it creates anything.

const leaseKey = "tool#lagotto#us-east-1"

// creators runs each creating command against f, returning its error. Each
// sets up what it needs to get as far as creating.
var creators = map[string]func(t *testing.T, f *fakeAWS) error{
	"watch": func(t *testing.T, f *fakeAWS) error {
		f.scheduleState = "ENABLED"
		return runWatchWithFake(t, f)
	},
	"watch --local": func(t *testing.T, f *fakeAWS) error {
		f.tablesAbsent = true
		setFlagsForTest(t, watchCmd, map[string]string{"local": "true"})
		return runWatchWithFake(t, f)
	},
	"launch": func(t *testing.T, f *fakeAWS) error {
		cfgPath := filepath.Join(t.TempDir(), "launch.yaml")
		if err := os.WriteFile(cfgPath, []byte("instance_type: g5.xlarge\nttl: 2h\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		setFlagsForTest(t, launchCmd, map[string]string{"spawn-config": cfgPath, "after": "6h"})
		f.pollerVersion = "0.70.0"
		installFakeAWS(t, f)
		return runLaunch(launchCmd, nil)
	},
	"deploy": func(t *testing.T, f *fakeAWS) error {
		setFlagsForTest(t, deployCmd, map[string]string{"version": "0.70.0", "yes": "true"})
		installFakeAWS(t, f)
		return runDeploy(deployCmd, nil)
	},
}

// TestWatchMarksActive: a watch, and a --local one, record lagotto active in
// the region (epoch 1) and then create the watch; once it returns its mark
// is ended (lagotto#340), and the poller's verdict says whether the region
// is in use.
func TestWatchMarksActive(t *testing.T) {
	for _, name := range []string{"watch", "watch --local"} {
		t.Run(name, func(t *testing.T) {
			f := &fakeAWS{}
			if err := creators[name](t, f); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if f.leaseTable().Item(lifecycle.TableName, leaseKey) == nil {
				t.Fatalf("%s did not mark lagotto active", name)
			}
			c, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return f.leaseTable(), nil }})
			if it, ok, err := c.Get(context.Background(), inventory.Tool, "us-east-1"); !ok || err != nil || it.Epoch != 1 || len(it.Marks) != 0 || it.ActiveAt.IsZero() {
				t.Errorf("lease item %+v, %v, %v; want marked at epoch 1, the mark ended", it, ok, err)
			}
			if got := putStatuses(f); len(got) != 1 || got[0] != "active" {
				t.Errorf("watch statuses %v", got)
			}
		})
	}
}

// TestCreatorsMarkActiveFirst: every creator's first write is the lease. With
// the lease table failing, each refuses having made no DynamoDB call and
// created nothing, which only a MarkActive before every create explains.
func TestCreatorsMarkActiveFirst(t *testing.T) {
	for name, run := range creators {
		t.Run(name, func(t *testing.T) {
			f := &fakeAWS{}
			f.leaseTable().Err = func(op string, _ any) error {
				if op == "TransactWriteItems" {
					return errors.New("scripted lease failure")
				}
				return nil
			}
			err := run(t, f)
			if err == nil || !strings.Contains(err.Error(), "scripted lease failure") || !strings.Contains(err.Error(), "Nothing was created") {
				t.Fatalf("%s: err = %v, want the lease failure", name, err)
			}
			if n := f.leaseTable().Calls("TransactWriteItems"); n == 0 {
				t.Errorf("%s never called MarkActive", name)
			}
			assertCreatedNothing(t, name, f)
		})
	}
}

// TestCreatorsRefuseDuringTeardown: a teardown holds the lease in the region
// for the whole wait. Each creator exits non-zero with the clear refusal, and
// creates nothing.
func TestCreatorsRefuseDuringTeardown(t *testing.T) {
	for name, run := range creators {
		t.Run(name, func(t *testing.T) {
			f := &fakeAWS{}
			holdLease(t, f.leaseTable(), "lagotto-poller/us-east-1")
			err := run(t, f)
			var tip *idle.TeardownInProgressError
			if !errors.As(err, &tip) {
				t.Fatalf("%s: err = %v, want a TeardownInProgressError", name, err)
			}
			for _, want := range []string{"refusing to", "lagotto is being torn down in us-east-1", "lagotto-poller/us-east-1", "Nothing was created"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%s: refusal lacks %q: %v", name, want, err)
				}
			}
			assertCreatedNothing(t, name, f)
		})
	}
}

// TestCreatorsWarnWithoutLeaseAccess: in report mode (this release), a
// caller whose policy predates the lease table is warned and carries on:
// nothing is deleted, so an unmarked creator is harmless (lagotto#363).
func TestCreatorsWarnWithoutLeaseAccess(t *testing.T) {
	if leaseRequired() {
		t.Fatal("creators refuse without the lease, but this release deletes nothing (idle.PollerReap, lastMileAccountWideReap)")
	}
	f := &fakeAWS{}
	f.leaseTable().Err = func(string, any) error {
		return &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not authorized"}
	}
	stderr := captureStderr(t, func() {
		if err := creators["watch"](t, f); err != nil {
			t.Fatalf("watch without lease access: %v", err)
		}
	})
	if got := putStatuses(f); len(got) != 1 {
		t.Errorf("the watch was not created: %v", got)
	}
	if !strings.Contains(stderr, "Continuing without the teardown lease") {
		t.Errorf("no warning on stderr: %q", stderr)
	}
}

// TestCreatorsRefuseWithoutLeaseAccessInReapMode is lagotto#363: once a
// teardown deletes (reap mode), a creator whose policy predates the lease
// table (an AccessDenied on the region's mark, or on the global one after
// the region's) exits non-zero having created nothing, and says how to gain
// the lease: an administrator's `lagotto setup`, no IAM work of the user's.
// A region mark it made first is ended.
func TestCreatorsRefuseWithoutLeaseAccessInReapMode(t *testing.T) {
	inReapMode(t)
	for _, scope := range []string{"region", "global"} {
		for name, run := range creators {
			t.Run(scope+"/"+name, func(t *testing.T) {
				f := &fakeAWS{}
				f.leaseTable().Err = func(_ string, in any) error {
					if scope == "global" && !mentionsGlobalScope(in) {
						return nil
					}
					return &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not authorized"}
				}
				err := run(t, f)
				if !errors.Is(err, idle.ErrLeaseUnavailable) {
					t.Fatalf("%s: err = %v, want the lease refusal", name, err)
				}
				for _, want := range []string{"refusing to", "Nothing was created", "lagotto#363",
					"An administrator's 'lagotto setup' updates the lagotto-cli-user policy to grant it", "Then run this again"} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("%s: refusal lacks %q: %v", name, want, err)
					}
				}
				assertCreatedNothing(t, name, f)
				if scope == "global" {
					c, _ := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return f.leaseTable(), nil }})
					f.leaseTable().Err = nil
					it, ok, err := c.Get(context.Background(), inventory.Tool, "us-east-1")
					if !ok || err != nil || it.ActiveAt.IsZero() {
						t.Fatalf("%s: the region was not marked before the global refusal: %+v %v %v", name, it, ok, err)
					}
					if len(it.Marks) != 0 {
						t.Errorf("%s: the region's mark was left after the refusal: %+v", name, it.Marks)
					}
				}
			})
		}
	}
}

// inReapMode makes the creators run as in reap mode for t (lagotto#363).
func inReapMode(t *testing.T) {
	t.Helper()
	prev := leaseRequired
	leaseRequired = func() bool { return true }
	t.Cleanup(func() { leaseRequired = prev })
}

// mentionsGlobalScope reports whether a lease-table request addresses the
// global scope's item.
func mentionsGlobalScope(in any) bool {
	b, err := json.Marshal(in)
	return err == nil && strings.Contains(string(b), "#"+lifecycle.ScopeGlobal+`"`)
}

// holdLease claims the teardown lease in us-east-1 as owner.
func holdLease(t *testing.T, table *lifecycletest.Fake, owner string) *lifecycle.Lease {
	t.Helper()
	c, err := lifecycle.New(lifecycle.Options{DynamoDB: func(string) (lifecycle.API, error) { return table, nil }, Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, _, err := c.Observe(ctx, inventory.Tool, "us-east-1", false); err != nil {
		t.Fatal(err)
	}
	l, err := c.Claim(ctx, inventory.Tool, "us-east-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// assertCreatedNothing: no DynamoDB call on lagotto's tables, no schedule
// switched on, and (deploy) nothing after the caller check.
func assertCreatedNothing(t *testing.T, name string, f *fakeAWS) {
	t.Helper()
	if n := dynamoCalls(f); n != 0 {
		t.Errorf("%s made %d DynamoDB call(s) on lagotto's tables after the refusal: %v", name, n, f.calls)
	}
	if n := f.called("scheduler:UpdateSchedule"); n != 0 {
		t.Errorf("%s switched the poller schedule on", name)
	}
	if name == "deploy" {
		for _, c := range f.calls {
			if c != "sts:GetCallerIdentity" {
				t.Errorf("deploy called %s after the refusal", c)
			}
		}
	}
}

// TestLeaseRequiredFollowsReapMode (lagotto#363): the refusal turns on with
// deletion, whichever of this release's automated teardowns reaps first: the
// poller's (idle.PollerReap) or the last mile's (lastMileAccountWideReap).
func TestLeaseRequiredFollowsReapMode(t *testing.T) {
	if got, want := leaseRequired(), idle.PollerReap || lastMileAccountWideReap; got != want {
		t.Fatalf("leaseRequired() = %t, want %t", got, want)
	}
	prev := lastMileAccountWideReap
	t.Cleanup(func() { lastMileAccountWideReap = prev })
	lastMileAccountWideReap = true
	if !leaseRequired() {
		t.Error("the last mile reaps, but a creator without the lease is not refused")
	}
}
