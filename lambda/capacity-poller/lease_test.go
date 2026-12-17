package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// fakeDynamo answers the poller's DynamoDB calls over HTTP: the scheduled
// launch's GetItem, the UpdateItem recording its outcome, and the lease
// table's TransactWriteItems (the mark), which IAM refuses when denied.
type fakeDynamo struct {
	denied bool
	// status is the scheduled launch's; "" is pending.
	status  string
	mu      sync.Mutex
	updates []string
	marks   int
}

func (f *fakeDynamo) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	f.mu.Lock()
	defer f.mu.Unlock()
	switch op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810."); op {
	case "GetItem":
		status := f.status
		if status == "" {
			status = "pending"
		}
		_, _ = io.WriteString(w, `{"Item":{"schedule_id":{"S":"o/sl-1"},"status":{"S":"`+status+`"},"region":{"S":"us-east-1"}}}`)
	case "UpdateItem":
		f.updates = append(f.updates, string(body))
		_, _ = io.WriteString(w, `{}`)
	case "TransactWriteItems":
		f.marks++
		if f.denied {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#AccessDeniedException","message":"not authorized"}`)
			return
		}
		_, _ = io.WriteString(w, `{}`)
	default:
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#ValidationException","message":"unexpected `+op+`"}`)
	}
}

// installPoller points the poller's globals at f for t.
func installPoller(t *testing.T, f *fakeDynamo) *bytes.Buffer {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c := aws.Config{
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{},
		BaseEndpoint: aws.String(srv.URL), HTTPClient: srv.Client(),
		Retryer: func() aws.Retryer { return aws.NopRetryer{} },
	}
	l, err := idle.NewClient(c, idle.PollerOwner("us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	prevCfg, prevStore, prevSpawner, prevLeases := cfg, store, spawner, leases
	cfg, store, spawner, leases = c, watcher.NewStore(c, "w", "h"), &watcher.Spawner{}, l
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() {
		cfg, store, spawner, leases = prevCfg, prevStore, prevSpawner, prevLeases
		log.SetOutput(os.Stderr)
	})
	return &logs
}

// TestScheduledLaunchRefusedWithoutTheLease is lagotto#363: a scheduled
// launch whose mark IAM refuses (a runtime policy that predates the lease
// table) is refused, in this release's report mode too: it launches
// nothing, logs the refusal with the fix (an administrator's `lagotto
// setup`, since `lagotto deploy` does not write the poller's policy), and
// keeps it on the launch's record, which is how its owner learns why.
func TestScheduledLaunchRefusedWithoutTheLease(t *testing.T) {
	if reapIdle {
		t.Fatal("the poller reaps: this test is to show the refusal does not wait for reap mode")
	}
	f := &fakeDynamo{denied: true}
	logs := installPoller(t, f)
	err := handleScheduledLaunch(context.Background(), "o/sl-1")
	if !errors.Is(err, idle.ErrLeaseUnavailable) {
		t.Fatalf("err = %v, want the lease refusal", err)
	}
	for _, want := range []string{"refusing to fire scheduled launch o/sl-1", "Nothing was created", "lagotto#363", idle.PollerLeaseFix} {
		if !strings.Contains(err.Error(), want) || !strings.Contains(logs.String(), want) {
			t.Errorf("the refusal or its log lacks %q:\nerr: %v\nlog: %s", want, err, logs.String())
		}
	}
	if f.marks == 0 {
		t.Error("the launch never tried to mark")
	}
	if len(f.updates) != 1 || !strings.Contains(f.updates[0], `"S":"failed"`) || !strings.Contains(f.updates[0], "lagotto-runtime-policy") {
		t.Errorf("the refusal is not on the launch's record: %v", f.updates)
	}

	// With the lease, the mark is made and nothing is refused.
	f.denied = false
	if err := markActive(context.Background(), "fire scheduled launch o/sl-2"); err != nil {
		t.Errorf("with the lease: %v", err)
	}
}

// TestCancelledScheduledLaunchIsLeftAlone (lagotto#363 review): a launch
// `lagotto cancel` marked cancelled, whose schedule still fired, is neither
// marked nor recorded, even when the mark would be refused: it stays
// cancelled, with no write at all.
func TestCancelledScheduledLaunchIsLeftAlone(t *testing.T) {
	f := &fakeDynamo{denied: true, status: string(watcher.ScheduledCancelled)}
	logs := installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("err = %v", err)
	}
	if f.marks != 0 || len(f.updates) != 0 {
		t.Errorf("a cancelled launch was marked (%d) or written (%v)", f.marks, f.updates)
	}
	if !strings.Contains(logs.String(), "was cancelled — not launching") {
		t.Errorf("log: %s", logs.String())
	}
}
