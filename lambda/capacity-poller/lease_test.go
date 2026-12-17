package main

import (
	"bytes"
	"context"
	"encoding/json"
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
	status string
	// records, when set, are the scheduled launches by key, each an item in
	// DynamoDB JSON; GetItem answers from them (another key: no item).
	records map[string]string
	// cancelledMeanwhile fails every UpdateItem's condition, as for a
	// launch cancelled between the poller's read and its write.
	cancelledMeanwhile bool
	// updateFails fails every UpdateItem outright.
	updateFails bool
	mu          sync.Mutex
	updates     []string
	marks       int
}

func (f *fakeDynamo) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	f.mu.Lock()
	defer f.mu.Unlock()
	switch op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810."); op {
	case "GetItem":
		if f.records != nil {
			var in struct {
				Key struct {
					ID struct{ S string } `json:"schedule_id"`
				}
			}
			_ = json.Unmarshal(body, &in)
			if item, ok := f.records[in.Key.ID.S]; ok {
				_, _ = io.WriteString(w, `{"Item":`+item+`}`)
			} else {
				_, _ = io.WriteString(w, `{}`)
			}
			return
		}
		status := f.status
		if status == "" {
			status = "pending"
		}
		_, _ = io.WriteString(w, `{"Item":{"schedule_id":{"S":"o/sl-1"},"status":{"S":"`+status+`"},"region":{"S":"us-east-1"}}}`)
	case "UpdateItem":
		f.updates = append(f.updates, string(body))
		if f.updateFails {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#ValidationException","message":"boom"}`)
			return
		}
		if f.cancelledMeanwhile {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"The conditional request failed"}`)
			return
		}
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
	// A one-shot's refusal, once recorded, returns no error, so Lambda does
	// not deliver it again (TestRefusedOneShotIsNotDeliveredAgain).
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("err = %v, want none once the refusal is recorded", err)
	}
	for _, want := range []string{"refusing to fire scheduled launch o/sl-1", "Nothing was created", "lagotto#363", idle.PollerLeaseFix} {
		if !strings.Contains(logs.String(), want) || (len(f.updates) == 1 && !strings.Contains(f.updates[0], want)) {
			t.Errorf("the refusal's log or record lacks %q:\nlog: %s\nrecord: %v", want, logs.String(), f.updates)
		}
	}
	if f.marks == 0 {
		t.Error("the launch never tried to mark")
	}
	if len(f.updates) != 1 || !strings.Contains(f.updates[0], `"S":"failed"`) || !strings.Contains(f.updates[0], "lagotto-runtime-policy") {
		t.Errorf("the refusal is not on the launch's record: %v", f.updates)
	}
	// A one-shot's record says how its owner gets it back: its schedule
	// removed itself, so a new one.
	if len(f.updates) == 1 && (!strings.Contains(f.updates[0], "will not fire again") ||
		!strings.Contains(f.updates[0], "arm it again with 'lagotto launch --spawn-config <file> --at <time>'")) {
		t.Errorf("the record does not say how to re-arm the one-shot: %v", f.updates)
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

// TestScheduledLaunchFailureIsOnTheMovedRecord (lagotto#363 review): a
// schedule armed before `lagotto setup` moved its record still fires with
// the legacy ID, whose key holds only a marker naming the new record
// (GetScheduledLaunch follows it). Its failure, refused for the lease or
// failed at launch, is recorded on the record read, never on the marker.
func TestScheduledLaunchFailureIsOnTheMovedRecord(t *testing.T) {
	records := map[string]string{
		"sl-1":   `{"schedule_id":{"S":"sl-1"},"status":{"S":"pending"},"moved_to":{"S":"o/sl-1"}}`,
		"o/sl-1": `{"schedule_id":{"S":"o/sl-1"},"status":{"S":"pending"},"region":{"S":"us-east-1"},"legacy_id":{"S":"sl-1"}}`,
	}
	for _, denied := range []bool{true, false} {
		f := &fakeDynamo{denied: denied, records: records}
		installPoller(t, f)
		// Refused, the one-shot's recorded refusal returns no error; failed
		// at launch, it returns the launch's.
		err := handleScheduledLaunch(context.Background(), "sl-1")
		if (err == nil) != denied {
			t.Errorf("denied=%t: err = %v", denied, err)
		}
		if len(f.updates) != 1 || !strings.Contains(f.updates[0], `"schedule_id":{"S":"o/sl-1"}`) || !strings.Contains(f.updates[0], `"S":"failed"`) {
			t.Errorf("denied=%t: the failure is not on the moved record: %v", denied, f.updates)
		}
	}
}

// TestScheduledFailureNotRecordedIsLogged (lagotto#363 review): a launch
// cancelled between the poller's read and its write keeps its status
// (FailScheduledLaunch's condition), and the poller says it did not record
// the failure, and why it failed.
func TestScheduledFailureNotRecordedIsLogged(t *testing.T) {
	f := &fakeDynamo{denied: true, cancelledMeanwhile: true}
	logs := installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(logs.String(), "Scheduled launch o/sl-1 was cancelled or removed meanwhile — its failure is not recorded: refusing to fire") ||
		strings.Contains(logs.String(), "warning: could not mark") {
		t.Errorf("log: %s", logs.String())
	}

	// A write that fails is a warning, not a skip, and returns the refusal,
	// so a retry tries the record again.
	f = &fakeDynamo{denied: true, updateFails: true}
	logs = installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); !errors.Is(err, idle.ErrLeaseUnavailable) {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(logs.String(), "warning: could not mark scheduled launch o/sl-1 failed") || strings.Contains(logs.String(), "not recorded") {
		t.Errorf("log: %s", logs.String())
	}
}

// TestLaunchedOneShotIsLeftAlone (lagotto#363 review): a repeated delivery
// of a one-shot's firing, after it launched, is neither marked, launched nor
// recorded, even when the mark would be refused: the record keeps saying it
// launched. A recurring launch that launched is still armed, so its firing
// goes ahead, and a refusal is recorded with its next firing as the way back.
func TestLaunchedOneShotIsLeftAlone(t *testing.T) {
	f := &fakeDynamo{denied: true, records: map[string]string{
		"o/sl-1": `{"schedule_id":{"S":"o/sl-1"},"status":{"S":"launched"},"region":{"S":"us-east-1"},"instance_id":{"S":"i-0123456789abcdef0"}}`,
	}}
	logs := installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("err = %v", err)
	}
	if f.marks != 0 || len(f.updates) != 0 {
		t.Errorf("a launched one-shot was marked (%d) or written (%v)", f.marks, f.updates)
	}
	if !strings.Contains(logs.String(), "Scheduled launch o/sl-1 already launched i-0123456789abcdef0 — a repeated delivery, nothing to do") {
		t.Errorf("log: %s", logs.String())
	}

	f = &fakeDynamo{denied: true, records: map[string]string{
		"o/sl-2": `{"schedule_id":{"S":"o/sl-2"},"status":{"S":"launched"},"region":{"S":"us-east-1"},"cron_expr":{"S":"cron(0 9 * * ? *)"}}`,
	}}
	installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-2"); !errors.Is(err, idle.ErrLeaseUnavailable) {
		t.Fatalf("a recurring launch: err = %v, want the lease refusal", err)
	}
	if f.marks == 0 || len(f.updates) != 1 || !strings.Contains(f.updates[0], "stays armed") || strings.Contains(f.updates[0], "will not fire again") {
		t.Errorf("a recurring launch: marks %d, updates %v", f.marks, f.updates)
	}
}

// TestRefusedOneShotIsNotDeliveredAgain (lagotto#363 review): a one-shot's
// lease refusal, once recorded, returns no error, so Lambda's asynchronous
// retries do not deliver it again; and a failed one-shot that is delivered
// again anyway, after the setup, is left alone: launching it would make a
// second instance beside the one its owner re-arms. A record the refusal
// could not be written to returns the refusal, so a retry writes it. A
// recurring launch keeps its behaviour: its refusal is an error, and a
// failed one still fires.
func TestRefusedOneShotIsNotDeliveredAgain(t *testing.T) {
	f := &fakeDynamo{denied: true}
	installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("a recorded refusal: err = %v", err)
	}
	if len(f.updates) != 1 || !strings.Contains(f.updates[0], `"S":"failed"`) {
		t.Fatalf("the refusal is not on the record: %v", f.updates)
	}

	// Delivered again once the setup has run: the record says failed.
	f = &fakeDynamo{records: map[string]string{
		"o/sl-1": `{"schedule_id":{"S":"o/sl-1"},"status":{"S":"failed"},"region":{"S":"us-east-1"},"last_error":{"S":"refusing to fire"}}`,
	}}
	logs := installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); err != nil {
		t.Fatalf("a failed one-shot delivered again: err = %v", err)
	}
	if f.marks != 0 || len(f.updates) != 0 {
		t.Errorf("a failed one-shot was marked (%d) or written (%v)", f.marks, f.updates)
	}
	if !strings.Contains(logs.String(), "Scheduled launch o/sl-1 already failed (refusing to fire) — a repeated delivery, nothing to do") {
		t.Errorf("log: %s", logs.String())
	}

	// The refusal could not be written: an error, for a retry.
	f = &fakeDynamo{denied: true, updateFails: true}
	installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-1"); !errors.Is(err, idle.ErrLeaseUnavailable) {
		t.Errorf("an unwritten refusal: err = %v, want the refusal", err)
	}

	// A recurring launch: its refusal is an error, and a failed one fires.
	recurring := func(status string) map[string]string {
		return map[string]string{"o/sl-2": `{"schedule_id":{"S":"o/sl-2"},"status":{"S":"` + status + `"},"region":{"S":"us-east-1"},"cron_expr":{"S":"cron(0 9 * * ? *)"}}`}
	}
	f = &fakeDynamo{denied: true, records: recurring("pending")}
	installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-2"); !errors.Is(err, idle.ErrLeaseUnavailable) {
		t.Errorf("a recurring launch refused: err = %v, want the refusal", err)
	}
	f = &fakeDynamo{denied: true, records: recurring("failed")}
	installPoller(t, f)
	if err := handleScheduledLaunch(context.Background(), "o/sl-2"); !errors.Is(err, idle.ErrLeaseUnavailable) || f.marks == 0 {
		t.Errorf("a failed recurring launch: err = %v, marks %d; want it to fire, and be refused", err, f.marks)
	}
}
