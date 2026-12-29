package idle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spore-host/lagotto/pkg/deploy"
)

// summaryLine is the run's last line, the idle-teardown summary.
func summaryLine(t *testing.T, log string) string {
	t.Helper()
	var last string
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, " one_shots=") {
			last = l
		}
	}
	if last == "" {
		t.Fatalf("no summary line:\n%s", log)
	}
	return last
}

// TestReapSummarySaysWhatItDid (lagotto#382): reap mode's summary counts
// what the run deleted and what it handed to its one-shot jobs apart, not
// together as would_delete (report mode's word, kept there): a reaped region
// deleted 7 (three tables, the bucket, the topic, its rate schedule and the
// lagotto group) and handed off 2 (its function and log group); a run whose
// jobs were rolled back handed off nothing; one stranded after its commit
// handed off both.
func TestReapSummarySaysWhatItDid(t *testing.T) {
	h := newHarness(t)
	if r := h.tickPastGrace(t, true); r.Outcome != OutcomeReaped {
		t.Fatalf("%+v\n%s", r, h.log())
	}
	if got := summaryLine(t, h.log()); !strings.HasPrefix(got, "idle-teardown REAP region=us-east-1 deleted=7 handed_off=2 kept=") ||
		!strings.HasSuffix(got, " failed=0 one_shots=2 lease=finished") || strings.Contains(got, "would_delete") {
		t.Errorf("reaped: %s", got)
	}

	// Its own rate schedule could not be deleted: the jobs are rolled back.
	h = newHarness(t)
	h.pastGrace(t, true)
	d := h.failingDeps(map[string]error{"schedule " + deploy.PollerScheduleName: errors.New("AccessDenied")})
	if r := Tick(context.Background(), h.cfg(true), d); r.Outcome != OutcomeFailed {
		t.Fatalf("%+v\n%s", r, h.log())
	}
	if got := summaryLine(t, h.log()); !strings.Contains(got, " deleted=5 handed_off=0 ") || !strings.HasSuffix(got, " lease=released") {
		t.Errorf("rolled back: %s", got)
	}

	// The lagotto group could not be deleted after its schedule was: the
	// commit stands, and so do the jobs.
	h = newHarness(t)
	h.pastGrace(t, true)
	d = h.failingDeps(map[string]error{"group lagotto": errors.New("AccessDenied")})
	if r := Tick(context.Background(), h.cfg(true), d); r.Outcome != OutcomeFailed {
		t.Fatalf("%+v\n%s", r, h.log())
	}
	if got := summaryLine(t, h.log()); !strings.Contains(got, " deleted=6 handed_off=2 ") || !strings.HasSuffix(got, " lease=held") {
		t.Errorf("stranded: %s", got)
	}

	// Report mode keeps its wording.
	h = newHarness(t)
	if r := h.tickPastGrace(t, false); r.Outcome != OutcomeReported {
		t.Fatalf("%+v", r)
	}
	if got := summaryLine(t, h.log()); !strings.HasPrefix(got, "idle-teardown REPORT region=us-east-1 would_delete=9 ") || strings.Contains(got, "handed_off") {
		t.Errorf("report: %s", got)
	}
}
