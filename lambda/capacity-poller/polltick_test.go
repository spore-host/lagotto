package main

import (
	"context"
	"errors"
	"testing"

	"github.com/spore-host/lagotto/pkg/watcher"
)

// TestAFailedPollStillRunsTheIdleTick (lagotto#373): a teardown that deleted
// the tables and then stopped left a poller whose every poll failed on the
// missing table. handlePoll returned before the idle tick, so nothing ever
// finished the region. The tick reads the region's activity itself, and a
// failed read counts as active, so it runs after a failed poll too, and the
// poll's error is still returned.
func TestAFailedPollStillRunsTheIdleTick(t *testing.T) {
	oldPoll, oldTick := pollAll, idleTick
	t.Cleanup(func() { pollAll, idleTick = oldPoll, oldTick })

	failed := errors.New("list active watches: ResourceNotFoundException: Requested resource not found")
	pollAll = func(context.Context) (*watcher.PollSummary, error) { return nil, failed }
	ticks := 0
	idleTick = func(context.Context) { ticks++ }

	err := handlePoll(context.Background())
	if !errors.Is(err, failed) {
		t.Errorf("handlePoll returned %v, want the poll's error", err)
	}
	if ticks != 1 {
		t.Errorf("the idle tick ran %d times after a failed poll, want 1", ticks)
	}
}
