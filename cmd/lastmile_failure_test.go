package cmd

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/watcher"
)

// lagotto#414: once lagotto has torn itself down in an account (its tables
// gone), the commands a user is most likely to run failed on the missing
// table, and the last mile, then a PersistentPostRunE that cobra runs only
// after a RunE that returned nil, never ran, so lagotto's account-wide
// leftovers stayed until a manual teardown.

// probeUnder adds a command to parent for the test: it writes payload to its
// stdout and returns err.
func probeUnder(t *testing.T, parent *cobra.Command, name, payload string, err error) {
	t.Helper()
	c := &cobra.Command{Use: name, SilenceUsage: true, RunE: func(cmd *cobra.Command, _ []string) error {
		_, _ = cmd.OutOrStdout().Write([]byte(payload))
		return err
	}}
	parent.AddCommand(c)
	t.Cleanup(func() { parent.RemoveCommand(c) })
}

// TestLastMileRunsAfterAFailedCommand: a command that fails gets its last
// mile, once, after its own error is printed; the error and the exit status
// are the command's own, and stdout holds only its output.
func TestLastMileRunsAfterAFailedCommand(t *testing.T) {
	for _, v := range []bool{false, true} {
		w := newLMWorld(t)
		probeCmd(t, "lm-fail-414", "partial\n", errExit3{})
		args := []string{"lm-fail-414"}
		if v {
			args = append(args, "--verbose")
		}
		stdout, stderr, err := execRoot(t, args...)
		if err == nil || err.Error() != "probe failed" || exitStatus(err) != 3 {
			t.Errorf("verbose %v: err %v (exit status %d), want the command's own (3)", v, err, exitStatus(err))
		}
		if n := w.runCount(); n != 1 {
			t.Errorf("verbose %v: lastmile.Run called %d times after a failed command, want 1", v, n)
		}
		if w.opts.Account != lmAccount {
			t.Errorf("verbose %v: ran for account %q, want %s", v, w.opts.Account, lmAccount)
		}
		if stdout != "partial\n" {
			t.Errorf("verbose %v: stdout = %q, want only the command's output", v, stdout)
		}
		lines := strings.Split(strings.TrimRight(stderr, "\n"), "\n")
		if lines[0] != "probe failed" {
			t.Errorf("verbose %v: stderr starts %q, want the command's error first:\n%s", v, lines[0], stderr)
		}
		if !v && len(lines) != 1 {
			t.Errorf("stderr at default verbosity = %q, want only the command's error", stderr)
		}
		for _, l := range lines[1:] {
			if !strings.HasPrefix(l, "debug: lastmile") {
				t.Errorf("verbose %v: stderr line %q after the error is not a last-mile debug line", v, l)
			}
		}
		if v && len(lines) < 2 {
			t.Errorf("--verbose: no last-mile line after the error:\n%s", stderr)
		}
		rootCmd.RemoveCommand(mustFind(t, "lm-fail-414"))
	}
}

func mustFind(t *testing.T, name string) *cobra.Command {
	t.Helper()
	c, _, err := rootCmd.Find([]string{name})
	if err != nil || c.Name() != name {
		t.Fatalf("no command %s: %v", name, err)
	}
	return c
}

// TestLastMileSkippedCommandsThatFail: a command the last mile skips still
// skips it when it fails.
func TestLastMileSkippedCommandsThatFail(t *testing.T) {
	w := newLMWorld(t)
	for _, name := range []string{"footprint", "teardown", "doctor"} {
		probeUnder(t, mustFind(t, name), "lm-fail-414", "", errors.New(name+" failed"))
		_, _, err := execRoot(t, name, "lm-fail-414")
		if err == nil || err.Error() != name+" failed" {
			t.Errorf("%s: err %v, want the command's own", name, err)
		}
	}
	if n := w.runCount(); n != 0 {
		t.Errorf("a skipped command that failed ran the last mile %d time(s)", n)
	}
}

// TestLastMileNotAfterACommandThatNeverRan: a command cobra stopped before it
// ran (a bad flag, a bad argument count) and one the --account guard refused
// get no last mile, even with an account resolved: a refused one's
// credentials are not the account the user named. A command named by an
// earlier run does not leak into the next.
func TestLastMileNotAfterACommandThatNeverRan(t *testing.T) {
	w := newLMWorld(t)
	probeCmd(t, "lm-probe-414", "", nil)

	if _, _, err := execRoot(t, "lm-probe-414", "--no-such-flag-414"); err == nil {
		t.Error("a bad flag did not fail")
	}
	if _, _, err := execRoot(t, "status"); err == nil { // status takes exactly one argument
		t.Error("a missing argument did not fail")
	}

	// The root's pre-run named a command outside any run.
	if perr := rootCmd.PersistentPreRunE(listCmdForTest(t), nil); perr != nil {
		t.Fatal(perr)
	}
	if _, _, err := execRoot(t, "lm-probe-414", "--no-such-flag-414"); err == nil {
		t.Error("a bad flag did not fail")
	}

	oldCaller := callerAccount
	t.Cleanup(func() {
		callerAccount, sharedAccount = oldCaller, ""
		if f := rootCmd.PersistentFlags().Lookup("account"); f != nil {
			_ = f.Value.Set(f.DefValue)
			f.Changed = false
		}
	})
	callerAccount = func(context.Context) (string, error) { return lmAccount, nil }
	_, _, err := execRoot(t, "lm-probe-414", "--account", "111122223333")
	if err == nil || !strings.Contains(err.Error(), "--account 111122223333: the current AWS credentials belong to account "+lmAccount) {
		t.Errorf("err = %v, want the guard's refusal", err)
	}

	if n := w.runCount(); n != 0 {
		t.Errorf("the last mile ran %d time(s) after commands that never ran", n)
	}

	// Control: the same command, run, gets it (a run that is due: none of
	// the above recorded one).
	_, _, err = execRoot(t, "lm-probe-414", "--account", lmAccount)
	if err != nil {
		t.Fatal(err)
	}
	if n := w.runCount(); n != 1 {
		t.Errorf("the control ran the last mile %d time(s), want 1", n)
	}
}

// TestLastMileNotAfterAnInterrupt: a command a signal interrupted
// (commandContext) gets no last mile: the user asked it to stop. The same
// command failing without a signal gets one.
func TestLastMileNotAfterAnInterrupt(t *testing.T) {
	for _, signalled := range []bool{true, false} {
		w := newLMWorld(t)
		c := &cobra.Command{Use: "lm-signal-414", SilenceUsage: true, RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := commandContext(cmd)
			defer stop()
			if !signalled {
				return errors.New("failed")
			}
			if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("not cancelled by SIGINT")
			}
		}}
		rootCmd.AddCommand(c)
		_, _, err := execRoot(t, "lm-signal-414")
		rootCmd.RemoveCommand(c)
		if err == nil || (signalled && !errors.Is(err, context.Canceled)) {
			t.Fatalf("signalled %v: err %v", signalled, err)
		}
		want := 1
		if signalled {
			want = 0
		}
		if n := w.runCount(); n != want {
			t.Errorf("signalled %v: the last mile ran %d time(s), want %d", signalled, n, want)
		}
	}
}

// noTablesWorld is an account where lagotto has torn itself down: none of its
// tables exist. The last mile's seams are lmWorld's, and its account is the
// one the command's own GetCallerIdentity reported, as in production.
func noTablesWorld(t *testing.T) (*lmWorld, *fakeAWS) {
	t.Helper()
	w := newLMWorld(t)
	awscfg.ResetCallerAccountForTest(t)
	lastMileAccount = awscfg.CallerAccount
	f := &fakeAWS{tablesAbsent: true}
	installFakeAWS(t, f)
	return w, f
}

const noTablesNote = "lagotto's tables do not exist in us-east-1 (torn down, or never set up)"

// assertNoTableWrites: a read command creates no table and writes nothing.
func assertNoTableWrites(t *testing.T, f *fakeAWS) {
	t.Helper()
	for _, op := range []string{"CreateTable", "PutItem", "UpdateItem", "DeleteItem"} {
		if n := f.called("dynamodb:" + op); n != 0 {
			t.Errorf("%d %s call(s): a read command with no tables must write nothing (%v)", n, op, f.calls)
		}
	}
}

// TestListWithNoTables: with none of lagotto's tables, `lagotto list` prints
// no watches and succeeds, as in a fresh account, with a note on stderr; it
// creates no table, and the last mile runs after it, in the account it
// resolved.
func TestListWithNoTables(t *testing.T) {
	w, f := noTablesWorld(t)
	stdout, stderr, err := execRoot(t, "list", "-o", "table")
	if err != nil {
		t.Fatalf("list with no tables: %v (exit status %d), want success", err, exitStatus(err))
	}
	if stdout != "No watches found.\n" {
		t.Errorf("stdout = %q, want no watches", stdout)
	}
	if stderr != "Note: "+noTablesNote+".\n" {
		t.Errorf("stderr = %q, want the one note", stderr)
	}
	if f.called("dynamodb:Query") == 0 {
		t.Error("list read no table; the fake's missing table was never hit")
	}
	assertNoTableWrites(t, f)
	if n := w.runCount(); n != 1 || w.opts.Account != "123456789012" {
		t.Errorf("last mile ran %d time(s) for account %q, want once for 123456789012", n, w.opts.Account)
	}
}

// TestHistoryWithNoTables: `lagotto history` likewise prints no history and
// succeeds.
func TestHistoryWithNoTables(t *testing.T) {
	w, f := noTablesWorld(t)
	stdout, stderr, err := execRoot(t, "history", "-o", "table")
	if err != nil {
		t.Fatalf("history with no tables: %v, want success", err)
	}
	if stdout != "No match history found.\n" {
		t.Errorf("stdout = %q, want no history", stdout)
	}
	if stderr != "Note: "+noTablesNote+".\n" {
		t.Errorf("stderr = %q, want the one note", stderr)
	}
	assertNoTableWrites(t, f)
	if n := w.runCount(); n != 1 {
		t.Errorf("last mile ran %d time(s), want 1", n)
	}
}

// TestWatchCommandsWithNoTables: a command given a watch or group id, with no
// tables, says the watch (or group) is not found, as for an unknown id, and
// why, and fails (exit status 1) without the raw ResourceNotFoundException; it
// writes nothing, and the last mile runs after it.
func TestWatchCommandsWithNoTables(t *testing.T) {
	const id = "w-1a2b3c4d"
	watchNotFound := "watch " + id + " not found: " + noTablesNote
	groupNotFound := `no watch or group "nightly" found (a watch id starts w-): ` + noTablesNote
	for _, tc := range []struct {
		name  string
		args  []string
		flags func(t *testing.T)
		want  string
	}{
		{"status", []string{"status", id}, nil, watchNotFound},
		{"status group", []string{"status", "nightly"}, nil, groupNotFound},
		{"extend", []string{"extend", id}, nil, watchNotFound},
		{"ack", []string{"ack", id}, nil, watchNotFound},
		{"cancel", []string{"cancel", id}, nil, watchNotFound},
		{"cancel group", []string{"cancel", "nightly"}, nil, groupNotFound},
		{"update", []string{"update", id}, func(t *testing.T) { setFlagsForTest(t, updateCmd, map[string]string{"project": "p"}) }, watchNotFound},
		{"history --watch-id", []string{"history"}, func(t *testing.T) { setFlagsForTest(t, historyCmd, map[string]string{"watch-id": id}) }, watchNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, f := noTablesWorld(t)
			if tc.flags != nil {
				tc.flags(t)
			}
			stdout, stderr, err := execRoot(t, tc.args...)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if exitStatus(err) != 1 {
				t.Errorf("exit status %d, want 1", exitStatus(err))
			}
			if strings.Contains(stderr, "ResourceNotFoundException") || stdout != "" {
				t.Errorf("stdout %q, stderr %q: want only the not-found error", stdout, stderr)
			}
			assertNoTableWrites(t, f)
			if n := w.runCount(); n != 1 {
				t.Errorf("last mile ran %d time(s) after the failed command, want 1", n)
			}
		})
	}
}

// TestNotifyGCWithNoTables: notify-gc does not read a missing watches table
// as no watches, which would remove every subscription; it fails, says why,
// and changes nothing.
func TestNotifyGCWithNoTables(t *testing.T) {
	f := &fakeAWS{tablesAbsent: true}
	installFakeAWS(t, f)
	cfg, err := awscfg.Load(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	store := watcher.NewStore(cfg, "lagotto-watches", "lagotto-match-history")
	var out bytes.Buffer
	err = notifyGC(context.Background(), &out, nil, activeWatchesOrNoTables(store), false, "")
	want := "list active watches (nothing was changed): " + noTablesNote +
		", so notify-gc cannot tell which subscriptions a watch still needs, and removes none"
	if err == nil || err.Error() != want {
		t.Errorf("err = %v, want %q", err, want)
	}
	if out.Len() != 0 {
		t.Errorf("printed %q", out.String())
	}
	assertNoTableWrites(t, f)
}

// TestMissingTableIsOnlyResourceNotFound: only DynamoDB's
// ResourceNotFoundException is a missing table; any other error stays as it
// was.
func TestMissingTableIsOnlyResourceNotFound(t *testing.T) {
	other := errors.New("throttled")
	if isMissingTable(other) || isMissingTable(nil) {
		t.Error("an error that is not ResourceNotFoundException read as a missing table")
	}
	if got := watchNotFoundWithoutTables(other, "w-1", "us-east-1"); !errors.Is(got, other) {
		t.Errorf("watchNotFoundWithoutTables changed %v to %v", other, got)
	}
}

// TestMissingTableReadHelpers: listMatchHistory reads a missing match-history
// table as no history, and activeWatchesOrNoTables passes a present watches
// table's answer through unchanged; neither writes anything.
func TestMissingTableReadHelpers(t *testing.T) {
	for _, absent := range []bool{true, false} {
		f := &fakeAWS{tablesAbsent: absent}
		installFakeAWS(t, f)
		cfg, err := awscfg.Load(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		store := watcher.NewStore(cfg, "lagotto-watches", "lagotto-match-history")
		rows, err := listMatchHistory(context.Background(), store, "w-1a2b3c4d")
		if err != nil || len(rows) != 0 {
			t.Errorf("tablesAbsent=%v: listMatchHistory = %v, %v; want no history and no error", absent, rows, err)
		}
		if !absent {
			active, err := activeWatchesOrNoTables(store)(context.Background())
			if err != nil || len(active) != 0 {
				t.Errorf("activeWatchesOrNoTables with tables = %v, %v; want the store's empty answer", active, err)
			}
		}
		if f.called("dynamodb:Query") == 0 {
			t.Errorf("tablesAbsent=%v: no Query reached the fake", absent)
		}
		assertNoTableWrites(t, f)
	}
}
