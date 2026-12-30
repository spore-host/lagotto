package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/spf13/cobra"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lastmile"
	"github.com/spore-host/libs/lifecycle"
	"github.com/spore-host/libs/tags"

	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
)

// The lazy CLI last mile (libs#78, part of leave-no-trace
// spore-host/spore-host#752). After a command, whether it succeeded or failed
// (lagotto#414), executeRoot (root.go) spends at most lastMileBudget
// checking, with the caller's own credentials, whether lagotto left something
// behind that no backstop will remove: a teardown whose holder died (a stale
// spore-host-lifecycle lease), lagotto's account-wide resources and the lagotto-teardown schedule groups
// once nothing needs them (the account-wide teardown, lagotto#340, #382), an
// empty spore-host-lifecycle table, and a lagotto item in a region with no
// poller (`watch --local`), which nothing will ever observe idle.
//
// It removes (reap, the default since lastMileReapEnabled was switched on,
// libs#79) or only reports, and never gets in the way of the command:
//
//   - In report mode (SPORE_LASTMILE=report) it changes nothing:
//     libs/lastmile runs in report mode, the lifecycle client it is given
//     refuses every DynamoDB write (readOnlyLifecycle), and its Deleter
//     refuses Delete (reportOnlyDeleter).
//   - In reap mode (the default; SPORE_LASTMILE=report or off turn it down)
//     both are replaced: the lifecycle client writes
//     (lastMileTable) and the Deleter is lagotto's own (lastMileDeleter).
//     lastmile.Run then closes the empty lifecycle tables; it tears no scope
//     down (NoTeardown: each region is its poller's, the global scope the
//     account-wide teardown's). The account-wide teardown removes what is
//     lagotto's and not needed. Neither claims a lease it cannot finish:
//     each first checks, changing nothing, that the caller may make every
//     write and delete (libs#79; idle.AccountWideConfig.FinishCheck).
//   - It writes nothing to stdout, and nothing at all unless --verbose, when
//     its lines go to stderr prefixed "debug: ". A read the caller is not
//     allowed (lagotto-cli-user grants none of its reads) is one such line,
//     never a warning.
//   - It cannot change the exit status: it returns nothing, recovers any
//     panic, and runs only after the command has returned and its error, if
//     any, has been printed. It runs after a failed command too (lagotto#414):
//     once lagotto has torn itself down in an account, the commands a user is
//     most likely to run fail, and their last mile is what removes the
//     account-wide resources the teardown left. It does not run after a
//     command the --account guard refused, one cobra stopped before it ran (a
//     bad flag or argument), or one a signal interrupted (executeRoot).
//   - It cannot hold the command past lastMileBudget (+ lastMileSlack): the
//     work runs in a goroutine the hook stops waiting for.
//   - It makes no STS call: the account is the one the command's own
//     GetCallerIdentity reported (awscfg.CallerAccount); a command that made
//     none skips it. And between checks (every 6 h per account) it makes no
//     AWS call at all: lastmile.Due reads the rate-limit state first. A
//     check the budget cut off resumes an hour later, not on the next
//     command (lastmile's back-off, Options.RetryAfter).
//
// Regions are every region enabled for the account (ec2:DescribeRegions,
// which lagotto-cli-user grants): the residue may be judged removable only
// when no lagotto item is left in any region lagotto can have used, and
// `lagotto footprint --all-regions` reads the same set. Listing only the
// regions where lagotto's tables or schedules exist would need those same
// per-region reads just to build the list. The cost, once per 6 h per
// account, is one DescribeRegions and about two DynamoDB reads per region
// (the lagotto item, a scan of the table), and the account-wide teardown's
// read of every region's item and one footprint of every region (each region
// read at once, and each of its reads); all of it inside the budget, and a
// region the budget cuts off is checked an hour later.

// lastMileSkip are the top-level commands after which the last mile does not
// run, and why.
var lastMileSkip = map[string]string{
	"completion":                    "shell completion must stay silent and fast",
	cobra.ShellCompRequestCmd:       "shell completion must stay silent and fast",
	cobra.ShellCompNoDescRequestCmd: "shell completion must stay silent and fast",
	"help":                          "help text needs no AWS",
	"version":                       "version needs no AWS",
	"footprint":                     "it is lagotto's own inventory",
	"teardown":                      "it is lagotto's own teardown",
	"doctor":                        "its report must hold only what its own checks read",
	"gen-docs":                      "it builds the command reference offline (make check-docs)",
}

// lastMileReapEnabled is the one switch that lets the last mile reap
// (libs#79). On: an unset SPORE_LASTMILE is reap (SPORE_LASTMILE=report or off
// turn it down), the last mile's lifecycle client writes and its Deleter
// deletes, and the account-wide teardown removes what nothing needs, each
// claiming only what it can finish. It was switched on after live proofs in a
// dev account (libs#79): no permission writes nothing, a clean removal, an
// exact Deny refused and suspended inside the budget, a resume at grace 0, a
// resume to completion, and a creator not blocked by a suspended teardown.
// Off, the last mile only reports, and SPORE_LASTMILE=reap reports too.
const lastMileReapEnabled = true

// Seams. Tests replace them; production uses the values here.
var (
	// lastMileReap is lastMileReapEnabled, for the tests of either setting.
	lastMileReap      = lastMileReapEnabled
	lastMileRun       = lastmile.Run
	lastMileBudget    = lastmile.DefaultBudget
	lastMileAccount   = awscfg.CallerAccount
	lastMileStatePath = lastmile.DefaultStatePath
	lastMileNow       = time.Now
	// lastMileRegions lists the regions enabled for the account.
	lastMileRegions = func(ctx context.Context, cfg aws.Config, account string) ([]string, error) {
		return newAWSSource(cfg, account).EnabledRegions(ctx)
	}
	// lastMileLifecycleAPI is the DynamoDB client of region's lifecycle table.
	lastMileLifecycleAPI = func(cfg aws.Config, region string) (lifecycle.API, error) {
		c := cfg.Copy()
		c.Region = region
		return dynamodb.NewFromConfig(c), nil
	}
	// lastMilePollerExists reports whether lagotto's poller runs in region.
	lastMilePollerExists = func(ctx context.Context, cfg aws.Config, account, region string) (bool, error) {
		it, _, err := newAWSSource(cfg, account).Region(region).Poller(ctx)
		return it != nil, err
	}
	// lastMileDeleters are the deleters of reap mode's Deleter.
	lastMileDeleters = func(cfg aws.Config, account string) inventory.Deleters { return newTeardownDeleters(cfg, account) }
)

// lastMileInFlight counts the last mile's runs still going, the one the hook
// stopped waiting for included: the process exits under it, but a test waits
// it out before its seams change under it.
var lastMileInFlight sync.WaitGroup

// lastMileSlack is how much longer than its budget the hook waits before it
// stops waiting.
const lastMileSlack = 250 * time.Millisecond

// lastMileReserve is the fraction of the budget kept back from lastmile.Run
// for what runs after it (10 s of the default 30 s, as 1/lastMileReserve):
// the poller check, and in report mode the account-wide teardown. In reap
// mode the account-wide teardown runs alongside lastmile.Run, to the end of
// the budget (lagotto#393).
const lastMileReserve = 3

// lastMileLeaseReserve is the end of the budget the account-wide teardown's
// deletes leave to its lease's end (Release or Suspend), and the most each
// lease end may take, its retries included (AccountWideConfig.LeaseEnd), so
// that a run its deadline cuts off gives the global lease back before the
// hook stops waiting for it (lastMileSlack after the deadline), and the
// process exits.
const lastMileLeaseReserve = 2 * time.Second

// errLastMileReportOnly is what the last mile's lifecycle client and Deleter
// return for any write in report mode: they write and delete nothing.
var errLastMileReportOnly = errors.New("lagotto's last mile is report-only: it writes and deletes nothing")

// lastMileCommandName is the top-level command cmd belongs to ("completion"
// for `completion bash`).
func lastMileCommandName(cmd *cobra.Command) string {
	for cmd.HasParent() && cmd.Parent().HasParent() {
		cmd = cmd.Parent()
	}
	return cmd.Name()
}

// runLastMile runs the last mile after cmd, unless cmd is one it skips or
// SPORE_LASTMILE=off, and waits for it at most lastMileBudget+lastMileSlack.
func runLastMile(cmd *cobra.Command) {
	defer func() { _ = recover() }() // nothing here may fail the command
	if _, skip := lastMileSkip[lastMileCommandName(cmd)]; skip {
		return
	}
	mode, asked := lastMileMode()
	if mode == lastmile.ModeOff {
		return
	}
	log := &lastMileLog{}
	if verbose {
		log.w = cmd.ErrOrStderr()
	}
	defer log.close()

	budget := lastMileBudget
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	done := make(chan struct{})
	var removed []string // written by the run, read only after done
	lastMileInFlight.Add(1)
	go func() {
		defer lastMileInFlight.Done()
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				log.printf("lastmile: internal error (recovered): %v", p)
			}
		}()
		if asked != mode {
			log.printf("lastmile: %s=%s asked for %s mode, but reap is not switched on in this release; reporting", lastmile.EnvVar, asked, asked)
		}
		removed = lastMile(ctx, mode, log.printf)
	}()
	timer := time.NewTimer(budget + lastMileSlack)
	defer timer.Stop()
	select {
	case <-done:
		// libs#110: whatever the verbosity, one line when the last mile
		// removed something, so the account's change is never silent.
		// Only once the run is done: one the hook stopped waiting for
		// says nothing, rather than write after the command moved on.
		if n := lastmile.NoticeLine(tags.ToolLagotto, idle.DefaultGrace, removed); n != "" {
			_, _ = fmt.Fprintln(cmd.ErrOrStderr(), n)
		}
	case <-timer.C:
		log.printf("lastmile: not finished within its %s budget; not waiting for it", budget)
	}
}

// lastMileMode is the mode the last mile runs in, and the one SPORE_LASTMILE
// asked for. With reap switched on (lastMileReap) an unset SPORE_LASTMILE is
// reap, and report or off turn it down; off, reap is reported only. An
// unknown value is report either way: a typo never reaps.
func lastMileMode() (mode, asked lastmile.Mode) {
	if lastMileReap {
		m := lastmile.ModeFromEnvDefault(lastmile.ModeReap)
		return m, m
	}
	asked = lastmile.ModeFromEnv()
	if asked == lastmile.ModeReap {
		return lastmile.ModeReport, asked
	}
	return asked, asked
}

// lastMile is the work: build the options and run lastmile.Run. It returns
// the names of what it removed, for the notice (libs#110): what
// lastmile.Run removed and what the account-wide teardown deleted. Report
// mode removes nothing.
func lastMile(ctx context.Context, mode lastmile.Mode, logf func(string, ...any)) []string {
	account := lastMileAccount()
	if account == "" {
		logf("lastmile: skipped: this command resolved no AWS account, and the last mile makes no STS call of its own")
		return nil
	}
	statePath, err := lastMileStatePath()
	if err != nil {
		logf("lastmile: skipped: %v", err)
		return nil
	}
	if due, why := lastMileDue(account, mode, statePath); !due {
		logf("lastmile: skipped: %s", why)
		return nil
	}
	cfg, err := awscfg.Load(ctx, "")
	if err != nil {
		logf("lastmile: skipped: load AWS config: %v", err)
		return nil
	}
	if err := refuseUnknownPartition(cfg.Region); err != nil {
		logf("lastmile: skipped: %v", err)
		return nil
	}
	control, err := lastMileControlRegion(cfg.Region)
	if err != nil {
		// Outside aws and aws-us-gov there is no global scope to
		// read (lagotto#347): the regional checks still run, and the global
		// scope's, and the account-wide teardown, are skipped.
		logf("lastmile: the global scope is skipped: %v", err)
		control = ""
	}
	if cfg.Region == "" {
		cfg.Region = control
	}
	regions, err := lastMileRegions(ctx, cfg, account)
	if err != nil {
		logf("lastmile: skipped: list the account's regions: %v", err)
		return nil
	}
	reap := mode == lastmile.ModeReap
	lc, seen, err := newLastMileLifecycle(cfg, control, reap)
	if err != nil {
		logf("lastmile: skipped: %v", err)
		return nil
	}
	live := &lastMileFootprint{load: func(ctx context.Context) (inventory.Facts, error) {
		return gatherFootprint(ctx, cfg, account, inventory.Scope{AllRegions: true})
	}}
	o := lastMileOptions(account, regions, lc, live)
	if reap {
		o.Deleter = lastMileDeleter{live: live, deleters: lastMileDeleters(cfg, account)}
	}
	o.Mode, o.StatePath, o.Logf, o.Now = mode, statePath, logf, lastMileNow
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline)
		o.Budget = left - left/lastMileReserve
		if o.Budget <= 0 {
			logf("lastmile: skipped: no budget left")
			return nil
		}
	}
	if !reap {
		res := lastMileRun(ctx, o)
		logf("%s", res.Summary())
		if res.Ran {
			lastMilePollerless(ctx, cfg, account, seen.list(), logf)
			lastMileAccountWide(ctx, reap, cfg, account, regions, lc, live, logf)
		}
		return nil
	}
	// Reap: the account-wide teardown runs alongside lastmile.Run, not after
	// it (lagotto#393). After it, it had what lastmile.Run's sweep of every
	// region left of the budget (about 20 s of 30 with the 17 default
	// regions, live), under what a claim of the global lease needs, so it
	// could never claim. Neither waits for the other: lastmile.Run tears no
	// lagotto scope down (NoTeardown) and reads no footprint, and the
	// account-wide teardown, which has its own lifecycle client, already
	// runs safely alongside another CLI's last mile; each table close
	// re-checks under its sentinel. lastmile.Run still records the rate
	// limit and the back-off for both, as it did before. Report mode keeps
	// the order: its lifecycle client is shared, and stops at the first
	// AccessDenied (readOnlyLifecycle), so lagotto-cli-user is refused once.
	//
	// One overlap the order ruled out, and benign (lagotto#393 review):
	// lastmile.Run may close a table it finds empty just as the account-wide
	// teardown starts the global scope's grace in it, whose idle record is
	// then the table's first item. If the close's sentinel is first, the
	// idle write is refused (lifecycle.ErrTableClosing: "the control region's
	// lifecycle table is closing") and the grace starts on a later run; if
	// the idle record is first, the close finds it and keeps the table.
	// Either way nothing in use is removed; only the grace's start can wait
	// a run.
	var sweep sync.WaitGroup
	var run lastmile.Result // written by the sweep, read after sweep.Wait
	sweep.Add(1)
	defer sweep.Wait() // even if the account-wide teardown panics
	go func() {
		defer sweep.Done()
		defer func() {
			if p := recover(); p != nil {
				logf("lastmile: internal error (recovered): %v", p)
			}
		}()
		res := lastMileRun(ctx, o)
		run = res
		logf("%s", res.Summary())
		if res.Ran {
			lastMilePollerless(ctx, cfg, account, seen.list(), logf)
		}
	}()
	aw := lastMileAccountWide(ctx, reap, cfg, account, regions, lc, live, logf)
	sweep.Wait()
	return append(run.Removed(), accountWideRemoved(aw)...)
}

// accountWideRemoved names what an account-wide run deleted, for the notice.
func accountWideRemoved(r idle.AccountWideResult) []string {
	if r.Result == nil {
		return nil
	}
	var names []string
	for _, a := range r.Result.Actions {
		if a.Outcome != fp.OutcomeDeleted {
			continue
		}
		if a.Name != "" {
			names = append(names, a.Name)
		} else {
			names = append(names, a.ARN)
		}
	}
	return names
}

// lastMileDue reports, from the state file alone, whether lastmile.Run has
// anything to check for lagotto in account, and why not: a run that is not
// due costs no AWS call (not even the DescribeRegions Regions needs). With no
// Regions, lastmile.Due reads the global scope, which every run checks last,
// and it backs off for an hour after a run its budget cut off.
func lastMileDue(account string, mode lastmile.Mode, statePath string) (bool, string) {
	return lastmile.Due(lastmile.Options{Tool: tags.ToolLagotto, Account: account, Mode: mode, StatePath: statePath, Now: lastMileNow})
}

// lastMileOptions are the lastmile.Options for lagotto in account: everything
// but the mode, state path, logger, clock and budget. The Deleter is report
// mode's (reportOnlyDeleter); reap mode replaces it (lastMile).
//
// No scope is lastmile's to tear down (NoTeardown, every region and the
// global scope): each region is its poller's, which resumes a teardown of it
// whose holder died, and the global scope is the account-wide teardown's
// (lastMileAccountWide, lagotto#340), which runs after lastmile.Run (alongside
// it in reap mode) and checks every region's poller, jobs and lifecycle item
// before it deletes anything.
// So lastmile only reports a stale lease, and its idle check is off anyway.
//
// No residue is listed: lagotto's account-wide resources (the Scheduler
// invoke role among them) and each region's lagotto-teardown schedule group,
// which the poller's self-removal jobs run from and so the poller cannot
// remove, are the account-wide teardown's (lagotto#382). The
// spore-host-lifecycle tables lagotto leaves, including the one a `watch
// --local` makes in a region without a poller, are not listed either: they
// are the suite's (managed-by=spore-host), so lagotto's delete guard refuses
// them, and lastmile already reports (and in reap mode closes) each empty
// one in every region of Regions with CloseTableIfEmpty, which re-checks
// every tool's items under its sentinel. While the poller-less region's
// lagotto item remains, lastMilePollerless says so.
//
// FullVisibility is false: the CLI cannot see every user's watches, so it
// never judges lagotto idle; the poller in each region does.
func lastMileOptions(account string, regions []string, lc *lifecycle.Client, live *lastMileFootprint) lastmile.Options {
	return lastmile.Options{
		Tool:           tags.ToolLagotto,
		Account:        account,
		Regions:        regions,
		Lifecycle:      lc,
		Footprint:      live.get,
		Deleter:        reportOnlyDeleter{live: live},
		Patterns:       inventory.Patterns(footprintOptions()),
		NoTeardown:     append(append([]string(nil), regions...), lifecycle.ScopeGlobal),
		FullVisibility: false,
	}
}

// lastMileControlRegion is the region holding the global scope's lifecycle
// items, so every invocation reads the same one whatever --region says: the
// account-wide teardown's (idle.ControlRegion), whose global lease lives
// there (lagotto#340): us-east-1, or us-gov-west-1 in aws-us-gov. Outside aws
// and aws-us-gov there is none (lagotto#347).
func lastMileControlRegion(region string) (string, error) { return idle.ControlRegion(region) }

// lastMileFootprint is lagotto's footprint of every region, read at most once
// per run: lastmile's Footprint, the Deleter's re-checks and the account-wide
// teardown's first read share it.
//
// A mutex, not a sync.Once: the IAM inventory's call graph (internal/
// iamcoverage) merges every function passed to sync.Once.Do, so a Once here
// would charge the footprint's reads to every command that uses one.
type lastMileFootprint struct {
	load  func(ctx context.Context) (inventory.Facts, error)
	mu    sync.Mutex
	done  bool
	facts inventory.Facts
	rep   *fp.Report
	err   error
}

func (l *lastMileFootprint) read(ctx context.Context) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return
	}
	l.done = true
	if l.facts, l.err = l.load(ctx); l.err != nil {
		l.err = fmt.Errorf("footprint: %w", l.err)
		return
	}
	l.rep = inventory.Classify(l.facts, footprintOptions(), footprintNow())
}

func (l *lastMileFootprint) get(ctx context.Context) (*fp.Report, error) {
	l.read(ctx)
	return l.rep, l.err
}

// facts is the footprint's facts, for the account-wide teardown.
func (l *lastMileFootprint) factsOf(ctx context.Context) (inventory.Facts, error) {
	l.read(ctx)
	return l.facts, l.err
}

// reportOnlyDeleter re-checks a planned resource against the live footprint
// as lagotto's own Deleter does (inventory.Recheck: gone is not-found, in use
// is refused), and refuses every Delete. It holds none of lagotto's deleters.
type reportOnlyDeleter struct {
	live *lastMileFootprint
}

func (d reportOnlyDeleter) Describe(ctx context.Context, r fp.Resource) (fp.Resource, error) {
	rep, err := d.live.get(ctx)
	if err != nil {
		return fp.Resource{}, err
	}
	return inventory.Recheck(rep, r)
}

func (reportOnlyDeleter) Delete(context.Context, fp.Resource) error { return errLastMileReportOnly }

// lastMileDeleter is reap mode's Deleter: lagotto's own
// (inventory.NewDeleter), re-checking against the live footprint, with its
// probes (a footprint.Prober, so lastmile claims only what it may delete).
// lastmile.Run deletes nothing of lagotto's with it today (NoTeardown covers
// every scope), but it is the real one: a scope lagotto lets lastmile tear
// down deletes through it.
type lastMileDeleter struct {
	live     *lastMileFootprint
	deleters inventory.Deleters
}

func (d lastMileDeleter) byType(ctx context.Context) (fp.ByType, error) {
	rep, err := d.live.get(ctx)
	if err != nil {
		return nil, err
	}
	return inventory.NewDeleter(rep, d.deleters), nil
}

func (d lastMileDeleter) Describe(ctx context.Context, r fp.Resource) (fp.Resource, error) {
	b, err := d.byType(ctx)
	if err != nil {
		return fp.Resource{}, err
	}
	return b.Describe(ctx, r)
}

func (d lastMileDeleter) Delete(ctx context.Context, r fp.Resource) error {
	b, err := d.byType(ctx)
	if err != nil {
		return err
	}
	return b.Delete(ctx, r)
}

func (d lastMileDeleter) CanDelete(ctx context.Context, r fp.Resource) error {
	b, err := d.byType(ctx)
	if err != nil {
		return err
	}
	return b.CanDelete(ctx, r)
}

// newLastMileLifecycle is the last mile's lifecycle client: each region's
// lifecycle table through lastMileLifecycleAPI, with the global scope in
// control; reads only (readOnlyLifecycle), or with reap reads and writes
// (lastMileTable). seen collects the regions where it read a lagotto item.
func newLastMileLifecycle(cfg aws.Config, control string, reap bool) (*lifecycle.Client, *lagottoItemRegions, error) {
	seen := &lagottoItemRegions{}
	owner := "lagotto last mile (report)"
	if reap {
		owner = runOwner(lastMileOwner)
	}
	c, err := lifecycle.New(lifecycle.Options{
		DynamoDB: func(region string) (lifecycle.API, error) {
			a, err := lastMileLifecycleAPI(cfg, region)
			if err != nil {
				return nil, err
			}
			t := lastMileTable{API: a, region: region, seen: seen}
			if reap {
				return t, nil
			}
			return readOnlyLifecycle{t}, nil
		},
		ControlRegion: control,
		Owner:         owner,
		Now:           lastMileNow,
	})
	return c, seen, err
}

// lastMileTable is the last mile's view of one region's lifecycle table:
// reads and writes pass through. It records each region whose lagotto item a
// GetItem returned, and once IAM has refused one read it refuses the rest
// itself: a caller without the grant (lagotto-cli-user) costs one denied
// request per run, not one per region. Reap mode's client uses it as it is.
type lastMileTable struct {
	lifecycle.API
	region string
	seen   *lagottoItemRegions
}

// readOnlyLifecycle is lastMileTable with every write refused, so the last
// mile in report mode changes nothing even if lastmile tried.
type readOnlyLifecycle struct{ lastMileTable }

func (r lastMileTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if err := r.seen.deniedErr(); err != nil {
		return nil, err
	}
	out, err := r.API.GetItem(ctx, in, opts...)
	r.seen.noteDenied(err)
	if err == nil && out != nil && len(out.Item) > 0 && in != nil {
		want := lifecycle.ItemKey(tags.ToolLagotto, r.region)
		for _, v := range in.Key {
			if s, ok := v.(*types.AttributeValueMemberS); ok && s.Value == want {
				r.seen.add(r.region)
			}
		}
	}
	return out, err
}

func (r lastMileTable) Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	if err := r.seen.deniedErr(); err != nil {
		return nil, err
	}
	out, err := r.API.Scan(ctx, in, opts...)
	r.seen.noteDenied(err)
	return out, err
}

func (r lastMileTable) DescribeTable(ctx context.Context, in *dynamodb.DescribeTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	if err := r.seen.deniedErr(); err != nil {
		return nil, err
	}
	out, err := r.API.DescribeTable(ctx, in, opts...)
	r.seen.noteDenied(err)
	return out, err
}

func (readOnlyLifecycle) PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return nil, errLastMileReportOnly
}

func (readOnlyLifecycle) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return nil, errLastMileReportOnly
}

func (readOnlyLifecycle) DeleteItem(context.Context, *dynamodb.DeleteItemInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	return nil, errLastMileReportOnly
}

func (readOnlyLifecycle) TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	return nil, errLastMileReportOnly
}

func (readOnlyLifecycle) CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	return nil, errLastMileReportOnly
}

func (readOnlyLifecycle) DeleteTable(context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	return nil, errLastMileReportOnly
}

// lastMileNotAsked starts the error of a read the latch answered itself.
const lastMileNotAsked = "not asked: an earlier read of the"

// lagottoItemRegions is what the last mile's lifecycle reads saw: the regions
// holding a lagotto item, in the order first seen, and the first refusal by
// IAM.
type lagottoItemRegions struct {
	mu      sync.Mutex
	regions []string
	denied  error
}

func (s *lagottoItemRegions) noteDenied(err error) {
	if err == nil || !lastMileNotPermitted(err.Error()) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denied == nil {
		s.denied = err
	}
}

func (s *lagottoItemRegions) deniedErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denied == nil {
		return nil
	}
	return fmt.Errorf("%s %s table was refused (%w)", lastMileNotAsked, lifecycle.TableName, s.denied)
}

func (s *lagottoItemRegions) add(region string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.regions {
		if r == region {
			return
		}
	}
	s.regions = append(s.regions, region)
}

func (s *lagottoItemRegions) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.regions...)
}

// lastMilePollerless reports each of regions (where a lagotto lifecycle item
// is) that has no poller: nothing will ever observe lagotto idle there, so
// the item stays, and with it the account-wide resources and the region's
// lifecycle table (`watch --local` in a poller-less region), until the
// account-wide teardown finds it dead (nothing in use there) or `lagotto
// teardown --plan` removes it.
func lastMilePollerless(ctx context.Context, cfg aws.Config, account string, regions []string, logf func(string, ...any)) {
	for _, region := range regions {
		key := lifecycle.ItemKey(tags.ToolLagotto, region)
		ok, err := lastMilePollerExists(ctx, cfg, account, region)
		switch {
		case err != nil:
			logf("lastmile: %s: could not tell whether lagotto's poller runs in %s: %v", key, region, err)
		case !ok:
			logf("lastmile: %s: no lagotto poller in %s (a 'watch --local' region), so nothing will tear lagotto down there; "+
				"the item keeps lagotto's account-wide resources and the %s table until it is dead (nothing in use there) or 'lagotto teardown --plan'",
				key, region, lifecycle.TableName)
		}
	}
}

// lastMileLog writes the last mile's lines to w (stderr under --verbose, else
// nowhere), each prefixed "debug: ". After close it drops them, so a run the
// hook stopped waiting for cannot write once the command has moved on.
type lastMileLog struct {
	mu     sync.Mutex
	w      io.Writer
	closed bool
}

func (l *lastMileLog) printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w == nil || l.closed {
		return
	}
	msg := strings.TrimRight(fmt.Sprintf(format, args...), "\n")
	if strings.Contains(msg, lastMileNotAsked) {
		return // the first refusal was logged; the rest repeat it
	}
	if lastMileNotPermitted(msg) {
		// What lagotto-cli-user does not grant is expected: a debug note,
		// not a warning.
		msg = strings.Replace(msg, "lastmile: warning: ", "lastmile: not permitted, skipped: ", 1)
	}
	_, _ = fmt.Fprintf(l.w, "debug: %s\n", msg)
}

func (l *lastMileLog) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
}

// lastMileNotPermitted reports whether a line is about a read IAM refused.
func lastMileNotPermitted(msg string) bool {
	for _, s := range []string{"AccessDenied", "UnauthorizedOperation", "not authorized to perform"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}
