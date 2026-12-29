package cmd

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/lifecycle"

	"github.com/spore-host/lagotto/pkg/idle"
	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
	"github.com/spore-host/lagotto/pkg/schedgroup"
)

// The CLI is the single actor that removes lagotto's account-wide resources
// (lagotto#340): the poller role, the Scheduler invoke role,
// lagotto-instance-role and its profile, the profiles setup made for
// authorized roles, and lagotto-cli-user once nothing is attached to it; and
// with them each region's empty lagotto-teardown schedule group, which a
// poller's one-shot jobs run from (lagotto#382). Each poller removes only its
// own region. Three paths run the one teardown, idle.TearDownAccountWide,
// under the global lease:
//
//   - the lazy last mile after a command, with the global grace period,
//     claiming nothing it cannot finish (FinishCheck, libs#79), or only
//     reporting under SPORE_LASTMILE=report;
//   - `lagotto teardown --plan --mode reap`, for the plan's account-wide
//     steps, with no grace (lagotto#346);
//   - `lagotto teardown --iam-roles`, with no grace (lagotto#346).

// Seams. Tests replace them; production uses the values here.
var (
	// accountWideSource reads lagotto's footprint for the account-wide
	// teardown, and before each delete every region's poller and jobs.
	accountWideSource = func(cfg aws.Config, account string) inventory.Source {
		return newAWSSource(cfg, account)
	}
	// teardownAccountWide is `teardown --iam-roles`' account-wide teardown.
	teardownAccountWide = runAccountWide
	// teardownAccountWideCheck is its check before anything is deleted.
	teardownAccountWideCheck = checkAccountWide
	// teardownAccountWideUnfenced is its path where there is no global
	// scope (outside aws and aws-us-gov: aws-cn, the ISO partitions and the
	// European Sovereign Cloud).
	teardownAccountWideUnfenced = runAccountWideUnfenced
)

// The lease owners the CLI's account-wide teardown writes, each made unique
// to its run (runOwner), so a run recognises only its own lease.
const (
	lastMileOwner = "lagotto last mile"
	teardownOwner = "lagotto teardown"
)

// runOwner is base made unique to this run: a lease another CLI wrote, on
// this machine or any other, never passes for this run's own.
func runOwner(base string) string { return idle.RunOwner(base) }

// runAccountWide is an explicit `lagotto teardown`'s account-wide teardown:
// reap mode, no grace, limited to only when set. Its rows go to logf.
func runAccountWide(ctx context.Context, cfg aws.Config, account string, only map[string]bool, logf func(string, ...any)) idle.AccountWideResult {
	owner := runOwner(teardownOwner)
	c, err := newLifecycleClient(cfg, owner)
	if err != nil {
		return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "no lifecycle client", Err: err}
	}
	return idle.TearDownAccountWide(ctx, idle.AccountWideConfig{
		AccountID: account, Owner: owner, Reap: true, Only: only,
		Options: footprintOptions(), Now: footprintNow, Logf: logf,
	}, idle.AccountWideDeps{Lifecycle: c, Source: accountWideSource(cfg, account), Deleters: newTeardownDeleters(cfg, account)})
}

// runAccountWideUnfenced removes the account-wide resources where there is
// no global scope, so no global lease (outside aws and aws-us-gov,
// lagotto#347): from a footprint of every region, what is lagotto's and not
// in use (the footprint's classes, as the account-wide teardown plans them),
// under the local stand-in lease, which fences nothing. `teardown
// --iam-roles` runs it only once no poller is left in any region.
func runAccountWideUnfenced(ctx context.Context, cfg aws.Config, account string, only map[string]bool, logf func(string, ...any)) idle.AccountWideResult {
	facts, err := gatherFootprint(ctx, cfg, account, inventory.Scope{AllRegions: true})
	if err != nil {
		return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "could not read the footprint", Err: err}
	}
	// The invoke role is what the one-shot jobs run as: none may be left
	// pending, in any region (as the fenced path checks before each delete).
	var blockers []string
	unread := !facts.AllRegions || facts.AccountIncomplete
	for _, r := range facts.Regions {
		if r.ActivityUnknown {
			unread = true
			blockers = append(blockers, inventory.WithReadErrors(r.Region+": could not be read in full", facts.RegionReadErrors(r.Region)))
		} else if r.Active() {
			// As the fenced path: in use (a watch --local region's active
			// watches, a scheduled launch).
			blockers = append(blockers, r.Region+": in use ("+strings.Join(r.ActiveReasons(), "; ")+")")
		}
		if r.Function != nil {
			blockers = append(blockers, r.Region+": a poller is deployed")
		}
		for _, sch := range r.Schedules {
			if sch.Group == runtimeiam.TeardownScheduleGroup {
				blockers = append(blockers, r.Region+": one-shot job "+sch.Name+" is pending")
			}
		}
	}
	switch {
	case unread:
		return idle.AccountWideResult{Outcome: idle.AccountWideBlocked, Why: "the account-wide resources are still needed",
			Blockers: append(blockers, inventory.WithReadErrors("the footprint could not be read in full", facts.AccountReadErrors())), ReadFailed: true}
	case len(blockers) > 0:
		return idle.AccountWideResult{Outcome: idle.AccountWideBlocked, Why: "the account-wide resources are still needed", Blockers: blockers}
	}
	live := inventory.Classify(facts, footprintOptions(), footprintNow())
	scoped := *live
	var kept []inventory.Kept
	scoped.Resources, kept = idle.AccountWideResources(facts, footprintOptions(), footprintNow(), only)
	if len(scoped.Resources) == 0 {
		return idle.AccountWideResult{Outcome: idle.AccountWideNothing, Why: "nothing account-wide is left", Kept: kept}
	}
	plan, deps, err := inventory.PlanTeardown(&scoped, live, footprintOptions())
	if err != nil {
		return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "could not plan", Err: err, Kept: kept}
	}
	kept = append(kept, deps...)
	lease, err := unfencedLease(ctx)
	if err != nil {
		return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "no stand-in lease", Err: err, Kept: kept}
	}
	res, err := fp.Execute(ctx, plan, fp.ModeReap, inventory.NewDeleter(live, newTeardownDeleters(cfg, account)), lease)
	out := idle.AccountWideResult{Outcome: idle.AccountWideRemoved, Why: "removed without a global lease", Plan: plan, Result: res, Err: err, Kept: kept}
	if err != nil || idle.Incomplete(res) {
		// Anything of lagotto's left (failed, refused, skipped) is not done.
		out.Outcome, out.Why = idle.AccountWideFailed, "a delete did not complete"
	}
	logf("account-wide REAP outcome=%s why=%q (no global lease)", out.Outcome, out.Why)
	return out
}

// checkAccountWide is the account-wide teardown in report mode, with no
// grace, run by `teardown --iam-roles` before it deletes anything: region's
// own lifecycle item and regional resources, which that teardown removes
// first, do not count. It writes nothing.
func checkAccountWide(ctx context.Context, cfg aws.Config, account, region string) idle.AccountWideResult {
	c, err := newLifecycleClient(cfg, runOwner(teardownOwner))
	if err != nil {
		return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "no lifecycle client", Err: err}
	}
	return idle.TearDownAccountWide(ctx, idle.AccountWideConfig{
		AccountID: account, Excluding: region, Options: footprintOptions(), Now: footprintNow,
	}, idle.AccountWideDeps{Lifecycle: c, Source: accountWideSource(cfg, account), Deleters: newTeardownDeleters(cfg, account)})
}

// lastMileAccountWide is the last mile's account-wide teardown, in what the
// budget has left (ctx's deadline): after lastmile.Run in report mode, and
// alongside it in reap mode (lagotto#393). Its first footprint read is the
// last mile's (live), which it is the first to read (lastmile.Run reads it
// only to plan a teardown of a scope, and tears none down: NoTeardown), so
// FinishCheck times a real read. In report mode it reads through the last
// mile's read-only lifecycle client, and writes nothing. Its report
// is a forecast (lagotto#344): a region whose poller will remove it does not
// block it, so it shows the plan reap mode makes once those pollers have
// run (outcome would-remove-after-pollers, and which regions they are).
//
// With reap (lastMileReapEnabled and the mode) it removes them, with a
// lifecycle client of its own (its owner unique to the run) and lagotto's
// deleters, claiming nothing it cannot finish (FinishCheck, libs#79), and it
// stops its deletes lastMileLeaseReserve before the deadline, and bounds each
// lease end, its retries included, to that reserve (LeaseEnd), so that a run
// the deadline cuts off still gives the global lease back before the hook
// stops waiting.
func lastMileAccountWide(ctx context.Context, reap bool, cfg aws.Config, account string, regions []string,
	lc *lifecycle.Client, live *lastMileFootprint, logf func(string, ...any)) idle.AccountWideResult {
	acfg := idle.AccountWideConfig{AccountID: account, Grace: idle.DefaultGrace, Options: footprintOptions(), Now: lastMileNow,
		Forecast: true, Logf: func(f string, a ...any) { logf("lastmile: "+f, a...) }}
	deps := idle.AccountWideDeps{Lifecycle: lc, Regions: regions, Gather: live.factsOf}
	if reap {
		owner := runOwner(lastMileOwner)
		c, err := newLifecycleClient(cfg, owner)
		if err != nil {
			logf("lastmile: account-wide skipped: %v", err)
			return idle.AccountWideResult{Outcome: idle.AccountWideFailed, Why: "no lifecycle client", Err: err}
		}
		// Each lease end, its retries included, gets at most the reserve:
		// it starts no later than the reserve before the deadline, and so
		// ends before the hook stops waiting (lastMileSlack after it).
		acfg.Reap, acfg.Owner, acfg.FinishCheck, acfg.LeaseEnd = true, owner, true, lastMileLeaseReserve
		deps = idle.AccountWideDeps{Lifecycle: c, Regions: regions, Gather: live.factsOf,
			Source: accountWideSource(cfg, account), Deleters: lastMileDeleters(cfg, account)}
		if deadline, ok := ctx.Deadline(); ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline.Add(-lastMileLeaseReserve))
			defer cancel()
		}
	}
	return idle.TearDownAccountWide(ctx, acfg, deps)
}

// accountWideError is the error of an explicit teardown's account-wide run
// that did not remove what it was asked to, or nil.
func accountWideError(r idle.AccountWideResult) error {
	switch r.Outcome {
	case idle.AccountWideRemoved, idle.AccountWideNothing:
		return nil
	}
	return fmt.Errorf("the account-wide resources were not removed (%s): %s", r.Outcome, accountWideWhy(r))
}

// accountWideWhy says why a run decided what it did.
func accountWideWhy(r idle.AccountWideResult) string {
	why := r.Why
	if len(r.Blockers) > 0 {
		why += ": " + strings.Join(r.Blockers, "; ")
	}
	if r.Err != nil {
		why += ": " + r.Err.Error()
	}
	return why
}

// resourceKind is how a teardown line names a resource type.
func resourceKind(typ string) string {
	switch typ {
	case inventory.TypeRole:
		return "IAM role"
	case inventory.TypeInstanceProfile:
		return "instance profile"
	case inventory.TypePolicy:
		return "IAM policy"
	case inventory.TypeScheduleGroup:
		return "schedule group"
	}
	return strings.TrimPrefix(typ, "AWS::")
}

// where is " in <region>" for a regional resource (a lagotto-teardown
// group), and "" for an account-wide one.
func where(region string) string {
	if region == "" || region == inventory.Global {
		return ""
	}
	return " in " + region
}

// actionRegion is the region of the i-th action of plan's result: its plan
// step's (footprint.Execute records the actions in the plan's order), or
// else the region its ARN names ("" for IAM's).
func actionRegion(plan *fp.Plan, i int, a fp.Action) string {
	if plan != nil && i < len(plan.Steps) && plan.Steps[i].Resource.ARN == a.ARN {
		return plan.Steps[i].Resource.Region
	}
	if parts := strings.SplitN(a.ARN, ":", 5); len(parts) == 5 && parts[0] == "arn" {
		return parts[3]
	}
	return ""
}

// writeAccountWide prints what an explicit teardown's account-wide run did,
// one line per resource (a lagotto-teardown group with its region), and what
// it kept, with why (lagotto-cli-user while something is attached to it,
// what is not lagotto's to delete).
func writeAccountWide(out io.Writer, r idle.AccountWideResult) {
	said := map[string]bool{}
	defer func() {
		for _, k := range r.Kept {
			if !said[k.Resource.ARN] {
				said[k.Resource.ARN] = true
				_, _ = fmt.Fprintf(out, "Kept %s %s%s (%s)\n", resourceKind(k.Resource.Type), k.Resource.Name, where(k.Resource.Region), k.Reason)
			}
		}
	}()
	if r.Result == nil {
		return
	}
	for i, a := range r.Result.Actions {
		said[a.ARN] = true
		name := a.Name + where(actionRegion(r.Plan, i, a))
		switch a.Outcome {
		case fp.OutcomeDeleted:
			_, _ = fmt.Fprintf(out, "Deleted %s %s\n", resourceKind(a.Type), name)
		case fp.OutcomeGone:
			_, _ = fmt.Fprintf(out, "Already absent: %s %s\n", resourceKind(a.Type), name)
		default:
			line := fmt.Sprintf("Not deleted: %s %s (%s", resourceKind(a.Type), name, a.Outcome)
			if a.Reason != "" {
				line += ": " + a.Reason
			}
			if a.Err != nil {
				line += ": " + a.Err.Error()
			}
			_, _ = fmt.Fprintln(out, line+")")
		}
	}
}

// Seams for waitDeletedGroups. Tests replace them.
var (
	// newScheduleGroupAPI reads schedule groups in region.
	newScheduleGroupAPI = func(cfg aws.Config, region string) schedgroup.GroupAPI {
		return scheduler.NewFromConfig(cfg, func(o *scheduler.Options) { o.Region = region })
	}
	// scheduleGroupMaxWait bounds the wait for each group.
	scheduleGroupMaxWait = schedgroup.GoneMaxWait
	// scheduleGroupSleep is the pause between its reads (nil: a timer).
	scheduleGroupSleep func(context.Context, time.Duration) error
)

// waitDeletedGroups waits out the DELETING state of each schedule group r
// deleted (each region's lagotto-teardown group, lagotto#382): EventBridge
// Scheduler removes a deleted group only after a while, and until then `lagotto
// footprint` still lists it. The regions are waited on at once, each for at
// most scheduleGroupMaxWait (schedgroup.WaitGone). A group still there then,
// or one that cannot be read, is a warning, not an error: its delete was
// accepted, and EventBridge Scheduler finishes it by itself.
func waitDeletedGroups(ctx context.Context, cfg aws.Config, r idle.AccountWideResult, out io.Writer) {
	if r.Result == nil {
		return
	}
	type deleted struct {
		region, name, state string
		err                 error
	}
	var groups []*deleted
	for i, a := range r.Result.Actions {
		if a.Type != inventory.TypeScheduleGroup || a.Outcome != fp.OutcomeDeleted {
			continue
		}
		if region := actionRegion(r.Plan, i, a); region != "" {
			groups = append(groups, &deleted{region: region, name: a.Name})
		}
	}
	var wg sync.WaitGroup
	for _, g := range groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.state, g.err = schedgroup.WaitGone(ctx, newScheduleGroupAPI(cfg, g.region), g.name,
				scheduleGroupMaxWait, schedgroup.GonePollInterval, scheduleGroupSleep)
		}()
	}
	wg.Wait()
	for _, g := range groups {
		switch {
		case g.err != nil:
			_, _ = fmt.Fprintf(out, "warning: could not tell whether schedule group %s in %s is gone yet (scheduler:GetScheduleGroup): %v\n",
				g.name, g.region, g.err)
		case g.state != "":
			_, _ = fmt.Fprintf(out, "warning: schedule group %s in %s is still %s after %s; EventBridge Scheduler removes it by itself, "+
				"and 'lagotto footprint' lists it until then\n", g.name, g.region, g.state, scheduleGroupMaxWait)
		}
	}
}
