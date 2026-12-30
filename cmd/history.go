package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/spf13/cobra"
	"github.com/spore-host/lagotto/pkg/awscfg"
	"github.com/spore-host/lagotto/pkg/watcher"
)

var historyWatchID string

var historyCmd = &cobra.Command{
	Use:         "history",
	Annotations: level(levelBasic),
	Short:       "Show match history",
	RunE:        runHistory,
}

func init() {
	rootCmd.AddCommand(historyCmd)
	historyCmd.Flags().StringVar(&historyWatchID, "watch-id", "", "Filter by watch ID")
}

func runHistory(cmd *cobra.Command, args []string) error {
	ctx := context.Background()

	cfg, err := awscfg.Load(ctx, "")
	if err != nil {
		return fmt.Errorf("load AWS config: %w", err)
	}

	store := watcher.NewStore(cfg, watchesTable, historyTable)

	var matches []watcher.MatchResult

	// created maps a watch ID to its creation time, so each match row can surface
	// the derived wait-to-acquire (matched_at − created_at, #139) — MatchResult
	// itself doesn't carry the watch's created_at, so we join it here.
	created := map[string]time.Time{}

	// gaveUp collects watches that ended WITHOUT ever acquiring (#161). They have
	// no match record by definition — that's the whole point — so they can't come
	// from the history table; we read them off the watch records we already fetch
	// for the created_at join, at no extra AWS call.
	var gaveUp []watcher.Watch

	if historyWatchID != "" {
		// Authorize: only the watch's owner may read its history by ID (#41).
		w, oerr := getWatchOwned(ctx, store, sts.NewFromConfig(cfg), historyWatchID)
		if oerr != nil {
			return oerr
		}
		created[w.WatchID] = w.CreatedAt
		if gaveUpWithoutAcquiring(w) {
			gaveUp = append(gaveUp, *w)
		}
		matches, err = listMatchHistory(ctx, store, w.WatchID)
	} else {
		// Get user's history
		stsClient := sts.NewFromConfig(cfg)
		identity, err2 := stsClient.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		if err2 != nil {
			return fmt.Errorf("get caller identity: %w", err2)
		}
		// Fetch the caller's watches (all statuses) to learn each watch's
		// created_at for the wait-to-acquire join (#139).
		watches, werr := listCallerWatches(ctx, store, identity, "")
		switch {
		case isMissingTable(werr):
			// No watches table (lagotto#414): no watches, as in a fresh
			// account; callerHistory reads a missing history table as no
			// history.
			watches = nil
			noteNoTables(cmd.ErrOrStderr(), cfg.Region)
		case werr != nil:
			return fmt.Errorf("list watches: %w", werr)
		}
		for i := range watches {
			created[watches[i].WatchID] = watches[i].CreatedAt
			if gaveUpWithoutAcquiring(&watches[i]) {
				gaveUp = append(gaveUp, watches[i])
			}
		}
		matches, err = callerHistory(ctx, store, identity, watches)
	}
	if err != nil {
		return fmt.Errorf("list history: %w", err)
	}

	// Fill each row's derived wait-to-acquire from its watch's created_at (#139),
	// where we know it and the delta is sane (non-negative).
	for i := range matches {
		if matches[i].ActionTaken == watcher.ActionUpdated {
			continue // an audit row (#257): nothing was acquired
		}
		if c, ok := created[matches[i].WatchID]; ok && !c.IsZero() && !matches[i].MatchedAt.IsZero() {
			if d := matches[i].MatchedAt.Sub(c); d >= 0 {
				s := d.Seconds()
				matches[i].WaitToAcquireSeconds = &s
			}
		}
	}

	if getOutputFormat() == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(historyEntries(matches, gaveUp))
	}

	return renderHistory(cmd.OutOrStdout(), matches, gaveUp)
}

// gaveUpWithoutAcquiring reports whether a watch ended without ever getting
// capacity — an expired or terminally-failed watch that never recorded a match
// (#161). A watch that matched and was later retired isn't a give-up: its outcome
// is already in the match history.
func gaveUpWithoutAcquiring(w *watcher.Watch) bool {
	if w == nil || w.MatchCount > 0 {
		return false
	}
	_, ok := w.TimeToGiveUp()
	return ok
}

// matchEntry is a match row in the JSON output. Embedding MatchResult keeps the
// shape every existing consumer already parses; the only change is the additive
// "event" discriminator that tells it apart from a gave-up row.
type matchEntry struct {
	watcher.MatchResult
	Event string `json:"event"`
}

// gaveUpEntry is a watch that ended without ever acquiring (#161). Deliberately
// its OWN shape rather than a synthesized MatchResult: "never acquired" is the
// absence of a match, and faking one would invite a consumer to read it as an
// acquisition of the pattern at price 0.
type gaveUpEntry struct {
	Event               string              `json:"event"`
	WatchID             string              `json:"watch_id"`
	UserID              string              `json:"user_id,omitempty"`
	Project             string              `json:"project,omitempty"`
	Status              watcher.WatchStatus `json:"status"`
	InstanceTypePattern string              `json:"instance_type_pattern"`
	Regions             []string            `json:"regions,omitempty"`
	Action              watcher.ActionMode  `json:"action,omitempty"`
	CreatedAt           time.Time           `json:"created_at"`
	EndedAt             time.Time           `json:"ended_at"`
	TimeToGiveUpSeconds *float64            `json:"time_to_give_up_seconds,omitempty"`
}

// historyEntries builds the flat JSON array: match rows first (unchanged shape
// plus "event":"match"), then the gave-up rows.
func historyEntries(matches []watcher.MatchResult, gaveUp []watcher.Watch) []any {
	entries := make([]any, 0, len(matches)+len(gaveUp))
	for _, m := range matches {
		event := "match"
		switch m.ActionTaken {
		case watcher.ActionUpdated:
			// An audit row (#257), not a match: it acquired nothing.
			event = "updated"
		case watcher.ActionGroupCancelled, watcher.ActionGroupExtra:
			// A watch group's audit rows (#287).
			event = m.ActionTaken
		}
		entries = append(entries, matchEntry{MatchResult: m, Event: event})
	}
	for i := range gaveUp {
		w := &gaveUp[i]
		e := gaveUpEntry{
			Event:               "gave_up",
			WatchID:             w.WatchID,
			UserID:              w.UserID,
			Project:             w.Project,
			Status:              w.Status,
			InstanceTypePattern: w.InstanceTypePattern,
			Regions:             w.Regions,
			Action:              w.Action,
			CreatedAt:           w.CreatedAt,
			EndedAt:             w.UpdatedAt,
		}
		if d, ok := w.TimeToGiveUp(); ok {
			s := d.Seconds()
			e.TimeToGiveUpSeconds = &s
		}
		entries = append(entries, e)
	}
	return entries
}

// renderHistory writes the human table: matches, then a clearly separated
// gave-up section (#161). Pure over its inputs (no AWS), so it's unit-testable.
func renderHistory(out io.Writer, matches []watcher.MatchResult, gaveUp []watcher.Watch) error {
	if len(matches) == 0 && len(gaveUp) == 0 {
		_, _ = fmt.Fprintln(out, "No match history found.")
		return nil
	}

	if len(matches) > 0 {
		// ACTION is 16 wide so "quota_infeasible" (#238) doesn't push the columns.
		_, _ = fmt.Fprintf(out, "%-12s %-18s %-15s %-15s %-10s %-16s %-25s %s\n",
			"WATCH ID", "INSTANCE TYPE", "REGION", "AZ", "PRICE", "ACTION", "MATCHED AT", "WAIT")
		for _, m := range matches {
			wait := "-"
			// A quota refusal or an update acquired nothing, so it has no
			// wait-to-acquire.
			if m.WaitToAcquireSeconds != nil && acquiredSomething(m) {
				wait = watcher.FormatWait(time.Duration(*m.WaitToAcquireSeconds * float64(time.Second)))
			}
			_, _ = fmt.Fprintf(out, "%-12s %-18s %-15s %-15s $%-9.4f %-16s %-25s %s\n",
				m.WatchID,
				m.InstanceType,
				m.Region,
				m.AvailabilityZone,
				m.Price,
				m.ActionTaken,
				m.MatchedAt.Format(time.RFC3339),
				wait,
			)
			if m.QuotaDetail != "" {
				_, _ = fmt.Fprintf(out, "  %s\n", m.QuotaDetail)
			}
			if len(m.ChangedFields) > 0 {
				_, _ = fmt.Fprintf(out, "  changed: %s\n", strings.Join(m.ChangedFields, ", "))
			}
			if d := lostDetail(m); d != "" {
				_, _ = fmt.Fprintf(out, "  %s\n", d)
			}
			if m.SporedDetail != "" {
				_, _ = fmt.Fprintf(out, "  %s\n", m.SporedDetail)
			}
			if m.GroupDetail != "" {
				_, _ = fmt.Fprintf(out, "  %s\n", m.GroupDetail)
			}
		}
	}

	if len(gaveUp) == 0 {
		return nil
	}

	if len(matches) > 0 {
		_, _ = fmt.Fprintln(out)
	}
	// The other half of the wait distribution (#139/#161): watches that waited and
	// never got capacity. Reported as GAVE UP with the elapsed watch duration, so
	// "we hunted g7e for 48h across 5 regions and never got it" is visible rather
	// than inferred from silence.
	_, _ = fmt.Fprintln(out, "Gave up without acquiring:")
	_, _ = fmt.Fprintf(out, "%-12s %-10s %-20s %-25s %-25s %s\n",
		"WATCH ID", "OUTCOME", "PATTERN", "REGIONS", "ENDED AT", "WAITED")
	for i := range gaveUp {
		w := &gaveUp[i]
		waited := "-"
		if d, ok := w.TimeToGiveUp(); ok {
			waited = watcher.FormatWait(d)
		}
		regions := displayRegions(w.Regions)
		if len(regions) > 25 {
			regions = regions[:22] + "..."
		}
		_, _ = fmt.Fprintf(out, "%-12s %-10s %-20s %-25s %-25s %s\n",
			w.WatchID,
			w.Status,
			truncate(w.InstanceTypePattern, 20),
			regions,
			w.UpdatedAt.Format(time.RFC3339),
			waited,
		)
	}
	return nil
}

// acquiredSomething reports whether a history row can have a wait-to-acquire:
// not a quota refusal (#238) and not an update's audit row (#257).
func acquiredSomething(m watcher.MatchResult) bool {
	return m.ActionTaken != watcher.ActionQuotaInfeasible && m.ActionTaken != watcher.ActionUpdated &&
		!isLostLanding(m) && m.ActionTaken != watcher.ActionSporedUnconfirmed &&
		m.ActionTaken != watcher.ActionGroupCancelled && m.ActionTaken != watcher.ActionGroupExtra
}

// isLostLanding reports whether a history row is a launch or hold that did not
// land (#239/#255).
func isLostLanding(m watcher.MatchResult) bool {
	return m.ActionTaken == watcher.ActionLandingFailed || m.ActionTaken == watcher.ActionLandingTimedOut
}

// lostDetail is the detail line under a lost-landing row (#255): which
// resource, the state the poller saw, EC2's reason and when it was seen. EC2
// forgets a terminated instance after about an hour, so this row is the only
// lasting record of why it went.
func lostDetail(m watcher.MatchResult) string {
	if !isLostLanding(m) {
		return ""
	}
	id, state := m.InstanceID, m.InstanceState
	if m.ReservationID != "" {
		id, state = m.ReservationID, m.ReservationState
	}
	parts := []string{strings.TrimSpace(id + " " + state)}
	if m.LandingReason != "" {
		parts = append(parts, m.LandingReason)
	}
	d := strings.Join(parts, ": ")
	if m.LostAt != nil {
		d += " (seen " + m.LostAt.Format(time.RFC3339) + ")"
	}
	return d
}

// callerHistory is the caller's match history, newest first: each of the
// caller's owner-scoped watches' rows (a Query on the history table under the
// caller's own key prefix), plus legacy rows recorded under the caller's ARN
// while any remain readable. A history table that does not exist holds none
// (lagotto#414).
func callerHistory(ctx context.Context, store *watcher.Store, identity *sts.GetCallerIdentityOutput, watches []watcher.Watch) ([]watcher.MatchResult, error) {
	var out []watcher.MatchResult
	for _, w := range watches {
		if watcher.IsLegacyKey(w.WatchID) {
			continue
		}
		rows, err := listMatchHistory(ctx, store, w.WatchID)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	legacy, err := store.ListMatchHistoryByUser(ctx, aws.ToString(identity.Arn))
	switch {
	case err == nil:
		for _, m := range legacy {
			if watcher.IsLegacyKey(m.WatchID) {
				out = append(out, m)
			}
		}
	case isAccessDenied(err) || isMissingIndex(err) || isMissingTable(err):
	default:
		return nil, err
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].MatchedAt.After(out[j].MatchedAt) })
	return out, nil
}

// listMatchHistory is store.ListMatchHistory, with a match-history table that
// does not exist read as no history (lagotto#414): lagotto has torn itself
// down in the region, or was never set up there. It creates no table.
func listMatchHistory(ctx context.Context, store *watcher.Store, watchID string) ([]watcher.MatchResult, error) {
	rows, err := store.ListMatchHistory(ctx, watchID)
	if isMissingTable(err) {
		return nil, nil
	}
	return rows, err
}
