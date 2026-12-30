package watcher

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/spore-host/libs/tags"
	"github.com/spore-host/libs/tags/dynamodbtags"

	"github.com/spore-host/lagotto/pkg/managedtags"
)

// dynamoAPI is the subset of *dynamodb.Client the Store uses. It is an
// interface so tests can substitute a fake — in particular one that returns a
// Query or Scan result across several pages (#181).
type dynamoAPI interface {
	BatchGetItem(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	CreateTable(context.Context, *dynamodb.CreateTableInput, ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(context.Context, *dynamodb.DeleteTableInput, ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	DescribeTimeToLive(context.Context, *dynamodb.DescribeTimeToLiveInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTimeToLiveOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	ListTagsOfResource(context.Context, *dynamodb.ListTagsOfResourceInput, ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(context.Context, *dynamodb.ScanInput, ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	UpdateTimeToLive(context.Context, *dynamodb.UpdateTimeToLiveInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateTimeToLiveOutput, error)
	TagResource(context.Context, *dynamodb.TagResourceInput, ...func(*dynamodb.Options)) (*dynamodb.TagResourceOutput, error)
}

var _ dynamoAPI = (*dynamodb.Client)(nil)

// queryAll runs a Query to completion, following LastEvaluatedKey across every
// page. A single Query call returns at most 1 MB, so reading only the first
// page silently drops the rest (#181).
func queryAll(ctx context.Context, api dynamodb.QueryAPIClient, input *dynamodb.QueryInput) ([]map[string]types.AttributeValue, error) {
	var items []map[string]types.AttributeValue
	p := dynamodb.NewQueryPaginator(api, input)
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		items = append(items, page.Items...)
	}
	return items, nil
}

// scanFindsAny reports whether a Scan matches at least one item, following
// LastEvaluatedKey until a page has a non-zero Count or the table is
// exhausted. With a FilterExpression, an early page can match nothing while a
// later one does, so the first page alone is not an answer (#181).
func scanFindsAny(ctx context.Context, api dynamodb.ScanAPIClient, input *dynamodb.ScanInput) (bool, error) {
	p := dynamodb.NewScanPaginator(api, input)
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return false, err
		}
		if page.Count > 0 {
			return true, nil
		}
	}
	return false, nil
}

// Store handles DynamoDB persistence for watches, match history, and scheduled
// launches.
type Store struct {
	client         dynamoAPI
	watchesTable   string
	historyTable   string
	scheduledTable string
	// region is the spore-host:scope of the tables (#324), and stamp their
	// owner and clock (SetTagStamp).
	region string
	stamp  managedtags.Stamp
}

// DefaultScheduledTable is the scheduled-launches table every lagotto command
// uses: `lagotto deploy` and the first `lagotto launch` create it, and
// `lagotto teardown` deletes it.
const DefaultScheduledTable = "lagotto-scheduled-launches"

// NewStore creates a Store backed by DynamoDB. The scheduled-launches table name
// defaults to DefaultScheduledTable; override with SetScheduledTable.
func NewStore(cfg aws.Config, watchesTable, historyTable string) *Store {
	return &Store{
		client:         dynamodb.NewFromConfig(cfg),
		watchesTable:   watchesTable,
		historyTable:   historyTable,
		scheduledTable: DefaultScheduledTable,
		region:         cfg.Region,
	}
}

// Region is the region of the store's tables.
func (s *Store) Region() string {
	return s.region
}

// SetTagStamp sets the owner (the caller's aws:userid) and clock of the
// spore.host tags on the tables this store creates (#324).
func (s *Store) SetTagStamp(stamp managedtags.Stamp) {
	s.stamp = stamp
}

// tableTags are the tags lagotto's tables are created with: managedTag, which
// the deleters are gated on, and the spore.host infrastructure tags (#324).
func (s *Store) tableTags() map[string]string {
	return managedtags.With(
		map[string]string{aws.ToString(managedTag.Key): aws.ToString(managedTag.Value)},
		s.stamp.Infrastructure(s.region, managedtags.ComponentStore))
}

// EnsureTableTags adds the spore.host tags (#324) to lagotto's existing
// tables that lack them, and returns the names it tagged; `lagotto setup` and
// `lagotto deploy` call it, so a deployment an older lagotto made gains them.
// A table keeps its first spore-host:created (managedtags.Converge). Absent
// tables are skipped.
//
// lagotto:managed=cli is never added here: the poller's AUTO_DELETE_TABLES
// teardown deletes what carries it, and a watches or history table without it
// is one a CloudFormation stack created. A scheduled-launches table without it
// was not made by lagotto (no stack ever made one) and is left untagged, and
// so is a table of spore.host's own service (spore-host:role=service:
// managedtags.Converge never claims one, lagotto#329).
func (s *Store) EnsureTableTags(ctx context.Context) ([]string, error) {
	want := s.stamp.Infrastructure(s.region, managedtags.ComponentStore)
	var tagged []string
	for _, name := range s.tableNames() {
		desc, err := s.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
		if err != nil {
			var notFound *types.ResourceNotFoundException
			if errors.As(err, &notFound) {
				continue
			}
			return tagged, fmt.Errorf("describe table %q: %w", name, err)
		}
		if desc.Table == nil || desc.Table.TableArn == nil {
			continue
		}
		have, err := s.allTableTags(ctx, desc.Table.TableArn)
		if err != nil {
			return tagged, fmt.Errorf("read tags of table %q: %w", name, err)
		}
		if name == s.scheduledTable && have[aws.ToString(managedTag.Key)] != aws.ToString(managedTag.Value) {
			continue
		}
		add := managedtags.Converge(have, want)
		if len(add) == 0 {
			continue
		}
		if _, err := s.client.TagResource(ctx, &dynamodb.TagResourceInput{
			ResourceArn: desc.Table.TableArn,
			Tags:        dynamodbtags.FromMap(add),
		}); err != nil {
			return tagged, fmt.Errorf("tag table %q: %w", name, err)
		}
		tagged = append(tagged, name)
	}
	return tagged, nil
}

// allTableTags reads every tag of a table, following ListTagsOfResource's pages.
func (s *Store) allTableTags(ctx context.Context, arn *string) (map[string]string, error) {
	tags := map[string]string{}
	in := &dynamodb.ListTagsOfResourceInput{ResourceArn: arn}
	for page := 0; page < 100; page++ {
		out, err := s.client.ListTagsOfResource(ctx, in)
		if err != nil {
			return nil, err
		}
		for k, v := range dynamodbtags.ToMap(out.Tags) {
			tags[k] = v
		}
		if aws.ToString(out.NextToken) == "" {
			return tags, nil
		}
		in.NextToken = out.NextToken
	}
	return nil, fmt.Errorf("still paging tags after 100 pages")
}

// SetScheduledTable overrides the scheduled-launches table name (for tests / a
// --scheduled-table flag).
func (s *Store) SetScheduledTable(name string) {
	if name != "" {
		s.scheduledTable = name
	}
}

// ScheduledTable returns the scheduled-launches table name this store uses, so
// callers (e.g. `lagotto deploy`) can wire the poller to the same table (#59).
func (s *Store) ScheduledTable() string {
	return s.scheduledTable
}

// PutWatch creates or updates a watch record.
func (s *Store) PutWatch(ctx context.Context, w *Watch) error {
	w.UpdatedAt = time.Now().UTC()
	item, err := attributevalue.MarshalMap(w)
	if err != nil {
		return fmt.Errorf("marshal watch: %w", err)
	}
	_, err = s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.watchesTable,
		Item:      item,
	})
	if err != nil {
		return fmt.Errorf("put watch: %w", err)
	}
	return nil
}

// GetWatch retrieves a single watch by ID.
func (s *Store) GetWatch(ctx context.Context, watchID string) (*Watch, error) {
	result, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get watch: %w", err)
	}
	if result.Item == nil {
		return nil, nil
	}
	var w Watch
	if err := attributevalue.UnmarshalMap(result.Item, &w); err != nil {
		return nil, fmt.Errorf("unmarshal watch: %w", err)
	}
	return &w, nil
}

// ListWatchesByUser returns watches belonging to a user, optionally filtered by status.
//
// It reads every page of the query (#181): with a status filter in particular,
// DynamoDB applies the filter after reading each 1 MB page, so the caller's
// matching watches can sit on any page.
func (s *Store) ListWatchesByUser(ctx context.Context, userID string, statusFilter WatchStatus) ([]Watch, error) {
	exprValues := map[string]types.AttributeValue{
		":uid": &types.AttributeValueMemberS{Value: userID},
	}
	if statusFilter != "" {
		exprValues[":status"] = &types.AttributeValueMemberS{Value: string(statusFilter)}
	}

	input := &dynamodb.QueryInput{
		TableName:                 &s.watchesTable,
		IndexName:                 aws.String("user_id-index"),
		KeyConditionExpression:    aws.String("user_id = :uid"),
		ExpressionAttributeValues: exprValues,
	}
	if statusFilter != "" {
		input.FilterExpression = aws.String("#st = :status")
		input.ExpressionAttributeNames = map[string]string{"#st": "status"}
	}

	items, err := queryAll(ctx, s.client, input)
	if err != nil {
		return nil, fmt.Errorf("list watches: %w", err)
	}

	watches := make([]Watch, 0, len(items))
	for _, item := range items {
		var w Watch
		if err := attributevalue.UnmarshalMap(item, &w); err != nil {
			return nil, fmt.Errorf("unmarshal watch: %w", err)
		}
		watches = append(watches, w)
	}
	return watches, nil
}

// ListActiveWatches returns all watches with status "active". Used by the poller.
func (s *Store) ListActiveWatches(ctx context.Context) ([]Watch, error) {
	input := &dynamodb.QueryInput{
		TableName:              &s.watchesTable,
		IndexName:              aws.String("status-index"),
		KeyConditionExpression: aws.String("#st = :status"),
		ExpressionAttributeNames: map[string]string{
			"#st": "status",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":status": &types.AttributeValueMemberS{Value: string(StatusActive)},
		},
	}

	items, err := queryAll(ctx, s.client, input)
	if err != nil {
		return nil, fmt.Errorf("list active watches: %w", err)
	}
	watches := make([]Watch, 0, len(items))
	for _, item := range items {
		var w Watch
		if err := attributevalue.UnmarshalMap(item, &w); err != nil {
			return nil, fmt.Errorf("unmarshal watch: %w", err)
		}
		watches = append(watches, w)
	}
	return watches, nil
}

// ExtendWatch updates the expiry time of a watch. If the watch was expired,
// it also resets the status to active.
func (s *Store) ExtendWatch(ctx context.Context, watchID string, newExpiry time.Time, reactivate bool) error {
	expr := "SET expires_at = :exp, ttl_timestamp = :ttl, updated_at = :now"
	values := map[string]types.AttributeValue{
		":exp": &types.AttributeValueMemberS{Value: newExpiry.Format(time.RFC3339)},
		// RETENTION horizon, not the new watch expiry (#161). This used to be
		// newExpiry.Unix(), which armed DynamoDB to hard-delete the record at the
		// exact instant the watch expired — destroying the status=expired tombstone
		// the poller writes on that same transition. See RetentionTTL.
		":ttl": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", RetentionTTL(newExpiry))},
		":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
	}
	names := map[string]string{}

	if reactivate {
		expr += ", #st = :active"
		values[":active"] = &types.AttributeValueMemberS{Value: string(StatusActive)}
		names["#st"] = "status"
		// A resumed watch is no longer paused (#239): drop why it expired.
		// REMOVE of an absent attribute is a no-op, so any watch can take it.
		expr += " REMOVE expired_reason"
	}

	input := &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeValues: values,
	}
	if len(names) > 0 {
		input.ExpressionAttributeNames = names
	}

	_, err := s.client.UpdateItem(ctx, input)
	if err != nil {
		return fmt.Errorf("extend watch: %w", err)
	}
	return nil
}

// UpdateWatchStatus atomically updates a watch's status.
//
// Every caller moves a watch to a TERMINAL status (expired, cancelled, completed,
// failed), so this also pushes ttl_timestamp out to the retention horizon —
// mirroring what RecordMatch does for the matched/failed transition (#41). That
// matters twice over (#161): the status write IS the tombstone, so it must not be
// made in a record DynamoDB is about to delete; and because the poller enforces
// ExpiresAt itself while DynamoDB TTL deletion is lazy (up to ~48h late), this
// SELF-HEALS watches created before the #161 fix — they get a proper 90-day
// tombstone at the moment they're marked expired.
func (s *Store) UpdateWatchStatus(ctx context.Context, watchID string, status WatchStatus) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression: aws.String("SET #st = :status, updated_at = :now, ttl_timestamp = :ttl"),
		ExpressionAttributeNames: map[string]string{
			"#st": "status",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":status": &types.AttributeValueMemberS{Value: string(status)},
			":now":    &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
			":ttl":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", RetentionTTL(time.Now().UTC()))},
		},
	})
	if err != nil {
		return fmt.Errorf("update watch status: %w", err)
	}
	return nil
}

// ExpireWatch marks a watch expired, recording why when reason is not empty
// (#239: ExpiredReasonUnacknowledged for an until-landed watch whose
// acknowledgement deadline passed). With no reason it is UpdateWatchStatus, so a
// plain TTL expiry writes exactly what it always has.
func (s *Store) ExpireWatch(ctx context.Context, watchID, reason string) error {
	if reason == "" {
		return s.UpdateWatchStatus(ctx, watchID, StatusExpired)
	}
	now := time.Now().UTC()
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression: aws.String("SET #st = :status, updated_at = :now, ttl_timestamp = :ttl, expired_reason = :reason"),
		ExpressionAttributeNames: map[string]string{
			"#st": "status",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":status": &types.AttributeValueMemberS{Value: string(StatusExpired)},
			":now":    &types.AttributeValueMemberS{Value: now.Format(time.RFC3339)},
			":ttl":    &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", RetentionTTL(now))},
			":reason": &types.AttributeValueMemberS{Value: reason},
		},
	})
	if err != nil {
		return fmt.Errorf("expire watch: %w", err)
	}
	return nil
}

// ErrLeaseHeld is returned by ClaimLease when another poller holds an unexpired
// lease on the watch — the caller should skip it this cycle (#47).
var ErrLeaseHeld = errors.New("watch lease held by another poller")

// ClaimLease atomically claims a processing lease on a watch for owner, valid
// until expiresAt (#47). It succeeds only if no lease is held or the existing
// lease is stale (expired) — so two pollers can't both act on the same watch,
// while a crashed poller's lease ages out and never blocks the watch forever.
// Returns ErrLeaseHeld if a live lease is held by someone else.
func (s *Store) ClaimLease(ctx context.Context, watchID, owner string, expiresAt time.Time) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		// Claim if: no lease owner, OR we already own it, OR the lease has expired.
		// Both timestamps are stored/compared in UTC so RFC3339 lexical ordering is
		// valid — a non-UTC offset (e.g. "-07:00") would sort wrong against a "Z".
		ConditionExpression: aws.String("attribute_not_exists(lease_owner) OR lease_owner = :me OR lease_expires_at < :now"),
		UpdateExpression:    aws.String("SET lease_owner = :me, lease_expires_at = :exp, updated_at = :now"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":me":  &types.AttributeValueMemberS{Value: owner},
			":exp": &types.AttributeValueMemberS{Value: expiresAt.UTC().Format(time.RFC3339)},
			":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		},
	})
	if err != nil {
		var cond *types.ConditionalCheckFailedException
		if errors.As(err, &cond) {
			return ErrLeaseHeld
		}
		return fmt.Errorf("claim lease on %q: %w", watchID, err)
	}
	return nil
}

// ReleaseLease clears the lease a poller holds on a watch (best-effort, only if
// still ours), so a watch that stays active (capacity-retrying) is immediately
// claimable next cycle rather than waiting for the lease to expire (#47).
func (s *Store) ReleaseLease(ctx context.Context, watchID, owner string) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		ConditionExpression: aws.String("lease_owner = :me"),
		UpdateExpression:    aws.String("REMOVE lease_owner, lease_expires_at"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":me": &types.AttributeValueMemberS{Value: owner},
		},
	})
	if err != nil {
		var cond *types.ConditionalCheckFailedException
		if errors.As(err, &cond) {
			return nil // someone else owns it (or it's already cleared) — nothing to do
		}
		return fmt.Errorf("release lease on %q: %w", watchID, err)
	}
	return nil
}

// retentionWindow is how long a resolved (matched or terminal) record is kept
// before DynamoDB TTL deletes it. Match history and — since #41 — the watch
// record itself both use it, so a matched/launched watch record isn't deleted
// early at its original watch-expiry TTL.
const retentionWindow = 90 * 24 * time.Hour

// RetentionTTL returns the DynamoDB `ttl_timestamp` for a watch record whose
// watch-level expiry is expiry — i.e. that expiry plus the retention window.
//
// The two timestamps mean different things and have now been conflated twice
// (#41, #161), so state it plainly: `expires_at` is when lagotto STOPS WATCHING;
// `ttl_timestamp` is when DynamoDB FORGETS THE RECORD. They must never be the
// same instant. The terminal `status=expired` tombstone is written AT expiry, so a
// record whose ttl_timestamp equals its expiry is deleted out from under the very
// tombstone that explains what happened to it — leaving an expired watch
// indistinguishable from one that never existed.
//
// Every write path that sets ttl_timestamp on a watch record should go through
// here rather than reaching for the watch's own expiry.
func RetentionTTL(expiry time.Time) int64 {
	return expiry.Add(retentionWindow).Unix()
}

// RecordMatch updates the watch with match info and writes a history record.
func (s *Store) RecordMatch(ctx context.Context, w *Watch, m *MatchResult) error {
	// Update the watch record
	now := time.Now().UTC()
	w.MatchCount++
	w.LastMatch = m
	w.UpdatedAt = now
	// Reset the watch record's own TTL to the retention window (#41): it was set
	// to the watch expiry at creation and never reset, so a matched/launched (or
	// terminally-failed) watch record would otherwise be DynamoDB-TTL-deleted at
	// the original expiry — losing the record while its match history survives.
	// RecordMatch is the single chokepoint for both the matched and terminal
	// transitions, so setting it here covers every resolved watch.
	w.TTLTimestamp = now.Add(retentionWindow).Unix()
	if err := s.PutWatch(ctx, w); err != nil {
		return fmt.Errorf("update watch with match: %w", err)
	}

	// Write to match history
	m.TTLTimestamp = now.Add(retentionWindow).Unix() // 90-day retention
	item, err := attributevalue.MarshalMap(m)
	if err != nil {
		return fmt.Errorf("marshal match: %w", err)
	}
	_, err = s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.historyTable,
		Item:      item,
	})
	if err != nil {
		return fmt.Errorf("put match history: %w", err)
	}
	return nil
}

// UpdateLastPolled updates the last_polled_at timestamp on a watch.
func (s *Store) UpdateLastPolled(ctx context.Context, watchID string) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression: aws.String("SET last_polled_at = :now"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		},
	})
	if err != nil {
		return fmt.Errorf("update last polled: %w", err)
	}
	return nil
}

// IncrementConsecutiveFailures atomically bumps the watch's unclassified-failure
// counter (also touching last_polled_at) and returns the new value (#41). The
// atomic ADD is race-safe against two pollers acting on the same watch and treats
// an absent attribute as zero, so pre-#41 watch records need no migration.
func (s *Store) IncrementConsecutiveFailures(ctx context.Context, watchID string) (int, error) {
	n, _, err := s.incrementConsecutiveFailures(ctx, watchID, nil)
	return n, err
}

// incrementConsecutiveFailures is IncrementConsecutiveFailures with the attempt's
// heartbeat (#239) folded into the same UpdateItem. It returns the new failure
// count and the new attempts count (0 when a is nil).
func (s *Store) incrementConsecutiveFailures(ctx context.Context, watchID string, a *attempt) (int, int, error) {
	values := map[string]types.AttributeValue{
		":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		":one": &types.AttributeValueMemberN{Value: "1"},
	}
	set, add := withAttempt([]string{"last_polled_at = :now"}, []string{"consecutive_failures :one"}, values, a)
	out, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(updateExpr(nil, set, add)),
		ExpressionAttributeValues: values,
		ReturnValues:              types.ReturnValueUpdatedNew,
	})
	if err != nil {
		return 0, 0, fmt.Errorf("increment consecutive failures: %w", err)
	}
	var updated struct {
		ConsecutiveFailures int `dynamodbav:"consecutive_failures"`
		Attempts            int `dynamodbav:"attempts"`
	}
	if err := attributevalue.UnmarshalMap(out.Attributes, &updated); err != nil {
		return 0, 0, fmt.Errorf("unmarshal updated failure count: %w", err)
	}
	return updated.ConsecutiveFailures, updated.Attempts, nil
}

// ResetConsecutiveFailures zeroes the watch's unclassified-failure counter (also
// touching last_polled_at), used on a genuine capacity failure or a successful
// launch so an unknown-failure streak only counts *consecutive* faults (#41).
func (s *Store) ResetConsecutiveFailures(ctx context.Context, watchID string) error {
	return s.resetConsecutiveFailures(ctx, watchID, nil)
}

// resetConsecutiveFailures is ResetConsecutiveFailures with the attempt's
// heartbeat (#239) folded into the same UpdateItem.
func (s *Store) resetConsecutiveFailures(ctx context.Context, watchID string, a *attempt) error {
	values := map[string]types.AttributeValue{
		":now":  &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		":zero": &types.AttributeValueMemberN{Value: "0"},
	}
	set, add := withAttempt([]string{"last_polled_at = :now", "consecutive_failures = :zero"}, nil, values, a)
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(updateExpr(nil, set, add)),
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("reset consecutive failures: %w", err)
	}
	return nil
}

// withAttempt folds an attempt's heartbeat (#239) into an update's SET and ADD
// clauses: last_attempt_at (and, for a failure, last_error / last_error_at) take
// the write's own :now, and attempts is bumped with an atomic ADD, which treats a
// missing attribute as zero, so pre-#239 records need no migration. A nil
// attempt leaves the clauses exactly as given.
func withAttempt(set, add []string, values map[string]types.AttributeValue, a *attempt) ([]string, []string) {
	return withAttempts(set, add, values, a, 1)
}

// withAttempts is withAttempt for n attempts in one write (a fleet top-up cycle).
func withAttempts(set, add []string, values map[string]types.AttributeValue, a *attempt, n int) ([]string, []string) {
	if a == nil || n <= 0 {
		return set, add
	}
	set = append(set, "last_attempt_at = :now")
	if a.Err != "" {
		set = append(set, "last_error = :lasterr", "last_error_at = :now")
		values[":lasterr"] = &types.AttributeValueMemberS{Value: a.Err}
	}
	add = append(add, "attempts :attempts")
	values[":attempts"] = &types.AttributeValueMemberN{Value: strconv.Itoa(n)}
	return set, add
}

// recordFleetCycle closes a fleet top-up cycle (#70) that made n launch attempts:
// it touches last_polled_at, as the cycle always did, and folds in the attempts
// heartbeat (#239). lastErr is the last failed attempt's LastError, or "".
func (s *Store) recordFleetCycle(ctx context.Context, watchID string, n int, lastErr string) error {
	values := map[string]types.AttributeValue{
		":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
	}
	set, add := withAttempts([]string{"last_polled_at = :now"}, nil, values, &attempt{Err: lastErr}, n)
	if _, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(updateExpr(nil, set, add)),
		ExpressionAttributeValues: values,
	}); err != nil {
		return fmt.Errorf("record fleet cycle: %w", err)
	}
	return nil
}

// recordPollError stamps last_poll_error when the capacity search for a watch
// failed (#239). It deliberately does NOT touch last_polled_at, so a search that
// keeps failing shows up as a stale LAST POLL. This is the only write such a
// cycle makes: before #239 it made none, and a normal cycle makes one.
func (s *Store) recordPollError(ctx context.Context, watchID, msg string) error {
	if _, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		// Only an existing watch: a search failure must never create a stub item
		// (the watch may have been deleted since the sweep loaded it). status is on
		// every watch record. The condition is on it rather than on the key because
		// Substrate passes attribute_exists(<key>) for a missing item, and the test
		// that pins this behaviour runs there.
		ConditionExpression:      aws.String("attribute_exists(#st)"),
		UpdateExpression:         aws.String("SET last_poll_error = :err, last_poll_error_at = :now"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":err": &types.AttributeValueMemberS{Value: msg},
			":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		},
	}); err != nil {
		return fmt.Errorf("record poll error: %w", err)
	}
	return nil
}

// RecordQuotaCap persists that a fleet watch is capped at `running` workers by
// its EC2 vCPU quota, with the human explanation and the timestamp that anchors
// the QuotaCapReprobeInterval backoff (#153). Called on EVERY capped cycle (it
// refreshes the anchor and the reason); the caller decides whether this cap is
// NEW and therefore worth a notification.
//
// limit and region are the family vCPU limit read in the region the cap was hit
// (#158); limit 0 means it could not be read, and removes any limit a previous
// cap recorded, so a stale figure is never compared against.
//
// It also sets the quota_capped marker (#274), so a cap at running == 0 (the
// quota refused the very first worker) reads back as capped.
//
// Deliberately a SET of the attributes rather than an ADD: the value is a
// level ("capped at M"), not a counter, so a cap at a different level overwrites
// cleanly and re-notifies.
func (s *Store) RecordQuotaCap(ctx context.Context, watchID string, running int, reason string, limit int32, region string) error {
	set := "SET last_polled_at = :now, quota_capped = :capped, quota_capped_count = :n, quota_capped_at = :now, quota_cap_reason = :reason, quota_cap_region = :region"
	values := map[string]types.AttributeValue{
		":now":    &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		":capped": &types.AttributeValueMemberBOOL{Value: true},
		":n":      &types.AttributeValueMemberN{Value: strconv.Itoa(running)},
		":reason": &types.AttributeValueMemberS{Value: reason},
		":region": &types.AttributeValueMemberS{Value: region},
	}
	expr := "REMOVE quota_cap_limit " + set
	if limit > 0 {
		expr = set + ", quota_cap_limit = :limit"
		values[":limit"] = &types.AttributeValueMemberN{Value: strconv.Itoa(int(limit))}
	}
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("record quota cap: %w", err)
	}
	return nil
}

// ClearQuotaCap removes the quota-cap state from a watch (#153, #158), so the
// next cycle top-ups immediately and a later cap notifies again. Called when a
// launch succeeds while capped or the fleet reaches its goal — which is what
// makes a granted quota increase self-correcting with no user action.
//
// The single-expression `REMOVE … SET …` form is already proven against both real
// DynamoDB and Substrate by UpdateSageMakerJob.
func (s *Store) ClearQuotaCap(ctx context.Context, watchID string) error {
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression: aws.String("REMOVE quota_capped, quota_capped_count, quota_capped_at, quota_cap_reason, quota_cap_limit, quota_cap_region SET last_polled_at = :now"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
		},
	})
	if err != nil {
		return fmt.Errorf("clear quota cap: %w", err)
	}
	return nil
}

// SetQuotaInfeasible persists a single-shot watch's quota-infeasible candidate
// list (#238), also touching last_polled_at. The list is written whole (it is
// small: at most one entry per candidate), and an empty list removes the
// attribute so the record matches its pre-#238 shape.
func (s *Store) SetQuotaInfeasible(ctx context.Context, watchID string, entries []QuotaInfeasibility) error {
	return s.setQuotaInfeasible(ctx, watchID, entries, nil)
}

// setQuotaInfeasible is SetQuotaInfeasible with the refused attempt's heartbeat
// (#239) folded into the same UpdateItem: a quota refusal is an attempt.
func (s *Store) setQuotaInfeasible(ctx context.Context, watchID string, entries []QuotaInfeasibility, a *attempt) error {
	values := map[string]types.AttributeValue{
		":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
	}
	var remove []string
	set := []string{"last_polled_at = :now"}
	if len(entries) == 0 {
		remove = []string{"quota_infeasible"}
	} else {
		list, err := attributevalue.Marshal(entries)
		if err != nil {
			return fmt.Errorf("marshal quota-infeasible list: %w", err)
		}
		set = append(set, "quota_infeasible = :q")
		values[":q"] = list
	}
	set, add := withAttempt(set, nil, values, a)
	in := &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(updateExpr(remove, set, add)),
		ExpressionAttributeValues: values,
	}
	if _, err := s.client.UpdateItem(ctx, in); err != nil {
		return fmt.Errorf("set quota infeasible: %w", err)
	}
	return nil
}

// RecordHistory writes one match-history row WITHOUT updating the watch record
// (no match count, no last match). Used for an attempt that does not resolve the
// watch, such as a quota-refused candidate the watch moves past (#238).
func (s *Store) RecordHistory(ctx context.Context, m *MatchResult) error {
	m.TTLTimestamp = time.Now().UTC().Add(retentionWindow).Unix()
	item, err := attributevalue.MarshalMap(m)
	if err != nil {
		return fmt.Errorf("marshal history row: %w", err)
	}
	if _, err := s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.historyTable,
		Item:      item,
	}); err != nil {
		return fmt.Errorf("put history row: %w", err)
	}
	return nil
}

// UpdateSageMakerJob sets (or clears, with an empty name) the in-flight
// SageMaker job name tracked on a watch between poll cycles.
func (s *Store) UpdateSageMakerJob(ctx context.Context, watchID, jobName string) error {
	var expr string
	values := map[string]types.AttributeValue{
		":now": &types.AttributeValueMemberS{Value: time.Now().UTC().Format(time.RFC3339)},
	}
	if jobName == "" {
		// Clear the attribute when no job is in flight.
		expr = "REMOVE sagemaker_job_name SET updated_at = :now"
	} else {
		expr = "SET sagemaker_job_name = :job, updated_at = :now"
		values[":job"] = &types.AttributeValueMemberS{Value: jobName}
	}
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.watchesTable,
		Key: map[string]types.AttributeValue{
			"watch_id": &types.AttributeValueMemberS{Value: watchID},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("update sagemaker job: %w", err)
	}
	return nil
}

// ErrHistoryWatchIDRequired is returned by ListMatchHistory for an empty watch
// ID. The history table holds every user's records, so there is no safe
// "everything" to return: for one user's history, use ListMatchHistoryByUser.
var ErrHistoryWatchIDRequired = errors.New("match history needs a watch ID; use ListMatchHistoryByUser for a user's history")

// ListMatchHistory returns one watch's match history, newest first.
//
// watchID is required. It used to be optional, and an empty ID scanned the whole
// history table across every user, returning up to 100 records in arbitrary scan
// order (#184). No lagotto command passed an empty ID, but the method is
// exported, so a new caller could read other users' history by accident. An
// empty ID now returns ErrHistoryWatchIDRequired without touching DynamoDB.
// Ownership of the watch is the caller's to check (cmd/history.go, #41).
func (s *Store) ListMatchHistory(ctx context.Context, watchID string) ([]MatchResult, error) {
	if watchID == "" {
		return nil, ErrHistoryWatchIDRequired
	}
	return s.listMatchHistoryByWatch(ctx, watchID)
}

func (s *Store) listMatchHistoryByWatch(ctx context.Context, watchID string) ([]MatchResult, error) {
	items, err := queryAll(ctx, s.client, &dynamodb.QueryInput{
		TableName:              &s.historyTable,
		KeyConditionExpression: aws.String("watch_id = :wid"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":wid": &types.AttributeValueMemberS{Value: watchID},
		},
		ScanIndexForward: aws.Bool(false), // newest first
	})
	if err != nil {
		return nil, fmt.Errorf("query match history: %w", err)
	}
	return unmarshalMatches(items)
}

// ListMatchHistoryByUser returns match history for a specific user.
func (s *Store) ListMatchHistoryByUser(ctx context.Context, userID string) ([]MatchResult, error) {
	items, err := queryAll(ctx, s.client, &dynamodb.QueryInput{
		TableName:              &s.historyTable,
		IndexName:              aws.String("user_id-index"),
		KeyConditionExpression: aws.String("user_id = :uid"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":uid": &types.AttributeValueMemberS{Value: userID},
		},
		ScanIndexForward: aws.Bool(false),
	})
	if err != nil {
		return nil, fmt.Errorf("query match history by user: %w", err)
	}
	return unmarshalMatches(items)
}

// ScanMatchHistory reads every row of the match-history table, every owner's,
// a page at a time, and hands each raw item to fn in the order DynamoDB
// returns them; an error from fn stops the scan. It is read-only (dynamodb:Scan
// alone) and is what `lagotto history export` writes out before an idle
// teardown deletes the table (lagotto#327). A missing table is an error that
// wraps the ResourceNotFoundException.
func (s *Store) ScanMatchHistory(ctx context.Context, fn func(map[string]types.AttributeValue) error) error {
	p := dynamodb.NewScanPaginator(s.client, &dynamodb.ScanInput{TableName: &s.historyTable})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("scan match history %s: %w", s.historyTable, err)
		}
		for _, item := range page.Items {
			if err := fn(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// EnsureTables creates the watches and match-history tables if they don't yet
// exist, then waits until both are ACTIVE. It is idempotent: existing tables are
// left untouched. This lets lagotto own its backend with zero manual setup (#12).
//
// Returns the names of any tables it created (empty if both already existed).
func (s *Store) EnsureTables(ctx context.Context) ([]string, error) {
	var created []string

	madeWatches, err := s.ensureTable(ctx, s.watchesTable, watchesTableSchema(s.watchesTable))
	if err != nil {
		return created, fmt.Errorf("ensure watches table %q: %w", s.watchesTable, err)
	}
	if madeWatches {
		created = append(created, s.watchesTable)
	}

	madeHistory, err := s.ensureTable(ctx, s.historyTable, historyTableSchema(s.historyTable))
	if err != nil {
		return created, fmt.Errorf("ensure history table %q: %w", s.historyTable, err)
	}
	if madeHistory {
		created = append(created, s.historyTable)
	}

	// Wait for any newly-created tables to become ACTIVE before returning, so a
	// subsequent write doesn't race table creation.
	waiter := dynamodb.NewTableExistsWaiter(s.client)
	for _, name := range created {
		if err := waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)}, 2*time.Minute); err != nil {
			return created, fmt.Errorf("wait for table %q to become active: %w", name, err)
		}
		// Enable DynamoDB TTL on ttl_timestamp so resolved watches (at expiry)
		// and match history (90-day retention) age out on their own — the basis
		// for the account self-cleaning once activity stops (#12).
		if err := s.enableTTL(ctx, name); err != nil {
			return created, fmt.Errorf("enable TTL on %q: %w", name, err)
		}
	}
	return created, nil
}

// EnsureScheduledTable creates the scheduled-launches table (idempotent), waits
// for it to become ACTIVE, and enables TTL on ttl_timestamp. Returns the name if
// it was created, or "" if it already existed (#49).
func (s *Store) EnsureScheduledTable(ctx context.Context) (string, error) {
	made, err := s.ensureTable(ctx, s.scheduledTable, scheduledTableSchema(s.scheduledTable))
	if err != nil {
		return "", fmt.Errorf("ensure scheduled-launches table %q: %w", s.scheduledTable, err)
	}
	if !made {
		return "", nil
	}
	waiter := dynamodb.NewTableExistsWaiter(s.client)
	if err := waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(s.scheduledTable)}, 2*time.Minute); err != nil {
		return s.scheduledTable, fmt.Errorf("wait for table %q to become active: %w", s.scheduledTable, err)
	}
	if err := s.enableTTL(ctx, s.scheduledTable); err != nil {
		return s.scheduledTable, fmt.Errorf("enable TTL on %q: %w", s.scheduledTable, err)
	}
	return s.scheduledTable, nil
}

// enableTTL turns on DynamoDB TTL for the ttl_timestamp attribute. Idempotent:
// a table that already has TTL enabled is left as-is.
func (s *Store) enableTTL(ctx context.Context, name string) error {
	desc, err := s.client.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: aws.String(name)})
	if err == nil && desc.TimeToLiveDescription != nil {
		switch desc.TimeToLiveDescription.TimeToLiveStatus {
		case types.TimeToLiveStatusEnabled, types.TimeToLiveStatusEnabling:
			return nil
		}
	}
	_, err = s.client.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
		TableName: aws.String(name),
		TimeToLiveSpecification: &types.TimeToLiveSpecification{
			Enabled:       aws.Bool(true),
			AttributeName: aws.String("ttl_timestamp"),
		},
	})
	if err != nil {
		// Substrate / some emulators don't implement UpdateTimeToLive; treat as
		// non-fatal so table creation still succeeds.
		var notImpl *types.ResourceInUseException
		if errors.As(err, &notImpl) {
			return nil
		}
		return err
	}
	return nil
}

// TablesEmpty reports whether the watches, history and scheduled-launches
// tables all contain zero items; the poller-control item (#323) does not
// count. Used to decide when the account can be auto-torn-down (no litter).
func (s *Store) TablesEmpty(ctx context.Context) (bool, error) {
	nonEmpty, err := s.nonEmptyTables(ctx, true)
	return len(nonEmpty) == 0 && err == nil, err
}

// NonEmptyTables returns the names of lagotto's tables that still hold at least
// one item, in the order watches, history, scheduled launches. A missing table
// is trivially empty. `lagotto teardown` uses it to say which table blocks it.
func (s *Store) NonEmptyTables(ctx context.Context) ([]string, error) {
	return s.nonEmptyTables(ctx, false)
}

// nonEmptyTables scans each table for one item. With stopAtFirst it returns as
// soon as any table has one.
func (s *Store) nonEmptyTables(ctx context.Context, stopAtFirst bool) ([]string, error) {
	var nonEmpty []string
	for _, name := range s.tableNames() {
		// Follow pages rather than trusting the first (#181): this answer
		// decides whether the account is torn down, so "empty" must mean the
		// whole table was read and nothing was found.
		in := &dynamodb.ScanInput{
			TableName: aws.String(name),
			Limit:     aws.Int32(1),
			Select:    types.SelectCount,
		}
		if name == s.watchesTable {
			// The poller-control item (#323) is not a record: a table holding
			// only it is empty.
			in.FilterExpression = aws.String("watch_id <> :ctl")
			in.ExpressionAttributeValues = map[string]types.AttributeValue{":ctl": avS(PollerControlKey)}
		}
		found, err := scanFindsAny(ctx, s.client, in)
		if err != nil {
			var notFound *types.ResourceNotFoundException
			if errors.As(err, &notFound) {
				continue // a missing table is trivially empty
			}
			return nonEmpty, fmt.Errorf("scan %q: %w", name, err)
		}
		if found {
			nonEmpty = append(nonEmpty, name)
			if stopAtFirst {
				return nonEmpty, nil
			}
		}
	}
	return nonEmpty, nil
}

// tableNames lists every table lagotto creates: watches, history, scheduled
// launches. Every reader of "all of lagotto's tables" goes through it, so a
// table cannot again be created by one command and missed by its deleter (#250).
func (s *Store) tableNames() []string {
	return []string{s.watchesTable, s.historyTable, s.scheduledTable}
}

// TableTeardown is what DeleteTables did with each of lagotto's tables.
type TableTeardown struct {
	// Deleted holds the tables DeleteTable was called on.
	Deleted []string
	// Absent holds the tables that did not exist (nothing to do).
	Absent []string
	// Unmanaged holds tables that exist but were left in place because they
	// are not lagotto's ([IsLagottoTable]): not tagged
	// spore-host:managed-by=lagotto, or tagged spore-host:role=service.
	Unmanaged []string
}

// DeleteTables removes lagotto's tables. Used by the explicit `lagotto
// teardown` command (user opted in). Idempotent: already-absent tables are
// reported in Absent, not as errors.
//
// A table is deleted only when it is lagotto's by its tags ([IsLagottoTable]:
// tagged spore-host:managed-by=lagotto, and not spore-host:role=service);
// one that only has lagotto's name is left in place and reported in
// Unmanaged (lagotto#329). Every lagotto since #324 creates its tables with
// the tag, and `lagotto setup` and `lagotto deploy` add it to the tables an
// older lagotto made, a CloudFormation stack's included (EnsureTableTags).
// Before, the watches and history tables were deleted by name alone, so a
// table of that name someone else made, the infra account's live service
// tables among them, was deleted too. A tag that cannot be read is an error
// naming the table, not a silent skip (#250).
func (s *Store) DeleteTables(ctx context.Context) (TableTeardown, error) {
	var res TableTeardown
	for _, name := range s.tableNames() {
		outcome, err := s.deleteTable(ctx, name)
		if err != nil {
			return res, err
		}
		switch outcome {
		case TableDeleted:
			res.Deleted = append(res.Deleted, name)
		case TableAbsent:
			res.Absent = append(res.Absent, name)
		case TableUnmanaged:
			res.Unmanaged = append(res.Unmanaged, name)
		}
	}
	return res, nil
}

// TableOutcome is what DeleteTable did with one table.
type TableOutcome string

// TableOutcome values, as in TableTeardown.
const (
	TableDeleted   TableOutcome = "deleted"
	TableAbsent    TableOutcome = "absent"
	TableUnmanaged TableOutcome = "unmanaged"
)

// DeleteTable deletes one of lagotto's tables (`lagotto teardown --plan`,
// #325), with the rules DeleteTables applies to it: only when it is lagotto's
// by its tags ([IsLagottoTable], else TableUnmanaged), and an absent table
// (or one already being deleted) is TableAbsent. A name that is not one of
// this store's three tables is an error: it is not lagotto's to delete.
func (s *Store) DeleteTable(ctx context.Context, name string) (TableOutcome, error) {
	for _, n := range s.tableNames() {
		if n == name {
			return s.deleteTable(ctx, name)
		}
	}
	return "", fmt.Errorf("delete table %q: not one of lagotto's tables (%s)", name, strings.Join(s.tableNames(), ", "))
}

func (s *Store) deleteTable(ctx context.Context, name string) (TableOutcome, error) {
	present, have, err := s.tableOwnership(ctx, name)
	if err != nil {
		return "", err
	}
	if !present {
		return TableAbsent, nil
	}
	if !IsLagottoTable(have) {
		return TableUnmanaged, nil
	}
	_, err = s.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	if err != nil {
		var notFound *types.ResourceNotFoundException
		if errors.As(err, &notFound) || tableBeingDeleted(err) {
			return TableAbsent, nil
		}
		return "", fmt.Errorf("delete table %q: %w", name, err)
	}
	return TableDeleted, nil
}

// DeleteManagedTables deletes only tables that are lagotto's ([IsLagottoTable])
// and tagged as CLI-managed (lagotto:managed=cli). CloudFormation-managed
// tables lack the second tag and are left untouched, so the lambda's
// automatic teardown never causes stack drift or trips on missing
// control-plane IAM; the first is what makes a table lagotto's at all
// (lagotto#329). Returns the names actually deleted.
func (s *Store) DeleteManagedTables(ctx context.Context) ([]string, error) {
	var deleted []string
	for _, name := range s.tableNames() {
		managed, err := s.isManaged(ctx, name)
		if err != nil {
			return deleted, err
		}
		if !managed {
			continue // CFN-managed or absent — don't touch
		}
		_, err = s.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
		if err != nil {
			var notFound *types.ResourceNotFoundException
			if errors.As(err, &notFound) {
				continue
			}
			return deleted, fmt.Errorf("delete table %q: %w", name, err)
		}
		deleted = append(deleted, name)
	}
	return deleted, nil
}

// isManaged reports whether the named table is lagotto's ([IsLagottoTable])
// and carries the lagotto:managed=cli tag. A missing table returns false
// (nothing to delete). Tags that cannot be read also return false: the
// poller's automatic teardown must never delete something it cannot confirm
// it owns.
func (s *Store) isManaged(ctx context.Context, name string) (bool, error) {
	_, have, err := s.tableOwnership(ctx, name)
	if errors.Is(err, errTagsUnreadable) {
		return false, nil
	}
	return IsLagottoTable(have) && have[aws.ToString(managedTag.Key)] == aws.ToString(managedTag.Value), err
}

// IsLagottoTable reports whether a table's tags say it is lagotto's: tagged
// spore-host:managed-by=lagotto, and not spore-host:role=service, which marks
// spore.host's own live service (lagotto#329). Its name, one of lagotto's,
// says nothing: the infra account's service tables have those names.
func IsLagottoTable(t map[string]string) bool {
	return tags.IsManagedBy(t, tags.ToolLagotto) && !tags.IsService(t)
}

// errTagsUnreadable marks a tableOwnership failure to list a table's tags.
var errTagsUnreadable = errors.New("could not read the table's tags")

// tableOwnership reports whether the named table exists, and its tags. A
// missing table is (false, nil, nil); one whose ARN DescribeTable did not
// give has no tags to read. A ListTagsOfResource failure wraps
// errTagsUnreadable.
func (s *Store) tableOwnership(ctx context.Context, name string) (present bool, have map[string]string, err error) {
	desc, err := s.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
	if err != nil {
		var notFound *types.ResourceNotFoundException
		if errors.As(err, &notFound) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("describe table %q: %w", name, err)
	}
	if desc.Table == nil || desc.Table.TableArn == nil {
		return true, nil, nil
	}
	have, err = s.allTableTags(ctx, desc.Table.TableArn)
	if err != nil {
		return true, nil, fmt.Errorf("table %q: %w: %w", name, errTagsUnreadable, err)
	}
	return true, have, nil
}

// ensureTable creates one table if it does not already exist. Returns true if it
// created the table, false if it already existed.
func (s *Store) ensureTable(ctx context.Context, name string, input *dynamodb.CreateTableInput) (bool, error) {
	_, err := s.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
	if err == nil {
		return false, nil // already exists
	}
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		return false, fmt.Errorf("describe table: %w", err)
	}

	// Created with every tag (#324), so it is never untagged, not even for
	// the moment between a create and a later tag call.
	in := *input
	in.Tags = dynamodbtags.FromMap(s.tableTags())
	if _, err := s.client.CreateTable(ctx, &in); err != nil {
		// Tolerate a concurrent creator (another lagotto invocation racing us).
		var inUse *types.ResourceInUseException
		if errors.As(err, &inUse) {
			return false, nil
		}
		return false, fmt.Errorf("create table: %w", err)
	}
	return true, nil
}

// managedTag marks a table as created by the lagotto CLI (as opposed to the
// CloudFormation stack). It is not ownership (spore-host:managed-by=lagotto
// is, IsLagottoTable): auto-teardown deletes only tables carrying both, so it
// never destroys CFN-managed tables (which would cause stack drift and lacks
// the IAM the deployed lambda holds).
var managedTag = types.Tag{Key: aws.String("lagotto:managed"), Value: aws.String("cli")}

// watchesTableSchema returns the CreateTable input for the watches table:
// hash key watch_id, GSIs user_id-index and status-index.
func watchesTableSchema(name string) *dynamodb.CreateTableInput {
	return &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		Tags:        []types.Tag{managedTag},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("watch_id"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("user_id"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("status"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(OwnerIDAttr), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("watch_id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName:  aws.String("user_id-index"),
				KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("user_id"), KeyType: types.KeyTypeHash}},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName:  aws.String("status-index"),
				KeySchema:  []types.KeySchemaElement{{AttributeName: aws.String("status"), KeyType: types.KeyTypeHash}},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			ownerIndex(),
		},
	}
}

// historyTableSchema returns the CreateTable input for the match-history table:
// hash key watch_id, range key matched_at, GSI user_id-index.
func historyTableSchema(name string) *dynamodb.CreateTableInput {
	return &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		Tags:        []types.Tag{managedTag},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("watch_id"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("matched_at"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("user_id"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("watch_id"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("matched_at"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("user_id-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("user_id"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("matched_at"), KeyType: types.KeyTypeRange},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	}
}

func unmarshalMatches(items []map[string]types.AttributeValue) ([]MatchResult, error) {
	matches := make([]MatchResult, 0, len(items))
	for _, item := range items {
		var m MatchResult
		if err := attributevalue.UnmarshalMap(item, &m); err != nil {
			return nil, fmt.Errorf("unmarshal match: %w", err)
		}
		matches = append(matches, m)
	}
	return matches, nil
}

// tableBeingDeleted reports whether DeleteTable failed because an earlier delete
// of the same table is still in progress, so a re-run of teardown seconds after
// the first reports the table as absent instead of failing (#260).
func tableBeingDeleted(err error) bool {
	var inUse *types.ResourceInUseException
	return errors.As(err, &inUse) && strings.Contains(strings.ToLower(aws.ToString(inUse.Message)), "being deleted")
}
