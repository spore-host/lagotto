package idle

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/spore-host/libs/lifecycle"
)

// Mixed fleets (libs#96): an older lagotto's writes to the global item, as
// its libs (v0.55.0, v0.57.0) sent them, against this lagotto's actor.

// rawUpdate runs one UpdateItem on lagotto's item in scope, in the control
// region's table, as another client would.
func (w *awWorld) rawUpdate(t *testing.T, scope, upd, cond string, nm map[string]string, vals map[string]ddbtypes.AttributeValue) {
	t.Helper()
	in := &dynamodb.UpdateItemInput{
		TableName:                 aws.String(lifecycle.TableName),
		Key:                       map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: lifecycle.ItemKey(Tool, scope)}},
		UpdateExpression:          aws.String(upd),
		ExpressionAttributeNames:  nm,
		ExpressionAttributeValues: vals,
	}
	if cond != "" {
		in.ConditionExpression = aws.String(cond)
	}
	if _, err := w.tables[region].UpdateItem(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

func rawS(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
func rawN(v int64) ddbtypes.AttributeValue {
	return &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}
func rawTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// v055MarkActive is a libs v0.55.0 MarkActive (a creator of a lagotto that
// old): ACTIVE and epoch+1, with no time and no stamp, removing idleSince
// and a stale lease.
func (w *awWorld) v055MarkActive(t *testing.T, scope string) {
	t.Helper()
	w.rawUpdate(t, scope, "SET #state = :active, #epoch = if_not_exists(#epoch, :zero) + :one, #tool = :tool, #scope = :scope REMOVE #idleSince, #lease",
		"(attribute_not_exists(#lease) OR #lease.#heartbeat < :stale)",
		map[string]string{"#state": "state", "#epoch": "epoch", "#tool": "tool", "#scope": "scope", "#idleSince": "idleSince", "#lease": "lease", "#heartbeat": "heartbeat"},
		map[string]ddbtypes.AttributeValue{":active": rawS("ACTIVE"), ":zero": rawN(0), ":one": rawN(1), ":tool": rawS(string(Tool)),
			":scope": rawS(scope), ":stale": rawS(rawTime(w.clock().Add(-lifecycle.DefaultStaleAfter)))})
}

// v057IdleObserve is a libs v0.56.0 or v0.57.0 idle Observe's write: IDLE,
// idleSince if not set, the state and epoch stamped, marks and a stale lease
// removed, conditional on the epoch and lastActivityAt it read. It sets no
// lastActivityAt (the libs#96 bug: a v0.57.0 reader then dates the idleness
// from the last activity before the older creator's mark).
func (w *awWorld) v057IdleObserve(t *testing.T, scope string) {
	t.Helper()
	it, _, err := w.client("reader").Get(context.Background(), Tool, scope)
	if err != nil {
		t.Fatal(err)
	}
	nm := map[string]string{"#state": "state", "#idleSince": "idleSince", "#tool": "tool", "#scope": "scope", "#lease": "lease", "#epoch": "epoch",
		"#holds": "holds", "#heartbeat": "heartbeat", "#marks": "marks", "#stampState": "stampState", "#stampEpoch": "stampEpoch",
		"#lastActivityAt": "lastActivityAt"}
	vals := map[string]ddbtypes.AttributeValue{":idle": rawS("IDLE"), ":now": rawS(rawTime(w.clock())), ":tool": rawS(string(Tool)), ":scope": rawS(scope),
		":stale": rawS(rawTime(w.clock().Add(-lifecycle.DefaultStaleAfter))), ":stampState": rawS("IDLE"), ":szero": rawN(0),
		":epoch": rawN(it.Epoch), ":xlast": rawS(rawTime(it.LastActivityAt))}
	w.rawUpdate(t, scope, "SET #state = :idle, #idleSince = if_not_exists(#idleSince, :now), #tool = :tool, #scope = :scope, "+
		"#stampState = :stampState, #stampEpoch = if_not_exists(#epoch, :szero) REMOVE #lease, #marks",
		"#epoch = :epoch AND #lastActivityAt = :xlast AND attribute_not_exists(#holds) AND (attribute_not_exists(#lease) OR NOT (#lease.#heartbeat >= :stale))",
		nm, vals)
}

// TestAccountWideOlderCreatorThenIdle (libs#96, lagotto#328): the
// account-wide actor's grace-0 claim (ClaimIfUnchanged with the item it
// judged, accountwide.go's claimGlobal) is safe under libs v0.58.0. A
// creator of this lagotto marked the global scope and ended long ago; an
// older lagotto's creator (libs v0.55.0) marks it, recording no time; minutes
// later an idle Observe, this lagotto's or an older one's (libs v0.57.0),
// records it IDLE. The actor's judgment dates the idleness from that idle
// record, not from the last activity before the older creator's mark, so
// neither the last mile's reap nor its report claims, or would remove, the
// account-wide resources before the grace; a grace after the idle record,
// it does.
func TestAccountWideOlderCreatorThenIdle(t *testing.T) {
	ctx := context.Background()
	for name, idle := range map[string]func(w *awWorld){
		"this lagotto's idle Observe": func(w *awWorld) {
			if _, _, err := w.client("lagotto-poller/"+region).Observe(ctx, Tool, lifecycle.ScopeGlobal, false); err != nil {
				t.Fatal(err)
			}
		},
		"a libs v0.57.0 idle Observe": func(w *awWorld) { w.v057IdleObserve(t, lifecycle.ScopeGlobal) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newAWWorld(t)
			// A creator of this lagotto, long done: the item is stamped, its
			// last activity t0.
			deployer := w.client("deploy")
			token, err := Mark(ctx, deployer, lifecycle.ScopeGlobal, "deploy")
			if err != nil {
				t.Fatal(err)
			}
			if done, err := deployer.MarkDone(ctx, Tool, lifecycle.ScopeGlobal, token); !done || err != nil {
				t.Fatal(done, err)
			}
			w.advance(DefaultGrace + 6*time.Hour)

			// An older lagotto's creator marks it: in use, with no time.
			w.v055MarkActive(t, lifecycle.ScopeGlobal)
			if r := w.run(true, DefaultGrace); r.Outcome != AccountWideBlocked || !strings.Contains(strings.Join(r.Blockers, ";"), "ACTIVE from an older lagotto") {
				t.Fatalf("an older creator's ACTIVE: %+v\n%s", r, w.log())
			}

			// Minutes later it is recorded idle.
			w.advance(5 * time.Minute)
			recorded := w.clock()
			idle(w)
			w.advance(time.Minute)

			g, _ := w.global()
			if since := w.client("reader").IdleSince(g, CreatorMarkBound); !since.Equal(recorded) {
				t.Errorf("IdleSince = %v, want %v (the idle record, not the last activity before the older creator's mark)", since, recorded)
			}
			before := w.writes()
			for _, reap := range []bool{false, true} {
				if r := w.run(reap, DefaultGrace); r.Outcome != AccountWideWaiting || !strings.Contains(r.Why, "idle for 1m0s of its 24h0m0s grace") {
					t.Errorf("reap=%t, a minute after the idle record: %+v\n%s", reap, r, w.log())
				}
			}
			if g, _ := w.global(); g.Lease != nil || len(w.ev.list()) != 0 || w.writes() != before {
				t.Fatalf("claimed or deleted within the grace: lease %+v, deleted %v, %d write(s)", g.Lease, w.ev.list(), w.writes()-before)
			}

			// A grace after the idle record, the resources go.
			w.advance(DefaultGrace)
			if r := w.run(true, DefaultGrace); r.Outcome != AccountWideRemoved {
				t.Errorf("a grace after the idle record: %+v\n%s", r, w.log())
			}
			w.deleted(t, allAccountWide...)
		})
	}
}
