// Package managedtags is how lagotto tags what it creates (lagotto#324), so
// leave-no-trace cleanup (spore-host/spore-host#752) can find every resource
// lagotto made and nothing it did not.
//
// # The keys
//
// Every resource lagotto creates carries the spore.host tags from
// github.com/spore-host/libs/tags: spore-host:managed-by=lagotto (the uniform
// key cleanup selects on), spore-host:scope, spore-host:created,
// spore-host:schema and, where the caller's principal id is cheaply at hand,
// spore-host:owner. Scope is the region for a regional resource and "global"
// for an IAM one ([ScopeGlobal]).
//
// The infrastructure a deployment runs on (the poller Lambda, its log group,
// roles, topic, schedule group, tables, artifact bucket, the CLI-user policy
// and lagotto's instance role) also carries a spore-host:component naming its
// part ([Infrastructure]). What the poller makes for a user's watch (an
// instance, a capacity reservation, a SageMaker job) carries none ([Workload]).
//
// # No spore-host:role
//
// lagotto never writes spore-host:role. Its value "service" is reserved for
// spore.host's own live service in the infra account (spore-host#750): every
// automated cleanup role is denied on resources carrying it and teardown
// refuses them. lagotto's deployment is tool infrastructure in the user's
// account that lagotto's own idle teardown (lagotto#326) must be able to
// delete, so it must not carry it.
//
// # Ownership
//
// spore-host:managed-by=lagotto is the only thing that makes a resource
// lagotto's (lagotto#329, [IsLagottos]): lagotto's footprint, every teardown
// planned from it, `lagotto deploy --teardown`, `lagotto cancel` and `setup
// --revoke-instance-role` (lagotto#412) attribute by it, never by a name and
// never by lagotto:managed alone. A resource tagged spore-host:role=service
// is never lagotto's, and is never tagged by [Converge].
//
// # lagotto:managed
//
// lagotto:managed is the older, per-resource marker. It is not ownership,
// but code still matches on its exact values as a second condition, so they
// are kept where they are and never added anywhere new:
//
//   - "cli": created by the lagotto CLI (the three DynamoDB tables, the
//     artifact bucket, the poller log group, the lagotto-cli-user policy).
//     The artifact bucket's deleter (also with spore-host:managed-by=lagotto,
//     lagotto#412), the policy's, and the poller's AUTO_DELETE_TABLES (also
//     with spore-host:managed-by=lagotto) delete only what carries it;
//     `teardown` deletes a table only when it is tagged
//     spore-host:managed-by=lagotto.
//   - "true": created by the poller at runtime (capacity reservations,
//     SageMaker jobs). `lagotto cancel` releases only a reservation that
//     carries it and is tagged spore-host:managed-by=lagotto (lagotto#412).
//   - "instance-profile": an instance profile (and lagotto's own instance
//     role) that `setup` created. The instance-profile deleters require it;
//     the one `setup --revoke-instance-role` runs also requires
//     spore-host:managed-by=lagotto (lagotto#412).
//
// spore-host:managed-by=lagotto is set on all of those and on everything
// that has no lagotto:managed tag at all (the SNS topic, the Lambda, the
// poller's IAM roles, the schedule group).
package managedtags

import (
	"time"

	"github.com/spore-host/libs/tags"
)

// ScopeGlobal is the scope of an IAM resource, which belongs to no region.
const ScopeGlobal = "global"

// Components of the deployment, the spore-host:component value on each
// service resource.
const (
	ComponentPoller       = "capacity-poller"
	ComponentAlerts       = "alerts"
	ComponentStore        = "store"
	ComponentArtifacts    = "artifacts"
	ComponentCLIPolicy    = "cli-policy"
	ComponentInstanceRole = "instance-role"
)

// Workload is the spore.host tag set for something the poller creates for a
// watch: spore-host:managed-by=lagotto and the rest of tags.For, with no role.
// An empty owner is omitted.
func Workload(scope, owner string, now time.Time) map[string]string {
	return tags.For(tags.ToolLagotto, scope, now, owner)
}

// Infrastructure is the spore.host tag set for a piece of a lagotto
// deployment: [Workload]'s tags plus spore-host:component=component. It never
// carries spore-host:role (see the package documentation).
func Infrastructure(scope, owner, component string, now time.Time) map[string]string {
	m := Workload(scope, owner, now)
	if component != "" {
		m[tags.Component] = component
	}
	return m
}

// With returns a new map holding base and then extra (extra wins on a key
// both have). Neither argument is modified.
func With(base map[string]string, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// sticky are the keys whose first value is kept: when the resource was
// created and who created it do not change when somebody else re-runs setup
// or deploy later.
var sticky = map[string]bool{tags.Created: true, tags.Owner: true}

// Converge returns the tags to write so a resource that has existing ends up
// carrying desired: every desired key whose value differs, except that a
// spore-host:created or spore-host:owner already on the resource is kept. A
// resource that already has everything yields nil, so the caller can skip the
// write. existing may be nil.
//
// It is how setup and deploy back-fill the spore.host tags onto a resource an
// older lagotto created: the resource gets them all, and its spore-host:created
// says when lagotto first tagged it.
//
// It never claims another tool's resource: when existing has a
// spore-host:managed-by naming a tool other than the one desired names, it
// returns nil, so spore-host:managed-by (and the rest) is never rewritten to
// lagotto over another tool's claim (lagotto#341). Callers that must also
// respect another tool's legacy ownership tags check [ForeignOwner] first.
//
// Nor does it claim spore.host's own live service's: a resource tagged
// spore-host:role=service yields nil, whatever its name (lagotto#329). The
// infra account's service tables have lagotto's table names, and setup or
// deploy finding them by name would otherwise tag them lagotto's.
func Converge(existing, desired map[string]string) map[string]string {
	if tags.IsService(existing) {
		return nil
	}
	if want := desired[tags.ManagedBy]; want != "" {
		if cur := existing[tags.ManagedBy]; cur != "" && cur != want {
			return nil
		}
	}
	var out map[string]string
	for k, v := range desired {
		cur, ok := existing[k]
		if ok && (cur == v || (sticky[k] && cur != "")) {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[k] = v
	}
	return out
}

// IsLagottos reports whether t says a resource is lagotto's: tagged
// spore-host:managed-by=lagotto, and not spore-host:role=service, which marks
// spore.host's own live service (lagotto#329). A name, one of lagotto's, says
// nothing, and nor does a legacy tag (lagotto:managed, spawn:managed). Every
// path that deletes or releases what lagotto made decides by it: the
// footprint and its teardowns, `lagotto teardown`'s tables, and `deploy
// --teardown`, `lagotto cancel` and `setup --revoke-instance-role`
// (lagotto#412).
func IsLagottos(t map[string]string) bool {
	return tags.IsManagedBy(t, tags.ToolLagotto) && !tags.IsService(t)
}

// NotLagottos says why t does not make a resource lagotto's ([IsLagottos]),
// as a clause ("it is not tagged ..."), or "" when it does.
func NotLagottos(t map[string]string) string {
	switch {
	case tags.IsService(t):
		return "it is tagged " + tags.Role + "=" + tags.RoleService + ", so it is part of spore.host's own service, never lagotto's"
	case ForeignManagedBy(t) != "":
		return "its " + tags.ManagedBy + " tag names " + ForeignManagedBy(t) + ", not lagotto"
	case !tags.IsManagedBy(t, tags.ToolLagotto):
		return "it is not tagged " + tags.ManagedBy + "=" + string(tags.ToolLagotto) + ", so only its name is lagotto's (lagotto#329)"
	}
	return ""
}

// Stamp is who creates a resource and when, for its spore-host:owner and
// spore-host:created tags. The zero Stamp omits the owner and uses the
// current time.
type Stamp struct {
	// Owner is the creating principal's aws:userid. Empty omits the tag.
	Owner string
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// FirstStamp returns the first of stamps, or the zero Stamp. It is how a
// function takes an optional trailing Stamp argument.
func FirstStamp(stamps []Stamp) Stamp {
	if len(stamps) > 0 {
		return stamps[0]
	}
	return Stamp{}
}

func (s Stamp) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Infrastructure is [Infrastructure] with the stamp's owner and time.
func (s Stamp) Infrastructure(scope, component string) map[string]string {
	return Infrastructure(scope, s.Owner, component, s.now())
}

// Workload is [Workload] with the stamp's owner and time.
func (s Stamp) Workload(scope string) map[string]string {
	return Workload(scope, s.Owner, s.now())
}

// The legacy ownership tags spawn stamps on what it creates (spawn pkg/aws
// buildIAMTags): spawn:managed=true and spawn:created-by=spawn.
const (
	spawnManagedKey   = "spawn:managed"
	spawnCreatedByKey = "spawn:created-by"
)

// spawnLegacyIAMKeys are the tags spawn's library (pkg/aws buildIAMTags)
// added to every IAM role and instance profile it created, for any caller,
// until spawn v0.186.0 (spawn#1800): its ownership claim, spawn:managed and
// spawn:created-by, and its creation stamps, spawn:created-at and
// spawn:created, which nothing reads on a resource spawn does not own.
var spawnLegacyIAMKeys = []string{spawnManagedKey, spawnCreatedByKey, "spawn:created-at", "spawn:created"}

// LegacySpawnKeys returns the keys of spawn's legacy IAM tags
// (spawn:managed, spawn:created-by, spawn:created-at, spawn:created) that t
// carries, in that order, when t is tagged spore-host:managed-by=lagotto,
// and nil otherwise (lagotto#409, step 3 of spore-host/libs#87).
//
// They are what lagotto removes from its own IAM role or instance profile:
// one created through spawn's CreateOrGetInstanceProfile before spawn
// v0.186.0 carries them beside lagotto's spore-host:managed-by, and so is
// claimed by two tools. A resource whose spore-host:managed-by names another
// tool, or that has none, keeps whatever spawn put on it: those keys are not
// lagotto's to remove.
func LegacySpawnKeys(t map[string]string) []string {
	if !tags.IsManagedBy(t, tags.ToolLagotto) {
		return nil
	}
	var keys []string
	for _, k := range spawnLegacyIAMKeys {
		if _, ok := t[k]; ok {
			keys = append(keys, k)
		}
	}
	return keys
}

// ForeignManagedBy returns the tool a spore-host:managed-by on t names when
// that is not lagotto, or "".
func ForeignManagedBy(t map[string]string) string {
	if v := t[tags.ManagedBy]; v != "" && v != string(tags.ToolLagotto) {
		return v
	}
	return ""
}

// ForeignOwner returns the other tool that claims t, or "" when none does,
// by the suite-wide claim rule (libs tags.ClaimedByOther, libs#87): a
// non-empty spore-host:managed-by is the only claim, so one naming another
// tool (spore-host's shared tool included) makes t that tool's, and one
// naming lagotto makes it lagotto's whatever legacy tags sit beside it.
// Only on a resource with no managed-by do legacy ownership tags claim it:
// spawn's spawn:managed=true or spawn:created-by, calque's
// calque:managed=true (lagotto#419; lagotto#341 counted spawn's pair even
// beside managed-by=lagotto).
//
// A resource another tool claims is never claimed by lagotto (no lagotto
// ownership tag is added to it) and never deleted by lagotto. It only ever
// counts against lagotto: no legacy tag makes anything lagotto's
// (lagotto#329).
//
// One caveat: spawn's library stamped its legacy tags on everything it
// created for any caller until spawn v0.186.0, so what lagotto created
// through spawn's CreateOrGetInstanceProfile before it tagged
// spore-host:managed-by may carry spawn's pair and no managed-by. lagotto's
// own fixed-name instance role and profile (which spawn never creates for
// itself) are judged by [ForeignManagedBy] alone for that reason, so that
// setup can back-fill them. `lagotto setup` removes those tags from what is
// tagged spore-host:managed-by=lagotto ([LegacySpawnKeys], lagotto#409).
func ForeignOwner(t map[string]string) string {
	if other, _, ok := tags.ClaimedByOther(t, tags.ToolLagotto); ok {
		return string(other)
	}
	return ""
}
