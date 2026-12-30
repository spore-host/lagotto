package managedtags

import (
	"strings"
	"testing"
	"time"

	"github.com/spore-host/libs/tags"
)

func TestInfrastructureAndWorkload(t *testing.T) {
	now := time.Date(2026, 11, 16, 1, 2, 3, 0, time.UTC)
	s := Infrastructure("us-east-1", "AIDAEXAMPLE", ComponentPoller, now)
	want := map[string]string{
		tags.ManagedBy: "lagotto", tags.Scope: "us-east-1", tags.Created: "2026-11-16T01:02:03Z",
		tags.Schema: "1", tags.Owner: "AIDAEXAMPLE", tags.Component: "capacity-poller",
	}
	if len(s) != len(want) {
		t.Fatalf("Infrastructure = %v, want %v (and no %s: it is reserved for spore.host's own service)", s, want, tags.Role)
	}
	for k, v := range want {
		if s[k] != v {
			t.Errorf("Infrastructure[%q] = %q, want %q", k, s[k], v)
		}
	}
	w := Workload("eu-west-1", "", now)
	if w[tags.Role] != "" || w[tags.ManagedBy] != "lagotto" || w[tags.Scope] != "eu-west-1" {
		t.Errorf("Workload = %v", w)
	}
	if _, ok := w[tags.Owner]; ok {
		t.Errorf("empty owner was written: %v", w)
	}
}

func TestConverge(t *testing.T) {
	desired := Infrastructure("us-east-1", "AIDANEW", ComponentAlerts, time.Unix(2000, 0))
	desired["Environment"] = "staging"

	// A resource with none of the tags gets all of them.
	if got := Converge(nil, desired); len(got) != len(desired) {
		t.Errorf("Converge(nil) = %v, want every desired tag", got)
	}

	// created and owner already set are kept; a changed Environment is written.
	existing := Infrastructure("us-east-1", "AIDAOLD", ComponentAlerts, time.Unix(1000, 0))
	existing["Environment"] = "production"
	existing["unrelated"] = "x"
	got := Converge(existing, desired)
	if len(got) != 1 || got["Environment"] != "staging" {
		t.Errorf("Converge = %v, want only Environment=staging", got)
	}

	// Steady state: nothing to write.
	if got := Converge(desired, desired); got != nil {
		t.Errorf("Converge(steady) = %v, want nil", got)
	}

	// An empty created on the resource is replaced.
	existing[tags.Created] = ""
	if got := Converge(existing, desired); got[tags.Created] == "" {
		t.Errorf("Converge did not replace an empty %s: %v", tags.Created, got)
	}
}

func TestWithDoesNotModifyArguments(t *testing.T) {
	a := map[string]string{"a": "1"}
	b := map[string]string{"b": "2", "a": "3"}
	got := With(a, b)
	if got["a"] != "3" || got["b"] != "2" || a["a"] != "1" || len(a) != 1 {
		t.Errorf("With = %v, a = %v", got, a)
	}
}

func TestStamp(t *testing.T) {
	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	s := Stamp{Owner: "AIDAX", Now: func() time.Time { return at }}
	if got := s.Infrastructure("global", ComponentCLIPolicy); got[tags.Created] != "2026-03-04T05:06:07Z" || got[tags.Owner] != "AIDAX" || (got[tags.Role] != "" || got[tags.Component] == "") {
		t.Errorf("Infrastructure = %v", got)
	}
	if got := s.Workload("us-east-1"); got[tags.Role] != "" || got[tags.Scope] != "us-east-1" {
		t.Errorf("Workload = %v", got)
	}
	if FirstStamp(nil).Owner != "" || FirstStamp([]Stamp{s}).Owner != "AIDAX" {
		t.Error("FirstStamp")
	}
	if _, ok := tags.CreatedAt(Stamp{}.Workload("r")); !ok {
		t.Error("the zero Stamp has no created time")
	}
}

// TestConvergeNeverClaimsAnotherToolsResource: a spore-host:managed-by naming
// another tool is never rewritten to lagotto, nor anything else added
// (lagotto#341).
func TestConvergeNeverClaimsAnotherToolsResource(t *testing.T) {
	desired := Infrastructure("global", "AIDAX", ComponentInstanceRole, time.Unix(0, 0))
	if got := Converge(map[string]string{tags.ManagedBy: "spawn"}, desired); got != nil {
		t.Errorf("Converge over spawn's managed-by = %v, want nil", got)
	}
	// lagotto's own managed-by, or none, still converges.
	if got := Converge(map[string]string{tags.ManagedBy: "lagotto"}, desired); len(got) == 0 || got[tags.ManagedBy] != "" {
		t.Errorf("Converge over lagotto's = %v", got)
	}
	// A desired set without managed-by is not judged.
	if got := Converge(map[string]string{tags.ManagedBy: "spawn"}, map[string]string{"Environment": "x"}); got["Environment"] != "x" {
		t.Errorf("Converge without managed-by = %v", got)
	}
}

// TestConvergeNeverClaimsTheService (lagotto#329): a resource tagged
// spore-host:role=service is spore.host's own live service's (the infra
// account's service tables have lagotto's table names), so setup and deploy,
// finding it by name, tag nothing on it: not with lagotto's managed-by, nor
// with anything else, whatever managed-by it has.
func TestConvergeNeverClaimsTheService(t *testing.T) {
	desired := Infrastructure("us-east-1", "AIDAX", ComponentStore, time.Unix(0, 0))
	for _, existing := range []map[string]string{
		{tags.Role: tags.RoleService},
		{tags.Role: tags.RoleService, tags.Component: "lagotto-tables", "lagotto:managed": "cli"},
		{tags.Role: tags.RoleService, tags.ManagedBy: "lagotto"},
	} {
		if got := Converge(existing, desired); got != nil {
			t.Errorf("Converge(%v) = %v, want nil", existing, got)
		}
	}
	// Any other role is no bar.
	if got := Converge(map[string]string{tags.Role: "worker"}, desired); got[tags.ManagedBy] != "lagotto" {
		t.Errorf("Converge over another role = %v", got)
	}
}

func TestForeignOwner(t *testing.T) {
	for _, c := range []struct {
		tags         map[string]string
		owner, mgdBy string
	}{
		{nil, "", ""},
		{map[string]string{"lagotto:managed": "instance-profile"}, "", ""},
		{map[string]string{tags.ManagedBy: "lagotto"}, "", ""},
		{map[string]string{tags.ManagedBy: "calque"}, "calque", "calque"},
		{map[string]string{"spawn:managed": "true"}, "spawn", ""},
		{map[string]string{"spawn:managed": "false"}, "", ""},
		{map[string]string{"spawn:created-by": "spawn"}, "spawn", ""},
		// lagotto#341's profile, lagotto's tags and spawn's: managed-by is
		// the claim (lagotto#419, libs#87).
		{map[string]string{tags.ManagedBy: "lagotto", "spawn:managed": "true"}, "", ""},
		{map[string]string{tags.ManagedBy: "lagotto", "spawn:created-by": "x", "calque:managed": "true"}, "", ""},
		// With no managed-by, every legacy tag claims; lagotto's own is no bar.
		{map[string]string{"calque:managed": "true"}, "calque", ""},
		{map[string]string{"lagotto:managed": "instance-profile", "spawn:managed": "true"}, "spawn", ""},
		{map[string]string{tags.ManagedBy: "", "spawn:managed": "true"}, "spawn", ""},
		{map[string]string{tags.ManagedBy: string(tags.ToolShared)}, string(tags.ToolShared), string(tags.ToolShared)},
	} {
		if got := ForeignOwner(c.tags); got != c.owner {
			t.Errorf("ForeignOwner(%v) = %q, want %q", c.tags, got, c.owner)
		}
		if got := ForeignManagedBy(c.tags); got != c.mgdBy {
			t.Errorf("ForeignManagedBy(%v) = %q, want %q", c.tags, got, c.mgdBy)
		}
	}
}

// TestLegacySpawnKeys (lagotto#409): only a resource tagged
// spore-host:managed-by=lagotto yields spawn's legacy IAM keys, and then
// exactly those it carries, in a fixed order. Another tool's, spore.host's
// shared, and one with no managed-by yield none.
func TestLegacySpawnKeys(t *testing.T) {
	legacy := map[string]string{
		"spawn:managed": "true", "spawn:created-by": "spawn",
		"spawn:created-at": "2026-11-13T18:59:19Z", "spawn:created": "2026-11-13T18:59:19Z",
	}
	for _, c := range []struct {
		name string
		tags map[string]string
		want string
	}{
		{"lagotto's, all four", With(legacy, map[string]string{tags.ManagedBy: "lagotto", "spawn:last-launch": "kept", "cost-center": "ml"}),
			"spawn:managed,spawn:created-by,spawn:created-at,spawn:created"},
		{"lagotto's, two", map[string]string{tags.ManagedBy: "lagotto", "spawn:created": "x", "spawn:managed": "false"},
			"spawn:managed,spawn:created"},
		{"lagotto's, clean", map[string]string{tags.ManagedBy: "lagotto", "lagotto:managed": "instance-profile"}, ""},
		{"another tool's", With(legacy, map[string]string{tags.ManagedBy: "calque"}), ""},
		{"spawn's", With(legacy, map[string]string{tags.ManagedBy: "spawn"}), ""},
		{"shared", With(legacy, map[string]string{tags.ManagedBy: string(tags.ToolShared)}), ""},
		{"no managed-by", With(legacy, map[string]string{"lagotto:managed": "instance-profile"}), ""},
		{"nil", nil, ""},
	} {
		got := LegacySpawnKeys(c.tags)
		if strings.Join(got, ",") != c.want || (c.want == "" && got != nil) {
			t.Errorf("%s: LegacySpawnKeys = %v, want [%s]", c.name, got, c.want)
		}
	}
}

func TestIsLagottosAndNotLagottos(t *testing.T) {
	cases := []struct {
		name string
		tags map[string]string
		ours bool
		why  string // a substring of NotLagottos; "" when ours
	}{
		{"managed-by lagotto", map[string]string{tags.ManagedBy: "lagotto"}, true, ""},
		{"with the legacy marker too", map[string]string{tags.ManagedBy: "lagotto", "lagotto:managed": "cli"}, true, ""},
		{"no tags", nil, false, "not tagged " + tags.ManagedBy + "=lagotto"},
		{"legacy marker only", map[string]string{"lagotto:managed": "cli"}, false, "not tagged " + tags.ManagedBy + "=lagotto"},
		{"another tool's", map[string]string{tags.ManagedBy: "spawn"}, false, "names spawn, not lagotto"},
		{"the service", map[string]string{tags.ManagedBy: "lagotto", tags.Role: tags.RoleService}, false, tags.Role + "=" + tags.RoleService},
		{"the service, untagged otherwise", map[string]string{tags.Role: tags.RoleService}, false, tags.Role + "=" + tags.RoleService},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := IsLagottos(c.tags); got != c.ours {
				t.Errorf("IsLagottos(%v) = %v, want %v", c.tags, got, c.ours)
			}
			why := NotLagottos(c.tags)
			if c.ours {
				if why != "" {
					t.Errorf("NotLagottos(%v) = %q, want \"\" for a resource that is lagotto's", c.tags, why)
				}
				return
			}
			if !strings.Contains(why, c.why) {
				t.Errorf("NotLagottos(%v) = %q, want it to contain %q", c.tags, why, c.why)
			}
		})
	}
}
