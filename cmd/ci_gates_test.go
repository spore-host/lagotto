package cmd

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The formatting gate is wiring, not code: a Makefile target plus a CI step. Both
// halves are trivially deletable and their absence is silent — the tree just
// starts drifting again, and nobody notices until an unrelated PR picks up a
// reformatting diff. That is exactly how 7 files sat unformatted on main (#122).
// These tests make removing the gate fail a test instead.

// TestFormatGateReportsRatherThanRewrites guards the distinction the gate rests
// on. `gofmt -w` mutates the tree and exits 0 — it can never fail a build. Only
// `gofmt -l`/`-d` reports. If check-fmt were "fixed" to write files, CI would go
// green on a dirty tree forever, which is indistinguishable from having no gate.
func TestFormatGateReportsRatherThanRewrites(t *testing.T) {
	body, ok := makeTarget(t, "check-fmt")
	if !ok {
		t.Fatal("the Makefile has no check-fmt target; CI's format gate calls it")
	}
	if !strings.Contains(body, "gofmt -l") {
		t.Error("check-fmt does not run 'gofmt -l'; it must LIST offenders to be able to fail")
	}
	// Look at commands only, not message text: the recipe's error message tells
	// the reader to "run 'gofmt -w' on them", which is advice, not an invocation.
	if strings.Contains(unquote(body), "gofmt -w") {
		t.Error("check-fmt runs 'gofmt -w': that rewrites files and always exits 0, " +
			"so it reports success on a dirty tree. A gate must report, not fix.")
	}
	if !strings.Contains(body, "exit 1") {
		t.Error("check-fmt never exits non-zero, so CI can't fail on drift")
	}
}

// TestCIRunsTheFormatGate: the target only helps if CI calls it.
func TestCIRunsTheFormatGate(t *testing.T) {
	data, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	if !strings.Contains(string(data), "make check-fmt") {
		t.Error("the CI workflow does not run 'make check-fmt'; without it nothing " +
			"prevents unformatted code from reaching main (#99)")
	}
}

// TestCIGatesLint checks that CI runs `make lint` (so the repo's own golangci
// config, not a CI-only invocation, is what gates) with a golangci-lint whose
// version AND tarball hash are pinned, and that the Makefile's pin agrees with
// CI's. `make lint` existed for a long time with nothing running it, and
// findings accumulated on main until every PR's local run failed for unrelated
// reasons (#183; truffle#192 is the same story).
func TestCIGatesLint(t *testing.T) {
	data, err := os.ReadFile(dotGithub("workflows/ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	step, ok := workflowStep(string(data), "Lint gate")
	if !ok {
		t.Fatal("the CI workflow has no 'Lint gate' step; without it lint findings " +
			"accumulate on main unnoticed (#183)")
	}
	if !strings.Contains(step, "make lint") {
		t.Error("the Lint gate does not run 'make lint'")
	}
	install, ok := workflowStep(string(data), "Install golangci-lint")
	if !ok {
		t.Fatal("the CI workflow has no 'Install golangci-lint' step")
	}
	ver := regexp.MustCompile(`VER=(\d+\.\d+\.\d+)`).FindStringSubmatch(install)
	if ver == nil {
		t.Error("golangci-lint is not pinned to an exact version (VER=X.Y.Z)")
	}
	if !regexp.MustCompile(`SHA256=[0-9a-f]{64}`).MatchString(install) ||
		!strings.Contains(install, "sha256sum -c") {
		t.Error("the golangci-lint download is not verified against a pinned SHA256")
	}

	// The Makefile pin is what `make lint` warns against locally; if it drifts
	// from CI's, contributors are told to install a version CI doesn't run.
	mk, err := os.ReadFile(filepath.Join(repoRoot(), "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	mkVer := regexp.MustCompile(`(?m)^GOLANGCI_LINT_VERSION=(\S+)$`).FindSubmatch(mk)
	if mkVer == nil {
		t.Fatal("the Makefile does not pin GOLANGCI_LINT_VERSION")
	}
	if ver != nil && string(mkVer[1]) != ver[1] {
		t.Errorf("Makefile pins golangci-lint %s but CI installs %s; keep them in step",
			mkVer[1], ver[1])
	}

	// The default max-same-issues=3 hides repeats of the same message: main
	// reported 8 findings while really carrying 105 (#183). And the lambda is a
	// separate module that a root `golangci-lint run` never looks at.
	body, ok := makeTarget(t, "lint")
	if !ok {
		t.Fatal("the Makefile has no lint target; CI's Lint gate calls it")
	}
	if !strings.Contains(body, "--max-same-issues=0") {
		t.Error("make lint does not pass --max-same-issues=0, so repeated findings are hidden")
	}
	if !strings.Contains(body, "lambda/capacity-poller") {
		t.Error("make lint does not lint the lambda/capacity-poller module")
	}
}

// workflowStep returns the YAML block for the step named name: from its "- name:"
// line up to the next line at the same indentation starting a new list item.
func workflowStep(yaml, name string) (string, bool) {
	lines := strings.Split(yaml, "\n")
	start := -1
	var indent string
	for i, line := range lines {
		if strings.HasSuffix(strings.TrimSpace(line), "name: "+name) &&
			strings.HasPrefix(strings.TrimSpace(line), "- ") {
			start = i
			indent = line[:strings.Index(line, "- ")]
			break
		}
	}
	if start < 0 {
		return "", false
	}
	for i := start + 1; i < len(lines); i++ {
		if strings.HasPrefix(lines[i], indent+"- ") {
			return strings.Join(lines[start:i], "\n"), true
		}
	}
	return strings.Join(lines[start:], "\n"), true
}

// TestDeploymentDocCFNCapabilities gates the one documented command nothing else
// can check.
//
// DEPLOYMENT.md documents a raw `aws cloudformation deploy` for the optional IaC
// path. That command is not exercised by any test or CI job, so when #143 added
// CAPABILITY_NAMED_IAM and #145 removed the stack's IAM resources entirely, the
// documented `--capabilities CAPABILITY_IAM` silently became wrong — and shipped
// broken for two releases. A copy-pasted command that fails is the worst kind of
// doc bug: it looks like the tool is broken.
//
// The template needs CAPABILITY_AUTO_EXPAND (the AWS::Serverless transform) and no
// IAM capability at all, since it declares no IAM resources.
func TestDeploymentDocCFNCapabilities(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(repoRoot(), "DEPLOYMENT.md"))
	if err != nil {
		t.Fatalf("read DEPLOYMENT.md: %v", err)
	}
	doc := string(data)
	if !strings.Contains(doc, "aws cloudformation deploy") {
		t.Skip("DEPLOYMENT.md no longer documents a raw 'aws cloudformation deploy'; nothing to gate")
	}
	if !strings.Contains(doc, "--capabilities CAPABILITY_AUTO_EXPAND") {
		t.Error("the documented 'aws cloudformation deploy' does not pass " +
			"--capabilities CAPABILITY_AUTO_EXPAND; the AWS::Serverless transform " +
			"requires it and the command fails without it")
	}
	for _, wrong := range []string{"CAPABILITY_IAM", "CAPABILITY_NAMED_IAM"} {
		if strings.Contains(doc, "--capabilities "+wrong) {
			t.Errorf("the documented 'aws cloudformation deploy' passes --capabilities %s. "+
				"The template declares no IAM resources (both roles are CLI-owned since #146), "+
				"so no IAM capability applies and the command is wrong.", wrong)
		}
	}
	// The stale claim #155 was filed for. The roles are created by pkg/runtimeiam,
	// not by the stack, and a stack delete does not remove them.
	if strings.Contains(doc, "The stack creates a **minimal** execution role") {
		t.Error("DEPLOYMENT.md still claims the stack creates the poller execution role; " +
			"both roles have been CLI-owned (pkg/runtimeiam) since #146")
	}
}

// unquote strips single- and double-quoted spans from a shell recipe, leaving
// roughly the commands. Crude, but the question it answers is narrow: does the
// recipe RUN something, or merely mention it in a message?
func unquote(s string) string {
	var b strings.Builder
	var quote rune
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			}
		case r == '\'' || r == '"':
			quote = r
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// makeTarget returns the recipe lines of a Makefile target: everything after
// "<name>:" up to the next line that starts in column 0. Good enough for this
// Makefile's plain targets, and it deliberately excludes the comment block above
// the target so a mention in prose can't satisfy an assertion.
func makeTarget(t *testing.T, name string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile("../Makefile")
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	var body []string
	in := false
	for _, line := range strings.Split(string(data), "\n") {
		if in {
			// Recipe lines are tab-indented; a blank line or column-0 text ends it.
			if line == "" || !strings.HasPrefix(line, "\t") {
				break
			}
			body = append(body, line)
			continue
		}
		if strings.HasPrefix(line, name+":") {
			in = true
		}
	}
	return strings.Join(body, "\n"), in
}

// repoRoot is the repo root relative to this test's package directory.
func repoRoot() string { return ".." }

// dotGithub joins a path under the repo's .github directory.
func dotGithub(rel string) string { return filepath.Join(repoRoot(), ".github", rel) }

// TestDependabotCoversEveryAction is the other half of pinning actions to SHAs.
//
// A pin closes the mutable-tag hole but opens a staleness one: a SHA never moves,
// including past a security fix, and unlike `@v6` nothing updates it for you. So
// pinning is only safe if something bumps the pins — here, Dependabot. Nothing did
// before: `actions/checkout@v6` had already moved upstream while this repo went on
// pinning the older commit, silently.
//
// The check that matters is coverage: an ecosystem entry whose group patterns
// don't match an action leaves that action outside the grouped PR, silently. The
// pattern is "*" rather than "actions/*" precisely because the release-signing
// actions (goreleaser, cosign-installer, attest-build-provenance) aren't under
// actions/ — and those are the last ones that should quietly freeze.
func TestDependabotCoversEveryAction(t *testing.T) {
	data, err := os.ReadFile(dotGithub("dependabot.yml"))
	if err != nil {
		t.Fatalf("read dependabot.yml: %v (CI's actions are pinned to SHAs; without "+
			"Dependabot nothing ever bumps them)", err)
	}
	cfg, err := parseDependabot(data)
	if err != nil {
		t.Fatalf("dependabot.yml is not valid YAML: %v", err)
	}
	if cfg.Version != 2 {
		t.Errorf("dependabot.yml version = %d, want 2 (v1 is unsupported)", cfg.Version)
	}

	var patterns []string
	ok := false
	for _, u := range cfg.Updates {
		if u.Ecosystem != "github-actions" {
			continue
		}
		ok = true
		if dirs := u.dirs(); len(dirs) != 1 || dirs[0] != "/" {
			t.Errorf("the github-actions entry watches %v; workflows live in "+
				".github/workflows, which Dependabot finds via directory \"/\"", dirs)
		}
		for _, g := range u.Groups {
			patterns = append(patterns, g.Patterns...)
		}
	}
	if !ok {
		t.Fatal("dependabot.yml has no `github-actions` entry, so the SHA-pinned " +
			"actions in .github/workflows are never bumped")
	}

	for _, action := range workflowActions(t) {
		matched := false
		for _, p := range patterns {
			if globMatch(p, action) {
				matched = true
				break
			}
		}
		if !matched {
			t.Errorf("%s is not matched by any Dependabot group pattern %v, so it would "+
				"open its own PR outside the group (or be missed). Widen the pattern.",
				action, patterns)
		}
	}
}

// TestToolchainMatchesTheWorkflows: every go.mod names the toolchain CI and
// the release build with (`toolchain goX.Y.Z`, each workflow's setup-go
// `go-version`), so a local build or `make test` uses the same Go and the
// CHANGELOG's "built and tested with Go X.Y.Z" holds for both. A Go security
// release (GO-2026-7051 and GO-2026-7052 were fixed in go1.27.5) is then one
// change in each place, and missing one fails here.
func TestToolchainMatchesTheWorkflows(t *testing.T) {
	versions := map[string][]string{} // go-version -> workflows using it
	re := regexp.MustCompile(`(?m)^\s*go-version:\s*['"]?([^'"\s]+)['"]?\s*$`)
	files, err := filepath.Glob(dotGithub("workflows/*.y*ml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllStringSubmatch(string(data), -1) {
			versions[m[1]] = append(versions[m[1]], filepath.Base(f))
		}
	}
	if len(versions) != 1 {
		t.Fatalf("the workflows' go-version values differ, or there are none: %v", versions)
	}
	var want string
	for v := range versions {
		want = "go" + v
	}
	tc := regexp.MustCompile(`(?m)^toolchain\s+(\S+)\s*$`)
	for _, m := range goModules(t) {
		path := filepath.Join(repoRoot(), filepath.FromSlash(m), "go.mod")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		got := "none"
		if m := tc.FindStringSubmatch(string(data)); m != nil {
			got = m[1]
		}
		if got != want {
			t.Errorf("%s: toolchain %s; want %s, the workflows' go-version", path, got, want)
		}
	}
}

// TestDependabotCoversEveryGoModule: nested modules pin their OWN deps, so a
// single "/" gomod entry silently leaves them unmanaged.
//
// This is a real, already-observed failure mode, not a hypothetical: bumping a dep
// in the root does not touch a nested module, and a stale nested go.mod surfaces
// as govulncheck failing with "updates to go.mod needed" — a message that names
// neither the module nor the cause (lagotto#43). Every go.mod in the tree must be
// listed, so adding a module without wiring it up fails here instead.
func TestDependabotCoversEveryGoModule(t *testing.T) {
	data, err := os.ReadFile(dotGithub("dependabot.yml"))
	if err != nil {
		t.Fatalf("read dependabot.yml: %v", err)
	}
	cfg, err := parseDependabot(data)
	if err != nil {
		t.Fatalf("dependabot.yml is not valid YAML: %v", err)
	}

	watched := map[string]bool{}
	for _, u := range cfg.Updates {
		if u.Ecosystem != "gomod" {
			continue
		}
		for _, d := range u.dirs() {
			watched[d] = true
		}
	}
	if len(watched) == 0 {
		t.Fatal("dependabot.yml has no `gomod` entry, so Go dependencies are never bumped")
	}

	mods := goModules(t)
	for _, m := range mods {
		if !watched[m] {
			t.Errorf("module %s is not watched by any gomod entry (watched: %v).\n"+
				"Nested modules pin their own deps, so this one's dependencies are "+
				"never updated and a stale go.mod there fails govulncheck with an "+
				"error that doesn't name it (lagotto#43).", m, keys(watched))
		}
	}
	// And the reverse: a listed directory with no module makes Dependabot error
	// every run ("no go.mod found"), which is noise that trains you to ignore it.
	real := map[string]bool{}
	for _, m := range mods {
		real[m] = true
	}
	for d := range watched {
		if !real[d] {
			t.Errorf("gomod entry watches %s but there is no go.mod there; "+
				"Dependabot errors on every run for a missing manifest", d)
		}
	}
}

type dependabotConfig struct {
	Version int                `yaml:"version"`
	Updates []dependabotUpdate `yaml:"updates"`
}

type dependabotUpdate struct {
	Ecosystem string `yaml:"package-ecosystem"`
	// Dependabot accepts either a single `directory:` or a `directories:` list;
	// dirs() normalizes the two so callers don't have to care which was used.
	Directory   string   `yaml:"directory"`
	Directories []string `yaml:"directories"`
	Groups      map[string]struct {
		Patterns []string `yaml:"patterns"`
	} `yaml:"groups"`
}

func (u dependabotUpdate) dirs() []string {
	if len(u.Directories) > 0 {
		return u.Directories
	}
	if u.Directory != "" {
		return []string{u.Directory}
	}
	return nil
}

func parseDependabot(data []byte) (dependabotConfig, error) {
	var cfg dependabotConfig
	err := yaml.Unmarshal(data, &cfg)
	return cfg, err
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// workflowActions returns the deduplicated owner/name of every registry action
// used by the workflows (local `./...` refs excluded — nothing to update).
func workflowActions(t *testing.T) []string {
	t.Helper()
	dir := dotGithub("workflows")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read workflows dir: %v", err)
	}
	seen := map[string]bool{}
	var out []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yml") && !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			trimmed := strings.TrimPrefix(strings.TrimSpace(line), "- ")
			if !strings.HasPrefix(trimmed, "uses:") {
				continue
			}
			ref := strings.TrimSpace(strings.TrimPrefix(trimmed, "uses:"))
			if strings.HasPrefix(ref, "./") {
				continue
			}
			name, _, _ := strings.Cut(ref, "@")
			if !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
	}
	if len(out) == 0 {
		t.Fatal("found no actions in .github/workflows — this test would assert nothing; " +
			"check the parser against the current workflow layout")
	}
	sort.Strings(out)
	return out
}

// goModules returns every module directory in the repo as a Dependabot-style
// absolute path ("/" for the root, "/lambda/x" for a submodule).
func goModules(t *testing.T) []string {
	t.Helper()
	root := repoRoot()
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "vendor" || d.Name() == ".git" || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if d.IsDir() || d.Name() != "go.mod" {
			return nil
		}
		rel, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		if rel == "." {
			out = append(out, "/")
		} else {
			out = append(out, "/"+filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk for go.mod: %v", err)
	}
	if len(out) == 0 {
		t.Fatal("found no go.mod files — this test would assert nothing")
	}
	sort.Strings(out)
	return out
}

// globMatch implements the only wildcard Dependabot patterns use: `*`, matching
// any run of characters (including `/`, so `*` alone matches everything).
func globMatch(pattern, s string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == s
	}
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	for _, p := range parts[1 : len(parts)-1] {
		i := strings.Index(s, p)
		if i < 0 {
			return false
		}
		s = s[i+len(p):]
	}
	return strings.HasSuffix(s, parts[len(parts)-1])
}
