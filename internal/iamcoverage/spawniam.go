package iamcoverage

import (
	"fmt"
	"strings"

	"golang.org/x/tools/go/ssa"
)

// spawn's launch-time IAM setup, and the one way lagotto reaches it (#387).
//
// spawn's headless launcher, launcher.Provision, sets up IAM itself only when
// the launch names no instance profile: it then calls
// (*aws.Client).SetupSporedIAMRole, which creates or updates
// spored-instance-role, its spored grants (now a managed policy) and, in the
// spawn this lagotto builds with, the account's permissions boundary
// spore-host/spawn-instance-boundary: iam:CreateRole, PutRolePolicy,
// CreatePolicy, PutRolePermissionsBoundary, DeletePolicy and more. lagotto
// never takes that branch. Every launch it makes names an instance profile an
// administrator provisioned with `lagotto setup`
// (watcher.SpawnConfigFile.InstanceProfileName; the watcher tests pin it for
// both launch paths), so spawn skips it, and the poller creates and changes no
// IAM role.
//
// The call graph cannot see a branch on a field: it reaches
// SetupSporedIAMRole through Provision whatever the launch names. Left in,
// every IAM write spawn's setup grows lands in the poller's inventory, as the
// boundary's did (#387). [Program.SkipSpawnIAMSetup] cuts it out, and refuses to
// when the program reaches it any other way than through those launch paths.

// SpawnIAMSetup is the SSA name of spawn's launch-time IAM setup.
const SpawnIAMSetup = "(*github.com/spore-host/spawn/pkg/aws.Client).SetupSporedIAMRole"

const (
	spawnProvision      = "github.com/spore-host/spawn/pkg/launcher.Provision"
	lagottoLaunchSweep  = "(*github.com/spore-host/lagotto/pkg/watcher.Spawner).launchAcrossAZs"
	lagottoWatchLaunch  = "(*github.com/spore-host/lagotto/pkg/watcher.Spawner).Spawn"
	lagottoSchedLaunch  = "(*github.com/spore-host/lagotto/pkg/watcher.Spawner).LaunchScheduled"
	spawnModulePosition = "github.com/spore-host/spawn@"
)

// spawnIAMSetupPath is each function on the way to [SpawnIAMSetup] and the
// only functions that may call it. The last link's callers are lagotto's two
// launch paths, each of which sets LaunchConfig.IamInstanceProfile before the
// sweep (TestSpawn_AlwaysNamesAnAdministratorProfile). A new caller anywhere
// on the path is a way in this cut would hide.
var spawnIAMSetupPath = []struct {
	fn      string
	callers []string
}{
	{SpawnIAMSetup, []string{spawnProvision}},
	{spawnProvision, []string{lagottoLaunchSweep}},
	{lagottoLaunchSweep, []string{lagottoSchedLaunch, lagottoWatchLaunch}},
}

// SkipSpawnIAMSetup returns the cut that leaves [SpawnIAMSetup] out of an
// inventory: pass it to [Program.Calls]. It is an error, and no cut, when the
// program does not reach SpawnIAMSetup (renamed: re-check that Provision
// still skips IAM setup for a launch that names a profile), or when anything
// on the way to it has a caller other than the ones above.
func (p *Program) SkipSpawnIAMSetup() ([]*ssa.Function, error) {
	var setup *ssa.Function
	for _, link := range spawnIAMSetupPath {
		fn, err := p.Func(link.fn)
		if err != nil {
			return nil, fmt.Errorf("iamcoverage: cannot cut spawn's launch-time IAM setup: %w", err)
		}
		if setup == nil {
			setup = fn
		}
		allowed := map[string]bool{}
		for _, c := range link.callers {
			allowed[c] = true
		}
		for _, c := range p.Callers(fn) {
			if !allowed[c] {
				return nil, fmt.Errorf("iamcoverage: %s is called from %s, not only from %s, the way lagotto's launch "+
					"paths, which name an instance profile, reach spawn's launch-time IAM setup (%s). Through the new "+
					"caller that setup may run and write IAM. If that call always names a profile, pin it in a test and "+
					"add it to spawnIAMSetupPath; if it can name none, it must not be reachable from the poller",
					link.fn, c, strings.Join(link.callers, " or "), SpawnIAMSetup)
			}
		}
	}
	return []*ssa.Function{setup}, nil
}

// IsIAMWrite reports whether action is an IAM action that changes IAM: every
// iam: action but the reads (Get*, List*), the policy simulator (Simulate*)
// and iam:PassRole, which hands a role to a service and changes nothing.
func IsIAMWrite(action string) bool {
	name, ok := strings.CutPrefix(action, "iam:")
	if !ok || name == "PassRole" {
		return false
	}
	for _, read := range []string{"Get", "List", "Simulate"} {
		if strings.HasPrefix(name, read) {
			return false
		}
	}
	return true
}

// InSpawn reports whether a call site is in spawn's code, not lagotto's.
func InSpawn(s Site) bool { return strings.HasPrefix(s.Pos, spawnModulePosition) }
