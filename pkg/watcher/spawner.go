package watcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spore-host/lagotto/pkg/failure"
	spawnaws "github.com/spore-host/spawn/pkg/aws"
	"github.com/spore-host/spawn/pkg/launcher"
)

// Spawner launches instances via spawn's library when a watch matches.
type Spawner struct {
	client *spawnaws.Client
	// provision is the launch function, indirected so tests can drive the AZ
	// retry loop without a real AWS client. Defaults to launcher.Provision.
	provision func(ctx context.Context, client *spawnaws.Client, cfg spawnaws.LaunchConfig, opts launcher.Options) (*spawnaws.LaunchResult, error)
	// listInstances / terminateInstance back the #49 IfExists overlap check, also
	// indirected so the skip/launch/replace policy is testable without real AWS.
	// Default to the client's methods.
	listInstances     func(ctx context.Context, region, stateFilter string) ([]spawnaws.InstanceInfo, error)
	terminateInstance func(ctx context.Context, region, instanceID string) error
	// describeReservation backs the #62 Capacity-Block start-time gate (verify the
	// reservation is launchable before firing). Indirected for testing.
	describeReservation func(ctx context.Context, region, reservationID string) (*spawnaws.CapacityReservation, error)
	// describeInstance backs the #239 landing check: after RunInstances returns,
	// later cycles read the instance's state (pending/running/terminated) and
	// state reason. Nil = no landing check: the launch is recorded as matched at
	// once, as before #239 (the unit-test spawners that predate it). Set in
	// NewSpawner; needs only ec2:DescribeInstances, already granted.
	describeInstance func(ctx context.Context, region, instanceID string) (landingCheck, error)
	// sleep backs Snipe's inter-round backoff (#73), indirected so tests drive the
	// retry loop without real waits. Nil = the default context-aware sleep.
	sleep func(ctx context.Context, d time.Duration) error
	// s3 backs s3-empty completion conditions (#70). Nil in tests that inject a
	// condition directly; set from the client's config in NewSpawner.
	s3 S3Lister
	// launchableAZs returns the set of AZ names in a region that have a default
	// subnet (so a default-VPC RunInstances can place there). Used to drop AZs the
	// account can't launch in (e.g. us-west-2d with no default subnet) from the AZ
	// sweep, avoiding a wasted attempt + confusing InvalidInput (#150). Nil in test
	// spawners → filtering is skipped (fail open). Set in NewSpawner, cached
	// for DefaultSubnetCacheTTL (#256).
	launchableAZs func(ctx context.Context, region string) map[string]bool
	// forgetLaunchableAZs drops the region's cached launchable set, so the
	// next cycle re-reads it. Called after a failed sweep that skipped AZs
	// with no default subnet: the user may be creating one (#256). Nil = no
	// cache to drop (test spawners).
	forgetLaunchableAZs func(region string)
	// throttle is the poller's shared throttling state (#254): the spawner
	// skips AZs cooling off and records the throttles it meets. Nil = none
	// (a spawner used without a poller), so nothing is skipped or recorded.
	throttle *ThrottleBook
	// azNameForID maps a zone ID named by an AZ-scoped throttle to this
	// account's AZ name (#254). Nil = unmapped: the AZ attempted is taken to
	// be the one named.
	azNameForID func(ctx context.Context, region, azID string) string
}

// S3Client returns the S3 lister for s3-empty completion conditions (#70), or
// nil if the spawner has no AWS client (test spawners).
func (s *Spawner) S3Client() S3Lister { return s.s3 }

// NewSpawner creates a Spawner that uses spawn's EC2 launch library.
func NewSpawner(ctx context.Context) (*Spawner, error) {
	client, err := spawnaws.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("create spawn client: %w", err)
	}
	subnets := newDefaultSubnetAZLookup(client.Config())
	azIDs := newAZIDResolver(client.Config())
	return &Spawner{
		azNameForID:         azIDs.resolve,
		client:              client,
		provision:           launcher.Provision,
		listInstances:       client.ListInstances,
		terminateInstance:   client.Terminate,
		describeReservation: client.DescribeCapacityReservation,
		describeInstance:    newInstanceDescriber(client.Config()),
		s3:                  s3.NewFromConfig(client.Config()),
		launchableAZs:       subnets.lookup,
		forgetLaunchableAZs: subnets.forget,
	}, nil
}

// filterLaunchableAZs drops AZs with no default subnet from the sweep so the
// launcher never wastes an attempt (or emits InvalidInput) on an AZ the account
// can't place a default-VPC instance in (#150). Fails open: if the launchable set
// can't be determined, or filtering would empty the list, the attempts are
// returned unchanged. "" (let-EC2-choose) is always kept.
func (s *Spawner) filterLaunchableAZs(ctx context.Context, region string, attempts []string) []string {
	kept, _, _ := s.splitAttempts(ctx, region, attempts)
	return kept
}

// splitAttempts is filterLaunchableAZs that also reports the AZs it found
// with no default subnet (#256), so a failed sweep can say they were skipped.
// When filtering would empty the list it fails open: every attempt is kept,
// all of them are reported as lacking a subnet, and all is true.
func (s *Spawner) splitAttempts(ctx context.Context, region string, attempts []string) (kept, noSubnet []string, all bool) {
	if s.launchableAZs == nil {
		return attempts, nil, false
	}
	usable := s.launchableAZs(ctx, region)
	if len(usable) == 0 {
		return attempts, nil, false
	}
	kept, noSubnet = splitLaunchableAZs(usable, attempts)
	if len(kept) == 0 {
		return attempts, noSubnet, true
	}
	return kept, noSubnet, false
}

// reservationGate is the outcome of checking a Capacity Block reservation's
// state before a start-time launch (#62).
type reservationGate int

const (
	// reservationLaunchable — scheduled/active; go ahead and launch now.
	reservationLaunchable reservationGate = iota
	// reservationNotYet — payment-pending or scheduled-but-not-open; retry at the
	// boundary (transient, will become launchable).
	reservationNotYet
	// reservationDead — expired / payment-failed / cancelled; never launchable,
	// fail loudly (don't burn retries on a block that can't be used).
	reservationDead
)

// checkReservation classifies whether a Capacity Block reservation can accept a
// launch right now (#62). A describe error is treated as reservationNotYet (a
// transient API blip near the boundary shouldn't be terminal — the retry budget
// bounds it).
func (s *Spawner) checkReservation(ctx context.Context, region, reservationID string) (reservationGate, string) {
	cr, err := s.describeReservation(ctx, region, reservationID)
	if err != nil {
		return reservationNotYet, fmt.Sprintf("describe reservation %s: %v", reservationID, err)
	}
	switch cr.State {
	case "active":
		return reservationLaunchable, cr.State
	case "scheduled":
		// "scheduled" means payment cleared but the window may not be open yet;
		// the launch attempt itself is the real test (RunInstances tells us). Treat
		// as launchable — a not-yet-open block fails RunInstances and we retry.
		return reservationLaunchable, cr.State
	case "payment-pending":
		return reservationNotYet, cr.State
	case "expired", "payment-failed", "cancelled":
		return reservationDead, cr.State
	default:
		// Unknown/transitional state — retry, bounded by the deadline.
		return reservationNotYet, cr.State
	}
}

// Spawn deserializes the stored spawn config and launches a fully-functional
// spore in the region/AZ where capacity was found, then records the instance ID
// on the MatchResult.
//
// It goes through spawn's headless launcher (launcher.Provision) rather than the
// low-level client.Launch, so the instance gets the spored bootstrap: AMI is
// auto-detected when unset, the IAM profile is provisioned, and the spored agent
// is installed so the workload Command runs and OnComplete/PreStop/IdleTimeout
// are enforced in-instance (lagotto#19). The poller runs in a Lambda with no SSH
// key on disk, so the launch is SSM-only (keyless); `spawn connect` can inject a
// key over SSM later if interactive access is needed.
func (s *Spawner) Spawn(ctx context.Context, w *Watch, m *MatchResult) error {
	if len(w.LaunchConfigJSON) == 0 {
		return fmt.Errorf("watch %s has no launch config", w.WatchID)
	}

	// Deliberately tolerant of unknown keys (plain json.Unmarshal, no
	// DisallowUnknownFields). Unknown keys are rejected when the watch is
	// CREATED (ParseSpawnConfigYAML, #202); this is the match-time re-read of a
	// config that is already in DynamoDB, possibly written by an older or newer
	// CLI whose struct had a field this one lacks. Failing here would kill an
	// already-accepted watch at the moment capacity appears — the worst time to
	// discover it, with nobody watching. TestSpawn_StoredConfigUnknownKeyTolerated
	// pins this.
	var file SpawnConfigFile
	if err := json.Unmarshal(w.LaunchConfigJSON, &file); err != nil {
		return fmt.Errorf("unmarshal spawn config: %w", err)
	}

	// Defence in depth for configs stored before the fsx_create bucket rule
	// (#242): refuse before RunInstances, so nothing is launched and no S3 call
	// is made. Terminal: it is refused the same way on every poll.
	if err := file.ValidateFSxBucket(); err != nil {
		m.ActionTaken = "spawn_failed"
		return fmt.Errorf("%w: %v", failure.ErrConfigRefused, err)
	}
	// The same "validate at create AND at use" rule for every setting that
	// could grant privilege: the item may have been edited in DynamoDB after
	// the CLI validated it. Refused before any AWS call, terminal.
	if err := file.ValidateLaunchPrivileges(); err != nil {
		m.ActionTaken = "spawn_failed"
		return fmt.Errorf("%w: %v", failure.ErrConfigRefused, err)
	}

	cfg := file.ToLaunchConfig()

	// Guarantee a TTL even if the stored config somehow lacks one (#38): a config
	// written by an older CLI (before watch-create validation) could carry an
	// empty TTL, and an instance with no death clock runs unbounded. This is the
	// single chokepoint every launch passes through, so enforcing here makes "no
	// TTL reaches launcher.Provision" a hard invariant regardless of config origin.
	// storedLaunchTTL also re-reads a ttl stored before ParseDuration became
	// strict (#201) tolerantly, and rewrites lagotto-only forms ("1w") into
	// one spawn's launcher accepts.
	var ttlWarning string
	cfg.TTL, ttlWarning = storedLaunchTTL(cfg.TTL)
	if ttlWarning != "" {
		fmt.Fprintf(os.Stderr, "Warning: watch %s: %s\n", w.WatchID, ttlWarning)
	}

	// Override region and pin the matched instance type (the watch pattern may
	// have resolved to a specific type) and spot-ness. AZ is set per-attempt below.
	cfg.Region = m.Region
	cfg.InstanceType = m.InstanceType
	cfg.Spot = m.IsSpot

	// Stamp provenance tags so a launched instance is traceable back to the watch
	// (and its project) it came from (#1): lagotto:watch-id always, lagotto:project
	// only when the watch carries one. These ride the same spawn-config Tags path
	// as the fleet tag below (LaunchConfig.Tags → spawn applies them to the
	// instance and its volumes), so they need no new tagging mechanism.
	if cfg.Tags == nil {
		cfg.Tags = map[string]string{}
	}
	cfg.Tags[WatchIDTagKey] = w.WatchID
	if w.Project != "" {
		cfg.Tags[ProjectTagKey] = w.Project
	}
	// The spore.host tags (#324), on the same path: spore-host:managed-by=lagotto,
	// the region, and the watch's owner. They replace any the stored config
	// carries, which must not be able to claim another tool's ownership.
	for k, v := range RuntimeTags(w, cfg.Region) {
		cfg.Tags[k] = v
	}

	// Goal-driven fleet watch: stamp the fleet tag so the supervisor can count
	// running members and top up toward DesiredCount (#70). Harmless for
	// single-shot watches, but only set it when this is actually a fleet so we
	// don't tag every launch.
	if w.DesiredCount > 0 {
		if cfg.Tags == nil {
			cfg.Tags = map[string]string{}
		}
		cfg.Tags[FleetTagKey] = w.WatchID
	}

	// The instance profile is always one an administrator provided: the
	// config's iam_role (authorized with `lagotto setup --instance-role`) or
	// lagotto's own instance role. Setting it means spawn's launcher runs no IAM
	// setup of its own, so the poller creates and modifies no role.
	cfg.IamInstanceProfile = file.InstanceProfileName()

	// Resolve user_data / user_data_file (#129) once, up front, so a bad path
	// fails before any launch attempt rather than deep inside the AZ retry loop.
	customUserData, err := file.ResolveUserData()
	if err != nil {
		m.ActionTaken = "spawn_failed"
		return fmt.Errorf("resolve user data: %w", err)
	}

	// Try each candidate AZ in preference order, falling through to the next on a
	// capacity failure. AZ breadth within a region is free (same-region data
	// locality), so exhausting all offered AZs in one attempt maximizes the chance
	// of catching scarce capacity before backing off to the next poll (#34). A
	// terminal failure (bad AMI/IAM/quota) stops immediately — retrying other AZs
	// won't help. Falls back to a single AZ-unpinned attempt when no candidates.
	attempts := m.CandidateAZs
	if len(attempts) == 0 {
		attempts = []string{m.AvailabilityZone} // may be "" → let EC2 choose the AZ
	}

	res, err := s.launchAcrossAZs(ctx, cfg, attempts, customUserData, true)
	if err != nil {
		m.ActionTaken = "spawn_failed"
		return err
	}
	m.InstanceID = res.InstanceID
	// The AZ EC2 actually placed the instance in (#239), not the one attempted:
	// an unpinned attempt ("") used to record an empty AZ.
	m.AvailabilityZone = res.AZ
	m.InstanceState = res.State
	m.ActionTaken = "spawned"
	return nil
}

// buildCallerIAMProfile creates a custom IAM instance profile from a spawn
// config's iam_role / iam_policy / iam_policy_file settings (#129), mirroring
// `spawn launch --iam-role/--iam-policy/--iam-policy-file`. Returns "" (no
// error) when none are set, so callers leave LaunchConfig.IamInstanceProfile
// empty and let launcher.Provision set up the default spored profile itself.
//
// Only the [Spawner.Snipe] library path uses it, which runs with the CALLER's
// own credentials and the caller's own config: whoever calls it could make
// these IAM calls themselves. The poller's paths (Spawn, LaunchScheduled) never
// do: they launch only with a role an administrator provided
// ([SpawnConfigFile.InstanceProfileName]).
func (s *Spawner) buildCallerIAMProfile(ctx context.Context, file *SpawnConfigFile) (string, error) {
	if file.IAMRole == "" && len(file.IAMPolicies) == 0 && file.IAMPolicyFile == "" && file.IAMPolicyDocument == "" {
		return "", nil
	}
	// spawn's library refuses only spored* and nested-spawn names; its CLI
	// also refuses spawn-instance-*, the shared roles its own launches use.
	// A watch is held to the CLI's rule (lagotto#385).
	if file.IAMRole != "" {
		if err := spawnaws.CheckCallerRoleName("watch iam_role", file.IAMRole); err != nil {
			return "", err
		}
	}
	if s.client == nil {
		// Unit tests exercise buildSnipeConfig/LaunchScheduled with a fake provision
		// and no real AWS client; skip IAM setup exactly as the pre-#129 iam_policy
		// path already did (see buildSnipeConfig's own s.client != nil guard).
		return "", nil
	}
	profile, err := s.client.CreateOrGetInstanceProfile(ctx, spawnaws.IAMRoleConfig{
		RoleName: file.IAMRole,
		Policies: file.IAMPolicies,
		// Prefer the inline document a self-contained watch carries
		// (IAMPolicyDocument), falling back to a file path for older watches
		// still stored with iam_policy_file (lagotto#132). Both may be set; spawn
		// composes them, so passing both is safe.
		PolicyFile:       file.IAMPolicyFile,
		InlinePolicyJSON: file.IAMPolicyDocument,
	})
	if err != nil {
		return "", fmt.Errorf("set up IAM instance profile: %w", err)
	}
	return profile, nil
}

// FleetTagKey is the EC2 tag stamped on every worker launched for a goal-driven
// fleet watch, valued with the WatchID. The supervisor counts running instances
// carrying this tag to decide how many to (re)launch toward DesiredCount (#70).
const FleetTagKey = "lagotto:watch"

// Provenance tags stamped on every instance a watch launches (#1), so a running
// box is traceable back to the watch (and project) that spawned it — e.g. to
// find or clean up a project's instances with a tag filter. Distinct from
// FleetTagKey ("lagotto:watch"), which the fleet supervisor counts.
const (
	// WatchIDTagKey carries the launching watch's WatchID (always set).
	WatchIDTagKey = "lagotto:watch-id"
	// ProjectTagKey carries the watch's Project label (set only when non-empty).
	ProjectTagKey = "lagotto:project"
)

// ErrFleetNoRegions is why a fleet watch with no regions is never topped up
// (#275): its workers are counted per region, so with none it can't be counted.
var ErrFleetNoRegions = errors.New("a --maintain fleet needs --regions (it counts its workers per region) and this watch names none, so it is never topped up")

// countRunningFleet returns how many of a fleet watch's workers are currently
// running (pending or running state), counted by the FleetTagKey=WatchID tag
// across the watch's regions. This is the authoritative live count — it reflects
// real reclaim/termination, so the supervisor tops up the true gap.
func (s *Spawner) countRunningFleet(ctx context.Context, w *Watch) (int, error) {
	regions := w.Regions
	if len(regions) == 0 {
		return 0, fmt.Errorf("watch %s: %w", w.WatchID, ErrFleetNoRegions)
	}
	seen := map[string]struct{}{}
	for _, region := range regions {
		// "" state filter → all states; we keep pending+running (a just-launched
		// worker is pending and still counts toward the goal).
		insts, err := s.listInstances(ctx, region, "")
		if err != nil {
			return 0, fmt.Errorf("list instances in %s: %w", region, err)
		}
		for _, in := range insts {
			if tag := in.Tags[FleetTagKey]; tag != w.WatchID && (w.LegacyWatchID == "" || tag != w.LegacyWatchID) {
				continue
			}
			if in.State != "running" && in.State != "pending" {
				continue
			}
			seen[in.InstanceID] = struct{}{}
		}
	}
	return len(seen), nil
}

// launched is what a successful launchAcrossAZs placed: the instance, the AZ EC2
// put it in, and the state RunInstances reported (normally "pending").
type launched struct {
	InstanceID string
	AZ         string
	State      string
}

// launchAcrossAZs provisions an instance from a resolved LaunchConfig, trying
// each candidate AZ in preference order and falling through to the next on a
// capacity failure (AZ breadth within a region is free — #34). A terminal failure
// (bad AMI/IAM/quota) stops immediately; retrying other AZs can't help. Returns
// the launched instance id and the AZ it landed in: the placement RunInstances
// reported, falling back to the attempted AZ only when it reported none (#239).
// Shared by the watch-match path (Spawn) and the scheduled-launch path
// (LaunchScheduled, #49).
//
// customUserData (#129) is the config's resolved user_data/user_data_file
// payload, if any; it's passed through as launcher.Options.CustomUserData so
// launcher.Provision still builds and installs the spored bootstrap (TTL/
// idle/on-complete enforcement) and appends the user's script after it —
// setting cfg.UserData directly here would skip Provision's bootstrap-building
// step entirely (it only builds one when config.UserData is empty).
//
// Throttling (#254): a throttle that names an impaired AZ cools that AZ off
// and the sweep moves on to the next AZ; any other throttle backs the region
// off and stops the sweep, since every AZ would be refused alike. With
// skipCooledOff, AZs already cooling off are skipped without a call; if that
// leaves nothing to try, the attempt fails as throttled with no AWS call.
func (s *Spawner) launchAcrossAZs(ctx context.Context, cfg spawnaws.LaunchConfig, attempts []string, customUserData string, skipCooledOff bool) (launched, error) {
	// Drop AZs the account can't place a default-VPC instance in (no default
	// subnet, e.g. us-west-2d), so we don't waste an attempt or surface a
	// confusing InvalidInput mid-sweep (#150). Fails open when undeterminable.
	attempts, noSubnet, allNoSubnet := s.splitAttempts(ctx, cfg.Region, attempts)
	if len(attempts) == 0 {
		attempts = []string{""} // let EC2 choose the AZ
	}
	provision := s.provision
	if provision == nil {
		provision = launcher.Provision
	}
	var lastErr error
	var cooled []AZCooloff // AZs skipped, or cooled off during this sweep (#254)
	var tried []string
	for _, a := range attempts {
		if skipCooledOff {
			if c, ok := s.throttle.AZCooledOff(cfg.Region, a, s.throttle.now()); ok {
				cooled = append(cooled, c)
				continue
			}
		}
		tried = append(tried, a)
		cfg.AvailabilityZone = a
		result, perr := provision(ctx, s.client, cfg, launcher.Options{
			// Keyless: the poller Lambda has no SSH key. SSM-only launch.
			CustomUserData: customUserData,
		})
		if perr == nil {
			az := result.AvailabilityZone
			if az == "" {
				az = a
			}
			return launched{InstanceID: result.InstanceID, AZ: az, State: result.State}, nil
		}
		lastErr = perr
		kind := ClassifyFailure(perr)
		if kind == FailureTerminal {
			break
		}
		if kind == FailureThrottled {
			c, azScoped := noteThrottle(ctx, s.throttle, s.azNameForID, cfg.Region, a, perr, s.throttle.now())
			if !azScoped {
				break // the region is throttled: don't spin through its other AZs
			}
			cooled = append(cooled, c)
		}
	}
	if len(tried) == 0 {
		return launched{}, errThrottledSkip(cfg.Region, cooled)
	}
	err := fmt.Errorf("launch instance (tried %d AZ(s): %v): %w", len(tried), tried, lastErr)
	if len(cooled) > 0 {
		err = &AZCooloffError{Cooloffs: cooled, Err: err}
	}
	if len(noSubnet) > 0 {
		// Say which AZs were skipped for want of a default subnet (#256): EC2's
		// own message often names one of them as the AZ with capacity. And
		// re-read the subnets next cycle, in case the user is adding one.
		if s.forgetLaunchableAZs != nil {
			s.forgetLaunchableAZs(cfg.Region)
		}
		// allNoSubnet: filtering would have emptied the sweep, so it failed
		// open and every attempt went to an AZ with no default subnet.
		err = withNoSubnet(err, noSubnet, allNoSubnet)
	}
	return launched{}, err
}

// LaunchScheduled fires a one-shot/cron scheduled launch (#49): it deserializes
// the stored SpawnConfigFile (same shape as a watch's), guarantees a TTL (#38),
// builds any IAM profile from iam_policy shorthands, and launches. A Capacity
// Block is AZ-pinned by its reservation, so the scheduled launch's AvailabilityZone
// (if set) is the single candidate; otherwise EC2 chooses. Returns the instance id.
func (s *Spawner) LaunchScheduled(ctx context.Context, sl *ScheduledLaunch) (string, error) {
	if len(sl.LaunchConfigJSON) == 0 {
		return "", fmt.Errorf("scheduled launch %s has no launch config", sl.ScheduleID)
	}
	// Tolerant of unknown keys for the same reason as Spawn (#202): strictness
	// belongs at creation, not at fire time.
	var file SpawnConfigFile
	if err := json.Unmarshal(sl.LaunchConfigJSON, &file); err != nil {
		return "", fmt.Errorf("unmarshal spawn config: %w", err)
	}
	if err := file.ValidateFSxBucket(); err != nil { // #242, as in Spawn
		return "", fmt.Errorf("%w: %v", failure.ErrConfigRefused, err)
	}
	if err := file.ValidateLaunchPrivileges(); err != nil { // as in Spawn
		return "", fmt.Errorf("%w: %v", failure.ErrConfigRefused, err)
	}
	cfg := file.ToLaunchConfig()
	var ttlWarning string
	cfg.TTL, ttlWarning = storedLaunchTTL(cfg.TTL) // #38 hard floor, #201 tolerant re-read
	if ttlWarning != "" {
		fmt.Fprintf(os.Stderr, "Warning: scheduled launch %s: %s\n", sl.ScheduleID, ttlWarning)
	}
	if sl.Region != "" {
		cfg.Region = sl.Region
	}
	// The spore.host tags (#324), as Spawn stamps them, with the scheduled
	// launch's creator as the owner.
	if cfg.Tags == nil {
		cfg.Tags = map[string]string{}
	}
	for k, v := range RuntimeTags(&Watch{WatchID: sl.ScheduleID, OwnerID: sl.OwnerID}, cfg.Region) {
		cfg.Tags[k] = v
	}
	az := sl.AvailabilityZone
	if sl.ReservationID != "" && cfg.ReservationID == "" {
		// A launch scheduled with `lagotto launch --reservation-id` before #210
		// stored the id only on the schedule, not in its config, so it launched
		// outside the reservation. The CLI now writes it into the config; this
		// covers the records it didn't. The reservation tells us whether it is a
		// Capacity Block and its AZ; if it can't be read, target it anyway.
		cfg.ReservationID = sl.ReservationID
		if s.describeReservation != nil {
			if cr, err := s.describeReservation(ctx, sl.Region, sl.ReservationID); err == nil && cr != nil {
				cfg.CapacityBlock = cfg.CapacityBlock || cr.ReservationType == "capacity-block"
				if az == "" {
					az = cr.AvailabilityZone
				}
			}
		}
	}
	cfg.IamInstanceProfile = file.InstanceProfileName() // as in Spawn
	customUserData, err := file.ResolveUserData()
	if err != nil {
		return "", fmt.Errorf("resolve user data: %w", err)
	}

	// Overlap policy (#49): if a live instance with this launch's Name tag already
	// exists, the IfExists policy decides what to do — skip (don't double-launch,
	// the one-shot default for a Capacity Block), launch anyway (cron default,
	// each fire is a fresh box), or replace (terminate the existing, then launch).
	// IfExistsLaunch and a launch with no Name short-circuit the lookup entirely.
	if sl.InstanceName != "" && sl.IfExists != IfExistsLaunch {
		existing, err := s.findRunningByName(ctx, sl.Region, sl.InstanceName)
		if err != nil {
			return "", fmt.Errorf("check for existing instance %q: %w", sl.InstanceName, err)
		}
		if existing != "" {
			switch sl.IfExists {
			case IfExistsReplace:
				if err := s.terminateInstance(ctx, sl.Region, existing); err != nil {
					return "", fmt.Errorf("replace: terminate existing instance %s: %w", existing, err)
				}
			default: // IfExistsSkip (also the zero value / unknown → safe default)
				// Don't launch: the existing instance is the fulfillment. Report it
				// so the schedule records an instance id rather than a phantom launch.
				return existing, nil
			}
		}
	}

	var attempts []string
	if az != "" {
		attempts = []string{az}
	}
	// A scheduled launch does not skip cooling-off AZs: it is usually pinned
	// to one by its reservation, and fires once at a chosen time.
	res, err := s.launchAcrossAZs(ctx, cfg, attempts, customUserData, false)
	return res.InstanceID, err
}

// ScheduledOutcome is the result of a single firing of RunScheduled (#62).
type ScheduledOutcome int

const (
	// OutcomeLaunched — an instance is running (or the IfExists policy resolved to
	// an existing one). Done.
	OutcomeLaunched ScheduledOutcome = iota
	// OutcomeRetry — a retryable boundary condition (reservation not yet active, or
	// transient capacity at RunInstances). The caller should re-arm a tight-interval
	// retry if still within the deadline.
	OutcomeRetry
	// OutcomeFailed — a terminal failure (dead reservation, bad config, or retry
	// budget exhausted). Do not retry.
	OutcomeFailed
	// OutcomeCancelled — the launch was cancelled (`lagotto cancel`, #279) and
	// nothing was launched. A schedule that fires after the cancel (one the cancel
	// raced with, or could not delete) lands here. Do not retry or re-record.
	OutcomeCancelled
)

// RunScheduled fires a scheduled launch, applying the Capacity-Block start-time
// semantics (#62) when the launch carries a ReservationID:
//   - Gate on the reservation state: a dead reservation (expired/payment-failed)
//     fails immediately; payment-pending retries; scheduled/active proceeds.
//   - On a launch failure, classify it: a capacity failure at the boundary is
//     retryable (the window may not be fully open yet); a terminal launch error
//     (bad AMI/IAM/quota) or post-launch failure is not.
//
// It returns the outcome, the instance id (on launch), and a human message. The
// caller (the Lambda handler) owns re-arming the EventBridge retry for OutcomeRetry.
// A launch with no ReservationID behaves exactly like LaunchScheduled wrapped as
// launched/failed (no boundary retry) — preserving the plain #49 path. A
// cancelled launch launches nothing (OutcomeCancelled).
func (s *Spawner) RunScheduled(ctx context.Context, sl *ScheduledLaunch) (ScheduledOutcome, string, error) {
	if sl.Status == ScheduledCancelled {
		return OutcomeCancelled, "", nil
	}
	if sl.ReservationID != "" {
		gate, state := s.checkReservation(ctx, sl.Region, sl.ReservationID)
		switch gate {
		case reservationDead:
			return OutcomeFailed, "", fmt.Errorf("reservation %s is %s — not launchable, giving up", sl.ReservationID, state)
		case reservationNotYet:
			return OutcomeRetry, fmt.Sprintf("reservation %s is %s; will retry at the window boundary", sl.ReservationID, state), nil
		}
		// reservationLaunchable → fall through to launch.
	}

	instanceID, err := s.LaunchScheduled(ctx, sl)
	if err != nil {
		// A capacity failure right at the window open is retryable (#62): the
		// reservation is active but RunInstances can transiently report no capacity
		// for a short period. An unclassified blip near the boundary is likewise
		// worth a retry. A terminal error (bad config) or a post-launch failure is
		// not — retrying can't help.
		if fk := ClassifyFailure(err); sl.ReservationID != "" && (fk == FailureCapacity || fk == FailureUnknown || fk == FailureThrottled) {
			return OutcomeRetry, fmt.Sprintf("launch hit transient capacity at the boundary: %v", err), nil
		}
		return OutcomeFailed, "", err
	}
	return OutcomeLaunched, instanceID, nil
}

// findRunningByName returns the id of a non-terminated instance carrying the given
// Name tag in the region, or "" if none. spawn doesn't tag instances with their
// reservation id, so the Name tag is the dedup key for the IfExists overlap policy.
func (s *Spawner) findRunningByName(ctx context.Context, region, name string) (string, error) {
	// Empty stateFilter = spawn's default of pending/running/stopping/stopped —
	// i.e. every non-terminated state — so a prior launch (even one still pending
	// or stopped) still counts as an overlap.
	instances, err := s.listInstances(ctx, region, "")
	if err != nil {
		return "", err
	}
	for _, in := range instances {
		if in.Name == name {
			return in.InstanceID, nil
		}
	}
	return "", nil
}
