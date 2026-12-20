// Package permprobe runs the permission probes of lagotto's deleters
// (libs#79): before the CLI's last mile claims a teardown lease, it checks,
// changing nothing, that the caller's own credentials may make every call
// the teardown's deletes make. A lease it could not carry to the end would
// keep every creator waiting until it went stale.
//
// A probe sends the deleter's own calls, each on a resource that cannot
// exist: a name made by permission.ProbeName with the real resource's name as
// its prefix, so that a grant on lagotto's names (lagotto-*) covers it as it
// covers the real one. IAM and EventBridge Scheduler authorize a request
// before they look the resource up, so their own "not found" (each Call
// names the code it expects) means the call was allowed, and IAM's refusal
// means it was not. Nothing is changed: there is nothing to change.
//
// What a probe cannot see: a grant on the exact names only, or one
// conditioned on the resource's tags, refuses the probe's name though it
// would allow the real one (the claim is not made: safe); a Deny on the exact
// name or its tags under a broader Allow allows the probe and refuses the
// real delete (the claim is made, the delete fails, and the lease is given
// back at once).
package permprobe

import (
	"fmt"

	"github.com/spore-host/libs/permission"
)

// The not-found codes of the services lagotto probes, each one that
// authorizes a call before it looks the resource up (seen live, libs#79).
const (
	NotFoundIAM       = "NoSuchEntity"
	NotFoundScheduler = "ResourceNotFoundException"
)

// Call is one call a deleter makes, sent on a probe name.
type Call struct {
	// Action names it in an error ("iam:DeleteRole").
	Action string
	// NotFound is the error code its service answers for a name that does
	// not exist (NotFoundIAM, NotFoundScheduler): that answer, and only that
	// one, means IAM allowed the call (permission.Classify). Another code,
	// or none named, cannot be told.
	NotFound string
	// Read: a read or a list, which, allowed, may well succeed on a name
	// that does not exist (an empty list). A write must come back not
	// found: anything else means the probe cannot tell.
	Read bool
	// Do sends it.
	Do func() error
}

// Run sends calls in order and returns nil when every one was allowed; an
// error wrapping permission.ErrDenied at the first IAM refused; and another
// error at the first whose answer it cannot read (a throttle, a network
// error, a write that did not come back with its NotFound). Every error
// means "do not claim".
func Run(calls ...Call) error {
	for _, c := range calls {
		err := c.Do()
		if err == nil && c.Read {
			continue
		}
		if cerr := permission.Classify(err, c.NotFound); cerr != nil {
			return fmt.Errorf("%s: %w", c.Action, cerr)
		}
	}
	return nil
}

// Name is a name that cannot exist with name as its prefix, at most max
// long (permission.ProbeName): the probes' resource.
func Name(name string, max int) string { return permission.ProbeName(name+"-", max) }
