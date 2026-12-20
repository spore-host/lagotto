package permprobe

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/permission"
)

func apiErr(code string) error { return &smithy.GenericAPIError{Code: code, Message: code} }

func TestRun(t *testing.T) {
	var sent []string
	call := func(action string, read bool, err error) Call {
		nf := NotFoundIAM
		if strings.HasPrefix(action, "scheduler:") {
			nf = NotFoundScheduler
		}
		return Call{Action: action, NotFound: nf, Read: read, Do: func() error { sent = append(sent, action); return err }}
	}
	cases := []struct {
		name   string
		calls  []Call
		denied bool
		ok     bool
		sent   int
	}{
		{"every call allowed", []Call{call("iam:ListRolePolicies", true, nil), call("iam:DeleteRole", false, apiErr("NoSuchEntity"))}, false, true, 2},
		{"a read that says not found is allowed too", []Call{call("iam:GetPolicy", true, apiErr("NoSuchEntity"))}, false, true, 1},
		{"a refusal stops at once", []Call{call("iam:ListRolePolicies", true, apiErr("AccessDenied")), call("iam:DeleteRole", false, apiErr("NoSuchEntity"))}, true, false, 1},
		{"a write that succeeded cannot be told", []Call{call("iam:DeleteRole", false, nil)}, false, false, 1},
		{"a throttle cannot be told", []Call{call("iam:DeleteRole", false, apiErr("Throttling"))}, false, false, 1},
		{"a network error cannot be told", []Call{call("scheduler:DeleteScheduleGroup", false, errors.New("dial tcp: i/o timeout"))}, false, false, 1},
		{"the scheduler's not-found is allowed", []Call{call("scheduler:DeleteScheduleGroup", false, apiErr("ResourceNotFoundException"))}, false, true, 1},
		{"another service's not-found cannot be told", []Call{call("scheduler:DeleteScheduleGroup", false, apiErr("NoSuchEntity"))}, false, false, 1},
		{"a not-found the call does not name cannot be told", []Call{call("iam:DeleteRole", false, apiErr("NoSuchBucket"))}, false, false, 1},
		{"a call naming no not-found cannot be told", []Call{{Action: "iam:DeleteRole", Do: func() error { sent = append(sent, "iam:DeleteRole"); return apiErr("NoSuchEntity") }}}, false, false, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sent = nil
			err := Run(c.calls...)
			if (err == nil) != c.ok || permission.Denied(err) != c.denied || len(sent) != c.sent {
				t.Errorf("Run = %v (denied %v), sent %v", err, permission.Denied(err), sent)
			}
			if err != nil && !strings.HasPrefix(err.Error(), sent[len(sent)-1]+": ") {
				t.Errorf("the error %q does not name the call", err)
			}
		})
	}
}

func TestName(t *testing.T) {
	n := Name("lagotto-capacity-poller-scheduler-invoke", 64)
	if len(n) > 64 || !strings.HasPrefix(n, "lagotto-") || !permission.IsProbeName(n) {
		t.Errorf("Name = %q", n)
	}
	a, b := Name("lagotto-teardown", 64), Name("lagotto-teardown", 64)
	if a == b {
		t.Errorf("two probe names are the same: %s", a)
	}
}
