package arm

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/watcher"
)

type countingInspector struct {
	info  deploy.PollerInfo
	calls int
}

func (c *countingInspector) InspectPoller(context.Context) (deploy.PollerInfo, error) {
	c.calls++
	return c.info, nil
}

func TestGroupPollerWarning(t *testing.T) {
	member := &watcher.Watch{WatchID: "w-g", Status: watcher.StatusActive, Group: "gpu"}
	plain := &watcher.Watch{WatchID: "w-p", Status: watcher.StatusActive}
	ended := *member
	ended.Status = watcher.StatusCancelled
	for _, tc := range []struct {
		name  string
		w     *watcher.Watch
		info  deploy.PollerInfo
		err   error
		wants []string
	}{
		{"older poller", member, deploy.PollerInfo{Exists: true, Version: "0.68.0"}, nil,
			[]string{"in us-east-1 is v0.68.0, older than v" + watcher.MinGroupPollerVersion, "independent watch", "group gpu", "lagotto deploy"}},
		{"untagged poller", member, deploy.PollerInfo{Exists: true}, nil, []string{"has no Version tag"}},
		// Without lambda:ListTags the tags are unread, not absent (lagotto#417).
		{"tags unread", member, deploy.PollerInfo{Exists: true, TagsErr: errTagsUnread}, nil, nil},
		{"the minimum", member, deploy.PollerInfo{Exists: true, Version: watcher.MinGroupPollerVersion}, nil, nil},
		{"dev build", member, deploy.PollerInfo{Exists: true, Version: "dev"}, nil, nil},
		{"no poller", member, deploy.PollerInfo{}, nil, nil},
		{"cannot inspect", member, deploy.PollerInfo{}, errors.New("AccessDenied"), nil},
		{"not a member", plain, deploy.PollerInfo{Exists: true, Version: "0.60.0"}, nil, nil},
		{"ended member", &ended, deploy.PollerInfo{Exists: true, Version: "0.60.0"}, nil, nil},
		{"nil", nil, deploy.PollerInfo{Exists: true, Version: "0.60.0"}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := GroupPollerWarning(tc.info, tc.err, "us-east-1", tc.w)
			if len(tc.wants) == 0 {
				if got != "" {
					t.Fatalf("warning = %q, want none", got)
				}
				return
			}
			if !strings.HasPrefix(got, "Warning: ") || strings.Contains(got, "\n") {
				t.Errorf("not one Warning: line: %q", got)
			}
			for _, w := range tc.wants {
				if !strings.Contains(got, w) {
					t.Errorf("warning %q lacks %q", got, w)
				}
			}
		})
	}
	// Only a group member costs an inspection.
	ci := &countingInspector{info: deploy.PollerInfo{Exists: true, Version: "0.60.0"}}
	if CheckGroupPoller(context.Background(), ci, "", plain) != "" || ci.calls != 0 {
		t.Errorf("non-member inspected the poller (%d calls)", ci.calls)
	}
	if CheckGroupPoller(context.Background(), ci, "", member) == "" || ci.calls != 1 {
		t.Errorf("member: calls=%d", ci.calls)
	}
}

func TestOwnerKeyPollerWarning(t *testing.T) {
	if msg := OwnerKeyPollerWarning(deploy.PollerInfo{Exists: true, Version: "0.69.2"}, nil, "us-east-1"); !strings.Contains(msg, "predates v"+watcher.MinOwnerKeyPollerVersion) {
		t.Errorf("old poller: %q", msg)
	}
	if msg := OwnerKeyPollerWarning(deploy.PollerInfo{Exists: true, Version: watcher.MinOwnerKeyPollerVersion}, nil, ""); msg != "" {
		t.Errorf("current poller: %q", msg)
	}
	if msg := OwnerKeyPollerWarning(deploy.PollerInfo{Exists: true}, nil, ""); msg == "" {
		t.Error("an untagged poller is not warned about")
	}
	// Its tags unread (no lambda:ListTags) is not untagged: nothing is known
	// of its version (lagotto#417). Before, every owner-keyed watch warned.
	if msg := OwnerKeyPollerWarning(deploy.PollerInfo{Exists: true, TagsErr: errTagsUnread}, nil, ""); msg != "" {
		t.Errorf("tags unread: %q, want none", msg)
	}
	if msg := OwnerKeyPollerWarning(deploy.PollerInfo{}, nil, ""); msg != "" {
		t.Errorf("no poller: %q", msg)
	}
}

type fixedInspector struct {
	info deploy.PollerInfo
	n    *int
}

func (f fixedInspector) InspectPoller(context.Context) (deploy.PollerInfo, error) {
	*f.n++
	return f.info, nil
}

func TestCheckOwnerKeyPoller(t *testing.T) {
	n := 0
	in := fixedInspector{deploy.PollerInfo{Exists: true, Version: "0.60.0"}, &n}
	if msg := CheckOwnerKeyPoller(context.Background(), in, "", &watcher.Watch{WatchID: "w-legacy"}); msg != "" || n != 0 {
		t.Errorf("legacy key: %q after %d inspections", msg, n)
	}
	if msg := CheckOwnerKeyPoller(context.Background(), in, "", &watcher.Watch{WatchID: "AIDAA/w-1"}); msg == "" || n != 1 {
		t.Errorf("scoped key under an old poller: %q", msg)
	}
}
