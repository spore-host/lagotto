package idle

import (
	"errors"
	"strings"
	"testing"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
)

// TestAccountWideFunctionTagsUnread (lagotto#417): a poller whose tags could
// not be read (GetFunction without lambda:ListTags) blocks the account-wide
// teardown as a region not read in full, saying why. It is not named as a
// function lagotto does not remove, with the advice to remove or tag it: it
// is not known to be another's.
func TestAccountWideFunctionTagsUnread(t *testing.T) {
	w := newAWWorld(t)
	r := inventorytest.Deployed("us-west-2", acct)
	r.Function.Tags = nil
	r.Function.TagsErr = errors.New(deploy.FunctionTagsNeedListTags + ": AccessDeniedException")
	w.src.SetRegion(r)
	res := w.run(false, 0)
	blockers := strings.Join(res.Blockers, "\n")
	if res.Outcome != AccountWideBlocked {
		t.Fatalf("%+v", res)
	}
	if !strings.Contains(blockers, "us-west-2: could not be read in full") || !strings.Contains(blockers, "lambda:ListTags") {
		t.Errorf("blockers:\n%s\nwant us-west-2 not read in full, naming lambda:ListTags", blockers)
	}
	if strings.Contains(blockers, "that lagotto does not remove") {
		t.Errorf("blockers:\n%s\nname a function whose tags are unread as one lagotto does not remove", blockers)
	}
}
