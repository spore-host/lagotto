package inventory

import (
	"context"
	"errors"
	"strings"
	"testing"

	fp "github.com/spore-host/libs/footprint"

	"github.com/spore-host/lagotto/pkg/deploy"
)

// errTagsDenied is the poller's PollerInfo.TagsErr for a caller without
// lambda:ListTags, as deploy.InspectPoller words it.
var errTagsDenied = errors.New(deploy.FunctionTagsNeedListTags + ", and returned function " + deploy.PollerFunctionName +
	" without them: AccessDeniedException: not authorized to perform: lambda:ListTags")

// TestAWSPollerTagsUnread (lagotto#417): GetFunction without lambda:ListTags
// returns the function with no tags. The source returns it, with why its
// tags are unread, and no error: it is there.
func TestAWSPollerTagsUnread(t *testing.T) {
	r := &awsRegion{region: "us-east-1", accountID: acct,
		poller: fakePollerReader{info: deploy.PollerInfo{Exists: true, RoleARN: "arn:role", TagsErr: errTagsDenied}}}
	it, role, err := r.Poller(context.Background())
	if err != nil || it == nil {
		t.Fatalf("poller %+v, %v: want the function", it, err)
	}
	if !errors.Is(it.TagsErr, errTagsDenied) || it.Tags != nil || role != "arn:role" {
		t.Errorf("item %+v, role %q: want TagsErr set and no tags", it, role)
	}
}

// TestFunctionTagsUnreadFailClosed (lagotto#417): lagotto's own poller read
// without lambda:ListTags has no tags to show. It is not foreign: it is
// listed, never deletable, with a reason that says its tags could not be
// read and that lambda:ListTags reads them; its region's read is incomplete,
// so nothing there is removable on it, and the warning says why.
func TestFunctionTagsUnreadFailClosed(t *testing.T) {
	src := realAccount()
	idle := src.regions["us-west-2"]
	fn := *idle.Function
	fn.Tags, fn.TagsErr = nil, errTagsDenied
	idle.Function = &fn
	src.regions["us-west-2"] = idle

	f, err := Gather(context.Background(), src, acct, Scope{AllRegions: true}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	reg := f.RegionFacts("us-west-2")
	if !reg.ActivityUnknown {
		t.Error("the region's read is complete with the poller's tags unread")
	}
	errs := strings.Join(f.RegionReadErrors("us-west-2"), "\n")
	if !strings.Contains(errs, "could not read the tags of the poller "+deploy.PollerFunctionName) || !strings.Contains(errs, "lambda:ListTags") {
		t.Errorf("read errors %q: want the poller's tags, and lambda:ListTags", errs)
	}

	rep := Classify(f, Options{}, now)
	row := wantClass(t, rep, TypeFunction, "us-west-2", deploy.PollerFunctionName, fp.ClassActive)
	if row.Deletable || !TagsUnread(row) {
		t.Errorf("function: deletable %t, reason %q; want it kept as tags unread", row.Deletable, row.Reason)
	}
	for _, want := range []string{"its tags could not be read", "lambda:ListTags"} {
		if !strings.Contains(row.Reason, want) {
			t.Errorf("reason %q does not say %q", row.Reason, want)
		}
	}
	if InUse(row) || IsStackKept(row) {
		t.Errorf("reason %q read as in use or a stack's", row.Reason)
	}
	// What the region holds is not removable on a partial read: before
	// lagotto#417 the tables went as litter here.
	for _, typ := range []string{TypeTable, TypeBucket, TypeTopic, TypeLogGroup, TypeSchedule} {
		for _, r := range rep.Resources {
			if r.Region == "us-west-2" && r.Type == typ && r.Deletable {
				t.Errorf("%s %s deletable with the poller's tags unread", typ, r.Name)
			}
		}
	}
	// A region read in full keeps its verdicts.
	if r := wantClass(t, rep, TypeTable, "eu-west-1", "lagotto-watches", fp.ClassLitter); !r.Deletable {
		t.Errorf("eu-west-1's orphan table: %s", r.Reason)
	}
}

// TestTagsUnreadReason pins the reason and its test.
func TestTagsUnreadReason(t *testing.T) {
	why := TagsUnreadReason(errTagsDenied)
	if !strings.HasPrefix(why, "its tags could not be read") || !strings.Contains(why, "lambda:ListTags") {
		t.Errorf("reason %q", why)
	}
	if !TagsUnread(fp.Resource{Reason: why}) {
		t.Error("TagsUnread is false for its own reason")
	}
	if TagsUnread(fp.Resource{Reason: why, Deletable: true}) || TagsUnread(fp.Resource{Reason: fp.ReasonInUse}) {
		t.Error("TagsUnread is true for a deletable resource, or another reason")
	}
}
