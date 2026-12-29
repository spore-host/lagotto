package inventory_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/spore-host/lagotto/pkg/inventory"
	"github.com/spore-host/lagotto/pkg/inventory/inventorytest"
)

// unsent is a read that failed before AWS answered it, as the SDK reports a
// failed DNS lookup: the cold-cache failure that blocked the last mile in the
// libs#79 proofs.
func unsent(host string) error {
	return &smithyhttp.RequestSendError{Err: &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}}
}

// A region whose read never reached AWS is read once more, and one read that
// then succeeds makes the region readable (lagotto#398).
func TestGatherRereadsARegionWhoseReadWasNeverSent(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		fail       func(s *inventorytest.Source)
		reads      int  // of ap-northeast-1 Jobs
		unreadable bool // ap-northeast-1 after Gather
	}{
		"unsent once, then answered": {
			func(s *inventorytest.Source) {
				s.FailOnce("ap-northeast-1 Jobs", unsent("api.sagemaker.ap-northeast-1.amazonaws.com"))
			}, 2, false},
		"unsent every time": {
			func(s *inventorytest.Source) {
				s.Fail("ap-northeast-1 Jobs", unsent("api.sagemaker.ap-northeast-1.amazonaws.com"))
			}, 2, true},
		"answered with an error": {
			func(s *inventorytest.Source) { s.Fail("ap-northeast-1 Jobs", errors.New("AccessDeniedException")) }, 1, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := inventorytest.New("ap-northeast-1", "us-east-1")
			c.fail(s)
			f, err := inventory.Gather(ctx, s, "123456789012", inventory.Scope{AllRegions: true}, inventory.Options{})
			if err != nil {
				t.Fatal(err)
			}
			if got := s.Reads("ap-northeast-1 Jobs"); got != c.reads {
				t.Errorf("ap-northeast-1 Jobs read %d times, want %d", got, c.reads)
			}
			if got := s.Reads("us-east-1 Jobs"); got != 1 {
				t.Errorf("us-east-1 Jobs read %d times, want 1: only the region that failed is read again", got)
			}
			var r inventory.Region
			for _, x := range f.Regions {
				if x.Region == "ap-northeast-1" {
					r = x
				}
			}
			if r.ActivityUnknown != c.unreadable {
				t.Errorf("ActivityUnknown = %t, want %t; warnings %q", r.ActivityUnknown, c.unreadable, f.Warnings)
			}
			warned := strings.Contains(strings.Join(f.Warnings, "\n"), "ap-northeast-1: could not read the SageMaker training jobs")
			if warned != c.unreadable {
				t.Errorf("warned = %t, want %t: %q", warned, c.unreadable, f.Warnings)
			}
		})
	}
}
