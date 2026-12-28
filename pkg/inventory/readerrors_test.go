package inventory

import (
	"reflect"
	"testing"
)

// The blockers that say a region (or the footprint) could not be read in full
// carry what failed, so the log line that reports the run blocked says why
// (lagotto#398).
func TestReadErrorsAreSplitByRegion(t *testing.T) {
	f := Facts{
		Regions: []Region{{Region: "ap-south-1"}, {Region: "us-east-1"}},
		Warnings: []string{
			"ap-south-1: could not read the capacity reservations: dial tcp: i/o timeout",
			"us-east-1: could not read the poller: AccessDenied",
			"could not read the IAM roles: AccessDenied",
			"ap-south-1: could not read artifact bucket b: AccessDenied",
			"eu-west-9: not a region of Regions, so account-wide",
		},
	}
	if got, want := f.RegionReadErrors("ap-south-1"), []string{
		"could not read the capacity reservations: dial tcp: i/o timeout",
		"could not read artifact bucket b: AccessDenied",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("RegionReadErrors(ap-south-1) = %q, want %q", got, want)
	}
	if got := f.RegionReadErrors("eu-north-1"); got != nil {
		t.Errorf("RegionReadErrors(eu-north-1) = %q, want none", got)
	}
	if got, want := f.AccountReadErrors(), []string{
		"could not read the IAM roles: AccessDenied",
		"eu-west-9: not a region of Regions, so account-wide",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("AccountReadErrors = %q, want %q", got, want)
	}
	if got, want := WithReadErrors("ap-south-1: could not be read in full", f.RegionReadErrors("ap-south-1")),
		"ap-south-1: could not be read in full (could not read the capacity reservations: dial tcp: i/o timeout; could not read artifact bucket b: AccessDenied)"; got != want {
		t.Errorf("WithReadErrors = %q, want %q", got, want)
	}
	if got := WithReadErrors("x", nil); got != "x" {
		t.Errorf("WithReadErrors with no errors = %q, want x", got)
	}
}
