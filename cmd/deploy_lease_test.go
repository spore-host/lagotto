package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/spore-host/libs/lifecycle"

	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

const leaseAcct = "123456789012"

// stubPollerRuntimePolicy makes deploy read doc (or err) as the poller
// role's runtime policy, for t.
func stubPollerRuntimePolicy(t *testing.T, doc string, err error) {
	t.Helper()
	prev := readPollerRuntimePolicy
	t.Cleanup(func() { readPollerRuntimePolicy = prev })
	readPollerRuntimePolicy = func(context.Context, aws.Config) (string, error) { return doc, err }
}

// currentRuntimePolicy is the runtime policy this release's setup writes.
func currentRuntimePolicy(t *testing.T) string {
	t.Helper()
	doc, err := runtimeiam.PolicyDocument("aws", leaseAcct, nil)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// preLeaseRuntimePolicy is the runtime policy without its lease statement,
// as a setup older than lagotto#326 wrote it.
func preLeaseRuntimePolicy(t *testing.T) string {
	t.Helper()
	var p struct {
		Version   string
		Statement []map[string]any
	}
	if err := json.Unmarshal([]byte(currentRuntimePolicy(t)), &p); err != nil {
		t.Fatal(err)
	}
	lease := runtimeiam.RegionalARN("aws", "dynamodb", leaseAcct, "table/"+runtimeiam.LifecycleTableName)
	var kept []map[string]any
	for _, st := range p.Statement {
		if st["Resource"] != lease {
			kept = append(kept, st)
		}
	}
	if len(kept) != len(p.Statement)-1 {
		t.Fatalf("the runtime policy's lease statement changed: %d of %d statements kept", len(kept), len(p.Statement))
	}
	p.Statement = kept
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestRefuseUnleasedPoller (lagotto#363 review): deploy refuses when the
// poller role's runtime policy does not grant the lease in the region, or
// cannot be read: this release's poller would refuse every scheduled launch,
// and a one-shot's schedule removes itself when it fires. A role or policy
// not there yet is a first deploy, which setup follows.
func TestRefuseUnleasedPoller(t *testing.T) {
	if err := refuseUnleasedPoller(currentRuntimePolicy(t), nil, "aws", "us-east-1", leaseAcct); err != nil {
		t.Errorf("this release's policy: %v", err)
	}
	gov, err := runtimeiam.PolicyDocument("aws-us-gov", leaseAcct, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := refuseUnleasedPoller(gov, nil, "aws-us-gov", "us-gov-west-1", leaseAcct); err != nil {
		t.Errorf("in aws-us-gov: %v", err)
	}
	for _, absent := range []error{runtimeiam.ErrRoleNotFound, runtimeiam.ErrPolicyNotFound} {
		if err := refuseUnleasedPoller("", absent, "aws", "us-east-1", leaseAcct); err != nil {
			t.Errorf("a first deploy (%v): %v", absent, err)
		}
	}
	err = refuseUnleasedPoller(preLeaseRuntimePolicy(t), nil, "aws", "us-east-1", leaseAcct)
	for _, want := range append([]string{"not deploying", "does not grant the teardown lease", "arn:aws:dynamodb:us-east-1:" + leaseAcct + ":table/spore-host-lifecycle",
		"a one-shot firing before the policy is updated would be lost", "Run 'lagotto setup' as an administrator first", "Nothing was changed"}, pollerLeaseActions()...) {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a pre-#326 policy: err = %v, want %q", err, want)
		}
	}
	// The policy of another partition grants nothing here.
	if err := refuseUnleasedPoller(gov, nil, "aws", "us-east-1", leaseAcct); err == nil {
		t.Error("an aws-us-gov policy passed for aws")
	}
	err = refuseUnleasedPoller("", errors.New("AccessDenied: iam:GetRolePolicy"), "aws", "us-east-1", leaseAcct)
	if err == nil || !strings.Contains(err.Error(), "could not read") || !strings.Contains(err.Error(), "Run 'lagotto setup' as an administrator first") {
		t.Errorf("an unreadable policy: %v", err)
	}
}

// TestDeployRefusesAnUnleasedPoller: the refusal comes before anything is
// asked, marked or changed: the account lookup is deploy's only call.
func TestDeployRefusesAnUnleasedPoller(t *testing.T) {
	f := &fakeAWS{}
	setFlagsForTest(t, deployCmd, map[string]string{"version": "0.70.0", "yes": "true"})
	installFakeAWS(t, f)
	stubPollerRuntimePolicy(t, preLeaseRuntimePolicy(t), nil)
	err := runDeploy(deployCmd, nil)
	if err == nil || !strings.Contains(err.Error(), "Run 'lagotto setup' as an administrator first") {
		t.Fatalf("err = %v", err)
	}
	for _, c := range f.calls {
		if c != "sts:GetCallerIdentity" {
			t.Errorf("called %s before the refusal", c)
		}
	}
	if f.leaseTable().Item(lifecycle.TableName, leaseKey) != nil {
		t.Error("deploy marked lagotto active before refusing")
	}
}
