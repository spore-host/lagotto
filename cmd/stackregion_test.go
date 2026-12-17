package cmd

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spore-host/lagotto/pkg/deploy"
	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// TestTeardownsRefuseAStackRegion (lagotto#348 review): `lagotto deploy
// --teardown` and `lagotto teardown` delete nothing in a region a
// CloudFormation stack owns (deploy.RegionStack), one tagged as a stack's
// that cannot be read, or one where the tags of what they delete cannot be
// read: the stack's poller uses the whole region, and deleting any of it
// outside CloudFormation leaves the stack broken.
func TestTeardownsRefuseAStackRegion(t *testing.T) {
	reason := deploy.StackRegionReason("lagotto-prod")
	denied := errors.New("AccessDenied")
	owned := deploy.RegionStackRead{Owner: deploy.StackOwner{Name: "lagotto-prod", Key: "lagotto-prod"}}
	unreadStack := deploy.RegionStackRead{Owner: deploy.StackOwner{Name: "lagotto-prod", Key: "lagotto-prod", Unread: true}, StackErr: denied}
	for _, tc := range []struct {
		name        string
		forDeploy   deploy.RegionStackRead
		forTeardown deploy.RegionStackRead
		want        []string
	}{
		{"the stack's region", owned, owned, []string{"not deleting anything in us-", reason, "list-stack-resources --stack-name lagotto-prod"}},
		{"the stack unreadable", unreadStack, unreadStack, []string{"not deleting anything in us-", "tagged as CloudFormation stack lagotto-prod's", "AccessDenied", reason}},
		{"what it deletes unreadable",
			deploy.RegionStackRead{Unread: map[string]error{deploy.FunctionResource: denied}},
			deploy.RegionStackRead{Unread: map[string]error{deploy.TableResource(watchesTable): denied}},
			[]string{"not deleting anything in us-", "could not read the tags of ", "which this deletes", "AccessDenied"}},
	} {
		t.Run("deploy --teardown/"+tc.name, func(t *testing.T) {
			f := &fakeAWS{pollerVersion: "0.70.0"}
			setFlagsForTest(t, deployCmd, map[string]string{"teardown": "true", "yes": "true"})
			installFakeAWS(t, f)
			prev := deployRegionStack
			t.Cleanup(func() { deployRegionStack = prev })
			deployRegionStack = func(context.Context, *deploy.Deployer, string, string) deploy.RegionStackRead { return tc.forDeploy }
			err := runDeploy(deployCmd, nil)
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want %q", err, want)
				}
			}
			for _, c := range f.calls {
				if c != "sts:GetCallerIdentity" {
					t.Errorf("called %s before the refusal", c)
				}
			}
		})
		t.Run("teardown/"+tc.name, func(t *testing.T) {
			tables := &fakeTables{empty: true}
			roles := &cmdRoleDeleter{exists: map[string]bool{runtimeiam.RoleName: true}}
			calls := stubTeardown(t, tables, roles, false, true)
			sched := &fakeLaunchSchedules{}
			stubLaunchSchedules(t, sched)
			stubRegionStack(t, tc.forTeardown)
			_, err := runTeardownForTest(t)
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want %q", err, want)
				}
			}
			if tables.deleted || sched.called || len(*calls) != 0 || len(roles.exists) != 1 {
				t.Errorf("deleted: tables=%t launch schedules=%t account-wide=%d", tables.deleted, sched.called, len(*calls))
			}
		})
	}

	// A read teardown does not need (finding 3): the poller function's,
	// throttled or denied, and the topic's, log group's and bucket's, in a
	// region with no stack tags. Its tables go.
	tables := &fakeTables{empty: true}
	stubTeardown(t, tables, &cmdRoleDeleter{exists: map[string]bool{}}, false, false)
	stubRegionStack(t, deploy.RegionStackRead{Unread: map[string]error{
		deploy.FunctionResource: errors.New("ThrottlingException: Rate exceeded"),
		deploy.TopicResource:    denied, deploy.LogGroupResource: denied, deploy.BucketResource: denied,
	}})
	if _, err := runTeardownForTest(t); err != nil || !tables.deleted {
		t.Errorf("unread resources it does not delete: %v, tables deleted %t", err, tables.deleted)
	}
	// Nor does deploy --teardown need the tables'.
	if err := refuseStackRegion("us-east-1", deploy.RegionStackRead{Unread: map[string]error{deploy.TableResource(watchesTable): denied}},
		deployTeardownDeletes("123456789012", "us-east-1", "")); err != nil {
		t.Errorf("deploy --teardown with a table unread: %v", err)
	}
	// lagotto's own region: teardown goes ahead.
	tables = &fakeTables{empty: true}
	stubTeardown(t, tables, &cmdRoleDeleter{exists: map[string]bool{}}, false, false)
	if _, err := runTeardownForTest(t); err != nil || !tables.deleted {
		t.Errorf("lagotto's own region: %v, tables deleted %t", err, tables.deleted)
	}
}

// TestDeployTeardownDeletes: deploy --teardown deletes the default artifact
// bucket unless --lambda-bucket names it, so only then is the bucket's tag
// read one it needs.
func TestDeployTeardownDeletes(t *testing.T) {
	const acct, region = "123456789012", "us-east-1"
	has := func(list []string, what string) bool {
		for _, w := range list {
			if w == what {
				return true
			}
		}
		return false
	}
	if got := deployTeardownDeletes(acct, region, ""); !has(got, deploy.BucketResource) || !has(got, deploy.FunctionResource) || has(got, deploy.TableResource(watchesTable)) {
		t.Errorf("default bucket: %v", got)
	}
	if got := deployTeardownDeletes(acct, region, deploy.DefaultBucketName(acct, region)); has(got, deploy.BucketResource) {
		t.Errorf("--lambda-bucket naming the default: %v", got)
	}
}
