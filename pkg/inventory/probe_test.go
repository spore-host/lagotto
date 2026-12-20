package inventory

import (
	"context"
	"errors"
	"testing"

	fp "github.com/spore-host/libs/footprint"
	"github.com/spore-host/libs/permission"

	"github.com/spore-host/lagotto/pkg/runtimeiam"
)

// probingAccount is fakeAccount with probes (AccountProber), answering what
// answer says for each.
type probingAccount struct {
	fakeAccount
	answer map[string]error
	asked  *[]string
}

func (a probingAccount) can(what string) error {
	*a.asked = append(*a.asked, what)
	return a.answer[what]
}
func (a probingAccount) CanDeleteRole(_ context.Context, n string) error { return a.can("role " + n) }
func (a probingAccount) CanDeleteInstanceProfile(_ context.Context, n string) error {
	return a.can("profile " + n)
}
func (a probingAccount) CanDeletePolicy(context.Context) error { return a.can("policy") }

type probingRegion struct {
	fakeRegion
	answer map[string]error
	asked  *[]string
}

func (r probingRegion) CanDeleteScheduleGroup(_ context.Context, n string) error {
	*r.asked = append(*r.asked, r.region+" group "+n)
	return r.answer[r.region+" group "+n]
}

// TestDeleterProbes (libs#79): lagotto's Deleter is a footprint.Prober. Each
// type the account-wide teardown deletes asks its deleter's probe, changing
// nothing (no delete is made); any other type, or a deleter that is no
// prober, cannot tell.
func TestDeleterProbes(t *testing.T) {
	ctx := context.Background()
	f := &fakeDeleters{}
	var asked []string
	refused := errors.New("iam:DeleteRole: " + permission.ErrDenied.Error())
	answer := map[string]error{"role " + runtimeiam.RoleName: errors.Join(refused, permission.ErrDenied)}
	d := NewDeleter(nil, Deleters{AccountID: acct,
		Region:  func(region string) RegionDeleter { return probingRegion{fakeRegion{f, region}, answer, &asked} },
		Account: probingAccount{fakeAccount{f}, answer, &asked}})
	var _ fp.Prober = d

	res := func(typ, name, region string) fp.Resource { return fp.Resource{Type: typ, Name: name, Region: region} }
	for _, c := range []struct {
		r      fp.Resource
		asked  string
		denied bool
	}{
		{res(TypeRole, runtimeiam.SchedulerInvokeRoleName, Global), "role " + runtimeiam.SchedulerInvokeRoleName, false},
		{res(TypeRole, runtimeiam.RoleName, Global), "role " + runtimeiam.RoleName, true},
		{res(TypeInstanceProfile, runtimeiam.InstanceRoleName, Global), "profile " + runtimeiam.InstanceRoleName, false},
		{res(TypePolicy, "lagotto-cli-user", Global), "policy", false},
		{res(TypeScheduleGroup, runtimeiam.TeardownScheduleGroup, "us-west-2"), "us-west-2 group " + runtimeiam.TeardownScheduleGroup, false},
	} {
		asked = nil
		err := d.CanDelete(ctx, c.r)
		if (err != nil) != c.denied || permission.Denied(err) != c.denied {
			t.Errorf("%s %s: CanDelete = %v, want denied %v", c.r.Type, c.r.Name, err, c.denied)
		}
		if len(asked) != 1 || asked[0] != c.asked {
			t.Errorf("%s %s: asked %v, want %q", c.r.Type, c.r.Name, asked, c.asked)
		}
	}
	// A type with no probe cannot tell; nor can a deleter with none.
	if err := d.CanDelete(ctx, res(TypeTable, "lagotto-watches", "us-west-2")); !errors.Is(err, fp.ErrNoProbe) {
		t.Errorf("a table: %v, want ErrNoProbe", err)
	}
	plain := NewDeleter(nil, f.deleters())
	for _, r := range []fp.Resource{res(TypeRole, runtimeiam.RoleName, Global), res(TypeInstanceProfile, runtimeiam.InstanceRoleName, Global),
		res(TypePolicy, "lagotto-cli-user", Global), res(TypeScheduleGroup, runtimeiam.TeardownScheduleGroup, "us-west-2")} {
		if err := plain.CanDelete(ctx, r); !errors.Is(err, fp.ErrNoProbe) {
			t.Errorf("%s with no prober: %v, want ErrNoProbe", r.Type, err)
		}
	}
	if len(f.calls) != 0 {
		t.Errorf("a probe deleted %v", f.calls)
	}
}
