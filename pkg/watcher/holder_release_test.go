package watcher

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
)

// fakeReleaseEC2 counts calls through the Release seam.
type fakeReleaseEC2 struct {
	cancelErr   error
	describeOut *ec2.DescribeCapacityReservationsOutput
	describeErr error
	cancels     int
	describes   int
	gotRegion   string
}

func (f *fakeReleaseEC2) CancelCapacityReservation(_ context.Context, _ *ec2.CancelCapacityReservationInput, _ ...func(*ec2.Options)) (*ec2.CancelCapacityReservationOutput, error) {
	f.cancels++
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	return &ec2.CancelCapacityReservationOutput{Return: aws.Bool(true)}, nil
}

func (f *fakeReleaseEC2) DescribeCapacityReservations(_ context.Context, _ *ec2.DescribeCapacityReservationsInput, _ ...func(*ec2.Options)) (*ec2.DescribeCapacityReservationsOutput, error) {
	f.describes++
	return f.describeOut, f.describeErr
}

func holderWith(f *fakeReleaseEC2) *Holder {
	return &Holder{releaseClient: func(region string) holderReleaseAPI { f.gotRegion = region; return f }}
}

func apiErr(code string) error {
	return &smithy.GenericAPIError{Code: code, Message: code}
}

func stateOut(st ec2types.CapacityReservationState) *ec2.DescribeCapacityReservationsOutput {
	return &ec2.DescribeCapacityReservationsOutput{CapacityReservations: []ec2types.CapacityReservation{{State: st}}}
}

// TestRelease_Idempotent is #203's idempotency contract: an already-ended
// reservation is success, not an error, and a still-active one that EC2
// refuses to cancel is an error.
func TestRelease_Idempotent(t *testing.T) {
	cases := []struct {
		name          string
		f             fakeReleaseEC2
		wantReleased  bool
		wantEnded     bool
		wantErr       bool
		wantNotPermit bool
		wantDescribes int
	}{
		{name: "active, cancelled now", wantReleased: true},
		{name: "not found", f: fakeReleaseEC2{cancelErr: apiErr("InvalidCapacityReservationId.NotFound")}, wantEnded: true},
		{name: "already cancelled", f: fakeReleaseEC2{cancelErr: apiErr("IncorrectState"), describeOut: stateOut(ec2types.CapacityReservationStateCancelled)}, wantEnded: true, wantDescribes: 1},
		{name: "already expired", f: fakeReleaseEC2{cancelErr: apiErr("IncorrectState"), describeOut: stateOut(ec2types.CapacityReservationStateExpired)}, wantEnded: true, wantDescribes: 1},
		{name: "gone by describe", f: fakeReleaseEC2{cancelErr: apiErr("IncorrectState"), describeErr: apiErr("InvalidCapacityReservationId.NotFound")}, wantEnded: true, wantDescribes: 1},
		{name: "still active, cancel refused", f: fakeReleaseEC2{cancelErr: apiErr("InternalError"), describeOut: stateOut(ec2types.CapacityReservationStateActive)}, wantErr: true, wantDescribes: 1},
		{name: "access denied", f: fakeReleaseEC2{cancelErr: apiErr("UnauthorizedOperation")}, wantErr: true, wantNotPermit: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.f
			got, err := holderWith(&f).Release(context.Background(), "us-west-2", "cr-0123")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if errors.Is(err, ErrReleaseNotPermitted) != tc.wantNotPermit {
				t.Errorf("errors.Is(err, ErrReleaseNotPermitted) = %v, want %v (err %v)", !tc.wantNotPermit, tc.wantNotPermit, err)
			}
			if got.Released != tc.wantReleased || got.AlreadyEnded != tc.wantEnded {
				t.Errorf("outcome = %+v, want Released=%v AlreadyEnded=%v", got, tc.wantReleased, tc.wantEnded)
			}
			if f.cancels != 1 {
				t.Errorf("CancelCapacityReservation called %d times, want 1", f.cancels)
			}
			if f.describes != tc.wantDescribes {
				t.Errorf("DescribeCapacityReservations called %d times, want %d", f.describes, tc.wantDescribes)
			}
			if f.gotRegion != "us-west-2" {
				t.Errorf("release client region = %q, want us-west-2", f.gotRegion)
			}
		})
	}
}

func TestRelease_EmptyIDNoCalls(t *testing.T) {
	f := &fakeReleaseEC2{}
	if _, err := holderWith(f).Release(context.Background(), "us-east-1", ""); err != nil {
		t.Fatal(err)
	}
	if f.cancels+f.describes != 0 {
		t.Errorf("empty id made %d EC2 calls", f.cancels+f.describes)
	}
}

// reservationOut is a DescribeCapacityReservations answer: one reservation in
// state st with tags t.
func reservationOut(st ec2types.CapacityReservationState, t map[string]string) *ec2.DescribeCapacityReservationsOutput {
	var ts []ec2types.Tag
	for k, v := range t {
		ts = append(ts, ec2types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return &ec2.DescribeCapacityReservationsOutput{CapacityReservations: []ec2types.CapacityReservation{{State: st, Tags: ts}}}
}

// TestReleaseOwned is lagotto#412: `lagotto cancel` releases a reservation
// only when its tags say a hold of lagotto's made it, both
// spore-host:managed-by=lagotto and lagotto:managed=true, and never
// spore-host:role=service. Any other is refused with how to release it by
// hand, and nothing is called on it but the read; one that cannot be read is
// refused too (fail closed); one that has ended is AlreadyEnded, whatever its
// tags, with nothing released.
func TestReleaseOwned(t *testing.T) {
	hold := map[string]string{"lagotto:managed": "true", "lagotto:watch-id": "w-1", "spore-host:managed-by": "lagotto", "spore-host:scope": "us-west-2"}
	active := ec2types.CapacityReservationStateActive
	for _, c := range []struct {
		name         string
		f            fakeReleaseEC2
		released     bool
		ended        bool
		notLagottos  string // part of the refusal's reason
		err          string // part of another error
		wantCancels  int
		wantDescribe int
	}{
		{name: "lagotto's hold", f: fakeReleaseEC2{describeOut: reservationOut(active, hold)}, released: true, wantCancels: 1, wantDescribe: 1},
		{name: "pending, lagotto's", f: fakeReleaseEC2{describeOut: reservationOut(ec2types.CapacityReservationStatePending, hold)}, released: true, wantCancels: 1, wantDescribe: 1},
		{name: "legacy tag only", f: fakeReleaseEC2{describeOut: reservationOut(active, map[string]string{"lagotto:managed": "true"})},
			notLagottos: "legacy lagotto:managed=true tag but not spore-host:managed-by=lagotto", wantDescribe: 1},
		{name: "managed-by without the hold marker", f: fakeReleaseEC2{describeOut: reservationOut(active, map[string]string{"spore-host:managed-by": "lagotto"})},
			notLagottos: "but not lagotto:managed=true", wantDescribe: 1},
		{name: "the service's", f: fakeReleaseEC2{describeOut: reservationOut(active, map[string]string{"lagotto:managed": "true", "spore-host:managed-by": "lagotto", "spore-host:role": "service"})},
			notLagottos: "spore-host:role=service", wantDescribe: 1},
		{name: "another tool's", f: fakeReleaseEC2{describeOut: reservationOut(active, map[string]string{"lagotto:managed": "true", "spore-host:managed-by": "spawn"})},
			notLagottos: "names spawn", wantDescribe: 1},
		{name: "untagged (the user's own)", f: fakeReleaseEC2{describeOut: reservationOut(active, nil)},
			notLagottos: "it is not tagged spore-host:managed-by=lagotto", wantDescribe: 1},
		{name: "unreadable", f: fakeReleaseEC2{describeErr: apiErr("UnauthorizedOperation")},
			err: "could not read it (ec2:DescribeCapacityReservations)", wantDescribe: 1},
		{name: "gone", f: fakeReleaseEC2{describeErr: apiErr("InvalidCapacityReservationId.NotFound")}, ended: true, wantDescribe: 1},
		{name: "none listed", f: fakeReleaseEC2{describeOut: &ec2.DescribeCapacityReservationsOutput{}}, ended: true, wantDescribe: 1},
		{name: "expired, legacy tag only", f: fakeReleaseEC2{describeOut: reservationOut(ec2types.CapacityReservationStateExpired, map[string]string{"lagotto:managed": "true"})},
			ended: true, wantDescribe: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := c.f
			got, err := holderWith(&f).ReleaseOwned(context.Background(), "us-west-2", "cr-0123")
			switch {
			case c.notLagottos != "":
				var nl *NotLagottosError
				if !errors.As(err, &nl) || !errors.Is(err, ErrNotLagottos) || !strings.Contains(err.Error(), c.notLagottos) ||
					!strings.Contains(err.Error(), "aws ec2 cancel-capacity-reservation --capacity-reservation-id cr-0123 --region us-west-2") {
					t.Errorf("err = %v, want a refusal saying %q and how to release it by hand", err, c.notLagottos)
				}
			case c.err != "":
				if err == nil || errors.Is(err, ErrNotLagottos) || !strings.Contains(err.Error(), c.err) {
					t.Errorf("err = %v, want one saying %q", err, c.err)
				}
			case err != nil:
				t.Errorf("err = %v", err)
			}
			if got.Released != c.released || got.AlreadyEnded != c.ended {
				t.Errorf("outcome = %+v, want Released=%v AlreadyEnded=%v", got, c.released, c.ended)
			}
			if f.cancels != c.wantCancels || f.describes != c.wantDescribe {
				t.Errorf("cancels %d describes %d, want %d and %d", f.cancels, f.describes, c.wantCancels, c.wantDescribe)
			}
		})
	}
	f := &fakeReleaseEC2{}
	if _, err := holderWith(f).ReleaseOwned(context.Background(), "us-east-1", ""); err != nil || f.cancels+f.describes != 0 {
		t.Errorf("empty id: err %v, %d calls", err, f.cancels+f.describes)
	}
}

// TestHoldTagsAreLagottos: what Hold tags a reservation with passes
// HoldNotLagottos, so `lagotto cancel` releases every hold lagotto makes.
func TestHoldTagsAreLagottos(t *testing.T) {
	f := &fakeHoldCreateEC2{}
	h := &Holder{createClient: func(string) holderCreateAPI { return f }}
	m := &MatchResult{Region: "us-west-2", InstanceType: "p5.48xlarge", AvailabilityZone: "us-west-2a"}
	if err := h.Hold(context.Background(), &Watch{WatchID: "w-1", OwnerID: "AIDAX"}, m); err != nil {
		t.Fatal(err)
	}
	if len(f.in) != 1 || len(f.in[0].TagSpecifications) != 1 {
		t.Fatalf("CreateCapacityReservation inputs %+v", f.in)
	}
	got := map[string]string{}
	for _, tg := range f.in[0].TagSpecifications[0].Tags {
		got[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
	}
	if why := HoldNotLagottos(got); why != "" {
		t.Errorf("a hold's own tags %v are refused: %s", got, why)
	}
}

type fakeHoldCreateEC2 struct {
	in []*ec2.CreateCapacityReservationInput
}

func (f *fakeHoldCreateEC2) CreateCapacityReservation(_ context.Context, in *ec2.CreateCapacityReservationInput, _ ...func(*ec2.Options)) (*ec2.CreateCapacityReservationOutput, error) {
	f.in = append(f.in, in)
	return &ec2.CreateCapacityReservationOutput{CapacityReservation: &ec2types.CapacityReservation{
		CapacityReservationId: aws.String("cr-new"), State: ec2types.CapacityReservationStateActive,
	}}, nil
}
