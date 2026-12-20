package cliiam

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/smithy-go"
	"github.com/spore-host/libs/permission"
)

// probePolicyIAM answers as IAM does for a policy that does not exist, unless
// answer says otherwise, and records each call and its policy ARN.
type probePolicyIAM struct {
	answer map[string]error
	calls  []string
	arns   []string
}

func (p *probePolicyIAM) do(op string, arn *string) error {
	p.calls, p.arns = append(p.calls, op), append(p.arns, aws.ToString(arn))
	if err, ok := p.answer[op]; ok {
		return err
	}
	return &iamtypes.NoSuchEntityException{Message: aws.String("not found")}
}

func (p *probePolicyIAM) GetPolicy(_ context.Context, in *iam.GetPolicyInput, _ ...func(*iam.Options)) (*iam.GetPolicyOutput, error) {
	return &iam.GetPolicyOutput{}, p.do("GetPolicy", in.PolicyArn)
}
func (p *probePolicyIAM) ListEntitiesForPolicy(_ context.Context, in *iam.ListEntitiesForPolicyInput, _ ...func(*iam.Options)) (*iam.ListEntitiesForPolicyOutput, error) {
	return &iam.ListEntitiesForPolicyOutput{}, p.do("ListEntitiesForPolicy", in.PolicyArn)
}
func (p *probePolicyIAM) ListPolicyVersions(_ context.Context, in *iam.ListPolicyVersionsInput, _ ...func(*iam.Options)) (*iam.ListPolicyVersionsOutput, error) {
	return &iam.ListPolicyVersionsOutput{}, p.do("ListPolicyVersions", in.PolicyArn)
}
func (p *probePolicyIAM) DeletePolicyVersion(_ context.Context, in *iam.DeletePolicyVersionInput, _ ...func(*iam.Options)) (*iam.DeletePolicyVersionOutput, error) {
	return &iam.DeletePolicyVersionOutput{}, p.do("DeletePolicyVersion", in.PolicyArn)
}
func (p *probePolicyIAM) DeletePolicy(_ context.Context, in *iam.DeletePolicyInput, _ ...func(*iam.Options)) (*iam.DeletePolicyOutput, error) {
	return &iam.DeletePolicyOutput{}, p.do("DeletePolicy", in.PolicyArn)
}

// TestCanDeletePolicy (libs#79): every call DeletePolicy makes, on a policy
// that cannot exist in the account's partition, never on lagotto-cli-user.
func TestCanDeletePolicy(t *testing.T) {
	ctx := context.Background()
	p := &probePolicyIAM{}
	if err := CanDeletePolicy(ctx, p, "aws-us-gov", "123456789012"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(p.calls, ","); got != "GetPolicy,ListEntitiesForPolicy,ListPolicyVersions,DeletePolicyVersion,DeletePolicy" {
		t.Errorf("calls %s", got)
	}
	for _, arn := range p.arns {
		name := arn[strings.LastIndex(arn, "/")+1:]
		if arn == PolicyARN("aws-us-gov", "123456789012") || !permission.IsProbeName(name) ||
			!strings.HasPrefix(arn, "arn:aws-us-gov:iam::123456789012:policy/"+PolicyName+"-") || len(name) > 128 {
			t.Errorf("probed %s", arn)
		}
	}
	p = &probePolicyIAM{answer: map[string]error{"ListEntitiesForPolicy": &smithy.GenericAPIError{Code: "AccessDenied", Message: "no"}}}
	if err := CanDeletePolicy(ctx, p, "aws", "123456789012"); !permission.Denied(err) || len(p.calls) != 2 {
		t.Errorf("denied: %v after %v", err, p.calls)
	}
	p = &probePolicyIAM{answer: map[string]error{"DeletePolicy": &smithy.GenericAPIError{Code: "ServiceFailure", Message: "try again"}}}
	if err := CanDeletePolicy(ctx, p, "aws", "123456789012"); err == nil || permission.Denied(err) {
		t.Errorf("a service failure: %v", err)
	}
	if err := CanDeletePolicy(ctx, &probePolicyIAM{}, "", "123456789012"); err == nil {
		t.Error("an unknown partition: allowed")
	}
}
