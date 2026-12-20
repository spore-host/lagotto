package cliiam

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"

	"github.com/spore-host/lagotto/pkg/awsarn"
	"github.com/spore-host/lagotto/pkg/permprobe"
)

// maxPolicyName is IAM's limit on a policy name.
const maxPolicyName = 128

// CanDeletePolicy checks, changing nothing, that the caller may make every
// call [DeletePolicy] makes (libs#79): each is sent on a policy that cannot
// exist, named with [PolicyName] as its prefix (package permprobe). nil:
// every one is allowed; an error wrapping permission.ErrDenied: IAM refused
// one; any other error: it cannot tell.
func CanDeletePolicy(ctx context.Context, client DeleteAPI, partition, accountID string) error {
	if partition == "" || accountID == "" {
		return errors.New("cliiam: cannot probe the policy delete: the account's partition or ID is unknown (lagotto#347)")
	}
	arn := aws.String(awsarn.IAM(partition, accountID, "policy"+PolicyPath+permprobe.Name(PolicyName, maxPolicyName)))
	return permprobe.Run(
		permprobe.Call{Action: "iam:GetPolicy", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.GetPolicy(ctx, &iam.GetPolicyInput{PolicyArn: arn})
			return err
		}},
		permprobe.Call{Action: "iam:ListEntitiesForPolicy", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.ListEntitiesForPolicy(ctx, &iam.ListEntitiesForPolicyInput{PolicyArn: arn})
			return err
		}},
		permprobe.Call{Action: "iam:ListPolicyVersions", NotFound: permprobe.NotFoundIAM, Read: true, Do: func() error {
			_, err := client.ListPolicyVersions(ctx, &iam.ListPolicyVersionsInput{PolicyArn: arn})
			return err
		}},
		permprobe.Call{Action: "iam:DeletePolicyVersion", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DeletePolicyVersion(ctx, &iam.DeletePolicyVersionInput{PolicyArn: arn, VersionId: aws.String("v2")})
			return err
		}},
		permprobe.Call{Action: "iam:DeletePolicy", NotFound: permprobe.NotFoundIAM, Do: func() error {
			_, err := client.DeletePolicy(ctx, &iam.DeletePolicyInput{PolicyArn: arn})
			return err
		}},
	)
}
