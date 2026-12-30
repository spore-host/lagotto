package deploy

// Whether a CloudFormation stack owns lagotto's resources (lagotto#348). A
// stack's poller runs against its region's tables, topic, log group and
// bucket, so lagotto removes nothing in a region a stack owns: the stack is
// what removes it. OwningStack is the one rule, and every teardown applies
// it: pkg/inventory to what it reads (the poller's idle teardown, the
// account-wide check, `lagotto teardown --plan`), and RegionStack below to
// what `lagotto teardown` and `lagotto deploy --teardown` read.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	logstypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	fp "github.com/spore-host/libs/footprint"
)

// StackNameTag and StackIDTag are the tags CloudFormation puts on what a
// stack creates: the stack's name and its ARN. Nobody else can set or remove
// either. They are the ones footprint.Deletable holds a resource for too
// (libs#100).
const (
	StackNameTag = fp.StackNameTag
	StackIDTag   = fp.StackIDTag
)

// StackRef is the stack a resource's tags name.
type StackRef struct{ Name, ID string }

// TaggedStack is the stack tags name, if any, as footprint.TaggedStack reads
// them (a stack-id tag alone names one too), so the stack lagotto reads is
// the one the delete guard holds the resource for.
func TaggedStack(tags map[string]string) (StackRef, bool) {
	name, id, ok := fp.TaggedStack(fp.Resource{Tags: tags})
	return StackRef{Name: name, ID: id}, ok
}

// Key is what the stack is read by, and its read recorded under (StackStates):
// its ID when the tags carry one, since a stack recreated under the same name
// is another stack, else its name.
func (s StackRef) Key() string {
	if s.ID != "" {
		return s.ID
	}
	return s.Name
}

// StackStates is what reads of stacks found, by StackRef.Key: true when the
// stack is there, false when it is gone. A stack not in it was not read, or
// could not be.
type StackStates map[string]bool

// StackGone reports whether a stack in status is gone: DELETE_COMPLETE only.
// One being deleted still holds what it owns until it is, and one whose
// delete failed still holds it.
func StackGone(status cfntypes.StackStatus) bool {
	return status == cfntypes.StackStatusDeleteComplete
}

// StackOwner is the stack that owns resources (OwningStack).
type StackOwner struct {
	// Name is the stack's name, "" when no stack owns them.
	Name string
	// Key is its StackRef.Key.
	Key string
	// Unread means no read found it there: it was not read, or could not be.
	// It owns them all the same, so nothing is deleted on a guess.
	Unread bool
}

// Owned reports whether a stack owns them.
func (o StackOwner) Owned() bool { return o.Name != "" }

// OwningStack is the rule (lagotto#348): resources belong to a CloudFormation
// stack when any of their tags names one (StackNameTag), of whatever name,
// that a read has not found gone. A tag whose stack is gone is stale: a stack
// deleted with its resources retained leaves its tags on them, and nothing
// can remove those. Of several stacks, one found there is named before one
// unread, then the first by key.
func OwningStack(tags []map[string]string, states StackStates) StackOwner {
	var owner StackOwner
	for _, t := range tags {
		ref, ok := TaggedStack(t)
		if !ok {
			continue
		}
		there, read := states[ref.Key()]
		if read && !there {
			continue
		}
		c := StackOwner{Name: ref.Name, Key: ref.Key(), Unread: !read}
		if !owner.Owned() || (owner.Unread && !c.Unread) || (owner.Unread == c.Unread && c.Key < owner.Key) {
			owner = c
		}
	}
	return owner
}

// StackRegionReason is why lagotto removes nothing in a region a
// CloudFormation stack owns (lagotto#348): the stack's poller uses the whole
// region, and the stack is what removes it.
func StackRegionReason(stack string) string {
	return "region deployed by CloudFormation stack " + stack + "; delete the stack, then run `lagotto teardown`"
}

// What RegionStack reads, as RegionStackRead.Unread names them.
const (
	FunctionResource = "function " + PollerFunctionName
	TopicResource    = "SNS topic " + AlertsTopicName
	LogGroupResource = "log group " + PollerLogGroupName
	BucketResource   = "the artifact bucket"
)

// ErrAccountUnknown is why RegionStack leaves the topic, log group and bucket
// unread when it is given no account: their ARNs are named by it. Those are
// what say a stack owns the region when no table does, so a caller refuses
// on it whatever it deletes (lagotto#368 review).
var ErrAccountUnknown = errors.New("the account ID is unknown, and the ARNs these tags are read by are named by it")

// TableResource names table as RegionStackRead.Unread does.
func TableResource(name string) string { return "table " + name }

// RegionStackRead is what RegionStack found.
type RegionStackRead struct {
	// Owner is the stack that owns the region, if one does.
	Owner StackOwner
	// StackErr is why Owner's stack could not be read, when Owner.Unread.
	StackErr error
	// Unread are the resources whose tags could not be read, by name
	// (FunctionResource, TableResource, ...): a stack may own one. A caller
	// that would delete one refuses.
	Unread map[string]error
}

// RegionStack reads whether a CloudFormation stack owns lagotto's resources
// in d's region (OwningStack): the tags of the poller function, its topic and
// log group, the artifact bucket and the tables named, then each stack they
// name, one DescribeStacks each. A resource that is not there is skipped. One
// whose tags cannot be read is in Unread (the function too when GetFunction
// answers without its tags), and the rest are still judged, so
// a read the caller does not need (a throttle, or a permission it lacks)
// does not stop it. accountID "" leaves the topic, log group and bucket
// unread, with ErrAccountUnknown. d's partition (SetPartition) names their
// ARNs; unset, it is the region's.
func (d *Deployer) RegionStack(ctx context.Context, region, accountID string, tables []string) RegionStackRead {
	read := RegionStackRead{Unread: map[string]error{}}
	var tags []map[string]string
	add := func(what string, t map[string]string, err error) {
		if err != nil {
			read.Unread[what] = err
			return
		}
		if t != nil {
			tags = append(tags, t)
		}
	}
	// GetFunction can answer without the function's tags (TagsErr, no
	// lambda:ListTags): they are unread, not absent (lagotto#417).
	info, err := d.InspectPoller(ctx)
	if err == nil {
		err = info.TagsErr
	}
	add(FunctionResource, info.Tags, err)
	if accountID == "" {
		add(TopicResource, nil, ErrAccountUnknown)
		add(LogGroupResource, nil, ErrAccountUnknown)
		add(BucketResource, nil, ErrAccountUnknown)
	} else {
		t, err := d.topicTagsIfAny(ctx, region, accountID)
		add(TopicResource, t, err)
		t, err = d.logGroupTagsIfAny(ctx, region, accountID)
		add(LogGroupResource, t, err)
		t, err = d.bucketTagsIfAny(ctx, region, accountID)
		add(BucketResource, t, err)
	}
	for _, name := range tables {
		t, err := d.tableTagsIfAny(ctx, name)
		add(TableResource(name), t, err)
	}

	seen := map[string]bool{}
	var keys []string
	for _, t := range tags {
		if ref, ok := TaggedStack(t); ok && !seen[ref.Key()] {
			seen[ref.Key()] = true
			keys = append(keys, ref.Key())
		}
	}
	sort.Strings(keys)
	states, errs := StackStates{}, map[string]error{}
	for _, key := range keys {
		there, err := d.stackThere(ctx, key)
		if err != nil {
			errs[key] = err
			continue
		}
		states[key] = there
	}
	read.Owner = OwningStack(tags, states)
	if read.Owner.Unread {
		read.StackErr = errs[read.Owner.Key]
	}
	return read
}

// stackThere reads the stack key names (its name or ID): false when it does
// not exist or is gone (StackGone).
func (d *Deployer) stackThere(ctx context.Context, key string) (bool, error) {
	out, err := d.cfn.DescribeStacks(ctx, &cloudformation.DescribeStacksInput{StackName: aws.String(key)})
	if err != nil {
		// CloudFormation answers a ValidationError "does not exist" for a
		// stack it has no record of.
		if strings.Contains(err.Error(), "does not exist") {
			return false, nil
		}
		return false, fmt.Errorf("describe CloudFormation stack %s: %w", key, err)
	}
	for _, s := range out.Stacks {
		if aws.ToString(s.StackName) == key || aws.ToString(s.StackId) == key {
			return !StackGone(s.StackStatus), nil
		}
	}
	return false, nil
}

// topicTagsIfAny is the alerts topic's tags, nil when there is no topic.
func (d *Deployer) topicTagsIfAny(ctx context.Context, region, accountID string) (map[string]string, error) {
	out, err := d.sns.ListTagsForResource(ctx, &sns.ListTagsForResourceInput{
		ResourceArn: aws.String(d.arn("sns", region, accountID, AlertsTopicName)),
	}, inRegion(region))
	if err != nil {
		if isSNSNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	t := map[string]string{}
	for _, tag := range out.Tags {
		t[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return t, nil
}

// logGroupTagsIfAny is the poller log group's tags, nil when there is none.
func (d *Deployer) logGroupTagsIfAny(ctx context.Context, region, accountID string) (map[string]string, error) {
	out, err := d.logs.ListTagsForResource(ctx, &cloudwatchlogs.ListTagsForResourceInput{
		ResourceArn: aws.String(d.arn("logs", region, accountID, "log-group:"+PollerLogGroupName)),
	}, logsInRegion(region))
	if err != nil {
		var nf *logstypes.ResourceNotFoundException
		if errors.As(err, &nf) {
			return nil, nil
		}
		return nil, err
	}
	if out.Tags == nil {
		return map[string]string{}, nil
	}
	return out.Tags, nil
}

// bucketTagsIfAny is the tags of region's default artifact bucket, nil when
// accountID has no such bucket: there is none of the name, or another account
// owns the name (lagotto#368). No stack of accountID's owns another account's
// bucket, and DeleteArtifactBucket, whose every call carries
// ExpectedBucketOwner, never deletes one, so the latter is absent here as it
// is to inventory, which lists only the account's own buckets. S3 refuses
// both another account's bucket and a read this caller may not make with a
// 403, so a 403 is told apart by listing accountID's own buckets of the name;
// when they cannot be listed, or the bucket is among them, the read stays
// failed.
func (d *Deployer) bucketTagsIfAny(ctx context.Context, region, accountID string) (map[string]string, error) {
	t, err := d.bucketTags(ctx, DefaultBucketName(accountID, region), accountID)
	switch {
	case err == nil:
		return t, nil
	case isBucketNotFound(err):
		return nil, nil
	case !isS3Forbidden(err):
		return nil, err
	}
	regions, lerr := d.ArtifactBucketRegions(ctx, accountID)
	if lerr != nil {
		return nil, fmt.Errorf("%w (and could not tell whether this account owns it: %v)", err, lerr)
	}
	if !slices.Contains(regions, region) {
		return nil, nil
	}
	return nil, err
}

// tableTagsIfAny is the table's tags, nil when there is no table.
func (d *Deployer) tableTagsIfAny(ctx context.Context, name string) (map[string]string, error) {
	desc, err := d.ddb.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(name)})
	if err != nil {
		var nf *dynamodbtypes.ResourceNotFoundException
		if errors.As(err, &nf) {
			return nil, nil
		}
		return nil, err
	}
	if desc.Table == nil || desc.Table.TableArn == nil {
		return nil, fmt.Errorf("describe table %s: no ARN", name)
	}
	out, err := d.ddb.ListTagsOfResource(ctx, &dynamodb.ListTagsOfResourceInput{ResourceArn: desc.Table.TableArn})
	if err != nil {
		return nil, err
	}
	t := map[string]string{}
	for _, tag := range out.Tags {
		t[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return t, nil
}
