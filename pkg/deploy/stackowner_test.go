package deploy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	logstypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// TestOwningStack (lagotto#348 review): resources belong to the stack any of
// their tags names, of whatever name, unless a read found it gone; an
// unread stack owns them.
func TestOwningStack(t *testing.T) {
	tag := func(name, id string) map[string]string {
		t := map[string]string{StackNameTag: name, "spore-host:managed-by": "lagotto"}
		if id != "" {
			t[StackIDTag] = id
		}
		return t
	}
	prodID := "arn:aws:cloudformation:us-east-1:123456789012:stack/lagotto-prod/1"
	for _, tc := range []struct {
		name   string
		tags   []map[string]string
		states StackStates
		want   StackOwner
	}{
		{"no stack tags", []map[string]string{{"spore-host:managed-by": "lagotto"}}, nil, StackOwner{}},
		{"unread", []map[string]string{tag("lagotto-prod", prodID)}, nil, StackOwner{Name: "lagotto-prod", Key: prodID, Unread: true}},
		{"there", []map[string]string{tag("lagotto-prod", prodID)}, StackStates{prodID: true}, StackOwner{Name: "lagotto-prod", Key: prodID}},
		{"gone, whatever its name: a stale tag", []map[string]string{tag("lagotto-prod", prodID)}, StackStates{prodID: false}, StackOwner{}},
		{"by name, gone", []map[string]string{tag("ops", "")}, StackStates{"ops": false}, StackOwner{}},
		{"one gone, one unread", []map[string]string{tag("lagotto-prod", prodID), tag("ops", "")}, StackStates{prodID: false}, StackOwner{Name: "ops", Key: "ops", Unread: true}},
		{"one there before one unread", []map[string]string{tag("a", ""), tag("lagotto-prod", prodID)}, StackStates{prodID: true}, StackOwner{Name: "lagotto-prod", Key: prodID}},
		// The delete guard (footprint.TaggedStack, libs#100) takes a
		// stack-id tag alone for the stack it names, so lagotto reads it too.
		{"a stack-id tag alone, unread", []map[string]string{{StackIDTag: prodID}}, nil, StackOwner{Name: "lagotto-prod", Key: prodID, Unread: true}},
		{"a stack-id tag alone, gone", []map[string]string{{StackIDTag: prodID}}, StackStates{prodID: false}, StackOwner{}},
	} {
		if got := OwningStack(tc.tags, tc.states); got != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

// TestRegionStack (lagotto#348 review): what `lagotto teardown` and `deploy
// --teardown` judge a region by. A stack-tagged table makes it the stack's
// with the poller function gone; a stack of any name confirmed gone is a
// stale tag; a stack that cannot be read owns it; and a resource whose tags
// cannot be read is reported, not fatal, so the caller decides.
func TestRegionStack(t *testing.T) {
	const acct = "123456789012"
	prodID := "arn:aws:cloudformation:us-east-1:" + acct + ":stack/lagotto-prod/1"
	stackTags := map[string]string{StackNameTag: "lagotto-prod", StackIDTag: prodID}
	denied := errors.New("AccessDenied")
	type world struct {
		fn       *lambda.GetFunctionOutput // nil: no function
		fnErr    error
		topic    map[string]string // nil: no topic
		table    map[string]string // nil: no lagotto-watches table
		tableErr error
		stacks   map[string]cfntypes.StackStatus // absent key: does not exist
		stackErr error
	}
	for _, tc := range []struct {
		name       string
		w          world
		acct       string
		want       StackOwner
		wantErr    bool
		unread     []string
		stackReads int
	}{
		{"the function gone, a table the stack's (finding 4)",
			world{table: stackTags, stacks: map[string]cfntypes.StackStatus{prodID: cfntypes.StackStatusUpdateComplete}},
			acct, StackOwner{Name: "lagotto-prod", Key: prodID}, false, nil, 1},
		{"the topic the stack's",
			world{fn: &lambda.GetFunctionOutput{Tags: map[string]string{VersionTag: "0.70.0"}}, topic: stackTags, stacks: map[string]cfntypes.StackStatus{prodID: cfntypes.StackStatusCreateComplete}},
			acct, StackOwner{Name: "lagotto-prod", Key: prodID}, false, nil, 1},
		{"lagotto-prod deleted: a stale tag (finding 2)",
			world{table: stackTags, stacks: map[string]cfntypes.StackStatus{prodID: cfntypes.StackStatusDeleteComplete}},
			acct, StackOwner{}, false, nil, 1},
		{"lagotto-prod no longer known: a stale tag",
			world{fn: &lambda.GetFunctionOutput{Tags: stackTags}},
			acct, StackOwner{}, false, nil, 1},
		{"lagotto-prod unreadable: its region",
			world{table: stackTags, stackErr: denied},
			acct, StackOwner{Name: "lagotto-prod", Key: prodID, Unread: true}, true, nil, 1},
		{"the function unreadable, no stack tags (finding 3)",
			world{fnErr: denied, table: map[string]string{"lagotto:managed": "cli"}},
			acct, StackOwner{}, false, []string{FunctionResource}, 0},
		// GetFunction succeeds without lambda:ListTags, with no tags and a
		// TagsError: the function's tags are unread, not absent (lagotto#417).
		{"the function's tags not returned (no lambda:ListTags)",
			world{fn: tagsDeniedFunction(), table: map[string]string{"lagotto:managed": "cli"}},
			acct, StackOwner{}, false, []string{FunctionResource}, 0},
		{"a table unreadable",
			world{tableErr: denied},
			acct, StackOwner{}, false, []string{TableResource("lagotto-watches")}, 0},
		{"a re-run after a partial teardown: the function, topic and log group gone (review)",
			world{},
			acct, StackOwner{}, false, nil, 0},
		{"no account: the topic, log group and bucket unread",
			world{},
			"", StackOwner{}, false, []string{TopicResource, LogGroupResource, BucketResource}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &fakeLambda{getOut: tc.w.fn, getErr: tc.w.fnErr}
			if tc.w.fn == nil && tc.w.fnErr == nil {
				l.getErr = &lambdatypes.ResourceNotFoundException{Message: aws.String("Function not found")}
			}
			c := &keyedCFN{fakeCFN: &fakeCFN{}, stacks: tc.w.stacks, err: tc.w.stackErr}
			d := &Deployer{
				lambda: l, cfn: c,
				sns:  tagSNS{fakeSNS: &fakeSNS{}, tags: tc.w.topic},
				logs: tagLogs{fakeLogs: &fakeLogs{}},
				s3:   tagS3{fakeS3: &fakeS3{}},
				ddb:  &tagTables{tags: map[string]map[string]string{"lagotto-watches": tc.w.table}, err: tc.w.tableErr},
			}
			got := d.RegionStack(context.Background(), "us-east-1", tc.acct, []string{"lagotto-watches", "lagotto-match-history"})
			if got.Owner != tc.want || (got.StackErr != nil) != tc.wantErr || c.reads != tc.stackReads {
				t.Errorf("owner %+v (err %v, %d stack reads), want %+v (err %t, %d reads)", got.Owner, got.StackErr, c.reads, tc.want, tc.wantErr, tc.stackReads)
			}
			if len(got.Unread) != len(tc.unread) {
				t.Errorf("unread %v, want %v", got.Unread, tc.unread)
			}
			for _, what := range tc.unread {
				if got.Unread[what] == nil {
					t.Errorf("unread %v, want %s in it", got.Unread, what)
				}
				// Unread for want of the account says so: that refuses
				// any teardown (lagotto#368 review).
				if tc.acct == "" && !errors.Is(got.Unread[what], ErrAccountUnknown) {
					t.Errorf("%s unread with %v, want ErrAccountUnknown", what, got.Unread[what])
				}
			}
			// The tags unread for want of lambda:ListTags say so.
			if tc.w.fn != nil && tc.w.fn.TagsError != nil {
				if err := got.Unread[FunctionResource]; err == nil || !strings.Contains(err.Error(), "lambda:ListTags") {
					t.Errorf("function unread with %v, want it to name lambda:ListTags", err)
				}
			}
		})
	}
	if got := StackRegionReason("lagotto"); !strings.Contains(got, "CloudFormation stack lagotto") || !strings.HasSuffix(got, "then run `lagotto teardown`") {
		t.Errorf("reason %q", got)
	}
}

// TestRegionStackBucketOfAnotherAccount (lagotto#368): S3 answers a 403 both
// for a default bucket name another account owns (a squatted name) and for
// this account's bucket whose tags this caller may not read. The first is
// absent, as it is to inventory, so it stops nothing; the second, a list
// that cannot tell, and any other failed read are unread. Only a 403 costs
// the list.
func TestRegionStackBucketOfAnotherAccount(t *testing.T) {
	const acct, region = "123456789012", "us-east-1"
	accessDenied := &smithy.GenericAPIError{Code: "AccessDenied", Message: "Access Denied"}
	status403 := &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusForbidden}}, Err: errors.New("forbidden")}}
	for _, tc := range []struct {
		name    string
		tagErr  error
		buckets []string
		listErr error
		unread  bool
		lists   int
	}{
		{"another account's name", accessDenied, []string{DefaultBucketName(acct, "us-west-2")}, nil, false, 1},
		{"another account's name, a bare 403", status403, nil, nil, false, 1},
		{"this account's, its tags denied", accessDenied, []string{DefaultBucketName(acct, region)}, nil, true, 1},
		{"a 403, and the list denied", accessDenied, nil, errors.New("AccessDenied: s3:ListAllMyBuckets"), true, 1},
		{"a throttle", &smithy.GenericAPIError{Code: "SlowDown", Message: "Please reduce your request rate"}, nil, nil, true, 0},
		{"no bucket", &s3types.NoSuchBucket{Message: aws.String("The specified bucket does not exist")}, nil, nil, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeS3{getTagErr: tc.tagErr, bucketErr: tc.listErr}
			if tc.buckets != nil {
				f.bucketsBy = [][]string{tc.buckets}
			}
			l := &fakeLambda{getErr: &lambdatypes.ResourceNotFoundException{Message: aws.String("Function not found")}}
			d := &Deployer{
				lambda: l, cfn: &keyedCFN{fakeCFN: &fakeCFN{}},
				sns:  tagSNS{fakeSNS: &fakeSNS{}},
				logs: tagLogs{fakeLogs: &fakeLogs{}},
				s3:   f,
				ddb:  &tagTables{},
			}
			got := d.RegionStack(context.Background(), region, acct, nil)
			if (got.Unread[BucketResource] != nil) != tc.unread || len(got.Unread) > 1 || got.Owner.Owned() {
				t.Errorf("unread %v owner %+v, want the bucket unread %t", got.Unread, got.Owner, tc.unread)
			}
			if tc.listErr != nil && (got.Unread[BucketResource] == nil || !strings.Contains(got.Unread[BucketResource].Error(), "ListAllMyBuckets")) {
				t.Errorf("unread %v, want the list's error in it", got.Unread)
			}
			if n := f.called("ListBuckets"); n != tc.lists {
				t.Errorf("%d ListBuckets, want %d", n, tc.lists)
			}
			f.assertOwnerOnEvery(t, "GetBucketTagging")
		})
	}
}

// TestTopicTagsOfAMissingTopic (lagotto#368 review): SNS answers
// ListTagsForResource on a topic that is not there with code
// ResourceNotFound, which the SDK decodes as ResourceNotFoundException (not
// the NotFoundException GetTopicAttributes and DeleteTopic answer with). It
// is no topic, not a read that failed, so a `deploy --teardown` re-run after
// the topic went proceeds. Through the real SNS client, from the wire.
func TestTopicTagsOfAMissingTopic(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_ = r.ParseForm()
		if r.Form.Get("Action") != "ListTagsForResource" {
			t.Errorf("unexpected SNS call %q", r.Form.Get("Action"))
		}
		w.Header().Set("Content-Type", "text/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<ErrorResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><Error><Type>Sender</Type>`+
			`<Code>ResourceNotFound</Code><Message>Resource does not exist</Message></Error><RequestId>r-1</RequestId></ErrorResponse>`)
	}))
	t.Cleanup(srv.Close)
	d := &Deployer{sns: sns.NewFromConfig(aws.Config{
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{}, BaseEndpoint: aws.String(srv.URL),
		HTTPClient: srv.Client(), Retryer: func() aws.Retryer { return aws.NopRetryer{} },
	})}
	tags, err := d.topicTagsIfAny(context.Background(), "us-east-1", "123456789012")
	if err != nil || tags != nil || calls != 1 {
		t.Errorf("a missing topic: tags %v, err %v (%d calls); want none, no error", tags, err, calls)
	}
	var rnf *snstypes.ResourceNotFoundException
	if _, err := d.sns.ListTagsForResource(context.Background(), &sns.ListTagsForResourceInput{ResourceArn: aws.String("arn:aws:sns:us-east-1:123456789012:x")}); !errors.As(err, &rnf) {
		t.Errorf("the SDK decodes it as %T (%v), not ResourceNotFoundException: the fakes would not match it", err, err)
	}
}

// keyedCFN answers DescribeStacks by the stack it is asked for, by name or
// ID, as CloudFormation does: a stack it has no record of "does not exist".
type keyedCFN struct {
	*fakeCFN
	stacks map[string]cfntypes.StackStatus
	err    error
	reads  int
}

func (f *keyedCFN) DescribeStacks(_ context.Context, in *cloudformation.DescribeStacksInput, _ ...func(*cloudformation.Options)) (*cloudformation.DescribeStacksOutput, error) {
	f.reads++
	if f.err != nil {
		return nil, f.err
	}
	key := aws.ToString(in.StackName)
	st, ok := f.stacks[key]
	if !ok {
		return nil, errors.New("ValidationError: Stack with id " + key + " does not exist")
	}
	return &cloudformation.DescribeStacksOutput{Stacks: []cfntypes.Stack{{StackId: aws.String(key), StackName: aws.String("lagotto-prod"), StackStatus: st}}}, nil
}

// tagSNS has the alerts topic with tags, or none (nil tags).
type tagSNS struct {
	*fakeSNS
	tags map[string]string
}

func (f tagSNS) ListTagsForResource(context.Context, *sns.ListTagsForResourceInput, ...func(*sns.Options)) (*sns.ListTagsForResourceOutput, error) {
	if f.tags == nil {
		// What the SDK gives for SNS's answer to ListTagsForResource on a
		// missing topic: code ResourceNotFound (TestTopicTagsOfAMissingTopic).
		return nil, &snstypes.ResourceNotFoundException{Message: aws.String("Resource does not exist")}
	}
	out := &sns.ListTagsForResourceOutput{}
	for k, v := range f.tags {
		out.Tags = append(out.Tags, snstypes.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out, nil
}

// tagLogs has no log group; tagS3 no bucket.
type tagLogs struct{ *fakeLogs }

func (tagLogs) ListTagsForResource(context.Context, *cloudwatchlogs.ListTagsForResourceInput, ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.ListTagsForResourceOutput, error) {
	return nil, &logstypes.ResourceNotFoundException{Message: aws.String("The specified log group does not exist")}
}

type tagS3 struct{ *fakeS3 }

func (tagS3) GetBucketTagging(context.Context, *s3.GetBucketTaggingInput, ...func(*s3.Options)) (*s3.GetBucketTaggingOutput, error) {
	return nil, &s3types.NoSuchBucket{Message: aws.String("The specified bucket does not exist")}
}

// tagTables has the tables with tags (a nil entry, or none: no table).
type tagTables struct {
	tags map[string]map[string]string
	err  error
}

func (f *tagTables) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	name := aws.ToString(in.TableName)
	if f.err != nil && name == "lagotto-watches" {
		return nil, f.err
	}
	if f.tags[name] == nil {
		return nil, &dynamodbtypes.ResourceNotFoundException{Message: aws.String("Requested resource not found")}
	}
	return &dynamodb.DescribeTableOutput{Table: &dynamodbtypes.TableDescription{TableArn: aws.String("arn:aws:dynamodb:us-east-1:123456789012:table/" + name)}}, nil
}

func (f *tagTables) ListTagsOfResource(_ context.Context, in *dynamodb.ListTagsOfResourceInput, _ ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	name := aws.ToString(in.ResourceArn)
	name = name[strings.LastIndex(name, "/")+1:]
	out := &dynamodb.ListTagsOfResourceOutput{}
	for k, v := range f.tags[name] {
		out.Tags = append(out.Tags, dynamodbtypes.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return out, nil
}
