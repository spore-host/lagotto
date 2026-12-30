package watcher

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// tagFailDynamo has every table present, fails ListTagsOfResource, and records
// DeleteTable calls. Other dynamoAPI methods panic through the nil embedding.
type tagFailDynamo struct {
	dynamoAPI
	deleted []string
}

func (f *tagFailDynamo) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	arn := "arn:aws:dynamodb:us-west-2:123456789012:table/" + aws.ToString(in.TableName)
	return &dynamodb.DescribeTableOutput{Table: &types.TableDescription{TableArn: aws.String(arn)}}, nil
}

func (f *tagFailDynamo) ListTagsOfResource(context.Context, *dynamodb.ListTagsOfResourceInput, ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	return nil, errors.New("AccessDeniedException: not authorized to perform dynamodb:ListTagsOfResource")
}

func (f *tagFailDynamo) DeleteTable(_ context.Context, in *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(in.TableName))
	return &dynamodb.DeleteTableOutput{}, nil
}

// An explicit `lagotto teardown` that cannot read a table's tags fails naming
// the table rather than silently leaving it behind (#250), and deletes
// nothing: every table's tags say whether it is lagotto's (lagotto#329), so
// the watches table, read first, stops it.
func TestDeleteTables_UnreadableTagsIsAnError(t *testing.T) {
	f := &tagFailDynamo{}
	s := &Store{client: f, watchesTable: "w", historyTable: "h", scheduledTable: "s"}

	res, err := s.DeleteTables(context.Background())
	if err == nil || !strings.Contains(err.Error(), `"w"`) || !errors.Is(err, errTagsUnreadable) {
		t.Fatalf("err = %v, want an unreadable-tags error naming table w", err)
	}
	if len(res.Deleted) != 0 || len(f.deleted) != 0 {
		t.Errorf("deleted %v (calls %v), want nothing", res.Deleted, f.deleted)
	}
}

// tagsDynamo has the tables of tags (by name, nil for one with none), and
// records DeleteTable calls; a table it does not list is absent.
type tagsDynamo struct {
	dynamoAPI
	tags    map[string]map[string]string
	deleted []string
}

func (f *tagsDynamo) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	name := aws.ToString(in.TableName)
	if _, ok := f.tags[name]; !ok {
		return nil, &types.ResourceNotFoundException{Message: aws.String("Requested resource not found")}
	}
	return &dynamodb.DescribeTableOutput{Table: &types.TableDescription{TableArn: aws.String("arn:aws:dynamodb:us-west-2:123456789012:table/" + name)}}, nil
}

func (f *tagsDynamo) ListTagsOfResource(_ context.Context, in *dynamodb.ListTagsOfResourceInput, _ ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	arn := aws.ToString(in.ResourceArn)
	var out []types.Tag
	for k, v := range f.tags[arn[strings.LastIndex(arn, "/")+1:]] {
		out = append(out, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return &dynamodb.ListTagsOfResourceOutput{Tags: out}, nil
}

func (f *tagsDynamo) DeleteTable(_ context.Context, in *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(in.TableName))
	return &dynamodb.DeleteTableOutput{}, nil
}

// The tags a table lagotto creates carries (tableTags), and lagotto's other
// tag sets.
var (
	lagottoTableTags = map[string]string{"lagotto:managed": "cli", "spore-host:managed-by": "lagotto", "spore-host:scope": "us-west-2"}
	legacyCLITag     = map[string]string{"lagotto:managed": "cli"}
	serviceTags      = map[string]string{"spore-host:role": "service", "spore-host:component": "lagotto-tables"}
)

func plus(a, b map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// TestDeleteTables_OnlyWhatTheTagSaysIsLagottos (lagotto#329): `lagotto
// teardown` deletes a table only when it is tagged
// spore-host:managed-by=lagotto. One with only lagotto's name (no tags, or
// only the legacy lagotto:managed=cli), and one tagged spore-host:role=service
// (the infra account's live service tables have lagotto's names), even with
// lagotto's tag beside it, is left and reported, and nothing is called on it
// but the reads. Before, the watches and history tables were deleted by name.
func TestDeleteTables_OnlyWhatTheTagSaysIsLagottos(t *testing.T) {
	for _, c := range []struct {
		name          string
		w, h, s       map[string]string
		deleted, left string
	}{
		{"lagotto's", lagottoTableTags, lagottoTableTags, lagottoTableTags, "w,h,s", ""},
		{"name only", nil, nil, nil, "", "w,h,s"},
		{"legacy tag only", legacyCLITag, legacyCLITag, legacyCLITag, "", "w,h,s"},
		{"the live service's", serviceTags, plus(serviceTags, legacyCLITag), plus(serviceTags, lagottoTableTags), "", "w,h,s"},
		{"another tool's", map[string]string{"spore-host:managed-by": "spawn"}, lagottoTableTags, nil, "h", "w,s"},
	} {
		f := &tagsDynamo{tags: map[string]map[string]string{"w": c.w, "h": c.h, "s": c.s}}
		s := &Store{client: f, watchesTable: "w", historyTable: "h", scheduledTable: "s"}
		res, err := s.DeleteTables(context.Background())
		if err != nil {
			t.Fatalf("%s: DeleteTables: %v", c.name, err)
		}
		if got := strings.Join(res.Deleted, ","); got != c.deleted || strings.Join(f.deleted, ",") != c.deleted {
			t.Errorf("%s: deleted %v (calls %v), want [%s]", c.name, res.Deleted, f.deleted, c.deleted)
		}
		if got := strings.Join(res.Unmanaged, ","); got != c.left {
			t.Errorf("%s: left %v, want [%s]", c.name, res.Unmanaged, c.left)
		}
		// DeleteTable, the footprint's per-table deleter, judges the same.
		for _, n := range []string{"w", "h", "s"} {
			f2 := &tagsDynamo{tags: f.tags}
			out, err := (&Store{client: f2, watchesTable: "w", historyTable: "h", scheduledTable: "s"}).DeleteTable(context.Background(), n)
			want := TableUnmanaged
			if strings.Contains(","+c.deleted+",", ","+n+",") {
				want = TableDeleted
			}
			if err != nil || out != want {
				t.Errorf("%s: DeleteTable(%s) = %q, %v; want %q", c.name, n, out, err, want)
			}
		}
	}
}

// TestDeleteManagedTables_NeedsLagottosTagToo (lagotto#329): the poller's
// AUTO_DELETE_TABLES deletes a table only when it is lagotto's
// (spore-host:managed-by=lagotto, not spore-host:role=service) and carries
// lagotto:managed=cli, which a CloudFormation stack's table lacks. The legacy
// tag alone is not enough.
func TestDeleteManagedTables_NeedsLagottosTagToo(t *testing.T) {
	f := &tagsDynamo{tags: map[string]map[string]string{
		"w": legacyCLITag,                         // legacy tag only
		"h": lagottoTableTags,                     // lagotto's
		"s": plus(lagottoTableTags, serviceTags),  // the service's
		"x": {"spore-host:managed-by": "lagotto"}, // no lagotto:managed=cli: a stack's
	}}
	s := &Store{client: f, watchesTable: "w", historyTable: "h", scheduledTable: "s"}
	deleted, err := s.DeleteManagedTables(context.Background())
	if err != nil || strings.Join(deleted, ",") != "h" || strings.Join(f.deleted, ",") != "h" {
		t.Errorf("DeleteManagedTables = %v, %v (calls %v); want [h]", deleted, err, f.deleted)
	}
	f.deleted = nil
	s = &Store{client: f, watchesTable: "x", historyTable: "w", scheduledTable: "s"}
	if deleted, err := s.DeleteManagedTables(context.Background()); err != nil || len(deleted) != 0 || len(f.deleted) != 0 {
		t.Errorf("DeleteManagedTables over tables none of which is lagotto's and CLI-made = %v, %v; want none", deleted, err)
	}
}

// The poller's automatic teardown keeps its conservative behaviour: unreadable
// tags mean "not managed", never an error and never a delete.
func TestDeleteManagedTables_UnreadableTagsDeletesNothing(t *testing.T) {
	f := &tagFailDynamo{}
	s := &Store{client: f, watchesTable: "w", historyTable: "h", scheduledTable: "s"}

	deleted, err := s.DeleteManagedTables(context.Background())
	if err != nil || len(deleted) != 0 || len(f.deleted) != 0 {
		t.Errorf("DeleteManagedTables = %v, %v (calls %v); want nothing deleted, no error", deleted, err, f.deleted)
	}
}

// deletingDynamo reports every table present and lagotto-managed, but each
// DeleteTable fails the way DynamoDB does while an earlier delete is in flight.
type deletingDynamo struct{ dynamoAPI }

func (deletingDynamo) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	arn := "arn:aws:dynamodb:us-west-2:123456789012:table/" + aws.ToString(in.TableName)
	return &dynamodb.DescribeTableOutput{Table: &types.TableDescription{TableArn: aws.String(arn)}}, nil
}

func (deletingDynamo) ListTagsOfResource(context.Context, *dynamodb.ListTagsOfResourceInput, ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	return &dynamodb.ListTagsOfResourceOutput{Tags: []types.Tag{
		{Key: aws.String("lagotto:managed"), Value: aws.String("cli")},
		{Key: aws.String("spore-host:managed-by"), Value: aws.String("lagotto")},
	}}, nil
}

func (deletingDynamo) DeleteTable(_ context.Context, in *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	return nil, &types.ResourceInUseException{Message: aws.String("Attempt to change a resource which is still in use: Table is being deleted: " + aws.ToString(in.TableName))}
}

// Re-running teardown while the first run's deletes are still in progress
// reports the tables as absent instead of failing (seen live, #260).
func TestDeleteTables_TableBeingDeletedIsAbsent(t *testing.T) {
	s := &Store{client: deletingDynamo{}, watchesTable: "w", historyTable: "h", scheduledTable: "s"}
	res, err := s.DeleteTables(context.Background())
	if err != nil {
		t.Fatalf("DeleteTables: %v", err)
	}
	if strings.Join(res.Absent, ",") != "w,h,s" || len(res.Deleted) != 0 {
		t.Fatalf("got %+v, want all absent", res)
	}
	if tableBeingDeleted(&types.ResourceInUseException{Message: aws.String("Table is being created")}) {
		t.Fatal("a table being created is not being deleted")
	}
}
