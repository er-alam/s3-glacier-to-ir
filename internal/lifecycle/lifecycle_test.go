package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

type apiErr struct{ code string }

func (e apiErr) Error() string                 { return e.code }
func (e apiErr) ErrorCode() string             { return e.code }
func (e apiErr) ErrorMessage() string          { return e.code }
func (e apiErr) ErrorFault() smithy.ErrorFault { return smithy.FaultClient }

type fakeAPI struct {
	out *s3.GetBucketLifecycleConfigurationOutput
	err error
}

func (f *fakeAPI) GetBucketLifecycleConfiguration(context.Context, *s3.GetBucketLifecycleConfigurationInput, ...func(*s3.Options)) (*s3.GetBucketLifecycleConfigurationOutput, error) {
	return f.out, f.err
}

func rule(id, prefix string, sc types.TransitionStorageClass) types.LifecycleRule {
	return types.LifecycleRule{
		ID:          aws.String(id),
		Status:      types.ExpirationStatusEnabled,
		Filter:      &types.LifecycleRuleFilter{Prefix: aws.String(prefix)},
		Transitions: []types.Transition{{StorageClass: sc, Days: aws.Int32(30)}},
	}
}

func TestInspectNoConfig(t *testing.T) {
	f := &fakeAPI{err: apiErr{"NoSuchLifecycleConfiguration"}}
	off, err := Inspect(context.Background(), f, "b", []string{"any/key"})
	if err != nil {
		t.Fatal(err)
	}
	if len(off) != 0 {
		t.Errorf("expected no offenders, got %v", off)
	}
}

func TestInspectMatchesKeyPrefix(t *testing.T) {
	f := &fakeAPI{out: &s3.GetBucketLifecycleConfigurationOutput{Rules: []types.LifecycleRule{
		rule("to-glacier", "data/", types.TransitionStorageClassGlacier),
		rule("to-deep", "archive/", types.TransitionStorageClassDeepArchive),
		rule("to-ia", "data/", types.TransitionStorageClassStandardIa),
	}}}

	// Keys only under data/: to-glacier matches (cold), to-ia is not cold,
	// to-deep's archive/ prefix does not match any key.
	off, err := Inspect(context.Background(), f, "b", []string{"data/file.pdf", "data/x.zip"})
	if err != nil {
		t.Fatal(err)
	}
	if len(off) != 1 || off[0].RuleID != "to-glacier" {
		t.Fatalf("offenders = %v, want [to-glacier]", off)
	}
}

func TestInspectEmptyPrefixMatchesAll(t *testing.T) {
	f := &fakeAPI{out: &s3.GetBucketLifecycleConfigurationOutput{Rules: []types.LifecycleRule{
		{
			ID:          aws.String("all"),
			Status:      types.ExpirationStatusEnabled,
			Filter:      &types.LifecycleRuleFilter{},
			Transitions: []types.Transition{{StorageClass: types.TransitionStorageClassDeepArchive}},
		},
	}}}
	off, err := Inspect(context.Background(), f, "b", []string{"whatever/key"})
	if err != nil {
		t.Fatal(err)
	}
	if len(off) != 1 {
		t.Errorf("empty-prefix rule should match, got %v", off)
	}
}

func TestInspectAllAggregates(t *testing.T) {
	f := &fakeAPI{out: &s3.GetBucketLifecycleConfigurationOutput{Rules: []types.LifecycleRule{
		rule("to-glacier", "", types.TransitionStorageClassGlacier),
	}}}
	off, denied, err := InspectAll(context.Background(), f, map[string][]string{
		"b1": {"k1"},
		"b2": {"k2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(denied) != 0 {
		t.Errorf("unexpected denied buckets: %v", denied)
	}
	if len(off) != 2 {
		t.Errorf("expected one offender per bucket, got %v", off)
	}
}

func TestInspectAccessDenied(t *testing.T) {
	f := &fakeAPI{err: apiErr{"AccessDenied"}}
	if _, err := Inspect(context.Background(), f, "b", []string{"k"}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied, got %v", err)
	}
}

func TestInspectAllCollectsDenied(t *testing.T) {
	f := &fakeAPI{err: apiErr{"AccessDenied"}}
	off, denied, err := InspectAll(context.Background(), f, map[string][]string{
		"bravo": {"k"},
		"alpha": {"k"},
	})
	if err != nil {
		t.Fatalf("AccessDenied should not be fatal: %v", err)
	}
	if len(off) != 0 {
		t.Errorf("unexpected offenders: %v", off)
	}
	// Sorted, both buckets present.
	if len(denied) != 2 || denied[0] != "alpha" || denied[1] != "bravo" {
		t.Errorf("denied = %v, want [alpha bravo]", denied)
	}
}
