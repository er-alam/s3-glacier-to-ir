package s3ops

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestParseRestore(t *testing.T) {
	tests := []struct {
		name        string
		header      *string
		wantOngoing *bool
		wantExpiry  string
	}{
		{"absent", nil, nil, ""},
		{"ongoing", aws.String(`ongoing-request="true"`), boolp(true), ""},
		{
			"complete with expiry",
			aws.String(`ongoing-request="false", expiry-date="Sun, 22 Jun 2026 08:00:00 GMT"`),
			boolp(false),
			"2026-06-22T08:00:00Z",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotOngoing, gotExpiry := parseRestore(tt.header)
			if !eqBoolPtr(gotOngoing, tt.wantOngoing) {
				t.Errorf("ongoing = %v, want %v", deref(gotOngoing), deref(tt.wantOngoing))
			}
			if gotExpiry != tt.wantExpiry {
				t.Errorf("expiry = %q, want %q", gotExpiry, tt.wantExpiry)
			}
		})
	}
}

func TestCopySource(t *testing.T) {
	tests := []struct {
		name             string
		bucket, key, ver string
		want             string
	}{
		{"simple", "b", "path/to/file.pdf", "", "b/path/to/file.pdf"},
		{"spaces and amp", "b", "my file & x.txt", "", "b/my%20file%20&%20x.txt"},
		{"versioned", "b", "k", "v 1", "b/k?versionId=v+1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := copySource(tt.bucket, tt.key, tt.ver); got != tt.want {
				t.Errorf("copySource = %q, want %q", got, tt.want)
			}
		})
	}
}

// fakeS3 records inputs and returns scripted output.
type fakeS3 struct {
	headOut  *s3.HeadObjectOutput
	lastHead *s3.HeadObjectInput
	lastCopy *s3.CopyObjectInput
	lastRest *s3.RestoreObjectInput
}

func (f *fakeS3) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	f.lastHead = in
	return f.headOut, nil
}
func (f *fakeS3) RestoreObject(_ context.Context, in *s3.RestoreObjectInput, _ ...func(*s3.Options)) (*s3.RestoreObjectOutput, error) {
	f.lastRest = in
	return &s3.RestoreObjectOutput{}, nil
}
func (f *fakeS3) CopyObject(_ context.Context, in *s3.CopyObjectInput, _ ...func(*s3.Options)) (*s3.CopyObjectOutput, error) {
	f.lastCopy = in
	return &s3.CopyObjectOutput{}, nil
}

func TestHeadPropagatesVersionAndParses(t *testing.T) {
	f := &fakeS3{headOut: &s3.HeadObjectOutput{
		StorageClass: types.StorageClassDeepArchive,
		Restore:      aws.String(`ongoing-request="false", expiry-date="Sun, 22 Jun 2026 08:00:00 GMT"`),
	}}
	c := New(f)
	hr, err := c.Head(context.Background(), "b", "k", "ver1")
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(f.lastHead.VersionId) != "ver1" {
		t.Errorf("version not propagated: %v", f.lastHead.VersionId)
	}
	if hr.StorageClass != types.StorageClassDeepArchive || hr.RestoreExpiry != "2026-06-22T08:00:00Z" {
		t.Errorf("head = %+v", hr)
	}
}

func TestCopyToIRSetsClassAndDirective(t *testing.T) {
	f := &fakeS3{}
	c := New(f)
	if err := c.CopyToIR(context.Background(), "b", "k", ""); err != nil {
		t.Fatal(err)
	}
	if f.lastCopy.StorageClass != types.StorageClassGlacierIr {
		t.Errorf("storage class = %v", f.lastCopy.StorageClass)
	}
	if f.lastCopy.MetadataDirective != types.MetadataDirectiveCopy {
		t.Errorf("metadata directive = %v", f.lastCopy.MetadataDirective)
	}
}

func boolp(b bool) *bool { return &b }
func deref(b *bool) any {
	if b == nil {
		return nil
	}
	return *b
}
func eqBoolPtr(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
