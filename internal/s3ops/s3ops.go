// Package s3ops wraps the S3 object operations the tool needs — HeadObject,
// RestoreObject and a self-CopyObject that rewrites an object's storage class to
// GLACIER_IR — behind a small, mockable interface. Version IDs are supported for
// versioned buckets.
package s3ops

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// API is the subset of the S3 client used for per-object operations. The
// concrete *s3.Client satisfies it; tests provide fakes.
type API interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	RestoreObject(context.Context, *s3.RestoreObjectInput, ...func(*s3.Options)) (*s3.RestoreObjectOutput, error)
	CopyObject(context.Context, *s3.CopyObjectInput, ...func(*s3.Options)) (*s3.CopyObjectOutput, error)
}

// Client wraps an API.
type Client struct {
	api API
}

// New constructs a Client.
func New(api API) *Client { return &Client{api: api} }

// HeadResult is the distilled output of HeadObject relevant to transitioning.
type HeadResult struct {
	// StorageClass is the object's class. S3 omits it for STANDARD objects, in
	// which case this is the empty StorageClass.
	StorageClass types.StorageClass
	// RestoreOngoing is nil when there is no Restore header, otherwise reflects
	// ongoing-request: true => in progress, false => complete.
	RestoreOngoing *bool
	// RestoreExpiry is the parsed expiry-date in RFC3339, or "" when absent.
	RestoreExpiry string
}

func versionPtr(v string) *string {
	if v == "" {
		return nil
	}
	return aws.String(v)
}

// Head inspects an object's storage class and restore state.
func (c *Client) Head(ctx context.Context, bucket, key, versionID string) (HeadResult, error) {
	out, err := c.api.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(key),
		VersionId: versionPtr(versionID),
	})
	if err != nil {
		return HeadResult{}, fmt.Errorf("head %q: %w", key, err)
	}
	ongoing, expiry := parseRestore(out.Restore)
	return HeadResult{
		StorageClass:   out.StorageClass,
		RestoreOngoing: ongoing,
		RestoreExpiry:  expiry,
	}, nil
}

// Restore issues a temporary restore for a Glacier/Deep Archive object.
func (c *Client) Restore(ctx context.Context, bucket, key, versionID string, tier types.Tier, days int32) error {
	_, err := c.api.RestoreObject(ctx, &s3.RestoreObjectInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(key),
		VersionId: versionPtr(versionID),
		RestoreRequest: &types.RestoreRequest{
			Days:                 aws.Int32(days),
			GlacierJobParameters: &types.GlacierJobParameters{Tier: tier},
		},
	})
	if err != nil {
		return fmt.Errorf("restore %q: %w", key, err)
	}
	return nil
}

// CopyToIR copies an object onto itself, rewriting its storage class to
// GLACIER_IR while preserving metadata (MetadataDirective=COPY). For a versioned
// source it copies the specified version; the destination becomes a new current
// version in GLACIER_IR.
func (c *Client) CopyToIR(ctx context.Context, bucket, key, versionID string) error {
	_, err := c.api.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(key),
		CopySource:        aws.String(copySource(bucket, key, versionID)),
		StorageClass:      types.StorageClassGlacierIr,
		MetadataDirective: types.MetadataDirectiveCopy,
	})
	if err != nil {
		return fmt.Errorf("copy %q to GLACIER_IR: %w", key, err)
	}
	return nil
}

// copySource builds a URL-escaped CopySource ("bucket/key"), preserving slash
// separators and appending ?versionId when set.
func copySource(bucket, key, versionID string) string {
	u := url.URL{Path: bucket + "/" + key}
	if versionID != "" {
		u.RawQuery = "versionId=" + url.QueryEscape(versionID)
	}
	return u.String()
}

// parseRestore interprets the S3 Restore header, e.g.
//
//	ongoing-request="false", expiry-date="Fri, 21 Dec 2012 00:00:00 GMT"
//
// Returns (nil, "") when the header is absent.
func parseRestore(header *string) (*bool, string) {
	if header == nil {
		return nil, ""
	}
	ongoing := strings.Contains(*header, `ongoing-request="true"`)
	return &ongoing, parseExpiry(*header)
}

// parseExpiry extracts and normalizes the expiry-date to RFC3339, or returns ""
// if absent or unparseable.
func parseExpiry(header string) string {
	const marker = `expiry-date="`
	i := strings.Index(header, marker)
	if i < 0 {
		return ""
	}
	rest := header[i+len(marker):]
	j := strings.IndexByte(rest, '"')
	if j < 0 {
		return ""
	}
	raw := rest[:j]
	t, err := time.Parse(time.RFC1123, raw)
	if err != nil {
		return raw // surface the raw value rather than dropping it
	}
	return t.UTC().Format(time.RFC3339)
}
