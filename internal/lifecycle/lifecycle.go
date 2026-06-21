// Package lifecycle inspects a bucket's lifecycle configuration for rules that
// would transition the objects being processed back into GLACIER or
// DEEP_ARCHIVE. Such rules defeat the purpose of moving objects to GLACIER_IR,
// so the tool refuses to run unless the operator passes --force. Nothing here
// modifies a bucket.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

// API is the subset of the S3 client needed to read lifecycle configuration.
type API interface {
	GetBucketLifecycleConfiguration(context.Context, *s3.GetBucketLifecycleConfigurationInput, ...func(*s3.Options)) (*s3.GetBucketLifecycleConfigurationOutput, error)
}

// ErrAccessDenied indicates the lifecycle configuration could not be read
// because the caller lacks s3:GetLifecycleConfiguration. The safeguard cannot be
// verified for that bucket; the caller decides whether to proceed (--force).
var ErrAccessDenied = errors.New("access denied reading lifecycle configuration")

// Offender describes a lifecycle rule that would re-archive matching objects.
type Offender struct {
	Bucket       string
	RuleID       string
	Prefix       string
	StorageClass string
}

func (o Offender) String() string {
	id := o.RuleID
	if id == "" {
		id = "(unnamed)"
	}
	return fmt.Sprintf("bucket %q rule %q (prefix %q) transitions to %s", o.Bucket, id, o.Prefix, o.StorageClass)
}

// Inspect fetches the lifecycle configuration for bucket and returns any enabled
// rule that transitions to GLACIER/DEEP_ARCHIVE and whose prefix matches at
// least one of keys. A bucket with no lifecycle configuration yields no
// offenders and no error.
func Inspect(ctx context.Context, api API, bucket string, keys []string) ([]Offender, error) {
	out, err := api.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		if isNoSuchLifecycle(err) {
			return nil, nil
		}
		if isAccessDenied(err) {
			return nil, fmt.Errorf("%w: bucket %q", ErrAccessDenied, bucket)
		}
		return nil, fmt.Errorf("get bucket lifecycle for %q: %w", bucket, err)
	}
	var offenders []Offender
	for _, rule := range out.Rules {
		if rule.Status != types.ExpirationStatusEnabled {
			continue
		}
		prefix := rulePrefix(rule)
		if !matchesAny(prefix, keys) {
			continue
		}
		for _, tr := range rule.Transitions {
			if isColdGlacier(tr.StorageClass) {
				offenders = append(offenders, Offender{
					Bucket:       bucket,
					RuleID:       aws.ToString(rule.ID),
					Prefix:       prefix,
					StorageClass: string(tr.StorageClass),
				})
			}
		}
	}
	return offenders, nil
}

// InspectAll inspects every bucket in keysByBucket. It returns all offending
// rules and, separately, the sorted list of buckets whose lifecycle could not be
// read due to AccessDenied (the safeguard is unverified for those). A genuine
// (non-AccessDenied) error aborts and is returned.
func InspectAll(ctx context.Context, api API, keysByBucket map[string][]string) (offenders []Offender, deniedBuckets []string, err error) {
	for bucket, keys := range keysByBucket {
		off, e := Inspect(ctx, api, bucket, keys)
		if e != nil {
			if errors.Is(e, ErrAccessDenied) {
				deniedBuckets = append(deniedBuckets, bucket)
				continue
			}
			return nil, nil, e
		}
		offenders = append(offenders, off...)
	}
	sort.Strings(deniedBuckets)
	return offenders, deniedBuckets, nil
}

func matchesAny(prefix string, keys []string) bool {
	if prefix == "" {
		return true // empty prefix matches every key
	}
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

// rulePrefix extracts the effective object-key prefix from a lifecycle rule,
// handling the modern Filter form, the And operator, and the deprecated
// top-level Prefix field.
func rulePrefix(rule types.LifecycleRule) string {
	if rule.Filter != nil {
		switch {
		case rule.Filter.Prefix != nil:
			return *rule.Filter.Prefix
		case rule.Filter.And != nil && rule.Filter.And.Prefix != nil:
			return *rule.Filter.And.Prefix
		}
		return ""
	}
	return aws.ToString(rule.Prefix)
}

func isColdGlacier(sc types.TransitionStorageClass) bool {
	return sc == types.TransitionStorageClassGlacier || sc == types.TransitionStorageClassDeepArchive
}

func isNoSuchLifecycle(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode() == "NoSuchLifecycleConfiguration"
	}
	return false
}

func isAccessDenied(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		return code == "AccessDenied" || code == "AccessDeniedException"
	}
	return false
}
