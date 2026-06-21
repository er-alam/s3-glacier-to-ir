// Command s3csv2ir reads a CSV of S3 object keys, retrieves any that live in
// Glacier / Deep Archive, and permanently transitions each object to Glacier
// Instant Retrieval (GLACIER_IR), writing a per-row status report to an output
// CSV. It is safe to re-run with the same input: restores are asynchronous, so
// the tool works in two passes — initiate restores, then (on a later run) copy
// restored objects in place to GLACIER_IR. Re-run until every row is terminal.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/er9alam/s3csv2ir/internal/csvio"
	"github.com/er9alam/s3csv2ir/internal/lifecycle"
	"github.com/er9alam/s3csv2ir/internal/s3ops"
	"github.com/er9alam/s3csv2ir/internal/worker"
)

type options struct {
	input       string
	output      string
	tier        string
	restoreDays int
	workers     int
	region      string
	dryRun      bool
	force       bool
	maxAttempts int
}

func main() {
	opts := parseFlags()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(opts, log); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Warn("interrupted; partial output CSV was flushed")
			os.Exit(130)
		}
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var o options
	flag.StringVar(&o.input, "input", "", "path to input CSV (required)")
	flag.StringVar(&o.output, "output", "", "path to output CSV (required)")
	flag.StringVar(&o.tier, "tier", "Standard", "restore tier: Standard | Bulk | Expedited")
	flag.IntVar(&o.restoreDays, "restore-days", 1, "temporary restore window in days")
	flag.IntVar(&o.workers, "workers", 10, "number of concurrent workers")
	flag.StringVar(&o.region, "region", "", "AWS region (else from environment/profile)")
	flag.BoolVar(&o.dryRun, "dry-run", false, "log actions without calling S3 mutating APIs")
	flag.BoolVar(&o.force, "force", false, "proceed despite lifecycle rules that would re-archive objects")
	flag.IntVar(&o.maxAttempts, "max-attempts", 10, "SDK max retry attempts for throttling")
	flag.Parse()
	return o
}

func run(opts options, log *slog.Logger) error {
	if opts.input == "" || opts.output == "" {
		return errors.New("--input and --output are required")
	}
	tier, err := parseTier(opts.tier)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	awsCfg, err := loadAWSConfig(ctx, opts)
	if err != nil {
		return err
	}

	// Preflight connectivity check: confirm credentials, region and network
	// reach AWS before doing any per-object work, and show who we are.
	if err := verifyConnection(ctx, awsCfg, log); err != nil {
		return err
	}

	s3Client := s3.NewFromConfig(awsCfg)

	// --- Lifecycle safeguard: read every unique bucket up front. ---
	keysByBucket, err := collectKeysByBucket(opts.input)
	if err != nil {
		return err
	}
	if err := checkLifecycle(ctx, s3Client, keysByBucket, opts.force); err != nil {
		return err
	}

	// --- Wiring. ---
	reader, err := csvio.OpenReader(opts.input)
	if err != nil {
		return err
	}
	defer reader.Close()

	writer, err := csvio.CreateWriter(opts.output)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := writer.Close(); cerr != nil {
			log.Error("closing output CSV", "err", cerr)
		}
	}()

	ops := s3ops.New(s3Client)
	proc := worker.NewProcessor(ops, tier, int32(opts.restoreDays), opts.dryRun, log)
	counter := worker.NewCounter()
	pool := worker.NewPool(worker.Config{
		Proc:    proc,
		Source:  reader,
		Sink:    writer,
		Counter: counter,
		Workers: opts.workers,
		Log:     log,
	})

	log.Info("starting",
		"input", opts.input, "output", opts.output, "tier", string(tier),
		"workers", opts.workers, "dry_run", opts.dryRun, "buckets", len(keysByBucket))

	runErr := pool.Run(ctx)
	printSummary(counter)
	return runErr
}

// checkLifecycle runs the no-reversion safeguard. It warns about offending rules
// and about buckets whose lifecycle could not be read (AccessDenied), and aborts
// unless --force is set.
func checkLifecycle(ctx context.Context, api lifecycle.API, keysByBucket map[string][]string, force bool) error {
	offenders, denied, err := lifecycle.InspectAll(ctx, api, keysByBucket)
	if err != nil {
		return err
	}
	if len(denied) > 0 {
		fmt.Fprintln(os.Stderr, "\n!!! WARNING: could not read lifecycle configuration (AccessDenied) for:")
		for _, b := range denied {
			fmt.Fprintf(os.Stderr, "    - %s\n", b)
		}
		fmt.Fprintln(os.Stderr, "  The no-reversion safeguard could NOT be verified for these buckets.")
		fmt.Fprintln(os.Stderr, "  Grant s3:GetLifecycleConfiguration to verify, or re-run with --force to proceed unverified.")
	}
	if len(offenders) > 0 {
		fmt.Fprintln(os.Stderr, "\n!!! WARNING: lifecycle rules would move objects BACK to Glacier/Deep Archive:")
		for _, o := range offenders {
			fmt.Fprintf(os.Stderr, "    - %s\n", o)
		}
	}
	if len(offenders) == 0 && len(denied) == 0 {
		return nil
	}
	if !force {
		return errors.New("refusing to proceed: re-run with --force to override (lifecycle is never modified by this tool)")
	}
	fmt.Fprintln(os.Stderr, "  --force set: proceeding.")
	return nil
}

// collectKeysByBucket reads the input CSV once to group keys per bucket for the
// lifecycle check. It is independent of the processing reader.
func collectKeysByBucket(path string) (map[string][]string, error) {
	r, err := csvio.OpenReader(path)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	out := make(map[string][]string)
	for {
		row, err := r.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		out[row.Bucket] = append(out[row.Bucket], row.Key)
	}
	return out, nil
}

// verifyConnection resolves credentials (environment variables first, then the
// shared profile / role via the SDK's default chain), reports the source, and
// confirms the SDK can reach AWS by calling STS GetCallerIdentity. STS needs no
// S3 permissions, so it cleanly separates "no/invalid credentials or no network"
// from "connected but not authorized for S3".
func verifyConnection(ctx context.Context, cfg aws.Config, log *slog.Logger) error {
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("no AWS credentials found (set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY in the environment, or configure a profile with `aws configure`): %w", err)
	}
	log.Info("credentials resolved", "source", credentialSource(creds))

	out, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return fmt.Errorf("AWS connection check failed (verify credentials, region and network): %w", err)
	}
	log.Info("connected to AWS",
		"account", aws.ToString(out.Account),
		"arn", aws.ToString(out.Arn),
		"region", cfg.Region,
	)
	return nil
}

// credentialSource reports where the active credentials came from, preferring
// the environment when those variables are set, otherwise the provider the
// default chain resolved (shared profile, SSO, EC2/ECS role, ...).
func credentialSource(creds aws.Credentials) string {
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" {
		return "environment (AWS_ACCESS_KEY_ID)"
	}
	if creds.Source != "" {
		return creds.Source // e.g. SharedConfigCredentials, EC2RoleProvider
	}
	return "default credential chain"
}

func loadAWSConfig(ctx context.Context, opts options) (aws.Config, error) {
	loadOpts := []func(*config.LoadOptions) error{
		// Adaptive mode: client-side throttle handling plus exponential backoff
		// with jitter on SlowDown / RequestLimitExceeded.
		config.WithRetryMode(aws.RetryModeAdaptive),
		config.WithRetryMaxAttempts(opts.maxAttempts),
	}
	if opts.region != "" {
		loadOpts = append(loadOpts, config.WithRegion(opts.region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load AWS config: %w", err)
	}
	return cfg, nil
}

func parseTier(s string) (types.Tier, error) {
	switch strings.ToLower(s) {
	case "standard":
		return types.TierStandard, nil
	case "bulk":
		return types.TierBulk, nil
	case "expedited":
		return types.TierExpedited, nil
	default:
		return "", fmt.Errorf("invalid --tier %q (want Standard, Bulk or Expedited)", s)
	}
}

func printSummary(counter *worker.Counter) {
	counts, total := counter.Snapshot()
	fmt.Println("\n=== Summary ===")
	order := []string{
		worker.StatusTransitioned,
		worker.StatusAlreadyIR,
		worker.StatusInProgress,
		worker.StatusSkipped,
		worker.StatusFailed,
	}
	for _, s := range order {
		fmt.Printf("  %-20s %d\n", s, counts[s])
	}
	fmt.Printf("  %-20s %d\n", "TOTAL", total)
	if counts[worker.StatusInProgress] > 0 {
		fmt.Println("\nRestores are still in progress. Re-run with the same --input later to complete the transition to GLACIER_IR.")
	}
}
