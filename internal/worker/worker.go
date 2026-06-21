// Package worker contains the per-row decision logic and the concurrent
// pipeline: a CSV reader feeds a channel, a pool of workers processes rows, and
// a single dedicated writer goroutine owns the output CSV (lock-free).
package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
	"golang.org/x/sync/errgroup"

	"github.com/er9alam/s3csv2ir/internal/csvio"
	"github.com/er9alam/s3csv2ir/internal/s3ops"
)

// Action values recorded in the output "action" column.
const (
	ActionNone             = "NONE"
	ActionRestoreInitiated = "RESTORE_INITIATED"
	ActionRestoreProgress  = "RESTORE_IN_PROGRESS"
	ActionCopyInPlace      = "COPY_IN_PLACE"
)

// Status values recorded in the output "status" column.
const (
	StatusAlreadyIR    = "ALREADY_IR"
	StatusInProgress   = "IN_PROGRESS"
	StatusTransitioned = "TRANSITIONED_TO_IR"
	StatusSkipped      = "SKIPPED"
	StatusFailed       = "FAILED"
)

// Terminal reports whether a status needs no further runs.
func Terminal(status string) bool {
	return status == StatusTransitioned || status == StatusAlreadyIR
}

// ObjectOps is the S3 surface the processor depends on; *s3ops.Client implements
// it and tests provide fakes.
type ObjectOps interface {
	Head(ctx context.Context, bucket, key, versionID string) (s3ops.HeadResult, error)
	Restore(ctx context.Context, bucket, key, versionID string, tier types.Tier, days int32) error
	CopyToIR(ctx context.Context, bucket, key, versionID string) error
}

// Processor applies the per-row logic. It holds no mutable state.
type Processor struct {
	ops    ObjectOps
	tier   types.Tier
	days   int32
	dryRun bool
	log    *slog.Logger
}

// NewProcessor builds a Processor.
func NewProcessor(ops ObjectOps, tier types.Tier, days int32, dryRun bool, log *slog.Logger) *Processor {
	return &Processor{ops: ops, tier: tier, days: days, dryRun: dryRun, log: log}
}

// Process performs one row's work and returns a fully populated Result. Errors
// are captured in the Result (status FAILED) rather than returned, so the loop
// never aborts on a single object.
func (p *Processor) Process(ctx context.Context, row csvio.InputRow) csvio.Result {
	start := time.Now()
	res := csvio.Result{
		Bucket:      row.Bucket,
		Key:         row.Key,
		VersionID:   row.VersionID,
		Action:      ActionNone,
		ProcessedAt: time.Now().UTC(),
	}

	head, err := p.ops.Head(ctx, row.Bucket, row.Key, row.VersionID)
	if err != nil {
		p.fail(&res, err)
		p.logRow(row, &res, start)
		return res
	}
	res.OriginalStorageClass = storageClassString(head.StorageClass)
	res.RestoreExpiry = head.RestoreExpiry

	p.decide(ctx, row, head, &res)
	res.ProcessedAt = time.Now().UTC()
	p.logRow(row, &res, start)
	return res
}

func (p *Processor) decide(ctx context.Context, row csvio.InputRow, head s3ops.HeadResult, res *csvio.Result) {
	switch head.StorageClass {
	case types.StorageClassGlacierIr:
		res.Action = ActionNone
		res.Status = StatusAlreadyIR

	case types.StorageClassGlacier, types.StorageClassDeepArchive:
		switch {
		case head.RestoreOngoing == nil:
			// No restore yet: initiate one.
			res.Action = ActionRestoreInitiated
			res.Status = StatusInProgress
			if p.dryRun {
				return
			}
			if err := p.ops.Restore(ctx, row.Bucket, row.Key, row.VersionID, p.tier, p.days); err != nil {
				if isRestoreAlreadyInProgress(err) {
					return // already in progress counts as success
				}
				p.fail(res, err)
			}
		case *head.RestoreOngoing:
			res.Action = ActionRestoreProgress
			res.Status = StatusInProgress
		default:
			// Restore complete: copy in place to GLACIER_IR.
			p.copyInPlace(ctx, row, res)
		}

	default:
		// STANDARD, STANDARD_IA, ONEZONE_IA, INTELLIGENT_TIERING,
		// REDUCED_REDUNDANCY and anything else readable: copy in place.
		p.copyInPlace(ctx, row, res)
	}
}

func (p *Processor) copyInPlace(ctx context.Context, row csvio.InputRow, res *csvio.Result) {
	res.Action = ActionCopyInPlace
	res.Status = StatusTransitioned
	if p.dryRun {
		return
	}
	if err := p.ops.CopyToIR(ctx, row.Bucket, row.Key, row.VersionID); err != nil {
		// Object's restored copy expired or was never restored: needs another pass.
		if isInvalidObjectState(err) {
			res.Action = ActionRestoreProgress
			res.Status = StatusInProgress
			return
		}
		p.fail(res, err)
	}
}

func (p *Processor) fail(res *csvio.Result, err error) {
	res.Status = StatusFailed
	res.Error = err.Error()
}

func (p *Processor) logRow(row csvio.InputRow, res *csvio.Result, start time.Time) {
	p.log.Info("processed",
		"bucket", row.Bucket,
		"key", row.Key,
		"action", res.Action,
		"status", res.Status,
		"elapsed_ms", time.Since(start).Milliseconds(),
	)
}

func storageClassString(sc types.StorageClass) string {
	if sc == "" {
		return "STANDARD" // S3 omits StorageClass for standard objects
	}
	return string(sc)
}

// Counter tallies outcomes per status for the final summary.
type Counter struct {
	mu     sync.Mutex
	byStat map[string]int
	total  int
}

// NewCounter returns an empty Counter.
func NewCounter() *Counter { return &Counter{byStat: make(map[string]int)} }

// Inc records one result.
func (c *Counter) Inc(status string) {
	c.mu.Lock()
	c.byStat[status]++
	c.total++
	c.mu.Unlock()
}

// Snapshot returns per-status counts and the total.
func (c *Counter) Snapshot() (map[string]int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.byStat))
	for k, v := range c.byStat {
		out[k] = v
	}
	return out, c.total
}

// RowSource streams input rows. *csvio.Reader satisfies it.
type RowSource interface {
	Next() (csvio.InputRow, error)
}

// RowSink writes output rows. *csvio.Writer satisfies it.
type RowSink interface {
	Write(csvio.Result) error
}

// Pool wires reader -> workers -> writer.
type Pool struct {
	proc    *Processor
	source  RowSource
	sink    RowSink
	counter *Counter
	workers int
	log     *slog.Logger
}

// Config configures a Pool.
type Config struct {
	Proc    *Processor
	Source  RowSource
	Sink    RowSink
	Counter *Counter
	Workers int
	Log     *slog.Logger
}

// NewPool builds a Pool.
func NewPool(cfg Config) *Pool {
	workers := cfg.Workers
	if workers < 1 {
		workers = 1
	}
	return &Pool{
		proc:    cfg.Proc,
		source:  cfg.Source,
		sink:    cfg.Sink,
		counter: cfg.Counter,
		workers: workers,
		log:     cfg.Log,
	}
}

// Run executes the pipeline until input is exhausted or ctx is cancelled. The
// dedicated writer goroutine drains in-flight results before returning, so the
// output CSV is consistent even on interrupt.
func (p *Pool) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	rows := make(chan csvio.InputRow, p.workers*2)
	results := make(chan csvio.Result, p.workers*2)

	// Reader goroutine: stream rows, then close the channel.
	g.Go(func() error {
		defer close(rows)
		for {
			row, err := p.source.Next()
			if err != nil {
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case rows <- row:
			}
		}
	})

	// Worker goroutines.
	var wg sync.WaitGroup
	for i := 0; i < p.workers; i++ {
		wg.Add(1)
		g.Go(func() error {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case row, ok := <-rows:
					if !ok {
						return nil
					}
					res := p.proc.Process(ctx, row)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case results <- res:
					}
				}
			}
		})
	}

	// Close results once all workers finish.
	go func() {
		wg.Wait()
		close(results)
	}()

	// Single writer goroutine owns the output file.
	g.Go(func() error {
		for res := range results {
			if err := p.sink.Write(res); err != nil {
				return err
			}
			p.counter.Inc(res.Status)
		}
		return nil
	})

	return g.Wait()
}

func isRestoreAlreadyInProgress(err error) bool { return hasAPICode(err, "RestoreAlreadyInProgress") }

func isInvalidObjectState(err error) bool { return hasAPICode(err, "InvalidObjectState") }

func hasAPICode(err error, code string) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode() == code
	}
	return false
}
