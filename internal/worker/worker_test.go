package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"

	"github.com/er9alam/s3csv2ir/internal/csvio"
	"github.com/er9alam/s3csv2ir/internal/s3ops"
)

func boolp(b bool) *bool { return &b }

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type apiErr struct{ code string }

func (e apiErr) Error() string                 { return e.code }
func (e apiErr) ErrorCode() string             { return e.code }
func (e apiErr) ErrorMessage() string          { return e.code }
func (e apiErr) ErrorFault() smithy.ErrorFault { return smithy.FaultClient }

type mockOps struct {
	head       s3ops.HeadResult
	headErr    error
	restoreErr error
	copyErr    error
	restoreCnt int
	copyCnt    int
}

func (m *mockOps) Head(context.Context, string, string, string) (s3ops.HeadResult, error) {
	return m.head, m.headErr
}
func (m *mockOps) Restore(context.Context, string, string, string, types.Tier, int32) error {
	m.restoreCnt++
	return m.restoreErr
}
func (m *mockOps) CopyToIR(context.Context, string, string, string) error {
	m.copyCnt++
	return m.copyErr
}

func TestProcess(t *testing.T) {
	tests := []struct {
		name        string
		ops         *mockOps
		dryRun      bool
		wantAction  string
		wantStatus  string
		wantErr     bool
		wantRestore int
		wantCopy    int
	}{
		{
			name:       "already IR",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacierIr}},
			wantAction: ActionNone, wantStatus: StatusAlreadyIR,
		},
		{
			name:       "glacier no restore initiates",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier}},
			wantAction: ActionRestoreInitiated, wantStatus: StatusInProgress, wantRestore: 1,
		},
		{
			name:       "glacier restore ongoing",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier, RestoreOngoing: boolp(true)}},
			wantAction: ActionRestoreProgress, wantStatus: StatusInProgress,
		},
		{
			name:       "deep archive restored copies",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassDeepArchive, RestoreOngoing: boolp(false)}},
			wantAction: ActionCopyInPlace, wantStatus: StatusTransitioned, wantCopy: 1,
		},
		{
			name:       "standard copies in place",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassStandard}},
			wantAction: ActionCopyInPlace, wantStatus: StatusTransitioned, wantCopy: 1,
		},
		{
			name:       "restore already in progress is success",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier}, restoreErr: apiErr{"RestoreAlreadyInProgress"}},
			wantAction: ActionRestoreInitiated, wantStatus: StatusInProgress, wantRestore: 1,
		},
		{
			name:       "invalid object state on copy needs another pass",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier, RestoreOngoing: boolp(false)}, copyErr: apiErr{"InvalidObjectState"}},
			wantAction: ActionRestoreProgress, wantStatus: StatusInProgress, wantCopy: 1,
		},
		{
			name:       "head error fails row but no abort",
			ops:        &mockOps{headErr: errors.New("access denied")},
			wantAction: ActionNone, wantStatus: StatusFailed, wantErr: true,
		},
		{
			name:       "restore error fails row",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier}, restoreErr: errors.New("boom")},
			wantAction: ActionRestoreInitiated, wantStatus: StatusFailed, wantErr: true, wantRestore: 1,
		},
		{
			name:       "dry-run does not restore",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassGlacier}},
			dryRun:     true,
			wantAction: ActionRestoreInitiated, wantStatus: StatusInProgress, wantRestore: 0,
		},
		{
			name:       "dry-run does not copy",
			ops:        &mockOps{head: s3ops.HeadResult{StorageClass: types.StorageClassStandard}},
			dryRun:     true,
			wantAction: ActionCopyInPlace, wantStatus: StatusTransitioned, wantCopy: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := NewProcessor(tt.ops, types.TierStandard, 1, tt.dryRun, discardLogger())
			res := proc.Process(context.Background(), csvio.InputRow{Bucket: "b", Key: "k"})
			if res.Action != tt.wantAction {
				t.Errorf("action = %q, want %q", res.Action, tt.wantAction)
			}
			if res.Status != tt.wantStatus {
				t.Errorf("status = %q, want %q", res.Status, tt.wantStatus)
			}
			if (res.Error != "") != tt.wantErr {
				t.Errorf("error = %q, wantErr %v", res.Error, tt.wantErr)
			}
			if tt.ops.restoreCnt != tt.wantRestore {
				t.Errorf("restore calls = %d, want %d", tt.ops.restoreCnt, tt.wantRestore)
			}
			if tt.ops.copyCnt != tt.wantCopy {
				t.Errorf("copy calls = %d, want %d", tt.ops.copyCnt, tt.wantCopy)
			}
			if res.ProcessedAt.IsZero() {
				t.Error("ProcessedAt should be set")
			}
		})
	}
}

func TestStorageClassString(t *testing.T) {
	if got := storageClassString(""); got != "STANDARD" {
		t.Errorf("empty class = %q, want STANDARD", got)
	}
	if got := storageClassString(types.StorageClassGlacier); got != "GLACIER" {
		t.Errorf("glacier = %q", got)
	}
}

// --- Pipeline test with in-memory source/sink. ---

type sliceSource struct {
	rows []csvio.InputRow
	i    int
	mu   sync.Mutex
}

func (s *sliceSource) Next() (csvio.InputRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.i >= len(s.rows) {
		return csvio.InputRow{}, io.EOF
	}
	r := s.rows[s.i]
	s.i++
	return r, nil
}

type sliceSink struct {
	mu   sync.Mutex
	rows []csvio.Result
}

func (s *sliceSink) Write(r csvio.Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = append(s.rows, r)
	return nil
}

func TestPoolProcessesAllRows(t *testing.T) {
	src := &sliceSource{rows: []csvio.InputRow{
		{Bucket: "b", Key: "ir"},
		{Bucket: "b", Key: "glacier"},
		{Bucket: "b", Key: "standard"},
	}}
	sink := &sliceSink{}
	// One mock returns IR; to vary per-key we use a routing mock.
	ops := &routingOps{byKey: map[string]s3ops.HeadResult{
		"ir":       {StorageClass: types.StorageClassGlacierIr},
		"glacier":  {StorageClass: types.StorageClassGlacier},
		"standard": {StorageClass: types.StorageClassStandard},
	}}
	proc := NewProcessor(ops, types.TierBulk, 2, false, discardLogger())
	counter := NewCounter()
	pool := NewPool(Config{Proc: proc, Source: src, Sink: sink, Counter: counter, Workers: 3, Log: discardLogger()})

	if err := pool.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sink.rows) != 3 {
		t.Fatalf("wrote %d rows, want 3", len(sink.rows))
	}
	_, total := counter.Snapshot()
	if total != 3 {
		t.Errorf("counter total = %d, want 3", total)
	}
}

type routingOps struct {
	byKey map[string]s3ops.HeadResult
}

func (r *routingOps) Head(_ context.Context, _, key, _ string) (s3ops.HeadResult, error) {
	return r.byKey[key], nil
}
func (r *routingOps) Restore(context.Context, string, string, string, types.Tier, int32) error {
	return nil
}
func (r *routingOps) CopyToIR(context.Context, string, string, string) error { return nil }
