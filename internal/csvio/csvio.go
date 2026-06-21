// Package csvio handles the input and output CSV files. The input reader streams
// rows (skipping blanks and #-comments); the output writer is a single owner of
// the file and flushes after every row so progress survives a crash.
package csvio

import (
	"encoding/csv"
	"fmt"
	"os"
	"strings"
	"time"
)

// InputRow is one line of the input CSV.
type InputRow struct {
	Bucket    string
	Key       string
	VersionID string // optional third column
}

// Reader streams InputRows from an input CSV.
type Reader struct {
	f   *os.File
	csv *csv.Reader
}

// OpenReader opens path and validates the header. The header must start with
// columns bucket,key and may include an optional version_id column.
func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open input %q: %w", path, err)
	}
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1 // allow 2 or 3 columns
	r.Comment = '#'        // skip lines starting with #
	r.TrimLeadingSpace = true

	header, err := r.Read()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("read header: %w", err)
	}
	if len(header) < 2 ||
		!strings.EqualFold(strings.TrimSpace(header[0]), "bucket") ||
		!strings.EqualFold(strings.TrimSpace(header[1]), "key") {
		f.Close()
		return nil, fmt.Errorf("invalid header %v: want bucket,key[,version_id]", header)
	}
	return &Reader{f: f, csv: r}, nil
}

// Next returns the next row, or io.EOF when exhausted. Blank lines and comments
// are skipped by the underlying csv reader.
func (r *Reader) Next() (InputRow, error) {
	for {
		rec, err := r.csv.Read()
		if err != nil {
			return InputRow{}, err
		}
		if len(rec) < 2 {
			return InputRow{}, fmt.Errorf("row has %d columns, need at least bucket,key", len(rec))
		}
		bucket := strings.TrimSpace(rec[0])
		key := strings.TrimSpace(rec[1])
		if bucket == "" && key == "" {
			continue // defensive: treat fully blank as skippable
		}
		row := InputRow{Bucket: bucket, Key: key}
		if len(rec) >= 3 {
			row.VersionID = strings.TrimSpace(rec[2])
		}
		return row, nil
	}
}

// Close closes the input file.
func (r *Reader) Close() error { return r.f.Close() }

// Result is one output row describing the final state of a processed object.
type Result struct {
	Bucket               string
	Key                  string
	VersionID            string
	OriginalStorageClass string
	Action               string
	Status               string
	RestoreExpiry        string
	Error                string
	ProcessedAt          time.Time
}

// OutputHeader is the fixed column order of the output CSV.
var OutputHeader = []string{
	"bucket", "key", "version_id", "original_storage_class",
	"action", "status", "restore_expiry", "error", "processed_at",
}

func (r Result) record() []string {
	ts := r.ProcessedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	return []string{
		r.Bucket, r.Key, r.VersionID, r.OriginalStorageClass,
		r.Action, r.Status, r.RestoreExpiry, r.Error,
		ts.UTC().Format(time.RFC3339),
	}
}

// Writer owns the output CSV file and serializes writes. It is intended to be
// driven by a single goroutine, so it holds no lock.
type Writer struct {
	f   *os.File
	csv *csv.Writer
}

// CreateWriter creates path and writes the header row.
func CreateWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create output %q: %w", path, err)
	}
	w := csv.NewWriter(f)
	if err := w.Write(OutputHeader); err != nil {
		f.Close()
		return nil, fmt.Errorf("write header: %w", err)
	}
	w.Flush()
	return &Writer{f: f, csv: w}, nil
}

// Write appends one result and flushes immediately so progress is durable.
func (w *Writer) Write(r Result) error {
	if err := w.csv.Write(r.record()); err != nil {
		return err
	}
	w.csv.Flush()
	return w.csv.Error()
}

// Close flushes and closes the output file.
func (w *Writer) Close() error {
	w.csv.Flush()
	if err := w.csv.Error(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}
