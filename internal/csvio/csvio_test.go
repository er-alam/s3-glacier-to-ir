package csvio

import (
	"encoding/csv"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReaderSkipsBlanksAndComments(t *testing.T) {
	path := writeTemp(t, `bucket,key,version_id
# a comment line
my-bucket,path/to/a.pdf

my-bucket,path/to/b.zip,v123
my-other,archive/c.tar
`)
	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var got []InputRow
	for {
		row, err := r.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatal(err)
		}
		got = append(got, row)
	}
	want := []InputRow{
		{Bucket: "my-bucket", Key: "path/to/a.pdf"},
		{Bucket: "my-bucket", Key: "path/to/b.zip", VersionID: "v123"},
		{Bucket: "my-other", Key: "archive/c.tar"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestReaderRejectsBadHeader(t *testing.T) {
	path := writeTemp(t, "name,path\nfoo,bar\n")
	if _, err := OpenReader(path); err == nil {
		t.Fatal("expected error for invalid header")
	}
}

func TestWriterHeaderAndRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.csv")
	w, err := CreateWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 6, 21, 10, 15, 30, 0, time.UTC)
	if err := w.Write(Result{
		Bucket: "b", Key: "k", OriginalStorageClass: "GLACIER",
		Action: "RESTORE_INITIATED", Status: "IN_PROGRESS", ProcessedAt: ts,
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, _ := os.Open(path)
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want header+1", len(recs))
	}
	if recs[0][0] != "bucket" || recs[0][8] != "processed_at" {
		t.Errorf("header = %v", recs[0])
	}
	row := recs[1]
	if row[0] != "b" || row[3] != "GLACIER" || row[5] != "IN_PROGRESS" || row[8] != "2026-06-21T10:15:30Z" {
		t.Errorf("row = %v", row)
	}
}

func TestWriterFillsTimestampWhenZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.csv")
	w, _ := CreateWriter(path)
	if err := w.Write(Result{Bucket: "b", Key: "k", Status: "ALREADY_IR"}); err != nil {
		t.Fatal(err)
	}
	w.Close()
	f, _ := os.Open(path)
	defer f.Close()
	recs, _ := csv.NewReader(f).ReadAll()
	if recs[1][8] == "" {
		t.Error("expected processed_at to be auto-filled")
	}
}
