package wrapper

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWholeLinesKeepsItsTime(t *testing.T) {
	sparse := func(size int64) *os.File {
		t.Helper()
		f, err := os.Create(filepath.Join(t.TempDir(), "s.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		if _, err := f.WriteString("{}\n"); err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		return f
	}
	// A real transcript is read however long its unfinished line is.
	if got, err := wholeLines(sparse(maxTranscript)); err != nil || got != 3 {
		t.Fatalf("a real one = %d, %v", got, err)
	}
	// Above that the search gives up: no length is better than a wrong one.
	huge := sparse(200 << 30)
	at := time.Now()
	if got, err := wholeLines(huge); err == nil {
		t.Fatalf("a huge one = %d", got)
	}
	// A busy machine needs seconds for 256 MiB; reading all 200 GiB would take far more than a minute.
	if took := time.Since(at); took > time.Minute {
		t.Fatalf("took %v", took)
	}
}
