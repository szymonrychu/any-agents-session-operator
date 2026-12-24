//go:build nightly

package archive

import (
	"errors"
	"io"
	"strings"
	"testing"
)

// breaksOff answers cause where its bytes end.
type breaksOff struct {
	r     *strings.Reader
	cause error
}

func (b breaksOff) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.r.ReadAt(p, off)
	if err != nil {
		err = b.cause
	}
	return n, err
}

func TestBrokenTranscriptUploads(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	big := strings.Repeat("0123456789abcdef", 40<<20/16) // several parts
	check(t, a.PutTranscript(ctx, key, 2, "two", strings.NewReader("short"), 5))
	// A source that breaks off must not replace the transcript, whatever its error, and neither
	// may one that shrank or grew, in one request or in parts.
	for _, size := range []int{1 << 20, len(big)} {
		for _, cause := range []error{errors.New("boom"), io.ErrUnexpectedEOF, io.EOF} {
			broken := breaksOff{strings.NewReader(big[:size/2]), cause}
			if err := a.PutTranscript(ctx, key, 3, "three", broken, int64(size)); err == nil {
				t.Fatalf("%d bytes, %v: stored", size, cause)
			}
		}
		if err := a.PutTranscript(ctx, key, 3, "three", strings.NewReader(big[:size]), int64(size-1)); err == nil {
			t.Fatalf("%d bytes, grown: stored", size)
		}
	}
	if body, id := read(t, a, key); id != "two" || body != "short" {
		t.Fatalf("id %q, %d bytes", id, len(body))
	}
}
