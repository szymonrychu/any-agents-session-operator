package transcript

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

// DefaultMaxLineBytes is the longest transcript line the tailer keeps.
const DefaultMaxLineBytes = 16 << 20

func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Mode().IsRegular()
}

// TailerOptions configure a Tailer.
type TailerOptions struct {
	// Path returns the file to follow, or "" while it is not known yet (the transcript appears
	// when Claude writes its first record). A different path restarts reading from its start.
	Path func() string
	// OnEvents receives each batch of events from the lines appended since the last poll.
	OnEvents func([]Event)
	Poll     time.Duration // default 200ms
	Redactor *redact.Redactor
	// FromEnd skips what the first file seen already holds (a resumed session's history).
	FromEnd bool
	// MaxLineBytes discards longer lines (default 16 MiB).
	MaxLineBytes int
}

// Tailer follows one JSONL file, tracking offset and inode, and delivers typed events.
type Tailer struct {
	opts TailerOptions

	mu          sync.Mutex
	path        string
	offset      int64
	inode       uint64
	haveInode   bool
	buf         []byte
	discarding  bool
	skipHistory bool
}

// NewTailer returns a Tailer; call Run or Flush.
func NewTailer(opts TailerOptions) *Tailer {
	if opts.Poll == 0 {
		opts.Poll = 200 * time.Millisecond
	}
	if opts.MaxLineBytes == 0 {
		opts.MaxLineBytes = DefaultMaxLineBytes
	}
	return &Tailer{opts: opts, skipHistory: opts.FromEnd}
}

// Run polls until stop is closed.
func (t *Tailer) Run(stop <-chan struct{}) {
	tick := time.NewTicker(t.opts.Poll)
	defer tick.Stop()
	for {
		t.Flush()
		select {
		case <-stop:
			return
		case <-tick.C:
		}
	}
}

// Flush delivers every complete line currently in the file before returning.
func (t *Tailer) Flush() {
	t.mu.Lock()
	defer t.mu.Unlock()
	var events []Event
	for _, line := range t.readLines() {
		events = append(events, ParseLine(line, t.opts.Redactor)...)
	}
	if len(events) > 0 && t.opts.OnEvents != nil {
		t.opts.OnEvents(events)
	}
}

func (t *Tailer) reset() {
	t.offset, t.haveInode, t.buf, t.discarding = 0, false, nil, false
}

func (t *Tailer) readLines() [][]byte {
	path := t.opts.Path()
	if path == "" {
		return nil
	}
	if path != t.path {
		t.path = path
		t.reset()
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil
	}
	ino := inodeOf(st)
	if t.haveInode && (ino != t.inode || st.Size() < t.offset) {
		slog.Info("transcript rotated or truncated, rereading", "path", path)
		t.reset()
		t.skipHistory = false
	}
	t.inode, t.haveInode = ino, true
	if t.skipHistory {
		t.skipHistory = false
		t.offset = st.Size()
		return nil
	}
	if st.Size() <= t.offset {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	data := make([]byte, st.Size()-t.offset)
	n, err := f.ReadAt(data, t.offset)
	if err != nil && err != io.EOF {
		return nil
	}
	t.offset += int64(n)
	return t.split(data[:n])
}

// split returns the complete lines of data; the partial tail stays buffered for the next read.
func (t *Tailer) split(data []byte) [][]byte {
	pieces := bytes.Split(append(t.buf, data...), []byte("\n"))
	complete, tail := pieces[:len(pieces)-1], pieces[len(pieces)-1]
	t.buf = nil
	var lines [][]byte
	for i, piece := range complete {
		if i == 0 && t.discarding {
			t.discarding = false // the oversized line ends here
			continue
		}
		switch {
		case len(piece) > t.opts.MaxLineBytes:
			slog.Warn("discarding oversized transcript line", "path", t.path)
		case len(bytes.TrimSpace(piece)) > 0:
			lines = append(lines, piece)
		}
	}
	switch {
	case t.discarding && len(complete) == 0:
		// still inside the oversized line
	case len(tail) > t.opts.MaxLineBytes:
		slog.Warn("discarding oversized transcript line", "path", t.path)
		t.discarding = true
	default:
		t.buf = append([]byte(nil), tail...)
	}
	return lines
}
