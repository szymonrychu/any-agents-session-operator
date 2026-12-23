package transcript

import (
	"os"
	"path/filepath"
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
	at          cursor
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

// Flush delivers the complete lines of the file before returning, at most passBytes of them.
func (t *Tailer) Flush() {
	t.mu.Lock()
	defer t.mu.Unlock()
	path := t.opts.Path()
	if path == "" {
		return
	}
	if path != t.path {
		t.path, t.at = path, cursor{}
	}
	dir, err := openDir(filepath.Dir(path), 1)
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()
	f, st, err := openIn(dir, filepath.Base(path))
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	if t.skipHistory {
		t.skipHistory = false
		t.at = cursor{file: st, offset: st.Size(), seen: st.Size()}
		return
	}
	var events []Event
	var held int
	deliver := func() {
		if len(events) > 0 && t.opts.OnEvents != nil {
			t.opts.OnEvents(events)
		}
		events, held = nil, 0
	}
	budget := int64(passBytes)
	t.at.read(f, st, t.opts.MaxLineBytes, &budget, func(line []byte) {
		events = append(events, ParseLine(line, t.opts.Redactor)...)
		if held += len(line); held >= blockBytes {
			deliver()
		}
	})
	deliver()
}
