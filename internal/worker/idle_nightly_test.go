//go:build nightly

package worker_test

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// A status message can quote the pod, and so what the agent wrote: the log names the cause only.
func TestTheLogQuotesNoStatusMessage(t *testing.T) {
	w := newWorld(t)
	out, before := &syncBuffer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	w.cluster.broken = "by hand"
	w.options = func(o *worker.Options) {
		o.StartTimeout, o.Backoff, o.StartRetries, o.DefaultHistoryHours = time.Second, 100*time.Millisecond, 1, 0
	}
	w.hand("hand")
	w.operate()
	var line string
	w.eventually("the line", func() bool {
		for l := range strings.Lines(out.String()) {
			if strings.Contains(l, `msg="session ended" namespace=`+w.ns+" ") {
				line = l
			}
		}
		return line != ""
	})
	if !strings.Contains(line, "NeverReady") || strings.Contains(line, "absent") {
		t.Errorf("%s", line)
	}
}

// syncBuffer takes the log lines of every test that runs meanwhile.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
