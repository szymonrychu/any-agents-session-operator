//go:build nightly

package worker_test

import (
	"log/slog"
	"strings"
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
