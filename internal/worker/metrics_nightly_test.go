//go:build nightly

package worker_test

import (
	"sync/atomic"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func TestARunningSessionIsCountedAgain(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	var fail atomic.Bool
	w.options = func(o *worker.Options) { o.Queue = uncounted{o.Queue, &fail, false} }
	stop := w.operate()
	s, p := w.running("p")
	stop()

	fail.Store(true)
	w.operate()
	p.uses(10)
	w.eventually("stored", func() bool { return w.archive.count(s, "agent.usage") == 1 })
	fail.Store(false)
	p.uses(1) // the flush after this one reads the counts again
	w.eventually("counted while it runs", func() bool { return w.totals()["aaso_tokens_total a claude-a-1 input"] == 11 })
	p.exit()
	w.eventually("the end", func() bool { return w.totals()["aaso_runs_total p a idle"] == 1 })
	w.clean()
}
