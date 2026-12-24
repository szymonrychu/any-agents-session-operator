//go:build nightly

package worker_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// What claude records on its way out is not given to the resumed run again.
func TestAMessageRecordedWhileStoppingRunsOnce(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) { o.ContinueBackoff, o.Poll = 50*time.Millisecond, 20*time.Second }
	s := name(w.enqueue(w.pool("p", 1), "slow task"))
	w.operate()
	w.typed(s, 1)
	p := w.pod(s)
	p.mu.Lock()
	for id := range p.slow {
		p.transcript += record(id, "slow task")
	}
	p.mu.Unlock()
	p.dropAll("session_stopped")
	w.eventually("saved", func() bool { _, tr, _ := w.archive.saved(s); return strings.Contains(tr, "slow task") })
	p.crash()
	w.eventually("run 2", func() bool { return w.session(s).Run == 2 && len(w.given(s)) >= 1 })
	time.Sleep(time.Second)
	if got := w.given(s); !slices.Equal(got, []string{"note"}) {
		t.Errorf("run 2 got %v", got)
	}
}

func (w *world) typed(session string, run int32) {
	w.t.Helper()
	w.eventually("typed", func() bool {
		s := w.session(session)
		return s.Run == run && s.Phase == v1alpha1.PhaseRunning && len(w.given(session)) == 1 && w.pod(session).heard()
	})
}
