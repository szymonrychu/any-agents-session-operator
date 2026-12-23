package worker_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func (w *world) stopSession(name string) {
	w.t.Helper()
	var s v1alpha1.Session
	must(w.t, w.get(name, &s))
	patch := client.MergeFrom(s.DeepCopy())
	s.Spec.Stop = true
	must(w.t, k8s.Patch(context.Background(), &s, patch))
}

func (w *world) archived(session, kind string) bool {
	types, _, _ := w.archive.saved(session)
	return slices.Contains(types, kind)
}

// running starts a Session whose first turn does not end and returns once it is saved.
func (w *world) running(pool string) (string, *pod) {
	w.t.Helper()
	s := name(w.enqueue(w.pool(pool, 1), "long "+pool))
	w.eventually("the turn", func() bool {
		p := w.pod(s)
		_, transcript, _ := w.archive.saved(s)
		return p != nil && strings.Contains(transcript, "long "+pool) && p.heard()
	})
	return s, w.pod(s)
}

func (p *pod) stick() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stuck = true
}

// writes is what claude still puts in the transcript while it ends.
func (p *pod) writes(text string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.transcript += record("late", text)
}

func TestTheEndOfAStoppedSessionIsSaved(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	stop := w.operate()
	s, p := w.running("p")
	p.stick()
	w.stopSession(s)
	w.eventually("closing", func() bool { return w.archived(s, "exiting") })
	stop()
	p.writes("the last words")
	w.operate()
	p.end(0)
	if got := p.savedUpTo(); got == 0 || got != p.ended {
		t.Fatalf("saved up to %d, the run ended at %d", got, p.ended)
	}
	if _, transcript, _ := w.archive.saved(s); !strings.Contains(transcript, "the last words") || !w.archived(s, "exited") {
		t.Errorf("end lost: %q", transcript)
	}
	p.mu.Lock()
	p.exited = true
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
	w.eventually("stopped", func() bool { return w.session(s).Phase == v1alpha1.PhaseFinished })
	w.clean()
}

func TestNothingIsSaidSavedWhileTheArchiveRefuses(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.operate()
	s, p := w.running("p")
	w.archive.mu.Lock()
	w.archive.failPuts = 1000
	w.archive.mu.Unlock()
	p.writes("the last words")
	p.exit()
	w.eventually("the pod gone", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.exited
	})
	if got := p.savedUpTo(); got != 0 {
		t.Fatalf("saved up to %d without a transcript", got)
	}
	w.archive.mu.Lock()
	w.archive.failPuts = 0
	w.archive.mu.Unlock()
	w.eventually("the copy stored", func() bool {
		_, transcript, _ := w.archive.saved(s)
		return strings.Contains(transcript, "the last words")
	})
}

func TestAHandoverDoesNotResetTheRestarts(t *testing.T) {
	one := int32(1)
	w, s, _ := holding(t, 100*time.Millisecond, &one)
	w.saved(s, 1, 1)
	w.pod(s).drain()
	w.saved(s, 2, 1)
	w.pod(s).drain()
	w.eventually("given up", func() bool { return w.interruptedCondition(s) == "GivenUp" })
	if got := w.session(s).Restarts; got != 1 {
		t.Errorf("restarts %d", got)
	}
}

func TestAClosingPodDoesNotHoldOthers(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.options = func(o *worker.Options) { o.SessionWorkers = 1 }
	w.operate()
	s, p := w.running("p")
	p.stick()
	w.stopSession(s)
	w.eventually("closing", func() bool { return w.archived(s, "exiting") })
	other := name(w.enqueue(w.pool("q", 1), "task"))
	w.eventually("the other session", func() bool { return slices.Equal(w.done(other), []string{"task"}) })
	if got := w.session(s).Phase; got != v1alpha1.PhaseRunning {
		t.Errorf("the stuck session is %s", got)
	}
}
