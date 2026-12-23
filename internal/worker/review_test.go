package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func (w *world) messages(session string) []queue.Message {
	w.t.Helper()
	m, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: session})
	must(w.t, err)
	return m
}

// dropAll is what the wrapper says of messages it typed that claude never recorded.
func (p *pod) dropAll(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id := range p.slow {
		p.dropped[id] = "t"
		delete(p.slow, id)
		p.publishLocked("message.dropped", map[string]any{"message_id": id, "reason": reason, "turn_id": "t"})
	}
	p.publishLocked("turn.failed", map[string]any{"turn_id": "t", "reason": reason})
	if reason != "api_error" { // the wrapper refuses messages from here on
		p.state = "exiting"
	}
}

func (w *world) typed(session string, run int32) {
	w.t.Helper()
	w.eventually("typed", func() bool {
		s := w.session(session)
		return s.Run == run && s.Phase == v1alpha1.PhaseRunning && len(w.given(session)) == 1 && w.pod(session).heard()
	})
}

// Cut runs use up no delivery attempt: the message arrives however often they happen.
func TestAMessageSurvivesMoreCutsThanClaudeMayDropIt(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.options = func(o *worker.Options) { o.ContinueBackoff = 50 * time.Millisecond }
	var agent v1alpha1.Agent
	must(t, w.get("a", &agent))
	agent.Spec.MaxCrashRestarts = ptr.To[int32](10)
	must(t, k8s.Update(context.Background(), &agent))
	s := name(w.enqueue(w.pool("p", 1), "slow task"))
	w.operate()
	for run := int32(1); run <= 4; run++ {
		w.eventually("the task", func() bool {
			return w.session(s).Run == run && w.session(s).Phase == v1alpha1.PhaseRunning &&
				slices.Contains(w.given(s), "slow task") && w.pod(s).heard()
		})
		w.pod(s).dropAll("claude_exited")
		w.eventually("heard", func() bool { return w.pod(s).heard() })
		w.pod(s).crash()
	}
	w.eventually("run 5", func() bool { return w.session(s).Run == 5 && slices.Contains(w.given(s), "slow task") })
	if got := w.messages(s)[0]; got.DedupID != "aaso:prompt" || got.Attempts != 0 || got.State != queue.MessagePending {
		t.Errorf("%+v", w.messages(s))
	}
}

// What claude records on its way out is not given to the resumed run again.
func TestAMessageRecordedWhileStoppingRunsOnce(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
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

type flaky struct {
	worker.Queue
	fails atomic.Int32
}

func (f *flaky) Requeue(ctx context.Context, id uuid.UUID, n int) error {
	if f.fails.Add(-1) >= 0 {
		return errors.New("the database restarts")
	}
	return f.Queue.Requeue(ctx, id, n)
}

func TestAnEventTheQueueDidNotTakeIsReplayed(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.options = func(o *worker.Options) {
		f := &flaky{Queue: o.Queue}
		f.fails.Store(1)
		o.Queue = f
	}
	s := name(w.enqueue(w.pool("p", 1), "one"))
	w.operate()
	w.eventually("the first turn", func() bool { return len(w.done(s)) == 1 })
	w.send(s, "a", "slow a")
	w.send(s, "b", "next")
	w.eventually("typed", func() bool { return len(w.given(s)) == 2 })
	w.pod(s).dropAll("api_error")
	w.eventually("sent again", func() bool { return len(w.given(s)) == 3 })
	if got := w.messages(s)[1]; got.Attempts != 1 {
		t.Errorf("%+v", got)
	}
	w.clean()
}

// A pod that breaks the protocol is not tried again for what was already waiting.
func TestAViolationWaitsForANewMessage(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	s := name(w.enqueue(w.pool("p", 1), "slow task"))
	w.operate()
	w.typed(s, 1)
	w.pod(s).violate()
	w.eventually("given up", func() bool { return w.session(s).Phase == v1alpha1.PhaseFailed })
	time.Sleep(time.Second)
	if got := w.session(s); got.Run != 1 || got.Unread != 1 || !strings.Contains(got.Message, "protocol violation") {
		t.Fatalf("%+v", got)
	}
	w.send(s, "m", "try again")
	// The one that waited goes first; the new one follows once claude has recorded it.
	w.eventually("the next run", func() bool { return w.session(s).Run == 2 && slices.Equal(w.given(s), []string{"slow task"}) })
}
