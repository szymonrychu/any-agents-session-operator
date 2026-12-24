package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

const interrupted = "The previous run was interrupted"

// holding starts a Session whose turns run until its pod is crashed.
func holding(t *testing.T, backoff time.Duration, maxCrashRestarts *int32) (*world, string, func()) {
	t.Helper()
	w := newWorld(t)
	w.idle(0)
	w.cluster.hold = true
	w.options = func(o *worker.Options) { o.ContinueBackoff = backoff }
	var agent v1alpha1.Agent
	must(t, w.get("a", &agent))
	agent.Spec.MaxCrashRestarts = maxCrashRestarts
	must(t, k8s.Update(context.Background(), &agent))
	p := w.pool("p", 1)
	one := w.enqueue(p, "task")
	return w, name(one), w.operate()
}

// given are the texts the pod of the last run got, the note shortened.
func (w *world) given(session string) (out []string) {
	p := w.pod(session)
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, text := range p.texts {
		if strings.HasPrefix(text, interrupted) {
			text = "note"
		}
		out = append(out, text)
	}
	return out
}

// crashRun crashes run once its pod was given n texts and the last of them is saved.
func (w *world) crashRun(session string, run int32, n int) {
	w.t.Helper()
	w.saved(session, run, n)
	w.pod(session).crash()
}

// saved waits until the pod of run was given n texts and the last of them is saved.
func (w *world) saved(session string, run int32, n int) {
	w.t.Helper()
	w.eventually("a turn of the run", func() bool {
		s := w.session(session)
		_, transcript, _ := w.archive.saved(session)
		return w.pod(session) != nil && strings.Contains(transcript, w.pod(session).lastText()+"\n") && s.Run == run && s.Phase == v1alpha1.PhaseRunning && len(w.given(session)) == n && w.pod(session).heard()
	})
}

func (w *world) continued(session string) (n int) {
	types, _, _ := w.archive.saved(session)
	for _, t := range types {
		if t == "run.continued" {
			n++
		}
	}
	return n
}

func (w *world) interruptedCondition(session string) string {
	if c := meta.FindStatusCondition(w.session(session).Conditions, "Interrupted"); c != nil {
		return c.Reason
	}
	return ""
}

func TestACutRunIsContinuedUpToTheLimit(t *testing.T) {
	w, s, _ := holding(t, 100*time.Millisecond, nil)
	// The first pod dies in the middle of a tool call.
	w.eventually("a turn", func() bool { return len(w.given(s)) == 1 })
	first := w.pod(s)
	first.mu.Lock()
	first.publishLocked("agent.tool_use", map[string]any{"name": "Bash"})
	first.mu.Unlock()
	w.crashRun(s, 1, 1)
	// The prompt is in the saved transcript: only the note goes to the next runs.
	for run := int32(2); run <= 4; run++ {
		w.crashRun(s, run, 1)
		if got := w.given(s); !slices.Equal(got, []string{"note"}) {
			t.Fatalf("run %d got %v", run, got)
		}
	}
	w.eventually("given up", func() bool { return w.gone(s) })
	if got := w.runsOf(s); len(got) != 4 || !strings.Contains(got[0].Message, "limit of Agent spec.maxCrashRestarts is 3") {
		t.Errorf("%+v", got)
	}
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 4 || w.continued(s) != 3 {
		t.Errorf("jobs %v, %d events", jobs, w.continued(s))
	}
	var event struct {
		Run, Restarts, Limit int
		Reason               string
	}
	if got := w.archive.first(s, "run.continued", &event); got != 2 || event.Run != 2 || event.Restarts != 1 ||
		event.Limit != 3 || event.Reason == "" {
		t.Errorf("event of run %d: %+v", got, event)
	}
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s}, "m", "go on",
		queue.LaneRegular, queue.Trigger{}, queue.Log{})
	if !errors.Is(err, queue.ErrNotFound) {
		t.Errorf("a message to a Session that was given up: %v", err)
	}
	w.clean()
}

func TestNoContinuationAtLimitZeroNorBySurprise(t *testing.T) {
	w, s, _ := holding(t, 100*time.Millisecond, ptr.To[int32](0))
	w.crashRun(s, 1, 1)
	w.eventually("given up", func() bool { return w.gone(s) })
	var agent v1alpha1.Agent
	must(t, w.get("a", &agent))
	agent.Spec.MaxCrashRestarts = ptr.To[int32](1)
	must(t, k8s.Update(context.Background(), &agent))
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 1 || w.continued(s) != 0 {
		t.Fatalf("jobs %v, %d events", jobs, w.continued(s))
	}
}

// The message of a run cut after its Session ended names that, not the limit of the Agent.
func TestACutRunOfAnEndedSessionSaysWhy(t *testing.T) {
	w, s, _ := holding(t, 100*time.Millisecond, nil)
	w.saved(s, 1, 1)
	must(t, w.queue.End(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s}, "", "pool_deleted"))
	w.pod(s).crash()
	w.eventually("gone", func() bool { return w.gone(s) })
	if got := w.runsOf(s); len(got) != 1 || !strings.Contains(got[0].Message, "had already ended: pool_deleted") ||
		strings.Contains(got[0].Message, "maxCrashRestarts") {
		t.Errorf("%+v", got)
	}
}

// A message that arrives during the backoff goes after the note, also past an operator restart.
func TestAMessageDuringTheBackoffGoesAfterTheNote(t *testing.T) {
	w, s, stop := holding(t, 3*time.Second, nil)
	w.crashRun(s, 1, 1)
	w.eventually("waiting", func() bool { return w.interruptedCondition(s) == "RunCut" })
	w.send(s, "m", "also this")
	stop()
	w.operate()
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 1 {
		t.Fatalf("no backoff: %v", jobs)
	}
	w.eventually("the continued run", func() bool { return w.session(s).Run == 2 && len(w.given(s)) == 2 })
	time.Sleep(time.Second)
	if got := w.given(s); !slices.Equal(got, []string{"note", "also this"}) {
		t.Errorf("run 2 got %v", got)
	}
}

func TestStopAndInterruptDoNotContinue(t *testing.T) {
	for _, how := range []string{"stop", "interrupt"} {
		t.Run(how, func(t *testing.T) {
			w, s, _ := holding(t, 100*time.Millisecond, nil)
			w.eventually("a turn", func() bool {
				return w.session(s).Phase == v1alpha1.PhaseRunning && len(w.given(s)) == 1 && w.pod(s).heard()
			})
			if how == "stop" {
				w.stopSession(s)
				w.eventually("ended", func() bool { return w.over(s) })
			} else {
				p := w.pod(s)
				p.mu.Lock()
				p.busy, p.last = 0, time.Now()
				p.publishLocked("turn.interrupted", nil)
				p.mu.Unlock()
				w.eventually("the event", func() bool {
					types, _, _ := w.archive.saved(s)
					return slices.Contains(types, "turn.interrupted")
				})
			}
			time.Sleep(time.Second)
			if _, jobs, _ := w.ran(); len(jobs) != 1 || w.continued(s) != 0 || len(w.given(s)) != 1 {
				t.Errorf("jobs %v, %d events, %v", jobs, w.continued(s), w.given(s))
			}
			// After an interrupt the Session goes on and is idle.
			if how == "interrupt" && w.session(s).Phase != v1alpha1.PhaseRunning {
				t.Errorf("%+v", w.session(s))
			}
		})
	}
}

// A prompt the pod never confirmed is delivered again, with no note ahead of it.
func TestAPromptThatWasNeverConfirmedComesAgainAlone(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.cluster.lose = true
	w.options = func(o *worker.Options) { o.ContinueBackoff = 100 * time.Millisecond }
	one := w.enqueue(w.pool("p", 1), "task")
	s := name(one)
	w.operate()
	w.eventually("the prompt again", func() bool { return w.session(s).Run == 2 && slices.Equal(w.done(s), []string{"task"}) })
	if got := w.given(s); !slices.Equal(got, []string{"task"}) || w.continued(s) != 1 {
		t.Errorf("run 2 got %v, %d events", got, w.continued(s))
	}
}

// first decodes the first event of a type and returns its run.
func (a *memory) first(name, kind string, into any) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, events := range a.events {
		if k.Name != name {
			continue
		}
		for _, e := range events {
			var d struct{ Type string }
			if json.Unmarshal(e.Data, &d) == nil && d.Type == kind {
				_ = json.Unmarshal(e.Data, into)
				return e.Run
			}
		}
	}
	return 0
}

// A message counts as delivered once claude recorded it: until then it is looked up, not sent
// again, and a crash does not lose it.
func TestATypedMessageStaysPendingUntilItIsRecorded(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) { o.SaveInterval = 200 * time.Millisecond }
	one := w.enqueue(w.pool("p", 1), "one")
	s := name(one)
	w.operate()
	w.eventually("the first turn", func() bool { return len(w.done(s)) == 1 })
	w.send(s, "m", "slow")
	message := func() queue.Message {
		messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s})
		must(t, err)
		return messages[len(messages)-1]
	}
	w.eventually("typed", func() bool { return message().SentRun == 1 })
	time.Sleep(time.Second)
	if got := message(); got.State != queue.MessagePending || !slices.Equal(w.given(s), []string{"one", "slow"}) {
		t.Fatalf("%+v, claude got %v", got, w.given(s))
	}
	w.pod(s).write()
	w.eventually("delivered", func() bool { return message().State == queue.MessageDelivered })
	// What the running turn adds later is saved without waiting for its end.
	p := w.pod(s)
	p.mu.Lock()
	p.transcript += record("later", "halfway")
	p.mu.Unlock()
	w.eventually("the periodic save", func() bool {
		_, transcript, _ := w.archive.saved(s)
		return strings.HasSuffix(transcript, "halfway\n")
	})
}

// A message waits for the one before it to be recorded, an interrupt does not; what the
// interrupt dropped is closed, not sent again.
func TestATypedMessageHoldsBackTheNextButNotAnInterrupt(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	one := w.enqueue(w.pool("p", 1), "one")
	s := name(one)
	w.operate()
	w.eventually("the first turn", func() bool { return len(w.done(s)) == 1 })
	w.send(s, "a", "slow")
	w.send(s, "b", "next")
	w.eventually("typed", func() bool { return slices.Equal(w.given(s), []string{"one", "slow"}) })
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s}, "c", "now",
		queue.LaneInterrupt, queue.Trigger{}, queue.Log{})
	must(t, err)
	w.eventually("the interrupt lane", func() bool { return slices.Equal(w.given(s), []string{"one", "slow", "now"}) })
	w.pod(s).interrupt("turn-of-slow")
	w.eventually("the next", func() bool { return slices.Equal(w.given(s), []string{"one", "slow", "now", "next"}) })
	messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s})
	must(t, err)
	if got := messages[1]; got.DedupID != "a" || got.State != queue.MessageDelivered || got.Reason != "interrupted" {
		t.Errorf("%+v", got)
	}
}
