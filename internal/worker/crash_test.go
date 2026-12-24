package worker_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

const interrupted = "The previous run was interrupted"

// holding starts a Session whose turns run until its pod is crashed.
func holding(t *testing.T, backoff time.Duration, maxCrashRestarts *int32) (*world, string, func()) {
	t.Helper()
	w := newWorld(t)
	w.cluster.idle, w.cluster.hold = time.Hour, true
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
	w.eventually("given up", func() bool { return w.interruptedCondition(s) == "GivenUp" })
	got := w.session(s)
	if got.Phase != v1alpha1.PhaseFailed || got.Restarts != 3 || !strings.Contains(got.Message, "limit of Agent spec.maxCrashRestarts is 3") {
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
	w.send(s, "m", "go on")
	w.eventually("the message", func() bool {
		return w.session(s).Run == 5 && slices.Contains(w.given(s), "go on")
	})
	if got := w.session(s).Restarts; got != 0 {
		t.Errorf("restarts %d", got)
	}
	w.clean()
}

func TestNoContinuationAtLimitZeroNorBySurprise(t *testing.T) {
	w, s, _ := holding(t, 100*time.Millisecond, ptr.To[int32](0))
	w.crashRun(s, 1, 1)
	w.eventually("given up", func() bool { return w.interruptedCondition(s) == "GivenUp" })
	var agent v1alpha1.Agent
	must(t, w.get("a", &agent))
	agent.Spec.MaxCrashRestarts = ptr.To[int32](1)
	must(t, k8s.Update(context.Background(), &agent))
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 1 {
		t.Fatalf("jobs %v", jobs)
	}
	w.send(s, "m", "go on")
	// The new message starts it, and from then on it is continued once.
	w.crashRun(s, 2, 1)
	w.crashRun(s, 3, 1)
	w.eventually("given up again", func() bool { return w.interruptedCondition(s) == "GivenUp" })
	if _, jobs, _ := w.ran(); len(jobs) != 3 || w.continued(s) != 1 {
		t.Errorf("jobs %v, %d events", jobs, w.continued(s))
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
				var session v1alpha1.Session
				must(t, w.get(s, &session))
				patch := client.MergeFrom(session.DeepCopy())
				session.Spec.Stop = true
				must(t, k8s.Patch(context.Background(), &session, patch))
			} else {
				p := w.pod(s)
				p.mu.Lock()
				p.busy = 0
				p.publishLocked("turn.interrupted", nil)
				p.mu.Unlock()
				w.eventually("the event", func() bool {
					types, _, _ := w.archive.saved(s)
					return slices.Contains(types, "turn.interrupted")
				})
				p.crash()
			}
			w.eventually("ended", func() bool {
				phase := w.session(s).Phase
				return phase == v1alpha1.PhaseFailed || phase == v1alpha1.PhaseFinished
			})
			time.Sleep(time.Second)
			messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s})
			must(t, err)
			if _, jobs, _ := w.ran(); len(jobs) != 1 || w.interruptedCondition(s) != "" || len(messages) != 1 {
				t.Errorf("jobs %v, %s, %d messages", jobs, w.interruptedCondition(s), len(messages))
			}
		})
	}
}

// A prompt the pod never confirmed is delivered again, with no note ahead of it.
func TestAPromptThatWasNeverConfirmedComesAgainAlone(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle, w.cluster.lose = time.Hour, true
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
	w.cluster.idle = time.Hour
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
	w.cluster.idle = time.Hour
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
