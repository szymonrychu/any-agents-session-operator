package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func (w *world) add(session, id, text string) error {
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: session}, id, text,
		queue.LaneRegular, queue.Trigger{Kind: "api", ID: id}, queue.Log{Hours: 1})
	return err
}

func (w *world) row0(session string) queue.Session {
	w.t.Helper()
	row, err := w.queue.Session(context.Background(), queue.SessionRef{Namespace: w.ns, Name: session})
	if err != nil && !errors.Is(err, queue.ErrNotFound) {
		w.t.Fatal(err)
	}
	return row
}

// nothingLeft fails the test unless object, volume, transcript and rows of the Session are gone.
func (w *world) nothingLeft(session, uid string) {
	w.t.Helper()
	k := archive.SessionKey{Namespace: w.ns, Name: session, UID: uid}
	if _, _, err := w.archive.Transcript(context.Background(), k); !errors.Is(err, archive.ErrNotFound) {
		w.t.Errorf("the transcript is there: %v", err)
	}
	messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: session})
	must(w.t, err)
	items, err := w.queue.Active(context.Background())
	must(w.t, err)
	held := slices.ContainsFunc(items, func(i queue.Item) bool { return i.Session.Name == session })
	if !w.gone(session) || len(messages) != 0 || held {
		w.t.Errorf("left: object %v, messages %+v, slot %v", !w.gone(session), messages, held)
	}
}

func (w *world) volume(p *v1alpha1.SessionPool) {
	p.Spec.Mounts = []v1alpha1.Mount{{Name: "work", MountPath: "/workspace", Template: &v1alpha1.VolumeTemplate{Size: resource.MustParse("1Gi")}}}
}

// first waits for the first turn of a Session and returns its uid.
func (w *world) first(session string) string {
	w.t.Helper()
	var s v1alpha1.Session
	w.eventually("the first turn", func() bool { return len(w.done(session)) == 1 && w.get(session, &s) == nil })
	return string(s.UID)
}

func TestTheIdleEnd(t *testing.T) {
	w := newWorld(t)
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("stays"), Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}}})
	short := name(w.enqueue(w.pool("short", 1, w.volume), "short"))
	stays := name(w.enqueue(w.pool("stays", 1, func(p *v1alpha1.SessionPool) { p.Spec.AgentRef = "stays" }), "stays"))
	begun := time.Now()
	w.operate()
	uid := w.first(short)
	w.eventually("the idle end", func() bool { return w.over(short) })
	if took := time.Since(begun); took < time.Second {
		t.Errorf("ended after %s", took)
	}
	p := w.pod(short)
	p.mu.Lock()
	closed := p.state
	p.mu.Unlock()
	if got := w.runsOf(short); closed != "exiting" || len(got) != 1 || got[0].Reason != "idle" || got[0].Message != "" {
		t.Errorf("pod %s, runs %+v", closed, got)
	}
	w.nothingLeft(short, uid) // the slot of stays is its own pool's
	var claim corev1.PersistentVolumeClaim
	if err := w.get(short+".work", &claim); err == nil && claim.DeletionTimestamp == nil {
		t.Error("the volume stays")
	}
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 2 || w.session(stays).Phase != v1alpha1.PhaseRunning {
		t.Errorf("jobs %v, %+v", jobs, w.session(stays))
	}
}

func TestMessagesAgainstTheIdleEnd(t *testing.T) {
	w := newWorld(t)
	const n = 30
	p := w.pool("p", n)
	var sessions []string
	for i := range n {
		sessions = append(sessions, name(w.enqueue(p, fmt.Sprintf("task %d", i))))
	}
	w.operate()
	var (
		wg     sync.WaitGroup
		stored [n]bool
	)
	for i, s := range sessions {
		wg.Go(func() {
			for len(w.done(s)) == 0 {
				time.Sleep(20 * time.Millisecond)
			}
			// Around the end, which comes a second or two after the turn.
			time.Sleep(700*time.Millisecond + time.Duration(i)*60*time.Millisecond)
			err := w.add(s, "m", "more")
			if stored[i] = err == nil; err != nil && !errors.Is(err, queue.ErrNotFound) {
				t.Error(err)
			}
		})
	}
	w.eventually("all of them", func() bool { return !slices.ContainsFunc(sessions, func(s string) bool { return !w.over(s) }) })
	wg.Wait()
	for i, s := range sessions {
		want := []string{fmt.Sprintf("task %d", i)}
		if stored[i] {
			want = append(want, "more")
		}
		if got := w.done(s); !slices.Equal(got, want) {
			t.Errorf("%s: processed %v, stored %v", s, got, stored[i])
		}
	}
	w.clean()
}

func TestSelfClosedSession(t *testing.T) {
	for how, idle := range map[string]time.Duration{"with an idle timeout": time.Hour, "without one": 0} {
		t.Run(how, func(t *testing.T) {
			w := newWorld(t)
			w.idle(idle)
			p := w.pool("p", 1)
			first, second := name(w.enqueue(p, "one")), name(w.enqueue(p, "two"))
			w.operate()
			uid := w.first(first)
			w.pod(first).selfClose("nothing left")
			w.eventually("the end", func() bool { return w.over(first) })
			if got := w.runsOf(first); len(got) != 1 || got[0].Reason != "self_closed" || got[0].Message != "nothing left" {
				t.Errorf("%+v", got)
			}
			w.nothingLeft(first, uid)
			w.eventually("the second", func() bool { return len(w.done(second)) == 1 })
			totals, err := w.queue.Totals(context.Background())
			must(t, err)
			if !slices.ContainsFunc(totals, func(x metrics.Sample) bool {
				return x.Name == metrics.Runs && slices.Contains(x.Labels, "self_closed") && x.Value == 1
			}) {
				t.Errorf("%+v", totals)
			}
		})
	}
}

func TestMessagesAgainstSelfClose(t *testing.T) {
	w := newWorld(t)
	w.idle(time.Hour)
	const n = 30
	p := w.pool("p", n)
	var sessions []string
	for i := range n {
		sessions = append(sessions, name(w.enqueue(p, fmt.Sprintf("task %d", i))))
	}
	w.operate()
	var (
		wg     sync.WaitGroup
		stored [n]bool
	)
	for i, s := range sessions {
		wg.Go(func() {
			for len(w.done(s)) == 0 {
				time.Sleep(20 * time.Millisecond)
			}
			w.pod(s).selfClose("done")
			// Around the end, which the event brings at once.
			time.Sleep(time.Duration(i) * 5 * time.Millisecond)
			err := w.add(s, "m", "more")
			if stored[i] = err == nil; err != nil && !errors.Is(err, queue.ErrNotFound) {
				t.Error(err)
			}
		})
	}
	w.eventually("all of them", func() bool { return !slices.ContainsFunc(sessions, func(s string) bool { return !w.over(s) }) })
	wg.Wait()
	for i, s := range sessions {
		want := []string{fmt.Sprintf("task %d", i)}
		if stored[i] {
			want = append(want, "more")
		}
		if got := w.done(s); !slices.Equal(got, want) {
			t.Errorf("%s: processed %v, stored %v", s, got, stored[i])
		}
	}
	w.clean()
}

func TestAPodThatRefusesToClose(t *testing.T) {
	w := newWorld(t)
	w.idle(3 * time.Second)
	s := name(w.enqueue(w.pool("p", 1), "one"))
	w.operate()
	w.first(s)
	p := w.pod(s)
	p.mu.Lock()
	p.refuse = 1
	p.mu.Unlock()
	w.eventually("refused and alive", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.refuse == 0 && !w.row0(s).Ended
	})
	must(t, w.add(s, "m", "two"))
	w.eventually("the end", func() bool { return w.over(s) })
	if got := w.done(s); !slices.Equal(got, []string{"one", "two"}) || len(w.runsOf(s)) != 1 {
		t.Errorf("processed %v, %+v", got, w.runsOf(s))
	}
}

func TestACrashAroundTheEnd(t *testing.T) {
	type breaks struct {
		queue   func(q worker.Queue, fail func() error) worker.Queue
		archive func(a worker.Archive, fail func() error) worker.Archive
		client  func(fail func() error) interceptor.Funcs
		pod     func(p *pod, fail func() error)
	}
	for _, c := range []struct {
		name  string
		hours int32
		// wish has the Session end because claude asked for it.
		wish string
		breaks
	}{
		{name: "the mark", hours: 72, breaks: breaks{pod: func(p *pod, fail func() error) { p.noClose = true; _ = fail() }}},
		{name: "the mark self_closed", hours: 72, wish: "all done", breaks: breaks{pod: func(p *pod, fail func() error) {
			p.noClose = true
			p.selfCloseLocked("all done")
			_ = fail()
		}}},
		{name: "the close", hours: 72, breaks: breaks{pod: func(p *pod, fail func() error) { p.closed = func() { _ = fail() } }}},
		{name: "the record", hours: 72, breaks: breaks{queue: func(q worker.Queue, fail func() error) worker.Queue {
			return brokenQueue{Queue: q, after: fail}
		}}},
		{name: "the end", hours: 72, breaks: breaks{queue: func(q worker.Queue, fail func() error) worker.Queue {
			return &afterQueue{Queue: q, end: fail}
		}}},
		{name: "the release", hours: 72, breaks: breaks{queue: func(q worker.Queue, fail func() error) worker.Queue {
			return &afterQueue{Queue: q, released: fail}
		}}},
		{name: "the note", hours: 72, breaks: breaks{client: func(fail func() error) interceptor.Funcs {
			return interceptor.Funcs{Delete: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
				if _, ok := o.(*v1alpha1.Session); ok {
					return fail()
				}
				return cl.Delete(ctx, o, opts...)
			}}
		}}},
		{name: "the archive", hours: 72, breaks: breaks{archive: func(a worker.Archive, fail func() error) worker.Archive {
			return &afterArchive{Archive: a, delete: fail}
		}}},
		{name: "the mark without history", breaks: breaks{pod: func(p *pod, fail func() error) { p.noClose = true; _ = fail() }}},
		{name: "the archive without history", breaks: breaks{archive: func(a worker.Archive, fail func() error) worker.Archive {
			return &afterArchive{Archive: a, delete: fail}
		}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			want := "idle"
			if c.wish != "" {
				w.idle(time.Hour)
				want = "self_closed"
			}
			s := name(w.enqueue(w.pool("p", 1, func(p *v1alpha1.SessionPool) { p.Spec.HistoryHours = ptr.To(c.hours) }), "one"))
			var failed atomic.Int32
			fail := func() error { failed.Add(1); return errInjected }
			w.options = func(o *worker.Options) {
				if c.queue != nil {
					o.Queue = c.queue(o.Queue, fail)
				}
				if c.archive != nil {
					o.Archive = c.archive(o.Archive, fail)
				}
			}
			if c.client != nil {
				w.funcs = c.client(fail)
			}
			stop := w.operate()
			uid := w.first(s)
			if c.pod != nil {
				p := w.pod(s)
				p.mu.Lock()
				c.pod(p, func() error {
					if p.noClose {
						return nil // the mark is what is waited for
					}
					return fail()
				})
				p.mu.Unlock()
			}
			w.eventually("the step", func() bool {
				if c.pod != nil && w.row0(s).Ended && strings.HasPrefix(c.name, "the mark") {
					return true
				}
				return failed.Load() > 0
			})
			stop()

			if c.pod != nil {
				p := w.pod(s)
				p.mu.Lock()
				p.noClose = false
				p.mu.Unlock()
			}
			w.options, w.funcs = nil, interceptor.Funcs{}
			w.operate()
			w.eventually("the end", func() bool { return w.gone(s) })
			w.nothingLeft(s, uid)
			runs := w.runsOf(s)
			switch {
			case c.hours == 0:
				if len(runs) != 0 || len(w.eventsOf(s)) != 0 {
					t.Errorf("left: %+v, %v", runs, w.eventsOf(s))
				}
			case len(runs) != 1 || runs[0].Reason != want || runs[0].Message != c.wish:
				t.Errorf("%+v", runs)
			}
		})
	}
}

// afterQueue fails a step after it was made.
type afterQueue struct {
	worker.Queue
	end, released func() error
}

func (q *afterQueue) End(ctx context.Context, s queue.SessionRef, uid, reason string) error {
	if err := q.Queue.End(ctx, s, uid, reason); err != nil || q.end == nil {
		return err
	}
	return q.end()
}

func (q *afterQueue) ReleaseRun(ctx context.Context, s queue.SessionRef, run int32) error {
	if err := q.Queue.ReleaseRun(ctx, s, run); err != nil || q.released == nil {
		return err
	}
	return q.released()
}

type afterArchive struct {
	worker.Archive
	delete func() error
}

func (a *afterArchive) Delete(ctx context.Context, k archive.SessionKey, keep ...int) error {
	if err := a.Archive.Delete(ctx, k, keep...); err != nil {
		return err
	}
	return a.delete()
}

func TestAnIdlePodThatIsLost(t *testing.T) {
	// next waits for run n to be running: its claude resumed, got no text and is idle.
	next := func(w *world, s string, n int32) {
		w.t.Helper()
		w.eventually("the next run", func() bool {
			got := w.session(s)
			return got.Run == n && got.Phase == v1alpha1.PhaseRunning && w.pod(s).heard()
		})
		claude := w.session(s).ClaudeSessionID
		_, _, starts := w.ran()
		if got := starts[s]; len(got) != int(n) || got[n-1] != "|"+claude {
			w.t.Errorf("starts %v", got)
		}
		time.Sleep(300 * time.Millisecond)
		if got := w.given(s); len(got) != 0 {
			w.t.Errorf("run %d got %v", n, got)
		}
	}
	for how, lose := range map[string]func(*pod){"killed": (*pod).crash, "drained": (*pod).stopped} {
		t.Run(how, func(t *testing.T) {
			w := newWorld(t)
			w.idle(0)
			w.options = func(o *worker.Options) { o.ContinueBackoff = 50 * time.Millisecond }
			s := name(w.enqueue(w.pool("p", 1), "one"))
			w.operate()
			w.saved(s, 1, 1)
			w.eventually("the turn's end", func() bool { return w.archived(s, "turn.completed") })
			lose(w.pod(s))
			next(w, s, 2)
			want := int32(0)
			if how == "killed" {
				want = 1
			}
			if got := w.session(s).Restarts; got != want || w.continued(s) != 1 {
				t.Errorf("restarts %d, %d events", got, w.continued(s))
			}
			if got := w.runsOf(s); len(got) != 1 || got[0].Reason != "lost" {
				t.Errorf("%+v", got)
			}
		})
	}
	t.Run("drained five times at limit 0", func(t *testing.T) {
		w := newWorld(t)
		w.idle(0)
		w.options = func(o *worker.Options) { o.ContinueBackoff = 50 * time.Millisecond }
		var agent v1alpha1.Agent
		must(t, w.get("a", &agent))
		agent.Spec.MaxCrashRestarts = ptr.To[int32](0)
		must(t, k8s.Update(context.Background(), &agent))
		s := name(w.enqueue(w.pool("p", 1), "one"))
		w.operate()
		w.saved(s, 1, 1)
		w.eventually("the turn's end", func() bool { return w.archived(s, "turn.completed") })
		for run := int32(2); run <= 6; run++ {
			w.pod(s).stopped()
			next(w, s, run)
		}
		if meta.IsStatusConditionTrue(w.session(s).Conditions, "Interrupted") || w.row0(s).Ended {
			t.Errorf("%+v", w.session(s))
		}
	})
}

// stopped plays a drain of an idle pod: the wrapper ends with 0.
func (p *pod) stopped() {
	p.mu.Lock()
	p.state = "exiting"
	p.publishLocked("run.closing", map[string]any{"reason": "signal"})
	p.mu.Unlock()
	p.end(0)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exited = true
	close(p.changed)
	p.changed = make(chan struct{})
}

func TestWaitingMessagesOfAStoppedSession(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1)
	keyed := func(id string) queue.Stored {
		out, err := w.queue.Store(context.Background(), queue.Event{Pool: p, DedupID: id, Key: "k", Prompt: id,
			Trigger: queue.Trigger{Kind: "api", ID: id}, Log: queue.Log{Hours: 1}})
		must(t, err)
		return out
	}
	s := keyed("one").Session.Name
	w.operate()
	w.first(s)
	must(t, w.add(s, "delivered", "two"))
	w.eventually("the second", func() bool { return len(w.done(s)) == 2 })
	must(t, w.add(s, "waiting", "slow three"))
	w.eventually("typed", func() bool { return len(w.given(s)) == 3 })
	pd := w.pod(s)
	pd.stick()
	w.stopSession(s)
	w.eventually("ended", func() bool { return w.row0(s).Ended })
	if err := w.add(s, "late", "four"); !errors.Is(err, queue.ErrNotFound) {
		t.Errorf("a message while it closes: %v", err)
	}
	after := keyed("five")
	if after.Outcome != queue.OutcomeStarted || after.Session.Name == s {
		t.Errorf("%+v", after)
	}
	w.eventually("closing", func() bool { return w.archived(s, "run.closing") })
	pd.end(0)
	pd.mu.Lock()
	pd.exited = true
	close(pd.changed)
	pd.changed = make(chan struct{})
	pd.mu.Unlock()
	w.eventually("gone", func() bool { return w.over(s) })
	entries, err := w.queue.ListTriggers(context.Background(), queue.TriggerFilter{})
	must(t, err)
	got := map[string]string{}
	for _, e := range entries {
		got[e.Trigger.ID] = string(e.Outcome) + " " + e.Reason
	}
	if got["delivered"] != "sent " || got["waiting"] != "failed session_ended" {
		t.Errorf("%v", got)
	}
}

func TestAnImageThatDoesNotExist(t *testing.T) {
	w := newWorld(t)
	w.cluster.broken = "by hand"
	w.options = func(o *worker.Options) {
		o.StartTimeout, o.Backoff, o.StartRetries = time.Second, 100*time.Millisecond, 3
	}
	w.hand("hand")
	w.operate()
	w.eventually("gone", func() bool { return w.over("hand") })
	got := w.runsOf("hand")
	if len(got) != 3 || !strings.Contains(got[0].Message, `secret "absent" not found`) || got[0].Reason != "never_started" {
		t.Errorf("%+v", got)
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

func TestSessionsOfTheVersionBefore(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	old := func(name string, status v1alpha1.SessionStatus) {
		s := &v1alpha1.Session{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionSpec{AgentRef: "a"}}
		s.Finalizers = []string{"any-agents.io/slot", "any-agents.io/cleanup"}
		w.create(s)
		w.row(s)
		must(t, w.get(name, s))
		status.LastActivity = &metav1.Time{Time: time.Now().Add(-time.Hour)}
		s.Status = status
		must(t, k8s.Status().Update(context.Background(), s))
	}
	condition := func(kind string) []metav1.Condition {
		return []metav1.Condition{{Type: kind, Status: metav1.ConditionTrue, Reason: "Old", LastTransitionTime: metav1.Now()}}
	}
	old("finished", v1alpha1.SessionStatus{Phase: v1alpha1.PhaseFinished, Run: 1})
	old("failed", v1alpha1.SessionStatus{Phase: v1alpha1.PhaseFailed, Run: 8, StartFailures: 8, Conditions: condition("StartFailed")})
	old("cut", v1alpha1.SessionStatus{Phase: v1alpha1.PhaseFailed, Run: 1, Conditions: condition("Interrupted")})
	w.operate()
	w.eventually("the first two", func() bool { return w.gone("finished") && w.gone("failed") })
	w.eventually("the last continued", func() bool {
		got := w.session("cut")
		return got.Run == 2 && got.Phase == v1alpha1.PhaseRunning
	})
}
