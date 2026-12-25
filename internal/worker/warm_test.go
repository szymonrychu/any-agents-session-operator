package worker_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func warmed(n int32) func(*v1alpha1.SessionPool) {
	return func(p *v1alpha1.SessionPool) { p.Spec.WarmSessions = n }
}

// event stores one the way a sender does: with the generation of its pool.
func (w *world) event(p queue.PoolRef, prompt string) queue.Stored {
	w.t.Helper()
	var pool v1alpha1.SessionPool
	must(w.t, w.get(p.Name, &pool))
	stored, err := w.queue.Store(context.Background(), queue.Event{Pool: p, Prompt: prompt, DedupID: prompt,
		Labels: map[string]string{"from": "message"}, PoolGeneration: pool.Generation})
	must(w.t, err)
	return stored
}

// warmOnes are the Sessions of a pool that wait for an event with their pod up.
func (w *world) warmOnes(pool string) (out []string) {
	w.t.Helper()
	var sessions v1alpha1.SessionList
	must(w.t, k8s.List(context.Background(), &sessions, client.InNamespace(w.ns)))
	for _, s := range sessions.Items {
		if string(s.Spec.PoolRef) == pool && s.Status.Phase == v1alpha1.PhaseWarm && s.Status.PodIP != "" {
			out = append(out, s.Name)
		}
	}
	return out
}

// warm waits until the pool says that it has n warm Sessions, and they are the ones there.
func (w *world) warm(pool string, n int32) {
	w.t.Helper()
	w.eventually("warm sessions of "+pool, func() bool {
		var p v1alpha1.SessionPool
		return w.get(pool, &p) == nil && p.Status.Warm == n && len(w.warmOnes(pool)) == int(n)
	})
}

// jobsOf are the Jobs a Session ever had.
func (w *world) jobsOf(session string) []string {
	_, jobs, _ := w.ran()
	return slices.DeleteFunc(jobs, func(j string) bool { return !strings.HasPrefix(j, session+"-") })
}

func (w *world) starts(session string) int {
	_, _, starts := w.ran()
	return len(starts[session])
}

// touch has the Session reconciled now, instead of at its next look.
func (w *world) touch(session string) {
	w.t.Helper()
	must(w.t, client.IgnoreNotFound(k8s.Patch(context.Background(), &v1alpha1.Session{ObjectMeta: w.meta(session)},
		client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"test":"`+time.Now().String()+`"}}}`)))))
}

func (w *world) change(pool string, f func(*v1alpha1.SessionPool)) {
	w.t.Helper()
	must(w.t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var p v1alpha1.SessionPool
		if err := w.get(pool, &p); err != nil {
			return err
		}
		f(&p)
		return k8s.Update(context.Background(), &p)
	}))
}

// volumes are the claims of the namespace that are not being deleted.
func (w *world) volumes() (out []string) {
	w.t.Helper()
	var claims corev1.PersistentVolumeClaimList
	must(w.t, k8s.List(context.Background(), &claims, client.InNamespace(w.ns)))
	for _, c := range claims.Items {
		if c.DeletionTimestamp.IsZero() {
			out = append(out, c.Labels[render.LabelCreatedBy])
		}
	}
	return out
}

func TestAnEventTakesAWarmSession(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 2, warmed(1), func(p *v1alpha1.SessionPool) { p.Labels = map[string]string{"team": "a"} })
	stop := w.operate()

	w.warm("p", 1)
	first := w.warmOnes("p")[0]
	if queued, running := w.poolStatus("p"); queued != 0 || running != 0 {
		t.Errorf("counts %d %d", queued, running)
	}
	if n := w.starts(first); n != 0 {
		t.Errorf("claude started %d times in a warm Session", n)
	}

	if got := w.event(p, "one").Item.Session.Name; got != first {
		t.Fatalf("answered by %s, the warm one is %s", got, first)
	}
	w.answered(first, "one")
	if jobs := w.jobsOf(first); len(jobs) != 1 {
		t.Errorf("jobs %v", jobs)
	}
	w.warm("p", 1)
	second := w.warmOnes("p")[0]
	if second == first {
		t.Errorf("no new warm one")
	}

	w.pod(first).exit()
	w.eventually("over", func() bool { return w.over(first) })
	runs := w.runsOf(first)
	want := map[string]string{"from": "message", "team": "a"}
	if len(runs) != 1 || runs[0].Prompt != "one" || !maps.Equal(runs[0].Labels, want) {
		t.Errorf("history %+v", runs)
	}
	if got := w.totals()["aaso_runs_total p a idle"]; got != 1 {
		t.Errorf("runs counted: %v", w.totals())
	}

	// The event is stored while no operator runs: as if it died right after that.
	stop()
	if got := w.event(p, "two").Item.Session.Name; got != second {
		t.Fatalf("answered by %s, the warm one is %s", got, second)
	}
	w.operate()
	w.answered(second, "two")
	w.warm("p", 1)
	if done, jobs, starts := w.done(second), w.jobsOf(second), w.starts(second); !slices.Equal(done, []string{"two"}) ||
		len(jobs) != 1 || starts != 1 {
		t.Errorf("done %v, jobs %v, starts %d", done, jobs, starts)
	}
	w.clean()
}

func TestWarmOnesGiveWay(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) { o.ContinueBackoff = 100 * time.Millisecond }
	p := w.pool("p", 2, warmed(2))
	w.operate()
	w.warm("p", 2)

	one := w.event(p, "one").Item.Session.Name
	w.answered(one, "one")
	w.warm("p", 1)
	w.pod(one).crash()
	w.eventually("continued", func() bool {
		s := w.session(one)
		return s.Run == 2 && s.Phase == v1alpha1.PhaseRunning
	})
	if peak, _, _ := w.ran(); peak > 2 {
		t.Errorf("%d pods", peak)
	}

	w.pod(one).exit()
	w.eventually("over", func() bool { return w.over(one) })
	w.warm("p", 2)
	w.create(&v1alpha1.Session{ObjectMeta: w.meta("hand"),
		Spec: v1alpha1.SessionSpec{AgentRef: "a", PoolRef: "p", Prompt: "by hand"}})
	w.answered("hand", "by hand")
	w.warm("p", 1)
	if peak, _, _ := w.ran(); peak > 2 {
		t.Errorf("%d pods", peak)
	}
	w.clean()
}

func TestWarmSessionsAreReplaced(t *testing.T) {
	w := newWorld(t)
	p := w.pool("p", 2, warmed(1), w.volume)
	w.operate()
	w.warm("p", 1)
	old := w.warmOnes("p")[0]

	var agent v1alpha1.Agent
	must(t, w.get("a", &agent))
	agent.Spec.Harness.Image = "img:2"
	must(t, k8s.Update(context.Background(), &agent))
	w.eventually("replaced", func() bool {
		if !w.gone(old) {
			w.touch(old)
			return false
		}
		return len(w.warmOnes(p.Name)) == 1
	})
	now := w.warmOnes("p")[0]
	var job batchv1.Job
	must(t, w.get(w.session(now).JobName, &job))
	if image := job.Spec.Template.Spec.Containers[0].Image; image != "img:2" {
		t.Errorf("image %s", image)
	}
	if got := w.volumes(); !slices.Equal(got, []string{now}) {
		t.Errorf("volumes of %v", got)
	}

	w.change("p", func(p *v1alpha1.SessionPool) { p.Spec.WarmSessions = 0 })
	w.eventually("none", func() bool { return w.gone(now) && len(w.volumes()) == 0 && w.claimed() == 0 })

	w.change("p", func(p *v1alpha1.SessionPool) { p.Spec.WarmSessions = 1 })
	w.warm("p", 1)
	last := w.warmOnes("p")[0]
	must(t, k8s.Delete(context.Background(), &v1alpha1.SessionPool{ObjectMeta: w.meta("p")}))
	w.eventually("gone with the pool", func() bool { return w.gone(last) && len(w.volumes()) == 0 && w.claimed() == 0 })
	w.clean()
}

func TestAPoolReplacesAWarmSessionEndedByHand(t *testing.T) {
	w := newWorld(t)
	w.pool("p", 1, warmed(1))
	w.operate()
	w.warm("p", 1)
	for what, end := range map[string]func(*v1alpha1.Session) error{
		"stopped": func(s *v1alpha1.Session) error {
			return k8s.Patch(context.Background(), s, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"stop":true}}`)))
		},
		"deleted": func(s *v1alpha1.Session) error { return k8s.Delete(context.Background(), s) },
	} {
		old := w.warmOnes("p")[0]
		must(t, end(&v1alpha1.Session{ObjectMeta: w.meta(old)}))
		w.eventually("another after one was "+what, func() bool {
			now := w.warmOnes("p")
			return w.gone(old) && len(now) == 1 && now[0] != old
		})
	}
	w.clean()
}

// Until an event takes it, nobody's text is the starting prompt of a warm Session.
func TestAPromptWrittenIntoAWarmSession(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1, warmed(1))
	// The write lands before the first look at the Session.
	w.funcs = interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
		if s, ok := o.(*v1alpha1.Session); ok && s.Spec.Prompt == "" {
			s.Spec.Prompt = "by hand"
		}
		return c.Create(ctx, o, opts...)
	}}
	w.operate()
	w.warm("p", 1)
	s := w.warmOnes("p")[0]
	w.event(p, "event")
	w.eventually("answered", func() bool { return len(w.done(s)) > 0 })
	if done := w.done(s); done[0] != "event" {
		t.Errorf("claude got %v", done)
	}
}
