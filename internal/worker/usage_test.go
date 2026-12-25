package worker_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// monitored switches monitorUsage of the AgentAuth on.
func (w *world) monitored() {
	w.t.Helper()
	var auth v1alpha1.AgentAuth
	must(w.t, w.get("auth", &auth))
	auth.Spec.MonitorUsage = true
	must(w.t, k8s.Update(context.Background(), &auth))
}

// used reports a percentage of the week, and ends the turn so that it is counted at once.
func (p *pod) used(percent float64) {
	p.say("usage.reported", map[string]any{"windows": map[string]any{
		"weekly": map[string]any{"percent": percent, "resets_at": time.Now().Add(time.Hour).Unix()}}})
	p.say("turn.completed", nil)
}

// weekly is what is stored of a Secret of the world, -1 if nothing.
func (w *world) weekly(secret string) float64 {
	w.t.Helper()
	usage, err := w.queue.Usage(context.Background())
	must(w.t, err)
	if x, ok := usage.Windows[metrics.Credential{Namespace: w.ns, Secret: secret, Key: "token"}]["weekly"]; ok {
		return x.Percent
	}
	return -1
}

func TestARunReportsForItsLogin(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.monitored()
	stop := w.operate()
	_, p := w.running("p")
	p.used(40)
	w.eventually("counted", func() bool { return w.weekly("claude") == 40 })

	var auth v1alpha1.AgentAuth
	must(t, w.get("auth", &auth))
	auth.Spec.Subscription.SecretKeyRef.Name = "another"
	must(t, k8s.Update(context.Background(), &auth))
	stop()
	w.operate()
	p.used(50)
	w.eventually("the old login", func() bool { return w.weekly("claude") == 50 })
	if got := w.weekly("another"); got != -1 {
		t.Errorf("the new login has %v", got)
	}
	p.exit()
	w.eventually("the end", func() bool { return w.totals()["aaso_runs_total p a idle"] == 1 })
	w.clean()
}

// limited gives a pool an enabled limit.
func limited(t v1alpha1.UsageThreshold) func(*v1alpha1.SessionPool) {
	t.Enabled = true
	return func(p *v1alpha1.SessionPool) { p.Spec.MaxUsageThreshold = &t }
}

// within reports that the pool says so of its usage limit.
func (w *world) within(pool string, status metav1.ConditionStatus, message string) {
	w.t.Helper()
	var got *metav1.Condition
	w.eventually(fmt.Sprintf("WithinUsageLimit %s %q", status, message), func() bool {
		var p v1alpha1.SessionPool
		must(w.t, w.get(pool, &p))
		got = meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionWithinUsageLimit)
		return got != nil && got.Status == status && got.Message == message
	})
}

// held reports that the item waits and has no Session.
func (w *world) held(i queue.Item) {
	w.t.Helper()
	time.Sleep(3 * 200 * time.Millisecond) // some passes of the dispatcher
	got, err := w.queue.Get(context.Background(), i.ID)
	must(w.t, err)
	if got.State != queue.StateQueued || !w.gone(name(i)) {
		w.t.Errorf("the item of a held pool is %s", got.State)
	}
}

func (w *world) answered(session, text string) {
	w.t.Helper()
	w.eventually(text, func() bool { return slices.Contains(w.done(session), text) })
}

func TestAPoolHoldsAtItsLimit(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.monitored()
	w.options = func(o *worker.Options) { o.ContinueBackoff = 100 * time.Millisecond }
	p := w.pool("p", 2, limited(v1alpha1.UsageThreshold{Weekly: ptr.To[int32](80)}))
	other := w.pool("q", 2)
	small := w.pool("r", 1, limited(v1alpha1.UsageThreshold{Weekly: ptr.To[int32](80)}), warmed(1))
	w.operate()
	w.warm("r", 1)
	kept := w.warmOnes("r")

	one := w.enqueue(p, "one")
	w.answered(name(one), "one")
	w.within("p", metav1.ConditionUnknown, "no figure yet: weekly")

	reset := time.Now().Add(time.Hour).Truncate(time.Second)
	w.pod(name(one)).say("usage.reported", map[string]any{"windows": map[string]any{
		"weekly": map[string]any{"percent": 83, "resets_at": reset.Unix()}}})
	w.pod(name(one)).say("turn.completed", nil)
	w.within("p", metav1.ConditionFalse, "weekly 83%, limit 80%, resets "+reset.UTC().Format(time.RFC3339))
	w.within("r", metav1.ConditionFalse, "weekly 83%, limit 80%, resets "+reset.UTC().Format(time.RFC3339))
	two := w.enqueue(p, "two")
	waits := w.event(small, "three").Item
	free := w.enqueue(other, "free")
	w.answered(name(free), "free")
	w.held(two)
	w.held(waits)
	if got := w.warmOnes("r"); !slices.Equal(got, kept) {
		t.Errorf("the warm ones of the held pool: %v, before %v", got, kept)
	}

	w.send(name(one), "m1", "again")
	w.answered(name(one), "again")
	w.pod(name(one)).crash()
	w.eventually("continued", func() bool {
		unread, err := w.queue.Unread(context.Background(), queue.SessionRef{Namespace: w.ns, Name: name(one)})
		must(t, err)
		return w.session(name(one)).Run == 2 && w.session(name(one)).Phase == v1alpha1.PhaseRunning && unread == 0
	})

	w.pod(name(one)).exit()
	w.eventually("over", func() bool { return w.over(name(one)) })
	w.held(two)

	db, err := pgx.Connect(context.Background(), dsn)
	must(t, err)
	defer func() { _ = db.Close(context.Background()) }()
	_, err = db.Exec(context.Background(), `UPDATE "`+w.schema+`".usage_windows SET resets_at = now() - interval '1 second'`)
	must(t, err)
	w.answered(name(two), "two")
	w.answered(name(waits), "three")
	w.within("p", metav1.ConditionUnknown, "no figure yet: weekly")
	w.clean()
}

func TestAPoolHoldsAtItsCost(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	var auth v1alpha1.AgentAuth
	must(t, w.get("auth", &auth))
	auth.Spec = v1alpha1.AgentAuthSpec{APIKey: auth.Spec.Subscription, MonitorUsage: true}
	must(t, k8s.Update(context.Background(), &auth))
	p := w.pool("p", 3, limited(v1alpha1.UsageThreshold{Cost: ptr.To(1.0)}))
	w.operate()

	for _, prompt := range []string{"one", "two"} {
		item := w.enqueue(p, prompt)
		w.answered(name(item), prompt)
		w.pod(name(item)).say("usage.reported", map[string]any{"cost_usd": 0.6})
		w.pod(name(item)).say("turn.completed", nil)
	}
	now := time.Now().UTC()
	next := time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
	w.within("p", metav1.ConditionFalse, "cost $1.20 this month, limit $1.00, starts again "+next)
	three := w.enqueue(p, "three")
	w.held(three)

	w.eventually("raised", func() bool {
		var pool v1alpha1.SessionPool
		must(t, w.get("p", &pool))
		pool.Spec.MaxUsageThreshold.Cost = ptr.To(5.0)
		return k8s.Update(context.Background(), &pool) == nil
	})
	w.answered(name(three), "three")
	w.within("p", metav1.ConditionTrue, "")
	w.clean()
}
