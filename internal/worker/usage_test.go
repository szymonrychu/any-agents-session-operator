package worker_test

import (
	"context"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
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
