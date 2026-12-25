package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// counts answers the reads of the collector.
type counts struct{ Queue }

var collectedReset = time.Unix(1798282800, 0)

func (counts) Usage(context.Context) (metrics.Usage, error) {
	return metrics.Usage{Windows: map[metrics.Credential]map[string]metrics.Window{
		{Namespace: "ns", Secret: "login", Key: "token"}: {"weekly": {Percent: 12, ResetsAt: collectedReset}},
	}}, nil
}

func (counts) LiveContexts(context.Context) ([]metrics.RunContext, error) {
	return []metrics.RunContext{{Namespace: "ns", Session: "s", Pool: "ns/p", Agent: "ns/a", Context: metrics.Context{
		Main:      &metrics.AgentContext{Tokens: 7, WindowTokens: 9},
		Subagents: []*metrics.SubagentContext{{ID: "x", Type: "Explore", AgentContext: metrics.AgentContext{Tokens: 2}}},
	}}}, nil
}

func (counts) Totals(context.Context) ([]metrics.Sample, error) {
	return append(metrics.Observe(metrics.QueueWait, []string{"ns/p", "new"}, 2, metrics.WaitBuckets),
		metrics.Sample{Name: metrics.Runs, Labels: []string{"ns/p", "ns/a", "idle"}, Value: 3},
		metrics.Sample{Name: metrics.Cost, Labels: []string{"ns/key", "ns/a"}, Value: 1.5}), nil
}

func (counts) Gauges(context.Context) (metrics.Gauges, error) {
	return metrics.Gauges{
		Items:      []metrics.Sample{{Name: metrics.QueueItems, Labels: []string{"ns/p", "queued"}, Value: 4}},
		OldestWait: []metrics.Sample{{Name: metrics.QueueOldestWait, Labels: []string{"ns/p"}, Value: 5}},
		OldestTurn: []metrics.Sample{{Name: metrics.OldestTurn, Labels: []string{"ns/p", "ns/a"}, Value: 6}},
	}, nil
}

func TestMetricsAreServed(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	session := &v1alpha1.Session{Spec: v1alpha1.SessionSpec{PoolRef: "p"}}
	session.Namespace, session.Name = "ns", "s"
	// One monitored subscription with a figure for one of its windows, and one that is not.
	login := func(name string, monitored bool) *v1alpha1.AgentAuth {
		a := &v1alpha1.AgentAuth{Spec: v1alpha1.AgentAuthSpec{MonitorUsage: monitored, Subscription: &v1alpha1.AuthSecret{
			SecretKeyRef: v1alpha1.SecretKeyRef{Name: "login", Key: "token"}}}}
		a.Namespace, a.Name = "ns", name
		return a
	}
	elected := make(chan struct{})
	registry := prometheus.NewRegistry()
	registry.MustRegister(newCollector(counts{}, fake.NewClientBuilder().WithScheme(scheme).WithObjects(session, login("a", true), login("b", false)).Build(), elected, true))
	gather := func() map[string]float64 {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]float64{}
		for _, f := range families {
			if strings.HasPrefix(f.GetName(), "aaso_usage_") && len(f.GetMetric()) != 1 {
				t.Errorf("%s has %d series", f.GetName(), len(f.GetMetric()))
			}
			m := f.GetMetric()[0]
			// A series is one of the three kinds; the others are zero.
			out[f.GetName()] = m.GetGauge().GetValue() + m.GetCounter().GetValue() + m.GetHistogram().GetSampleSum()
		}
		return out
	}
	if got := gather(); len(got) != 0 {
		t.Fatalf("before the copy leads: %v", got)
	}
	close(elected)
	got := gather()
	for name, want := range map[string]float64{
		metrics.QueueItems: 4, metrics.QueueOldestWait: 5, metrics.OldestTurn: 6, metrics.Sessions: 1,
		metrics.Runs: 3, metrics.QueueWait: 2,
		metrics.UsagePercent: 12, metrics.UsageReset: float64(collectedReset.Unix()), metrics.Cost: 1.5,
		metrics.ContextTokens: 7, metrics.ContextWindow: 9, // the series of the main agent
	} {
		if got[name] != want {
			t.Errorf("%s = %v, want %v", name, got[name], want)
		}
	}
}
