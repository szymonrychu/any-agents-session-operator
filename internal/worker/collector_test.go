package worker

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// counts answers the two reads of the collector.
type counts struct{ Queue }

func (counts) Totals(context.Context) ([]metrics.Sample, error) {
	return append(metrics.Observe(metrics.QueueWait, []string{"ns/p", "new"}, 2, metrics.WaitBuckets),
		metrics.Sample{Name: metrics.Runs, Labels: []string{"ns/p", "ns/a", "idle"}, Value: 3}), nil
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
	elected := make(chan struct{})
	registry := prometheus.NewRegistry()
	registry.MustRegister(newCollector(counts{}, fake.NewClientBuilder().WithScheme(scheme).WithObjects(session).Build(), elected))
	gather := func() map[string]float64 {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]float64{}
		for _, f := range families {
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
	} {
		if got[name] != want {
			t.Errorf("%s = %v, want %v", name, got[name], want)
		}
	}
}
