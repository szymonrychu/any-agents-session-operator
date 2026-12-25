package worker

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

const (
	collectTimeout = 5 * time.Second
	// collectAge is how long an answer is kept, so that nobody can load the database through
	// the open port.
	collectAge = 10 * time.Second
)

type family struct {
	desc    *prometheus.Desc
	kind    prometheus.ValueType
	buckets []float64 // of a histogram
}

func families() map[string]family {
	out := map[string]family{}
	add := func(name, help string, kind prometheus.ValueType, buckets []float64, labels ...string) {
		out[name] = family{prometheus.NewDesc(name, help, labels, nil), kind, buckets}
	}
	gauge, counter := prometheus.GaugeValue, prometheus.CounterValue
	add(metrics.QueueItems, "Items in the queue.", gauge, nil, "pool", "state")
	add(metrics.QueueOldestWait, "How long the oldest item waits for its first start.", gauge, nil, "pool")
	add(metrics.QueueWait, "How long items waited for their first start.", counter, metrics.WaitBuckets, "pool", "kind")
	add(metrics.Sessions, "Sessions by phase.", gauge, nil, "pool", "phase")
	add(metrics.Runs, "Ended runs.", counter, nil, "pool", "agent", "reason")
	add(metrics.OldestTurn, "How long the oldest running turn takes.", gauge, nil, "pool", "agent")
	add(metrics.Turns, "Ended turns of the main agent.", counter, nil, "pool", "agent", "result")
	add(metrics.TurnDuration, "Duration of turns of the main agent.", counter, metrics.TurnBuckets, "agent")
	add(metrics.Tokens, "Tokens used, subagents included.", counter, nil, "agent", "model", "type")
	add(metrics.ToolCalls, "Finished tool calls, subagents included.", counter, nil, "agent", "tool", "result")
	add(metrics.UsagePercent, "Used part of a rate limit window of a subscription, in percent.", gauge, nil, "auth", "window")
	add(metrics.UsageReset, "When a rate limit window of a subscription resets.", gauge, nil, "auth", "window")
	add(metrics.Nudges, "Nudges to compact.", counter, nil, "pool", "agent", "reason")
	add(metrics.Compactions, "Compactions of a conversation.", counter, nil, "agent", "kind")
	add(metrics.ContextPeak, "Highest context of each agent of an ended run.", counter, metrics.ContextBuckets, "agent", "kind")
	context := []string{"pool", "agent", "session", "subagent", "type"}
	add(metrics.ContextTokens, "Context of the last message of an agent of a running session.", gauge, nil, context...)
	add(metrics.ContextWindow, "Context window of its model.", gauge, nil, context...)
	add(metrics.Cost, "Dollars Claude estimates for the sessions of an API key.", counter, nil, "auth", "agent")
	return out
}

// collector serves the business metrics out of the database and the cache. Only the leader
// answers: every copy would report the same totals.
type collector struct {
	queue    Queue
	client   client.Client
	elected  <-chan struct{}
	families map[string]family
	// contexts serves the gauges with a series per session and subagent.
	contexts bool

	mu   sync.Mutex
	kept []prometheus.Metric
	at   time.Time
}

func newCollector(q Queue, c client.Client, elected <-chan struct{}, contexts bool) *collector {
	return &collector{queue: q, client: c, elected: elected, families: families(), contexts: contexts}
}

func (c *collector) Describe(out chan<- *prometheus.Desc) {
	for _, f := range c.families {
		out <- f.desc
	}
}

func (c *collector) Collect(out chan<- prometheus.Metric) {
	select {
	case <-c.elected:
	default:
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.at) >= collectAge {
		ctx, cancel := context.WithTimeout(context.Background(), collectTimeout)
		defer cancel()
		var err error
		// An answer that failed is kept too: nothing is served rather than asked again.
		if c.kept, err = c.read(ctx); err != nil {
			slog.Warn("reading the metrics failed", "err", err)
		}
		c.at = time.Now()
	}
	for _, m := range c.kept {
		out <- m
	}
}

func (c *collector) read(ctx context.Context) ([]prometheus.Metric, error) {
	totals, err := c.queue.Totals(ctx)
	if err != nil {
		return nil, err
	}
	gauges, err := c.queue.Gauges(ctx)
	if err != nil {
		return nil, err
	}
	var sessions v1alpha1.SessionList
	if err := c.client.List(ctx, &sessions); err != nil {
		return nil, err
	}
	phases := map[[2]string]float64{}
	for _, s := range sessions.Items {
		pool, phase := "none", s.Status.Phase
		if s.Spec.PoolRef != "" {
			pool = s.Namespace + "/" + string(s.Spec.PoolRef)
		}
		if phase == "" {
			phase = v1alpha1.PhaseQueued
		}
		phases[[2]string{pool, string(phase)}]++
	}
	samples := append(totals, gauges.Items...)
	samples = append(samples, gauges.OldestWait...)
	samples = append(samples, gauges.OldestTurn...)
	for labels, n := range phases {
		samples = append(samples, metrics.Sample{Name: metrics.Sessions, Labels: labels[:], Value: n})
	}
	if c.contexts {
		runs, err := c.queue.LiveContexts(ctx)
		if err != nil {
			return nil, err
		}
		samples = append(samples, metrics.Full(runs)...)
	}
	windows, err := c.windows(ctx)
	if err != nil {
		return nil, err
	}
	return c.convert(append(samples, windows...)), nil
}

// windows are the known figures of the monitored subscriptions; two AgentAuths of one Secret
// show the same.
func (c *collector) windows(ctx context.Context) ([]metrics.Sample, error) {
	usage, err := c.queue.Usage(ctx)
	if err != nil {
		return nil, err
	}
	var auths v1alpha1.AgentAuthList
	if err := c.client.List(ctx, &auths); err != nil {
		return nil, err
	}
	var out []metrics.Sample
	for _, a := range auths.Items {
		login := render.UsageLogin(&a)
		if login == nil || login.Kind != metrics.KindPercent {
			continue
		}
		for name, w := range usage.Windows[metrics.Credential{Namespace: a.Namespace, Secret: login.Secret, Key: login.Key}] {
			labels := []string{login.Auth, name}
			out = append(out, metrics.Sample{Name: metrics.UsagePercent, Labels: labels, Value: w.Percent},
				metrics.Sample{Name: metrics.UsageReset, Labels: labels, Value: float64(w.ResetsAt.Unix())})
		}
	}
	return out, nil
}

// histogram puts the three series of one stored histogram together.
type histogram struct {
	family  family
	labels  []string
	sum     float64
	count   uint64
	buckets map[float64]uint64
}

func (c *collector) convert(samples []metrics.Sample) []prometheus.Metric {
	var out []prometheus.Metric
	add := func(m prometheus.Metric, err error) {
		if err != nil {
			slog.Warn("a metric is left out", "err", err)
			return
		}
		out = append(out, m)
	}
	histograms := map[string]*histogram{}
	for _, x := range samples {
		if f, ok := c.families[x.Name]; ok {
			add(prometheus.NewConstMetric(f.desc, f.kind, x.Value, x.Labels...))
			continue
		}
		name, part := x.Name, ""
		if i := strings.LastIndexByte(name, '_'); i >= 0 {
			name, part = name[:i], name[i+1:]
		}
		f, ok := c.families[name]
		if !ok || f.buckets == nil || part == "bucket" && len(x.Labels) == 0 {
			continue
		}
		labels := x.Labels
		if part == "bucket" {
			labels = labels[:len(labels)-1]
		}
		k := name + "\x00" + strings.Join(labels, "\x00")
		h := histograms[k]
		if h == nil {
			// A bucket nothing fell into is not stored.
			h = &histogram{family: f, labels: labels, buckets: map[float64]uint64{}}
			for _, b := range f.buckets {
				h.buckets[b] = 0
			}
			histograms[k] = h
		}
		switch part {
		case "sum":
			h.sum = x.Value
		case "count":
			h.count = uint64(x.Value)
		case "bucket":
			if le, err := strconv.ParseFloat(x.Labels[len(x.Labels)-1], 64); err == nil {
				h.buckets[le] = uint64(x.Value)
			}
		}
	}
	for _, h := range histograms {
		add(prometheus.NewConstHistogram(h.family.desc, h.count, h.sum, h.buckets, h.labels...))
	}
	return out
}
