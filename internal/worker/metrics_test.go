package worker_test

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// miscount stands for a database that takes no counts.
type miscount struct {
	worker.Queue
	fail *atomic.Bool
}

func (m miscount) CountEvents(ctx context.Context, run metrics.Run, upTo int64, s metrics.RunState, samples []metrics.Sample) error {
	if m.fail.Load() {
		return errors.New("the database is down")
	}
	return m.Queue.CountEvents(ctx, run, upTo, s, samples)
}

// say publishes one event.
func (p *pod) say(kind string, fields map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishLocked(kind, fields)
}

func (p *pod) uses(input int) {
	p.say("agent.usage", map[string]any{"model": "claude-a-1", "usage": map[string]any{"input_tokens": input}})
}

// totals are the counters of the runs, without the histograms.
func (w *world) totals() map[string]float64 {
	w.t.Helper()
	samples, err := w.queue.Totals(context.Background())
	must(w.t, err)
	out := map[string]float64{}
	for _, x := range samples {
		switch x.Name {
		case metrics.Tokens, metrics.ToolCalls, metrics.Turns, metrics.Runs:
			out[x.Name+" "+strings.ReplaceAll(strings.Join(x.Labels, " "), w.ns+"/", "")] = x.Value
		}
	}
	return out
}

func TestACrashBetweenStoreAndCount(t *testing.T) {
	for name, c := range map[string]struct {
		gone bool // the pod ends while no operator is there
		want map[string]float64
	}{
		"the pod is still there": {want: map[string]float64{
			"aaso_tokens_total a claude-a-1 input": 111,
			"aaso_tool_calls_total a Bash ok":      1,
			"aaso_turns_total p a completed":       2,
			"aaso_runs_total p a idle":             1,
		}},
		"the pod is gone": {gone: true, want: map[string]float64{
			"aaso_tokens_total a claude-a-1 input": 11,
			"aaso_tool_calls_total a Bash ok":      1,
			"aaso_turns_total p a completed":       2,
			"aaso_runs_total p a lost":             1,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.cluster.idle = time.Hour
			var fail atomic.Bool
			w.options = func(o *worker.Options) { o.Queue = miscount{o.Queue, &fail} }
			stop := w.operate()
			s, p := w.running("p")
			p.uses(1)
			p.say("turn.completed", nil)
			w.eventually("counted", func() bool {
				return w.totals()["aaso_tokens_total a claude-a-1 input"] == 1
			})

			fail.Store(true)
			p.uses(10)
			p.say("agent.tool_result", map[string]any{"name": "Bash"})
			p.say("turn.completed", nil)
			w.eventually("stored", func() bool { return w.archive.count(s, "turn.completed") == 2 })
			stop()
			if got := w.totals()["aaso_tokens_total a claude-a-1 input"]; got != 1 {
				t.Fatalf("counted %v while the database was down", got)
			}

			fail.Store(false)
			if c.gone {
				p.crash()
				w.operate()
			} else {
				p.uses(100)
				w.operate()
				p.exit()
			}
			var got map[string]float64
			w.eventually("the end of the run", func() bool {
				got = w.totals()
				return got["aaso_runs_total p a idle"]+got["aaso_runs_total p a lost"] > 0
			})
			if !maps.Equal(got, c.want) {
				t.Errorf("totals %v", got)
			}
			w.clean()
		})
	}
}

// A run past its limit keeps no more of what the agent writes, but counts it.
func TestDroppedEventsAreStillCounted(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.archive.past = 2 << 30
	w.operate()
	s, p := w.running("p")
	p.uses(10)
	p.say("agent.tool_result", map[string]any{"name": "Bash", "is_error": true})
	p.exit()
	w.eventually("the end", func() bool { return p.savedUpTo() > 0 })
	got := w.totals()
	if w.archive.count(s, "agent.usage") != 0 || got["aaso_tokens_total a claude-a-1 input"] != 10 || got["aaso_tool_calls_total a Bash error"] != 1 {
		t.Errorf("totals %v", got)
	}
}

func TestOwnModelNamesAreCounted(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	var auth v1alpha1.AgentAuth
	must(t, w.get("auth", &auth))
	auth.Spec = v1alpha1.AgentAuthSpec{Endpoint: &v1alpha1.AuthEndpoint{
		URL: "https://llm.example.com", Models: &v1alpha1.AuthModels{Default: "team/large[1m]"}}}
	must(t, k8s.Update(context.Background(), &auth))
	w.operate()
	_, p := w.running("p")
	p.say("agent.usage", map[string]any{"model": "team/large", "usage": map[string]any{"input_tokens": 3}})
	p.exit()
	w.eventually("the end", func() bool { return w.totals()["aaso_runs_total p a idle"] == 1 })
	if got := w.totals(); got["aaso_tokens_total a team/large input"] != 3 {
		t.Errorf("totals %v", got)
	}
	w.clean()
}

// uncounted stands for a database that does not say what was counted: it refuses, or with hangs
// answers nothing.
type uncounted struct {
	worker.Queue
	fail  *atomic.Bool
	hangs bool
}

func (u uncounted) RunState(ctx context.Context, uid string, run int32) (metrics.RunState, int64, error) {
	if u.fail.Load() {
		if u.hangs {
			<-ctx.Done()
			return metrics.RunState{}, 0, ctx.Err()
		}
		return metrics.RunState{}, 0, errors.New("the database is down")
	}
	return u.Queue.RunState(ctx, uid, run)
}

func TestARunIsFollowedWithoutItsCounts(t *testing.T) {
	for name, hangs := range map[string]bool{"the database refuses": false, "the database hangs": true} {
		t.Run(name, func(t *testing.T) { followedWithoutItsCounts(t, hangs) })
	}
}

func followedWithoutItsCounts(t *testing.T, hangs bool) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	var fail atomic.Bool
	w.options = func(o *worker.Options) { o.Queue = uncounted{o.Queue, &fail, hangs} }
	stop := w.operate()
	s, p := w.running("p")
	stop()

	fail.Store(true)
	w.operate()
	p.uses(10)
	p.say("turn.completed", nil)
	p.exit()
	w.eventually("all of it archived", func() bool {
		return w.archive.count(s, "agent.usage") == 1 && w.archive.count(s, "run.ended") == 1
	})
	fail.Store(false)
	want := map[string]float64{
		"aaso_tokens_total a claude-a-1 input": 10,
		"aaso_turns_total p a completed":       1,
		"aaso_runs_total p a idle":             1,
	}
	var got map[string]float64
	w.eventually("counted", func() bool {
		got = w.totals()
		return got["aaso_runs_total p a idle"]+got["aaso_runs_total p a lost"] > 0
	})
	if !maps.Equal(got, want) {
		t.Errorf("totals %v", got)
	}
	w.clean()
}

func TestARunningSessionIsCountedAgain(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	var fail atomic.Bool
	w.options = func(o *worker.Options) { o.Queue = uncounted{o.Queue, &fail, false} }
	stop := w.operate()
	s, p := w.running("p")
	stop()

	fail.Store(true)
	w.operate()
	p.uses(10)
	w.eventually("stored", func() bool { return w.archive.count(s, "agent.usage") == 1 })
	fail.Store(false)
	p.uses(1) // the flush after this one reads the counts again
	w.eventually("counted while it runs", func() bool { return w.totals()["aaso_tokens_total a claude-a-1 input"] == 11 })
	p.exit()
	w.eventually("the end", func() bool { return w.totals()["aaso_runs_total p a idle"] == 1 })
	w.clean()
}

// batches stands for a database that takes many counts in parts, and refuses the second once.
type batches struct {
	worker.Queue
	calls, most *atomic.Int64
}

func (b batches) CountEvents(ctx context.Context, run metrics.Run, upTo int64, s metrics.RunState, samples []metrics.Sample) error {
	b.most.Store(max(b.most.Load(), int64(len(samples))))
	if len(samples) > 0 && b.calls.Add(1) == 2 {
		return errors.New("the database is down")
	}
	return b.Queue.CountEvents(ctx, run, upTo, s, samples)
}

func TestManySamplesAreCountedInParts(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	var fail atomic.Bool
	var calls, most atomic.Int64
	w.options = func(o *worker.Options) {
		o.Queue = batches{uncounted{o.Queue, &fail, false}, &calls, &most}
	}
	stop := w.operate()
	s, p := w.running("p")
	stop()

	fail.Store(true)
	w.operate()
	const n = 12000
	for range n {
		p.uses(1)
	}
	p.exit()
	w.eventually("all of it archived", func() bool { return w.archive.count(s, "run.ended") == 1 })
	fail.Store(false)
	w.eventually("the end of the run", func() bool { return w.totals()["aaso_runs_total p a idle"] == 1 })
	if got := w.totals()["aaso_tokens_total a claude-a-1 input"]; got != n {
		t.Errorf("counted %v of %d", got, n)
	}
	// One event may carry a few samples past the limit.
	if calls.Load() < 3 || most.Load() > 10100 {
		t.Errorf("%d writes, the largest of %d samples", calls.Load(), most.Load())
	}
	w.clean()
}
