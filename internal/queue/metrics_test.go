package queue

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func series(t *testing.T, samples []metrics.Sample) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, x := range samples {
		out[x.Name+" "+strings.Join(x.Labels, ",")] += x.Value
	}
	return out
}

func totals(t *testing.T, q *Postgres) map[string]float64 {
	t.Helper()
	return series(t, must(q.Totals(t.Context()))(t))
}

// count folds the events (from, to] of a run on top of s and stores them as the follower does.
func count(t *testing.T, q *Postgres, run metrics.Run, s metrics.RunState, all []events.Event, from, to int) {
	t.Helper()
	var samples []metrics.Sample
	for n := from; n < to; n++ {
		e := all[n]
		e.Seq = uint64(n + 1)
		samples = append(samples, metrics.Fold(&s, run, nil, nil, e)...)
	}
	if err := q.CountEvents(t.Context(), run, int64(to), s, samples); err != nil {
		t.Error(err)
	}
}

func TestEventsCountOnce(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	run := metrics.Run{UID: "u1", Run: 1, Namespace: "ns", Session: "s", Pool: "ns/a", Agent: "ns/agent"}
	var all []events.Event
	for range 20 {
		all = append(all,
			events.Event{Type: events.TurnStarted, Time: "2020-01-01T00:00:00.000Z"},
			events.Event{Type: events.AgentToolResult, Name: "Bash"},
			events.Event{Type: events.TurnCompleted})
	}
	count(t, q, run, metrics.RunState{}, all, 0, 6)
	count(t, q, run, metrics.RunState{}, all, 0, 6) // the answer to the commit was lost
	count(t, q, run, metrics.RunState{}, all, 0, 4)
	// Ranges that overlap what is stored: the retry with more behind it, two writers at once.
	var wg sync.WaitGroup
	for n := range 16 {
		wg.Go(func() { count(t, q, run, metrics.RunState{}, all, 0, 9+3*(n%4)) })
	}
	wg.Wait()
	s, seq, err := q.RunState(ctx, "u1", 1)
	check(t, err)
	if seq != 18 || !s.Completed || s.Open {
		t.Fatalf("state %d %+v", seq, s)
	}
	count(t, q, run, s, all, int(seq), 19)
	want := map[string]float64{
		"aaso_turns_total ns/a,ns/agent,completed": 6,
		"aaso_tool_calls_total ns/agent,Bash,ok":   6,
	}
	if got := totals(t, q); !maps.Equal(got, want) {
		t.Fatalf("totals %v", got)
	}
	open := series(t, must(q.Gauges(ctx))(t).OldestTurn)
	if len(open) != 1 || open["aaso_oldest_turn_seconds ns/a,ns/agent"] != 30*24*3600 {
		t.Fatalf("open turns %v", open)
	}

	check(t, q.EndRun(ctx, run, "lost"))
	check(t, q.EndRun(ctx, run, "idle")) // the first reason counts
	want["aaso_runs_total ns/a,ns/agent,lost"] = 1
	never := run
	never.Run = 2
	check(t, q.EndRun(ctx, never, "never_started"))
	want["aaso_runs_total ns/a,ns/agent,never_started"] = 1
	if got := must(q.Gauges(ctx))(t).OldestTurn; len(got) != 0 {
		t.Fatalf("open turns of ended runs %v", got)
	}

	check(t, q.Forget(ctx, SessionRef{"ns", "s"}))
	if _, seq, err := q.RunState(ctx, "u1", 1); err != nil || seq != 0 {
		t.Fatalf("after forget %d %v", seq, err)
	}
	if got := totals(t, q); !maps.Equal(got, want) {
		t.Fatalf("totals %v", got)
	}
}

func TestInventedNamesDoNotAddSeries(t *testing.T) {
	q, _ := newQueue(t)
	agent := func(uid, name string) metrics.Run {
		return metrics.Run{UID: uid, Run: 1, Pool: "none", Agent: name}
	}
	usage := func(model string) events.Event {
		return events.Event{Type: events.AgentUsage, Model: model, Usage: &transcript.TokenUsage{InputTokens: 1}}
	}
	other := []events.Event{usage("claude-real"), {Type: events.AgentToolResult, Name: "Read"}}
	count(t, q, agent("o", "ns/other"), metrics.RunState{}, other, 0, 2)
	// Two runs of one agent write at once, each with its own names.
	var wg sync.WaitGroup
	for w := range 2 {
		wg.Go(func() {
			run := agent(fmt.Sprint("u", w), "ns/agent")
			var all []events.Event
			for n := range 500 {
				all = append(all, usage(fmt.Sprintf("claude-%d-%d", w, n)),
					events.Event{Type: events.AgentToolResult, Name: fmt.Sprintf("mcp__x%d__%d", w, n)})
			}
			for from := 0; from < len(all); from += 20 {
				count(t, q, run, metrics.RunState{}, all, from, from+20)
			}
		})
	}
	wg.Wait()
	got := totals(t, q)
	var models, tokens int
	for k, v := range got {
		if strings.HasPrefix(k, "aaso_tokens_total ns/agent,") {
			tokens += int(v)
			if !strings.Contains(k, ",other,") {
				models++
			}
		}
	}
	if models != 16 || tokens != 1000 || got["aaso_tool_calls_total ns/agent,other,ok"] != 1000 || len(got) != 16+1+1+2 {
		t.Fatalf("%d models, %d tokens, %d series", models, tokens, len(got))
	}
	if got["aaso_tokens_total ns/other,claude-real,input"] != 1 || got["aaso_tool_calls_total ns/other,Read,ok"] != 1 {
		t.Fatalf("other agent %v", got)
	}
}

func TestQueueWaitCountsTheFirstClaim(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	i := add(t, q, poolA, "a", 0)
	add(t, q, poolB, "b", 0)
	_, err := q.db.Exec(ctx, `UPDATE items SET created_at = now() - interval '100 seconds' WHERE id = $1`, i.ID)
	check(t, err)
	must(q.Warm(ctx, []WarmPool{{Pool: poolA, Generation: 1, Want: 1, Slots: 3}}))(t) // not counted
	g := must(q.Gauges(ctx))(t)
	if got := series(t, g.Items); got["aaso_queue_items ns/a,queued"] != 1 || len(got) != 2 {
		t.Fatalf("items %v", got)
	}
	if got := series(t, g.OldestWait)["aaso_queue_oldest_wait_seconds ns/a"]; got < 100 || got > 160 {
		t.Fatalf("oldest wait %v", got)
	}
	drop(t, q, warm(t, q))
	onlyA := Limits{Pools: map[PoolRef]int{poolA: 1}}
	must(q.Claim(ctx, onlyA))(t)
	check(t, q.Release(ctx, i.ID, false))
	// Back in the queue it is not waiting for its first start.
	if got := series(t, must(q.Gauges(ctx))(t).OldestWait); len(got) != 1 {
		t.Fatalf("oldest wait %v", got)
	}
	must(q.Claim(ctx, onlyA))(t)
	got := totals(t, q)
	if got["aaso_queue_wait_seconds_count ns/a,new"] != 1 || got["aaso_queue_wait_seconds_bucket ns/a,new,300"] != 1 ||
		got["aaso_queue_wait_seconds_bucket ns/a,new,60"] != 0 || got["aaso_queue_wait_seconds_sum ns/a,new"] < 100 {
		t.Fatalf("wait %v", got)
	}
}

func TestTheContextOfARunIsServedAndKept(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	run := metrics.Run{UID: "u1", Run: 1, Namespace: "ns", Session: "s", Pool: "ns/a", Agent: "ns/agent"}
	usage := func(agent string, n int) events.Event {
		return events.Event{Type: events.AgentUsage, AgentID: agent, Model: "claude-a-1",
			Usage: &transcript.TokenUsage{InputTokens: n}}
	}
	count(t, q, run, metrics.RunState{}, []events.Event{usage("", 60_000), usage("x", 2000)}, 0, 2)
	live := func() (out []int) {
		for _, r := range must(q.LiveContexts(ctx))(t) {
			out = append(out, r.Context.Main.Tokens)
		}
		return out
	}
	if got := live(); !slices.Equal(got, []int{60_000}) {
		t.Fatalf("live %v", got)
	}
	// Two copies end the run: one observation per agent.
	check(t, q.EndRun(ctx, run, ReasonIdle))
	check(t, q.EndRun(ctx, run, ReasonIdle))
	got := totals(t, q)
	for series, want := range map[string]float64{
		"aaso_context_peak_tokens_count ns/agent,main":        1,
		"aaso_context_peak_tokens_sum ns/agent,main":          60_000,
		"aaso_context_peak_tokens_bucket ns/agent,main,1e+06": 0, // the bound is written in full
		"aaso_context_peak_tokens_count ns/agent,subagent":    1,
	} {
		if got[series] != want {
			t.Errorf("%s = %v, want %v: %v", series, got[series], want, got)
		}
	}
	// It lingers, until the next run of the session says its own context.
	if got := live(); !slices.Equal(got, []int{60_000}) {
		t.Fatalf("after the end %v", got)
	}
	next := run
	next.Run = 2
	count(t, q, next, metrics.RunState{}, []events.Event{usage("", 70_000)}, 0, 1)
	if got := live(); !slices.Equal(got, []int{70_000}) {
		t.Fatalf("with a next run %v", got)
	}
	if c := must(q.RunContext(ctx, "u1", 1))(t); c.Main.Tokens != 60_000 || len(c.Subagents) != 1 {
		t.Fatalf("run 1 %+v", c)
	}
	// A run that has said nothing yet shows that of the run before.
	if c := must(q.RunContext(ctx, "u1", 3))(t); c.Main.Tokens != 70_000 {
		t.Fatalf("run 3 %+v", c)
	}
	check(t, q.RecordRun(ctx, Run{UID: "u1", Namespace: "ns", Session: "s", Run: 1, Agent: "agent", Reason: ReasonIdle}, 1))
	if r := must(q.GetRun(ctx, "u1", 1))(t); r.Context == nil || r.Context.Main.PeakTokens != 60_000 {
		t.Fatalf("history %+v", r.Context)
	}
	check(t, q.EndRun(ctx, next, ReasonIdle))
	_, err := q.db.Exec(ctx, `UPDATE runs SET ended_at = now() - interval '3 minutes'`)
	check(t, err)
	if got := live(); got != nil {
		t.Fatalf("after the linger %v", got)
	}
}
