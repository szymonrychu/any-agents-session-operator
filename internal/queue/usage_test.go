package queue

import (
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func TestUsageIsKept(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	now := time.Now()
	run := func(uid, kind string) metrics.Run {
		return metrics.Run{UID: uid, Run: 1, Namespace: "ns", Session: uid, Pool: "ns/a", Agent: "ns/agent",
			Login: &metrics.Login{Auth: "ns/" + kind, Kind: kind, Secret: "secret", Key: kind}}
	}
	// store folds the events of a run from seq 1 and counts them, as the follower does.
	store := func(r metrics.Run, all ...events.Event) {
		t.Helper()
		var (
			s       metrics.RunState
			samples []metrics.Sample
		)
		for n, e := range all {
			e.Seq = uint64(n + 1)
			samples = append(samples, metrics.Fold(&s, r, nil, nil, e)...)
		}
		check(t, q.CountEvents(ctx, r, int64(len(all)), s, samples))
	}
	window := func(name string, percent float64, ago, ahead time.Duration) events.Event {
		return events.Event{Type: events.UsageReported, Time: now.Add(-ago).UTC().Format(time.RFC3339Nano),
			Windows: map[string]events.UsageWindow{name: {Percent: percent, ResetsAt: now.Add(ahead).Unix()}}}
	}
	credential := metrics.Credential{Namespace: "ns", Secret: "secret", Key: metrics.KindPercent}
	percents := func() map[string]float64 {
		t.Helper()
		out := map[string]float64{}
		for name, w := range must(q.Usage(ctx))(t).Windows[credential] {
			out[name] = w.Percent
		}
		return out
	}

	// Two runs of one credential, the older report last.
	store(run("p1", metrics.KindPercent), window("weekly", 50, time.Minute, time.Hour))
	store(run("p2", metrics.KindPercent), window("weekly", 40, 2*time.Minute, time.Hour))
	// Beyond what a window can be, ahead of the database's clock or behind it.
	store(run("p3", metrics.KindPercent), window("5h", 1, time.Minute, 7*time.Hour))
	store(run("p4", metrics.KindPercent), window("5h", 2, time.Minute, -time.Hour))
	store(run("p5", metrics.KindPercent), window("weekly", 3, 0, 9*24*time.Hour))
	if got := percents(); !maps.Equal(got, map[string]float64{"weekly": 50}) {
		t.Fatalf("windows %v", got)
	}
	// The newer one does replace it, and a time ahead of the database counts as now.
	store(run("p6", metrics.KindPercent), window("weekly", 30, -time.Hour, time.Hour))
	if got := percents(); got["weekly"] != 30 {
		t.Fatalf("windows %v", got)
	}
	var at time.Time
	check(t, q.db.QueryRow(ctx, `SELECT at FROM usage_windows WHERE win = 'weekly'`).Scan(&at))
	if at.After(time.Now()) {
		t.Errorf("stored at %v", at)
	}
	_, err := q.db.Exec(ctx, `UPDATE usage_windows SET resets_at = now() - interval '1 second'`)
	check(t, err)
	if got := must(q.Usage(ctx))(t).Windows; len(got) != 0 {
		t.Errorf("after the reset %v", got)
	}

	// The same events given twice count once.
	spent := []events.Event{
		{Type: events.UsageReported, CostUSD: 0.5},
		{Type: events.AgentUsage, Model: "claude-a-1", Usage: &transcript.TokenUsage{InputTokens: 1, OutputTokens: 2, CacheReadTokens: 3, CacheCreationTokens: 4}},
		{Type: events.UsageReported, CostUSD: 0.25},
	}
	store(run("c1", metrics.KindCost), spent...)
	store(run("c1", metrics.KindCost), spent...)
	today := now.UTC().Truncate(24 * time.Hour)
	days := func(f TokenFilter) []TokenDay {
		t.Helper()
		if f.Since.IsZero() {
			f.Since, f.Until = today.AddDate(0, -2, 0), today
		}
		return must(q.TokenDays(ctx, f))(t)
	}
	if got := must(q.Usage(ctx))(t).Cost; !maps.Equal(got, map[string]float64{"ns/cost": 0.75}) {
		t.Errorf("cost %v", got)
	}
	want := TokenDay{Day: today, Agent: "ns/agent", Model: "claude-a-1", Input: 1, Output: 2, CacheRead: 3, CacheCreation: 4}
	if got := days(TokenFilter{}); len(got) != 1 || got[0] != want {
		t.Errorf("days %+v", got)
	}
	for name, f := range map[string]struct {
		filter TokenFilter
		n      int
	}{
		"namespace": {TokenFilter{Namespaces: []string{"ns"}}, 1},
		"another":   {TokenFilter{Namespaces: []string{"other"}}, 0},
		"agent":     {TokenFilter{Agent: "ns/agent"}, 1},
		"no agent":  {TokenFilter{Agent: "ns/other"}, 0},
		"model":     {TokenFilter{Model: "claude-a-1"}, 1},
		"no model":  {TokenFilter{Model: "claude-b-1"}, 0},
	} {
		filter := f.filter
		filter.Since, filter.Until = today, today
		if got := days(filter); len(got) != f.n {
			t.Errorf("%s: %+v", name, got)
		}
	}

	// The last day of the month before.
	last := time.Date(today.Year(), today.Month(), 0, 0, 0, 0, 0, time.UTC)
	_, err = q.db.Exec(ctx, `UPDATE counter_days SET day = $1`, last)
	check(t, err)
	if got := must(q.Usage(ctx))(t).Cost; len(got) != 0 {
		t.Errorf("cost of last month %v", got)
	}
	if got := days(TokenFilter{}); len(got) != 1 || !got[0].Day.Equal(last) {
		t.Errorf("days %+v", got)
	}

	var many []events.Event
	for n := range 17 {
		many = append(many, events.Event{Type: events.AgentUsage, Model: fmt.Sprintf("claude-m-%02d", n), Usage: &transcript.TokenUsage{InputTokens: 1}})
	}
	r := run("m1", metrics.KindCost)
	r.Agent = "ns/many"
	store(r, many...)
	got := days(TokenFilter{Agent: "ns/many"})
	if len(got) != 17 || got[16].Model != metrics.Other {
		t.Errorf("%d models, %+v", len(got), got)
	}
}

func TestAHeldPoolIsClaimed(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	add(t, q, poolA, "new", 9)
	resume := must(q.EnqueueResume(ctx, SessionRef{"ns", "old"}, poolA, 0))(t)
	other := add(t, q, poolB, "other", 0)
	l := Limits{Default: 5, Held: map[PoolRef]bool{poolA: true}}
	for _, want := range []Item{resume, other} {
		if i := must(q.Claim(ctx, l))(t); i == nil || i.ID != want.ID {
			t.Fatalf("claimed %+v, want %+v", i, want)
		}
	}
	if i := must(q.Claim(ctx, l))(t); i != nil {
		t.Fatalf("a new item of the held pool: %+v", i)
	}
}
