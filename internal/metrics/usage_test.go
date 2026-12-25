package metrics

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

func TestFoldOfUsage(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	resets := at.Add(time.Hour)
	windows := func(percent float64) map[string]events.UsageWindow {
		return map[string]events.UsageWindow{"weekly": {Percent: percent, ResetsAt: resets.Unix()}}
	}
	report := events.Event{Type: events.UsageReported, Seq: 7, Time: at.Format(time.RFC3339Nano), Windows: windows(12), CostUSD: 0.5}
	as := func(kind string) Run {
		r := run
		r.Login = &Login{Auth: "ns/claude", Kind: kind, Secret: "s", Key: "k"}
		return r
	}

	var s RunState
	if out := Fold(&s, as(KindPercent), nil, nil, report); len(out) != 0 {
		t.Errorf("dollars of a subscription: %+v", out)
	}
	want := map[string]Window{"weekly": {Percent: 12, ResetsAt: resets.Local(), At: at}}
	if !maps.EqualFunc(s.Windows, want, func(a, b Window) bool {
		return a.Percent == b.Percent && a.ResetsAt.Equal(b.ResetsAt) && a.At.Equal(b.At)
	}) {
		t.Errorf("windows %+v", s.Windows)
	}

	s = RunState{}
	out := Fold(&s, as(KindCost), nil, nil, report)
	if len(out) != 1 || out[0].Name != Cost || !slices.Equal(out[0].Labels, []string{"ns/claude", "ns/a"}) ||
		out[0].Value != 0.5 || out[0].Seq != 7 || len(s.Windows) != 0 {
		t.Errorf("cost: %+v %+v", out, s.Windows)
	}

	s = RunState{}
	if out := Fold(&s, run, nil, nil, report); len(out) != 0 || len(s.Windows) != 0 {
		t.Errorf("no login: %+v %+v", out, s.Windows)
	}

	// What does not fit is ignored: the pod wrote it.
	for _, e := range []events.Event{
		{Windows: windows(101)}, {Windows: windows(-1)},
		{Windows: map[string]events.UsageWindow{"daily": {Percent: 1, ResetsAt: resets.Unix()}}},
		// A year the stored state could not be written with.
		{Windows: map[string]events.UsageWindow{"weekly": {Percent: 1, ResetsAt: 1 << 50}}},
		{CostUSD: -5}, {CostUSD: 1001},
	} {
		e.Type = events.UsageReported
		for _, kind := range []string{KindPercent, KindCost} {
			s = RunState{}
			if out := Fold(&s, as(kind), nil, nil, e); len(out) != 0 || len(s.Windows) != 0 {
				t.Errorf("%s %+v: %+v %+v", kind, e, out, s.Windows)
			}
		}
	}
}
