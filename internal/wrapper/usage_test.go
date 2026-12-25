package wrapper

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// statusDoc is the document of the status line, in the shape of Claude Code 2.1.357. Without
// windows it has no rate_limits: before the first answer, and always with an API key.
func statusDoc(cost float64, windows map[string]any) map[string]any {
	doc := map[string]any{"session_id": "00000000-0000-4000-8000-000000000001",
		"model": map[string]any{"id": "claude-sonnet-5-6", "display_name": "Sonnet 5.6"},
		"cost":  map[string]any{"total_cost_usd": cost, "total_duration_ms": 5767}}
	if windows != nil {
		doc["rate_limits"] = windows
	}
	return doc
}

func windowOf(percent float64, resets int64) map[string]any {
	return map[string]any{"used_percentage": percent, "resets_at": resets}
}

func showStatus(doc map[string]any) map[string]any { return map[string]any{"status": doc} }

// usageRig is a wrapper that monitors, with a boot document and the steps of the turn "go".
func usageRig(t *testing.T, kind string, boot map[string]any, mutate func(*Config), steps ...map[string]any) (*rig, *stream) {
	t.Helper()
	scenario := map[string]any{"boot": map[string]any{"min_seconds": 0.1, "status": boot},
		"turns": []any{turnOf("^go", steps...)}}
	g := newRig(t, scriptedDoc(t, scenario), func(c *Config) {
		c.Usage = kind
		if mutate != nil {
			mutate(c)
		}
	})
	return g, g.events("")
}

func reported(ev *stream) []map[string]any {
	var out []map[string]any
	for _, e := range ev.all() {
		if e.Type == "usage.reported" {
			out = append(out, e.Data)
		}
	}
	return out
}

func wantCosts(t *testing.T, ev *stream, want ...float64) {
	t.Helper()
	got := reported(ev)
	if len(got) != len(want) {
		t.Fatalf("reports = %v, want costs %v", got, want)
	}
	for i, data := range got {
		cost, _ := data["cost_usd"].(float64)
		if math.Abs(cost-want[i]) > 1e-9 || data["windows"] != nil {
			t.Errorf("report %d = %v, want cost %v alone", i, data, want[i])
		}
	}
}

func TestUsageReports(t *testing.T) {
	answer := map[string]any{"text": "done"}

	t.Run("percent", func(t *testing.T) {
		t.Parallel()
		windows := func(weekly float64) map[string]any {
			return map[string]any{"five_hour": windowOf(23, 1798158000), "seven_day": windowOf(weekly, 1798282800)}
		}
		g, ev := usageRig(t, metrics.KindPercent, statusDoc(0, nil), nil, answer,
			showStatus(statusDoc(0.1, windows(12))), showStatus(statusDoc(0.2, windows(12))), showStatus(statusDoc(0.3, windows(13))),
			showStatus(statusDoc(0.4, nil)))
		g.start("go")
		ev.wait(t, "completed", typed("turn.completed"))
		got := reported(ev)
		if len(got) != 2 {
			t.Fatalf("reports = %v", got)
		}
		weekly := func(percent float64) map[string]any {
			return map[string]any{"percent": percent, "resets_at": float64(1798282800)}
		}
		both := map[string]any{"5h": map[string]any{"percent": 23.0, "resets_at": float64(1798158000)}, "weekly": weekly(12)}
		if !reflect.DeepEqual(got[0]["windows"], both) || !reflect.DeepEqual(got[1]["windows"], map[string]any{"weekly": weekly(13)}) {
			t.Errorf("windows = %v then %v", got[0]["windows"], got[1]["windows"])
		}
		if got[0]["cost_usd"] != nil || got[1]["cost_usd"] != nil {
			t.Errorf("a subscription reports dollars: %v", got)
		}
	})

	t.Run("cost of a new conversation", func(t *testing.T) {
		t.Parallel()
		ignored := map[string]any{"seven_day": windowOf(12, 1798282800)}
		g, ev := usageRig(t, metrics.KindCost, statusDoc(0, ignored), nil, answer,
			showStatus(statusDoc(0.5, ignored)), showStatus(statusDoc(0.7, ignored)), showStatus(statusDoc(0.1, ignored)))
		g.start("go")
		ev.wait(t, "completed", typed("turn.completed"))
		wantCosts(t, ev, 0.5, 0.2, 0.1)
	})

	for name, c := range map[string]struct{ boot, after, want float64 }{
		"cost of a resumed conversation":            {0.7, 0.9, 0.2},
		"cost of a resumed one that starts at zero": {0, 0.2, 0.2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
			g, ev := usageRig(t, metrics.KindCost, statusDoc(c.boot, nil), nil, answer, showStatus(statusDoc(c.after, nil)))
			if code, out := g.do("PUT", "/v1/transcript?claude_session_id="+id,
				`{"type":"user","message":{"role":"user","content":"earlier"}}`+"\n"); code != 200 {
				t.Fatalf("put = %d %v", code, out)
			}
			if code, out := g.do("POST", "/v1/start", `{"resume":"`+id+`"}`); code != 202 {
				t.Fatalf("start = %d %v", code, out)
			}
			g.ready()
			if code, out := g.message("go", "go"); code != 202 {
				t.Fatalf("message = %d %v", code, out)
			}
			ev.wait(t, "completed", typed("turn.completed"))
			wantCosts(t, ev, c.want)
		})
	}

	t.Run("the last report of a session that closes itself", func(t *testing.T) {
		t.Parallel()
		last := showStatus(statusDoc(0.4, nil))
		last["after_stop"] = 0.3
		g, ev := usageRig(t, metrics.KindCost, statusDoc(0, nil),
			func(c *Config) { c.SelfCommand, c.StopGrace = defaultList, 9*time.Second },
			call("self_close", map[string]any{"explanation": "done"}), answer, last)
		g.start("go")
		ev.wait(t, "completed", typed("turn.completed"))
		g.closeWhenIdle()
		ended(t, g, ev, "self_close", 0)
		wantCosts(t, ev, 0.4)
	})

	t.Run("a report is no activity", func(t *testing.T) {
		t.Parallel()
		late := showStatus(statusDoc(0.4, nil))
		late["after_stop"] = 0.8
		g, ev := usageRig(t, metrics.KindCost, statusDoc(0, nil), nil, answer, late)
		g.start("go")
		ev.wait(t, "report", typed("usage.reported"))
		if idle := g.idleMS(); idle < 600 {
			t.Errorf("idle_ms = %v right after a report", idle)
		}
	})
}
