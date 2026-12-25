package wrapper

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// scripted is a scenario in a file: an environment variable holds only 128 KiB.
func scripted(t *testing.T, turns ...map[string]any) string {
	t.Helper()
	return scriptedDoc(t, map[string]any{"boot": map[string]any{"min_seconds": 0.1}, "turns": turns})
}

func scriptedDoc(t *testing.T, scenario map[string]any) string {
	t.Helper()
	b, err := json.Marshal(scenario)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "scenario.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func turnOf(match string, steps ...map[string]any) map[string]any {
	return map[string]any{"match": match, "steps": steps}
}

func call(tool string, input map[string]any) map[string]any {
	return map[string]any{"call": tool, "input": input}
}

var defaultList = []string{"compact *", "reload-plugins", "reload-skills", "self-close"}

func withTools(list []string) func(*Config) {
	return func(c *Config) { c.SelfCommand = list }
}

func result(text string) func(sse) bool {
	return func(e sse) bool { return e.Type == "agent.tool_result" && e.Data["text"] == text }
}

func TestSelfCommand(t *testing.T) {
	g := newRig(t, scripted(t, turnOf("^go",
		call("self_command", map[string]any{"command": "/compact keep 7"}), map[string]any{"text": "bye for now"})),
		withTools(defaultList), func(c *Config) { c.Timings.SubmitDelay = 600 * time.Millisecond })
	ev := g.events("")
	g.start("go")
	command := ev.wait(t, "the command", func(e sse) bool { return e.Type == "turn.started" && e.Data["text"] == "/compact keep 7" })
	if code, out := g.message("m1", "later"); code != 409 || out["error"] != "busy" {
		t.Fatalf("during the compaction = %d %v", code, out)
	}
	answer := ev.wait(t, "the next message answered", textIs("echo: The command ran. Go on with your task."))
	ev.wait(t, "completed", completes(answer.Data["turn_id"]))
	all := ev.all()
	first := index(all, typed("turn.completed"))
	compacting := index(all, func(e sse) bool { return e.ID == command.ID })
	compacted := index(all, completes(command.Data["turn_id"]))
	next := index(all, func(e sse) bool { return e.Type == "turn.started" && e.ID > all[compacted].ID })
	order := []int{
		index(all, result(selfCommandAnswer)), index(all, textIs("bye for now")), first, compacting, compacted, next,
		index(all, typed("session.compacted")), index(all, textIs("echo: The command ran. Go on with your task.")),
	}
	if slices.Contains(order, -1) || !slices.IsSorted(order) {
		t.Fatalf("order %v in %v", order, all)
	}
	if id := all[next].Data["turn_id"]; all[index(all, typed("session.compacted"))].Data["turn_id"] != id {
		t.Errorf("session.compacted is not of turn %v: %v", id, all)
	}
	if code, out := g.message("m1", "later"); code != 202 || out["disposition"] != "started" {
		t.Fatalf("sent again = %d %v", code, out)
	}
	ev.wait(t, "answered", textIs("echo: later"))
}

func TestAllowedCommands(t *testing.T) {
	own := []string{"deploy *", "exit", "config"}
	for _, c := range []struct {
		list          []string
		command, next string
		ok            bool
	}{
		{defaultList, "/compact", "", true},
		{defaultList, "/compact x", "", true},
		{defaultList, "/reload-skills", "", true},
		{defaultList, "/reload-skills x", "", false},
		{defaultList, "/deploy", "", false},
		{own, "/deploy now", "", true},
		{own, "/compact", "", false},
		{[]string{}, "/compact", "", false},
		{defaultList, "/self-close", "", false},
		{defaultList, "compact", "", false},
		{own, "/exit", "", false},
		{defaultList, "/compact", "/config", false},
		{defaultList, "/compact", "!ls", false},
		{defaultList, "/compact", "/etc/hosts is wrong", true},
		{defaultList, "/compact a\x00b", "", false},
		{defaultList, "/compact", "a\x00b", false},
	} {
		if err := checkCommand(c.list, false, c.command, c.next); (err == nil) != c.ok {
			t.Errorf("%v: command %q, next %q: %v, want ok %v", c.list, c.command, c.next, err, c.ok)
		}
	}

	g := newRig(t, scripted(t, turnOf("^go",
		call("self_command", map[string]any{"command": "/compact"}),
		call("self_close", map[string]any{"explanation": "done"}), map[string]any{"text": "refused"})),
		withTools([]string{"deploy *", "reload-skills"}))
	ev := g.events("")
	g.start("go")
	ev.wait(t, "completed", typed("turn.completed"))
	var errs []string
	for _, e := range ev.all() {
		if e.Type == "agent.tool_result" && e.Data["is_error"] == true {
			errs = append(errs, fmt.Sprint(e.Data["text"]))
		}
	}
	want := []string{"/compact is not allowed here; allowed: /deploy [text], /reload-skills", "self_close is not allowed here"}
	if !slices.Equal(errs, want) {
		t.Fatalf("tool errors = %q, want %q", errs, want)
	}
	if _, out := g.do("GET", "/v1/state", ""); out["self_close"] != nil || ev.count("turn.started") != 1 {
		t.Fatalf("state = %v, events = %v", out, ev.all())
	}
}

func TestSelfClose(t *testing.T) {
	const secret = "test-value-not-real"
	explanation := "all done " + secret + " " + strings.Repeat("é", 1<<19)
	var log string
	g := newRig(t, scripted(t, turnOf("^go",
		map[string]any{"tool": "Bash", "background": 60},
		call("self_close", map[string]any{"explanation": explanation}), map[string]any{"sleep": 1.5},
		map[string]any{"tool": "Bash", "result": "ok"}, map[string]any{"text": "goodbye", "after_stop": 0.3})),
		withTools(defaultList), func(c *Config) {
			log = writeHooks(t, c, map[string]string{"stop-00-a": `echo $AASO_STOP_REASON >"$0.reason"; cat "$0.reason"`})
			c.StopMessage = stopMessage
			c.Env = append(c.Env, "FAKE_API_TOKEN="+secret)
		})
	ev := g.events("")
	g.start("go")
	ev.wait(t, "asked", result(selfCloseAnswer))
	_, out := g.do("GET", "/v1/state", "")
	wish, _ := out["self_close"].(map[string]any)
	said, _ := wish["explanation"].(string)
	if !strings.HasPrefix(said, "all done ") || strings.Contains(said, secret) || len([]rune(said)) != maxExplanation {
		t.Fatalf("explanation of %d characters: %.60q", len([]rune(said)), said)
	}
	if out["idle_ms"] != float64(0) {
		t.Fatalf("idle_ms during the reply = %v", out["idle_ms"])
	}
	if b, _ := json.Marshal(out); len(b) >= 64<<10 {
		t.Fatalf("state has %d bytes", len(b))
	}
	// The event keeps the whole text, up to the limit of every event.
	e := ev.wait(t, "close requested", typed("session.close_requested"))
	if text, _ := e.Data["text"].(string); !strings.HasPrefix(text, said) || len(text) < 700<<10 ||
		strings.Contains(text, secret) || e.Data["truncated"] != true {
		t.Fatalf("event text of %d bytes: %.60q", len(text), text)
	}
	if code, out := g.message("m1", "one more"); code != 202 {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "completed", typed("turn.completed"))
	g.waitIdle()
	if n := g.background(); n != 1 {
		t.Fatalf("background = %v", n)
	}
	if code, why := g.closeRun(); code != 202 {
		t.Fatalf("close = %d %v", code, why)
	}
	last := ev.wait(t, "run.ended", typed("run.ended"))
	if last.Data["reason"] != "self_close" || last.Data["exit_code"] != float64(0) {
		t.Errorf("run.ended = %v", last.Data)
	}
	all := ev.all()
	order := []int{
		index(all, func(e sse) bool { return e.Type == "message.confirmed" && e.Data["message_id"] == "m1" }),
		index(all, typed("run.closing")), index(all, hookDone("stop", "a")),
	}
	if slices.Contains(order, -1) || !slices.IsSorted(order) || index(all, textIs("goodbye")) < 0 {
		t.Errorf("order %v in %v", order, all)
	}
	if reason := all[index(all, hookDone("stop", "a"))].Data["text"]; reason != "self_close\n" || len(ran(log)) == 0 {
		t.Errorf("the stop hook saw %q", reason)
	}
	for _, p := range g.turns() {
		if strings.Contains(p, stopMessage) {
			t.Error("a stop message was typed")
		}
	}
}

func TestAnInterruptTakesTheWishBack(t *testing.T) {
	g := newRig(t, scripted(t, turnOf("^go",
		map[string]any{"tool": "Bash", "background": 60},
		call("self_close", map[string]any{"explanation": "done"}), map[string]any{"sleep": 30})),
		withTools(defaultList))
	ev := g.events("")
	g.start("go")
	ev.wait(t, "asked", result(selfCloseAnswer))
	if code, out := g.do("POST", "/v1/interrupt", ""); code != 200 {
		t.Fatalf("interrupt = %d %v", code, out)
	}
	ev.wait(t, "interrupted", typed("turn.interrupted"))
	if _, out := g.do("GET", "/v1/state", ""); out["self_close"] != nil {
		t.Fatalf("state = %v", out)
	}
	if code, why := g.closeRun(); code != 409 || why != "busy" {
		t.Fatalf("close = %d %v", code, why)
	}
}

func TestStopWhileACommandWaits(t *testing.T) {
	g := newRig(t, scripted(t, turnOf("^go",
		call("self_command", map[string]any{"command": "/compact"}), map[string]any{"sleep": 2},
		map[string]any{"text": "handover written"})),
		withTools(defaultList), func(c *Config) { c.StopMessage, c.StopGrace = stopMessage, 30*time.Second })
	ev := g.events("")
	g.start("go")
	ev.wait(t, "held", result(selfCommandAnswer))
	last := g.stopping(ev)
	g.do("POST", "/v1/saved", fmt.Sprintf(`{"seq":%d}`, last.ID))
	all := ev.all()
	order := []int{
		index(all, func(e sse) bool {
			id, _ := e.Data["message_id"].(string)
			return e.Type == "message.confirmed" && strings.HasPrefix(id, "aaso:stop:")
		}),
		index(all, textIs("handover written")), index(all, typed("run.ended")),
	}
	if slices.Contains(order, -1) || !slices.IsSorted(order) {
		t.Errorf("order %v in %v", order, all)
	}
	for _, p := range g.turns() {
		if strings.HasPrefix(p, "/compact") {
			t.Errorf("the command ran: %q", g.turns())
		}
	}
}
