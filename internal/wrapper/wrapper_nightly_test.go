//go:build nightly

package wrapper

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCloseAgainstAMessage(t *testing.T) {
	var g *rig
	var ev *stream
	for i := range 50 {
		if g == nil {
			g = newRig(t, "")
			ev = g.events("")
			g.start("")
		}
		g.waitIdle()
		id, text := fmt.Sprint("m", i), fmt.Sprint("ping ", i)
		// Each side gets a head start in a third of the rounds.
		head := time.Duration(i%3-1) * 5 * time.Millisecond
		var code int
		var out map[string]any
		done := make(chan struct{})
		go func() {
			defer close(done)
			time.Sleep(head)
			code, out = g.message(id, text)
		}()
		time.Sleep(-head)
		closeCode, why := g.closeRun()
		<-done
		switch {
		case code == 202 && closeCode == 409 && why == "busy":
			ev.wait(t, "reply", textIs("echo: "+text))
		case code == 409 && out["error"] == "exiting" && closeCode == 202:
			if slices.ContainsFunc(g.turns(), func(p string) bool { return strings.Contains(p, text) }) {
				t.Fatalf("round %d: the refused message ran", i)
			}
			g = nil
		default:
			t.Fatalf("round %d: message %d %v, close %d %v", i, code, out, closeCode, why)
		}
	}
}

func TestIdleTime(t *testing.T) {
	g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "slow", "steps": [{"sleep": 1}, {"text": "slow done"}]},
		{"match": "^bg", "steps": [{"tool": "Bash", "background": 1.5}, {"text": "launched"}]}]}`)
	ev := g.events("")
	g.start("slow one")
	if n := g.idleMS(); n != 0 {
		t.Fatalf("idle_ms in a turn = %v", n)
	}
	ev.wait(t, "the reply", textIs("slow done"))
	g.waitIdle()
	g.message("m1", "bg please")
	ev.wait(t, "launched", textIs("launched"))
	time.Sleep(500 * time.Millisecond)
	if n := g.idleMS(); n != 0 {
		t.Fatalf("idle_ms with background work = %v", n)
	}
	ev.wait(t, "the task reported back", func(e sse) bool { return e.Type == "turn.started" && e.Data["source"] == "self" })
	g.waitIdle()
	time.Sleep(time.Second)
	before := g.idleMS()
	if before < 1000 {
		t.Fatalf("idle_ms a second later = %v", before)
	}
	_, state := g.do("GET", "/v1/state", "")
	dir := filepath.Join(g.config, "projects", projectDir, state["claude_session_id"].(string), "subagents")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	line, _ := json.Marshal(says("s1", "from a subagent"))
	if err := os.WriteFile(filepath.Join(dir, "agent-a.jsonl"), append(line, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	ev.wait(t, "the subagent's event", textIs("from a subagent"))
	if n := g.idleMS(); n < before {
		t.Fatalf("idle_ms after a subagent's event = %v, before %v", n, before)
	}
}

// Whatever the agent does, the stop hooks run and the process ends within its grace period.
func TestClosingKeepsItsTime(t *testing.T) {
	const grace = 3 * time.Second // the shortest the operator allows, scaled by 10
	for name, c := range map[string]struct {
		steps, prompt string
		hooks         map[string]string
	}{
		"never answers": {steps: `{"on_term": "last words"}, {"sleep": 60}`},
		"hanging hook":  {steps: `{"sleep": 60}`, hooks: map[string]string{"stop-00-a": "sleep 60"}},
		// The clearing burst before the next paste is larger than the terminal buffers.
		"full terminal":   {steps: `{"deaf": true}, {"sleep": 60}`, prompt: strings.Repeat("\n.", 12000)},
		"ignores signals": {steps: `{"ignore_term": true}, {"spawn": true}, {"sleep": 60}`},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			g := newRig(t, `{"boot": {"min_seconds": 0.1}, "turns": [{"match": "^go", "steps": [`+c.steps+`]}]}`, func(cfg *Config) {
				hooks := map[string]string{"stop-01-last": ""}
				maps.Copy(hooks, c.hooks)
				writeHooks(t, cfg, hooks)
				cfg.StopMessage, cfg.StopGrace = stopMessage, grace
			})
			ev := g.events("")
			g.start("go" + c.prompt)
			ev.wait(t, "turn", typed("turn.started"))
			time.Sleep(time.Second) // claude took the prompt
			at := time.Now()
			g.cancel()
			code := g.exitCode()
			took := time.Since(at)
			if code != ExitInterrupted || took > grace {
				t.Errorf("exit code %d after %v", code, took)
			}
			if took < grace/2 {
				t.Errorf("no time was given to the agent: %v", took)
			}
			last := ev.wait(t, "hook", hookDone("stop", "last"))
			if last.Data["is_error"] == true {
				t.Errorf("stop hook = %v", last.Data)
			}
			ev.wait(t, "run.ended", typed("run.ended"))
			if all := ev.all(); all[len(all)-1].Type != "run.ended" {
				t.Errorf("last event = %s", all[len(all)-1].Type)
			}
			// A blocked write does not outlive claude.
			if name == "full terminal" && strings.Contains(logs.String(), "claude has not ended") {
				t.Error("stopping claude hung")
			}
			if name == "never answers" {
				words, failed := index(ev.all(), textIs("last words")), index(ev.all(), typed("turn.failed"))
				if words < 0 || failed < words {
					t.Errorf("what claude wrote while it ended: %d, turn failed: %d", words, failed)
				}
			}
		})
	}
}
