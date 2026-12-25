package wrapper

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

var thresholds = wrapperclient.SelfCompaction{MinTokens: 200_000, IdleAfter: 15 * time.Minute,
	UrgentIdleAfter: 45 * time.Minute, MaxTokens: 400_000, RepeatTokens: 50_000}

func idleFor(tokens, minutes int, sent fired) (string, fired) {
	return decide(thresholds, tokens, time.Duration(minutes)*time.Minute, true, sent)
}

func TestEachNudgeHasItsOwnThresholds(t *testing.T) {
	for _, c := range []struct {
		tokens, minutes int
		busy            bool
		want            string
	}{
		{200_000, 60, false, ""},
		{200_001, 14, false, ""},
		{200_001, 15, false, "idle"},
		{200_001, 45, false, "urgent_idle"},
		{400_001, 0, false, "size"},
		{400_001, 60, true, "size"},
		{300_000, 60, true, ""},
	} {
		got, _ := decide(thresholds, c.tokens, time.Duration(c.minutes)*time.Minute, !c.busy, nil)
		if got != c.want {
			t.Errorf("%d tokens, %d min, busy %v: %q, want %q", c.tokens, c.minutes, c.busy, got, c.want)
		}
	}
}

func TestANudgeComesAgainOnlyWithMoreContext(t *testing.T) {
	_, sent := idleFor(250_000, 15, nil)
	if got, _ := idleFor(299_999, 20, sent); got != "" {
		t.Errorf("again at 299999: %q", got)
	}
	if got, _ := idleFor(300_000, 20, sent); got != "idle" {
		t.Errorf("not again at 300000: %q", got)
	}
	if _, after := idleFor(200_000, 20, sent); len(after) != 0 {
		t.Errorf("not reset at 200000: %v", after)
	}
}

func TestOneNudgeSpendsTheOthersDue(t *testing.T) {
	got, sent := idleFor(450_000, 45, nil)
	if want := (fired{"idle": 450_000, "size": 450_000, "urgent_idle": 450_000}); got != "urgent_idle" || !maps.Equal(sent, want) {
		t.Errorf("%q %v", got, sent)
	}
	got, sent = idleFor(450_000, 15, nil)
	if want := (fired{"idle": 450_000, "size": 450_000}); got != "size" || !maps.Equal(sent, want) {
		t.Errorf("%q %v", got, sent)
	}
}

func withNudges(idle time.Duration, maxTokens int) func(*Config) {
	return func(c *Config) {
		c.NudgeEvery = 50 * time.Millisecond
		c.SelfCompaction = &wrapperclient.SelfCompaction{MinTokens: 1000, IdleAfter: idle,
			UrgentIdleAfter: time.Hour, MaxTokens: maxTokens, RepeatTokens: 1_000_000}
	}
}

// selfCommand is off in these: the nudged /compact goes through all the same.
func TestAnIdleSessionIsNudgedAndCompacts(t *testing.T) {
	g := newRig(t, scripted(t,
		turnOf("^go", map[string]any{"context": 5000}, map[string]any{"text": "worked"}),
		turnOf("^Context", call("self_command", map[string]any{"command": "/compact keep 7"}), map[string]any{"text": "will do"})),
		withNudges(time.Second, 1_000_000))
	ev := g.events("")
	g.start("go")
	worked := ev.wait(t, "worked", textIs("worked"))
	ev.wait(t, "the work over", completes(worked.Data["turn_id"]))
	rested := time.Now()
	nudged := ev.wait(t, "nudged", typed("session.nudged"))
	if nudged.Data["reason"] != "idle" || nudged.Data["context_tokens"] != float64(5005) {
		t.Errorf("session.nudged = %v", nudged.Data)
	}
	ev.wait(t, "the nudge in the history", func(e sse) bool {
		text, _ := e.Data["text"].(string)
		return e.Type == "user.message" && e.Data["source"] == "nudge" &&
			strings.HasPrefix(text, `Context 5k, idle 0m: please self-compact now: self_command "/compact <what to keep>".`)
	})
	ev.wait(t, "compacted", typed("session.compacted"))
	time.Sleep(time.Second)
	_, out := g.do("GET", "/v1/state", "")
	if idle, _ := out["idle_ms"].(float64); idle < float64(time.Since(rested).Milliseconds()-200) {
		t.Errorf("idle_ms = %v, %v after the work", idle, time.Since(rested))
	}
	if turns := g.turns(); len(turns) != 2 {
		t.Errorf("turns = %q", turns)
	}
	if n := ev.count("session.nudged"); n != 1 {
		t.Errorf("%d nudges", n)
	}
}

func TestARunningTurnIsNudgedAndGoesOn(t *testing.T) {
	g := newRig(t, scripted(t, turnOf("^go",
		map[string]any{"context": 5000}, map[string]any{"tool": "Bash", "result": "ok"}, map[string]any{"await_input": true},
		call("self_command", map[string]any{"command": "/compact keep 7"}), map[string]any{"text": "noted"})),
		withNudges(time.Hour, 2000))
	ev := g.events("")
	g.start("go")
	if e := ev.wait(t, "nudged", typed("session.nudged")); e.Data["reason"] != "size" {
		t.Errorf("session.nudged = %v", e.Data)
	}
	ev.wait(t, "going on", textIs("echo: The command ran. Go on with your task."))
}

// With selfCommand off, compaction allows /compact with a text and nothing else.
func TestCompactionAllowsNoOtherCommand(t *testing.T) {
	g := newRig(t, scripted(t, turnOf("^go",
		call("self_command", map[string]any{"command": "/reload-skills"}),
		call("self_command", map[string]any{"command": "/compact"}),
		call("self_close", map[string]any{"explanation": "done"}),
		map[string]any{"text": "tried"})),
		withNudges(time.Hour, 1_000_000))
	ev := g.events("")
	g.start("go")
	tried := ev.wait(t, "tried", textIs("tried"))
	ev.wait(t, "completed", completes(tried.Data["turn_id"]))
	var refused []string
	for _, e := range ev.all() {
		if e.Type == "agent.tool_result" && e.Data["is_error"] == true {
			text, _ := e.Data["text"].(string)
			refused = append(refused, text)
		}
	}
	if len(refused) != 3 || !strings.Contains(refused[0], "allowed: /compact <text>") {
		t.Errorf("refused = %q", refused)
	}
	time.Sleep(500 * time.Millisecond)
	if turns := g.turns(); len(turns) != 1 {
		t.Errorf("turns = %q", turns)
	}
}

// Claude reads a nudge typed during its last answer only after that turn, as one of its own:
// nothing is typed after its compaction either.
func TestANudgeReadAfterTheTurnIsFollowedByNothing(t *testing.T) {
	g := newRig(t, scripted(t,
		turnOf("^go", map[string]any{"context": 5000}, map[string]any{"text": "working"}, map[string]any{"sleep": 2},
			map[string]any{"text": "worked"}),
		turnOf("^Context", call("self_command", map[string]any{"command": "/compact keep 7"}), map[string]any{"text": "will do"})),
		withNudges(time.Hour, 2000))
	ev := g.events("")
	g.start("go")
	ev.wait(t, "compacted", typed("session.compacted"))
	time.Sleep(time.Second)
	if turns := g.turns(); len(turns) != 2 {
		t.Errorf("turns = %q", turns)
	}
}
