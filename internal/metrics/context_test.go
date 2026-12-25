package metrics

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func fold(s *RunState, all ...events.Event) []Sample {
	var out []Sample
	for _, e := range all {
		out = append(out, Fold(s, Run{Pool: "p", Agent: "a"}, nil, nil, e)...)
	}
	return out
}

func used(agent string, context, output int) events.Event {
	return events.Event{Type: events.AgentUsage, AgentID: agent, Model: "claude-a-1", Usage: &transcript.TokenUsage{
		InputTokens: 1, CacheReadTokens: context - 1, OutputTokens: output}}
}

func encoded(t *testing.T, v any) string {
	t.Helper()
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestContextOfEveryAgent(t *testing.T) {
	var s RunState
	main := used("", 100, 7)
	main.ContextWindow = 1000
	synth := used("", 500, 0)
	synth.Model = "<synthetic>"
	fold(&s, main, synth,
		events.Event{Type: events.SubagentStarted, AgentID: "x", AgentType: "Explore"},
		events.Event{Type: events.SubagentStarted, AgentID: "y", AgentType: "Explore", ParentAgentID: "x"},
		used("x", 40, 1), used("y", 50, 1), used("", 80, 1), used("x", 60, 1))
	want := `{"main":{"model":"claude-a-1","tokens":80,"firstTokens":100,"peakTokens":100,"windowTokens":1000,"compactions":0},` +
		`"subagents":[{"id":"x","type":"Explore","model":"claude-a-1","tokens":60,"firstTokens":40,"peakTokens":60,"compactions":0},` +
		`{"id":"y","type":"Explore","parentId":"x","model":"claude-a-1","tokens":50,"firstTokens":50,"peakTokens":50,"compactions":0}]}`
	if got := encoded(t, s.Context); got != want {
		t.Fatalf("context\n%s\nwant\n%s", got, want)
	}
}

func TestContextOfAHostilePodIsBounded(t *testing.T) {
	var s RunState
	for i := range 500 {
		id := strconv.Itoa(i) + strings.Repeat("\x00", 1000)
		e := used(id, 1<<62, 0)
		e.Usage.InputTokens, e.Model = 1<<62, strings.Repeat("m", 1000)
		fold(&s, events.Event{Type: events.SubagentStarted, AgentID: id, AgentType: strings.Repeat("\x00é", 1000)}, e)
	}
	out := encoded(t, s)
	if len(s.Context.Subagents) != maxSubagents+1 || len(s.Agents) != maxSubagents || strings.Contains(out, `\u0000`) || len(out) > 64<<10 {
		t.Fatalf("%d subagents, %d tracks, %d bytes", len(s.Context.Subagents), len(s.Agents), len(out))
	}
	if other := s.Context.Subagents[maxSubagents]; other.ID != Other || other.PeakTokens != maxTokens || other.Type != "" {
		t.Fatalf("other %+v", other)
	}
}

func result(tool, text string) events.Event {
	return events.Event{Type: events.AgentToolResult, Name: tool, Text: text}
}

func TestGrowthGoesToTheToolsBetweenTwoMessages(t *testing.T) {
	var s RunState
	// The results of a message come before its usage, and the next message holds them.
	fold(&s,
		result("Read", "x"), used("", 100, 10),
		result("Bash", "x"), result("Grep", "xxx"), used("", 210, 20), // 210-100-10 = 100 by Read
		used("", 630, 5),                      // 630-210-20 = 400, one to three by size
		result("Read", "x"), used("", 700, 1), // nothing owed
		used("", 50, 1)) // a drop
	want := `[{"tool":"Read","tokens":100,"calls":1},{"tool":"Bash","tokens":100,"calls":1},{"tool":"Grep","tokens":300,"calls":1}]`
	if got := encoded(t, s.Context.Main.Growth); got != want {
		t.Fatalf("growth %s", got)
	}
}

func TestCompactionIsCountedAndGrowsNothing(t *testing.T) {
	var s RunState
	fold(&s, result("Read", "x"), used("", 100, 1))
	got := fold(&s, events.Event{Type: events.SessionCompacted, PreTokens: 900, PostTokens: 30})
	if m := s.Context.Main; m.Compactions != 1 || m.PeakTokens != 900 || m.Tokens != 130 { // postTokens and the first context
		t.Fatalf("main %+v", m)
	}
	if len(got) != 1 || got[0].Name != Compactions || got[0].Labels[1] != "main" {
		t.Fatalf("samples %v", got)
	}
	fold(&s, used("", 200, 1))
	if s.Context.Main.Growth != nil {
		t.Fatalf("growth %v", s.Context.Main.Growth)
	}
}

func TestTheFirstTypeOfASubagentStays(t *testing.T) {
	var s RunState
	started := func(kind string) events.Event {
		return events.Event{Type: events.SubagentStarted, AgentID: "x", AgentType: kind}
	}
	fold(&s, started(""), used("x", 10, 1), started("Explore"), started("other-1"), started(""))
	if x := s.Context.Subagents[0]; x.Type != "Explore" {
		t.Fatalf("type %q", x.Type)
	}
}
