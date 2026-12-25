package session

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func (h *harness) feed(lines ...string) {
	for _, line := range lines {
		h.sess.onTranscript(transcript.ParseLine([]byte(line), h.cfg.Redactor))
	}
}

func reply(agent, id string, output int) string {
	return fmt.Sprintf(`{"type":"assistant","isSidechain":%v,"agentId":%q,"message":{"id":%q,"model":"m",`+
		`"content":[{"type":"text","text":"t"}],"usage":{"input_tokens":1,"output_tokens":%d}}}`, agent != "", agent, id, output)
}

func TestUsageCountsTheLastRecord(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	h.feed(reply("", "m1", 1), reply("a", "s1", 2), reply("", "m1", 7), reply("", "m1", 3))
	if n := h.events.count(events.AgentUsage); n != 0 {
		t.Fatalf("usage sent before its message ended: %d", n)
	}
	h.feed(reply("", "m2", 4), reply("", "m1", 99), reply("a", "s1", 5))
	h.sess.onTranscript([]transcript.Event{{Kind: transcript.SubagentFinished, Sidechain: true, AgentID: "a"}})
	h.sess.Stop()
	<-h.sess.Drained()
	got := map[string][]int{}
	for _, e := range h.events.snapshot() {
		if e.Type == events.AgentUsage {
			got[e.AgentID+"/"+e.MessageID] = append(got[e.AgentID+"/"+e.MessageID], e.Usage.OutputTokens)
		}
	}
	if want := "map[/m1:[7] /m2:[4] a/s1:[5]]"; fmt.Sprint(got) != want {
		t.Fatalf("usage = %v, want %s", got, want)
	}
}

func TestAgentUsageNamesTheWindowOfItsAgent(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	window := func(agent, kind string, size int) hooks.Payload {
		return hooks.Payload{AgentID: agent, AgentType: kind,
			ContextWindow: json.RawMessage(fmt.Sprintf(`{"context_window_size":%d}`, size))}
	}
	h.feed(reply("a", "s1", 1), reply("b", "t1", 1), reply("c", "u1", 1))
	check := context.Background()
	_ = h.sess.onToolDone(check, window("a", "Explore", 200))
	_ = h.sess.onSubagentStop(check, window("b", "Explore", 300))
	_ = h.sess.onSubagentStop(check, window("c", "", 400)) // an internal agent
	h.feed(reply("a", "s2", 1), reply("b", "t2", 1), reply("c", "u2", 1))
	h.wait("the last usage", func(e Event) bool { return e.Type == events.AgentUsage && e.AgentID == "c" })
	got := map[string]int{}
	for _, e := range h.events.snapshot() {
		if e.Type == events.AgentUsage {
			got[e.AgentID] = e.ContextWindow
		}
	}
	if want := "map[a:200 b:300 c:0]"; fmt.Sprint(got) != want {
		t.Fatalf("windows = %v, want %s", got, want)
	}
}

func TestCompactionSaysItsSizesAfterTheUsageBeforeIt(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	h.feed(reply("", "m1", 1),
		`{"type":"system","subtype":"compact_boundary","compactMetadata":{"trigger":"auto","preTokens":900,"postTokens":30}}`,
		`{"type":"user","isCompactSummary":true,"message":{"content":"summary"}}`)
	e := h.wait("compacted", ofType(events.SessionCompacted))
	if e.PreTokens != 900 || e.PostTokens != 30 {
		t.Fatalf("compacted = %+v", e)
	}
	if u, c := h.events.index(events.AgentUsage), h.events.index(events.SessionCompacted); u < 0 || u > c {
		t.Fatalf("order: %v", h.events.types())
	}
}

func TestSubagentsDoNotTouchTheTurn(t *testing.T) {
	h := newHarness(t, scenario("", `{"match": "slow", "steps": [{"sleep": 1}, {"text": "mine"}]}`))
	h.start()
	side := []string{
		`{"type":"user","isSidechain":true,"agentId":"a","message":{"content":"go\n\n<!-- aaso message: m9 -->\n\n<!-- aaso turn: turn-x -->"}}`,
		reply("a", "s1", 1),
		`{"type":"user","isSidechain":true,"agentId":"a","message":{"content":"[Request interrupted by user]"}}`,
	}
	h.feed(side...)
	h.wait("the subagent's prompt", func(e Event) bool {
		return e.Type == events.UserMessage && e.AgentID == "a" && e.Source == fromAgent && e.Text == "go"
	})
	if n := h.events.count(events.TurnStarted) + h.events.count(EventMarkerRead); n != 0 || h.sess.State() != StateReady {
		t.Fatalf("a subagent started or confirmed something: %v", h.events.types())
	}
	id := h.submit("slow one")
	h.feed(side...)
	done := h.wait("completed", ofType(events.TurnCompleted))
	if done.TurnID != id || done.Text != "mine" || done.DurationMS == nil || h.events.count(events.TurnInterrupted) != 0 {
		t.Fatalf("completed = %+v, %v", done, h.events.types())
	}
}

func TestAMarkerPastTheCutOfARecordIsRead(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	long := strings.Repeat("a", 800<<10)
	h.feed(`{"type":"user","message":{"content":"` + long + `<!-- aaso message: msg-past -->"}}`)
	h.wait("the marker", func(e Event) bool { return e.Type == EventMarkerRead && e.MessageID == "msg-past" })
	h.wait("its source", func(e Event) bool { return e.Type == events.UserMessage && e.Source == fromUser })
}
