package session

import (
	"fmt"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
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
