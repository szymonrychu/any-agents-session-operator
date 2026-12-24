package chat

import (
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/prompt"
)

func TestTheDefaultPrompt(t *testing.T) {
	data := map[string]any{
		"chat": "feature-x", "id": "id-1", "text": "review branch a\nagainst main", "toRoom": false,
		"from": map[string]any{"session": "planner", "pool": "planners", "agent": "planner"},
	}
	p, err := Compile(v1alpha1.AgentsChatSpec{})
	if err != nil {
		t.Fatal(err)
	}
	const want = "Message from the agent planner (planner) in the chat feature-x:\n" +
		"review branch a\nagainst main\n" +
		"To answer, call chat_send with chat \"feature-x\" and session \"planner\".\n" +
		"Without that call the other agent gets no answer."
	if start, err := prompt.Fill(p.Start, data); err != nil || start != want {
		t.Errorf("start %q, %v", start, err)
	}
	if followup, err := prompt.Fill(p.Followup, data); err != nil || followup != want {
		t.Errorf("followup %q, %v", followup, err)
	}

	p, err = Compile(v1alpha1.AgentsChatSpec{StartPrompt: "{{ .id }} {{ .from.pool }} {{ .toRoom }}"})
	if err != nil {
		t.Fatal(err)
	}
	if start, err := prompt.Fill(p.Start, data); err != nil || start != "id-1 planners false" {
		t.Errorf("own start %q, %v", start, err)
	}
	if followup, err := prompt.Fill(p.Followup, data); err != nil || followup != want {
		t.Errorf("followup beside an own start %q, %v", followup, err)
	}

	if _, err := Compile(v1alpha1.AgentsChatSpec{StartPrompt: "{{ .text"}); err == nil || !strings.HasPrefix(err.Error(), "startPrompt:") {
		t.Errorf("a template that does not parse: %v", err)
	}
}
