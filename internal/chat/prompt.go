// Package chat is the rooms of the AgentsChat objects.
package chat

import (
	"cmp"
	"fmt"
	"text/template"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/prompt"
)

// DefaultPrompt is what an empty prompt of a room means. It names the call that answers: without
// that, agents do not answer.
const DefaultPrompt = `Message from the agent {{ .from.session }} ({{ .from.agent }}) in the chat {{ .chat }}:
{{ .text }}
To answer, call chat_send with chat "{{ .chat }}" and session "{{ .from.session }}".
Without that call the other agent gets no answer.`

// Prompts are the compiled templates of one AgentsChat.
type Prompts struct{ Start, Followup *template.Template }

// Compile returns an error that names the field, for the status of the AgentsChat.
func Compile(s v1alpha1.AgentsChatSpec) (*Prompts, error) {
	start, err := prompt.Compile("startPrompt", cmp.Or(s.StartPrompt, DefaultPrompt))
	if err != nil {
		return nil, fmt.Errorf("startPrompt: %w", err)
	}
	followup, err := prompt.Compile("followupPrompt", cmp.Or(s.FollowupPrompt, DefaultPrompt))
	if err != nil {
		return nil, fmt.Errorf("followupPrompt: %w", err)
	}
	return &Prompts{Start: start, Followup: followup}, nil
}
