package wrapper

import (
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

const (
	ringEvents = 4096
	ringBytes  = 16 << 20

	eventBootFailed = "boot_failed"
	eventExiting    = "exiting"
	eventScript     = "script_finished"
	eventReady      = "session_ready"
	eventExited     = "exited" // the last one, with the reason and the exit code
	eventConfirmed  = "message_confirmed"
	eventTrimmed    = "transcript_trimmed"

	// maxEventData keeps one event below the line limit of wrapperclient.
	maxEventData = 768 << 10
	cutText      = 32 << 10

	timeFormat = "2006-01-02T15:04:05.000Z"
)

// Event is the data of one server-sent event; only the fields of its Type are set.
type Event struct {
	Seq             uint64                 `json:"seq"`  // the SSE id
	Time            string                 `json:"time"` // UTC, set on publish
	Type            string                 `json:"type"`
	Script          string                 `json:"script,omitempty"` // script_finished: the hook's phase
	Hook            string                 `json:"hook,omitempty"`
	DurationMS      *int64                 `json:"duration_ms,omitempty"`
	TurnID          string                 `json:"turn_id,omitempty"`
	Source          string                 `json:"source,omitempty"`
	MessageID       string                 `json:"message_id,omitempty"`
	ClaudeSessionID string                 `json:"claude_session_id,omitempty"`
	Text            string                 `json:"text,omitempty"`
	Reason          string                 `json:"reason,omitempty"`
	ToolID          string                 `json:"tool_id,omitempty"`
	ToolName        string                 `json:"tool_name,omitempty"`
	Input           any                    `json:"input,omitempty"`
	IsError         bool                   `json:"is_error,omitempty"`
	Model           string                 `json:"model,omitempty"`
	NewTurn         bool                   `json:"new_turn,omitempty"`
	Usage           *transcript.TokenUsage `json:"usage,omitempty"`
	ExitCode        *int                   `json:"exit_code,omitempty"`
	Bytes           int64                  `json:"bytes,omitempty"`     // transcript_trimmed: how many were cut
	Truncated       bool                   `json:"truncated,omitempty"` // too large: parts are left out
}

func wireEvent(e session.Event) Event {
	out := Event{
		Type: string(e.Type), TurnID: e.TurnID, Source: e.Source, MessageID: e.MessageID,
		ClaudeSessionID: e.ClaudeSessionID, Text: e.Text, Reason: e.Reason, ToolID: e.ToolID,
		ToolName: e.ToolName, Input: e.Input, IsError: e.IsError, Model: e.Model, NewTurn: e.NewTurn,
	}
	if e.Type == session.EventUsage {
		out.Usage = &e.Usage
	}
	return out
}

type item struct {
	id   uint64
	kind string
	data []byte
}

// broker keeps the last events. Readers follow it at their own pace, so publishing never blocks.
type broker struct {
	mu       sync.Mutex
	items    []item
	size     int
	max      int
	maxBytes int
	last     uint64
	end      uint64        // seq of the exited event: nothing follows it
	changed  chan struct{} // closed and replaced on every change
	closed   bool
}

func newBroker(max, maxBytes int) *broker {
	return &broker{max: max, maxBytes: maxBytes, changed: make(chan struct{})}
}

func (b *broker) publish(e Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.end > 0 {
		return
	}
	e.Seq, e.Time = b.last+1, time.Now().UTC().Format(timeFormat)
	data, err := json.Marshal(e)
	if err == nil && len(data) > maxEventData {
		e.Text, e.Reason, e.Input, e.Truncated = cut(e.Text), cut(e.Reason), nil, true
		data, err = json.Marshal(e)
	}
	if err != nil {
		slog.Error("event not encodable", "type", e.Type, "err", err)
		return
	}
	b.last++
	if e.Type == eventExited {
		b.end = b.last
	}
	b.items = append(b.items, item{id: b.last, kind: e.Type, data: data})
	b.size += len(data)
	for len(b.items) > 1 && (len(b.items) > b.max || b.size > b.maxBytes) {
		b.size -= len(b.items[0].data)
		b.items = b.items[1:]
	}
	b.wake()
}

func cut(text string) string {
	if len(text) <= cutText {
		return text
	}
	return strings.ToValidUTF8(text[:cutText], "")
}

func (b *broker) wake() {
	close(b.changed)
	b.changed = make(chan struct{})
}

func (b *broker) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		b.wake()
	}
}

// endSeq is the seq of the last event, 0 before it.
func (b *broker) endSeq() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.end
}

func (b *broker) lastSeq() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.last
}

// after returns the events that follow id. gap means some are lost (or id is not one of ours):
// all that is kept is returned.
func (b *broker) after(id uint64) (items []item, gap bool, changed <-chan struct{}, closed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	oldest := b.last - uint64(len(b.items)) + 1
	start := 0
	if id > b.last || id+1 < oldest {
		gap = true
	} else {
		start = int(id + 1 - oldest)
	}
	return append([]item(nil), b.items[start:]...), gap, b.changed, b.closed
}
