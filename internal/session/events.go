package session

import (
	"sync"

	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

// EventType tells what happened in a session.
type EventType string

// Event types.
const (
	// EventSessionStarted: claude is up and ready (ClaudeSessionID set).
	EventSessionStarted EventType = "session_started"
	// EventSessionChanged: claude switched conversations, for example after /clear
	// (ClaudeSessionID is the new one).
	EventSessionChanged EventType = "session_changed"
	// EventSessionDead: claude could not be (re)started or kept alive (Reason).
	EventSessionDead EventType = "session_dead"
	// EventTurnStarted: a turn took the slot (TurnID, Source; Text is the typed prompt).
	EventTurnStarted EventType = "turn_started"
	// EventTurnCompleted: the Stop hook ended the turn (Text is the redacted final text).
	EventTurnCompleted EventType = "turn_completed"
	// EventTurnFailed: the turn ended without a result (Reason: a fatal pattern, claude_exited,
	// turn_max_duration or session_stopped).
	EventTurnFailed EventType = "turn_failed"
	// EventTurnInterrupted: the turn was interrupted.
	EventTurnInterrupted EventType = "turn_interrupted"
	// EventMessageDelivered: a message typed into a running turn reached the transcript. When Claude
	// ran it as a turn of its own after the turn ended, NewTurn is set and TurnID is that new turn
	// (EventTurnStarted follows).
	EventMessageDelivered EventType = "message_delivered"
	// EventMessageDropped: a message was not delivered (Reason: not_delivered, claude_exited,
	// session_stopped).
	EventMessageDropped EventType = "message_dropped"
	// EventMessageQueued: a slash command was typed into a running turn. Claude runs it when it
	// sees fit and reports nothing that names it, so this is the last event of the message.
	EventMessageQueued EventType = "message_queued"
	// EventMarkerRead: the transcript holds the text marked MessageID (a caller's ref, or a
	// session message id), or the record of the slash command typed for that ref. A resume of
	// this transcript knows the text.
	EventMarkerRead EventType = "marker_read"
	// EventAssistantText, EventToolCall, EventToolResult and EventUsage come from the
	// transcript while a turn runs.
	EventAssistantText EventType = "assistant_text"
	EventToolCall      EventType = "tool_call"
	EventToolResult    EventType = "tool_result"
	EventUsage         EventType = "usage"
)

// Event is one thing that happened; only the fields of its Type are set. Text and tool payloads
// are redacted.
type Event struct {
	Type            EventType
	TurnID          string
	Source          string // turn_started: SourceUser or SourceSelf
	MessageID       string
	ClaudeSessionID string
	Text            string
	Reason          string
	ToolID          string
	ToolName        string
	Input           any
	IsError         bool
	Model           string
	NewTurn         bool // message_delivered: the message ran as a turn of its own (TurnID is that turn)
	Usage           transcript.TokenUsage
}

// Listener receives session events one at a time, in order, from a dedicated goroutine, so it
// may call back into the Session (Submit, Deliver, Interrupt, Stop).
type Listener interface {
	OnEvent(Event)
}

// ListenerFunc adapts a function to Listener.
type ListenerFunc func(Event)

// OnEvent implements Listener.
func (f ListenerFunc) OnEvent(e Event) { f(e) }

// dispatcher delivers events in order through an unbounded queue, so emitting never blocks.
type dispatcher struct {
	l      Listener
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []Event
	closed bool
	done   chan struct{}
}

func newDispatcher(l Listener) *dispatcher {
	d := &dispatcher{l: l, done: make(chan struct{})}
	d.cond = sync.NewCond(&d.mu)
	go d.run()
	return d
}

func (d *dispatcher) emit(e Event) {
	d.mu.Lock()
	if !d.closed {
		d.queue = append(d.queue, e)
		d.cond.Signal()
	}
	d.mu.Unlock()
}

// close delivers what is queued, then stops; it does not wait, so a listener may call Stop.
func (d *dispatcher) close() {
	d.mu.Lock()
	d.closed = true
	d.cond.Signal()
	d.mu.Unlock()
}

func (d *dispatcher) run() {
	defer close(d.done)
	for {
		d.mu.Lock()
		for len(d.queue) == 0 && !d.closed {
			d.cond.Wait()
		}
		if len(d.queue) == 0 {
			d.mu.Unlock()
			return
		}
		e := d.queue[0]
		d.queue = d.queue[1:]
		d.mu.Unlock()
		if d.l != nil {
			d.l.OnEvent(e)
		}
	}
}
