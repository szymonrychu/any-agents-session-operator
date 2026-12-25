package session

import (
	"sync"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

// EventMarkerRead stays inside the process: the transcript holds the text marked MessageID (a
// caller's ref, or a session message id), or the record of the slash command typed for that ref.
// A resume of this transcript knows the text.
const EventMarkerRead events.Type = "marker_read"

// Event is one thing that happened; only the fields of its Type are set. Text and tool payloads
// are redacted.
type Event struct {
	Type            events.Type
	TurnID          string
	Source          string // turn.started: SourceUser or SourceSelf
	MessageID       string
	ClaudeSessionID string
	Text            string
	Reason          string
	ToolID          string
	ToolName        string
	Input           any
	IsError         bool
	Model           string
	NewTurn         bool   // message.delivered: the message ran as a turn of its own (TurnID is that turn)
	AgentID         string // a subagent's event; empty for the main agent
	ParentToolUseID string
	ParentAgentID   string // subagent.started and subagent.finished, as AgentType, Description and Depth
	AgentType       string
	Description     string
	Depth           int
	DurationMS      *int64 // the end of a turn
	Truncated       bool
	Bytes           int64 // size of the whole text, when Truncated
	Usage           transcript.TokenUsage
	ContextWindow   int // agent.usage: of the agent's model, 0 while unknown
	PreTokens       int // session.compacted: the context before and after, 0 while unknown
	PostTokens      int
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
