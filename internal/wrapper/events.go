package wrapper

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const (
	ringEvents = 16384
	ringBytes  = 64 << 20

	// maxEventData keeps one event below the line limit of wrapperclient.
	maxEventData = 768 << 10

	timeFormat = "2006-01-02T15:04:05.000Z"
)

func wireEvent(e session.Event) events.Event {
	out := events.Event{
		Type: e.Type, TurnID: e.TurnID, Source: e.Source, MessageID: e.MessageID,
		ClaudeSessionID: e.ClaudeSessionID, Text: e.Text, Reason: e.Reason, ToolUseID: e.ToolID,
		Name: e.ToolName, Input: e.Input, IsError: e.IsError, Model: e.Model, NewTurn: e.NewTurn,
		AgentID: e.AgentID, ParentToolUseID: e.ParentToolUseID, ParentAgentID: e.ParentAgentID,
		AgentType: e.AgentType, Description: e.Description, Depth: e.Depth, DurationMS: e.DurationMS,
		Truncated: e.Truncated, Bytes: e.Bytes, ContextWindow: e.ContextWindow, PreTokens: e.PreTokens, PostTokens: e.PostTokens,
	}
	if e.Type == events.AgentUsage {
		out.Usage = &e.Usage
	}
	return out
}

type item struct {
	id   uint64
	kind events.Type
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
	end      uint64        // seq of the run.ended event: nothing follows it
	changed  chan struct{} // closed and replaced on every change
	closed   bool
}

func newBroker(max, maxBytes int) *broker {
	return &broker{max: max, maxBytes: maxBytes, changed: make(chan struct{})}
}

func (b *broker) publish(e events.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.end > 0 {
		return
	}
	e.Seq, e.Time = b.last+1, time.Now().UTC().Format(timeFormat)
	data, err := encodeBounded(e)
	if err != nil {
		slog.Error("event not encodable", "type", e.Type, "err", err)
		return
	}
	b.last++
	if e.Type == events.RunEnded {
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

// encodeBounded encodes e below maxEventData. One that is too large keeps the start of its
// input, as a string of JSON, or else of its text.
func encodeBounded(e events.Event) ([]byte, error) {
	data, err := encode(e)
	if err != nil || len(data) <= maxEventData {
		return data, err
	}
	e.Truncated = true
	var input string
	if e.Input != nil {
		raw, err := encode(e.Input)
		if err != nil {
			return nil, err
		}
		input = string(raw)
		e.Input = input
		e.Bytes = max(e.Bytes, int64(len(input)))
	} else {
		e.Bytes = max(e.Bytes, int64(len(e.Text)))
	}
	fits := func() bool {
		data, err = encode(e)
		return err != nil || len(data) <= maxEventData
	}
	// longest sets the longest start of text that fits, found by the encoded size: an escape
	// takes up to six bytes.
	longest := func(text string, set func(string)) {
		n := sort.Search(min(len(text), maxEventData), func(n int) bool {
			set(strings.ToValidUTF8(text[:n+1], ""))
			return !fits()
		})
		set(strings.ToValidUTF8(text[:n], ""))
	}
	if input != "" {
		longest(input, func(v string) { e.Input = v })
	}
	if !fits() {
		longest(e.Text, func(v string) { e.Text = v })
	}
	if !fits() {
		longest(e.Reason, func(v string) { e.Reason = v })
	}
	fits()
	return data, err
}

// encode is json.Marshal without HTML escaping, which would make code several times longer.
func encode(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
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
