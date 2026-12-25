// Package history reads the archived events of one run in pages, in full or in a short form.
package history

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// View says how much of an event is returned.
type View string

const (
	Short View = "short"
	Full  View = "full"
)

const (
	textBytes = 4096 // of a message in the short form
	chars     = 200  // of every other string in the short form
)

// Log is the part of the archive that is read.
type Log interface {
	RunEvents(ctx context.Context, k archive.SessionKey, run int, after int64) iter.Seq2[archive.Event, error]
}

// Query names a page.
type Query struct {
	View  View
	Types []string // empty: all
	After int64    // the last seq seen, -1 from the start
	// PageBytes ends a page, ReadBytes ends it after so many bytes of events were read.
	PageBytes, ReadBytes int
	// EventBytes: a larger event is replaced by its id, type and size; 0: none.
	EventBytes int
}

// Page is a part of the events of a run; Next is the After of the following one.
type Page struct {
	Events []json.RawMessage `json:"events"` // never null
	Next   *int64            `json:"next,omitempty"`
	// Context is how full the agents of the run were, on its first page.
	Context *metrics.Context `json:"context,omitempty"`
}

// Read returns one page of the events of a run.
func Read(ctx context.Context, l Log, k archive.SessionKey, run int, q Query) (Page, error) {
	page := Page{Events: []json.RawMessage{}}
	size, read, seen := 0, 0, q.After
	for e, err := range l.RunEvents(ctx, k, run, q.After) {
		if err != nil {
			return Page{}, err
		}
		read += len(e.Data)
		out, err := render(run, e, q.View, q.Types)
		if err == nil && q.EventBytes > 0 {
			// With a limit on the event, count it as JSON sends it: each byte that is no UTF-8
			// would become three.
			if !utf8.Valid(out) {
				out = bytes.ToValidUTF8(out, []byte("\uFFFD"))
			}
			if len(out) > q.EventBytes {
				out, err = name(run, e, len(out))
			}
		}
		if err != nil {
			return Page{}, err
		}
		if out != nil {
			if len(page.Events) > 0 && size+len(out) > q.PageBytes {
				page.Next = &seen
				break
			}
			page.Events = append(page.Events, out)
			size += len(out) + 1 // and the comma that follows
		}
		seen = e.Seq
		// Nothing follows the run-complete event, and JavaScript cannot hold its seq.
		if read >= q.ReadBytes && seen != archive.RunCompleteSeq {
			page.Next = &seen
			break
		}
	}
	return page, nil
}

// name stands for an event that is too large to send: its id, type and size.
func name(run int, e archive.Event, size int) (json.RawMessage, error) {
	var in struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(e.Data, &in)
	// The type comes from a pod and may be as large as the event.
	kind, _ := Preview(in.Type, chars)
	return Encode(&short{ID: fmt.Sprintf("%d.%d", run, e.Seq), Type: events.Type(kind), Bytes: int64(size), Cut: true})
}

// Event returns one event in full, or archive.ErrNotFound.
func Event(ctx context.Context, l Log, k archive.SessionKey, run int, seq int64) (json.RawMessage, error) {
	if seq >= 0 {
		for e, err := range l.RunEvents(ctx, k, run, seq-1) {
			if err != nil {
				return nil, err
			}
			if e.Seq != seq {
				break
			}
			out, err := render(run, e, Full, nil)
			if err != nil || out != nil {
				return out, err
			}
			break
		}
	}
	return nil, archive.ErrNotFound
}

// Preview is the first n characters of text and whether that is less than all of it.
func Preview(text string, n int) (string, bool) {
	for i := range text {
		if n == 0 {
			return text[:i], true
		}
		n--
	}
	return text, false
}

// render is the event as the view sends it, nil when it is left out. The data comes from a pod.
func render(run int, e archive.Event, view View, types []string) (json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(e.Data, &fields) != nil || fields == nil {
		return nil, nil
	}
	var kind string
	_ = json.Unmarshal(fields["type"], &kind)
	if len(types) > 0 && !slices.Contains(types, kind) {
		return nil, nil
	}
	id := fmt.Sprintf("%d.%d", run, e.Seq)
	if view == Full {
		fields["id"] = json.RawMessage(strconv.Quote(id))
		fields["run"] = json.RawMessage(strconv.Itoa(run))
		return Encode(fields)
	}
	out := shorten(events.Type(kind), e.Data)
	if out == nil {
		return nil, nil
	}
	out.ID = id
	return Encode(out)
}

type short struct {
	ID              string      `json:"id"`
	Type            events.Type `json:"type"`
	Time            string      `json:"time,omitempty"`
	TurnID          string      `json:"turn_id,omitempty"`
	AgentID         string      `json:"agent_id,omitempty"`
	Source          string      `json:"source,omitempty"`
	ToolUseID       string      `json:"tool_use_id,omitempty"`
	Name            string      `json:"name,omitempty"`
	ParentToolUseID string      `json:"parent_tool_use_id,omitempty"`
	ParentAgentID   string      `json:"parent_agent_id,omitempty"`
	AgentType       string      `json:"agent_type,omitempty"`
	Description     string      `json:"description,omitempty"`
	Reason          string      `json:"reason,omitempty"`
	DurationMS      *int64      `json:"duration_ms,omitempty"`
	IsError         bool        `json:"is_error,omitempty"`
	Input           string      `json:"input,omitempty"`
	Text            string      `json:"text,omitempty"`
	Bytes           int64       `json:"bytes,omitempty"`
	Cut             bool        `json:"cut,omitempty"`
	Truncated       bool        `json:"truncated,omitempty"`
}

// shorten is the short form of an event, nil for a type it leaves out.
func shorten(kind events.Type, data []byte) *short {
	var in struct {
		events.Event
		Input json.RawMessage `json:"input"`
	}
	// A field of the wrong kind stays empty, the others are still read.
	_ = json.Unmarshal(data, &in)
	out := &short{Type: kind, Truncated: in.Truncated}
	str := func(s string) string {
		s, cut := Preview(s, chars)
		out.Cut = out.Cut || cut
		return s
	}
	// size sets bytes to the full size of what was cut: the wrapper knows it when it cut before.
	size := func(full string) {
		if out.Bytes = in.Bytes; out.Bytes == 0 {
			out.Bytes = int64(len(full))
		}
	}
	message := func() {
		out.Source, out.Text = str(in.Source), in.Text
		if len(in.Text) > textBytes {
			n := textBytes
			for n > 0 && !utf8.RuneStart(in.Text[n]) {
				n--
			}
			out.Text, out.Cut = in.Text[:n], true
			size(in.Text)
		}
	}
	switch kind {
	case events.UserMessage, events.AgentMessage, events.SessionCompacted, events.SessionCloseRequested:
		message()
	case events.TurnStarted:
		// Only a slash command has a text.
		if in.Text == "" {
			return nil
		}
		message()
	case events.AgentToolUse:
		out.ToolUseID, out.Name = str(in.ToolUseID), str(in.Name)
		full := string(in.Input)
		var cut bool
		if out.Input, cut = Preview(full, chars); cut {
			out.Cut = true
			size(full)
		}
	case events.AgentToolResult:
		out.ToolUseID, out.Name, out.IsError = str(in.ToolUseID), str(in.Name), in.IsError
		out.Text = str(in.Text)
		size(in.Text)
	case events.TurnCompleted, events.TurnFailed, events.TurnInterrupted:
		out.Reason, out.DurationMS = str(in.Reason), in.DurationMS
	case events.SubagentFinished:
		out.ParentToolUseID, out.ParentAgentID = str(in.ParentToolUseID), str(in.ParentAgentID)
		out.AgentType, out.Description, out.Reason = str(in.AgentType), str(in.Description), str(in.Reason)
	default:
		return nil
	}
	out.Time, out.TurnID, out.AgentID = str(in.Time), str(in.TurnID), str(in.AgentID)
	return out
}

// Encode is json.Marshal without HTML escaping.
func Encode(v any) (json.RawMessage, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("history: encode: %w", err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}
