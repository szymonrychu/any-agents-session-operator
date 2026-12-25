package session

import (
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

// The bounds below hold against an agent that writes the transcript files itself.
const (
	maxCalls   = 4096 // open tool calls whose name is kept
	maxSentIDs = 64   // messages per agent whose usage is not sent again
	maxAgents  = 2048
	maxID      = 128

	stopID = events.StopMessageID
)

// Who a user.message is from.
const (
	fromUser   = "user"
	fromStop   = "stop"
	fromAgent  = "agent"
	fromSystem = "system"
)

var (
	markerComment = regexp.MustCompile(`\s*<!--\s*aaso\s+(turn|message):\s*\S+?\s*-->`)
	// uuidLike keeps a reported conversation id from naming a path.
	uuidLike = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
)

type messageUsage struct {
	id, model, turnID, parent string
	usage                     transcript.TokenUsage
}

// agentUsage is the usage of one agent's messages: claude writes one record per content block.
type agentUsage struct {
	pending *messageUsage
	sent    []string
}

// wholeOutput puts the output a tool_result only names in place of the record's preview of it.
func (s *Session) wholeOutput(ev *transcript.Event) {
	if ev.OutputPath == "" {
		return
	}
	s.mu.Lock()
	ids := slices.Clone(s.conversations)
	s.mu.Unlock()
	for _, id := range ids {
		dir := s.conversationDir(id)
		if filepath.Dir(ev.OutputPath) != filepath.Join(dir, "tool-results") {
			continue
		}
		if text, size, err := transcript.ReadOutput(dir, ev.OutputPath, s.cfg.Redactor); err == nil {
			ev.Text, ev.Truncated, ev.Bytes = text, size > redact.MaxText, 0
			if ev.Truncated {
				ev.Bytes = size
			}
			return
		}
		break
	}
	ev.Truncated = true
}

// logLocked emits the events of one record.
func (s *Session) logLocked(ev transcript.Event) {
	e := Event{
		AgentID: ev.AgentID, ParentToolUseID: ev.ParentToolUseID,
		Text: ev.Text, Truncated: ev.Truncated, Bytes: ev.Bytes,
	}
	if !ev.Sidechain {
		e.AgentID = ""
		if s.cur != nil {
			e.TurnID = s.cur.id
		}
	}
	agent := e.AgentID
	if ev.MessageID != "" {
		s.closeUsageLocked(agent, ev.MessageID)
	}
	switch ev.Kind {
	case transcript.UserPrompt:
		e.Type, e.Source = events.UserMessage, s.sourceLocked(ev)
		e.Text = strings.TrimSpace(markerComment.ReplaceAllString(ev.Text, ""))
	case transcript.Interrupted:
		e.Type, e.Source = events.UserMessage, fromSystem
	case transcript.AssistantText:
		e.Type, e.Model = events.AgentMessage, ev.Model
	case transcript.Thinking:
		if ev.Text == "" {
			return
		}
		e.Type = events.AgentThinking
	case transcript.ToolUse:
		e.Type, e.ToolID, e.ToolName, e.Input = events.AgentToolUse, ev.ToolID, ev.ToolName, ev.Input
		s.callLocked(agent, ev.ToolID, ev.ToolName)
	case transcript.ToolResult:
		e.Type, e.ToolID, e.IsError = events.AgentToolResult, ev.ToolID, ev.IsError
		key := [2]string{agent, short(ev.ToolID)}
		e.ToolName = s.calls[key]
		delete(s.calls, key)
	case transcript.UsageEvent:
		s.countLocked(agent, e.TurnID, e.ParentToolUseID, ev)
		if n := ev.Usage.Context(); !ev.Sidechain && n > 0 {
			s.context = n
		}
		return
	case transcript.CompactBoundary:
		if len(s.boundaries) < maxAgents {
			s.boundaries[short(agent)] = [2]int{ev.PreTokens, ev.PostTokens}
		}
		return
	case transcript.Compacted:
		e.Type = events.SessionCompacted
		// The last message is older than the compaction: its usage comes before it.
		s.closeUsageLocked(agent, "")
		sizes := s.boundaries[short(agent)]
		e.PreTokens, e.PostTokens = sizes[0], sizes[1]
		delete(s.boundaries, short(agent))
		if !ev.Sidechain {
			s.context = 0
			s.compactions++
		}
	case transcript.SubagentStarted, transcript.SubagentFinished:
		e.Type = events.SubagentStarted
		if ev.Kind == transcript.SubagentFinished {
			s.closeUsageLocked(agent, "")
			e.Type = events.SubagentFinished
		}
		if m := ev.Agent; m != nil {
			e.ParentAgentID, e.AgentType, e.Description, e.Depth, e.Model = m.ParentAgentID, m.AgentType, m.Description, m.SpawnDepth, m.Model
		}
	default:
		return
	}
	s.emit(e)
}

func (s *Session) sourceLocked(ev transcript.Event) string {
	notification := strings.HasPrefix(strings.TrimSpace(ev.Text), "<task-notification>")
	switch {
	case ev.Meta || notification:
		return fromSystem
	case ev.Sidechain:
		return fromAgent
	}
	ids := ev.MarkerIDs
	switch {
	case slices.ContainsFunc(ids, nudge):
		return SourceNudge
	case slices.ContainsFunc(ids, func(id string) bool { return strings.HasPrefix(id, stopID) }):
		return fromStop
	case slices.ContainsFunc(ids, func(id string) bool { return strings.HasPrefix(id, events.SelfMessageID) }) || s.selfRecordLocked(ev.Text):
		return SourceSelf
	case len(ids) > 0 || strings.HasPrefix(ev.Text, "<command-") || strings.HasPrefix(ev.Text, "<bash-input>"):
		return fromUser
	}
	return fromSystem
}

func short(id string) string { return id[:min(len(id), maxID)] }

func (s *Session) callLocked(agent, id, name string) {
	key := [2]string{agent, short(id)}
	if _, open := s.calls[key]; !open {
		s.callOrder = append(s.callOrder, key)
	}
	s.calls[key] = short(name)
	for len(s.callOrder) > maxCalls {
		delete(s.calls, s.callOrder[0])
		s.callOrder = s.callOrder[1:]
	}
}

// windowLocked keeps the window a hook names for its agent.
func (s *Session) windowLocked(p hooks.Payload) {
	if n := p.WindowSize(); n > 0 && (len(s.windows) < maxAgents || s.windows[p.AgentID] > 0) {
		s.windows[short(p.AgentID)] = n
	}
}

// countLocked keeps the highest counts of a message until another one follows.
func (s *Session) countLocked(agent, turnID, parent string, ev transcript.Event) {
	if len(s.usage) >= maxAgents && s.usage[agent] == nil {
		s.closeAllUsageLocked()
		clear(s.usage)
	}
	a := s.usage[agent]
	if a == nil {
		a = &agentUsage{}
		s.usage[agent] = a
	}
	id := short(ev.MessageID)
	if slices.Contains(a.sent, id) {
		return
	}
	p := a.pending
	if p == nil {
		p = &messageUsage{id: id, model: ev.Model, turnID: turnID, parent: parent}
		a.pending = p
	}
	u := &p.usage
	u.InputTokens = max(u.InputTokens, ev.Usage.InputTokens)
	u.OutputTokens = max(u.OutputTokens, ev.Usage.OutputTokens)
	u.CacheReadTokens = max(u.CacheReadTokens, ev.Usage.CacheReadTokens)
	u.CacheCreationTokens = max(u.CacheCreationTokens, ev.Usage.CacheCreationTokens)
}

// closeUsageLocked sends the usage of the agent's message, unless it is the message next.
func (s *Session) closeUsageLocked(agent, next string) {
	a := s.usage[agent]
	if a == nil || a.pending == nil || a.pending.id == short(next) {
		return
	}
	p := a.pending
	a.pending = nil
	a.sent = append(a.sent, p.id)
	a.sent = a.sent[max(0, len(a.sent)-maxSentIDs):]
	s.emit(Event{Type: events.AgentUsage, AgentID: agent, ParentToolUseID: p.parent, TurnID: p.turnID,
		MessageID: p.id, Model: p.model, Usage: p.usage, ContextWindow: s.windows[short(agent)]})
}

func (s *Session) closeAllUsageLocked() {
	for _, agent := range slices.Sorted(maps.Keys(s.usage)) {
		s.closeUsageLocked(agent, "")
	}
}
