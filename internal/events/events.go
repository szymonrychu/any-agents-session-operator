// Package events holds the names and the shape of the events of a run, shared by the wrapper,
// the operator and the API.
package events

import "github.com/szymonrychu/any-agents-session-operator/internal/transcript"

// Type tells what an event is.
type Type string

// Event types.
const (
	// RunReady: claude is up for the first time in this run.
	RunReady Type = "run.ready"
	// RunBootFailed: claude never became ready (Reason).
	RunBootFailed Type = "run.boot_failed"
	// RunClosing: the run takes nothing more (Reason).
	RunClosing Type = "run.closing"
	// RunEnded: the last event of a run (Reason, ExitCode).
	RunEnded Type = "run.ended"
	// RunContinued: the operator continues a run that was cut.
	RunContinued Type = "run.continued"
	// RunComplete: the archive of a run holds all of it.
	RunComplete Type = "run.complete"

	// SessionStarted: claude is up and ready (ClaudeSessionID set).
	SessionStarted Type = "session.started"
	// SessionChanged: claude switched conversations, for example after /clear
	// (ClaudeSessionID is the new one).
	SessionChanged Type = "session.changed"
	// SessionDead: claude could not be (re)started or kept alive (Reason).
	SessionDead Type = "session.dead"
	// SessionTrimmed: an uploaded transcript was cut (Reason, Bytes).
	SessionTrimmed Type = "session.trimmed"
	// SessionCompacted: claude compacted the conversation.
	SessionCompacted Type = "session.compacted"
	// SessionNudged: the wrapper asked claude to compact (Reason, ContextTokens, TurnID).
	SessionNudged Type = "session.nudged"
	// SessionCloseRequested: claude asked for the end of the session; Text says why.
	SessionCloseRequested Type = "session.close_requested"

	// HookFinished: a hook ran (Phase, Hook, DurationMS).
	HookFinished Type = "hook.finished"

	// TurnStarted: a turn took the slot (TurnID, Source; Text is the typed prompt).
	TurnStarted Type = "turn.started"
	// TurnCompleted: the Stop hook ended the turn (Text is the redacted final text).
	TurnCompleted Type = "turn.completed"
	// TurnFailed: the turn ended without a result (Reason: a fatal pattern, claude_exited,
	// turn_max_duration or session_stopped).
	TurnFailed Type = "turn.failed"
	// TurnInterrupted: the turn was interrupted.
	TurnInterrupted Type = "turn.interrupted"

	// MessageConfirmed: the transcript holds the message.
	MessageConfirmed Type = "message.confirmed"
	// MessageDelivered: a message typed into a running turn reached the transcript. When claude
	// ran it as a turn of its own after the turn ended, NewTurn is set and TurnID is that new turn
	// (TurnStarted follows).
	MessageDelivered Type = "message.delivered"
	// MessageDropped: a message was not delivered (Reason: not_delivered, claude_exited,
	// session_stopped).
	MessageDropped Type = "message.dropped"
	// MessageQueued: a slash command was typed into a running turn. Claude runs it when it
	// sees fit and reports nothing that names it, so this is the last event of the message.
	MessageQueued Type = "message.queued"

	// UserMessage: a user record of the transcript.
	UserMessage Type = "user.message"
	// AgentMessage, AgentThinking, AgentToolUse, AgentToolResult and AgentUsage come from the
	// transcript.
	AgentMessage    Type = "agent.message"
	AgentThinking   Type = "agent.thinking"
	AgentToolUse    Type = "agent.tool_use"
	AgentToolResult Type = "agent.tool_result"
	AgentUsage      Type = "agent.usage"

	// SubagentStarted and SubagentFinished: a subagent works or is done.
	SubagentStarted  Type = "subagent.started"
	SubagentFinished Type = "subagent.finished"

	// UsageReported: what Claude says the login has used (Windows) or what it has cost since the
	// last report (CostUSD).
	UsageReported Type = "usage.reported"

	// Gap: the events up to its seq are lost.
	Gap Type = "gap"
)

// StopMessageID starts the message ids of the closing.
const StopMessageID = "aaso:stop:"

// SelfMessageID starts the ids of the messages that follow a self-command.
const SelfMessageID = "aaso:self:"

// NudgeMessageID starts the ids of the nudges to compact.
const NudgeMessageID = "aaso:nudge:"

// Reasons of a nudge.
const (
	NudgeIdle       = "idle"
	NudgeUrgentIdle = "urgent_idle"
	NudgeSize       = "size"
)

// UsageWindow is one rate limit window of a subscription.
type UsageWindow struct {
	Percent  float64 `json:"percent"`
	ResetsAt int64   `json:"resets_at"` // Unix seconds
}

// Event is the data of one server-sent event; only the fields of its Type are set.
type Event struct {
	Seq             uint64                 `json:"seq"`  // the SSE id
	Time            string                 `json:"time"` // UTC, set on publish
	Type            Type                   `json:"type"`
	Phase           string                 `json:"phase,omitempty"`
	Hook            string                 `json:"hook,omitempty"`
	DurationMS      *int64                 `json:"duration_ms,omitempty"`
	TurnID          string                 `json:"turn_id,omitempty"`
	AgentID         string                 `json:"agent_id,omitempty"`
	ParentToolUseID string                 `json:"parent_tool_use_id,omitempty"`
	ParentAgentID   string                 `json:"parent_agent_id,omitempty"`
	AgentType       string                 `json:"agent_type,omitempty"`
	Description     string                 `json:"description,omitempty"`
	Depth           int                    `json:"depth,omitempty"`
	Source          string                 `json:"source,omitempty"`
	MessageID       string                 `json:"message_id,omitempty"`
	ClaudeSessionID string                 `json:"claude_session_id,omitempty"`
	Text            string                 `json:"text,omitempty"`
	Reason          string                 `json:"reason,omitempty"`
	ToolUseID       string                 `json:"tool_use_id,omitempty"`
	Name            string                 `json:"name,omitempty"`
	Input           any                    `json:"input,omitempty"`
	IsError         bool                   `json:"is_error,omitempty"`
	Model           string                 `json:"model,omitempty"`
	NewTurn         bool                   `json:"new_turn,omitempty"`
	Usage           *transcript.TokenUsage `json:"usage,omitempty"`
	ExitCode        *int                   `json:"exit_code,omitempty"`
	Bytes           int64                  `json:"bytes,omitempty"`     // session.trimmed: how many were cut
	Truncated       bool                   `json:"truncated,omitempty"` // too large: parts are left out
	Windows         map[string]UsageWindow `json:"windows,omitempty"`   // usage.reported, by name
	CostUSD         float64                `json:"cost_usd,omitempty"`  // usage.reported: what was added
	ContextTokens   int                    `json:"context_tokens,omitempty"`
	ContextWindow   int                    `json:"context_window,omitempty"` // agent.usage: of the model
	PreTokens       int                    `json:"pre_tokens,omitempty"`     // session.compacted: the context before
	PostTokens      int                    `json:"post_tokens,omitempty"`    // and after
}
