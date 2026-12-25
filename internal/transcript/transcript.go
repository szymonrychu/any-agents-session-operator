// Package transcript reads Claude Code's JSONL session transcript: typed events (assistant text,
// tool calls, usage, markers, interrupts) and a tailer that follows the file as it grows.
//
// The format is internal to Claude Code and undocumented, so the parser is tolerant (unknown line
// types and fields are ignored) and pinned by real captured lines in testdata/. The transcript is
// the source of assistant text, tool use and usage; the Stop hook only says that a turn ended.
package transcript

import (
	"encoding/json"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

const (
	// InterruptPrefix starts the user line Claude writes when a turn was interrupted.
	InterruptPrefix = "[Request interrupted by user"
)

// Kind tells what an Event is.
type Kind string

// Event kinds.
const (
	UserPrompt    Kind = "user_prompt"
	AssistantText Kind = "assistant_text"
	Thinking      Kind = "thinking"
	ToolUse       Kind = "tool_use"
	ToolResult    Kind = "tool_result"
	UsageEvent    Kind = "usage"
	Interrupted   Kind = "interrupted"
	TurnEnded     Kind = "turn_ended" // system/stop_hook_summary, written after the Stop hooks ran
	Compacted     Kind = "compacted"  // the summary that replaced the conversation
	// CommandOutput is system/local_command with the output of a slash command claude ran itself.
	CommandOutput Kind = "command_output"
	// CompactBoundary is system/compact_boundary, written before the summary; it says the sizes.
	CompactBoundary Kind = "compact_boundary"
	// SubagentStarted and SubagentFinished come from Subagents, not from a line.
	SubagentStarted  Kind = "subagent_started"
	SubagentFinished Kind = "subagent_finished"
)

// TokenUsage is one assistant message's token counts.
type TokenUsage struct {
	InputTokens         int `json:"input_tokens"`
	OutputTokens        int `json:"output_tokens"`
	CacheReadTokens     int `json:"cache_read_tokens"`
	CacheCreationTokens int `json:"cache_creation_tokens"`
}

// Prompt is what the request of the message sent: everything but the answer.
func (u TokenUsage) Prompt() int { return u.InputTokens + u.CacheReadTokens + u.CacheCreationTokens }

// Context is what the next request sends again, Claude's own context_tokens: Prompt and the
// answer. Who wants the context without the answer takes Prompt.
func (u TokenUsage) Context() int { return u.Prompt() + u.OutputTokens }

// Event is one parsed transcript record. Only the fields of its Kind are set.
type Event struct {
	Kind      Kind
	Sidechain bool
	AgentID   string
	Time      time.Time // when claude made the record

	Text      string // prompt, assistant, thinking or tool result text (redacted)
	MessageID string // assistant message id
	Model     string

	TurnMarker    string // UserPrompt: <!-- aaso turn: ID -->
	MessageMarker string // UserPrompt: <!-- aaso message: ID -->
	// MarkerIDs are those of every marker, read before Text is cut.
	MarkerIDs []string // UserPrompt

	ToolID   string // ToolUse and ToolResult
	ToolName string
	Input    any // decoded tool input (redacted)
	IsError  bool

	Usage TokenUsage // UsageEvent

	PreTokens, PostTokens int // CompactBoundary: the context before and after

	Truncated       bool       // Text was cut to redact.MaxText
	Bytes           int64      // size of the whole redacted Text, when Truncated
	OutputPath      string     // ToolResult: where Claude says the whole output is; see ReadOutput
	Meta            bool       // a user record Claude wrote itself
	ParentToolUseID string     // records of a subagent: the call that started it
	Agent           *AgentMeta // SubagentStarted and SubagentFinished; nil without a meta file
}

// overLimit starts the result of an MCP tool above claude's token limit.
var overLimit = regexp.MustCompile(`^Error: result \([0-9,]+ characters[^)\n]*\) exceeds maximum allowed tokens\. Output has been saved to ([^\n]+)`)

var marker = regexp.MustCompile(`<!--\s*aaso\s+(turn|message):\s*(\S+?)\s*-->`)

// MarkerIDs returns the ids of every marker in text.
func MarkerIDs(text string) []string {
	var ids []string
	for _, m := range marker.FindAllStringSubmatch(text, -1) {
		ids = append(ids, m[2])
	}
	return ids
}

// Locate returns the transcript file of sessionID under <configDir>/projects: the pinned project
// dir when it has the file, else any project dir that does. Empty when there is none.
func Locate(configDir, sessionID, projectDir string) string {
	name := sessionID + ".jsonl"
	if projectDir != "" {
		pinned := filepath.Join(configDir, "projects", projectDir, name)
		if fileExists(pinned) {
			return pinned
		}
	}
	matches, _ := filepath.Glob(filepath.Join(configDir, "projects", "*", name))
	for _, match := range matches {
		if fileExists(match) {
			return match
		}
	}
	return ""
}

// ParseLine returns the events of one JSONL line; unknown or malformed lines yield none.
// Redactor r (may be nil) masks secrets in all text and tool payloads.
func ParseLine(line []byte, r *redact.Redactor) []Event {
	var obj map[string]any
	if err := json.Unmarshal(line, &obj); err != nil || obj == nil {
		return nil
	}
	var events []Event
	switch str(obj["type"]) {
	case "system":
		switch str(obj["subtype"]) {
		case "stop_hook_summary":
			events = []Event{{Kind: TurnEnded}}
		case "compact_boundary":
			meta, _ := obj["compactMetadata"].(map[string]any)
			events = []Event{{Kind: CompactBoundary, PreTokens: num(meta["preTokens"]), PostTokens: num(meta["postTokens"])}}
		case "local_command":
			// An error output ends nothing: a refused compaction writes it next to StopFailure.
			if strings.HasPrefix(str(obj["content"]), "<local-command-stdout>") {
				events = []Event{{Kind: CommandOutput}}
			}
		}
	case "attachment":
		if att, ok := obj["attachment"].(map[string]any); ok && str(att["type"]) == "queued_command" {
			if prompt, ok := att["prompt"].(string); ok {
				events = promptEvents(prompt, r)
			}
		}
	case "user":
		msg, ok := obj["message"].(map[string]any)
		if !ok {
			break
		}
		if obj["isCompactSummary"] == true {
			events = []Event{{Kind: Compacted, Text: r.Redact(flatten(msg["content"]))}}
			break
		}
		events = userEvents(msg["content"], r)
		result, _ := obj["toolUseResult"].(map[string]any)
		for i := range events {
			events[i].Meta = obj["isMeta"] == true
			if events[i].Kind == ToolResult {
				events[i].OutputPath = str(result["persistedOutputPath"])
				if events[i].OutputPath == "" {
					events[i].OutputPath = persistedPath(events[i].Text)
				}
			}
		}
	case "assistant":
		if msg, ok := obj["message"].(map[string]any); ok {
			events = assistantEvents(msg, r)
		}
	}
	side := obj["isSidechain"] == true
	agent := str(obj["agentId"])
	at, _ := time.Parse(time.RFC3339Nano, str(obj["timestamp"]))
	for i := range events {
		events[i].Sidechain = side
		events[i].AgentID = agent
		events[i].Time = at
		if text, cut := redact.Cut(events[i].Text); cut {
			events[i].Truncated, events[i].Bytes = true, int64(len(events[i].Text))
			events[i].Text = strings.Clone(text)
		}
	}
	return events
}

// persistedPath is the file a tool_result names in its text: for an MCP tool the record names
// it nowhere else. Only a text that starts with one of claude's two forms counts.
func persistedPath(text string) string {
	if rest, ok := strings.CutPrefix(text, "<persisted-output>"); ok {
		_, rest, _ = strings.Cut(rest, "Full output saved to: ")
		path, _, _ := strings.Cut(rest, "\n")
		return path
	}
	if m := overLimit.FindStringSubmatch(text); m != nil {
		return strings.TrimSuffix(m[1], ".")
	}
	return ""
}

func promptEvents(text string, r *redact.Redactor) []Event {
	if strings.HasPrefix(text, InterruptPrefix) {
		return []Event{{Kind: Interrupted, Text: r.Redact(text)}}
	}
	ev := Event{Kind: UserPrompt, Text: r.Redact(text)}
	ev.TurnMarker, ev.MessageMarker = Markers(text)
	ev.MarkerIDs = MarkerIDs(text)
	return []Event{ev}
}

func userEvents(content any, r *redact.Redactor) []Event {
	if text, ok := content.(string); ok {
		return promptEvents(text, r)
	}
	blocks, _ := content.([]any)
	var events []Event
	for _, b := range blocks {
		block, ok := b.(map[string]any)
		if !ok {
			continue
		}
		switch str(block["type"]) {
		case "tool_result":
			events = append(events, Event{
				Kind: ToolResult, ToolID: str(block["tool_use_id"]),
				IsError: block["is_error"] == true, Text: r.Redact(flatten(block["content"])),
			})
		case "text":
			if text, ok := block["text"].(string); ok {
				events = append(events, promptEvents(text, r)...)
			}
		case "":
		default:
			events = append(events, Event{Kind: UserPrompt, Text: r.Redact(placeholder(block))})
		}
	}
	return events
}

func assistantEvents(msg map[string]any, r *redact.Redactor) []Event {
	id, model := str(msg["id"]), str(msg["model"])
	blocks, _ := msg["content"].([]any)
	var events []Event
	for _, b := range blocks {
		block, ok := b.(map[string]any)
		if !ok {
			continue
		}
		switch str(block["type"]) {
		case "text":
			// On a resume after a kill claude writes a reply of its own to close the turn.
			if text, ok := block["text"].(string); ok && (model != "<synthetic>" || text != "No response requested.") {
				events = append(events, Event{Kind: AssistantText, Text: r.Redact(text), MessageID: id, Model: model})
			}
		case "thinking":
			if text, ok := block["thinking"].(string); ok {
				events = append(events, Event{Kind: Thinking, Text: r.Redact(text), MessageID: id})
			}
		case "tool_use":
			input := block["input"]
			if input == nil {
				input = map[string]any{}
			}
			events = append(events, Event{
				Kind: ToolUse, ToolID: str(block["id"]), ToolName: str(block["name"]),
				Input: r.RedactValue(input), MessageID: id,
			})
		case "":
		default:
			// Thinking and not text: it must not pass for the answer of the turn.
			events = append(events, Event{Kind: Thinking, Text: r.Redact(placeholder(block)), MessageID: id})
		}
	}
	if usage, ok := msg["usage"].(map[string]any); ok && len(events) > 0 && id != "" {
		events = append(events, Event{Kind: UsageEvent, MessageID: id, Model: model, Usage: TokenUsage{
			InputTokens:         num(usage["input_tokens"]),
			OutputTokens:        num(usage["output_tokens"]),
			CacheReadTokens:     num(usage["cache_read_input_tokens"]),
			CacheCreationTokens: num(usage["cache_creation_input_tokens"]),
		}})
	}
	return events
}

func flatten(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, b := range c {
			if block, ok := b.(map[string]any); ok {
				if text, ok := block["text"].(string); ok {
					parts = append(parts, text)
				} else if str(block["type"]) != "" {
					parts = append(parts, placeholder(block))
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

// placeholder stands for a block that holds no text, an image for one.
func placeholder(block map[string]any) string { return "[" + str(block["type"]) + "]" }

func str(v any) string {
	s, _ := v.(string)
	return s
}

func num(v any) int {
	f, _ := v.(float64)
	return int(f)
}

// Markers returns the ids of the last "<!-- aaso turn: ID -->" and
// "<!-- aaso message: ID -->" markers in text: ours follows whatever the text quotes.
func Markers(text string) (turnID, messageID string) {
	for _, m := range marker.FindAllStringSubmatch(text, -1) {
		if m[1] == "turn" {
			turnID = m[2]
		} else {
			messageID = m[2]
		}
	}
	return turnID, messageID
}
