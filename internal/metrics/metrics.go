// Package metrics holds the business metrics of the operator and what the events of a run add to
// them. The pod writes the events, so every label and number of them is bounded here.
package metrics

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

// Metric names, with their labels in the order of Sample.Labels.
const (
	QueueItems      = "aaso_queue_items"               // pool, state
	QueueOldestWait = "aaso_queue_oldest_wait_seconds" // pool
	QueueWait       = "aaso_queue_wait_seconds"        // histogram: pool, kind
	Sessions        = "aaso_sessions"                  // pool, phase
	Runs            = "aaso_runs_total"                // pool, agent, reason
	OldestTurn      = "aaso_oldest_turn_seconds"       // pool, agent
	Turns           = "aaso_turns_total"               // pool, agent, result
	TurnDuration    = "aaso_turn_duration_seconds"     // histogram: agent
	Tokens          = "aaso_tokens_total"              // agent, model, type
	ToolCalls       = "aaso_tool_calls_total"          // agent, tool, result
	UsagePercent    = "aaso_usage_percent"             // auth, window
	UsageReset      = "aaso_usage_reset_timestamp_seconds"
	Cost            = "aaso_cost_usd_total"          // auth, agent
	Nudges          = "aaso_compaction_nudges_total" // pool, agent, reason
	Compactions     = "aaso_compactions_total"       // agent, kind
	ContextTokens   = "aaso_context_tokens"          // pool, agent, session, subagent, type
	ContextWindow   = "aaso_context_window_tokens"   // pool, agent, session, subagent, type
	ContextPeak     = "aaso_context_peak_tokens"     // histogram: agent, kind
)

// Other stands for every name outside the set of a label.
const Other = "other"

// Bucket bounds of the histograms.
var (
	WaitBuckets = []float64{1, 5, 15, 60, 300, 900, 3600, 14400}
	TurnBuckets = []float64{5, 15, 60, 300, 900, 3600, 14400}
	// ContextBuckets are tokens.
	ContextBuckets = []float64{25e3, 50e3, 100e3, 150e3, 200e3, 300e3, 400e3, 600e3, 1e6}
)

const (
	// MaxSeconds is the longest wait or turn that counts.
	MaxSeconds = 30 * 24 * 3600
	maxTokens  = 100_000_000 // of one message, far above any context
)

// Run names a run and the labels of its metrics. Pool and Agent are "namespace/name"; a session
// without a pool has the pool "none".
type Run struct {
	UID                             string
	Run                             int32
	Namespace, Session, Pool, Agent string
	Login                           *Login // nil: the usage of the run is not counted
}

// RunState is what the events of a run said so far.
type RunState struct {
	Seen      bool // any event
	Turns     bool // any event of a turn
	Completed bool // a turn completed before the run was closing
	Open      bool // a turn or its message is left unfinished
	Closing   bool
	OpenSince time.Time // zero unless a turn runs
	ExitCode  *int
	Windows   map[string]Window // the windows the run reported, by name
	Context   *Context          `json:"context,omitempty"`
	Agents    map[string]*Track `json:"agents,omitempty"`
}

// Sample adds Value to one series. A histogram is kept as the series name_bucket (the last label
// is the bound; each counts all observations up to it, so a missing one is zero), name_sum and
// name_count.
type Sample struct {
	Name   string
	Labels []string
	Value  float64
	Seq    uint64 // of the event it comes from; zero if of none
}

// Gauges are the values the database gives at a scrape, as samples of their metrics.
type Gauges struct {
	Items, OldestWait, OldestTurn []Sample
}

// Observe is one observation of a histogram of seconds.
func Observe(name string, labels []string, seconds float64, buckets []float64) []Sample {
	return observation(name, labels, min(max(seconds, 0), MaxSeconds), buckets)
}

func observation(name string, labels []string, value float64, buckets []float64) []Sample {
	out := []Sample{{Name: name + "_sum", Labels: labels, Value: value}, {Name: name + "_count", Labels: labels, Value: 1}}
	for _, b := range buckets {
		if value <= b {
			le := strconv.FormatFloat(b, 'f', -1, 64)
			out = append(out, Sample{Name: name + "_bucket", Labels: append(slices.Clone(labels), le), Value: 1})
		}
	}
	return out
}

// Fold takes one event of a run into s and returns what it adds to the counters. e.Seq is the
// seq under which the event is stored. mcpServers are the servers the Agent links, models the own
// models of its login.
func Fold(s *RunState, run Run, mcpServers, models []string, e events.Event) []Sample {
	s.Seen = true
	var out []Sample
	switch e.Type {
	case events.TurnStarted, events.TurnCompleted, events.TurnFailed, events.TurnInterrupted:
		if e.AgentID == "" {
			out = s.turn(run, e)
		}
	case events.RunClosing:
		s.Closing = true
	case events.RunEnded:
		s.ExitCode, s.OpenSince = e.ExitCode, time.Time{}
	case events.AgentUsage:
		out = tokens(run, models, e)
		s.used(models, e)
	case events.SubagentStarted:
		s.started(e)
	case events.SessionCompacted:
		out = s.compacted(run, e)
	case events.UsageReported:
		out = s.usage(run, e)
	case events.SessionNudged:
		reason := e.Reason
		if reason != events.NudgeIdle && reason != events.NudgeUrgentIdle && reason != events.NudgeSize {
			reason = Other
		}
		out = []Sample{{Name: Nudges, Labels: []string{run.Pool, run.Agent, reason}, Value: 1}}
	case events.AgentToolResult:
		s.toolResult(e)
		result := "ok"
		if e.IsError {
			result = "error"
		}
		out = []Sample{{Name: ToolCalls, Labels: []string{run.Agent, tool(e.Name, mcpServers), result}, Value: 1}}
	}
	for i := range out {
		out[i].Seq = e.Seq
	}
	return out
}

// turn follows the report of a run: a turn that starts after run.closing is the handover, which
// opens nothing and whose end is no work done. The metrics count it like any turn.
func (s *RunState) turn(run Run, e events.Event) []Sample {
	s.Turns = true
	var result string
	switch e.Type {
	case events.TurnStarted:
		s.Open = s.Open || !s.Closing
		// A time that does not parse leaves the turn out of the oldest one.
		s.OpenSince, _ = time.Parse(time.RFC3339Nano, e.Time)
		return nil
	case events.TurnCompleted:
		result = "completed"
		s.Completed, s.Open = s.Completed || !s.Closing, false
	case events.TurnInterrupted:
		result = "interrupted"
		s.Open = false
	default:
		result = "failed"
		// The wrapper fails the turn it cuts itself; claude is then not there for another.
		if !s.Closing {
			s.Open = e.Reason == "session_stopped" || e.Reason == "claude_exited"
		}
	}
	s.OpenSince = time.Time{}
	out := []Sample{{Name: Turns, Labels: []string{run.Pool, run.Agent, result}, Value: 1}}
	if e.DurationMS != nil {
		out = append(out, Observe(TurnDuration, []string{run.Agent}, float64(*e.DurationMS)/1000, TurnBuckets)...)
	}
	return out
}

// modelName limits what may become a label; how many per agent is up to the store.
var modelName = regexp.MustCompile(`^claude-[a-z0-9.-]{1,60}$`)

// model is the name as a label and a context entry take it.
func model(name string, models []string) string {
	if !modelName.MatchString(name) && !slices.Contains(models, name) {
		return Other
	}
	return name
}

func tokens(run Run, models []string, e events.Event) []Sample {
	if e.Usage == nil {
		return nil
	}
	model := model(e.Model, models)
	var out []Sample
	for _, t := range []struct {
		kind string
		n    int
	}{
		{"input", e.Usage.InputTokens}, {"output", e.Usage.OutputTokens},
		{"cache_read", e.Usage.CacheReadTokens}, {"cache_creation", e.Usage.CacheCreationTokens},
	} {
		if t.n > 0 {
			out = append(out, Sample{Name: Tokens, Labels: []string{run.Agent, model, t.kind}, Value: float64(min(t.n, maxTokens))})
		}
	}
	return out
}

// claudeTools are the tools Claude Code brings itself.
var claudeTools = []string{
	"Agent", "AskUserQuestion", "Bash", "BashOutput", "CronCreate", "CronDelete", "CronList", "Edit",
	"EnterPlanMode", "EnterWorktree", "ExitPlanMode", "ExitWorktree", "Glob", "Grep", "KillBash",
	"KillShell", "LS", "LSP", "ListMcpResourcesTool", "Monitor", "MultiEdit", "NotebookEdit",
	"NotebookRead", "Read", "ReadMcpResourceTool", "SendMessage", "Skill", "SlashCommand",
	"StructuredOutput", "Task", "TaskCreate", "TaskGet", "TaskList", "TaskOutput", "TaskStop",
	"TaskUpdate", "TodoWrite", "ToolSearch", "WebFetch", "WebSearch", "Write",
}

// unsafeInToolName is what claude replaces in the server part of a tool name.
var unsafeInToolName = regexp.MustCompile(`[^A-Za-z0-9_-]`)

func tool(name string, mcpServers []string) string {
	if slices.Contains(claudeTools, name) {
		return name
	}
	// The longest match, as a server name may hold "__" itself.
	found, length := Other, 0
	for _, s := range mcpServers {
		prefix := "mcp__" + unsafeInToolName.ReplaceAllString(s, "_") + "__"
		if len(prefix) > length && strings.HasPrefix(name, prefix) {
			found, length = "mcp:"+s, len(prefix)
		}
	}
	return found
}
