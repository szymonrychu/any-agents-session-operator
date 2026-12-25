package metrics

import (
	"regexp"
	"slices"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

const (
	// maxSubagents is how many subagents of a run have an entry of their own; the rest share
	// the one called Other.
	maxSubagents = 50
	maxName      = 64
	// synthetic is the model of the records Claude writes itself: they hold no tokens.
	synthetic = "<synthetic>"
)

// Context is how full the agents of a run are.
type Context struct {
	Main      *AgentContext      `json:"main,omitempty"`
	Subagents []*SubagentContext `json:"subagents"`
}

// AgentContext is one agent. A context is what the request of a message sent: input, cache read
// and cache creation tokens, without the answer.
type AgentContext struct {
	Model        string `json:"model"`
	Tokens       int    `json:"tokens"`
	FirstTokens  int    `json:"firstTokens"`
	PeakTokens   int    `json:"peakTokens"`
	WindowTokens int    `json:"windowTokens,omitempty"` // of the model; absent while unknown
}

// SubagentContext is one subagent; ParentID is empty when the main agent started it.
type SubagentContext struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	ParentID string `json:"parentId,omitempty"`
	AgentContext
}

// Track is what the fold keeps of one agent besides its entry.
type Track struct {
	Type     string `json:"type,omitempty"`
	ParentID string `json:"parentId,omitempty"`
}

// unsafeInName is what a name a pod gave loses: it becomes a label, and PostgreSQL takes no NUL.
var unsafeInName = regexp.MustCompile(`[^A-Za-z0-9_ .:@/-]`)

func clip(name string) string {
	name = unsafeInName.ReplaceAllString(name, "_")
	return name[:min(len(name), maxName)]
}

// agent returns the key of the agent and what is kept of it, which is nil for Other.
func (s *RunState) agent(id string) (string, *Track) {
	id = clip(id)
	if t := s.Agents[id]; t != nil {
		return id, t
	}
	if id == Other {
		return Other, nil
	}
	n := len(s.Agents)
	if s.Agents[""] != nil {
		n--
	}
	if id != "" && n >= maxSubagents {
		return Other, nil
	}
	if s.Agents == nil {
		s.Agents = map[string]*Track{}
	}
	t := &Track{}
	s.Agents[id] = t
	return id, t
}

// entry is that of an agent which reported usage before, else nil.
func (s *RunState) entry(id string) *AgentContext {
	switch {
	case s.Context == nil:
		return nil
	case id == "":
		return s.Context.Main
	}
	if i := slices.IndexFunc(s.Context.Subagents, func(x *SubagentContext) bool { return x.ID == id }); i >= 0 {
		return &s.Context.Subagents[i].AgentContext
	}
	return nil
}

func (s *RunState) addEntry(id string, t *Track) *AgentContext {
	if s.Context == nil {
		s.Context = &Context{Subagents: []*SubagentContext{}}
	}
	if id == "" {
		s.Context.Main = &AgentContext{}
		return s.Context.Main
	}
	x := &SubagentContext{ID: id}
	if t != nil {
		x.Type, x.ParentID = t.Type, t.ParentID
	}
	s.Context.Subagents = append(s.Context.Subagents, x)
	return &x.AgentContext
}

func (s *RunState) started(e events.Event) {
	if e.AgentID == "" {
		return
	}
	id, t := s.agent(e.AgentID)
	if t == nil {
		return
	}
	t.Type, t.ParentID = clip(e.AgentType), clip(e.ParentAgentID)
	if s.Context == nil {
		return
	}
	if i := slices.IndexFunc(s.Context.Subagents, func(x *SubagentContext) bool { return x.ID == id }); i >= 0 {
		s.Context.Subagents[i].Type, s.Context.Subagents[i].ParentID = t.Type, t.ParentID
	}
}

// bounded is a number of tokens a pod may have said.
func bounded(n int) int { return min(max(n, 0), maxTokens) }

// prompt is the context of one message.
func prompt(u transcript.TokenUsage) int {
	return bounded(transcript.TokenUsage{InputTokens: bounded(u.InputTokens), CacheReadTokens: bounded(u.CacheReadTokens),
		CacheCreationTokens: bounded(u.CacheCreationTokens)}.Prompt())
}

// used folds the usage of one message into the entry of its agent.
func (s *RunState) used(models []string, e events.Event) {
	if e.Usage == nil || e.Model == synthetic {
		return
	}
	n := prompt(*e.Usage)
	if n == 0 {
		return
	}
	id, t := s.agent(e.AgentID)
	a := s.entry(id)
	if a == nil {
		a = s.addEntry(id, t)
		a.FirstTokens = n
	}
	a.Model, a.Tokens, a.PeakTokens = model(e.Model, models), n, max(a.PeakTokens, n)
	// Those of Other are many agents: no window holds for them.
	if w := bounded(e.ContextWindow); w > 0 && t != nil {
		a.WindowTokens = w
	}
}
