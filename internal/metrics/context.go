package metrics

import (
	"encoding/json"
	"maps"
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
	// maxTools is how many tools one agent has growth for, the one called Other included.
	maxTools = 8
	maxBytes = 1 << 40 // of the results of one tool between two messages
	// synthetic is the model of the records Claude writes itself: they hold no tokens.
	synthetic = "<synthetic>"

	kindMain, kindSubagent = "main", "subagent"
)

// Context is how full the agents of a run are.
type Context struct {
	Main      *AgentContext      `json:"main,omitempty"`
	Subagents []*SubagentContext `json:"subagents,omitzero"`
}

// AgentContext is one agent. A context is what the request of a message sent: input, cache read
// and cache creation tokens, without the answer.
type AgentContext struct {
	Model        string `json:"model"`
	Tokens       int    `json:"tokens"`
	FirstTokens  int    `json:"firstTokens"`
	PeakTokens   int    `json:"peakTokens"`
	WindowTokens int    `json:"windowTokens,omitempty"` // of the model; absent while unknown
	Compactions  int    `json:"compactions"`
	// Growth is an estimate of what the results of each tool added to the context.
	Growth []Growth `json:"growth,omitempty"`
}

// Growth is what the calls of one tool added.
type Growth struct {
	Tool   string `json:"tool"`
	Tokens int    `json:"tokens"`
	Calls  int    `json:"calls"`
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
	// Prompt and Output are those of the last message.
	Prompt int `json:"prompt,omitempty"`
	Output int `json:"output,omitempty"`
	// Results came since that message; Owed before it, so the next one holds them.
	Results map[string]Results `json:"results,omitempty"`
	Owed    map[string]Results `json:"owed,omitempty"`
}

// Results are those of one tool between two messages.
type Results struct {
	Bytes int64 `json:"bytes"`
	Calls int   `json:"calls"`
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
	// The type is a label and comes from a file the agent can write: the first one stays.
	if t.Type == "" {
		t.Type = clip(e.AgentType)
	}
	t.ParentID = clip(e.ParentAgentID)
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

// toolResult notes one result of the agent, for the growth its next messages show.
func (s *RunState) toolResult(e events.Event) {
	_, t := s.agent(e.AgentID)
	if t == nil {
		return
	}
	if t.Results == nil {
		t.Results = map[string]Results{}
	}
	name := clip(e.Name)
	if _, known := t.Results[name]; !known && len(t.Results) >= maxTools-1 {
		name = Other
	}
	size := e.Bytes // of the whole text, when the pod cut it
	if size <= 0 {
		size = int64(len(e.Text))
	}
	r := t.Results[name]
	t.Results[name] = Results{Bytes: min(r.Bytes+min(size, maxBytes), maxBytes), Calls: r.Calls + 1}
}

// grow splits what the context grew by between the tools by the size of their results.
func (a *AgentContext) grow(tokens int, results map[string]Results) {
	var bytes, calls float64
	for _, r := range results {
		bytes, calls = bytes+float64(r.Bytes), calls+float64(r.Calls)
	}
	for _, name := range slices.Sorted(maps.Keys(results)) {
		r := results[name]
		share := float64(r.Calls) / calls
		if bytes > 0 {
			share = float64(r.Bytes) / bytes
		}
		i := slices.IndexFunc(a.Growth, func(g Growth) bool { return g.Tool == name })
		if i < 0 && len(a.Growth) >= maxTools-1 {
			name = Other
			i = slices.IndexFunc(a.Growth, func(g Growth) bool { return g.Tool == name })
		}
		if i < 0 {
			i, a.Growth = len(a.Growth), append(a.Growth, Growth{Tool: name})
		}
		a.Growth[i].Tokens = bounded(a.Growth[i].Tokens + int(share*float64(tokens)))
		a.Growth[i].Calls += r.Calls
	}
}

// compacted counts a compaction. What the context does across it is no growth of a tool.
func (s *RunState) compacted(run Run, e events.Event) []Sample {
	id, t := s.agent(e.AgentID)
	kind := kindMain
	if e.AgentID != "" {
		kind = kindSubagent
	}
	if t != nil {
		t.Prompt, t.Output, t.Results, t.Owed = 0, 0, nil, nil
	}
	if a := s.entry(id); a != nil {
		a.Compactions++
		a.PeakTokens = max(a.PeakTokens, bounded(e.PreTokens))
		// postTokens lack what every request holds (system prompt, tools, memory), which the
		// first context stands in for: an estimate until the next message.
		if n := bounded(e.PostTokens); n > 0 {
			a.Tokens = min(n+a.FirstTokens, a.PeakTokens)
		}
	}
	return []Sample{{Name: Compactions, Labels: []string{run.Agent, kind}, Value: 1}}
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
	// Those of Other are many agents: no window and no growth hold for them.
	if t == nil {
		return
	}
	if w := bounded(e.ContextWindow); w > 0 {
		a.WindowTokens = w
	}
	// A drop is a compaction or cleared results, and grows nothing.
	if grown := n - t.Prompt - t.Output; t.Prompt > 0 && grown > 0 && len(t.Owed) > 0 {
		a.grow(grown, t.Owed)
	}
	t.Prompt, t.Output, t.Owed, t.Results = n, bounded(e.Usage.OutputTokens), t.Results, nil
}

// maxContextBytes is the most of a context in one answer, which a model may have to read.
const maxContextBytes = 24 << 10

// Brief is c without the growth of the subagents, for a list of many runs.
func (c *Context) Brief() *Context {
	if c == nil {
		return nil
	}
	out := &Context{Main: c.Main, Subagents: make([]*SubagentContext, len(c.Subagents))}
	for i, x := range c.Subagents {
		brief := *x
		brief.Growth = nil
		out.Subagents[i] = &brief
	}
	return out
}

// Fit is c, Brief when it is too large for an answer.
func (c *Context) Fit() *Context {
	if out, err := json.Marshal(c); err != nil || len(out) <= maxContextBytes {
		return c
	}
	return c.Brief()
}

// Peaks are the observations of the highest context of every agent of an ended run.
func Peaks(agent string, c *Context) []Sample {
	if c == nil {
		return nil
	}
	var out []Sample
	observe := func(kind string, a *AgentContext) {
		out = append(out, observation(ContextPeak, []string{agent, kind}, float64(a.PeakTokens), ContextBuckets)...)
	}
	if c.Main != nil {
		observe(kindMain, c.Main)
	}
	for _, x := range c.Subagents {
		observe(kindSubagent, &x.AgentContext)
	}
	return out
}

// RunContext is the context of one run with the labels of its gauges.
type RunContext struct {
	Namespace, Session, Pool, Agent string
	Context                         Context
}

// Full are the gauges of the runs.
func Full(runs []RunContext) []Sample {
	var out []Sample
	for _, r := range runs {
		add := func(id, kind string, a *AgentContext) {
			labels := []string{r.Pool, r.Agent, r.Namespace + "/" + r.Session, id, kind}
			out = append(out, Sample{Name: ContextTokens, Labels: labels, Value: float64(a.Tokens)})
			if a.WindowTokens > 0 {
				out = append(out, Sample{Name: ContextWindow, Labels: labels, Value: float64(a.WindowTokens)})
			}
		}
		if r.Context.Main != nil {
			add("", "", r.Context.Main)
		}
		for _, x := range r.Context.Subagents {
			add(x.ID, x.Type, &x.AgentContext)
		}
	}
	return out
}
