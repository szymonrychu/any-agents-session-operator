package transcript

import (
	"encoding/json"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

const (
	maxAgents    = 1000
	maxMetaBytes = 64 << 10
	// maxDirEntries bounds the listing of one directory.
	maxDirEntries = 16 << 10
	// metaWait is how long the records of an agent wait for its meta file.
	metaWait = 5 * time.Second
)

var subagentFile = regexp.MustCompile(`^agent-([A-Za-z0-9_-]{1,64})\.jsonl$`)

// AgentMeta is what a subagent's meta file says.
type AgentMeta struct {
	AgentType     string `json:"agentType"`
	Description   string `json:"description"`
	ToolUseID     string `json:"toolUseId"`     // the Agent call that started it
	ParentAgentID string `json:"parentAgentId"` // empty when the main agent started it
	Model         string `json:"model"`
	SpawnDepth    int    `json:"spawnDepth"`
	Finished      bool   `json:"finished"`
}

// SubagentOptions configure Subagents.
type SubagentOptions struct {
	// Dirs returns <project>/<session id>/subagents of every conversation of this run.
	Dirs     func() []string
	OnEvents func([]Event)
	Redactor *redact.Redactor
	// FromEnd makes the files present at the first look history.
	FromEnd bool
}

// Subagents follows the transcripts and meta files of subagents. The files are independent of
// each other and of the main transcript, so a child may come before the call that started it.
type Subagents struct {
	o   SubagentOptions
	now func() time.Time

	mu     sync.Mutex
	agents []*subagent
	known  map[[2]string]bool
	looked bool
	next   int // the agent a pass starts with, so that none takes every pass's budget
	over   bool
	full   bool // the limit was logged
}

type subagent struct {
	dir, id  string
	since    time.Time
	history  bool
	at       cursor
	meta     *AgentMeta
	metaSize int64
	metaTime time.Time

	started, finished bool // as reported
}

// NewSubagents returns a follower; call Flush.
func NewSubagents(o SubagentOptions) *Subagents {
	return &Subagents{o: o, now: time.Now, known: map[[2]string]bool{}}
}

// Final is Flush once claude has ended: no meta file is waited for any more.
func (s *Subagents) Final() {
	s.mu.Lock()
	s.over = true
	s.mu.Unlock()
	s.Flush()
}

// Flush delivers what the subagents did since the last call, at most about passBytes of it.
func (s *Subagents) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	dirs := s.o.Dirs()
	if len(dirs) == 0 {
		return
	}
	history := s.o.FromEnd && !s.looked
	s.looked = true
	for _, dir := range dirs {
		s.discover(dir, history)
	}
	n := len(s.agents)
	if n == 0 {
		return
	}
	budget, start := int64(passBytes), s.next%n
	for i := range n {
		spent := budget <= 0
		s.follow(s.agents[(start+i)%n], &budget)
		if !spent && budget <= 0 {
			s.next = (start + i + 1) % n
		}
	}
}

func (s *Subagents) discover(dir string, history bool) {
	d, err := openDir(dir, 3)
	if err != nil {
		return
	}
	defer func() { _ = d.Close() }()
	var found []string
	for _, id := range listAgents(d) {
		if !s.known[[2]string{dir, id}] {
			found = append(found, id)
		}
	}
	for _, id := range found {
		if len(s.agents) >= maxAgents {
			if !s.full {
				slog.Warn("too many subagents, not following more", "path", dir)
				s.full = true
			}
			return
		}
		s.known[[2]string{dir, id}] = true
		s.agents = append(s.agents, &subagent{dir: dir, id: id, history: history, since: s.now()})
	}
}

// SubagentFile is one file of a subagent, opened with the checks Flush makes.
type SubagentFile struct {
	Session string // id of the conversation
	Name    string
	Size    int64
	Time    time.Time
}

// WalkSubagentFiles calls fn for the transcript and the meta file of every subagent in dirs.
// A meta file without a transcript, or above its limit, is left out. The reader may be shorter
// than Size when the file shrank.
func WalkSubagentFiles(dirs []string, fn func(SubagentFile, io.Reader) error) error {
	for _, dir := range dirs {
		if err := walk(dir, fn); err != nil {
			return err
		}
	}
	return nil
}

func walk(dir string, fn func(SubagentFile, io.Reader) error) error {
	d, err := openDir(dir, 3)
	if err != nil {
		return nil
	}
	defer func() { _ = d.Close() }()
	session := filepath.Base(filepath.Dir(dir))
	for _, id := range listAgents(d) {
		for _, suffix := range []string{".jsonl", ".meta.json"} {
			name := "agent-" + id + suffix
			f, st, err := openIn(d, name)
			if err != nil {
				if suffix == ".jsonl" {
					break
				}
				continue
			}
			if suffix == ".jsonl" || st.Size() <= maxMetaBytes {
				err = fn(SubagentFile{Session: session, Name: name, Size: st.Size(), Time: st.ModTime()}, io.LimitReader(f, st.Size()))
			}
			_ = f.Close()
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// listAgents returns the ids that have a transcript in the open directory, sorted.
func listAgents(d *os.File) []string {
	var ids []string
	for entries := 0; entries < maxDirEntries; {
		names, err := d.Readdirnames(256)
		entries += len(names)
		for _, name := range names {
			if m := subagentFile.FindStringSubmatch(name); m != nil {
				ids = append(ids, m[1])
			}
		}
		if err != nil {
			break
		}
	}
	slices.Sort(ids)
	return ids
}

func (s *Subagents) follow(a *subagent, budget *int64) {
	dir, err := openDir(a.dir, 3)
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()
	s.readMeta(dir, a)
	f, st, err := openIn(dir, "agent-"+a.id+".jsonl")
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	finished := a.meta != nil && a.meta.Finished
	if a.history {
		a.history, a.started, a.finished = false, true, finished
		a.at = cursor{file: st, offset: st.Size(), seen: st.Size()}
		return
	}
	if a.meta == nil && !a.started && !s.over && s.now().Sub(a.since) < metaWait {
		return
	}
	events, caughtUp := s.read(f, st, a, budget)
	if !a.started || a.finished && (!finished || len(events) > 0) {
		events = append([]Event{s.state(SubagentStarted, a)}, events...)
		a.started, a.finished = true, false
	}
	if finished && !a.finished && caughtUp {
		events = append(events, s.state(SubagentFinished, a))
		a.finished = true
	}
	if len(events) > 0 && s.o.OnEvents != nil {
		s.o.OnEvents(events)
	}
}

func (s *Subagents) read(f *os.File, st fs.FileInfo, a *subagent, budget *int64) ([]Event, bool) {
	var events []Event
	if *budget > 0 {
		a.at.read(f, st, DefaultMaxLineBytes, budget, func(line []byte) {
			for _, ev := range ParseLine(line, s.o.Redactor) {
				// Who spoke comes from the file's name: a record cannot pass as the main agent's.
				ev.AgentID, ev.Sidechain, ev.ParentToolUseID = a.id, true, a.parentToolUseID()
				events = append(events, ev)
			}
		})
	}
	return events, a.at.seen == st.Size()
}

func (a *subagent) parentToolUseID() string {
	if a.meta == nil {
		return ""
	}
	return a.meta.ToolUseID
}

func (s *Subagents) state(kind Kind, a *subagent) Event {
	ev := Event{Kind: kind, AgentID: a.id, Sidechain: true, ParentToolUseID: a.parentToolUseID(), Time: s.now()}
	if a.meta != nil {
		meta := *a.meta
		ev.Agent = &meta
	}
	return ev
}

// readMeta reads the meta file when it changed. One that does not parse is being written: what
// was read before stays.
func (s *Subagents) readMeta(dir *os.File, a *subagent) {
	f, st, err := openIn(dir, "agent-"+a.id+".meta.json")
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	if a.meta != nil && st.Size() == a.metaSize && st.ModTime().Equal(a.metaTime) {
		return
	}
	data, err := io.ReadAll(io.LimitReader(f, maxMetaBytes+1))
	var meta AgentMeta
	if err != nil || len(data) > maxMetaBytes || json.Unmarshal(data, &meta) != nil {
		return
	}
	for _, field := range []*string{&meta.AgentType, &meta.Description, &meta.ToolUseID, &meta.ParentAgentID, &meta.Model} {
		*field = s.o.Redactor.Redact(*field)
	}
	a.meta, a.metaSize, a.metaTime = &meta, st.Size(), st.ModTime()
}
