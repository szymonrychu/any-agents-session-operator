// Package session drives one interactive Claude Code in a PTY (never `claude -p`): boot, boot
// dialogs, readiness, turns, message lanes, interrupt, fatal-screen detection and crash relaunch.
//
// Claude also starts turns by itself (a background task reports back); they are tracked like the
// typed ones, with Source "self".
//
// A Session is a state machine booting -> ready <-> busy, plus stopping, stopped and dead. The
// screen (PTY output) is used only to get through boot and to spot fatal errors and open dialogs;
// turn results come from the Stop hook and the transcript.
package session

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/pty"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

// State is the lifecycle state of a session.
type State string

// States.
const (
	StateBooting  State = "booting"
	StateReady    State = "ready"
	StateBusy     State = "busy"
	StateStopping State = "stopping"
	StateStopped  State = "stopped"
	StateDead     State = "dead"
)

// Lane is how a message typed into a running turn reaches the model.
type Lane string

const (
	// LaneRegular queues the message: Claude takes it at the next tool boundary (Enter).
	LaneRegular Lane = "next"
	// LaneInterrupt hands it over now (Ctrl+Enter).
	LaneInterrupt Lane = "interrupt"
)

const (
	// SourceUser and SourceSelf say who started a turn.
	SourceUser = "user"
	SourceSelf = "self"
	// SourceNudge is a turn a nudge to compact started.
	SourceNudge = "nudge"

	// replyWait bounds the wait for a turn's reply in the transcript.
	replyWait = 2 * time.Second

	// compactWait bounds a /compact, which reports nothing until it is done.
	compactWait = 5 * time.Minute

	subagentPoll = 500 * time.Millisecond
	// maxConversations bounds the conversations of a run whose subagents are followed.
	maxConversations = 32
)

// Errors returned by Submit, Deliver and Interrupt.
var (
	ErrNotReady     = errors.New("session: not ready")
	ErrBusy         = errors.New("session: a turn is running")
	ErrNoTurn       = errors.New("session: no turn is running")
	ErrSlashCommand = errors.New("session: this slash command is not allowed")
	ErrDialogOpen   = errors.New("session: a dialog is open")
	ErrDead         = errors.New("session: claude is not running")
	ErrBadLane      = errors.New("session: unknown lane")
)

// BootError says why claude never reached its prompt; Tail is the (redacted) end of the screen.
type BootError struct {
	Code string // boot_timeout, boot_exited, spawn_failed or stopped
	Tail string
}

func (e *BootError) Error() string { return "session: boot failed: " + e.Code + ": " + e.Tail }

type outcome string

const (
	outCompleted   outcome = "completed"
	outFailed      outcome = "failed"
	outInterrupted outcome = "interrupted"
)

type turn struct {
	id       string
	text     string
	typed    string // squashed prompt and message texts, to tell fatal patterns apart from echoes
	lastText string
	command  string // slash command the turn types, lower case
	shell    string // shell command the turn types, as typed
	quiet    bool   // claude answers the shell command neither with text nor with a Stop
	ref      string // the caller's id of the text, typed as a marker next to the turn's
	answered bool   // claude showed it works on the turn
	started  time.Time
	retyped  bool     // the prompt was blocked once and typed again
	messages []string // ids of the messages delivered into the turn
	timer    *time.Timer
	local    *time.Timer // ends a command that claude handles without a Stop
	ended    bool
	joined   bool // a message other than a nudge was typed into the running turn and read
}

type message struct {
	id        string
	text      string
	turn      *turn
	ref       string // the caller's id of the text
	delivered bool
	dropped   bool
}

type pendingInterrupt struct {
	turn     *turn
	seen     chan struct{} // closed when the transcript shows the interrupt line
	finished chan struct{}
	seenOnce sync.Once
	how      outcome // how the turn ends
	reason   string
}

// Session is one Claude Code process and its conversation. Create with New, then Start.
type Session struct {
	cfg  Config
	ring *pty.Ring
	disp *dispatcher
	tail *transcript.Tailer
	subs *transcript.Subagents
	read atomic.Int64 // records and subagent states taken from the files

	scanMu  sync.Mutex // guards the scanners
	fatal   *pty.Scanner
	dialogs *pty.Scanner

	mu               sync.Mutex
	state            State
	proc             *pty.Process
	gen              int
	cur              *turn
	restarts         int
	sessionStartSeen bool
	menuAhead        bool // a command queued into a turn may leave a panel open
	claudeSID        string
	retired          map[string]bool // marker ids that may not be submitted again
	idleSince        time.Time       // older transcript records belong to a turn that already ended
	lastMarker       string
	owed             string // the reply of the last Stop hook while the transcript lacks it
	dialogOpen       bool
	queued           map[string]*message
	background       map[string]time.Time // unfinished background task -> first seen
	pending          *pendingInterrupt
	stopping         bool
	command          [2]string              // name and ref of a slash command typed as a turn, until recorded
	conversations    []string               // ids of this run, the latest maxConversations
	usage            map[string]*agentUsage // by agent id, "" for the main one
	calls            map[[2]string]string   // agent and tool use id -> tool name of an open call
	windows          map[string]int         // by agent id, the context window of its model
	boundaries       map[string][2]int      // by agent id, the sizes of a compaction under way
	callOrder        [][2]string
	self             selfState
	context          int // tokens of the main conversation, 0 while unknown
	compactions      int
	selfTyped        []string // names of the commands self typed whose record is still to come

	done     chan struct{}
	doneOnce sync.Once
	tailOnce sync.Once
	tailStop chan struct{}
}

// New returns a Session for cfg; nothing runs until Start.
func New(cfg Config) (*Session, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	s := &Session{
		cfg:     cfg,
		ring:    pty.NewRing(pty.DefaultRingSize),
		disp:    newDispatcher(cfg.Listener),
		fatal:   pty.NewScanner(cfg.FatalPatterns),
		dialogs: pty.NewScanner(cfg.DialogPatterns),
		state:   StateBooting,
		queued:  map[string]*message{},

		background: map[string]time.Time{},
		retired:    map[string]bool{},

		conversations: []string{cfg.SessionID},
		usage:         map[string]*agentUsage{},
		windows:       map[string]int{},
		boundaries:    map[string][2]int{},
		calls:         map[[2]string]string{},
		done:          make(chan struct{}),
		tailStop:      make(chan struct{}),
	}
	if cfg.Hooks != nil {
		cfg.Hooks.Handle(hooks.SessionStart, s.onSessionStart)
		cfg.Hooks.Handle(hooks.UserPromptSubmit, s.onUserPromptSubmit)
		cfg.Hooks.Handle(hooks.PostToolUse, s.onToolDone)
		cfg.Hooks.Handle(hooks.PostToolUseFailure, s.onToolDone)
		cfg.Hooks.Handle(hooks.Stop, s.onStop)
		cfg.Hooks.Handle(hooks.StopFailure, s.onStopFailure)
		cfg.Hooks.Handle(hooks.SubagentStop, s.onSubagentStop)
		cfg.Hooks.Handle(hooks.Interrupt, s.onInterrupt)
	}
	return s, nil
}

// State returns the current state.
func (s *Session) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// TurnID is the running turn, empty when none runs.
func (s *Session) TurnID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil {
		return ""
	}
	return s.cur.id
}

// Drained is closed once the session ended and the listener got every event.
func (s *Session) Drained() <-chan struct{} { return s.disp.done }

// Done is closed once the session is stopped or dead.
func (s *Session) Done() <-chan struct{} { return s.done }

// Tail returns the redacted end of the screen, for diagnostics.
func (s *Session) Tail(n int) string { return s.cfg.Redactor.Redact(s.ring.Tail(n)) }

// ClaudeSessionID is the session id Claude reported (the configured one before that).
func (s *Session) ClaudeSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.knownSID()
}

func (s *Session) knownSID() string {
	if s.claudeSID != "" {
		return s.claudeSID
	}
	return s.cfg.SessionID
}

func (s *Session) emit(e Event) { s.disp.emit(e) }

func newID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func (s *Session) transcriptPath() string {
	return transcript.Locate(s.cfg.ConfigDir, s.ClaudeSessionID(), s.cfg.ProjectDirName)
}

func (s *Session) argv(resume bool) []string {
	argv := []string{s.cfg.Claude}
	if s.cfg.Model != "" {
		argv = append(argv, "--model", s.cfg.Model)
	}
	if resume {
		argv = append(argv, "--resume", s.ClaudeSessionID())
	} else {
		argv = append(argv, "--session-id", s.ClaudeSessionID())
	}
	return append(argv, s.cfg.ExtraArgs...)
}

func (s *Session) env() []string {
	return append(append([]string(nil), s.cfg.Env...),
		"TERM=xterm-256color",
		"CLAUDE_CONFIG_DIR="+s.cfg.ConfigDir,
		"CLAUDE_CODE_PROJECT_DIR_NAME="+s.cfg.ProjectDirName,
	)
}

// Start launches claude and returns once it is ready at its prompt, or with a *BootError after
// the second failed launch.
func (s *Session) Start(ctx context.Context) error {
	tail := transcript.NewTailer(transcript.TailerOptions{
		Path:     s.transcriptPath,
		OnEvents: s.onTranscript,
		Redactor: s.cfg.Redactor,
		FromEnd:  s.transcriptPath() != "", // a resumed session's history is not ours
	})
	subs := transcript.NewSubagents(transcript.SubagentOptions{
		Dirs:     s.SubagentDirs,
		OnEvents: s.onTranscript,
		Redactor: s.cfg.Redactor,
		FromEnd:  s.transcriptPath() != "",
	})
	subs.Flush() // what is there before claude runs is history
	s.mu.Lock()
	s.tail, s.subs = tail, subs
	s.mu.Unlock()
	go s.follow(tail, subs)
	return s.boot(ctx)
}

// follow reads the main transcript and the subagents' files until the session ends.
func (s *Session) follow(tail *transcript.Tailer, subs *transcript.Subagents) {
	tick := time.NewTicker(s.cfg.Timings.TranscriptPoll)
	defer tick.Stop()
	var last time.Time
	for {
		tail.Flush()
		if time.Since(last) >= subagentPoll {
			subs.Flush()
			last = time.Now()
		}
		select {
		case <-s.tailStop:
			return
		case <-tick.C:
		}
	}
}

// drain reads what is left once claude has ended, until nothing new comes. Who still writes
// cannot hold the closing: it takes at most KillGrace.
func (s *Session) drain() {
	s.mu.Lock()
	tail, subs := s.tail, s.subs
	s.mu.Unlock()
	if tail == nil {
		return
	}
	for deadline := time.Now().Add(s.cfg.Timings.KillGrace); ; {
		before := s.read.Load()
		tail.Flush()
		subs.Final()
		if s.read.Load() == before || time.Now().After(deadline) {
			break
		}
	}
	s.mu.Lock()
	s.closeAllUsageLocked()
	s.mu.Unlock()
}

// SubagentDirs are where claude keeps the subagents of the conversations of this run.
func (s *Session) SubagentDirs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	dirs := make([]string, len(s.conversations))
	for i, id := range s.conversations {
		dirs[i] = filepath.Join(s.conversationDir(id), "subagents")
	}
	return dirs
}

func (s *Session) conversationDir(id string) string {
	return filepath.Join(s.cfg.ConfigDir, "projects", s.cfg.ProjectDirName, id)
}

// boot launches claude (a relaunch once when it never gets ready) and waits for ready.
func (s *Session) boot(ctx context.Context) error {
	var code, tail string
	for attempt := 0; attempt < 2; attempt++ {
		s.mu.Lock()
		stopping := s.stopping
		s.mu.Unlock()
		if stopping || ctx.Err() != nil {
			return &BootError{Code: "stopped"}
		}
		if attempt > 0 {
			slog.Warn("claude did not boot, relaunching once", "reason", code)
		}
		base := s.ring.Written() // the ring keeps its count across launches
		proc, err := s.spawn(s.cfg.Resume || s.transcriptPath() != "")
		if err != nil {
			s.die("spawn_failed")
			return &BootError{Code: "spawn_failed", Tail: s.cfg.Redactor.Redact(err.Error())}
		}
		code = s.bootWait(ctx, proc, base)
		if code == "ready" && !proc.Alive() {
			code = "boot_exited"
		}
		if code == "ready" {
			s.mu.Lock()
			if s.stopping {
				s.mu.Unlock()
				return &BootError{Code: "stopped"}
			}
			s.state = StateReady
			s.idleSince = time.Now()
			if s.cur != nil {
				s.state = StateBusy
			}
			s.emit(Event{Type: events.SessionStarted, ClaudeSessionID: s.knownSID()})
			s.mu.Unlock()
			return nil
		}
		if code == "stopped" {
			return &BootError{Code: "stopped"}
		}
		tail = s.Tail(800)
		proc.Close(time.Second)
	}
	s.die(code)
	return &BootError{Code: code, Tail: tail}
}

func (s *Session) die(reason string) {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.drain()
	s.mu.Lock()
	if s.stopping { // Stop took over meanwhile
		s.mu.Unlock()
		return
	}
	s.state = StateDead
	s.emit(Event{Type: events.SessionDead, Reason: reason})
	s.mu.Unlock()
	s.finish()
	s.release()
}

// release stops the tailer and, once the queued events are delivered, the dispatcher. Safe to
// call more than once (die, Stop).
func (s *Session) release() {
	s.tailOnce.Do(func() { close(s.tailStop) })
	s.disp.close()
}

func (s *Session) finish() { s.doneOnce.Do(func() { close(s.done) }) }

func (s *Session) spawn(resume bool) (*pty.Process, error) {
	s.ring.Reset()
	s.scanMu.Lock()
	s.fatal.Reset()
	s.dialogs.Reset()
	s.scanMu.Unlock()
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil, errors.New("session is stopping")
	}
	s.gen++
	gen := s.gen
	s.sessionStartSeen = false
	s.dialogOpen = false
	s.mu.Unlock()
	t := s.cfg.Timings
	proc, err := pty.Start(pty.Options{
		Argv: s.argv(resume), Env: s.env(), Dir: s.cfg.Workdir, Ring: s.ring,
		OnOutput:    func(b []byte) { s.onOutput(gen, b) },
		OnExit:      func(code int) { s.onExit(gen, code) },
		SubmitDelay: t.SubmitDelay, ClearGap: t.ClearGap, EscSpacing: t.EscSpacing,
		Split: typedAsCommand,
	})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.stopping { // Stop ran between the check above and the launch
		s.mu.Unlock()
		proc.Close(time.Second)
		return nil, errors.New("session is stopping")
	}
	s.proc = proc
	s.mu.Unlock()
	slog.Info("launched claude", "pid", proc.Pid(), "resume", resume)
	return proc, nil
}

// bootWait waits for output past base (the ring count before the launch) and returns ready, boot_timeout, boot_exited or stopped.
func (s *Session) bootWait(ctx context.Context, proc *pty.Process, base int64) string {
	t := s.cfg.Timings
	start := time.Now()
	deadline := start.Add(t.BootTimeout)
	lastWritten, lastChange := s.ring.Written(), start
	answered := map[string]bool{}
	for {
		s.mu.Lock()
		stopping, seen := s.stopping, s.sessionStartSeen
		s.mu.Unlock()
		switch {
		case stopping || ctx.Err() != nil:
			return "stopped"
		case !proc.Alive():
			return "boot_exited"
		case time.Now().After(deadline):
			return "boot_timeout"
		}
		answeredOne := false
		for _, d := range s.cfg.Dialogs {
			if !answered[d] && s.ring.Contains(d) {
				answered[d] = true
				slog.Info("answering boot dialog", "dialog", d)
				if !sleepOr(proc, t.DialogDelay) || proc.Write([]byte(pty.KeyDown)) != nil ||
					!sleepOr(proc, t.KeyGap) || proc.Write([]byte(pty.KeyEnter)) != nil {
					break
				}
				lastWritten, lastChange = s.ring.Written(), time.Now()
				answeredOne = true
				break
			}
		}
		if answeredOne {
			continue
		}
		now := time.Now()
		if w := s.ring.Written(); w != lastWritten {
			lastWritten, lastChange = w, now
		}
		marker := false
		for _, m := range s.cfg.ReadyMarkers {
			if s.ring.Contains(m) {
				marker = true
				break
			}
		}
		// Silence before the first byte is a slow start, not a ready prompt.
		quiet := lastWritten > base && now.Sub(lastChange) >= t.IdleReady
		if (marker || quiet || seen) && now.Sub(start) >= t.MinBoot {
			return "ready"
		}
		select {
		case <-time.After(t.Poll):
		case <-ctx.Done():
		case <-proc.Done():
		}
	}
}

func sleepOr(proc *pty.Process, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-proc.Done():
		return false
	}
}

// --- screen ---

func (s *Session) onOutput(gen int, data []byte) {
	text := string(data)
	s.scanMu.Lock()
	s.mu.Lock()
	current := gen == s.gen
	s.mu.Unlock()
	if !current {
		s.scanMu.Unlock()
		return
	}
	fatal := s.fatal.Feed(text)
	dialog := s.dialogs.Feed(text)
	s.scanMu.Unlock()
	if len(dialog) > 0 {
		s.mu.Lock()
		for _, pattern := range dialog {
			// A prompt or message that quotes the pattern is echoed on screen; that is not a dialog.
			if s.cur == nil || !strings.Contains(s.cur.typed, pty.Squash(pattern)) {
				s.dialogOpen = true
			}
		}
		s.mu.Unlock()
	}
	for _, pattern := range fatal {
		s.onFatal(pattern)
	}
}

func (s *Session) onFatal(pattern string) {
	s.flushTranscript()
	s.mu.Lock()
	t := s.cur
	// A prompt that quotes the pattern is echoed on screen; that is not the error.
	if t == nil || strings.Contains(t.typed, pty.Squash(pattern)) {
		s.mu.Unlock()
		return
	}
	slog.Warn("fatal pattern on screen", "pattern", pattern)
	s.endTurnLocked(t, outFailed, "", pattern)
	s.mu.Unlock()
}

func (s *Session) onExit(gen int, code int) {
	s.flushTranscript()
	s.mu.Lock()
	if gen != s.gen || s.stopping || (s.state != StateReady && s.state != StateBusy) {
		s.mu.Unlock()
		return // a booting claude is seen by bootWait
	}
	slog.Warn("claude exited unexpectedly", "code", code)
	if t := s.cur; t != nil {
		s.endTurnLocked(t, outFailed, "", "claude_exited")
	}
	s.dropMessagesLocked("claude_exited")
	s.self = selfState{}
	proc := s.proc
	if s.restarts >= s.cfg.MaxRestarts {
		s.state = StateDead
		s.mu.Unlock()
		s.drain()
		s.emit(Event{Type: events.SessionDead, Reason: "claude_exited"})
		s.finish()
		s.release()
		go proc.Close(time.Second) // leftover members of the process group
		return
	}
	s.restarts++
	s.state = StateBooting
	s.mu.Unlock()
	go func() {
		proc.Close(time.Second) // leftover members of the old process group
		if err := s.boot(context.Background()); err != nil {
			slog.Error("relaunch failed", "err", err)
		}
	}()
}

// --- hooks ---

func (s *Session) onSessionStart(_ context.Context, p hooks.Payload) error {
	s.flushTranscript() // of the conversation being left
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessionStartSeen = true
	if p.SessionID == "" {
		return nil
	}
	changed := p.SessionID != s.knownSID()
	s.claudeSID = p.SessionID
	if changed || p.Source == "clear" || p.Source == "compact" {
		s.context = 0 // until the next answer
	}
	if changed && !slices.Contains(s.conversations, p.SessionID) && uuidLike.MatchString(p.SessionID) {
		s.conversations = append(s.conversations, p.SessionID)
		s.conversations = s.conversations[max(0, len(s.conversations)-maxConversations):]
	}
	if s.state != StateReady && s.state != StateBusy {
		return nil
	}
	if changed {
		s.emit(Event{Type: events.SessionChanged, ClaudeSessionID: p.SessionID})
	}
	if t := s.cur; t != nil && t.command != "" && (p.Source == "clear" || p.Source == "compact" && t.command == "compact") {
		s.endTurnLocked(t, outCompleted, "", "")
	}
	return nil
}

func (s *Session) onUserPromptSubmit(_ context.Context, p hooks.Payload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	turnMarker, messageMarker := transcript.Markers(p.Prompt)
	if ids := transcript.MarkerIDs(p.Prompt); slices.ContainsFunc(ids, func(id string) bool { return s.retired[id] }) {
		s.blockedLocked(ids)
		return hooks.ErrBlock
	}
	if turnMarker != "" {
		s.lastMarker = turnMarker
	}
	s.reportedLocked(p.Prompt)
	s.dialogOpen = false
	switch {
	case s.cur != nil:
		s.answeredLocked(s.cur)
	case turnMarker == "" && messageMarker == "":
		s.startSelfTurnLocked()
	}
	return nil
}

// blockedLocked handles a prompt that held text of an earlier one next to what was typed: the
// messages in it are dropped, and the running turn's prompt is typed again, once.
func (s *Session) blockedLocked(ids []string) {
	slog.Warn("blocked a prompt holding stale text", "markers", ids)
	for _, id := range ids {
		if m := s.queued[id]; m != nil && !m.dropped {
			m.dropped = true
			delete(s.queued, id)
			s.retired[id] = true
			s.emit(Event{Type: events.MessageDropped, MessageID: id, TurnID: m.turn.id, Reason: "input_mismatch"})
		}
	}
	s.selfLocked()
	t := s.cur
	switch {
	case t == nil || !slices.Contains(ids, t.id):
	case t.retyped:
		s.endTurnLocked(t, outFailed, "", "input_mismatch")
	default:
		t.retyped = true
		proc := s.proc
		go func() {
			time.Sleep(s.cfg.Timings.ClearGap) // claude puts the blocked prompt back first
			guard := func() bool { return s.isCurrent(t) }
			if _, err := proc.SendPrompt(t.typedPrompt(), pty.KeyEnter, guard); err != nil {
				slog.Warn("typing the prompt again failed", "err", err)
			}
		}()
	}
}

// typedPrompt is what is pasted for the turn.
func (t *turn) typedPrompt() string {
	switch {
	case t.command != "":
		return t.text
	case t.shell != "":
		return t.shell
	}
	return shellSafe(t.text) + refMarker(t.ref) + "\n\n<!-- aaso turn: " + t.id + " -->"
}

var refPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// ValidRef reports whether ref can mark a text in the transcript.
func ValidRef(ref string) bool { return refPattern.MatchString(ref) }

// refMarker puts the caller's id of a text into the transcript, so that a later run knows it
// already has that text.
func refMarker(ref string) string {
	if !refPattern.MatchString(ref) {
		return ""
	}
	return "\n\n<!-- aaso message: " + ref + " -->"
}

func (s *Session) onToolDone(_ context.Context, p hooks.Payload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windowLocked(p)
	s.startedLocked(p)
	s.dialogOpen = false
	return nil
}

// onSubagentStop tells the window of a subagent that used no tool. It fires for Claude's internal
// agents too, which have no type.
func (s *Session) onSubagentStop(_ context.Context, p hooks.Payload) error {
	if p.AgentID == "" || p.AgentType == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windowLocked(p)
	return nil
}

func (s *Session) flushTranscript() {
	s.mu.Lock()
	tail := s.tail
	s.mu.Unlock()
	if tail != nil {
		tail.Flush()
	}
}

// awaitReply flushes the transcript until it holds the reply the Stop hook reports: claude
// writes the file behind its hooks. It returns the reply when it gave up, else "".
func (s *Session) awaitReply(reply string) string {
	reply = strings.TrimSpace(s.cfg.Redactor.Redact(reply))
	for deadline := time.Now().Add(replyWait); ; time.Sleep(s.cfg.Timings.TranscriptPoll) {
		s.flushTranscript()
		s.mu.Lock()
		missing := reply != "" && s.cur != nil &&
			(s.cur.lastText == "" || !strings.HasSuffix(reply, strings.TrimSpace(s.cur.lastText)))
		s.mu.Unlock()
		switch {
		case !missing:
			return ""
		case time.Now().After(deadline):
			return reply
		}
	}
}

// AwaitReply waits, outside the Stop hook, until the transcript holds the reply that hook
// reported: claude may write it only later, and never once it is ended.
func (s *Session) AwaitReply(ctx context.Context) error {
	for {
		s.flushTranscript()
		s.mu.Lock()
		owed := s.owed
		s.mu.Unlock()
		if owed == "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return ErrDead
		case <-time.After(s.cfg.Timings.TranscriptPoll):
		}
	}
}

func (s *Session) onStop(_ context.Context, p hooks.Payload) error {
	owed := s.awaitReply(p.LastAssistantMessage) // deliver the turn's records before it ends
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windowLocked(p) // before the turn's end sends the last usage
	if p.SessionID == "" || p.SessionID == s.knownSID() {
		s.listedLocked(p)
	}
	t := s.stoppedTurnLocked(p)
	if t == nil {
		return nil
	}
	final := p.LastAssistantMessage
	if final == "" {
		final = t.lastText
	}
	s.owed = owed
	s.endTurnLocked(t, outCompleted, s.cfg.Redactor.Redact(final), "")
	return nil
}

// stoppedTurnLocked is the running turn when the Stop or StopFailure hook p is about it.
func (s *Session) stoppedTurnLocked(p hooks.Payload) *turn {
	t := s.cur
	switch {
	case t == nil:
	case p.SessionID != "" && p.SessionID != s.knownSID():
		slog.Info("ignoring stop of another session", "claude_session", p.SessionID)
	case s.lastMarker != "" && s.lastMarker != t.id:
		slog.Info("ignoring stale stop", "marker", s.lastMarker, "turn", t.id)
	default:
		return t
	}
	return nil
}

func (s *Session) onStopFailure(_ context.Context, p hooks.Payload) error {
	s.flushTranscript()
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.stoppedTurnLocked(p)
	if t == nil {
		return nil
	}
	reason := p.Error
	for _, detail := range []string{p.ErrorDetails, p.LastAssistantMessage} {
		if detail != "" {
			reason += ": " + detail
		}
	}
	s.endTurnLocked(t, outFailed, "", s.cfg.Redactor.Redact(reason))
	return nil
}

// onInterrupt ends the turn Interrupt() is waiting on. An interrupt before any reply writes no
// transcript line, so this hook is all that reports it.
func (s *Session) onInterrupt(_ context.Context, p hooks.Payload) error {
	s.flushTranscript()
	s.mu.Lock()
	defer s.mu.Unlock()
	if pend := s.pending; pend != nil && pend.turn == s.cur && (p.SessionID == "" || p.SessionID == s.knownSID()) {
		s.endTurnLocked(pend.turn, pend.how, "", pend.reason)
		pend.seenOnce.Do(func() { close(pend.seen) })
	}
	return nil
}

// --- transcript ---

func (s *Session) onTranscript(records []transcript.Event) {
	for _, ev := range records {
		s.read.Add(1)
		if ev.Kind == transcript.ToolResult {
			s.wholeOutput(&ev)
		}
		s.mu.Lock()
		if t := s.cur; t != nil && t.shell != "" && ev.Meta && !ev.Sidechain && t.covers(ev) &&
			strings.HasPrefix(ev.Text, "<local-command-caveat>") {
			t.quiet = true
		}
		// Records of subagents and those claude wrote itself are logged and nothing else.
		if ev.Sidechain || ev.Meta {
			s.logLocked(ev)
		} else {
			s.recordLocked(ev)
		}
		s.mu.Unlock()
	}
}

// recordLocked lets a record of the main conversation act on the turn, then logs it.
func (s *Session) recordLocked(ev transcript.Event) {
	switch ev.Kind {
	case transcript.AssistantText, transcript.Thinking, transcript.ToolUse:
		// Claude speaks with no turn running: it started one itself. A record older than
		// the last turn's end is only that turn's late line.
		if s.cur == nil && ev.Time.After(s.idleSince) {
			s.startSelfTurnLocked()
		}
		// A late line of an earlier turn says nothing about this one.
		if s.cur != nil && s.cur.covers(ev) {
			s.answeredLocked(s.cur)
		}
	case transcript.CommandOutput:
		if t := s.cur; t != nil && t.command != "" && t.covers(ev) {
			s.endTurnLocked(t, outCompleted, "", "")
		}
	}
	switch ev.Kind {
	case transcript.UserPrompt:
		if ev.TurnMarker != "" {
			s.lastMarker = ev.TurnMarker
		}
		s.markersReadLocked(ev)
		s.messageReadLocked(ev.MessageMarker)
	case transcript.AssistantText:
		if s.cur != nil {
			s.cur.lastText = ev.Text
		}
		if ev.Truncated || strings.HasSuffix(s.owed, strings.TrimSpace(ev.Text)) {
			s.owed = ""
		}
	case transcript.ToolResult:
		s.dialogOpen = false
	}
	s.logLocked(ev)
	if ev.Kind == transcript.UserPrompt {
		s.shellRecordLocked(ev)
	}
	if ev.Kind == transcript.Interrupted {
		s.dialogOpen = false
		// A line written late belongs to a turn that already ended.
		if s.cur == nil || s.cur.covers(ev) {
			s.onInterruptLineLocked()
		}
	}
}

// shellRecordLocked: claude writes the records of a shell command once it is over. They carry
// no marker, so they confirm the text of the running turn.
func (s *Session) shellRecordLocked(ev transcript.Event) {
	t := s.cur
	if t == nil || t.shell == "" || !t.covers(ev) {
		return
	}
	switch {
	case strings.HasPrefix(ev.Text, "<bash-input>"):
		s.answeredLocked(t)
		if t.ref != "" {
			s.emit(Event{Type: EventMarkerRead, MessageID: t.ref, TurnID: t.id})
		}
	case t.quiet && strings.HasPrefix(ev.Text, "<bash-stdout>"):
		s.endTurnLocked(t, outCompleted, "", "")
	}
}

// covers reports whether the record was made since t started; one without a time counts.
func (t *turn) covers(ev transcript.Event) bool {
	return ev.Time.IsZero() || !ev.Time.Before(t.started.Truncate(time.Millisecond))
}

// markersReadLocked reports what a recorded prompt holds.
func (s *Session) markersReadLocked(ev transcript.Event) {
	ids := ev.MarkerIDs
	if name, ref := s.command[0], s.command[1]; ref != "" && strings.Contains(ev.Text, "<command-name>/"+name+"</command-name>") {
		ids, s.command = append(ids, ref), [2]string{}
	}
	var turnID string
	if s.cur != nil {
		turnID = s.cur.id
	}
	for _, id := range ids {
		s.emit(Event{Type: EventMarkerRead, MessageID: id, TurnID: turnID})
	}
}

// messageReadLocked: the transcript shows the marker of a message typed into a turn. Read while a
// turn runs, the model took it within that turn. Read on a ready session, Claude ran it as a turn
// of its own after the turn it was typed into ended: it becomes the running turn, so the next Stop
// completes it.
func (s *Session) messageReadLocked(id string) {
	m := s.queued[id]
	if id == "" || m == nil || m.delivered || m.dropped {
		return
	}
	switch {
	case s.cur != nil:
		m.delivered = true
		delete(s.queued, id)
		s.cur.messages = append(s.cur.messages, id)
		s.cur.joined = s.cur.joined || !nudge(m.ref)
		s.emit(Event{Type: events.MessageDelivered, MessageID: m.id, TurnID: s.cur.id})
	case s.state == StateReady:
		m.delivered = true
		delete(s.queued, id)
		t := s.startTurnLocked(m.text)
		t.ref = m.ref
		t.messages = append(t.messages, id)
		s.lastMarker = t.id // the Stop of this turn names it by this marker
		s.emit(Event{Type: events.MessageDelivered, MessageID: m.id, TurnID: t.id, NewTurn: true})
		s.emit(Event{Type: events.TurnStarted, TurnID: t.id, Source: sourceOf(t.ref, SourceUser)})
	}
}

// onInterruptLineLocked: the transcript shows an interrupt. A pending Interrupt() ends the turn
// itself; otherwise the turn ends here.
func (s *Session) onInterruptLineLocked() {
	t := s.cur
	if t == nil {
		return
	}
	if p := s.pending; p != nil && p.turn == t {
		// End the turn now: what claude runs next (a queued message) must not be read into it.
		s.endTurnLocked(t, p.how, "", p.reason)
		p.seenOnce.Do(func() { close(p.seen) })
		return
	}
	s.endTurnLocked(t, outInterrupted, "", "")
}

// --- turns ---

// endTurnLocked finishes t and emits the dropped messages, then the turn's own event. Claude sends
// what is still queued when a turn ends, so the messages typed into t stay (their marker may still
// be read as a turn of its own); those of earlier turns never reached the model and are dropped.
func (s *Session) endTurnLocked(t *turn, how outcome, final, reason string) {
	if t.ended {
		return
	}
	t.ended = true
	if t.timer != nil {
		t.timer.Stop()
	}
	if t.local != nil {
		t.local.Stop()
	}
	s.idleSince = time.Now()
	s.retired[t.id] = true
	for _, id := range t.messages {
		s.retired[id] = true
	}
	if s.cur == t {
		s.cur = nil
	}
	if s.state == StateBusy {
		s.state = StateReady
	}
	s.dialogOpen = false
	s.closeUsageLocked("", "")
	dropReason := "not_delivered"
	if reason == "claude_exited" || reason == "session_stopped" {
		dropReason = reason
	}
	for id, m := range s.queued {
		if m.turn != t && !m.delivered && !m.dropped {
			m.dropped = true
			delete(s.queued, id)
			s.retired[id] = true
			s.emit(Event{Type: events.MessageDropped, MessageID: m.id, TurnID: m.turn.id, Reason: dropReason})
		}
	}
	s.awaitQueuedLocked(t)
	took := time.Since(t.started).Milliseconds()
	end := Event{Type: events.TurnFailed, TurnID: t.id, Reason: reason, DurationMS: &took}
	switch how {
	case outCompleted:
		end = Event{Type: events.TurnCompleted, TurnID: t.id, Text: final, DurationMS: &took}
	case outInterrupted:
		end = Event{Type: events.TurnInterrupted, TurnID: t.id, DurationMS: &took}
	}
	s.emit(end)
	if how == outInterrupted || reason == "claude_exited" || reason == "session_stopped" {
		s.self = selfState{}
		return
	}
	s.selfLocked()
}

// awaitQueuedLocked gives up the messages typed into t that claude still has not recorded a while
// after its end, if the session is idle then: no later turn would show that they are gone, and
// nobody sends them again before they are dropped. A later turn drops them when it ends.
func (s *Session) awaitQueuedLocked(t *turn) {
	unread := func(m *message) bool { return m.turn == t && !m.delivered && !m.dropped }
	if !slices.ContainsFunc(slices.Collect(maps.Values(s.queued)), unread) {
		return
	}
	time.AfterFunc(s.cfg.Timings.QueuedWait, func() {
		s.flushTranscript()
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.state != StateReady || s.cur != nil {
			return
		}
		for id, m := range s.queued {
			if unread(m) {
				m.dropped = true
				delete(s.queued, id)
				s.retired[id] = true // it is not to run beside the one sent again
				s.emit(Event{Type: events.MessageDropped, MessageID: id, TurnID: t.id, Reason: "not_delivered"})
			}
		}
		s.selfLocked() // a command may have waited for these messages
	})
}

// dropMessagesLocked gives up on every message not read yet and emits their events.
func (s *Session) dropMessagesLocked(reason string) {
	for id, m := range s.queued {
		if !m.delivered && !m.dropped {
			m.dropped = true
			s.emit(Event{Type: events.MessageDropped, MessageID: m.id, TurnID: m.turn.id, Reason: reason})
		}
		delete(s.queued, id)
	}
}

// startSelfTurnLocked tracks a turn claude started on a ready session.
func (s *Session) startSelfTurnLocked() {
	if s.state != StateReady || s.cur != nil {
		return
	}
	t := s.startTurnLocked("")
	s.lastMarker = t.id // its prompt carries no marker: keeps its Stop from looking stale
	s.emit(Event{Type: events.TurnStarted, TurnID: t.id, Source: SourceSelf})
}

func (s *Session) answeredLocked(t *turn) {
	t.answered = true
	if t.local != nil {
		t.local.Stop()
	}
}

// awaitCommand ends a slash command turn that claude gives no sign of working on: its own
// commands run no hook and write no reply.
func (s *Session) awaitCommand(t *turn) {
	wait := s.cfg.Timings.LocalCommandWait
	if t.command == "compact" {
		wait = max(wait, compactWait)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur != t || t.answered {
		return
	}
	t.local = time.AfterFunc(wait, func() {
		s.mu.Lock()
		if s.cur != t || t.answered {
			s.mu.Unlock()
			return
		}
		proc := s.proc
		s.mu.Unlock()
		// /cost, /model and the like open a panel that would swallow the next prompt, so it is
		// closed before the turn ends and the next one is typed. ESC at an idle prompt does
		// nothing, but it would cancel a running /compact.
		if t.command != "compact" {
			waiting := func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.cur == t && !t.answered
			}
			if sent, _ := proc.Escape(waiting); sent {
				time.Sleep(s.cfg.Timings.ClearGap)
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.cur == t && !t.answered {
			s.endTurnLocked(t, outCompleted, "", "")
		}
	})
}

// beginTurn takes the slot for text. The caller then types it.
func (s *Session) beginTurn(text, ref string) (*turn, error) {
	if Blocked(text) {
		return nil, ErrSlashCommand
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.selfBusyLocked():
		return nil, ErrSelfCommand
	case s.state == StateBusy || s.cur != nil:
		return nil, ErrBusy
	case s.state != StateReady:
		return nil, ErrNotReady
	}
	return s.beginLocked(text, ref, SourceUser), nil
}

// beginLocked takes the free slot for a turn typing text.
func (s *Session) beginLocked(text, ref, source string) *turn {
	t := s.startTurnLocked(text)
	t.ref = ref
	if name, _, ok := SlashCommand(text); ok {
		t.command = strings.ToLower(name)
		s.command = [2]string{name, ref}
		s.lastMarker = t.id // no marker is typed: it would become the command's argument
	}
	if t.shell = ShellCommand(text); t.shell != "" {
		s.lastMarker = t.id // no marker is typed here either
	}
	// Claude may not record a slash command: only then does the turn carry the text.
	s.emit(Event{Type: events.TurnStarted, TurnID: t.id, Text: t.commandText(), Source: sourceOf(ref, source)})
	return t
}

func nudge(ref string) bool { return strings.HasPrefix(ref, events.NudgeMessageID) }

// sourceOf is who started the turn of the text ref.
func sourceOf(ref, source string) string {
	if nudge(ref) {
		return SourceNudge
	}
	return source
}

// NudgeState is what a nudge to compact goes by. ok is false while the context is unknown or
// nothing may be typed: a dialog, an unread message, a self-command or a command in the turn.
func (s *Session) NudgeState() (tokens, compactions int, running, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	up := s.state == StateReady && s.cur == nil || s.state == StateBusy && s.cur != nil
	ok = up && s.context > 0 && !s.dialogOpen && len(s.queued) == 0 && !s.self.owed && s.self.typing == nil &&
		(s.cur == nil || s.cur.command == "" && s.cur.shell == "")
	return s.context, s.compactions, s.cur != nil, ok
}

func (t *turn) commandText() string {
	if t.command == "" {
		return ""
	}
	return t.text
}

// startTurnLocked makes a new turn for text the running one.
func (s *Session) startTurnLocked(text string) *turn {
	t := &turn{id: newID("turn"), text: text, typed: pty.Squash(text), started: time.Now()}
	s.cur = t
	s.state = StateBusy
	if max := s.cfg.Timings.TurnMax; max > 0 {
		t.timer = time.AfterFunc(max, func() {
			slog.Warn("turn exceeded its maximum duration", "turn", t.id)
			_ = s.interrupt(context.Background(), t, outFailed, "turn_max_duration")
		})
	}
	return t
}

func (s *Session) isCurrent(t *turn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur == t && s.state == StateBusy
}

// Submit starts a turn with prompt and returns its id once the prompt is typed. It fails with
// ErrNotReady unless the session is ready, ErrBusy while a turn runs and ErrSlashCommand for a
// blocked command.
func (s *Session) Submit(prompt string) (string, error) {
	return s.submit(prompt, "")
}

func (s *Session) submit(prompt, ref string) (string, error) {
	t, err := s.beginTurn(prompt, ref)
	if err != nil {
		return "", err
	}
	if err := s.typeTurn(t); err != nil {
		return "", err
	}
	return t.id, nil
}

// typeTurn types the text of the turn that holds the slot.
func (s *Session) typeTurn(t *turn) error {
	s.mu.Lock()
	proc, menu := s.proc, s.menuAhead
	s.menuAhead = false
	s.mu.Unlock()
	if menu {
		if sent, _ := proc.Escape(nil); sent {
			time.Sleep(s.cfg.Timings.ClearGap) // an ESC glued to the paste reads as a key chord
		}
	}
	if _, err := proc.SendPrompt(t.typedPrompt(), pty.KeyEnter, func() bool { return s.isCurrent(t) }); err != nil {
		s.mu.Lock()
		s.endTurnLocked(t, outFailed, "", "claude_exited")
		s.mu.Unlock()
		return ErrDead
	}
	s.mu.Lock()
	if s.self.typing == t {
		s.self.typing = nil
	}
	s.mu.Unlock()
	if t.command != "" {
		s.awaitCommand(t)
	}
	return nil
}

// Delivery says what Deliver did.
type Delivery struct {
	TurnID    string
	MessageID string // empty when the text started a new turn
	NewTurn   bool
	Queued    bool // a slash command typed into the turn: no further event follows it
}

// Deliver types text into the running turn. On the regular lane Claude queues it to the next tool
// boundary, on the interrupt lane it hands it over now. Delivery is confirmed later by
// events.MessageDelivered, or events.MessageDropped when the turn ends first. On a ready session with
// no turn the text starts a new one. A real dialog (permission prompt, question, usage limit)
// refuses delivery with ErrDialogOpen.
func (s *Session) Deliver(text string, lane Lane) (Delivery, error) {
	return s.deliver("", "", text, lane)
}

// DeliverRef is Deliver with the caller's id of the text, kept in the transcript.
func (s *Session) DeliverRef(ref, text string, lane Lane) (Delivery, error) {
	return s.deliver("", ref, text, lane)
}

// DeliverInto types text into the running turn turnID and never starts a turn: it fails with
// ErrNoTurn when that turn is not the running one (it ended, or a later one runs).
func (s *Session) DeliverInto(turnID, text string, lane Lane) (Delivery, error) {
	if turnID == "" {
		return Delivery{}, ErrNoTurn
	}
	return s.deliver(turnID, "", text, lane)
}

// deliver is Deliver; a non-empty turnID restricts it to that running turn.
func (s *Session) deliver(turnID, ref, text string, lane Lane) (Delivery, error) {
	if lane != LaneRegular && lane != LaneInterrupt {
		return Delivery{}, ErrBadLane
	}
	if Blocked(text) {
		return Delivery{}, ErrSlashCommand
	}
	_, _, slash := SlashCommand(text)
	shell := ShellCommand(text)
	command := slash || shell != ""
	s.mu.Lock()
	if turnID != "" && (s.cur == nil || s.cur.id != turnID) {
		s.mu.Unlock()
		return Delivery{}, ErrNoTurn
	}
	if s.selfBusyLocked() {
		s.mu.Unlock()
		return Delivery{}, ErrSelfCommand
	}
	if s.state == StateReady && s.cur == nil {
		s.mu.Unlock()
		id, err := s.submit(text, ref)
		return Delivery{TurnID: id, NewTurn: true}, err
	}
	t := s.cur
	switch {
	case t == nil || s.state != StateBusy:
		s.mu.Unlock()
		return Delivery{}, ErrNotReady
	case s.dialogOpen:
		s.mu.Unlock()
		return Delivery{}, ErrDialogOpen
	}
	m := &message{id: newID("msg"), text: text, turn: t, ref: ref}
	if !command {
		s.queued[m.id] = m
	}
	t.typed += pty.Squash(text)
	proc := s.proc
	s.mu.Unlock()

	key := pty.KeyEnter
	if lane == LaneInterrupt {
		key = pty.KeyCtrlEnter
	}
	guard := func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.cur == t && s.state == StateBusy && !s.dialogOpen
	}
	typed := cmp.Or(shell, text)
	if !command {
		typed = shellSafe(text) + refMarker(ref) + "\n\n<!-- aaso message: " + m.id + " -->"
	}
	ok, err := proc.SendPrompt(typed, key, guard)
	if err != nil || !ok {
		s.mu.Lock()
		delete(s.queued, m.id)
		s.retired[m.id] = true // it may still be in the box
		still, dialog := s.cur == t, s.dialogOpen
		s.selfLocked() // a command may have waited for this message
		s.mu.Unlock()
		switch {
		case err != nil:
			return Delivery{}, ErrDead
		case still && dialog:
			return Delivery{}, ErrDialogOpen
		default:
			return Delivery{}, ErrBusy
		}
	}
	if command { // claude shows no marker for it: nothing tells whether or when it ran
		if slash { // the ESC before the next prompt would end a running shell command
			s.mu.Lock()
			s.menuAhead = true
			s.mu.Unlock()
		}
		s.emit(Event{Type: events.MessageQueued, MessageID: m.id, TurnID: t.id, Text: text})
	}
	return Delivery{TurnID: t.id, MessageID: m.id, Queued: command}, nil
}

// Interrupt interrupts the running turn: one ESC, then up to InterruptSettle for the transcript
// interrupt line, then a second ESC (none for a shell command cut short). The turn ends as interrupted either way (Claude runs no Stop
// hook for an interrupted turn). It returns ErrNoTurn when no turn runs.
func (s *Session) Interrupt(ctx context.Context) error {
	s.mu.Lock()
	t := s.cur
	s.mu.Unlock()
	if t == nil {
		return ErrNoTurn
	}
	return s.interrupt(ctx, t, outInterrupted, "")
}

func (s *Session) interrupt(ctx context.Context, t *turn, how outcome, reason string) error {
	s.mu.Lock()
	if s.cur != t || s.state != StateBusy {
		s.mu.Unlock()
		return ErrNoTurn
	}
	if p := s.pending; p != nil && p.turn == t {
		s.mu.Unlock()
		select {
		case <-p.finished:
		case <-ctx.Done():
		}
		return nil
	}
	p := &pendingInterrupt{turn: t, seen: make(chan struct{}), finished: make(chan struct{}), how: how, reason: reason}
	s.pending = p
	proc := s.proc
	settle := s.cfg.Timings.InterruptSettle
	cut := t.shell != "" && !t.answered
	if cut {
		settle = s.cfg.Timings.EscSpacing // claude writes no line for a shell command cut short
	}
	s.mu.Unlock()

	guard := func() bool { return s.isCurrent(t) }
	if _, err := proc.Escape(guard); err == nil {
		select {
		case <-p.seen:
		case <-time.After(settle):
			if !cut { // claude runs a message queued behind the command at once: a second ESC would hit it
				slog.Warn("no interrupt line, sending a second ESC", "turn", t.id)
				_, _ = proc.Escape(guard)
			}
		case <-ctx.Done():
		}
	}
	s.flushTranscript()
	s.mu.Lock()
	s.endTurnLocked(t, how, "", reason)
	if s.pending == p {
		s.pending = nil
	}
	s.mu.Unlock()
	close(p.finished)
	return nil
}

// DialogOpen reports whether a real dialog holds the running turn: nothing may be typed.
func (s *Session) DialogOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialogOpen
}

// Stop closes claude, ends the running turn (failed, session_stopped) and stops the session.
func (s *Session) Stop() {
	s.flushTranscript()
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		<-s.done
		return
	}
	s.stopping = true
	s.state = StateStopping
	proc := s.proc
	s.mu.Unlock()
	if proc != nil {
		proc.Close(s.cfg.Timings.KillGrace)
	}
	s.tailOnce.Do(func() { close(s.tailStop) })
	s.drain() // what claude wrote while it ended
	s.mu.Lock()
	if t := s.cur; t != nil {
		s.endTurnLocked(t, outFailed, "", "session_stopped")
	}
	s.dropMessagesLocked("session_stopped")
	s.state = StateStopped
	s.mu.Unlock()
	s.finish()
	s.disp.close()
}
