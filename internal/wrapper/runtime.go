package wrapper

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/settings"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	deliverRetry    = 100 * time.Millisecond
	deliverAttempts = 50
	maxIdleTick     = time.Second
	// statusDelay is how long after the last event the status line may still run: claude waits
	// 300 ms after an answer before it does.
	statusDelay = time.Second
	// commandGrace is how long the record of a slash command may follow the end of its turn.
	commandGrace = 2 * time.Second
	// unreadyLogWait is how long a run that never became ready waits for POST /v1/saved: its
	// pod is not followed, so nobody will send it.
	unreadyLogWait = 5 * time.Second
)

// Exit codes of the process, see README.md.
const (
	ExitClaudeDied   = wrapperclient.ExitClaudeDied
	ExitBootFailed   = wrapperclient.ExitBootFailed
	ExitNeverStarted = wrapperclient.ExitNeverStarted
	ExitInterrupted  = wrapperclient.ExitInterrupted
)

// Reasons of a close the operator asked for.
const (
	reasonIdle      = "idle_timeout"
	reasonSelfClose = "self_close"
)

var (
	errExiting    = errors.New("exiting")
	errNotReady   = errors.New("not_ready")
	errNotStarted = errors.New("not_started")
	errStarted    = errors.New("already_started")
	errBusy       = errors.New("busy")
)

// message is one accepted message id. done is closed once it was typed or failed, settled once
// its state is known or no proof can come any more. The state may still turn confirmed later.
type message struct {
	done    chan struct{}
	settled chan struct{}
	turnID  string
	err     error
	state   string
	newTurn bool // it was typed as a turn of its own
	command bool // a slash or shell command: claude records only some
}

func (m *message) settle() {
	if !closed(m.settled) {
		close(m.settled)
	}
}

// ending is how a turn ended.
type ending struct {
	kind   events.Type
	reason string
}

// Runtime owns the one Claude session of the process.
type Runtime struct {
	cfg      Config
	hooks    *hooks.Server
	redactor *redact.Redactor
	broker   *broker
	dir      string // the --settings file
	dead     chan struct{}
	deadOnce sync.Once
	closing  chan struct{} // closed by POST /v1/close

	mu       sync.Mutex // decides what is accepted, atomically with exiting
	sess     *session.Session
	booted   chan struct{} // closed once the boot is over
	exiting  bool
	failed   bool
	ready    bool // claude was ready once
	inflight int
	activity time.Time
	// quiet is the activity as it was before a nudge, while nothing but the nudge, its answer
	// and its /compact happened since: it then counts instead of activity.
	quiet    *time.Time
	rested   time.Time // the end of the last turn, for the nudges
	uploaded string    // session id of the uploaded transcript
	stopBoot context.CancelFunc
	messages map[string]*message
	ended    map[string]ending // turns that are over, by id
	empty    string            // session id of an uploaded transcript without a conversation

	wish        *string // set by self_close: the explanation
	closeReason string  // set before closing is closed
	tools       *http.Server
	toolsURL    string

	saved     chan struct{} // closed by POST /v1/saved after the last event
	savedOnce sync.Once

	sendMu     sync.Mutex        // one delivery at a time; guards messageIDs
	messageIDs map[string]string // session message id -> caller's id

	usage usageReport
}

// New prepares the hook server, the settings and claude's config dir. Claude starts on Start.
func New(cfg Config) (*Runtime, error) {
	if err := os.MkdirAll(cfg.Workdir, 0o755); err != nil {
		return nil, err
	}
	if err := settings.SeedClaudeJSON(cfg.ConfigDir, cfg.Workdir, lookup(cfg.Env, "ANTHROPIC_API_KEY")); err != nil {
		return nil, fmt.Errorf("seed claude config: %w", err)
	}
	dir, err := os.MkdirTemp("", "wrapper-")
	if err != nil {
		return nil, err
	}
	srv, err := hooks.NewServer(hooks.GenerateToken())
	if err != nil {
		return nil, fmt.Errorf("start hook server: %w", err)
	}
	if err := settings.Write(filepath.Join(dir, "settings.json"), srv, cfg.Usage != "", cfg.SelfCompaction != nil); err != nil {
		srv.Close()
		return nil, fmt.Errorf("write settings: %w", err)
	}
	r := &Runtime{
		cfg: cfg, hooks: srv, redactor: redact.FromEnv(cfg.Env), broker: newBroker(ringEvents, ringBytes),
		dir: dir, dead: make(chan struct{}), closing: make(chan struct{}), saved: make(chan struct{}), activity: time.Now(),
		messages: map[string]*message{}, messageIDs: map[string]string{}, ended: map[string]ending{},
		usage: usageReport{windows: map[string]events.UsageWindow{}},
	}
	if cfg.Usage != "" {
		srv.Handle(hooks.StatusLine, r.onStatus)
	}
	if cfg.SelfCommand != nil || cfg.SelfCompaction != nil || cfg.ChatURL != "" {
		if err := r.serveTools(); err != nil {
			r.Close()
			return nil, fmt.Errorf("start MCP server: %w", err)
		}
	}
	return r, nil
}

func lookup(env []string, name string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if len(env[i]) > len(name) && env[i][:len(name)+1] == name+"=" {
			return env[i][len(name)+1:]
		}
	}
	return ""
}

// Close releases the servers and the settings; call it after Run returned.
func (r *Runtime) Close() {
	if r.tools != nil {
		_ = r.tools.Close()
	}
	r.hooks.Close()
	_ = os.RemoveAll(r.dir)
}

// Run serves the session until ctx ends, it is closed, the start timeout passes or claude dies, then closes it within
// the grace period and returns the process exit code.
func (r *Runtime) Run(ctx context.Context) int {
	tick := maxIdleTick
	if r.cfg.StartTimeout > 0 {
		tick = min(tick, max(r.cfg.StartTimeout/10, time.Millisecond))
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	if r.cfg.SelfCompaction != nil {
		stop := make(chan struct{})
		defer close(stop)
		go r.nudges(stop)
	}
	reason := ""
	for reason == "" {
		select {
		case <-ctx.Done():
			reason = "signal"
		case <-r.dead:
			reason = "failed"
		case <-r.closing:
			reason = r.closeReason
		case <-ticker.C:
			reason = r.expired()
		}
	}
	from := time.Now()
	r.mu.Lock()
	r.exiting = true
	sess, booted, ready := r.sess, r.booted, r.ready
	interrupted := reason == "signal" && sess != nil &&
		(sess.State() == session.StateBusy || r.inflight > 0)
	if r.stopBoot != nil {
		r.stopBoot()
	}
	r.mu.Unlock()
	if sess != nil {
		sess.DropSelfCommands() // they would hold back the stop message
	}
	message := reason == "signal" && sess != nil && ready && r.cfg.StopMessage != ""
	until := r.cfg.budget(from, message)
	slog.Info("exiting", "reason", reason)
	r.broker.publish(events.Event{Type: events.RunClosing, Reason: reason})
	if sess != nil {
		if message {
			ctx, cancel := context.WithDeadline(context.Background(), until.message)
			if id, err := r.handover(ctx, sess); err != nil {
				slog.Warn("no handover", "message", id, "err", err)
			} else if err := sess.AwaitReply(ctx); err != nil {
				// Ending claude loses what it has not written yet.
				slog.Warn("the handover is not in the transcript", "message", id, "err", err)
			}
			cancel()
		}
		if reason == reasonSelfClose {
			// The reply that asked for the end may not be written yet.
			ctx, cancel := context.WithTimeout(context.Background(), time.Until(until.hooks)/4)
			if err := sess.AwaitReply(ctx); err != nil {
				slog.Warn("the last reply is not in the transcript", "err", err)
			}
			cancel()
		}
		if r.cfg.Usage != "" {
			r.awaitStatus(until.hooks)
		}
		// Half of what the hooks have left at most: claude may not hold them up.
		stopClaude(sess, booted, time.Until(until.hooks)/2)
		ctx, cancel := context.WithDeadline(context.Background(), until.hooks)
		_ = r.runHooks(ctx, phaseStop, []string{"AASO_STOP_REASON=" + reason}) // every hook reports itself
		cancel()
	}
	code, why := r.outcome(reason, interrupted)
	r.broker.publish(events.Event{Type: events.RunEnded, Reason: why, ExitCode: &code})
	wait := time.Until(until.log)
	if !ready {
		wait = min(wait, unreadyLogWait)
	}
	select {
	case <-r.saved:
	case <-time.After(wait):
	}
	r.broker.close()
	return code
}

// awaitStatus gives claude the time to run the status line after its last event, until at the
// latest: the report of the last answer is lost with claude.
func (r *Runtime) awaitStatus(until time.Time) {
	r.mu.Lock()
	last := r.activity
	r.mu.Unlock()
	time.Sleep(min(time.Until(last.Add(statusDelay)), time.Until(until)))
}

// outcome is the exit code and its reason, once claude has stopped.
func (r *Runtime) outcome(reason string, interrupted bool) (int, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.failed && !r.ready:
		return ExitBootFailed, "boot_failed"
	case r.failed:
		return ExitClaudeDied, "claude_died"
	case interrupted:
		return ExitInterrupted, "interrupted"
	case reason == "start_timeout":
		return ExitNeverStarted, reason
	}
	return 0, reason
}

// expired marks the runtime exiting when no start came in time and names it, else "".
func (r *Runtime) expired() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.idleLocked() // what runs now counts as activity, also once it ended
	if r.sess != nil || r.cfg.StartTimeout <= 0 || time.Since(r.activity) < r.cfg.StartTimeout {
		return ""
	}
	r.exiting = true
	return "start_timeout"
}

// idleLocked says for how long nothing has run; busy while a turn, a delivery, the boot or
// background work does. After self_close background work does not count. r.mu is held.
func (r *Runtime) idleLocked() (idle time.Duration, busy bool) {
	if r.sess == nil {
		return 0, false
	}
	if r.inflight > 0 || !closed(r.booted) || r.sess.State() == session.StateBusy ||
		(r.wish == nil && r.sess.Background(r.cfg.BackgroundMax) > 0) {
		r.activity = time.Now()
		if r.wish == nil && r.sess.Background(r.cfg.BackgroundMax) > 0 {
			r.quiet = nil
		}
		return 0, true
	}
	return time.Since(r.activeLocked()), false
}

// activeLocked is when something last happened that puts off the idle end. r.mu is held.
func (r *Runtime) activeLocked() time.Time {
	if r.quiet != nil {
		return *r.quiet
	}
	return r.activity
}

// closeIdle ends the run unless something runs; no message is accepted from then on.
func (r *Runtime) closeIdle() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sess == nil {
		return errNotStarted
	}
	if r.exiting {
		return nil
	}
	if _, busy := r.idleLocked(); busy {
		return errBusy
	}
	r.exiting = true
	r.closeReason = reasonIdle
	if r.wish != nil {
		r.closeReason = reasonSelfClose
	}
	close(r.closing)
	return nil
}

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (r *Runtime) fail() {
	r.mu.Lock()
	if !r.exiting {
		r.failed = true
	}
	r.mu.Unlock()
	r.deadOnce.Do(func() { close(r.dead) })
}

// OnEvent implements session.Listener.
func (r *Runtime) OnEvent(e session.Event) {
	if e.Type == session.EventMarkerRead {
		r.confirm(e.MessageID, e.TurnID)
		return
	}
	out := wireEvent(e)
	if e.MessageID != "" && (e.Type == events.MessageDelivered || e.Type == events.MessageDropped || e.Type == events.MessageQueued) {
		r.sendMu.Lock()
		out.MessageID = r.messageIDs[e.MessageID]
		r.sendMu.Unlock()
	}
	// The agent writes the records these come from, ids and names included.
	for _, field := range []*string{&out.Text, &out.Name, &out.ToolUseID, &out.AgentID, &out.ParentToolUseID,
		&out.ParentAgentID, &out.AgentType, &out.Description, &out.Model} {
		*field = r.redactor.Redact(*field)
	}
	r.mu.Lock()
	// Subagent files can be written by anyone for ever: they do not put off the idle end.
	if e.AgentID == "" {
		r.activity = time.Now()
	}
	first := e.Type == events.SessionStarted && !r.ready
	r.ready = r.ready || first
	if e.Type == events.TurnInterrupted {
		r.wish = nil
	}
	switch e.Type {
	case events.TurnStarted:
		// The turns of a nudge and of its /compact are no activity.
		if e.Source != session.SourceNudge && (e.Source != session.SourceSelf || !strings.HasPrefix(e.Text, "/compact")) {
			r.quiet = nil
		}
	case events.AgentToolUse:
		if e.AgentID == "" && e.ToolName != "mcp__"+toolsServer+"__self_command" {
			r.quiet = nil
		}
	case events.TurnInterrupted:
		r.quiet = nil
	}
	over := e.Type == events.TurnCompleted || e.Type == events.TurnFailed || e.Type == events.TurnInterrupted
	if first || over && r.quiet == nil {
		r.rested = time.Now()
	}
	r.mu.Unlock()
	r.broker.publish(out)
	switch e.Type {
	case events.MessageDropped:
		r.drop(out.MessageID)
	case events.TurnCompleted, events.TurnFailed, events.TurnInterrupted:
		r.turnOver(e.TurnID, ending{e.Type, out.Reason})
	}
	if first {
		r.broker.publish(events.Event{Type: events.RunReady, ClaudeSessionID: e.ClaudeSessionID})
	}
	if e.Type == events.SessionDead {
		r.fail()
	}
}

// confirm records that the transcript holds the message id.
func (r *Runtime) confirm(id, turnID string) {
	r.mu.Lock()
	m := r.messages[id]
	if m == nil || m.state == wrapperclient.MessageConfirmed {
		r.mu.Unlock()
		return
	}
	m.state = wrapperclient.MessageConfirmed
	m.settle()
	if m.turnID != "" {
		turnID = m.turnID
	}
	r.mu.Unlock()
	r.broker.publish(events.Event{Type: events.MessageConfirmed, MessageID: id, TurnID: turnID})
}

// drop gives up a message typed into a turn that claude never read.
func (r *Runtime) drop(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.messages[id]; m != nil && m.state != wrapperclient.MessageConfirmed {
		m.state = wrapperclient.MessageDropped
		m.settle()
	}
}

func (r *Runtime) turnOver(turnID string, how ending) {
	r.mu.Lock()
	r.ended[turnID] = how
	var lost []string
	for id, m := range r.messages {
		if m.turnID == turnID && r.overLocked(m) {
			lost = append(lost, id)
		}
	}
	r.mu.Unlock()
	for _, id := range lost {
		r.broker.publish(events.Event{Type: events.MessageDropped, MessageID: id, TurnID: turnID, Reason: how.reason})
	}
}

// overLocked settles a message whose own turn ended before claude recorded it. It reports a
// message to announce as dropped: the turn failed. An interrupted one is dropped silently,
// sending it again would undo the interrupt. r.mu is held.
func (r *Runtime) overLocked(m *message) bool {
	how, over := r.ended[m.turnID]
	if !over || !m.newTurn || m.state != wrapperclient.MessageTyped {
		return false
	}
	switch {
	case m.command:
		time.AfterFunc(commandGrace, func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			m.settle()
		})
	case how.kind == events.TurnCompleted: // the record is late
	default:
		m.state = wrapperclient.MessageDropped
		m.settle()
		return how.kind == events.TurnFailed
	}
	return false
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// start boots claude, resuming the conversation resume when set, and returns the session id at
// once.
func (r *Runtime) start(resume string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.exiting:
		return "", errExiting
	case r.sess != nil:
		return "", errStarted
	}
	id := resume
	if id == "" {
		id = newUUID()
	}
	args := []string{"--settings", filepath.Join(r.dir, "settings.json")}
	if path := r.mcpConfig(); path != "" {
		args = append(args, "--mcp-config", path)
	}
	// Claude resumes only a transcript that holds a conversation.
	resumed := resume != "" && resume != r.empty
	r.usage.mu.Lock()
	r.usage.baseline = resumed
	r.usage.mu.Unlock()
	timings := r.cfg.Timings
	timings.KillGrace = min(cmp.Or(timings.KillGrace, killGrace), cmp.Or(r.cfg.StopGrace, defaultStopGrace)/18)
	sess, err := session.New(session.Config{
		Claude: r.cfg.ClaudeBin, SessionID: id, Resume: resumed,
		ExtraArgs: args,
		Env:       r.cfg.Env, Workdir: r.cfg.Workdir, ConfigDir: r.cfg.ConfigDir, ProjectDirName: projectDir,
		Hooks: r.hooks, Listener: r, Redactor: r.redactor, Timings: timings,
		MaxRestarts: -1, // a dead claude ends the process
	})
	if err != nil {
		return "", err
	}
	if resume != "" {
		if err := r.loadSeen(resume); err != nil {
			return "", err
		}
	}
	r.sess, r.booted, r.activity = sess, make(chan struct{}), time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	r.stopBoot = cancel
	phase := phaseStart
	if resume != "" {
		phase = phaseResume
	}
	go r.boot(sess, r.booted, func() error { return r.prepare(ctx, phase) })
	return id, nil
}

func (r *Runtime) boot(sess *session.Session, booted chan struct{}, prepare func() error) {
	defer close(booted)
	err := prepare()
	if err == nil {
		err = sess.Start(context.Background()) // Stop ends it
	}
	var bootErr *session.BootError
	r.mu.Lock()
	r.activity = time.Now()
	stopping := r.exiting
	r.mu.Unlock()
	if err == nil || (errors.As(err, &bootErr) && bootErr.Code == "stopped") || (bootErr == nil && stopping) {
		return
	}
	if bootErr != nil {
		<-sess.Drained() // session_dead first
		// The error holds the screen, which may show prompts and answers.
		slog.Error("start failed", "code", bootErr.Code)
	} else {
		slog.Error("start failed", "err", r.redactor.Redact(err.Error()))
	}
	r.broker.publish(events.Event{Type: events.RunBootFailed, Reason: r.redactor.Redact(err.Error())})
	r.fail()
}

// loadSeen takes the ids in the transcript of the resumed conversation as confirmed: a second
// delivery of one is a duplicate. A message that never reached the transcript runs again. r.mu
// is held.
func (r *Runtime) loadSeen(resume string) error {
	path := transcript.Locate(r.cfg.ConfigDir, resume, projectDir)
	if path == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	done := make(chan struct{})
	close(done)
	return transcript.ReadMarkers(f, func(id string) {
		r.messages[id] = &message{done: done, settled: done, state: wrapperclient.MessageConfirmed}
	})
}

// deliver types text into the running turn or as a new one. id is the caller's message id, which
// marks the text in the transcript.
func (r *Runtime) deliver(sess *session.Session, id, text string, lane session.Lane) (session.Delivery, error) {
	r.sendMu.Lock()
	defer r.sendMu.Unlock()
	for attempt := 1; ; attempt++ {
		d, err := sess.DeliverRef(id, text, lane)
		if err == nil {
			if d.MessageID != "" {
				r.messageIDs[d.MessageID] = id
			}
			return d, nil
		}
		// A turn started or ended while the text was typed: try again.
		retry := errors.Is(err, session.ErrBusy) || errors.Is(err, session.ErrNotReady)
		if !retry || attempt >= deliverAttempts || sess.State() == session.StateStopping {
			return d, err
		}
		time.Sleep(deliverRetry)
	}
}

// send types message id once and waits for claude to record it. duplicate is true for an id
// accepted before, which is answered with its present state.
func (r *Runtime) send(ctx context.Context, id, text string, lane session.Lane) (d wrapperclient.Delivery, err error) {
	for {
		r.mu.Lock()
		switch {
		case r.exiting:
			r.mu.Unlock()
			return d, errExiting
		case r.sess == nil || !r.ready:
			r.mu.Unlock()
			return d, errNotReady
		}
		if m := r.messages[id]; m != nil {
			r.mu.Unlock()
			<-m.done
			if m.err != nil {
				continue // the first attempt failed: this one is new
			}
			return r.delivery(m, "duplicate"), nil
		}
		m := &message{done: make(chan struct{}), settled: make(chan struct{}), state: wrapperclient.MessageUnknown, command: session.Command(text)}
		r.messages[id] = m
		r.inflight++
		r.activity, r.rested, r.quiet = time.Now(), time.Now(), nil
		sess := r.sess
		r.mu.Unlock()

		typed, err := r.deliver(sess, id, text, lane)

		disposition, lost := "delivered", false
		r.mu.Lock()
		r.inflight--
		r.activity = time.Now()
		if err != nil {
			delete(r.messages, id)
			if r.exiting {
				err = errExiting
			}
		} else {
			m.turnID, m.newTurn = typed.TurnID, typed.NewTurn
			if m.state == wrapperclient.MessageUnknown {
				m.state = wrapperclient.MessageTyped
			}
			lost = r.overLocked(m)
		}
		m.err = err
		why := r.ended[m.turnID].reason
		r.mu.Unlock()
		close(m.done)
		switch {
		case err != nil:
			return d, err
		case lost:
			r.broker.publish(events.Event{Type: events.MessageDropped, MessageID: id, TurnID: typed.TurnID, Reason: why})
		case typed.NewTurn:
			disposition = "started"
		case typed.Queued:
			disposition = "queued"
		}
		// Claude records a text typed into a running turn when it gets to it: waiting would hold
		// back an interrupt. The caller looks the state up.
		if typed.NewTurn {
			select {
			case <-m.settled:
			case <-time.After(r.cfg.ConfirmTimeout):
			case <-ctx.Done():
			}
		}
		return r.delivery(m, disposition), nil
	}
}

func (r *Runtime) delivery(m *message, disposition string) wrapperclient.Delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return wrapperclient.Delivery{Disposition: disposition, TurnID: m.turnID,
		Confirmed: m.state == wrapperclient.MessageConfirmed, State: m.state}
}

// message is the present state of an id.
func (r *Runtime) message(id string) wrapperclient.MessageStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := wrapperclient.MessageStatus{ID: id, State: wrapperclient.MessageUnknown}
	if m := r.messages[id]; m != nil {
		out.State, out.TurnID = m.state, m.turnID
	}
	return out
}

func (r *Runtime) interrupt(ctx context.Context) error {
	r.mu.Lock()
	sess, exiting := r.sess, r.exiting
	if !exiting {
		r.activity, r.quiet = time.Now(), nil
	}
	r.mu.Unlock()
	switch {
	case exiting:
		return errExiting
	case sess == nil:
		return errNotStarted
	}
	return sess.Interrupt(ctx)
}

type status struct {
	Background      int       `json:"background"`
	State           string    `json:"state"`
	ClaudeSessionID string    `json:"claude_session_id"`
	TurnID          string    `json:"turn_id"`
	LastActivity    time.Time `json:"last_activity"`
	RunID           string    `json:"run_id"`
	LastSeq         uint64    `json:"last_seq"`
	ReadyOnce       bool      `json:"ready_once"`
	TranscriptBytes int64     `json:"transcript_bytes"`
	IdleMS          int64     `json:"idle_ms"`

	SelfClose *wrapperclient.SelfClose `json:"self_close,omitempty"`
}

func (r *Runtime) status() status {
	r.mu.Lock()
	defer r.mu.Unlock()
	idle, _ := r.idleLocked()
	s := status{State: "waiting", ClaudeSessionID: r.uploaded, LastActivity: r.activeLocked().UTC(),
		RunID: r.cfg.RunID, LastSeq: r.broker.lastSeq(), ReadyOnce: r.ready, IdleMS: idle.Milliseconds()}
	if r.sess != nil {
		s.ClaudeSessionID, s.TurnID = r.sess.ClaudeSessionID(), r.sess.TurnID()
		s.Background = r.sess.Background(r.cfg.BackgroundMax)
		switch r.sess.State() {
		case session.StateBooting:
			s.State = "starting"
		case session.StateBusy:
			s.State = "busy"
		default:
			s.State = "idle"
		}
	}
	if r.exiting {
		s.State = "exiting"
	}
	if r.wish != nil {
		s.SelfClose = &wrapperclient.SelfClose{Explanation: *r.wish}
	}
	return s
}
