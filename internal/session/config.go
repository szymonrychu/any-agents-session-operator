package session

import (
	"errors"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

// Timings are the delays of the session; zero values take the defaults. Tests shorten them.
type Timings struct {
	Poll            time.Duration // boot poll of the screen (150ms)
	DialogDelay     time.Duration // wait before answering a boot dialog (600ms)
	KeyGap          time.Duration // between Down and CR of a dialog answer (250ms)
	MinBoot         time.Duration // never ready before this (4s)
	IdleReady       time.Duration // ready after this long without output (1.5s)
	BootTimeout     time.Duration // one launch's boot limit (60s)
	SubmitDelay     time.Duration // paste to submit key (400ms)
	ClearGap        time.Duration // ctrl+l to the next paste (250ms)
	EscSpacing      time.Duration // between two ESCs (1s)
	InterruptSettle time.Duration // wait for the transcript interrupt line before a second ESC (20s)
	TurnMax         time.Duration // a turn running longer is interrupted and failed (0: never)
	TranscriptPoll  time.Duration // transcript tail poll (200ms)
	KillGrace       time.Duration // SIGTERM to SIGKILL when closing claude (5s)
	// LocalCommandWait ends a slash command turn claude shows no sign of working on (10s).
	LocalCommandWait time.Duration
	// QueuedWait is how long after its turn claude may take to record a message typed into
	// it, before an idle session gives the message up (10s).
	QueuedWait time.Duration
}

func (t Timings) withDefaults() Timings {
	set := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	set(&t.Poll, 150*time.Millisecond)
	set(&t.DialogDelay, 600*time.Millisecond)
	set(&t.KeyGap, 250*time.Millisecond)
	set(&t.MinBoot, 4*time.Second)
	set(&t.IdleReady, 1500*time.Millisecond)
	set(&t.BootTimeout, 60*time.Second)
	set(&t.SubmitDelay, 400*time.Millisecond)
	set(&t.ClearGap, 250*time.Millisecond)
	set(&t.EscSpacing, time.Second)
	set(&t.InterruptSettle, 20*time.Second)
	set(&t.TranscriptPoll, 200*time.Millisecond)
	set(&t.KillGrace, 5*time.Second)
	set(&t.LocalCommandWait, 10*time.Second)
	set(&t.QueuedWait, 10*time.Second)
	return t
}

// Screen strings of Claude Code 2.1.x. They are matched ignoring whitespace and case.
var (
	// DefaultDialogs are boot dialogs answered with Down then CR, once per boot.
	DefaultDialogs = []string{
		"Bypass Permissions mode",
		"Is this a project you created or one you trust",
		"Make auto mode your default permission mode",
	}
	// DefaultReadyMarkers on screen mean the prompt is up.
	DefaultReadyMarkers = []string{"? for shortcuts", "bypass permissions on", "auto mode on"}
	// DefaultFatalPatterns fail the running turn.
	DefaultFatalPatterns = []string{
		"API Error: 401", "API Error: 403", "Please run /login",
		"Credit balance is too low", "OAuth token has expired",
	}
	// DefaultDialogPatterns mean a real dialog (permission prompt, question, usage limit) is
	// open and nothing may be typed.
	DefaultDialogPatterns = []string{
		"Do you want to proceed?", "Enter to select", "usage limit reached", "Press enter to continue",
	}
)

// Config describes one session.
type Config struct {
	// Claude is the binary (default "claude").
	Claude string
	Model  string
	// SessionID is Claude's session id: --session-id on the first launch, --resume once the
	// transcript exists.
	SessionID string
	// Resume makes the first launch resume SessionID, failing when there is no such conversation.
	Resume bool
	// ExtraArgs follow the session flags: --settings, --mcp-config, --append-system-prompt-file,
	// --agents, --plugin-dir, --strict-mcp-config, --setting-sources. Never -p.
	ExtraArgs []string
	// Env is the whole child environment (nothing else is inherited); the session adds
	// TERM=xterm-256color, CLAUDE_CONFIG_DIR and CLAUDE_CODE_PROJECT_DIR_NAME.
	Env       []string
	Workdir   string
	ConfigDir string
	// ProjectDirName pins the transcript project dir (default "workdir").
	ProjectDirName string

	// Hooks is the server Claude's settings point at; the session observes it.
	Hooks    *hooks.Server
	Listener Listener
	Redactor *redact.Redactor

	Dialogs        []string // default DefaultDialogs
	ReadyMarkers   []string
	FatalPatterns  []string
	DialogPatterns []string
	// MaxRestarts is how often a crashed claude is relaunched (default 3, negative: never).
	MaxRestarts int
	Timings     Timings
}

func (c *Config) validate() error {
	if c.SessionID == "" {
		return errors.New("session: SessionID is required")
	}
	if c.ConfigDir == "" || c.Workdir == "" {
		return errors.New("session: ConfigDir and Workdir are required")
	}
	if c.Claude == "" {
		c.Claude = "claude"
	}
	if c.ProjectDirName == "" {
		c.ProjectDirName = "workdir"
	}
	if c.Dialogs == nil {
		c.Dialogs = DefaultDialogs
	}
	if c.ReadyMarkers == nil {
		c.ReadyMarkers = DefaultReadyMarkers
	}
	if c.FatalPatterns == nil {
		c.FatalPatterns = DefaultFatalPatterns
	}
	if c.DialogPatterns == nil {
		c.DialogPatterns = DefaultDialogPatterns
	}
	switch {
	case c.MaxRestarts == 0:
		c.MaxRestarts = 3
	case c.MaxRestarts < 0:
		c.MaxRestarts = 0
	}
	c.Timings = c.Timings.withDefaults()
	return nil
}
