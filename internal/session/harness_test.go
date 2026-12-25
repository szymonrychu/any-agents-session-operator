package session

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
	"github.com/szymonrychu/any-agents-session-operator/internal/settings"
	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakebin"
)

var fakeClaude string

func TestMain(m *testing.M) {
	path, cleanup, err := fakebin.Build()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fakeClaude = path
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// fastTimings keep the suite quick; the fake claude needs boot.min_seconds below MinBoot.
func fastTimings() Timings {
	return Timings{
		Poll: 20 * time.Millisecond, DialogDelay: 20 * time.Millisecond, KeyGap: 40 * time.Millisecond,
		MinBoot: 250 * time.Millisecond, IdleReady: 400 * time.Millisecond, BootTimeout: 5 * time.Second,
		SubmitDelay: 250 * time.Millisecond, ClearGap: 20 * time.Millisecond, EscSpacing: 100 * time.Millisecond,
		InterruptSettle: 500 * time.Millisecond, TurnMax: time.Minute, TranscriptPoll: 20 * time.Millisecond,
		KillGrace: 500 * time.Millisecond,
	}
}

type eventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *eventLog) OnEvent(e Event) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) snapshot() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Event(nil), l.events...)
}

func (l *eventLog) types() []events.Type {
	var out []events.Type
	for _, e := range l.snapshot() {
		out = append(out, e.Type)
	}
	return out
}

func (l *eventLog) count(t events.Type) int {
	n := 0
	for _, e := range l.snapshot() {
		if e.Type == t {
			n++
		}
	}
	return n
}

// index is the position of the first event of type t (-1 when none).
func (l *eventLog) index(t events.Type) int {
	for i, e := range l.snapshot() {
		if e.Type == t {
			return i
		}
	}
	return -1
}

type harness struct {
	t         *testing.T
	cfg       Config
	srv       *hooks.Server
	events    *eventLog
	sess      *Session
	logPath   string
	configDir string
}

const defaultBoot = `{"min_seconds": 0.1}`

// scenario builds the fake's scenario JSON from a boot object and turn objects.
func scenario(boot string, turns ...string) string {
	if boot == "" {
		boot = defaultBoot
	}
	return `{"boot": ` + boot + `, "turns": [` + strings.Join(turns, ",") + `]}`
}

func newHarness(t *testing.T, scenarioJSON string, mutate ...func(*Config)) *harness {
	t.Helper()
	dir := t.TempDir()
	h := &harness{t: t, events: &eventLog{}, configDir: filepath.Join(dir, "config"), logPath: filepath.Join(dir, "fake.log")}
	workdir := filepath.Join(dir, "workdir")
	if err := os.MkdirAll(workdir, 0o755); err != nil {
		t.Fatal(err)
	}
	srv, err := hooks.NewServer("test-token")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	h.srv = srv
	if err := settings.SeedClaudeJSON(h.configDir, workdir, ""); err != nil {
		t.Fatal(err)
	}
	settingsPath := filepath.Join(dir, "settings.json")
	if err := settings.Write(settingsPath, srv, false, false); err != nil {
		t.Fatal(err)
	}
	h.cfg = Config{
		Claude:    fakeClaude,
		Model:     "fake-model",
		SessionID: "11111111-2222-3333-4444-555555555555",
		ExtraArgs: []string{"--settings", settingsPath, "--strict-mcp-config"},
		Env: append(os.Environ(),
			"FAKE_CLAUDE_SCENARIO="+scenarioJSON, "FAKE_CLAUDE_LOG="+h.logPath),
		Workdir:   workdir,
		ConfigDir: h.configDir,
		Hooks:     srv,
		Listener:  h.events,
		Redactor:  redact.New(),
		Timings:   fastTimings(),
		Dialogs:   DefaultDialogs,
	}
	for _, m := range mutate {
		m(&h.cfg)
	}
	sess, err := New(h.cfg)
	if err != nil {
		t.Fatal(err)
	}
	h.sess = sess
	t.Cleanup(sess.Stop)
	return h
}

func (h *harness) start() {
	h.t.Helper()
	if err := h.sess.Start(context.Background()); err != nil {
		h.t.Fatalf("Start: %v (screen: %s)", err, h.sess.Tail(400))
	}
}

func (h *harness) submit(text string) string {
	h.t.Helper()
	id, err := h.sess.Submit(text)
	if err != nil {
		h.t.Fatalf("Submit: %v", err)
	}
	return id
}

// wait blocks until an event matching pred was seen.
func (h *harness) wait(what string, pred func(Event) bool) Event {
	h.t.Helper()
	return waitEvent(h.t, h.events, what, pred)
}

func waitEvent(t *testing.T, l *eventLog, what string, pred func(Event) bool) Event {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, e := range l.snapshot() {
			if pred(e) {
				return e
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; events: %v", what, l.types())
	return Event{}
}

func ofType(tp events.Type) func(Event) bool { return func(e Event) bool { return e.Type == tp } }

func (h *harness) waitState(want State) {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if h.sess.State() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("state is %s, want %s", h.sess.State(), want)
}

// fakeLog returns the fake claude's log lines.
func (h *harness) fakeLog() []map[string]any {
	b, _ := os.ReadFile(h.logPath)
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func (h *harness) launches() []map[string]any {
	var out []map[string]any
	for _, m := range h.fakeLog() {
		if m["event"] == "start" {
			out = append(out, m)
		}
	}
	return out
}

// inputs returns every input chunk the fake read, in order.
func (h *harness) inputs() []string {
	var out []string
	for _, m := range h.fakeLog() {
		if m["event"] == "input" {
			out = append(out, m["data"].(string))
		}
	}
	return out
}

func argvOf(launch map[string]any) []string {
	var out []string
	for _, a := range launch["argv"].([]any) {
		out = append(out, a.(string))
	}
	return out
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func countInputs(inputs []string, want string) int {
	n := 0
	for _, in := range inputs {
		if in == want {
			n++
		}
	}
	return n
}

// dialogOpen reports whether the session saw a dialog on screen.
func (h *harness) dialogOpen() bool {
	h.sess.mu.Lock()
	defer h.sess.mu.Unlock()
	return h.sess.dialogOpen
}
