package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func turnOf(match string, noStop bool, ignoreEsc int, steps ...string) string {
	return `{"match": "` + match + `", "no_stop": ` + boolJSON(noStop) + `, "ignore_esc": ` + itoa(ignoreEsc) +
		`, "steps": [` + strings.Join(steps, ",") + `]}`
}

func boolJSON(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

func hookPost(t *testing.T, h *harness, event string, body map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, h.srv.URL(event), bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer test-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
}

func TestSubmitTypesPasteThenSeparateEnterAndCompletes(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	id := h.submit("hello world")
	done := h.wait("turn completed", ofType(events.TurnCompleted))
	if done.TurnID != id || done.Text != "echo: hello world" {
		t.Fatalf("completed = %+v", done)
	}
	if h.sess.State() != StateReady {
		t.Fatalf("state = %s", h.sess.State())
	}
	in := h.inputs()
	paste := "\x1b[200~hello world\n\n<!-- aaso turn: " + id + " -->\x1b[201~"
	found := -1
	for i, chunk := range in {
		if chunk == paste {
			found = i
		}
	}
	if found < 0 || found+1 >= len(in) || in[found+1] != "\r" {
		t.Fatalf("inputs = %q, want the paste then a separate CR", in)
	}
	types := h.events.types()
	if types[1] != events.TurnStarted {
		t.Fatalf("event order = %v", types)
	}
	h.wait("usage", ofType(events.AgentUsage))
	text := h.wait("assistant text", ofType(events.AgentMessage))
	if text.TurnID != id || text.Text != "echo: hello world" {
		t.Fatalf("assistant text = %+v", text)
	}
}

func TestSubmitWhileBusyAndSlashCommandAreRejected(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("slow", false, 0, `{"sleep": 0.6}`, `{"text": "slow done"}`)))
	h.start()
	if _, err := h.sess.Submit("/exit now"); !errors.Is(err, ErrSlashCommand) {
		t.Fatalf("slash err = %v", err)
	}
	if h.sess.State() != StateReady {
		t.Fatal("a rejected submit must not take the slot")
	}
	h.submit("slow please")
	if _, err := h.sess.Submit("again"); !errors.Is(err, ErrBusy) {
		t.Fatalf("busy err = %v", err)
	}
	h.wait("completed", ofType(events.TurnCompleted))
	if _, err := h.sess.Submit("now fine"); err != nil {
		t.Fatalf("submit after completion: %v", err)
	}
}

func TestFinalTextIsRedacted(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("secret", false, 0, `{"text": "the key is sk-ant-abc123XYZ and tok-hidden-value-1"}`)),
		func(c *Config) { c.Redactor = redact.New("tok-hidden-value-1") })
	h.start()
	h.submit("tell me a secret")
	done := h.wait("completed", ofType(events.TurnCompleted))
	if done.Text != "the key is *** and ***" {
		t.Fatalf("final text = %q", done.Text)
	}
	for _, e := range h.events.snapshot() {
		if e.Type == events.AgentMessage && strings.Contains(e.Text, "sk-ant") {
			t.Fatalf("assistant text not redacted: %q", e.Text)
		}
	}
}

func TestStaleStopIsIgnored(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("hold", true, 0, `{"sleep": 30}`)))
	h.start()
	id := h.submit("hold on")
	h.wait("turn started", ofType(events.TurnStarted))
	// Wait for the fake's own UserPromptSubmit so the marker is known.
	waitHookSeen(t, h, "UserPromptSubmit")

	hookPost(t, h, hooks.Stop, map[string]any{"session_id": "some-other-session", "last_assistant_message": "wrong"})
	hookPost(t, h, hooks.UserPromptSubmit, map[string]any{"session_id": h.cfg.SessionID, "prompt": "x\n\n<!-- aaso turn: turn-previous -->"})
	hookPost(t, h, hooks.Stop, map[string]any{"session_id": h.cfg.SessionID, "last_assistant_message": "stale"})
	time.Sleep(100 * time.Millisecond)
	if h.events.count(events.TurnCompleted) != 0 || h.sess.State() != StateBusy {
		t.Fatalf("a stale Stop ended the turn: %v", h.events.types())
	}
	hookPost(t, h, hooks.UserPromptSubmit, map[string]any{"session_id": h.cfg.SessionID, "prompt": "x\n\n<!-- aaso turn: " + id + " -->"})
	hookPost(t, h, hooks.Stop, map[string]any{"session_id": h.cfg.SessionID, "last_assistant_message": "the end"})
	done := h.wait("completed", ofType(events.TurnCompleted))
	if done.Text != "the end" || done.TurnID != id {
		t.Fatalf("completed = %+v", done)
	}
}

// waitHookSeen waits (5s) until the fake claude called the named hook.
func waitHookSeen(t *testing.T, h *harness, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hookSeen(h, name) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("hook %s not seen", name)
}

func hookSeen(h *harness, name string) bool {
	for _, m := range h.fakeLog() {
		if m["event"] == "hook" && m["name"] == name {
			return true
		}
	}
	return false
}

func TestInterruptSendsOneEscAndEndsTurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("long", false, 0, `{"sleep": 30}`)),
		func(c *Config) { c.Timings.InterruptSettle = 5 * time.Second })
	h.start()
	id := h.submit("run long")
	h.wait("turn started", ofType(events.TurnStarted))
	waitHookSeen(t, h, "UserPromptSubmit")
	if err := h.sess.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	ev := h.wait("interrupted", ofType(events.TurnInterrupted))
	if ev.TurnID != id || h.sess.State() != StateReady {
		t.Fatalf("event %+v state %s", ev, h.sess.State())
	}
	if n := countInputs(h.inputs(), "\x1b"); n != 1 {
		t.Fatalf("ESC count = %d, want 1 (the transcript line made a second unnecessary)", n)
	}
	if err := h.sess.Interrupt(context.Background()); !errors.Is(err, ErrNoTurn) {
		t.Fatalf("idle interrupt err = %v", err)
	}
}

func TestInterruptSendsSecondEscWithoutTranscriptLine(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("stubborn", false, 1, `{"sleep": 30}`)))
	h.start()
	h.submit("stubborn one")
	h.wait("turn started", ofType(events.TurnStarted))
	waitHookSeen(t, h, "UserPromptSubmit")
	if err := h.sess.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wait("interrupted", ofType(events.TurnInterrupted))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && countInputs(h.inputs(), "\x1b") < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if n := countInputs(h.inputs(), "\x1b"); n != 2 {
		t.Fatalf("ESC count = %d, want 2", n)
	}
}

func TestTurnMaxDurationInterruptsAndFails(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("forever", false, 0, `{"sleep": 30}`)),
		func(c *Config) { c.Timings.TurnMax = 300 * time.Millisecond })
	h.start()
	h.submit("forever and ever")
	ev := h.wait("failed", ofType(events.TurnFailed))
	if ev.Reason != "turn_max_duration" {
		t.Fatalf("event = %+v", ev)
	}
	h.waitState(StateReady)
	if countInputs(h.inputs(), "\x1b") < 1 {
		t.Fatal("the stuck turn must be interrupted with ESC")
	}
}

func TestFatalPatternAcrossChunksFailsTurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("boom", false, 0,
		`{"print": "API Er"}`, `{"sleep": 0.05}`, `{"print": "ror\u001b[1C: 4"}`, `{"sleep": 0.05}`, `{"print": "01"}`, `{"sleep": 0.3}`)))
	h.start()
	h.submit("boom now")
	ev := h.wait("failed", ofType(events.TurnFailed))
	if ev.Reason != "API Error: 401" {
		t.Fatalf("event = %+v", ev)
	}
	h.waitState(StateReady)
}

func TestFatalPatternQuotedInPromptIsNotFatal(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	h.submit("what does API Error: 401 mean?")
	h.wait("completed", ofType(events.TurnCompleted))
	if h.events.count(events.TurnFailed) != 0 {
		t.Fatalf("events = %v", h.events.types())
	}
}

func TestClaudeExitDuringTurnFailsItAndRelaunchesWithResume(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("crash", false, 0, `{"text": "about to die"}`, `{"exit": 3}`)))
	h.start()
	h.submit("crash please")
	ev := h.wait("failed", ofType(events.TurnFailed))
	if ev.Reason != "claude_exited" {
		t.Fatalf("event = %+v", ev)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && h.events.count(events.SessionStarted) < 2 {
		time.Sleep(20 * time.Millisecond)
	}
	h.waitState(StateReady)
	launches := h.launches()
	if len(launches) != 2 || !contains(argvOf(launches[1]), "--resume") {
		t.Fatalf("launches = %v", launches)
	}
	h.submit("all good again")
	h.wait("second turn", func(e Event) bool { return e.Type == events.TurnCompleted && e.Text == "echo: all good again" })
}

func TestRestartsAreLimited(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("crash", false, 0, `{"exit": 3}`)), func(c *Config) { c.MaxRestarts = -1 })
	h.start()
	h.submit("crash please")
	h.wait("failed", ofType(events.TurnFailed))
	h.wait("dead", ofType(events.SessionDead))
	if h.sess.State() != StateDead || len(h.launches()) != 1 {
		t.Fatalf("state %s launches %d", h.sess.State(), len(h.launches()))
	}
}

func TestStopFailsRunningTurnAndStopsClaude(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("long", false, 0, `{"sleep": 30}`)))
	h.start()
	h.submit("long one")
	h.wait("turn started", ofType(events.TurnStarted))
	h.sess.Stop()
	ev := h.wait("failed", ofType(events.TurnFailed))
	if ev.Reason != "session_stopped" || h.sess.State() != StateStopped {
		t.Fatalf("event %+v state %s", ev, h.sess.State())
	}
	if _, err := h.sess.Submit("after stop"); err == nil {
		t.Fatal("Submit after Stop must fail")
	}
	select {
	case <-h.sess.Done():
	default:
		t.Fatal("Done must be closed")
	}
}

func TestAMetaRecordStartsAndConfirmsNothing(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	line := `{"type":"user","isMeta":true,"message":{"content":"x\n\n<!-- aaso message: msg-meta -->"}}`
	h.sess.onTranscript(transcript.ParseLine([]byte(line), nil))
	// Events arrive in order: once this one is here, one for the meta record would be too.
	h.sess.onTranscript(transcript.ParseLine([]byte(`{"type":"user","message":{"content":"<!-- aaso message: msg-real -->"}}`), nil))
	h.wait("marker", ofType(EventMarkerRead))
	for _, e := range h.events.snapshot() {
		if e.MessageID == "msg-meta" || e.Type == events.TurnStarted {
			t.Fatalf("events: %v", h.events.types())
		}
	}
}
