package session

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

func TestBootFreshUsesSessionIDAndNeverPrintMode(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	if h.sess.State() != StateReady {
		t.Fatalf("state = %s", h.sess.State())
	}
	launches := h.launches()
	if len(launches) != 1 {
		t.Fatalf("launches = %d", len(launches))
	}
	argv := argvOf(launches[0])
	want := []string{"--model", "fake-model", "--session-id", h.cfg.SessionID, "--settings"}
	if strings.Join(argv[:5], " ") != strings.Join(want, " ") {
		t.Fatalf("argv = %v", argv)
	}
	for _, bad := range []string{"-p", "--print", "--resume"} {
		if contains(argv, bad) {
			t.Fatalf("argv has %s: %v", bad, argv)
		}
	}
	if launches[0]["env_term"] != "xterm-256color" || launches[0]["rows"] != 50.0 || launches[0]["cols"] != 200.0 {
		t.Fatalf("launch = %v", launches[0])
	}
	started := h.wait("session started", ofType(events.SessionStarted))
	if started.ClaudeSessionID != h.cfg.SessionID {
		t.Fatalf("started = %+v", started)
	}
}

func TestBootResumesWhenTranscriptExists(t *testing.T) {
	h := newHarness(t, scenario(""))
	path := filepath.Join(h.configDir, "projects", "workdir", h.cfg.SessionID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"type":"user","message":{"content":"old"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.start()
	argv := argvOf(h.launches()[0])
	if !contains(argv, "--resume") || contains(argv, "--session-id") {
		t.Fatalf("argv = %v", argv)
	}
	if n := h.events.count(events.AgentMessage) + h.events.count(events.TurnStarted); n != 0 {
		t.Fatalf("history was replayed: %v", h.events.types())
	}
}

func TestBootAnswersEachDialogOnce(t *testing.T) {
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "dialogs": ["bypass", "trust", "auto"]}`))
	h.start()
	in := h.inputs()
	if countInputs(in, "\x1b[B") != 3 || countInputs(in, "\r") != 3 {
		t.Fatalf("inputs = %q", in)
	}
}

func TestBootRespectsMinBoot(t *testing.T) {
	h := newHarness(t, scenario(""), func(c *Config) { c.Timings.MinBoot = 600 * time.Millisecond })
	start := time.Now()
	h.start()
	if d := time.Since(start); d < 600*time.Millisecond {
		t.Fatalf("ready after %v, before the minimum boot time", d)
	}
}

func TestReadyWhenIdleWithoutMarker(t *testing.T) {
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "no_footer": true, "no_session_start": true}`))
	start := time.Now()
	h.start()
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("ready after %v, want to wait for the idle period", d)
	}
}

func TestReadyOnSessionStartHook(t *testing.T) {
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "no_footer": true}`), func(c *Config) {
		c.Timings.IdleReady = time.Minute
		c.Timings.MinBoot = 200 * time.Millisecond
	})
	start := time.Now()
	h.start()
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("ready after %v, want the SessionStart hook to end the wait", d)
	}
}

func TestBootTimeoutRelaunchesOnceThenDies(t *testing.T) {
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "hang": true, "no_session_start": true}`), func(c *Config) {
		c.Timings.BootTimeout = 400 * time.Millisecond
	})
	err := h.sess.Start(context.Background())
	var be *BootError
	if !errors.As(err, &be) || be.Code != "boot_timeout" {
		t.Fatalf("err = %v", err)
	}
	if h.sess.State() != StateDead {
		t.Fatalf("state = %s", h.sess.State())
	}
	for deadline := time.Now().Add(5 * time.Second); len(h.launches()) < 2 && time.Now().Before(deadline); { // the fake logs its start once it runs
		time.Sleep(20 * time.Millisecond)
	}
	if n := len(h.launches()); n != 2 {
		t.Fatalf("launches = %d, want 2", n)
	}
	h.wait("dead event", ofType(events.SessionDead))
	select {
	case <-h.sess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("Done not closed for a dead session")
	}
}

func TestBootFailsWhenDialogIsNotAnswered(t *testing.T) {
	// No dialog patterns configured: the fake waits for Down and the session never sends it,
	// so claude never gets ready on its own and the boot times out.
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "dialogs": ["trust"]}`), func(c *Config) {
		c.Dialogs = []string{}
		c.Timings.BootTimeout = 500 * time.Millisecond
		c.Timings.IdleReady = time.Minute
	})
	if err := h.sess.Start(context.Background()); err == nil {
		t.Fatal("expected a boot failure")
	}
}

func TestSubmitBeforeStartIsRejected(t *testing.T) {
	h := newHarness(t, scenario(""))
	if _, err := h.sess.Submit("hello"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("err = %v", err)
	}
}

func TestNotReadyBeforeAnyOutput(t *testing.T) {
	// A slow process start is silent; quiet alone must not mean ready, or input reaches claude
	// before it reads its terminal.
	h := newHarness(t, scenario(`{"min_seconds": 0.1, "start_delay_seconds": 0.8}`), func(c *Config) {
		c.Timings.IdleReady = 100 * time.Millisecond
		c.Timings.MinBoot = 50 * time.Millisecond
	})
	start := time.Now()
	h.start()
	if d := time.Since(start); d < 700*time.Millisecond {
		t.Fatalf("ready after %v, before claude printed anything", d)
	}
}
