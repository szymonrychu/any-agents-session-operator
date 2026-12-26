package session

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

const (
	busyTurn = `{"match": "^work", "steps": [{"sleep": 0.8}, {"text": "done"}]}`
	nextText = "The command ran. Go on with your task."
)

// selfHarness starts a session and a turn "work" that the calls can be made in.
func selfHarness(t *testing.T, turns []string, mutate ...func(*Config)) *harness {
	t.Helper()
	h := newHarness(t, scenario("", turns...), mutate...)
	h.start()
	h.submit("work")
	return h
}

func (h *harness) self(command, next string) {
	h.t.Helper()
	if err := h.sess.SelfCommand(command, next); err != nil {
		h.t.Fatalf("SelfCommand(%q): %v", command, err)
	}
}

// prompts are the texts typed into the fake, in order, without the markers.
func (h *harness) prompts() []string {
	var out []string
	for _, in := range h.inputs() {
		in = strings.ReplaceAll(in, "\x1b[201~\x1b[200~", "") // the pieces of a command
		if text, ok := strings.CutPrefix(in, "\x1b[200~"); ok {
			text, _, _ = strings.Cut(text, "\x1b[201~")
			text, _, _ = strings.Cut(text, "\n\n<!--")
			out = append(out, text)
		}
	}
	return out
}

func (h *harness) assertPrompts(want ...string) {
	h.t.Helper()
	if got := h.prompts(); !slices.Equal(got, want) {
		h.t.Fatalf("typed %q, want %q", got, want)
	}
}

// completed waits for the nth turn.completed.
func (h *harness) completed(n int) {
	h.t.Helper()
	h.wait("turns completed", func(Event) bool { return h.events.count(events.TurnCompleted) >= n })
}

func TestSelfCommandRefusals(t *testing.T) {
	h := selfHarness(t, []string{busyTurn})
	for _, c := range [][2]string{{"compact", ""}, {"/exit", ""}, {"/compact", "/config"}, {"/compact", "!ls"}} {
		if err := h.sess.SelfCommand(c[0], c[1]); !errors.Is(err, ErrSlashCommand) {
			t.Errorf("SelfCommand(%q, %q) = %v, want ErrSlashCommand", c[0], c[1], err)
		}
	}
}

func TestSelfCommandRunsAfterTheTurn(t *testing.T) {
	for _, c := range []struct{ name, next, want string }{
		{"default next", "", nextText},
		{"own next", "go on with 7", "go on with 7"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := selfHarness(t, []string{busyTurn})
			h.self("/compact keep it", c.next)
			h.completed(3)
			h.assertPrompts("work", "/compact keep it", c.want)

			var started, messages []string
			for _, e := range h.events.snapshot() {
				switch e.Type {
				case events.TurnStarted:
					started = append(started, e.Source)
				case events.UserMessage:
					messages = append(messages, e.Source)
				}
			}
			if want := []string{SourceUser, SourceSelf, SourceSelf}; !slices.Equal(started, want) {
				t.Errorf("turn.started sources %q, want %q", started, want)
			}
			if want := []string{SourceUser, SourceSelf, SourceSelf}; !slices.Equal(messages, want) {
				t.Errorf("user.message sources %q, want %q", messages, want)
			}
		})
	}
}

// A command over what Claude Code takes as one typed paste still runs, and next follows.
func TestALongSelfCommandCompacts(t *testing.T) {
	h := selfHarness(t, []string{busyTurn})
	command := "/compact keep" + strings.Repeat(" the ticket number,", 60)
	h.self(command, "")
	h.completed(3)
	h.assertPrompts("work", command, nextText)
	starts := 0
	for _, m := range h.fakeLog() {
		if m["event"] == "hook" && m["name"] == "SessionStart" {
			starts++
		}
	}
	if starts != 2 { // the boot and the compaction
		t.Fatalf("SessionStart ran %d times, want 2", starts)
	}
}

func TestTwoSelfCommands(t *testing.T) {
	for _, c := range []struct{ name, first, second, want string }{
		{"one next", "one", "", "one"},
		{"last next wins", "one", "two", "two"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := selfHarness(t, []string{busyTurn, `{"match": "^/reload-skills", "local": true}`})
			h.self("/compact a", c.first)
			h.self("/reload-skills", c.second)
			h.completed(4)
			h.assertPrompts("work", "/compact a", "/reload-skills", c.want)
		})
	}
}

func TestAMessageWaitsForTheSelfCommand(t *testing.T) {
	h := selfHarness(t, []string{busyTurn, `{"match": "^/compact", "steps": [{"sleep": 0.8}, {"text": "compacted"}]}`})
	h.self("/compact", "")
	refused := func(when string) {
		t.Helper()
		for _, lane := range []Lane{LaneRegular, LaneInterrupt} {
			if _, err := h.sess.Deliver("hi", lane); !errors.Is(err, ErrSelfCommand) {
				t.Errorf("Deliver(%s) %s = %v, want ErrSelfCommand", lane, when, err)
			}
		}
	}
	refused("during the reply")
	h.completed(1)
	refused("during the command")
	h.wait("the next message", func(e Event) bool { return e.Type == events.UserMessage && strings.Contains(e.Text, nextText) })
	h.completed(3)
	if _, err := h.sess.Deliver("hi", LaneRegular); err != nil {
		t.Fatalf("Deliver after the next message: %v", err)
	}
}

func TestAnUnreadMessageRunsBeforeTheCommand(t *testing.T) {
	t.Run("claude runs it", func(t *testing.T) {
		h := selfHarness(t, []string{busyTurn})
		if _, err := h.sess.Deliver("and this", LaneRegular); err != nil {
			t.Fatal(err)
		}
		h.self("/compact", "")
		h.completed(4)
		h.assertPrompts("work", "and this", "/compact", nextText)
	})
	t.Run("claude never reads it", func(t *testing.T) {
		h := selfHarness(t, []string{
			`{"match": "^work", "drop_queue": true, "steps": [{"sleep": 0.8}, {"text": "done"}]}`,
			`{"match": "^second", "steps": [{"sleep": 0.5}, {"text": "done"}]}`,
		})
		lost, err := h.sess.Deliver("lost", LaneRegular)
		if err != nil {
			t.Fatal(err)
		}
		h.self("/compact", "")
		h.completed(1)
		if _, err := h.sess.Deliver("second", LaneRegular); err != nil {
			t.Fatalf("Deliver with an unread message: %v", err)
		}
		if _, err := h.sess.Deliver("third", LaneRegular); !errors.Is(err, ErrSelfCommand) {
			t.Fatalf("Deliver during that turn = %v, want ErrSelfCommand", err)
		}
		h.completed(4)
		h.assertPrompts("work", "lost", "second", "/compact", nextText)
		dropped := h.events.index(events.MessageDropped)
		if dropped < 0 || h.events.snapshot()[dropped].MessageID != lost.MessageID {
			t.Fatalf("message.dropped of %s missing: %v", lost.MessageID, h.events.types())
		}
	})
}

// The command waits for the unread message: giving that up has to start it.
func TestGivingUpAnUnreadMessageRunsTheCommand(t *testing.T) {
	h := selfHarness(t, []string{`{"match": "^work", "drop_queue": true, "steps": [{"sleep": 0.8}, {"text": "done"}]}`},
		func(c *Config) { c.Timings.QueuedWait = 300 * time.Millisecond })
	if _, err := h.sess.Deliver("lost", LaneRegular); err != nil {
		t.Fatal(err)
	}
	h.self("/compact", "")
	h.wait("dropped", ofType(events.MessageDropped))
	h.completed(3)
	h.assertPrompts("work", "lost", "/compact", nextText)
}

func TestAFailedCommandIsFollowedToo(t *testing.T) {
	h := selfHarness(t, []string{busyTurn, `{"match": "^/compact", "steps": [{"api_error": "overloaded"}]}`})
	h.self("/compact", "")
	h.wait("turn.failed", ofType(events.TurnFailed))
	h.completed(2)
	h.assertPrompts("work", "/compact", nextText)
}

func TestAnInterruptDropsSelfCommands(t *testing.T) {
	slow := `{"match": "^/compact", "steps": [{"sleep": 5}, {"text": "compacted"}]}`
	for _, during := range []string{"reply", "command"} {
		t.Run("during the "+during, func(t *testing.T) {
			h := selfHarness(t, []string{`{"match": "^work", "steps": [{"text": "on it"}, {"sleep": 0.8}]}`, slow})
			h.self("/compact", "")
			want := []string{"work"}
			if during == "command" {
				h.wait("the command", func(e Event) bool { return e.Type == events.TurnStarted && e.Text == "/compact" })
				time.Sleep(600 * time.Millisecond) // typed and running
				want = append(want, "/compact")
			} else {
				h.wait("the reply", ofType(events.AgentMessage))
			}
			if err := h.sess.Interrupt(t.Context()); err != nil {
				t.Fatal(err)
			}
			h.waitState(StateReady)
			if _, err := h.sess.Deliver("hi", LaneRegular); err != nil {
				t.Fatalf("Deliver after the interrupt: %v", err)
			}
			h.wait("its reply", func(e Event) bool { return e.Type == events.AgentMessage && e.Text == "echo: hi" })
			h.assertPrompts(append(want, "hi")...)
		})
	}
}

func TestTheOutputRecordEndsTheCommand(t *testing.T) {
	long := func(c *Config) { c.Timings.LocalCommandWait = time.Minute }
	for _, command := range []string{"/reload-skills", "/compact"} {
		t.Run(command, func(t *testing.T) {
			h := selfHarness(t, []string{busyTurn, `{"match": "^` + command + `", "local": true}`}, long)
			h.self(command, "")
			h.completed(3)
		})
	}
	t.Run("records that end nothing", func(t *testing.T) {
		h := newHarness(t, scenario("", `{"match": "^/cost", "local": true, "panel": true}`), long)
		h.start()
		turn := h.submit("/cost")
		old := time.Now().Add(-time.Minute)
		for _, r := range []struct {
			stream string
			at     time.Time
		}{{"stdout", old}, {"stderr", time.Now()}} {
			h.sess.onTranscript(transcript.ParseLine([]byte(`{"type":"system","subtype":"local_command","timestamp":"`+
				r.at.Format(time.RFC3339Nano)+`","content":"<local-command-`+r.stream+`>x</local-command-`+r.stream+`>"}`), nil))
		}
		if h.sess.TurnID() != turn {
			t.Fatal("the turn ended")
		}
	})
}

func TestALateRecordDoesNotHoldTheCommand(t *testing.T) {
	h := selfHarness(t, []string{
		`{"match": "^work", "steps": [{"sleep": 0.3}, {"text": "done", "after_stop": 0.2}]}`,
		`{"match": "^/cost", "local": true, "panel": true}`,
	}, func(c *Config) { c.Timings.LocalCommandWait = time.Second })
	h.self("/cost", "")
	h.completed(3)
	h.assertPrompts("work", "/cost", nextText)
}

func TestThePanelIsClosedBeforeTheNextMessage(t *testing.T) {
	h := selfHarness(t, []string{busyTurn, `{"match": "^/cost", "local": true, "panel": true}`},
		func(c *Config) { c.Timings.LocalCommandWait = 300 * time.Millisecond })
	h.self("/cost", "")
	h.wait("the reply to the next message", func(e Event) bool { return e.Type == events.AgentMessage && e.Text == "echo: "+nextText })
}
