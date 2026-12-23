package session

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

func TestRegularMessageIsDeliveredAtNextToolBoundaryInsideTheTurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("work", false, 0,
		`{"tool": "Bash", "input": {"command": "ls"}, "result": "a b", "sleep": 0.6}`, `{"text": "all done"}`)))
	h.start()
	turnID := h.submit("do some work")
	h.wait("tool call", ofType(events.AgentToolUse))
	d, err := h.sess.Deliver("also count them", LaneRegular)
	if err != nil || d.NewTurn || d.TurnID != turnID || d.MessageID == "" {
		t.Fatalf("delivery = %+v err %v", d, err)
	}
	delivered := h.wait("delivered", ofType(events.MessageDelivered))
	done := h.wait("completed", ofType(events.TurnCompleted))
	if delivered.MessageID != d.MessageID || delivered.TurnID != turnID || done.TurnID != turnID || done.Text != "all done" {
		t.Fatalf("delivered %+v done %+v", delivered, done)
	}
	if h.events.index(events.MessageDelivered) > h.events.index(events.TurnCompleted) {
		t.Fatalf("order = %v", h.events.types())
	}
	if h.events.count(events.MessageDropped) != 0 {
		t.Fatal("a delivered message must not be dropped")
	}
	in := h.inputs()
	want := "\x1b[200~also count them\n\n<!-- aaso message: " + d.MessageID + " -->\x1b[201~"
	if countInputs(in, want) != 1 || countInputs(in, "\x1b[13;5u") != 0 {
		t.Fatalf("inputs = %q", in)
	}
}

func TestInterruptLaneUsesCtrlEnterAndDeliversWithoutWaiting(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("work", false, 0,
		`{"tool": "Bash", "input": {"command": "sleep"}, "result": "slept", "sleep": 2.5}`, `{"text": "all done"}`)))
	h.start()
	h.submit("do some work")
	h.wait("tool call", ofType(events.AgentToolUse))
	_, err := h.sess.Deliver("stop and look at this", LaneInterrupt)
	if err != nil {
		t.Fatal(err)
	}
	h.wait("delivered", ofType(events.MessageDelivered))
	if h.events.count(events.AgentToolResult) != 0 {
		t.Fatalf("the message arrived only at the tool boundary: %v", h.events.types())
	}
	if countInputs(h.inputs(), "\x1b[13;5u") != 1 {
		t.Fatalf("inputs = %q", h.inputs())
	}
	h.wait("completed", ofType(events.TurnCompleted))
}

func TestDialogRefusesDelivery(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("ask", false, 0,
		`{"tool": "Bash", "input": {"command": "x"}, "result": "ok", "permission": true}`, `{"text": "after"}`)))
	h.start()
	h.submit("ask me first")
	deadline := time.Now().Add(10 * time.Second)
	for !h.dialogOpen() {
		if time.Now().After(deadline) {
			t.Fatalf("the dialog never opened; screen: %s", h.sess.Tail(300))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := h.sess.Deliver("sneak in", LaneRegular); !errors.Is(err, ErrDialogOpen) {
		t.Fatalf("err = %v", err)
	}
	if _, err := h.sess.Deliver("sneak in", LaneInterrupt); !errors.Is(err, ErrDialogOpen) {
		t.Fatalf("interrupt lane err = %v", err)
	}
	for _, in := range h.inputs() {
		if strings.Contains(in, "sneak in") {
			t.Fatalf("text was typed into a dialog: %q", in)
		}
	}
	// ESC at the permission prompt interrupts the tool use and the turn.
	if err := h.sess.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wait("interrupted", ofType(events.TurnInterrupted))
	h.waitState(StateReady)
}

func TestMessageLeftAtTurnEndRunsAsANewTurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("quiet", false, 0, `{"sleep": 3}`, `{"text": "the end"}`)))
	h.start()
	turnID := h.submit("a quiet one")
	h.wait("turn started", ofType(events.TurnStarted))
	d, err := h.sess.Deliver("runs next", LaneRegular)
	if err != nil {
		t.Fatal(err)
	}
	delivered := h.wait("delivered", ofType(events.MessageDelivered))
	if delivered.MessageID != d.MessageID || !delivered.NewTurn || delivered.TurnID == turnID || delivered.TurnID == "" {
		t.Fatalf("delivered %+v, first turn %s", delivered, turnID)
	}
	second := h.wait("second turn", func(e Event) bool { return e.Type == events.TurnStarted && e.TurnID == delivered.TurnID })
	// The text of a turn is in user.message: turn.started carries only a slash command.
	h.wait("its text", func(e Event) bool { return e.Type == events.UserMessage && strings.Contains(e.Text, "runs next") })
	if second.Text != "" {
		t.Fatalf("started %+v", second)
	}
	done := h.wait("second completed", func(e Event) bool { return e.Type == events.TurnCompleted && e.TurnID == delivered.TurnID })
	if !strings.HasPrefix(done.Text, "echo: runs next") {
		t.Fatalf("done %+v", done)
	}
	first := h.wait("first completed", func(e Event) bool { return e.Type == events.TurnCompleted && e.TurnID == turnID })
	if first.Text != "the end" || h.events.count(events.MessageDropped) != 0 {
		t.Fatalf("first %+v, events %v", first, h.events.types())
	}
	h.waitState(StateReady)
}

func TestMessageOfAnEarlierTurnIsDroppedWhenALaterTurnEnds(t *testing.T) {
	h := newHarness(t, scenario("", `{"match": "slow", "drop_queue": true, "steps": [{"sleep": 30}]}`))
	h.start()
	turnID := h.submit("slow one")
	h.wait("turn started", ofType(events.TurnStarted))
	d, err := h.sess.Deliver("lost with the interrupt", LaneRegular)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.sess.Interrupt(context.Background()); err != nil { // the fake drops its queue
		t.Fatal(err)
	}
	h.wait("interrupted", ofType(events.TurnInterrupted))
	if h.events.count(events.MessageDropped) != 0 {
		t.Fatal("the ended turn's message is kept until a later turn ends")
	}
	h.submit("another")
	h.wait("completed", ofType(events.TurnCompleted))
	dropped := h.wait("dropped", ofType(events.MessageDropped))
	if dropped.MessageID != d.MessageID || dropped.Reason != "not_delivered" || dropped.TurnID != turnID {
		t.Fatalf("dropped %+v", dropped)
	}
	if h.events.count(events.MessageDelivered) != 0 {
		t.Fatal("not delivered")
	}
}

func TestDeliverOnReadySessionStartsATurn(t *testing.T) {
	h := newHarness(t, scenario(""))
	h.start()
	d, err := h.sess.Deliver("start me up", LaneRegular)
	if err != nil || !d.NewTurn || d.TurnID == "" || d.MessageID != "" {
		t.Fatalf("delivery = %+v err %v", d, err)
	}
	done := h.wait("completed", ofType(events.TurnCompleted))
	if done.TurnID != d.TurnID || done.Text != "echo: start me up" {
		t.Fatalf("done = %+v", done)
	}
}

func TestDeliverRejectsSlashCommandsBadLanesAndUnstartedSessions(t *testing.T) {
	h := newHarness(t, scenario(""))
	if _, err := h.sess.Deliver("hello", LaneRegular); !errors.Is(err, ErrNotReady) {
		t.Fatalf("before start: %v", err)
	}
	h.start()
	if _, err := h.sess.Deliver("/quit", LaneRegular); !errors.Is(err, ErrSlashCommand) {
		t.Fatalf("slash: %v", err)
	}
	if _, err := h.sess.Deliver("hello", Lane("idle")); !errors.Is(err, ErrBadLane) {
		t.Fatalf("lane: %v", err)
	}
}

func TestDialogPatternTypedInThePromptIsNotADialog(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("quote", false, 0, `{"sleep": 0.8}`, `{"text": "done"}`)))
	h.start()
	h.submit("quote: Do you want to proceed?")
	h.wait("turn started", ofType(events.TurnStarted))
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(h.sess.Tail(600), "Doyouwantto") && !strings.Contains(h.sess.Tail(600), "Do you want to") {
		if time.Now().After(deadline) {
			t.Fatalf("the prompt was never echoed; screen: %s", h.sess.Tail(300))
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if h.dialogOpen() {
		t.Fatal("an echoed prompt must not open a dialog")
	}
	h.wait("completed", ofType(events.TurnCompleted))
}

func TestMessageQueuedAtInterruptRunsAsANewTurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("long", false, 0, `{"sleep": 30}`)))
	h.start()
	turnID := h.submit("a long one")
	h.wait("turn started", ofType(events.TurnStarted))
	waitHookSeen(t, h, "UserPromptSubmit")
	d, err := h.sess.Deliver("after the interrupt", LaneRegular)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.sess.Interrupt(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.wait("interrupted", func(e Event) bool { return e.Type == events.TurnInterrupted && e.TurnID == turnID })
	delivered := h.wait("delivered", ofType(events.MessageDelivered))
	if delivered.MessageID != d.MessageID || !delivered.NewTurn || delivered.TurnID == turnID {
		t.Fatalf("delivered %+v, first turn %s", delivered, turnID)
	}
	h.wait("second turn", func(e Event) bool { return e.Type == events.TurnStarted && e.TurnID == delivered.TurnID })
	h.wait("second completed", func(e Event) bool { return e.Type == events.TurnCompleted && e.TurnID == delivered.TurnID })
}

func TestDeliverIntoNeverStartsATurn(t *testing.T) {
	h := newHarness(t, scenario("", turnOf("work", false, 0,
		`{"tool": "Bash", "input": {"command": "ls"}, "result": "a b", "sleep": 0.6}`, `{"text": "all done"}`)))
	h.start()
	if _, err := h.sess.DeliverInto("turn-x", "nobody runs", LaneRegular); !errors.Is(err, ErrNoTurn) {
		t.Fatalf("ready session: %v", err)
	}
	turnID := h.submit("do some work")
	h.wait("tool call", ofType(events.AgentToolUse))
	if _, err := h.sess.DeliverInto("other-turn", "wrong turn", LaneRegular); !errors.Is(err, ErrNoTurn) {
		t.Fatalf("wrong turn: %v", err)
	}
	d, err := h.sess.DeliverInto(turnID, "also count them", LaneRegular)
	if err != nil || d.NewTurn || d.TurnID != turnID || d.MessageID == "" {
		t.Fatalf("delivery = %+v err %v", d, err)
	}
	h.wait("completed", ofType(events.TurnCompleted))
	if _, err := h.sess.DeliverInto(turnID, "too late", LaneRegular); !errors.Is(err, ErrNoTurn) {
		t.Fatalf("ended turn: %v", err)
	}
	if h.events.count(events.TurnStarted) != 1 {
		t.Fatalf("a turn was started: %v", h.events.types())
	}
}
