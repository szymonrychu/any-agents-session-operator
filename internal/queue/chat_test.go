package queue

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

var planner = ChatSide{Session: "planner", SessionUID: "uid-planner", Run: 2, Pool: "a"}

func chatSend(text string, to ...string) ChatSend {
	s := ChatSend{
		Message: ChatMessage{ID: uuid.New(), Namespace: "ns", Chat: "room", From: planner, Text: text},
		Hours:   1,
		Prompt:  "planner: " + text,
	}
	for _, name := range to {
		s.To = append(s.To, Session{Ref: SessionRef{"ns", name}, UID: "uid-" + name})
	}
	return s
}

func side(name string, run int32) ChatSide {
	return ChatSide{Session: name, SessionUID: "uid-" + name, Run: run}
}

func TestSendChat(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	get := func(id uuid.UUID) ChatMessage {
		t.Helper()
		return must(q.GetChat(ctx, "ns", "room", id))(t)
	}
	pending := func(s SessionRef, send ChatSend) Message {
		t.Helper()
		all := must(q.Pending(ctx, s))(t)
		for _, m := range all {
			if m.Trigger != nil && m.Trigger.ID == send.Message.ID.String() {
				if m.Text != send.Prompt || m.Trigger.Kind != "chat" || m.Trigger.Name != "room" || m.Trigger.From != "planner" {
					t.Fatalf("message %+v %+v", m, m.Trigger)
				}
				return m
			}
		}
		t.Fatalf("%s has no message: %+v", s.Name, all)
		return Message{}
	}

	toPool := chatSend("review this")
	toPool.Pool = "b"
	refs := must(q.SendChat(ctx, toPool))(t)
	if len(refs) != 1 {
		t.Fatalf("to the pool %v", refs)
	}
	waiting := refs[0]
	got := get(toPool.Message.ID)
	if got.From != planner || got.Text != "review this" || got.At.IsZero() ||
		!slices.Equal(got.To, []ChatSide{{Session: waiting.Name, Pool: "b"}}) {
		t.Fatalf("waiting %+v", got)
	}
	item := must(q.Claim(ctx, wide))(t)
	if item.Session != waiting || item.Prompt != toPool.Prompt {
		t.Fatalf("claimed %+v", item)
	}
	must(q.EnqueueSession(ctx, waiting, "uid-"+waiting.Name, poolB, 0, Trigger{}, Log{}))(t)
	must(q.Bind(ctx, waiting, 1))(t)
	want := side(waiting.Name, 1)
	want.Pool = "b"
	if got := get(toPool.Message.ID); !slices.Equal(got.To, []ChatSide{want}) {
		t.Fatalf("bound %+v", got.To)
	}

	for _, name := range []string{"one", "two", "gone"} {
		object(t, q, SessionRef{"ns", name}, PoolRef{})
	}
	toOne := chatSend("hi", "one")
	if refs := must(q.SendChat(ctx, toOne))(t); !slices.Equal(refs, []SessionRef{{"ns", "one"}}) {
		t.Fatalf("to one %v", refs)
	}
	m := pending(SessionRef{"ns", "one"}, toOne)
	if got := get(toOne.Message.ID); !slices.Equal(got.To, []ChatSide{side("one", 0)}) {
		t.Fatalf("one %+v", got.To)
	}
	check(t, q.Sending(ctx, m.ID, 3))
	if got := get(toOne.Message.ID); !slices.Equal(got.To, []ChatSide{side("one", 3)}) {
		t.Fatalf("sent %+v", got.To)
	}

	check(t, q.End(ctx, SessionRef{"ns", "gone"}, "uid-gone", "stopped"))
	toRoom := chatSend("all", "two", "gone", "one")
	toRoom.Room = true
	if refs := must(q.SendChat(ctx, toRoom))(t); !slices.Equal(refs, []SessionRef{{"ns", "one"}, {"ns", "two"}}) {
		t.Fatalf("to the room %v", refs)
	}
	pending(SessionRef{"ns", "one"}, toRoom)
	pending(SessionRef{"ns", "two"}, toRoom)
	if got := get(toRoom.Message.ID); !slices.Equal(got.To, []ChatSide{side("one", 0), side("two", 0)}) {
		t.Fatalf("room %+v", got.To)
	}

	empty := chatSend("anyone")
	empty.Room = true
	if refs := must(q.SendChat(ctx, empty))(t); len(refs) != 0 {
		t.Fatalf("empty room %v", refs)
	}
	if got := get(empty.Message.ID); len(got.To) != 0 {
		t.Fatalf("empty room %+v", got.To)
	}

	forgotten := chatSend("no log", "two")
	forgotten.Hours = 0
	must(q.SendChat(ctx, forgotten))(t)
	pending(SessionRef{"ns", "two"}, forgotten)
	if _, err := q.GetChat(ctx, "ns", "room", forgotten.Message.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("with no hours: %v", err)
	}
}

func TestSendChatWithAKey(t *testing.T) {
	q, _ := newQueue(t)
	send := func(text string) Stored {
		t.Helper()
		var out Stored
		s := chatSend(text)
		s.Pool, s.Key, s.Followup, s.Stored = "b", "matrix/room", "again: "+text, &out
		if refs := must(q.SendChat(t.Context(), s))(t); !slices.Equal(refs, []SessionRef{out.Session}) {
			t.Fatalf("got %v, stored %+v", refs, out)
		}
		return out
	}

	first, second := send("one"), send("two")
	if first.Outcome != OutcomeStarted || first.Item.Prompt != chatSend("one").Prompt ||
		second.Outcome != OutcomeSent || second.Session != first.Session || second.Message.Text != "again: two" {
		t.Fatalf("first %+v, second %+v", first, second)
	}
}

// An ended Session of the key comes back while an empty one is taken for it.
func TestSendChatWithAKeyTakenMeanwhile(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	var first, second Stored
	send := func(out *Stored) error {
		s := chatSend("x")
		s.Pool, s.PoolGeneration, s.Key, s.Stored = "a", 1, "matrix/room", out
		_, err := q.SendChat(ctx, s)
		return err
	}
	check(t, send(&first))
	check(t, q.End(ctx, first.Session, "", ReasonIdle))
	must(q.db.Exec(ctx, `UPDATE items SET state = 'done'`))(t)
	warm(t, q, warmPool(1, 3))
	tx := must(q.db.Begin(ctx))(t)
	must(tx.Exec(ctx, `UPDATE sessions SET ended_at = NULL, reason = '' WHERE name = $1`, first.Session.Name))(t)
	done := make(chan error)
	go func() { done <- send(&second) }()
	time.Sleep(500 * time.Millisecond) // until it waits for the key
	check(t, tx.Commit(ctx))
	check(t, <-done)
	if second.Outcome != OutcomeSent || second.Session != first.Session {
		t.Fatalf("%+v", second)
	}
}

func TestSendChatAgainstTheEnd(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	rows := func(s ChatSend, session string) (n int) {
		t.Helper()
		check(t, q.db.QueryRow(ctx, `SELECT (SELECT count(*) FROM chat_messages WHERE id = $1)
			+ (SELECT count(*) FROM messages WHERE session_name = $2)
			+ (SELECT count(*) FROM triggers WHERE kind = 'chat' AND ref = $1::text)`, s.Message.ID, session).Scan(&n))
		return n
	}
	var stored, refused int
	for n := range 50 {
		s := SessionRef{"ns", fmt.Sprint("s", n)}
		object(t, q, s, PoolRef{})
		send := chatSend("hi", s.Name)
		var (
			wg           sync.WaitGroup
			ended        bool
			sendErr, err error
		)
		wg.Go(func() { _, sendErr = q.SendChat(ctx, send) })
		wg.Go(func() { ended, err = q.EndIdle(ctx, s, "uid-"+s.Name, ReasonIdle, "") })
		wg.Wait()
		check(t, err)
		switch {
		case sendErr == nil && !ended && rows(send, s.Name) == 3:
			stored++
		case errors.Is(sendErr, ErrNotFound) && ended && rows(send, s.Name) == 0:
			refused++
		default:
			t.Fatalf("round %d: %v, ended %v, rows %d", n, sendErr, ended, rows(send, s.Name))
		}
	}
	t.Logf("stored %d, refused %d", stored, refused)

	s := SessionRef{"ns", "again"}
	object(t, q, s, PoolRef{})
	old := chatSend("hi", s.Name)
	must(q.EnqueueSession(ctx, s, "uid-next", PoolRef{}, 0, Trigger{}, Log{}))(t)
	if _, err := q.SendChat(ctx, old); !errors.Is(err, ErrNotFound) || rows(old, s.Name) != 0 {
		t.Fatalf("another object of the name: %v, rows %d", err, rows(old, s.Name))
	}
}

func TestSendChatAtOnce(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	var names []string
	for n := range 10 {
		names = append(names, fmt.Sprint("s", n))
		object(t, q, SessionRef{"ns", names[n]}, PoolRef{})
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				to := slices.Clone(names)
				rand.Shuffle(len(to), func(i, j int) { to[i], to[j] = to[j], to[i] })
				send := chatSend("hi", to...)
				send.Room = true
				if refs, err := q.SendChat(ctx, send); err != nil || len(refs) != len(names) {
					t.Error(refs, err)
					return
				}
			}
		})
	}
	wg.Wait()
	for _, name := range names {
		if n := must(q.Unread(ctx, SessionRef{"ns", name}))(t); n != 200 {
			t.Fatalf("%s has %d messages", name, n)
		}
	}
}

func TestListChat(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	object(t, q, SessionRef{"ns", "one"}, PoolRef{})
	object(t, q, SessionRef{"ns", "two"}, PoolRef{})
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	say := func(n int, text, from string, to ...string) uuid.UUID {
		t.Helper()
		send := chatSend(text, to...)
		send.Message.At = at.Add(time.Duration(n) * time.Minute)
		send.Message.From = side(from, 1)
		must(q.SendChat(ctx, send))(t)
		return send.Message.ID
	}
	first := say(1, "first", "planner", "one")
	say(2, "second", "one", "two")
	third := say(3, "third", "planner", "two")
	other := chatSend("elsewhere", "one")
	other.Message.Chat = "other"
	must(q.SendChat(ctx, other))(t)

	list := func(f ChatFilter, wantMore bool, want ...string) []ChatMessage {
		t.Helper()
		f.Namespace, f.Chat = "ns", "room"
		messages, more, err := q.ListChat(ctx, f)
		check(t, err)
		var got []string
		for _, m := range messages {
			got = append(got, m.Text)
		}
		if !slices.Equal(got, want) || more != wantMore {
			t.Fatalf("%+v: %q, more %v; want %q, %v", f, got, more, want, wantMore)
		}
		return messages
	}
	all := list(ChatFilter{}, false, "third", "second", "first")
	if all[1].From != side("one", 1) || !slices.Equal(all[1].To, []ChatSide{side("two", 0)}) || !all[1].At.Equal(at.Add(2*time.Minute)) {
		t.Fatalf("second %+v", all[1])
	}
	list(ChatFilter{SessionUID: "uid-one"}, false, "second", "first")
	list(ChatFilter{SessionUID: "uid-planner"}, false, "third", "first")
	list(ChatFilter{Since: at.Add(2 * time.Minute), Until: at.Add(3 * time.Minute)}, false, "second")
	list(ChatFilter{Limit: 3}, false, "third", "second", "first")
	page := list(ChatFilter{Limit: 1}, true, "third")
	list(ChatFilter{After: TriggerCursor{page[0].At, page[0].ID}}, false, "second", "first")
	list(ChatFilter{Bytes: 1}, true, "third")
	page = list(ChatFilter{Bytes: len("thirdsecond")}, true, "third", "second")
	list(ChatFilter{Bytes: len("thirdsecond"), After: TriggerCursor{page[1].At, page[1].ID}}, false, "first")

	_, err := q.db.Exec(ctx, `UPDATE chat_messages SET erase_at = now() WHERE id = ANY($1)`, []uuid.UUID{first, third})
	check(t, err)
	list(ChatFilter{}, false, "second")
	if _, err := q.GetChat(ctx, "ns", "room", first); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired: %v", err)
	}
	check(t, q.EraseTriggers(ctx))
	var left int
	check(t, q.db.QueryRow(ctx, `SELECT count(*) FROM chat_messages`).Scan(&left))
	if left != 2 {
		t.Fatalf("%d messages left", left)
	}
}

// The borders of a page by bytes and by limit; "é" is two bytes.
func TestListChatPages(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	object(t, q, SessionRef{"ns", "one"}, PoolRef{})
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	big := strings.Repeat("x", 100<<10)
	for n, text := range []string{"éé", big, "cc", "d"} {
		send := chatSend(text, "one")
		send.Message.At = at.Add(time.Duration(n) * time.Minute)
		must(q.SendChat(ctx, send))(t)
	}
	// The newest first: d, cc, big, éé.
	for _, c := range []struct {
		limit, bytes int
		want         []int
	}{
		{0, 0, []int{1, 2, len(big), 4}},
		{0, 1, []int{1}},
		{0, 2, []int{1}},
		{0, 3, []int{1, 2}},
		{0, len(big) + 2, []int{1, 2}},
		{0, len(big) + 3, []int{1, 2, len(big)}},
		{0, len(big) + 6, []int{1, 2, len(big)}},
		{0, len(big) + 7, []int{1, 2, len(big), 4}},
		{2, len(big) + 7, []int{1, 2}},
		{3, 3, []int{1, 2}},
		{4, 0, []int{1, 2, len(big), 4}},
	} {
		messages, more, err := q.ListChat(ctx, ChatFilter{Limit: c.limit, Bytes: c.bytes})
		check(t, err)
		var got []int
		for _, m := range messages {
			got = append(got, len(m.Text))
		}
		if !slices.Equal(got, c.want) || more != (len(c.want) < 4) {
			t.Errorf("limit %d bytes %d: %v, more %v; want %v", c.limit, c.bytes, got, more, c.want)
		}
		if len(messages) == 2 {
			// One over the limit of bytes is a page of its own.
			after := TriggerCursor{messages[1].At, messages[1].ID}
			rest, more, err := q.ListChat(ctx, ChatFilter{Limit: c.limit, Bytes: 3, After: after})
			check(t, err)
			if len(rest) != 1 || rest[0].Text != big || !more {
				t.Errorf("limit %d, after two: %d messages, more %v", c.limit, len(rest), more)
			}
		}
	}
}

func TestLiving(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	waiting := store(t, q, Event{Pool: poolA, Prompt: "p"}).Session
	for _, name := range []string{"busy", "quiet", "over"} {
		object(t, q, SessionRef{"ns", name}, poolB)
	}
	turn := func(name string, run int32, since time.Time) {
		t.Helper()
		check(t, q.CountEvents(ctx, metrics.Run{UID: "uid-" + name, Run: run, Namespace: "ns", Session: name}, 1,
			metrics.RunState{OpenSince: since}, nil))
	}
	turn("busy", 1, time.Now())
	turn("quiet", 1, time.Now())
	turn("quiet", 2, time.Time{})
	check(t, q.End(ctx, SessionRef{"ns", "over"}, "uid-over", "stopped"))
	must(q.Warm(ctx, []WarmPool{{Pool: poolA, Generation: 1, Want: 1, Slots: 3}}))(t)
	empty := idle(t, q)[0]
	if _, err := q.AddMessage(ctx, empty, "m", "hi", LaneRegular, Trigger{}, Log{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a message to a warm one: %v", err)
	}

	want := []Living{
		{Ref: SessionRef{"ns", "busy"}, UID: "uid-busy", Pool: "b", Working: true},
		{Ref: SessionRef{"ns", "quiet"}, UID: "uid-quiet", Pool: "b"},
		{Ref: waiting, Pool: "a"},
	}
	if got := must(q.Living(ctx, "ns"))(t); !slices.Equal(got, want) {
		t.Fatalf("living %+v", got)
	}
	// Taken, it is one like the others.
	check(t, q.Release(ctx, must(q.Claim(ctx, wide))(t).ID, true))
	if out := store(t, q, Event{Pool: poolA, Prompt: "p", PoolGeneration: 1}); out.Session != empty {
		t.Fatalf("taken %+v", out)
	}
	if got := must(q.Living(ctx, "ns"))(t); !slices.ContainsFunc(got, func(l Living) bool { return l.Ref == empty }) {
		t.Fatalf("living %+v", got)
	}
}
