package queue

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func keyed(p PoolRef, id, key, prompt string) Event {
	return Event{
		Pool: p, DedupID: id, Key: key, Prompt: prompt, Followup: "more " + prompt,
		Trigger: Trigger{Kind: "webhook", Name: "hook", ID: id, From: "someone"},
	}
}

func texts(t *testing.T, q *Postgres, s SessionRef) []string {
	t.Helper()
	var out []string
	for _, m := range must(q.Messages(t.Context(), s))(t) {
		out = append(out, m.Text)
	}
	return out
}

func TestStoreByKey(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	first := store(t, q, keyed(poolA, "1", "k", "one"))
	if first.Outcome != OutcomeStarted || first.Session.Name != "session-"+first.Item.ID.String() || first.Item.Session.Name != "" {
		t.Fatalf("first %+v", first)
	}
	second := store(t, q, keyed(poolA, "2", "k", "two"))
	if second.Outcome != OutcomeSent || second.Session != first.Session || second.Message.Trigger.ID != "2" {
		t.Fatalf("second %+v", second)
	}
	// The prompt goes ahead of what came while the item waited.
	check(t, q.AddFirst(ctx, first.Session, promptID, "one"))
	check(t, q.AddFirst(ctx, first.Session, promptID, "one"))
	if got := texts(t, q, first.Session); !slices.Equal(got, []string{"one", "more two"}) {
		t.Fatalf("messages %q", got)
	}
	got := must(q.Session(ctx, first.Session))(t)
	if got.Pool != "a" || got.Key != "k" || got.Unread != 2 || got.Ended || got.Trigger.ID != "1" {
		t.Fatalf("session %+v", got)
	}
	// A pool that is changed or deleted leaves the living one as it is.
	if other := store(t, q, keyed(poolB, "3", "k", "three")); other.Outcome != OutcomeStarted || other.Session == first.Session {
		t.Fatalf("another pool %+v", other)
	}
	check(t, q.End(ctx, first.Session, "", "stopped"))
	if third := store(t, q, keyed(poolA, "4", "k", "four")); third.Outcome != OutcomeStarted || third.Session == first.Session {
		t.Fatalf("after the end %+v", third)
	}
}

func TestStoreByKeyAtOnce(t *testing.T) {
	q, schema := newQueue(t)
	other := open(t, schema)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		seen = map[Outcome]int{}
		refs = map[SessionRef]bool{}
	)
	for n := range 20 {
		c := q
		if n%2 == 0 {
			c = other
		}
		wg.Go(func() {
			out, err := c.Store(t.Context(), keyed(poolA, fmt.Sprint(n), "k", "p"))
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			seen[out.Outcome]++
			refs[out.Session] = true
		})
	}
	wg.Wait()
	if seen[OutcomeStarted] != 1 || seen[OutcomeSent] != 19 || len(refs) != 1 {
		t.Fatalf("%v in %d sessions", seen, len(refs))
	}
}

func TestAnIDCountsOncePerPool(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	events := []Event{keyed(poolA, "first", "k", "one"), keyed(poolA, "follow", "k", "two")}
	var stored []Stored
	for _, e := range events {
		e.Log = Log{Hours: 1}
		stored = append(stored, store(t, q, e))
	}
	again := func(when string) {
		t.Helper()
		for n, e := range events {
			got := store(t, q, e)
			if !got.Duplicate || got.Item.ID != stored[n].Item.ID || got.Message.ID != stored[n].Message.ID ||
				got.Outcome != stored[n].Outcome || got.Log != stored[n].Log || got.Log == uuid.Nil {
				t.Fatalf("%s: %+v, first %+v", when, got, stored[n])
			}
		}
	}
	again("alive")
	check(t, q.End(ctx, stored[0].Session, "", "stopped"))
	again("ended")
	check(t, q.Forget(ctx, stored[0].Session))
	again("forgotten")
	check(t, q.Purge(ctx, time.Hour))
	again("within the retention")
	check(t, q.Purge(ctx, 0))
	if got := store(t, q, events[0]); got.Duplicate || got.Outcome != OutcomeStarted {
		t.Fatalf("after the retention %+v", got)
	}
}

func TestAMessageAgainstTheIdleEnd(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	for n := range 200 {
		s := SessionRef{"ns", fmt.Sprint("s", n)}
		object(t, q, s, PoolRef{})
		var (
			wg          sync.WaitGroup
			ended       bool
			addErr, err error
		)
		wg.Go(func() {
			_, addErr = q.AddMessage(ctx, s, "1", "hi", LaneRegular, Trigger{}, Log{})
		})
		wg.Go(func() { ended, err = q.EndIdle(ctx, s, "uid-"+s.Name, ReasonIdle, "") })
		wg.Wait()
		check(t, err)
		stored := addErr == nil
		if !stored && !errors.Is(addErr, ErrNotFound) {
			t.Fatal(addErr)
		}
		if stored == ended {
			t.Fatalf("round %d: stored %v, ended %v", n, stored, ended)
		}
	}
}

func TestAnEndedSessionTakesNothing(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	object(t, q, s, PoolRef{})
	first := send(t, q, s, "old", "hi").Message
	check(t, q.End(ctx, s, "uid-s", "stopped"))
	check(t, q.End(ctx, s, "uid-s", "failed"))
	if got := must(q.Session(ctx, s))(t); !got.Ended || got.Reason != "stopped" {
		t.Fatalf("%+v", got)
	}
	if _, err := q.AddMessage(ctx, s, "new", "hi", LaneRegular, Trigger{}, Log{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("new id: %v", err)
	}
	if got := send(t, q, s, "old", "hi"); !got.Duplicate || got.Message.ID != first.ID {
		t.Fatalf("old id %+v", got)
	}
	// A new object of the name.
	must(q.EnqueueSession(ctx, s, "uid-next", PoolRef{}, 0, Trigger{}, Log{}))(t)
	if got := send(t, q, s, "old", "hi"); got.Duplicate {
		t.Fatalf("a new Session knows the old id: %+v", got)
	}
}

func TestRevive(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	idle := store(t, q, keyed(poolA, "1", "k", "one")).Session
	alive := func() Session {
		t.Helper()
		return must(q.Session(ctx, idle))(t)
	}
	if !must(q.EndIdle(ctx, idle, "u", ReasonIdle, ""))(t) {
		t.Fatal("not ended")
	}
	check(t, q.Revive(ctx, idle, "u"))
	if got := alive(); got.Ended || got.Key != "k" || got.UID != "u" {
		t.Fatalf("revived %+v", got)
	}

	must(q.EndIdle(ctx, idle, "u", ReasonIdle, ""))(t)
	other := store(t, q, keyed(poolA, "2", "k", "two"))
	check(t, q.Revive(ctx, idle, "u"))
	if got := alive(); got.Ended || got.Key != "" || other.Outcome != OutcomeStarted {
		t.Fatalf("with its key taken %+v %+v", got, other)
	}

	check(t, q.End(ctx, idle, "u", "stopped"))
	check(t, q.Revive(ctx, idle, "u"))
	if got := alive(); !got.Ended {
		t.Fatalf("the mark of End went: %+v", got)
	}
}

func TestEndIdleKeepsItsReason(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := store(t, q, keyed(poolA, "1", "k", "one")).Session
	end := func() bool {
		t.Helper()
		return must(q.EndIdle(ctx, s, "u", ReasonSelfClosed, "done\x00 here"))(t)
	}
	row := func() Session {
		t.Helper()
		return must(q.Session(ctx, s))(t)
	}
	m := send(t, q, s, "m", "hi").Message
	if end() || row().Ended || row().Message != "" {
		t.Fatalf("with a message waiting %+v", row())
	}
	check(t, q.MarkDelivered(ctx, m.ID, "t"))
	if got := row(); !end() || row().Reason != ReasonSelfClosed || row().Message != "done here" {
		t.Fatalf("%+v %+v", got, row())
	}
	check(t, q.Revive(ctx, s, "u"))
	if got := row(); got.Ended || got.Reason != "" || got.Message != "" {
		t.Fatalf("revived %+v", got)
	}
	end()
	check(t, q.Forget(ctx, s))
	if got := row(); got.Message != "" {
		t.Fatalf("forgotten %+v", got)
	}
}

func TestStoreNeedsASlot(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	event := func(id, key string) Event {
		e := keyed(poolA, id, key, id)
		e.Slots, e.Log = 1, Log{Hours: 1}
		return e
	}
	want := func(id, key string, o Outcome) {
		t.Helper()
		if got := store(t, q, event(id, key)); got.Outcome != o {
			t.Fatalf("%s: %+v", id, got)
		}
	}
	want("free", "k", OutcomeStarted)
	want("waiting", "", OutcomeMissed)
	claimed := must(q.Claim(ctx, wide))(t)
	want("claimed", "", OutcomeMissed)
	want("joins", "k", OutcomeSent)
	check(t, q.Release(ctx, claimed.ID, true))
	got := store(t, q, event("claimed", ""))
	if got.Outcome != OutcomeMissed || !got.Duplicate {
		t.Fatalf("repeat of a missed one %+v", got)
	}
	if e := must(q.GetTrigger(ctx, got.Log))(t); e.Outcome != OutcomeMissed || e.Reason != "no_slot" || e.Session != "" {
		t.Fatalf("entry %+v", e)
	}
	want("free again", "", OutcomeStarted)
}

// A Session stored a moment ago is not claimed yet, but the pool still has room beside it.
func TestWaitingSessionsTakeTheFreeSlots(t *testing.T) {
	q, _ := newQueue(t)
	event := func(id string) Event {
		e := keyed(poolA, id, id, id)
		e.Slots = 3
		return e
	}
	for n, want := range []Outcome{OutcomeStarted, OutcomeStarted, OutcomeStarted, OutcomeMissed} {
		if got := store(t, q, event(fmt.Sprint(n))); got.Outcome != want {
			t.Fatalf("event %d: %+v", n, got)
		}
	}
	must(q.Claim(t.Context(), wide))(t)
	if got := store(t, q, event("one claimed, two waiting")); got.Outcome != OutcomeMissed {
		t.Fatalf("full pool: %+v", got)
	}
}

func TestASessionThatEndedBeforeItsFirstRunFailed(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "by-hand"}
	must(q.EnqueueSession(ctx, s, "u", PoolRef{}, 0, Trigger{Kind: "resource"}, Log{Hours: 1}))(t)
	stored := keyed(poolA, "1", "", "p")
	stored.Log = Log{Hours: 1}
	fromPool := store(t, q, stored)
	for _, ref := range []SessionRef{s, fromPool.Session} {
		check(t, q.End(ctx, ref, "", "stopped"))
		check(t, q.Cancel(ctx, ref))
		check(t, q.Forget(ctx, ref))
	}
	all := must(q.ListTriggers(ctx, TriggerFilter{}))(t)
	if len(all) != 2 {
		t.Fatalf("list %+v", all)
	}
	for _, e := range all {
		if e.Outcome != OutcomeFailed || e.Reason != "stopped" {
			t.Errorf("entry %+v", e)
		}
	}
}

// Reject, Sending and requeue lock a message and then its log entry; Forget must not do the
// reverse.
func TestForgetBesideADelivery(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	object(t, q, s, PoolRef{})
	m := must(q.AddMessage(ctx, s, "1", "text", LaneRegular, Trigger{Kind: "api"}, Log{Hours: 1}))(t)
	tx := must(q.db.Begin(ctx))(t)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err := tx.Exec(ctx, `UPDATE messages SET sent_run = 1 WHERE id = $1`, m.Message.ID)
	check(t, err)
	forgot := make(chan error, 1)
	go func() { forgot <- q.Forget(ctx, s) }()
	for waiting := 0; waiting == 0; time.Sleep(10 * time.Millisecond) {
		check(t, q.db.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid))`,
			tx.Conn().PgConn().PID()).Scan(&waiting))
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
	}
	_, err = tx.Exec(ctx, `UPDATE triggers SET run = 1 WHERE id = $1`, m.Log)
	check(t, err)
	check(t, tx.Commit(ctx))
	check(t, <-forgot)
}

func TestTheTriggerLog(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	entry := func(id uuid.UUID) TriggerEntry {
		t.Helper()
		return must(q.GetTrigger(ctx, id))(t)
	}
	want := func(name string, id uuid.UUID, o Outcome, reason, uid string, run int32) {
		t.Helper()
		if e := entry(id); e.Outcome != o || e.Reason != reason || e.SessionUID != uid || e.Run != run {
			t.Errorf("%s: %+v", name, e)
		}
	}
	// start stores one event in a pool of its own.
	start := func(pool string) Stored {
		t.Helper()
		e := keyed(PoolRef{"ns", pool}, "1", "k", "p")
		e.Log = Log{Hours: 1, Headers: map[string]string{"h": "v"}, Body: []byte("{}")}
		return store(t, q, e)
	}
	// run gives the stored item its object and a slot.
	run := func(s Stored) string {
		t.Helper()
		claimed := must(q.Claim(ctx, wide))(t)
		object(t, q, claimed.Session, claimed.Pool)
		return "uid-" + s.Session.Name
	}

	ran := start("ran")
	e := entry(ran.Log)
	if e.Session != ran.Session.Name || e.Pool != "ran" || e.Trigger.From != "someone" || e.Headers["h"] != "v" ||
		string(e.Body) != "{}" || time.Until(e.EraseAt) > time.Hour {
		t.Fatalf("entry %+v", e)
	}
	want("waiting", ran.Log, OutcomeStarted, "", "", 0)
	uid := run(ran)
	must(q.Bind(ctx, ran.Session, 1))(t)
	want("bound", ran.Log, OutcomeStarted, "", uid, 1)
	follow := must(q.AddMessage(ctx, ran.Session, "2", "more", LaneRegular, Trigger{Kind: "api", ID: "2"}, Log{Hours: 1}))(t)
	want("message waiting", follow.Log, OutcomeSent, "", uid, 0)
	check(t, q.Sending(ctx, follow.Message.ID, 2))
	want("sent to run 2", follow.Log, OutcomeSent, "", uid, 2)
	for n := range maxAttempts {
		check(t, q.Requeue(ctx, follow.Message.ID, n))
	}
	want("given up", follow.Log, OutcomeFailed, "dropped", uid, 2)

	removed := start("removed")
	check(t, q.Remove(ctx, removed.Item.ID))
	want("removed", removed.Log, OutcomeFailed, "removed", "", 0)
	if got := must(q.Session(ctx, removed.Session))(t); !got.Ended || got.Reason != "removed" {
		t.Errorf("removed session %+v", got)
	}
	dropped := start("dropped")
	check(t, q.Drop(ctx, dropped.Item.ID, "pool_deleted"))
	want("dropped", dropped.Log, OutcomeFailed, "pool_deleted", "", 0)

	deleted := start("deleted")
	run(deleted)
	pending := must(q.AddMessage(ctx, deleted.Session, "2", "more", LaneRegular, Trigger{Kind: "api"}, Log{Hours: 1}))(t)
	check(t, q.Forget(ctx, deleted.Session))
	want("forgotten", pending.Log, OutcomeFailed, "session_ended", "uid-"+deleted.Session.Name, 0)

	unkept := store(t, q, keyed(PoolRef{"ns", "unkept"}, "1", "", "p"))
	if unkept.Log != uuid.Nil {
		t.Errorf("entry without history hours: %v", unkept.Log)
	}

	missed := TriggerEntry{
		ID: uuid.New(), Trigger: Trigger{Kind: "schedule", Name: "s", At: time.Now().Add(-time.Hour)},
		Namespace: "other", Pool: "a", Outcome: OutcomeMissed, Reason: "operator_down",
	}
	check(t, q.LogTrigger(ctx, missed, Log{Hours: 1, Body: []byte("x")}))
	check(t, q.LogTrigger(ctx, TriggerEntry{ID: missed.ID, Outcome: OutcomeFailed}, Log{Hours: 1}))
	want("there already", missed.ID, OutcomeMissed, "operator_down", "", 0)

	all := must(q.ListTriggers(ctx, TriggerFilter{}))(t)
	if len(all) != 7 || all[len(all)-1].ID != missed.ID || all[0].Body != nil || all[0].Headers != nil ||
		!slices.IsSortedFunc(all, func(a, b TriggerEntry) int { return b.Trigger.At.Compare(a.Trigger.At) }) {
		t.Fatalf("list %+v", all)
	}
	var pages []TriggerEntry
	f := TriggerFilter{Limit: 4}
	for {
		page := must(q.ListTriggers(ctx, f))(t)
		if len(page) == 0 {
			break
		}
		pages = append(pages, page...)
		f.After = TriggerCursor{page[len(page)-1].Trigger.At, page[len(page)-1].ID}
	}
	if !reflect.DeepEqual(pages, all) {
		t.Fatalf("pages %+v", pages)
	}
	for name, c := range map[string]struct {
		f TriggerFilter
		n int
	}{
		"served":      {TriggerFilter{Namespaces: []string{"ns"}}, 6},
		"pool token":  {TriggerFilter{Pools: []PoolRef{{"ns", "ran"}}}, 2},
		"no pool":     {TriggerFilter{Pools: []PoolRef{}}, 0},
		"namespace":   {TriggerFilter{Namespace: "other"}, 1},
		"kind":        {TriggerFilter{Kind: "webhook"}, 4},
		"name":        {TriggerFilter{Name: "s"}, 1},
		"pool":        {TriggerFilter{Pool: "ran"}, 2},
		"session run": {TriggerFilter{SessionUID: uid, Run: 2}, 1},
		"outcome":     {TriggerFilter{Outcome: OutcomeFailed}, 5},
		"since":       {TriggerFilter{Since: time.Now().Add(-time.Minute)}, 6},
		"until":       {TriggerFilter{Until: time.Now().Add(-time.Minute)}, 1},
	} {
		if got := must(q.ListTriggers(ctx, c.f))(t); len(got) != c.n {
			t.Errorf("%s: %d entries", name, len(got))
		}
	}

	_, err := q.db.Exec(ctx, `UPDATE triggers SET erase_at = now() WHERE id = $1`, missed.ID)
	check(t, err)
	if _, err := q.GetTrigger(ctx, missed.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("an erased entry: %v", err)
	}
	check(t, q.EraseTriggers(ctx))
	var left int
	check(t, q.db.QueryRow(ctx, `SELECT count(*) FROM triggers`).Scan(&left))
	if left != 6 {
		t.Errorf("%d rows left", left)
	}
	// A Session removed before it ran never gets the run of the next one of its name.
	again := SessionRef{"ns", "again"}
	object := func(uid string) Item {
		return must(q.EnqueueSession(ctx, again, uid, PoolRef{}, 0, Trigger{Kind: "resource"}, Log{Hours: 1}))(t)
	}
	check(t, q.Remove(ctx, object("first").ID))
	check(t, q.Forget(ctx, again))
	object("second")
	for must(q.Claim(ctx, wide))(t).Session != again {
	}
	must(q.Bind(ctx, again, 1))(t)
	for _, e := range must(q.ListTriggers(ctx, TriggerFilter{Kind: "resource"}))(t) {
		if (e.Run == 1) != (e.SessionUID == "second") {
			t.Errorf("after the bind: %+v", e)
		}
	}

}

func TestUpgradeFrom07(t *testing.T) {
	q, schema := newQueue(t)
	ctx := t.Context()
	// Back to the schema of 0.7.0, with what its operator leaves behind.
	_, err := q.db.Exec(ctx, `DELETE FROM migrations WHERE name IN ('0007_sessions.sql', '0008_self_close.sql');
		ALTER TABLE items DROP COLUMN session;
		ALTER TABLE messages DROP COLUMN session, DROP COLUMN trigger, DROP COLUMN log;
		ALTER TABLE history DROP COLUMN trigger, DROP COLUMN message;
		DROP TABLE pool_ids, triggers, sessions;
		CREATE UNIQUE INDEX items_event ON items (pool_ns, pool_name, dedup_id) WHERE dedup_id <> '';
		CREATE UNIQUE INDEX messages_dedup ON messages (session_ns, session_name, dedup_id) WHERE dedup_id <> '';
		INSERT INTO items (id, kind, state, pool_ns, pool_name, session_ns, session_name, dedup_id, prompt) VALUES
			('00000000-0000-0000-0000-000000000001', 'new', 'queued', 'ns', 'a', '', '', 'waiting', 'p'),
			('00000000-0000-0000-0000-000000000002', 'new', 'done', 'ns', 'a', 'ns', 'finished', 'finished', 'p'),
			('00000000-0000-0000-0000-000000000003', 'new', 'done', 'ns', 'a', 'ns', 'cut', 'cut', 'p'),
			('00000000-0000-0000-0000-000000000004', 'new', 'done', 'ns', 'a', '', '', 'blanked', '');
		INSERT INTO messages (session_ns, session_name, dedup_id, text, lane) VALUES ('ns', 'finished', 'm', 'hi', 'next');
		INSERT INTO runs (session_uid, run, session_ns, session_name, pool, agent) VALUES
			('u-finished', 1, 'ns', 'finished', 'ns/a', 'ns/x'), ('u-cut', 1, 'ns', 'cut', 'ns/a', 'ns/x')`,
		pgx.QueryExecModeSimpleProtocol)
	check(t, err)
	q = open(t, schema)
	for _, id := range []string{"waiting", "finished", "cut", "blanked"} {
		if got := store(t, q, Event{Pool: poolA, DedupID: id, Prompt: "again"}); !got.Duplicate || got.Outcome != OutcomeStarted {
			t.Errorf("%s: %+v", id, got)
		}
	}
	if got := send(t, q, SessionRef{"ns", "finished"}, "m", "hi"); !got.Duplicate {
		t.Errorf("message id %+v", got)
	}
	waiting := must(q.Claim(ctx, wide))(t)
	if waiting == nil || waiting.DedupID != "waiting" {
		t.Fatalf("claimed %+v", waiting)
	}
	for name, uid := range map[string]string{waiting.Session.Name: "", "finished": "u-finished", "cut": "u-cut"} {
		if got := must(q.Session(ctx, SessionRef{"ns", name}))(t); got.Ended || got.UID != uid || got.Pool != "a" {
			t.Errorf("%s: %+v", name, got)
		}
	}
	blanked := SessionRef{"ns", "session-00000000-0000-0000-0000-000000000004"}
	if got := must(q.Session(ctx, blanked))(t); !got.Ended {
		t.Errorf("blanked %+v", got)
	}
}
