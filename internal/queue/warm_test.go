package queue

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"
)

func warmPool(want, slots int) WarmPool {
	return WarmPool{Pool: poolA, Generation: 1, Want: want, Slots: slots}
}

// warm runs Warm and returns the items of the Sessions that have to go.
func warm(t *testing.T, q *Postgres, pools ...WarmPool) []Item {
	t.Helper()
	return must(q.Warm(t.Context(), pools))(t)
}

// idle returns the empty Sessions no event took and that did not end.
func idle(t *testing.T, q *Postgres) []SessionRef {
	t.Helper()
	var out []SessionRef
	for _, i := range must(q.Active(t.Context()))(t) {
		if i.Kind == KindWarm && !must(q.Session(t.Context(), i.Session))(t).Ended {
			if i.State != StateClaimed || i.Session.Name != "session-"+i.ID.String() {
				t.Fatalf("warm item %+v", i)
			}
			out = append(out, i.Session)
		}
	}
	return out
}

func drop(t *testing.T, q *Postgres, items []Item) {
	t.Helper()
	for _, i := range items {
		check(t, q.Drop(t.Context(), i.ID, "replaced"))
	}
}

// claimed adds n events and claims them.
func claimed(t *testing.T, q *Postgres, n int) {
	t.Helper()
	for range n {
		add(t, q, poolA, "p", 0)
		if i := must(q.Claim(t.Context(), wide))(t); i == nil {
			t.Fatal("nothing claimed")
		}
	}
}

func TestWarmSessions(t *testing.T) {
	held := func(want, slots int) WarmPool {
		p := warmPool(want, slots)
		p.Held = true
		return p
	}
	two := func(t *testing.T, q *Postgres) { warm(t, q, warmPool(2, 3)) }
	for name, c := range map[string]struct {
		setup               func(*testing.T, *Postgres)
		pools               []WarmPool
		living, made, ended int
	}{
		"nothing there":  {nil, []WarmPool{warmPool(2, 3)}, 2, 2, 0},
		"all there":      {two, []WarmPool{warmPool(2, 3)}, 2, 0, 0},
		"two are active": {func(t *testing.T, q *Postgres) { claimed(t, q, 2) }, []WarmPool{warmPool(2, 3)}, 1, 1, 0},
		"one waits and all slots are warm": {func(t *testing.T, q *Postgres) {
			warm(t, q, warmPool(3, 3))
			add(t, q, poolA, "waits", 0)
		}, []WarmPool{warmPool(3, 3)}, 2, 0, 1},
		"held":                  {nil, []WarmPool{held(2, 3)}, 0, 0, 0},
		"held, a new one waits": {func(t *testing.T, q *Postgres) { two(t, q); add(t, q, poolA, "waits", 0) }, []WarmPool{held(2, 2)}, 2, 0, 0},
		"held, a resume waits": {func(t *testing.T, q *Postgres) {
			two(t, q)
			must(q.EnqueueResume(t.Context(), SessionRef{"ns", "old"}, poolA, 0))(t)
		}, []WarmPool{held(2, 2)}, 1, 0, 1},
		"another generation": {two, []WarmPool{{Pool: poolA, Generation: 2, Want: 2, Slots: 3}}, 1, 1, 2},
		"a refused pool":     {two, []WarmPool{warmPool(2, 0)}, 0, 0, 2},
		"a pool not given":   {two, []WarmPool{{Pool: poolB, Generation: 1, Want: 0, Slots: 3}}, 0, 0, 2},
		"fewer wanted":       {two, []WarmPool{warmPool(1, 3)}, 1, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			q, _ := newQueue(t)
			if c.setup != nil {
				c.setup(t, q)
			}
			before := idle(t, q)
			for n := range 2 {
				ended := warm(t, q, c.pools...)
				now := idle(t, q)
				made := 0
				for _, s := range now {
					if !slices.Contains(before, s) {
						made++
					}
				}
				if len(now) != c.living || made != c.made || len(ended) != c.ended {
					t.Fatalf("pass %d: %d living, %d made, %d ending, want %d, %d, %d",
						n, len(now), made, len(ended), c.living, c.made, c.ended)
				}
			}
		})
	}
}

func TestWarmSessionsComeBack(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()

	// Nothing is made while the item that could not start is not done.
	warm(t, q, warmPool(3, 3))
	waits := add(t, q, poolA, "waits", 0)
	drop(t, q, warm(t, q, warmPool(3, 3)))
	must(q.Claim(ctx, wide))(t)
	warm(t, q, warmPool(3, 3))
	if got := idle(t, q); len(got) != 2 {
		t.Fatalf("beside its item: %v", got)
	}
	check(t, q.Release(ctx, waits.ID, true))
	warm(t, q, warmPool(3, 3))
	if got := idle(t, q); len(got) != 3 {
		t.Fatalf("after its item: %v", got)
	}

	// A held one is taken again once the pool is not held.
	held := warmPool(3, 3)
	held.Held = true
	warm(t, q, held)
	e := Event{Pool: poolA, Prompt: "p", PoolGeneration: 1}
	if out := store(t, q, e); out.Item.State != StateQueued {
		t.Fatalf("held: %+v", out)
	} else {
		check(t, q.Remove(ctx, out.Item.ID))
	}
	warm(t, q, warmPool(3, 3))
	if out := store(t, q, e); out.Item.State != StateClaimed {
		t.Fatalf("no longer held: %+v", out)
	}

	// After a failed one the pool pauses.
	drop(t, q, warm(t, q))
	warm(t, q, warmPool(1, 3))
	failed := idle(t, q)
	if len(failed) != 1 {
		t.Fatalf("idle %v", failed)
	}
	for _, reason := range []string{"failed", "removed"} {
		if !must(q.Unused(ctx, failed[0], "uid", reason))(t) {
			t.Fatalf("not unused: %s", reason)
		}
	}
	if got := must(q.Session(ctx, failed[0]))(t); got.Reason != "failed" || got.UID != "uid" {
		t.Fatalf("session %+v", got)
	}
	drop(t, q, warm(t, q, warmPool(1, 3)))
	if got := idle(t, q); len(got) != 0 {
		t.Fatalf("made within the pause: %v", got)
	}
	_, err := q.db.Exec(ctx, `UPDATE sessions SET ended_at = now() - interval '1 minute' WHERE reason = 'failed'`)
	check(t, err)
	warm(t, q, warmPool(1, 3))
	if got := idle(t, q); len(got) != 1 {
		t.Fatalf("after the pause: %v", got)
	}
}

// The object of one that ended before its first look must not bring it back.
func TestAnEndedWarmOneStaysEnded(t *testing.T) {
	q, _ := newQueue(t)
	warm(t, q, warmPool(1, 1))
	s := idle(t, q)[0]
	gone := warm(t, q)
	item := object(t, q, s, poolA)
	if got := must(q.Session(t.Context(), s))(t); !got.Ended || got.Reason != "replaced" || item.ID != gone[0].ID {
		t.Fatalf("session %+v, item %+v", got, item)
	}
}

func TestAnEventTakesTheWarmOne(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	event := Event{
		Pool: poolA, DedupID: "d", Key: "k", Prompt: "do it", Priority: 4, Labels: map[string]string{"k": "v"},
		Trigger: Trigger{Kind: "webhook", ID: "d"}, Log: Log{Hours: 1}, Slots: 1, PoolGeneration: 1,
	}
	warm(t, q, warmPool(1, 1))
	s := idle(t, q)[0]
	object(t, q, s, poolA)
	if ok := must(q.Bind(ctx, s, 1))(t); !ok {
		t.Fatal("not bound")
	}
	out := store(t, q, event)
	i := out.Item
	if out.Outcome != OutcomeStarted || out.Session != s || i.Kind != KindNew || i.State != StateClaimed || i.ClaimedAt.IsZero() ||
		i.Prompt != "do it" || i.Priority != 4 || i.Labels["k"] != "v" || i.DedupID != "d" || i.Session != s {
		t.Fatalf("taken %+v", out)
	}
	if got := must(q.Pending(ctx, s))(t); len(got) != 1 || got[0].Text != "do it" || got[0].DedupID != promptID {
		t.Fatalf("messages %+v", got)
	}
	if got := must(q.GetTrigger(ctx, out.Log))(t); got.Outcome != OutcomeStarted || got.Session != s.Name ||
		got.SessionUID != "uid-"+s.Name || got.Run != 1 {
		t.Fatalf("entry %+v", got)
	}
	if got := must(q.Session(ctx, s))(t); got.Key != "k" || got.Trigger.ID != "d" {
		t.Fatalf("session %+v", got)
	}
	if got := totals(t, q)["aaso_queue_wait_seconds_count ns/a,new"]; got != 1 {
		t.Fatalf("waits %v", got)
	}
	if again := store(t, q, event); !again.Duplicate || again.Session != s || again.Item.ID != i.ID {
		t.Fatalf("again %+v", again)
	}
	if must(q.Unused(ctx, s, "uid-"+s.Name, "replaced"))(t) || must(q.Session(ctx, s))(t).Ended {
		t.Fatal("a taken one ended as unused")
	}
}

func TestWhenNoWarmOneIsTaken(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	e := Event{Pool: poolA, DedupID: "old", Key: "old", Prompt: "p"}
	first := store(t, q, e)
	must(q.Claim(ctx, wide))(t)
	warm(t, q, warmPool(1, 3))
	left := idle(t, q)
	takes := func(what string, e Event) {
		t.Helper()
		store(t, q, e)
		if got := idle(t, q); !slices.Equal(got, left) {
			t.Fatalf("%s took it", what)
		}
	}
	takes("a known id", Event{Pool: poolA, DedupID: "old", Prompt: "p", PoolGeneration: 1})
	takes("a known key", Event{Pool: poolA, Key: "old", Prompt: "p", PoolGeneration: 1})
	takes("another generation", Event{Pool: poolA, Prompt: "p", PoolGeneration: 2})
	takes("something waits", Event{Pool: poolA, Prompt: "p", PoolGeneration: 1})
	if first.Outcome != OutcomeStarted {
		t.Fatalf("%+v", first)
	}

	// Slots counts what waits and runs, not the warm ones. Here two wait and one runs.
	e = Event{Pool: poolA, Prompt: "p", Slots: 4}
	if out := store(t, q, e); out.Outcome != OutcomeStarted {
		t.Fatalf("a slot is free beside the warm one: %+v", out)
	}
	if out := store(t, q, e); out.Outcome != OutcomeMissed {
		t.Fatalf("no slot: %+v", out)
	}

	// The cap of Claim counts the warm one.
	l := Limits{Pools: map[PoolRef]int{poolA: 3}}
	must(q.Claim(ctx, l))(t)
	if i := must(q.Claim(ctx, l))(t); i != nil {
		t.Fatalf("over the cap: %+v", i)
	}
	if queued, running, err := q.Counts(ctx, poolA); err != nil || queued != 2 || running != 2 {
		t.Fatalf("counts %d %d %v", queued, running, err)
	}
}

func TestAKeyTakesOneWarmSession(t *testing.T) {
	q, schema := newQueue(t)
	other := open(t, schema)
	warm(t, q, warmPool(3, 3))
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
			e := keyed(poolA, fmt.Sprint(n), "k", "p")
			e.PoolGeneration = 1
			out, err := c.Store(t.Context(), e)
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
	if got := idle(t, q); len(got) != 2 {
		t.Fatalf("still warm: %v", got)
	}
}

func TestTakenOrEnded(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	for n := range 50 {
		p := PoolRef{"ns", fmt.Sprint("p", n)}
		warm(t, q, WarmPool{Pool: p, Generation: 1, Want: 1, Slots: 1})
		var s SessionRef
		var item uuid.UUID
		check(t, q.db.QueryRow(ctx, `SELECT session_ns, session_name, id FROM items WHERE pool_name = $1`, p.Name).
			Scan(&s.Namespace, &s.Name, &item))
		var (
			wg     sync.WaitGroup
			out    Stored
			unused bool
			errs   [2]error
		)
		wg.Go(func() { out, errs[0] = q.Store(ctx, Event{Pool: p, Prompt: "p", PoolGeneration: 1}) })
		wg.Go(func() { unused, errs[1] = q.Unused(ctx, s, "", "failed") })
		wg.Wait()
		check(t, errors.Join(errs[:]...))
		if unused == (out.Session == s) || unused == (out.Item.ID == item) {
			t.Fatalf("round %d: unused %v, event %+v", n, unused, out)
		}
		// The rounds after it must find no warm one of this pool.
		drop(t, q, warm(t, q))
	}
}
