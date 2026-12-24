package queue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	dsn     string
	schemas atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	if err := exec.Command("docker", "info").Run(); err != nil {
		if os.Getenv("CI") != "" {
			log.Printf("FAIL: the queue tests need Docker: %v", err)
			return 1
		}
		log.Printf("SKIP internal/queue: the tests need Docker: %v", err)
		return 0
	}
	// timeout stops the container even if the test binary dies without cleanup.
	out, err := exec.Command("docker", "run", "-d", "--rm", "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
		"postgres:17-alpine", "900", "docker-entrypoint.sh", "postgres",
		"-c", "max_connections=300").Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			log.Printf("%s", ee.Stderr)
		}
		log.Printf("FAIL: start postgres: %v", err)
		return 1
	}
	id := strings.TrimSpace(string(out))
	defer func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() }()
	port, err := exec.Command("docker", "port", id, "5432/tcp").Output()
	if err != nil {
		log.Printf("FAIL: container port: %v", err)
		return 1
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(port)), "\n")
	dsn = "postgres://postgres@" + addr + "/postgres?sslmode=disable"
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		c, err := pgx.Connect(context.Background(), dsn)
		if err == nil {
			_ = c.Close(context.Background())
			break
		}
		if time.Now().After(deadline) {
			log.Printf("FAIL: postgres not ready: %v", err)
			return 1
		}
	}
	return m.Run()
}

func open(t *testing.T, schema string) *Postgres {
	t.Helper()
	q, err := Open(t.Context(), Config{DSN: dsn, Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Close)
	return q
}

func newQueue(t *testing.T) (*Postgres, string) {
	t.Helper()
	t.Parallel()
	schema := fmt.Sprintf("t%d", schemas.Add(1))
	return open(t, schema), schema
}

var (
	poolA = PoolRef{"ns", "a"}
	poolB = PoolRef{"ns", "b"}
	wide  = Limits{Default: 100}
)

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func add(t *testing.T, q *Postgres, p PoolRef, prompt string, priority int) Item {
	t.Helper()
	out := store(t, q, Event{Pool: p, Prompt: prompt, Priority: priority})
	if out.Duplicate || out.Outcome != OutcomeStarted {
		t.Fatalf("%s: %+v", prompt, out)
	}
	return out.Item
}

func store(t *testing.T, q *Postgres, e Event) Stored {
	t.Helper()
	return must(q.Store(t.Context(), e))(t)
}

// object queues the Session object of s, whose uid is "uid-" and its name.
func object(t *testing.T, q *Postgres, s SessionRef, p PoolRef) Item {
	t.Helper()
	return must(q.EnqueueSession(t.Context(), s, "uid-"+s.Name, p, 0, Trigger{Kind: "resource", Name: s.Name}, Log{}))(t)
}

// send stores a message for a living Session.
func send(t *testing.T, q *Postgres, s SessionRef, id, text string) Stored {
	t.Helper()
	return must(q.AddMessage(t.Context(), s, id, text, LaneRegular, Trigger{Kind: "api", ID: id}, Log{}))(t)
}

func order(t *testing.T, q *Postgres, p PoolRef) []string {
	t.Helper()
	var got []string
	for n, i := range must(q.List(t.Context(), p))(t) {
		if i.State == StateQueued {
			if i.Position != n+1 || must(q.Get(t.Context(), i.ID))(t).Position != n+1 {
				t.Fatalf("position of %q: %d, want %d", i.Prompt, i.Position, n+1)
			}
			got = append(got, string(i.Kind)+":"+i.Prompt)
		}
	}
	return got
}

func wantOrder(t *testing.T, q *Postgres, p PoolRef, want ...string) {
	t.Helper()
	if got := order(t, q, p); !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
}

func TestOrderAndMoves(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	low := add(t, q, poolA, "low", 0)
	high := add(t, q, poolA, "high", 5)
	low2 := add(t, q, poolA, "low2", 0)
	res := must(q.EnqueueResume(ctx, SessionRef{"ns", "old"}, poolA, 0))(t)
	wantOrder(t, q, poolA, "resume:", "new:high", "new:low", "new:low2")

	check(t, q.MoveBefore(ctx, low2.ID, low.ID))
	wantOrder(t, q, poolA, "resume:", "new:high", "new:low2", "new:low")
	check(t, q.MoveBefore(ctx, low.ID, high.ID))
	wantOrder(t, q, poolA, "resume:", "new:low", "new:high", "new:low2")

	check(t, q.MoveFirst(ctx, low2.ID))
	add(t, q, poolA, "urgent", 50)
	wantOrder(t, q, poolA, "resume:", "new:low2", "new:urgent", "new:low", "new:high")

	if err := q.MoveBefore(ctx, low.ID, res.ID); !errors.Is(err, ErrBadMove) {
		t.Fatalf("new before resume: %v", err)
	}
	if err := q.MoveFirst(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("move of unknown item: %v", err)
	}

	first := must(q.Claim(ctx, wide))(t)
	second := must(q.Claim(ctx, wide))(t)
	if first.ID != res.ID || second.ID != low2.ID {
		t.Fatalf("claimed %q then %q", first.Prompt, second.Prompt)
	}
	if second.Session != (SessionRef{"ns", "session-" + low2.ID.String()}) || second.State != StateClaimed || second.ClaimedAt.IsZero() {
		t.Fatalf("claimed item %+v", second)
	}
	if got := must(q.Assigned(ctx, second.Session))(t); got == nil || got.ID != low2.ID {
		t.Fatalf("assigned %+v", got)
	}
	if queued, running, err := q.Counts(ctx, poolA); err != nil || queued != 3 || running != 2 {
		t.Fatalf("counts %d %d %v", queued, running, err)
	}

	for _, err := range []error{q.Remove(ctx, low2.ID), q.MoveFirst(ctx, low2.ID), q.MoveBefore(ctx, low.ID, low2.ID)} {
		if !errors.Is(err, ErrNotQueued) {
			t.Fatalf("after claim: %v", err)
		}
	}

	check(t, q.Release(ctx, low2.ID, false))
	check(t, q.Release(ctx, low2.ID, false))
	wantOrder(t, q, poolA, "new:low2", "new:urgent", "new:low", "new:high")
	if got := must(q.Assigned(ctx, second.Session))(t); got != nil {
		t.Fatalf("assigned after release: %+v", got)
	}
	again := must(q.Claim(ctx, wide))(t)
	if again.ID != low2.ID || again.Session != second.Session {
		t.Fatalf("reclaimed %+v", again)
	}
	check(t, q.Release(ctx, low2.ID, true))
	check(t, q.Release(ctx, low2.ID, true))
	check(t, q.Release(ctx, low2.ID, false))
	if got := must(q.Get(ctx, low2.ID))(t); got.State != StateDone || got.Position != 0 {
		t.Fatalf("done item %+v", got)
	}

	check(t, q.Remove(ctx, high.ID))
	wantOrder(t, q, poolA, "new:urgent", "new:low")
}

func TestSessionsAndResume(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "cr"}
	a := object(t, q, s, PoolRef{})
	if b := object(t, q, s, PoolRef{}); b.ID != a.ID {
		t.Fatal("session enqueued twice")
	}
	got := must(q.Claim(ctx, Limits{}))(t)
	if got == nil || got.ID != a.ID || got.Session != s {
		t.Fatalf("a session without a pool must start: %+v", got)
	}
	r := must(q.EnqueueResume(ctx, s, PoolRef{}, 0))(t)
	if r2 := must(q.EnqueueResume(ctx, s, PoolRef{}, 0))(t); r2.ID != r.ID {
		t.Fatal("resume enqueued twice")
	}
	if c := must(q.Claim(ctx, Limits{}))(t); c != nil {
		t.Fatalf("a running session took a second slot: %+v", c)
	}
	check(t, q.Release(ctx, a.ID, true))
	if c := must(q.Claim(ctx, Limits{}))(t); c == nil || c.ID != r.ID {
		t.Fatalf("resume not claimed: %+v", c)
	}
	check(t, q.Release(ctx, r.ID, true))
	if r3 := must(q.EnqueueResume(ctx, s, PoolRef{}, must(q.Finished(ctx, s))(t)))(t); r3.ID == r.ID {
		t.Fatal("a finished resume blocks the next one")
	}
	send(t, q, s, "m", "hi")
	check(t, q.Forget(ctx, s))
	if got := must(q.Get(ctx, a.ID))(t); got.Session.Name != "" || got.State != StateDone {
		t.Fatalf("item keeps content: %+v", got)
	}
	check(t, q.Purge(ctx, 0))
	if _, err := q.Get(ctx, a.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("item kept: %v", err)
	}
	if n := must(q.Unread(ctx, s))(t); n != 0 {
		t.Fatalf("messages kept: %d", n)
	}
}

func TestDuplicateEvent(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	e := Event{Pool: poolA, DedupID: "d1", Prompt: "p", Labels: map[string]string{"k": "v"}}
	var (
		wg      sync.WaitGroup
		created atomic.Int32
		ids     sync.Map
	)
	for range 20 {
		wg.Go(func() {
			out, err := q.Store(ctx, e)
			if err != nil {
				t.Error(err)
				return
			}
			if !out.Duplicate {
				created.Add(1)
			}
			i := out.Item
			ids.Store(i.ID, i.Labels["k"])
		})
	}
	wg.Wait()
	n := 0
	ids.Range(func(_, v any) bool { n++; return v == "v" })
	if created.Load() != 1 || n != 1 {
		t.Fatalf("created %d, distinct %d", created.Load(), n)
	}
	first := must(q.Claim(ctx, wide))(t)
	check(t, q.Release(ctx, first.ID, true))
	if out := store(t, q, e); !out.Duplicate || out.Item.ID != first.ID || out.Item.State != StateDone {
		t.Fatalf("duplicate of a done item: %+v", out)
	}
	e.Pool = poolB
	if out := store(t, q, e); out.Duplicate {
		t.Fatalf("same id in another pool: %+v", out)
	}
}

func TestLimitsUnderConcurrentClaims(t *testing.T) {
	q, schema := newQueue(t)
	other := open(t, schema)
	ctx := t.Context()
	for n := range 20 {
		add(t, q, poolA, fmt.Sprint("a", n), 0)
		add(t, q, poolB, fmt.Sprint("b", n), 0)
	}
	l := Limits{Pools: map[PoolRef]int{poolA: 3}, Default: 6}
	var (
		mu   sync.Mutex
		wg   sync.WaitGroup
		seen = map[uuid.UUID]bool{}
		run  = map[PoolRef]int{}
	)
	for n := range 30 {
		c := q
		if n%2 == 0 {
			c = other
		}
		wg.Go(func() {
			i, err := c.Claim(ctx, l)
			if err != nil {
				t.Error(err)
				return
			}
			if i == nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if seen[i.ID] {
				t.Errorf("claimed twice: %s", i.Prompt)
			}
			seen[i.ID] = true
			run[i.Pool]++
		})
	}
	wg.Wait()
	if len(seen) != 9 || run[poolA] != 3 || run[poolB] != 6 {
		t.Fatalf("claimed %d: %v", len(seen), run)
	}
}

func TestFullPoolDoesNotBlock(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	l := Limits{Pools: map[PoolRef]int{poolA: 1}, Default: 1}
	add(t, q, poolA, "a1", 9)
	add(t, q, poolA, "a2", 9)
	add(t, q, poolB, "b1", 0)
	for _, want := range []string{"a1", "b1"} {
		if i := must(q.Claim(ctx, l))(t); i == nil || i.Prompt != want {
			t.Fatalf("claimed %+v, want %s", i, want)
		}
	}
	if i := must(q.Claim(ctx, l))(t); i != nil {
		t.Fatalf("over the limit: %+v", i)
	}
}

func TestMessages(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	object(t, q, s, PoolRef{})
	first := send(t, q, s, "1", "one")
	one := first.Message
	if first.Duplicate {
		t.Fatalf("%+v", first)
	}
	must(q.AddMessage(ctx, s, "2", "two", LaneInterrupt, Trigger{}, Log{}))(t)
	if m := send(t, q, s, "1", "changed"); !m.Duplicate || m.Message.ID != one.ID || m.Message.Text != "one" {
		t.Fatalf("duplicate: %+v", m)
	}
	texts := func() (got []string) {
		for _, m := range must(q.Pending(ctx, s))(t) {
			got = append(got, m.Text)
		}
		return got
	}
	if got := texts(); !slices.Equal(got, []string{"one", "two"}) {
		t.Fatalf("pending %v", got)
	}
	check(t, q.MarkDelivered(ctx, one.ID, "turn-1"))
	check(t, q.MarkDelivered(ctx, one.ID, "turn-2"))
	if m := send(t, q, s, "1", "one").Message; m.State != MessageDelivered || m.TurnID != "turn-1" {
		t.Fatalf("delivered: %+v", m)
	}
	if got := texts(); !slices.Equal(got, []string{"two"}) || must(q.Unread(ctx, s))(t) != 1 {
		t.Fatalf("pending %v", got)
	}

	big := strings.Repeat("x", 256<<10+1)
	if _, err := q.AddMessage(ctx, s, "3", big, LaneRegular, Trigger{}, Log{}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("large message: %v", err)
	}
	if _, err := q.Store(ctx, Event{Pool: poolA, Prompt: big}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("large prompt: %v", err)
	}
}

func signal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("no signal after %s", what)
	}
}

func TestWait(t *testing.T) {
	q, schema := newQueue(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch := q.Wait(ctx)
	add(t, q, poolA, "one", 0)
	signal(t, ch, "enqueue")
	i := must(q.Claim(ctx, wide))(t)
	check(t, q.Release(ctx, i.ID, true))
	signal(t, ch, "release")

	var killed int
	check(t, q.db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query = $1`,
		`LISTEN "`+schema+`"`).Scan(&killed))
	if killed != 1 {
		t.Fatalf("killed %d listeners", killed)
	}
	signal(t, ch, "reconnect")
	add(t, q, poolA, "two", 0)
	signal(t, ch, "enqueue after reconnect")

	cancel()
	for deadline := time.After(10 * time.Second); ; {
		select {
		case _, open := <-ch:
			if !open {
				return
			}
		case <-deadline:
			t.Fatal("channel not closed")
		}
	}
}

func TestOpenConcurrently(t *testing.T) {
	_, schema := newQueue(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			q, err := Open(t.Context(), Config{DSN: dsn, Schema: schema + "c"})
			if err != nil {
				t.Error(err)
				return
			}
			q.Close()
		})
	}
	wg.Wait()
}
