package queue

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// blocked starts f and returns once it waits for a lock of tx.
func blocked(t *testing.T, q *Postgres, tx pgx.Tx, f func() error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	for waiting := 0; waiting == 0; time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-done:
			t.Fatalf("it did not wait: %v", err)
		default:
		}
		check(t, q.db.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid))`,
			tx.Conn().PgConn().PID()).Scan(&waiting))
	}
	return done
}

// The reconciler queues a waiting Session again and again: it locks the Session, then its insert
// waits for an item that is being changed. Remove and Drop must not do the reverse.
func TestRemovingBesideAnEnqueue(t *testing.T) {
	for name, remove := range map[string]func(*Postgres, context.Context, uuid.UUID) error{
		"remove": (*Postgres).Remove,
		"drop": func(q *Postgres, ctx context.Context, id uuid.UUID) error {
			return q.Drop(ctx, id, "pool_deleted")
		},
	} {
		t.Run(name, func(t *testing.T) {
			q, _ := newQueue(t)
			ctx := t.Context()
			s := SessionRef{"ns", "s"}
			item := object(t, q, s, poolA)
			tx := must(q.db.Begin(ctx))(t)
			defer func() { _ = tx.Rollback(context.Background()) }()
			// EnqueueSession in two halves.
			row := must(objectRow(ctx, tx, s, "uid-s", poolA, Trigger{}, Log{}))(t)
			removed := blocked(t, q, tx, func() error { return remove(q, ctx, item.ID) })
			_, err := tx.Exec(ctx, `INSERT INTO items (kind, pool_ns, pool_name, session_ns, session_name, session)
				VALUES ('new', 'ns', 'a', 'ns', 's', $1) ON CONFLICT DO NOTHING`, row)
			check(t, err)
			check(t, tx.Commit(ctx))
			check(t, <-removed)
			if got := must(q.Session(ctx, s))(t); !got.Ended {
				t.Errorf("session %+v", got)
			}
			if got := must(q.Get(ctx, item.ID))(t); got.State != StateRemoved {
				t.Errorf("item %+v", got)
			}
		})
	}
}

// A pass of the dispatcher locks the warm Sessions, and every event starts one. An event waits for
// it: one that passes the locked rows by goes into the queue beside a free warm Session.
func TestAnEventWaitsForAPass(t *testing.T) {
	q, _ := newQueue(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	warm(t, q, warmPool(1, 1))
	s := idle(t, q)[0]
	tx := must(q.db.Begin(ctx))(t)
	defer func() { _ = tx.Rollback(context.Background()) }()
	// The rows as Warm locks them.
	_, err := tx.Exec(ctx, `SELECT id FROM sessions WHERE warm IS NOT NULL AND ended_at IS NULL
		ORDER BY created_at, id FOR UPDATE`)
	check(t, err)
	var out Stored
	stored := blocked(t, q, tx, func() (err error) {
		out, err = q.Store(ctx, Event{Pool: poolA, Prompt: "p", PoolGeneration: 1})
		return err
	})
	check(t, tx.Commit(ctx))
	check(t, <-stored)
	if out.Session != s {
		t.Errorf("stored %+v, the warm one is %s", out, s.Name)
	}
}

// Forget changes several entries in an order of its own, so the sweep must not wait for one while
// it holds others.
func TestErasingEntriesBesideAForget(t *testing.T) {
	q, _ := newQueue(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	free, held := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{free, held} {
		check(t, q.LogTrigger(ctx, TriggerEntry{ID: id, Outcome: OutcomeSent}, Log{Hours: 1}))
	}
	_, err := q.db.Exec(ctx, `UPDATE triggers SET erase_at = now()`)
	check(t, err)
	left := func() (ids []uuid.UUID) {
		t.Helper()
		rows, err := q.db.Query(ctx, `SELECT id FROM triggers`)
		check(t, err)
		return must(pgx.CollectRows(rows, pgx.RowTo[uuid.UUID]))(t)
	}
	tx := must(q.db.Begin(ctx))(t)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, `UPDATE triggers SET outcome = 'failed' WHERE id = $1`, held)
	check(t, err)
	check(t, q.EraseTriggers(ctx))
	if got := left(); len(got) != 1 || got[0] != held {
		t.Errorf("left beside a change: %v", got)
	}
	check(t, tx.Commit(ctx))
	check(t, q.EraseTriggers(ctx))
	if got := left(); len(got) != 0 {
		t.Errorf("left at the next sweep: %v", got)
	}
}
