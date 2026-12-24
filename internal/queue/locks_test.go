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
