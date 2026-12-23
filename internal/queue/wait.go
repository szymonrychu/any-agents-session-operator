package queue

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Wait listens on its own connection, outside the pool.
func (q *Postgres) Wait(ctx context.Context) <-chan struct{} {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(q.ctx, cancel)
	ch := make(chan struct{}, 1)
	wake := func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	// Listen before returning, so nothing enqueued afterwards is missed.
	conn, _ := q.listen(ctx)
	go func() {
		defer close(ch)
		defer cancel()
		defer stop()
		backoff := 100 * time.Millisecond
		for ctx.Err() == nil {
			if conn == nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff = min(backoff*2, 5*time.Second)
				if conn, _ = q.listen(ctx); conn == nil {
					continue
				}
				wake() // notifications may have been lost meanwhile
			}
			backoff = 100 * time.Millisecond
			if _, err := conn.WaitForNotification(ctx); err != nil {
				closeConn(conn)
				conn = nil
				continue
			}
			wake()
		}
		if conn != nil {
			closeConn(conn)
		}
	}()
	return ch
}

func (q *Postgres) listen(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, q.db.Config().ConnConfig)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `LISTEN `+pgx.Identifier{q.schema}.Sanitize()); err != nil {
		closeConn(conn)
		return nil, err
	}
	return conn, nil
}

func closeConn(c *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = c.Close(ctx)
}
