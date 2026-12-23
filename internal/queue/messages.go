package queue

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Messages returns every message of a session in arrival order.
func (q *Postgres) Messages(ctx context.Context, s SessionRef) ([]Message, error) {
	rows, err := q.db.Query(ctx, `SELECT `+messageColumns+` FROM messages
		WHERE session_ns = $1 AND session_name = $2 ORDER BY seq`, s.Namespace, s.Name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Message, error) { return scanMessage(r) })
}
