package queue

import (
	"context"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The methods the controller needs on top of Queue.

const maxAttempts = 3

// Active returns every queued and claimed item, queued ones with their position.
func (q *Postgres) Active(ctx context.Context) ([]Item, error) {
	rows, err := q.db.Query(ctx, `SELECT `+itemColumns+` FROM items WHERE state IN ('queued', 'claimed')
		ORDER BY pool_ns, pool_name, state = 'claimed', `+queueOrder)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Item, error) { return scanItem(r) })
	position := map[PoolRef]int{}
	for n := range items {
		if items[n].State == StateQueued {
			position[items[n].Pool]++
			items[n].Position = position[items[n].Pool]
		}
	}
	return items, err
}

// Bind records that run holds the slot of the session and reports whether there is one.
func (q *Postgres) Bind(ctx context.Context, s SessionRef, run int32) (bool, error) {
	tag, err := q.db.Exec(ctx, `UPDATE items SET run = $3 WHERE session_ns = $1 AND session_name = $2
		AND state = 'claimed' AND run IN (0, $3)`, s.Namespace, s.Name, run)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	// The entry of what started the Session learns its first run.
	_, err = q.db.Exec(ctx, `UPDATE triggers t SET session_uid = s.uid, run = $3 FROM sessions s
		WHERE s.ns = $1 AND s.name = $2 AND t.id = s.log AND t.run = 0`, s.Namespace, s.Name, run)
	return true, err
}

// ReleaseRun finishes the item run holds; repeated, it leaves the slot of a later run alone.
func (q *Postgres) ReleaseRun(ctx context.Context, s SessionRef, run int32) error {
	_, err := q.db.Exec(ctx, `UPDATE items SET state = 'done' WHERE session_ns = $1 AND session_name = $2
		AND state = 'claimed' AND run = $3`, s.Namespace, s.Name, run)
	return err
}

// Cancel drops everything queued for a session and frees its slot.
func (q *Postgres) Cancel(ctx context.Context, s SessionRef) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE items SET state = CASE state WHEN 'claimed' THEN 'done' ELSE 'removed' END
			WHERE session_ns = $1 AND session_name = $2 AND state IN ('queued', 'claimed')`, s.Namespace, s.Name)
		return err
	})
}

// PendingSessions lists the sessions with undelivered messages.
func (q *Postgres) PendingSessions(ctx context.Context) ([]SessionRef, error) {
	rows, err := q.db.Query(ctx, `SELECT DISTINCT session_ns, session_name FROM messages WHERE state = 'pending'`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[SessionRef])
}

// Resumes reports whether the session has pending messages that start it again. When its last
// run could not start, or what it waited for was removed, they must be newer than that: all
// times are the database's.
func (q *Postgres) Resumes(ctx context.Context, s SessionRef, startFailed bool) (bool, error) {
	var out bool
	err := q.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM messages
		WHERE session_ns = $1 AND session_name = $2 AND state = 'pending' AND created_at > coalesce((
			SELECT finished_at FROM (
				SELECT state, finished_at FROM items
				WHERE session_ns = $1 AND session_name = $2 AND state IN ('done', 'removed')
				ORDER BY finished_at DESC LIMIT 1) last
			WHERE $3 OR state = 'removed'), '-infinity'))`, s.Namespace, s.Name, startFailed).Scan(&out)
	return out, err
}

// Reject takes a message the wrapper will never accept out of the way, with the reason.
func (q *Postgres) Reject(ctx context.Context, messageID uuid.UUID, reason string) error {
	_, err := q.db.Exec(ctx, `WITH m AS (UPDATE messages SET state = 'delivered', reason = $2
			WHERE id = $1 AND state = 'pending' RETURNING log)
		UPDATE triggers t SET outcome = 'failed', reason = $2 FROM m WHERE t.id = m.log`, messageID, reason)
	return err
}

// Drop removes an item that can never start, ends its Session and says why.
func (q *Postgres) Drop(ctx context.Context, itemID uuid.UUID, reason string) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE items SET state = 'removed', reason = $2
			WHERE id = $1 AND state IN ('queued', 'claimed')`, itemID, reason)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return endItem(ctx, tx, itemID, reason)
	})
}

// Removed reports whether the last thing the session waited for was removed from the queue.
func (q *Postgres) Removed(ctx context.Context, s SessionRef) (bool, error) {
	var out bool
	err := q.db.QueryRow(ctx, `SELECT coalesce((SELECT state = 'removed' FROM items
		WHERE session_ns = $1 AND session_name = $2 AND state IN ('done', 'removed')
		ORDER BY finished_at DESC LIMIT 1), false)`, s.Namespace, s.Name).Scan(&out)
	return out, err
}

// Sending records that a message is about to go to run, or with run 0 that it did not arrive.
func (q *Postgres) Sending(ctx context.Context, messageID uuid.UUID, run int32) error {
	_, err := q.db.Exec(ctx, `WITH m AS (UPDATE messages SET sent_run = $2 WHERE id = $1 AND state = 'pending'
			RETURNING log, session)
		UPDATE triggers t SET run = $2, session_uid = s.uid FROM m JOIN sessions s ON s.id = m.session
		WHERE t.id = m.log AND $2 > 0`, messageID, run)
	return err
}

// Unconfirmed closes a message that may or may not have arrived and must not be sent again.
func (q *Postgres) Unconfirmed(ctx context.Context, messageID uuid.UUID) error {
	_, err := q.db.Exec(ctx, `UPDATE messages SET state = 'unconfirmed' WHERE id = $1 AND state = 'pending'`, messageID)
	return err
}

// Requeue makes a message pending to be sent anew: claude dropped delivery number attempt.
// Repeated it does nothing, and after maxAttempts the message stays with the reason.
func (q *Postgres) Requeue(ctx context.Context, messageID uuid.UUID, attempt int) error {
	return q.requeue(ctx, messageID, attempt, maxAttempts)
}

// Redeliver is Requeue for a message a run lost that died: how often runs die is bounded
// elsewhere, so it is never given up.
func (q *Postgres) Redeliver(ctx context.Context, messageID uuid.UUID, attempt int) error {
	return q.requeue(ctx, messageID, attempt, math.MaxInt32)
}

func (q *Postgres) requeue(ctx context.Context, messageID uuid.UUID, attempt, limit int) error {
	_, err := q.db.Exec(ctx, `WITH m AS (UPDATE messages SET
		state = CASE WHEN attempts + 1 < $3 THEN 'pending' ELSE 'delivered' END,
		reason = CASE WHEN attempts + 1 < $3 THEN '' ELSE 'dropped' END,
		turn_id = '', sent_run = 0, attempts = attempts + 1
		WHERE id = $1 AND attempts = $2 AND state IN ('pending', 'delivered') AND reason = '' RETURNING log, reason)
		UPDATE triggers t SET outcome = 'failed', reason = m.reason FROM m WHERE t.id = m.log AND m.reason = 'dropped'`,
		messageID, attempt, limit)
	return err
}

// Purge drops what only held ids, once older than keep: forgotten Sessions with their items,
// messages and ids, and the ids of missed events.
func (q *Postgres) Purge(ctx context.Context, keep time.Duration) error {
	for _, sql := range []string{
		`DELETE FROM sessions WHERE forgotten AND ended_at <= now() - make_interval(secs => $1)`,
		`DELETE FROM pool_ids WHERE session IS NULL AND created_at <= now() - make_interval(secs => $1)`,
		// Items a copy of the version before wrote.
		`DELETE FROM items WHERE state IN ('done', 'removed') AND session_name = '' AND session IS NULL
			AND finished_at <= now() - make_interval(secs => $1)`,
	} {
		if _, err := q.db.Exec(ctx, sql, keep.Seconds()); err != nil {
			return err
		}
	}
	return nil
}
