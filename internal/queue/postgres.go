package queue

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

const (
	defaultSchema = "aaso"
	topPriority   = int64(math.MaxInt64)
)

type Config struct {
	DSN    string
	Schema string // default aaso
	// SessionName names the session of an event when it is claimed; it must be
	// unique per item. Default: "session-" and the item ID.
	SessionName func(Item) string
}

type Postgres struct {
	db     *pgxpool.Pool
	schema string
	name   func(Item) string
	ctx    context.Context
	cancel context.CancelFunc
}

var _ Queue = (*Postgres)(nil)

// Open connects and migrates the schema.
func Open(ctx context.Context, c Config) (*Postgres, error) {
	if c.Schema == "" {
		c.Schema = defaultSchema
	}
	if !schemaName.MatchString(c.Schema) {
		return nil, fmt.Errorf("queue: invalid schema name %q", c.Schema)
	}
	if c.SessionName == nil {
		c.SessionName = func(i Item) string { return "session-" + i.ID.String() }
	}
	pc, err := pgxpool.ParseConfig(c.DSN)
	if err != nil {
		return nil, fmt.Errorf("queue: %w", err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = c.Schema
	db, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("queue: %w", err)
	}
	q := &Postgres{db: db, schema: c.Schema, name: c.SessionName}
	q.ctx, q.cancel = context.WithCancel(context.Background())
	if err := q.migrate(ctx); err != nil {
		q.Close()
		return nil, fmt.Errorf("queue: migrate: %w", err)
	}
	return q, nil
}

// Close ends all Wait channels and closes the pool.
func (q *Postgres) Close() {
	q.cancel()
	q.db.Close()
}

func (q *Postgres) migrate(ctx context.Context) error {
	files, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "aaso-migrate:"+q.schema); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+pgx.Identifier{q.schema}.Sanitize()+`;
			CREATE TABLE IF NOT EXISTS migrations (name text PRIMARY KEY)`); err != nil {
			return err
		}
		for _, f := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO migrations VALUES ($1) ON CONFLICT DO NOTHING`, f.Name())
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile("migrations/" + f.Name())
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("%s: %w", f.Name(), err)
			}
		}
		return nil
	})
}

// locked serializes claims and reordering across processes.
func (q *Postgres) locked(ctx context.Context, f func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "aaso-claim:"+q.schema); err != nil {
			return err
		}
		return f(tx)
	})
}

type querier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const (
	itemColumns = `id, kind, pool_ns, pool_name, session_ns, session_name, prompt, labels, priority, state, dedup_id, created_at, claimed_at, run, reason`
	queueOrder  = `kind = 'new', -sort_priority, rank`
	itemSelect  = `SELECT ` + itemColumns + `, CASE WHEN state = 'queued' THEN 1 + (
		SELECT count(*) FROM items o WHERE o.state = 'queued' AND o.pool_ns = i.pool_ns AND o.pool_name = i.pool_name
		AND (o.kind = 'new', -o.sort_priority, o.rank) < (i.kind = 'new', -i.sort_priority, i.rank)) ELSE 0 END
		FROM items i `
)

func scanItem(row pgx.Row, more ...any) (Item, error) {
	var (
		i       Item
		claimed *time.Time
	)
	err := row.Scan(append([]any{&i.ID, &i.Kind, &i.Pool.Namespace, &i.Pool.Name, &i.Session.Namespace, &i.Session.Name,
		&i.Prompt, &i.Labels, &i.Priority, &i.State, &i.DedupID, &i.CreatedAt, &claimed, &i.Run, &i.Reason}, more...)...)
	if claimed != nil {
		i.ClaimedAt = *claimed
	}
	return i, err
}

func findItem(ctx context.Context, db querier, where string, args ...any) (Item, error) {
	var position int
	i, err := scanItem(db.QueryRow(ctx, itemSelect+where, args...), &position)
	i.Position = position
	return i, typed(err)
}

func typed(err error) error {
	var pe *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case errors.As(err, &pe) && pe.ConstraintName == "too_large":
		return ErrTooLarge
	}
	return err
}

// insertOnce inserts unless a unique index already holds the row, and returns
// the holder then. It retries if the holder goes away in between.
func insertOnce(ctx context.Context, insert, find func() error) (bool, error) {
	for ctx.Err() == nil {
		if err := insert(); !errors.Is(err, pgx.ErrNoRows) {
			return err == nil, typed(err)
		}
		if err := find(); !errors.Is(err, ErrNotFound) {
			return false, err
		}
	}
	return false, ctx.Err()
}

func (q *Postgres) enqueue(ctx context.Context, i Item, where string, args ...any) (Item, bool, error) {
	var out Item
	created, err := insertOnce(ctx, func() error {
		var id uuid.UUID
		err := q.db.QueryRow(ctx, `INSERT INTO items
			(kind, pool_ns, pool_name, session_ns, session_name, dedup_id, prompt, labels, priority, sort_priority)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9) ON CONFLICT DO NOTHING RETURNING id`,
			i.Kind, i.Pool.Namespace, i.Pool.Name, i.Session.Namespace, i.Session.Name, i.DedupID, i.Prompt, i.Labels, i.Priority).Scan(&id)
		if err != nil {
			return err
		}
		out, err = findItem(ctx, q.db, `WHERE id = $1`, id)
		return err
	}, func() (err error) {
		out, err = findItem(ctx, q.db, where, args...)
		return err
	})
	return out, created, err
}

func (q *Postgres) Enqueue(ctx context.Context, e Event) (Item, bool, error) {
	return q.enqueue(ctx, Item{Kind: KindNew, Pool: e.Pool, DedupID: e.DedupID, Prompt: e.Prompt, Labels: e.Labels, Priority: e.Priority},
		`WHERE pool_ns = $1 AND pool_name = $2 AND dedup_id = $3 AND dedup_id <> ''`, e.Pool.Namespace, e.Pool.Name, e.DedupID)
}

func (q *Postgres) EnqueueSession(ctx context.Context, s SessionRef, p PoolRef, priority int) (Item, error) {
	i, _, err := q.enqueue(ctx, Item{Kind: KindNew, Pool: p, Session: s, Priority: priority},
		`WHERE session_ns = $1 AND session_name = $2 AND kind = 'new'`, s.Namespace, s.Name)
	return i, err
}

// Finished counts the items of the session that ended, done or removed.
func (q *Postgres) Finished(ctx context.Context, s SessionRef) (n int, err error) {
	err = q.db.QueryRow(ctx, `SELECT count(*) FROM items
		WHERE session_ns = $1 AND session_name = $2 AND state IN ('done', 'removed')`, s.Namespace, s.Name).Scan(&n)
	return n, err
}

func (q *Postgres) EnqueueResume(ctx context.Context, s SessionRef, p PoolRef, finished int) (Item, error) {
	var id uuid.UUID
	// One statement, so one view of the items: an open resume that ends meanwhile cannot slip
	// between the two conditions.
	err := q.db.QueryRow(ctx, `INSERT INTO items (kind, pool_ns, pool_name, session_ns, session_name)
		SELECT 'resume', $1, $2, $3, $4 WHERE NOT EXISTS (SELECT 1 FROM items
			WHERE session_ns = $3 AND session_name = $4 AND kind = 'resume' AND state IN ('queued', 'claimed'))
		AND (SELECT count(*) FROM items
			WHERE session_ns = $3 AND session_name = $4 AND state IN ('done', 'removed')) = $5
		ON CONFLICT DO NOTHING RETURNING id`, p.Namespace, p.Name, s.Namespace, s.Name, finished).Scan(&id)
	switch {
	case err == nil:
		return findItem(ctx, q.db, `WHERE id = $1`, id)
	case !errors.Is(err, pgx.ErrNoRows):
		return Item{}, typed(err)
	}
	i, err := findItem(ctx, q.db, `WHERE session_ns = $1 AND session_name = $2 AND kind = 'resume'
		AND state IN ('queued', 'claimed')`, s.Namespace, s.Name)
	if errors.Is(err, ErrNotFound) {
		return Item{}, nil
	}
	return i, err
}

func (q *Postgres) Claim(ctx context.Context, l Limits) (*Item, error) {
	var namespaces, names []string
	var caps []int
	for p, n := range l.Pools {
		namespaces, names, caps = append(namespaces, p.Namespace), append(names, p.Name), append(caps, n)
	}
	var claimed *Item
	err := q.locked(ctx, func(tx pgx.Tx) error {
		if l.Overall > 0 {
			var running int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM items WHERE state = 'claimed'`).Scan(&running); err != nil || running >= l.Overall {
				return err
			}
		}
		// A session holds one slot at most: its resume waits for the open item.
		i, err := scanItem(tx.QueryRow(ctx, `SELECT `+itemColumns+` FROM items i WHERE state = 'queued'
			AND NOT EXISTS (SELECT 1 FROM items c WHERE c.state = 'claimed'
				AND c.session_ns = i.session_ns AND c.session_name = i.session_name AND i.session_name <> '')
			AND (pool_name = '' OR
				(SELECT count(*) FROM items c WHERE c.state = 'claimed' AND c.pool_ns = i.pool_ns AND c.pool_name = i.pool_name)
				< coalesce((SELECT cap FROM unnest($1::text[], $2::text[], $3::int[]) AS l(ns, name, cap)
					WHERE l.ns = i.pool_ns AND l.name = i.pool_name), $4::int))
			ORDER BY `+queueOrder+` LIMIT 1 FOR UPDATE OF i`, namespaces, names, caps, l.Default))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if i.Session.Name == "" {
			i.Session = SessionRef{Namespace: i.Pool.Namespace, Name: q.name(i)}
		}
		if err := countFirstWait(ctx, tx, i); err != nil {
			return err
		}
		i.State = StateClaimed
		err = tx.QueryRow(ctx, `UPDATE items SET state = 'claimed', session_ns = $2, session_name = $3, claimed_at = now()
			WHERE id = $1 RETURNING claimed_at`, i.ID, i.Session.Namespace, i.Session.Name).Scan(&i.ClaimedAt)
		claimed = &i
		return err
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func (q *Postgres) Assigned(ctx context.Context, s SessionRef) (*Item, error) {
	i, err := findItem(ctx, q.db, `WHERE session_ns = $1 AND session_name = $2 AND state = 'claimed'`, s.Namespace, s.Name)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &i, nil
}

const toFront = `sort_priority = $2, rank = (SELECT min(rank) - 1 FROM items)`

func (q *Postgres) Release(ctx context.Context, itemID uuid.UUID, done bool) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		if _, err := findItem(ctx, tx, `WHERE id = $1`, itemID); err != nil {
			return err
		}
		if done {
			_, err := tx.Exec(ctx, `UPDATE items SET state = 'done' WHERE id = $1 AND state IN ('queued', 'claimed')`, itemID)
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE items SET state = 'queued', `+toFront+` WHERE id = $1 AND state = 'claimed'`, itemID, topPriority)
		return err
	})
}

func (q *Postgres) List(ctx context.Context, p PoolRef) ([]Item, error) {
	rows, err := q.db.Query(ctx, `SELECT `+itemColumns+` FROM items
		WHERE pool_ns = $1 AND pool_name = $2 AND state IN ('queued', 'claimed')
		ORDER BY state = 'claimed', CASE WHEN state = 'claimed' THEN claimed_at END, `+queueOrder, p.Namespace, p.Name)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Item, error) { return scanItem(r) })
	for n := range items {
		if items[n].State == StateQueued {
			items[n].Position = n + 1
		}
	}
	return items, err
}

func (q *Postgres) Get(ctx context.Context, itemID uuid.UUID) (Item, error) {
	return findItem(ctx, q.db, `WHERE id = $1`, itemID)
}

func queued(ctx context.Context, tx pgx.Tx, itemID uuid.UUID) (Item, error) {
	i, err := findItem(ctx, tx, `WHERE id = $1`, itemID)
	if err == nil && i.State != StateQueued {
		err = ErrNotQueued
	}
	return i, err
}

func (q *Postgres) MoveBefore(ctx context.Context, itemID, before uuid.UUID) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		i, err := queued(ctx, tx, itemID)
		if err != nil {
			return err
		}
		t, err := queued(ctx, tx, before)
		if err != nil || itemID == before {
			return err
		}
		if i.Pool != t.Pool || i.Kind != t.Kind {
			return ErrBadMove
		}
		// Halfway between the target and its predecessor; numeric stays exact.
		tag, err := tx.Exec(ctx, `UPDATE items SET sort_priority = t.sort_priority, rank = (t.rank + coalesce(
				(SELECT max(o.rank) FROM items o WHERE o.state = 'queued' AND o.kind = t.kind
					AND o.sort_priority = t.sort_priority AND o.rank < t.rank AND o.id <> $1),
				t.rank - 2)) * 0.5
			FROM items t WHERE items.id = $1 AND items.state = 'queued' AND t.id = $2`, itemID, before)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrNotQueued
		}
		return err
	})
}

func (q *Postgres) MoveFirst(ctx context.Context, itemID uuid.UUID) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		if _, err := queued(ctx, tx, itemID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE items SET `+toFront+` WHERE id = $1 AND state = 'queued'`, itemID, topPriority)
		return err
	})
}

func (q *Postgres) Remove(ctx context.Context, itemID uuid.UUID) error {
	return q.locked(ctx, func(tx pgx.Tx) error {
		i, err := findItem(ctx, tx, `WHERE id = $1`, itemID)
		if err != nil || i.State == StateRemoved {
			return err
		}
		if i.State != StateQueued {
			return ErrNotQueued
		}
		_, err = tx.Exec(ctx, `UPDATE items SET state = 'removed' WHERE id = $1`, itemID)
		return err
	})
}

func (q *Postgres) Counts(ctx context.Context, p PoolRef) (queued, running int, err error) {
	err = q.db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'claimed')
		FROM items WHERE pool_ns = $1 AND pool_name = $2 AND state IN ('queued', 'claimed')`, p.Namespace, p.Name).Scan(&queued, &running)
	return queued, running, err
}

const messageColumns = `id, dedup_id, text, lane, state, turn_id, created_at, reason, attempts, sent_run`

func scanMessage(row pgx.Row) (Message, error) {
	var m Message
	err := row.Scan(&m.ID, &m.DedupID, &m.Text, &m.Lane, &m.State, &m.TurnID, &m.CreatedAt, &m.Reason, &m.Attempts, &m.SentRun)
	return m, typed(err)
}

func (q *Postgres) AddMessage(ctx context.Context, s SessionRef, dedupID, text string, lane Lane) (Message, bool, error) {
	var m Message
	created, err := insertOnce(ctx, func() error {
		// Unwrapped scan: insertOnce needs pgx.ErrNoRows.
		return q.db.QueryRow(ctx, `INSERT INTO messages (session_ns, session_name, dedup_id, text, lane)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING RETURNING `+messageColumns,
			s.Namespace, s.Name, dedupID, text, lane).Scan(&m.ID, &m.DedupID, &m.Text, &m.Lane, &m.State, &m.TurnID, &m.CreatedAt, &m.Reason, &m.Attempts, &m.SentRun)
	}, func() (err error) {
		m, err = scanMessage(q.db.QueryRow(ctx, `SELECT `+messageColumns+` FROM messages
			WHERE session_ns = $1 AND session_name = $2 AND dedup_id = $3 AND dedup_id <> ''`, s.Namespace, s.Name, dedupID))
		return err
	})
	if err != nil {
		return Message{}, false, err
	}
	return m, created, nil
}

func (q *Postgres) AddFirst(ctx context.Context, s SessionRef, dedupID, text string) error {
	_, err := q.db.Exec(ctx, `INSERT INTO messages (session_ns, session_name, dedup_id, text, lane, seq)
		VALUES ($1, $2, $3, $4, $5, (SELECT coalesce(min(seq) - 1, nextval('messages_seq_seq')) FROM messages
			WHERE session_ns = $1 AND session_name = $2)) ON CONFLICT DO NOTHING`,
		s.Namespace, s.Name, dedupID, text, LaneRegular)
	return typed(err)
}

func (q *Postgres) Pending(ctx context.Context, s SessionRef) ([]Message, error) {
	rows, err := q.db.Query(ctx, `SELECT `+messageColumns+` FROM messages
		WHERE session_ns = $1 AND session_name = $2 AND state = 'pending' ORDER BY seq`, s.Namespace, s.Name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Message, error) { return scanMessage(r) })
}

func (q *Postgres) MarkDelivered(ctx context.Context, messageID uuid.UUID, turnID string) error {
	var found bool
	err := q.db.QueryRow(ctx, `WITH u AS (UPDATE messages SET state = 'delivered', turn_id = $2 WHERE id = $1 AND state = 'pending')
		SELECT EXISTS (SELECT 1 FROM messages WHERE id = $1)`, messageID, turnID).Scan(&found)
	if err == nil && !found {
		return ErrNotFound
	}
	return err
}

func (q *Postgres) Unread(ctx context.Context, s SessionRef) (n int, err error) {
	err = q.db.QueryRow(ctx, `SELECT count(*) FROM messages WHERE session_ns = $1 AND session_name = $2 AND state = 'pending'`,
		s.Namespace, s.Name).Scan(&n)
	return n, err
}

// Forget drops a session: its messages and items. The items of events keep their dedup key,
// without content, until Purge.
func (q *Postgres) Forget(ctx context.Context, s SessionRef) error {
	if s.Name == "" {
		return nil
	}
	return q.locked(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM items WHERE session_ns = $1 AND session_name = $2 AND dedup_id = ''`, s.Namespace, s.Name); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE items SET state = CASE WHEN state = 'queued' THEN 'removed' ELSE 'done' END,
			session_ns = '', session_name = '', prompt = '', labels = NULL, finished_at = now()
			WHERE session_ns = $1 AND session_name = $2`, s.Namespace, s.Name); err != nil {
			return err
		}
		// The counters of its runs stay.
		if _, err := tx.Exec(ctx, `DELETE FROM runs WHERE session_ns = $1 AND session_name = $2`, s.Namespace, s.Name); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM messages WHERE session_ns = $1 AND session_name = $2`, s.Namespace, s.Name)
		return err
	})
}
