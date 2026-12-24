package queue

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The trigger log: what became of each event, for as long as its history hours say.

const triggerColumns = `id, kind, name, ref, sender, at, ns, pool, outcome, reason, session, session_uid, run, erase_at`

type execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// writeEntry writes e and returns its id, or nothing when no entry is kept.
func writeEntry(ctx context.Context, db execer, e TriggerEntry, l Log) (uuid.UUID, error) {
	if l.Hours <= 0 {
		return uuid.Nil, nil
	}
	id := e.ID
	if id == uuid.Nil {
		id = l.ID
	}
	if id == uuid.Nil {
		id = uuid.New()
	}
	if e.Trigger.At.IsZero() {
		e.Trigger.At = time.Now()
	}
	// PostgreSQL refuses NUL, which a sender could put into what names it.
	clean := func(s string) string { return strings.ReplaceAll(s, "\x00", "") }
	_, err := db.Exec(ctx, `INSERT INTO triggers (`+triggerColumns+`, headers, body)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, now() + make_interval(hours => $14), $15, $16)
		ON CONFLICT (id) DO NOTHING`,
		id, e.Trigger.Kind, clean(e.Trigger.Name), clean(e.Trigger.ID), clean(e.Trigger.From), e.Trigger.At,
		e.Namespace, e.Pool, e.Outcome, e.Reason, e.Session, e.SessionUID, e.Run, l.Hours, l.Headers, l.Body)
	return id, err
}

func (q *Postgres) LogTrigger(ctx context.Context, e TriggerEntry, l Log) error {
	_, err := writeEntry(ctx, q.db, e, l)
	return typed(err)
}

func scanEntry(row pgx.Row, more ...any) (TriggerEntry, error) {
	var e TriggerEntry
	err := row.Scan(append([]any{&e.ID, &e.Trigger.Kind, &e.Trigger.Name, &e.Trigger.ID, &e.Trigger.From, &e.Trigger.At,
		&e.Namespace, &e.Pool, &e.Outcome, &e.Reason, &e.Session, &e.SessionUID, &e.Run, &e.EraseAt}, more...)...)
	return e, typed(err)
}

func (q *Postgres) ListTriggers(ctx context.Context, f TriggerFilter) ([]TriggerEntry, error) {
	var since, until *time.Time
	if !f.Since.IsZero() {
		since = &f.Since
	}
	if !f.Until.IsZero() {
		until = &f.Until
	}
	var namespaces, pools []string
	for _, p := range f.Pools {
		namespaces, pools = append(namespaces, p.Namespace), append(pools, p.Name)
	}
	rows, err := q.db.Query(ctx, `SELECT `+triggerColumns+` FROM triggers WHERE erase_at > now()
		AND (coalesce(cardinality($1::text[]), 0) = 0 OR ns = ANY($1))
		AND (NOT $2 OR (ns, pool) IN (SELECT * FROM unnest($3::text[], $4::text[])))
		AND ($5 = '' OR ns = $5) AND ($6 = '' OR kind = $6) AND ($7 = '' OR name = $7) AND ($8 = '' OR pool = $8)
		AND ($9 = '' OR session_uid = $9) AND ($10 = 0 OR run = $10) AND ($11 = '' OR outcome = $11)
		AND ($12::timestamptz IS NULL OR at >= $12) AND ($13::timestamptz IS NULL OR at < $13)
		AND ($15::uuid IS NULL OR (at, id) < ($14::timestamptz, $15))
		ORDER BY at DESC, id DESC LIMIT nullif($16::integer, 0)`,
		f.Namespaces, f.Pools != nil, namespaces, pools, f.Namespace, f.Kind, f.Name, f.Pool, f.SessionUID, f.Run,
		string(f.Outcome), since, until, f.After.At, orNull(f.After.ID), f.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (TriggerEntry, error) { return scanEntry(r) })
}

// GetTrigger returns ErrNotFound also for an entry whose time is over.
func (q *Postgres) GetTrigger(ctx context.Context, id uuid.UUID) (TriggerEntry, error) {
	var (
		headers map[string]string
		body    []byte
	)
	e, err := scanEntry(q.db.QueryRow(ctx, `SELECT `+triggerColumns+`, headers, body FROM triggers
		WHERE id = $1 AND erase_at > now()`, id), &headers, &body)
	if err != nil {
		return TriggerEntry{}, err
	}
	e.Headers, e.Body = headers, body
	return e, nil
}

// EraseTriggers also removes the chat messages whose time is over. It leaves an entry that is
// being changed to the next sweep: Forget changes several in an order of its own, so waiting for
// one could block both.
func (q *Postgres) EraseTriggers(ctx context.Context) error {
	for _, sql := range []string{
		`DELETE FROM triggers WHERE id IN
			(SELECT id FROM triggers WHERE erase_at <= now() FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM chat_messages WHERE erase_at <= now()`,
	} {
		if _, err := q.db.Exec(ctx, sql); err != nil {
			return err
		}
	}
	return nil
}
