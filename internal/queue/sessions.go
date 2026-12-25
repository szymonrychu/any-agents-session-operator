package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The sessions table alone says whether a Session is alive: what stores a message and what ends
// a Session both lock its row first.

// promptID is the id the operator gives the starting prompt, the first message of a Session.
const promptID = "aaso:prompt"

func sessionName(item uuid.UUID) string { return "session-" + item.String() }

// orNull keeps a zero id out of the database.
func orNull(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

const lastFirst = ` ORDER BY ended_at DESC NULLS FIRST, created_at DESC LIMIT 1`

// Store takes an event for a pool: for the living session of its key, else for a new one.
func (q *Postgres) Store(ctx context.Context, e Event) (Stored, error) {
	if e.Trigger.At.IsZero() {
		e.Trigger.At = time.Now()
	}
	var out Stored
	store := func(tx pgx.Tx) (err error) {
		out, err = storeEvent(ctx, tx, e)
		return err
	}
	err := repeatOnKey(ctx, func() error {
		if e.Slots > 0 {
			return q.locked(ctx, store) // no claim runs beside the look for a free slot
		}
		return pgx.BeginFunc(ctx, q.db, store)
	})
	if err != nil {
		return Stored{}, typed(err)
	}
	return out, nil
}

// repeatOnKey runs a transaction of storeEvent again while another caller with the key took an
// empty Session first: its Session is there now.
func repeatOnKey(ctx context.Context, tx func() error) error {
	for {
		err := tx()
		var pe *pgconn.PgError
		if ctx.Err() != nil || !errors.As(err, &pe) || pe.ConstraintName != "sessions_key" {
			return err
		}
	}
}

func storeEvent(ctx context.Context, tx pgx.Tx, e Event) (Stored, error) {
	if e.DedupID != "" {
		// A caller with the same id waits here until the first one committed.
		tag, err := tx.Exec(ctx, `INSERT INTO pool_ids (ns, pool, id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			e.Pool.Namespace, e.Pool.Name, e.DedupID)
		if err != nil {
			return Stored{}, err
		}
		if tag.RowsAffected() == 0 {
			return takenBefore(ctx, tx, e.Pool, e.DedupID)
		}
	}
	entry := TriggerEntry{Trigger: e.Trigger, Namespace: e.Pool.Namespace, Pool: e.Pool.Name}
	taken := func(session, item, message, log uuid.UUID) error {
		_, err := tx.Exec(ctx, `UPDATE pool_ids SET session = $4, item = $5, message = $6, log = $7
			WHERE ns = $1 AND pool = $2 AND id = $3`, e.Pool.Namespace, e.Pool.Name, e.DedupID,
			orNull(session), orNull(item), orNull(message), orNull(log))
		return err
	}
	unfit := func(reason string) (Stored, error) {
		entry := TriggerEntry{Trigger: e.Trigger, Namespace: e.Pool.Namespace, Pool: e.Pool.Name,
			Outcome: OutcomeFailed, Reason: reason}
		log, err := writeEntry(ctx, tx, entry, e.Log)
		if err != nil {
			return Stored{}, err
		}
		return Stored{Outcome: OutcomeFailed, Log: log}, taken(uuid.Nil, uuid.Nil, uuid.Nil, log)
	}
	if e.Key != "" && e.PoolGeneration > 0 {
		// Events of one key take turns: beside each other they could lock every empty Session
		// and lose the key to one that found none left and made a new one.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(
			'aaso-key:' || current_schema() || ':' || $1 || '/' || $2 || '/' || $3, 0))`,
			e.Pool.Namespace, e.Pool.Name, e.Key); err != nil {
			return Stored{}, err
		}
	}
	for ctx.Err() == nil {
		if e.Key != "" {
			var (
				row uuid.UUID
				ref = SessionRef{Namespace: e.Pool.Namespace}
			)
			err := tx.QueryRow(ctx, `SELECT id, name, uid FROM sessions
				WHERE ns = $1 AND pool = $2 AND key = $3 AND ended_at IS NULL FOR UPDATE`,
				e.Pool.Namespace, e.Pool.Name, e.Key).Scan(&row, &ref.Name, &entry.SessionUID)
			switch {
			case err == nil:
				text, reason := e.Followup, e.FollowupReason
				if text == "" && reason == "" {
					text, reason = e.Prompt, e.PromptReason
				}
				if reason != "" {
					return unfit(reason)
				}
				entry.Outcome, entry.Session = OutcomeSent, ref.Name
				log, err := writeEntry(ctx, tx, entry, e.Log)
				if err != nil {
					return Stored{}, err
				}
				m, err := insertMessage(ctx, tx, ref, row, e.DedupID, text, LaneRegular, e.Trigger, log)
				// A message to the Session itself may have the same id: those count apart.
				if errors.Is(err, pgx.ErrNoRows) {
					m, err = insertMessage(ctx, tx, ref, row, "", text, LaneRegular, e.Trigger, log)
				}
				if err != nil {
					return Stored{}, err
				}
				return Stored{Outcome: OutcomeSent, Session: ref, Message: m, Log: log}, taken(row, uuid.Nil, m.ID, log)
			case !errors.Is(err, pgx.ErrNoRows):
				return Stored{}, err
			}
		}
		if e.PromptReason != "" {
			return unfit(e.PromptReason)
		}
		if e.PoolGeneration > 0 {
			i, row, uid, err := takeWarm(ctx, tx, e)
			switch {
			case err == nil:
				entry.Outcome, entry.Session, entry.SessionUID, entry.Run = OutcomeStarted, i.Session.Name, uid, i.Run
				log, err := startEntry(ctx, tx, row, entry, e.Log)
				if err != nil {
					return Stored{}, err
				}
				if err := addFirst(ctx, tx, i.Session, promptID, e.Prompt); err != nil {
					return Stored{}, err
				}
				return Stored{Outcome: OutcomeStarted, Session: i.Session, Item: i, Log: log}, taken(row, i.ID, uuid.Nil, log)
			case !errors.Is(err, pgx.ErrNoRows):
				return Stored{}, err
			}
		}
		if e.Slots > 0 {
			var waiting, claimed int
			if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'claimed')
				FROM items WHERE pool_ns = $1 AND pool_name = $2 AND state IN ('queued', 'claimed') AND kind <> 'warm'`,
				e.Pool.Namespace, e.Pool.Name).Scan(&waiting, &claimed); err != nil {
				return Stored{}, err
			}
			// What waits takes a free slot before this one can.
			if waiting+claimed >= e.Slots {
				entry.Outcome, entry.Reason = OutcomeMissed, "no_slot"
				log, err := writeEntry(ctx, tx, entry, e.Log)
				if err != nil {
					return Stored{}, err
				}
				return Stored{Outcome: OutcomeMissed, Log: log}, taken(uuid.Nil, uuid.Nil, uuid.Nil, log)
			}
		}
		id := uuid.New()
		ref := SessionRef{Namespace: e.Pool.Namespace, Name: sessionName(id)}
		tag, err := tx.Exec(ctx, `INSERT INTO sessions (id, ns, name, pool, key, trigger) VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT DO NOTHING`, id, ref.Namespace, ref.Name, e.Pool.Name, e.Key, e.Trigger)
		if err != nil {
			return Stored{}, err
		}
		if tag.RowsAffected() == 0 {
			continue // another caller was first with the key
		}
		// The item names its Session when it is claimed: until then there is no object.
		if _, err := tx.Exec(ctx, `INSERT INTO items
			(id, kind, pool_ns, pool_name, dedup_id, prompt, labels, priority, sort_priority, session)
			VALUES ($1, 'new', $2, $3, $4, $5, $6, $7, $7, $1)`,
			id, e.Pool.Namespace, e.Pool.Name, e.DedupID, e.Prompt, e.Labels, e.Priority); err != nil {
			return Stored{}, err
		}
		item, err := findItem(ctx, tx, `WHERE id = $1`, id)
		if err != nil {
			return Stored{}, err
		}
		entry.Outcome, entry.Session = OutcomeStarted, ref.Name
		log, err := startEntry(ctx, tx, id, entry, e.Log)
		if err != nil {
			return Stored{}, err
		}
		return Stored{Outcome: OutcomeStarted, Session: ref, Item: item, Log: log}, taken(id, id, uuid.Nil, log)
	}
	return Stored{}, ctx.Err()
}

// startEntry writes the entry of what started the Session of row.
func startEntry(ctx context.Context, tx pgx.Tx, row uuid.UUID, e TriggerEntry, l Log) (uuid.UUID, error) {
	log, err := writeEntry(ctx, tx, e, l)
	if err != nil || log == uuid.Nil {
		return log, err
	}
	_, err = tx.Exec(ctx, `UPDATE sessions SET log = $2 WHERE id = $1`, row, log)
	return log, err
}

// takenBefore answers an id the pool took before with what became of it then.
func takenBefore(ctx context.Context, tx pgx.Tx, p PoolRef, id string) (Stored, error) {
	var (
		item, message, log *uuid.UUID
		name               *string
		forgotten          *bool
	)
	if err := tx.QueryRow(ctx, `SELECT p.item, p.message, p.log, s.name, s.forgotten FROM pool_ids p
		LEFT JOIN sessions s ON s.id = p.session WHERE p.ns = $1 AND p.pool = $2 AND p.id = $3`,
		p.Namespace, p.Name, id).Scan(&item, &message, &log, &name, &forgotten); err != nil {
		return Stored{}, err
	}
	out := Stored{Outcome: OutcomeMissed, Duplicate: true}
	if log != nil {
		out.Log = *log
	}
	if name != nil && !*forgotten {
		out.Session = SessionRef{Namespace: p.Namespace, Name: *name}
	}
	var err error
	switch {
	case item != nil:
		out.Outcome = OutcomeStarted
		out.Item, err = findItem(ctx, tx, `WHERE id = $1`, *item)
	case message != nil:
		out.Outcome = OutcomeSent
		out.Message, err = scanMessage(tx.QueryRow(ctx, `SELECT `+messageColumns+` FROM messages WHERE id = $1`, *message))
	}
	return out, err
}

// EnqueueSession queues a Session object once and makes or completes its row.
func (q *Postgres) EnqueueSession(ctx context.Context, s SessionRef, uid string, p PoolRef, priority int, t Trigger, l Log) (Item, error) {
	if t.At.IsZero() {
		t.At = time.Now()
	}
	var out Item
	err := pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) error {
		row, err := objectRow(ctx, tx, s, uid, p, t, l)
		if err != nil {
			return err
		}
		// A copy of the version before wrote without the row.
		if _, err := tx.Exec(ctx, `UPDATE items SET session = $3 WHERE session_ns = $1 AND session_name = $2 AND session IS NULL`,
			s.Namespace, s.Name, row); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO items
			(kind, pool_ns, pool_name, session_ns, session_name, priority, sort_priority, session)
			VALUES ('new', $1, $2, $3, $4, $5, $5, $6) ON CONFLICT DO NOTHING`,
			p.Namespace, p.Name, s.Namespace, s.Name, priority, row); err != nil {
			return err
		}
		out, err = findItem(ctx, tx, `WHERE session_ns = $1 AND session_name = $2 AND kind <> 'resume'`, s.Namespace, s.Name)
		return err
	})
	if err != nil {
		return Item{}, typed(err)
	}
	return out, nil
}

// objectRow finds or makes the row of the Session object uid and returns its id. An empty one
// that ended before its object was seen stays ended.
func objectRow(ctx context.Context, tx pgx.Tx, s SessionRef, uid string, p PoolRef, t Trigger, l Log) (uuid.UUID, error) {
	for ctx.Err() == nil {
		var row uuid.UUID
		err := tx.QueryRow(ctx, `SELECT id FROM sessions WHERE ns = $1 AND name = $2
			AND (($3 <> '' AND uid = $3) OR (ended_at IS NULL AND (uid = '' OR $3 = ''))
				OR (warm IS NOT NULL AND uid = ''))`+lastFirst+` FOR UPDATE`,
			s.Namespace, s.Name, uid).Scan(&row)
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE sessions SET uid = $2 WHERE id = $1 AND uid = ''`, row, uid)
			return row, err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, err
		}
		// A living row of another object of this name: that object is gone.
		if _, err := tx.Exec(ctx, `UPDATE sessions SET ended_at = now(), reason = 'removed'
			WHERE ns = $1 AND name = $2 AND ended_at IS NULL AND uid NOT IN ('', $3)`, s.Namespace, s.Name, uid); err != nil {
			return uuid.Nil, err
		}
		err = tx.QueryRow(ctx, `INSERT INTO sessions (ns, name, uid, pool, trigger) VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT DO NOTHING RETURNING id`, s.Namespace, s.Name, uid, p.Name, t).Scan(&row)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return uuid.Nil, err
		}
		_, err = startEntry(ctx, tx, row, TriggerEntry{
			Trigger: t, Namespace: s.Namespace, Pool: p.Name, Session: s.Name, SessionUID: uid, Outcome: OutcomeStarted,
		}, l)
		return row, err
	}
	return uuid.Nil, ctx.Err()
}

func (q *Postgres) Session(ctx context.Context, s SessionRef) (Session, error) {
	out := Session{Ref: s}
	err := q.db.QueryRow(ctx, `SELECT uid, pool, key, trigger, ended_at IS NOT NULL, reason, message,
		(SELECT count(*) FROM messages m WHERE m.session = s.id AND m.state = 'pending')
		FROM sessions s WHERE ns = $1 AND name = $2`+lastFirst, s.Namespace, s.Name).
		Scan(&out.UID, &out.Pool, &out.Key, &out.Trigger, &out.Ended, &out.Reason, &out.Message, &out.Unread)
	if err != nil {
		return Session{}, typed(err)
	}
	return out, nil
}

func (q *Postgres) End(ctx context.Context, s SessionRef, uid, reason string) error {
	_, err := q.db.Exec(ctx, `UPDATE sessions SET ended_at = now(), reason = $4,
		uid = CASE WHEN uid = '' THEN $3 ELSE uid END
		WHERE ns = $1 AND name = $2 AND ended_at IS NULL AND (uid = $3 OR uid = '' OR $3 = '')`,
		s.Namespace, s.Name, uid, reason)
	return err
}

func (q *Postgres) EndIdle(ctx context.Context, s SessionRef, uid, reason, message string) (bool, error) {
	var ended bool
	err := pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) error {
		var row uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT id, ended_at IS NOT NULL FROM sessions
			WHERE ns = $1 AND name = $2 AND (uid = $3 OR uid = '')`+lastFirst+` FOR UPDATE`,
			s.Namespace, s.Name, uid).Scan(&row, &ended); err != nil || ended {
			return err
		}
		// A statement of its own: it sees what was stored before the lock was ours.
		// PostgreSQL refuses NUL, which would keep the Session open for ever.
		tag, err := tx.Exec(ctx, `UPDATE sessions SET ended_at = now(), reason = $5, message = $6,
			uid = CASE WHEN uid = '' THEN $4 ELSE uid END
			WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM messages
				WHERE session_ns = $2 AND session_name = $3 AND state = 'pending')`, row, s.Namespace, s.Name, uid,
			reason, strings.ReplaceAll(message, "\x00", ""))
		ended = tag.RowsAffected() > 0
		return err
	})
	if err != nil {
		return false, typed(err)
	}
	return ended, nil
}

func (q *Postgres) Revive(ctx context.Context, s SessionRef, uid string) error {
	for {
		// With its key taken by another Session meanwhile, it goes on without one.
		_, err := q.db.Exec(ctx, `UPDATE sessions s SET ended_at = NULL, reason = '', message = '',
			key = CASE WHEN EXISTS (SELECT 1 FROM sessions o WHERE o.ns = s.ns AND o.pool = s.pool AND o.key = s.key
				AND o.ended_at IS NULL) THEN '' ELSE s.key END
			WHERE s.ns = $1 AND s.name = $2 AND s.uid = $3 AND s.ended_at IS NOT NULL AND s.reason IN ($4, $5) AND NOT s.forgotten`,
			s.Namespace, s.Name, uid, ReasonIdle, ReasonSelfClosed)
		var pe *pgconn.PgError
		if ctx.Err() == nil && errors.As(err, &pe) && pe.ConstraintName == "sessions_key" {
			continue // the key was taken just now
		}
		return err
	}
}

const messageColumns = `id, dedup_id, text, lane, state, turn_id, created_at, reason, attempts, sent_run, trigger`

func scanMessage(row pgx.Row, more ...any) (Message, error) {
	var m Message
	err := row.Scan(append([]any{&m.ID, &m.DedupID, &m.Text, &m.Lane, &m.State, &m.TurnID, &m.CreatedAt, &m.Reason,
		&m.Attempts, &m.SentRun, &m.Trigger}, more...)...)
	return m, typed(err)
}

// insertMessage returns pgx.ErrNoRows for an id the Session holds.
func insertMessage(ctx context.Context, tx pgx.Tx, s SessionRef, row uuid.UUID, dedupID, text string, lane Lane,
	t Trigger, log uuid.UUID,
) (Message, error) {
	var m Message
	// Unwrapped scan: the caller looks for pgx.ErrNoRows.
	err := tx.QueryRow(ctx, `INSERT INTO messages (session_ns, session_name, session, dedup_id, text, lane, trigger, log)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING RETURNING `+messageColumns,
		s.Namespace, s.Name, row, dedupID, text, lane, t, orNull(log)).Scan(&m.ID, &m.DedupID, &m.Text, &m.Lane,
		&m.State, &m.TurnID, &m.CreatedAt, &m.Reason, &m.Attempts, &m.SentRun, &m.Trigger)
	return m, err
}

func (q *Postgres) AddMessage(ctx context.Context, s SessionRef, dedupID, text string, lane Lane, t Trigger, l Log) (Stored, error) {
	if t.At.IsZero() {
		t.At = time.Now()
	}
	var out Stored
	err := pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) (err error) {
		out, err = addMessage(ctx, tx, s, "", dedupID, text, lane, t, l)
		return err
	})
	if err != nil {
		return Stored{}, typed(err)
	}
	return out, nil
}

// addMessage locks the row of the living Session. With a uid, a Session of another object of
// the name is ErrNotFound.
func addMessage(ctx context.Context, tx pgx.Tx, s SessionRef, want, dedupID, text string, lane Lane,
	t Trigger, l Log,
) (Stored, error) {
	var (
		row       uuid.UUID
		uid, pool string
		alive     = true
	)
	// An empty Session takes no message: it is nobody yet.
	err := tx.QueryRow(ctx, `SELECT id, uid, pool FROM sessions WHERE ns = $1 AND name = $2 AND ended_at IS NULL
		AND warm IS NULL AND ($3 = '' OR uid IN ('', $3)) FOR UPDATE`, s.Namespace, s.Name, want).Scan(&row, &uid, &pool)
	if errors.Is(err, pgx.ErrNoRows) {
		alive = false
		err = tx.QueryRow(ctx, `SELECT id FROM sessions WHERE ns = $1 AND name = $2`+lastFirst, s.Namespace, s.Name).Scan(&row)
	}
	if err != nil {
		return Stored{}, typed(err)
	}
	if dedupID != "" {
		var log *uuid.UUID
		m, err := scanMessage(tx.QueryRow(ctx, `SELECT `+messageColumns+`, log FROM messages
			WHERE session = $1 AND dedup_id = $2`, row, dedupID), &log)
		if err == nil {
			out := Stored{Outcome: OutcomeSent, Duplicate: true, Session: s, Message: m}
			if log != nil {
				out.Log = *log
			}
			return out, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return Stored{}, err
		}
	}
	if !alive {
		return Stored{}, ErrNotFound
	}
	log, err := writeEntry(ctx, tx, TriggerEntry{
		Trigger: t, Namespace: s.Namespace, Pool: pool, Session: s.Name, SessionUID: uid, Outcome: OutcomeSent,
	}, l)
	if err != nil {
		return Stored{}, err
	}
	m, err := insertMessage(ctx, tx, s, row, dedupID, text, lane, t, log)
	return Stored{Outcome: OutcomeSent, Session: s, Message: m, Log: log}, err
}

// AddFirst does nothing for a Session that ended or has no row. The starting prompt has the
// trigger and the log entry of its Session.
func (q *Postgres) AddFirst(ctx context.Context, s SessionRef, dedupID, text string) error {
	return typed(addFirst(ctx, q.db, s, dedupID, text))
}

func addFirst(ctx context.Context, db execer, s SessionRef, dedupID, text string) error {
	_, err := db.Exec(ctx, `INSERT INTO messages (session_ns, session_name, session, dedup_id, text, lane, trigger, log, seq)
		SELECT $1, $2, id, $3, $4, $5, CASE WHEN $3 = $6 THEN trigger END, CASE WHEN $3 = $6 THEN log END,
			(SELECT coalesce(min(seq) - 1, nextval('messages_seq_seq')) FROM messages
				WHERE session_ns = $1 AND session_name = $2)
		FROM sessions WHERE ns = $1 AND name = $2 AND ended_at IS NULL ON CONFLICT DO NOTHING`,
		s.Namespace, s.Name, dedupID, text, LaneRegular, promptID)
	return err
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

// lockSession locks the Session of an item. It comes before any change of the item: that is the
// order of EnqueueSession and Forget.
func lockSession(ctx context.Context, tx pgx.Tx, itemID uuid.UUID) error {
	_, err := tx.Exec(ctx, `SELECT FROM sessions WHERE id = (SELECT session FROM items WHERE id = $1) FOR UPDATE`, itemID)
	return err
}

// endItem ends the Session of a removed item. One whose object was never seen is forgotten
// too, as nothing else would do it.
func endItem(ctx context.Context, tx pgx.Tx, itemID uuid.UUID, reason string) error {
	var (
		row      *uuid.UUID
		neverRan bool
	)
	if err := tx.QueryRow(ctx, `SELECT session, kind = 'new' AND run = 0 FROM items WHERE id = $1`,
		itemID).Scan(&row, &neverRan); err != nil || row == nil {
		return err
	}
	var (
		uid string
		log *uuid.UUID
	)
	if err := tx.QueryRow(ctx, `UPDATE sessions SET ended_at = coalesce(ended_at, now()),
		reason = CASE WHEN ended_at IS NULL THEN $2 ELSE reason END WHERE id = $1 RETURNING uid, log`,
		*row, reason).Scan(&uid, &log); err != nil {
		return err
	}
	if neverRan && log != nil {
		if _, err := tx.Exec(ctx, `UPDATE triggers SET outcome = 'failed', reason = $2 WHERE id = $1`, *log, reason); err != nil {
			return err
		}
	}
	if uid != "" {
		return nil
	}
	return forgetRows(ctx, tx, []uuid.UUID{*row})
}

// forgetRows blanks what the Sessions of rows held. Their ids stay until Purge.
func forgetRows(ctx context.Context, tx pgx.Tx, rows []uuid.UUID) error {
	for _, sql := range []string{
		// A delivery locks a message and then its log entry: the same order here.
		`SELECT FROM messages WHERE session = ANY($1) FOR UPDATE`,
		// One that ended before its first run did not run what started it.
		`UPDATE triggers t SET outcome = 'failed', reason = coalesce(nullif(s.reason, ''), 'session_ended')
			FROM sessions s WHERE s.id = ANY($1) AND t.id = s.log AND t.run = 0 AND t.outcome <> 'failed'`,
		`UPDATE triggers SET outcome = 'failed', reason = 'session_ended' WHERE outcome <> 'failed'
			AND id IN (SELECT log FROM messages WHERE session = ANY($1) AND state = 'pending')`,
		`UPDATE items SET state = CASE state WHEN 'queued' THEN 'removed' WHEN 'claimed' THEN 'done' ELSE state END,
			session_ns = '', session_name = '', prompt = '', labels = NULL WHERE session = ANY($1)`,
		`UPDATE messages SET session_ns = '', session_name = '', text = '', trigger = NULL,
			state = CASE state WHEN 'pending' THEN 'delivered' ELSE state END,
			reason = CASE state WHEN 'pending' THEN 'session_ended' ELSE reason END WHERE session = ANY($1)`,
		`UPDATE sessions SET forgotten = true, ended_at = coalesce(ended_at, now()), key = '', trigger = NULL, message = ''
			WHERE id = ANY($1)`,
	} {
		if _, err := tx.Exec(ctx, sql, rows); err != nil {
			return err
		}
	}
	return nil
}

// Forget drops what a session held. Its ids stay, without content, until Purge.
func (q *Postgres) Forget(ctx context.Context, s SessionRef) error {
	if s.Name == "" {
		return nil
	}
	return q.locked(ctx, func(tx pgx.Tx) error {
		found, err := tx.Query(ctx, `SELECT id FROM sessions WHERE ns = $1 AND name = $2 AND NOT forgotten FOR UPDATE`,
			s.Namespace, s.Name)
		if err != nil {
			return err
		}
		rows, err := pgx.CollectRows(found, pgx.RowTo[uuid.UUID])
		if err != nil {
			return err
		}
		if err := forgetRows(ctx, tx, rows); err != nil {
			return err
		}
		// What is left was written without a row, by a copy of the version before. The counters
		// of its runs stay.
		for _, sql := range []string{
			`DELETE FROM messages WHERE session_ns = $1 AND session_name = $2`,
			`UPDATE items SET state = CASE state WHEN 'queued' THEN 'removed' WHEN 'claimed' THEN 'done' ELSE state END,
				session_ns = '', session_name = '', prompt = '', labels = NULL WHERE session_ns = $1 AND session_name = $2`,
			`DELETE FROM runs WHERE session_ns = $1 AND session_name = $2`,
		} {
			if _, err := tx.Exec(ctx, sql, s.Namespace, s.Name); err != nil {
				return err
			}
		}
		return nil
	})
}
