package queue

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The log of a room holds the sender and the text. Who got a message is in the trigger log, one
// entry per delivery, which learns the run when the message goes out.

const chatKind = "chat"

// ChatSide is a session at one end of a message.
type ChatSide struct {
	Session    string `json:"session"`
	SessionUID string `json:"sessionUid"` // empty and run 0 until a waiting one runs
	Run        int32  `json:"run"`
	Pool       string `json:"pool"`
}

type ChatMessage struct {
	ID              uuid.UUID
	At              time.Time
	Namespace, Chat string
	From            ChatSide
	To              []ChatSide // by session name; SendChat does not read it
	Text            string
}

type ChatSend struct {
	Message ChatMessage
	Hours   int32
	Prompt  string    // what the receivers get
	To      []Session // Ref and UID; living ones
	Room    bool      // nobody left is no error
	Pool    string    // instead of To: a new session there
	// PoolGeneration is that of Pool, as Event.PoolGeneration.
	PoolGeneration int64
	// Key, Followup and Stored are for Pool: Key and Followup as those of Event, and Stored, if
	// set, gets what became of the message.
	Key, Followup string
	Stored        *Stored
}

// ChatFilter: zero fields do not filter.
type ChatFilter struct {
	Namespace, Chat, SessionUID string // SessionUID: sender or receiver
	Since, Until                time.Time
	After                       TriggerCursor
	Limit, Bytes                int // Bytes ends a page, after at least one message
}

// Living is a Session that takes messages.
type Living struct {
	Ref       SessionRef
	UID, Pool string
	Key       string
	Working   bool // its last run has an open turn
}

// SendChat stores a message with its deliveries and returns who got it. A receiver that ended
// is left out; a single one that ended is ErrNotFound and nothing is stored.
func (q *Postgres) SendChat(ctx context.Context, s ChatSend) ([]SessionRef, error) {
	m := s.Message
	if m.At.IsZero() {
		m.At = time.Now()
	}
	t := Trigger{Kind: chatKind, Name: m.Chat, ID: m.ID.String(), From: m.From.Session, At: m.At}
	l := Log{Hours: s.Hours}
	// Every sender locks the Sessions in this order, so two cannot block each other.
	to := slices.SortedFunc(slices.Values(s.To), func(a, b Session) int {
		return cmp.Or(cmp.Compare(a.Ref.Namespace, b.Ref.Namespace), cmp.Compare(a.Ref.Name, b.Ref.Name))
	})
	var sent []SessionRef
	store := func(tx pgx.Tx) error {
		sent = nil // a run before may have filled it
		if s.Pool != "" {
			out, err := storeEvent(ctx, tx, Event{Pool: PoolRef{m.Namespace, s.Pool}, Prompt: s.Prompt, Trigger: t, Log: l,
				PoolGeneration: s.PoolGeneration, Key: s.Key, Followup: s.Followup})
			if err != nil {
				return err
			}
			sent = []SessionRef{out.Session}
			if s.Stored != nil {
				*s.Stored = out
			}
		} else {
			for _, r := range to {
				_, err := addMessage(ctx, tx, r.Ref, r.UID, "", s.Prompt, LaneRegular, t, l)
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				sent = append(sent, r.Ref)
			}
			if len(sent) == 0 && !s.Room {
				return ErrNotFound
			}
		}
		if s.Hours <= 0 {
			return nil
		}
		// now() is that of the transaction: the entries of the deliveries expire with it.
		_, err := tx.Exec(ctx, `INSERT INTO chat_messages (id, ns, chat, at, session, session_uid, run, pool, text, erase_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now() + make_interval(hours => $10))`,
			m.ID, m.Namespace, m.Chat, m.At, m.From.Session, m.From.SessionUID, m.From.Run, m.From.Pool, m.Text, s.Hours)
		return err
	}
	err := repeatOnKey(ctx, func() error { return pgx.BeginFunc(ctx, q.db, store) })
	if err != nil {
		return nil, typed(err)
	}
	return sent, nil
}

const chatColumns = `id, at, ns, chat, session, session_uid, run, pool, text`

// scanChat reads chatColumns and then more.
func scanChat(row pgx.Row, more ...any) (ChatMessage, error) {
	var m ChatMessage
	err := row.Scan(append([]any{&m.ID, &m.At, &m.Namespace, &m.Chat, &m.From.Session, &m.From.SessionUID, &m.From.Run,
		&m.From.Pool, &m.Text}, more...)...)
	return m, typed(err)
}

// ListChat returns the messages that still have time, the newest first, and whether there are
// more.
func (q *Postgres) ListChat(ctx context.Context, f ChatFilter) (messages []ChatMessage, more bool, err error) {
	var since, until *time.Time
	if !f.Since.IsZero() {
		since = &f.Since
	}
	if !f.Until.IsZero() {
		until = &f.Until
	}
	limit := 0
	if f.Limit > 0 {
		limit = f.Limit + 1 // one more says whether there is a next page
	}
	// The page ends here and not after the rows: a text beyond it is not read at all. p takes the
	// size of each candidate, which needs not the text itself.
	rows, err := q.db.Query(ctx, `SELECT `+chatColumns+`, p.candidates FROM (
			SELECT id, row_number() OVER w AS n, sum(bytes) OVER w AS size, count(*) OVER () AS candidates FROM (
				SELECT id, at, octet_length(text) AS bytes FROM chat_messages m WHERE erase_at > now()
				AND ($1 = '' OR ns = $1) AND ($2 = '' OR chat = $2)
				AND ($3 = '' OR session_uid = $3 OR EXISTS (SELECT 1 FROM triggers t
					WHERE t.kind = 'chat' AND t.ref = m.id::text AND t.session_uid = $3))
				AND ($4::timestamptz IS NULL OR at >= $4) AND ($5::timestamptz IS NULL OR at < $5)
				AND ($7::uuid IS NULL OR (at, id) < ($6::timestamptz, $7))
				ORDER BY at DESC, id DESC LIMIT nullif($8::integer, 0)) c
			WINDOW w AS (ORDER BY at DESC, id DESC)) p
		JOIN chat_messages m USING (id)
		WHERE (p.n = 1 OR $9::bigint = 0 OR p.size <= $9) AND ($10::integer = 0 OR p.n <= $10)
		ORDER BY at DESC, id DESC`,
		f.Namespace, f.Chat, f.SessionUID, since, until, f.After.At, orNull(f.After.ID), limit, f.Bytes, f.Limit)
	if err != nil {
		return nil, false, err
	}
	candidates := 0
	messages, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (ChatMessage, error) {
		return scanChat(r, &candidates)
	})
	if err != nil {
		return nil, false, typed(err)
	}
	return messages, candidates > len(messages), q.receivers(ctx, messages)
}

// GetChat returns ErrNotFound also for a message whose time is over.
func (q *Postgres) GetChat(ctx context.Context, namespace, chat string, id uuid.UUID) (ChatMessage, error) {
	m, err := scanChat(q.db.QueryRow(ctx, `SELECT `+chatColumns+` FROM chat_messages
		WHERE ns = $1 AND chat = $2 AND id = $3 AND erase_at > now()`, namespace, chat, id))
	if err != nil {
		return ChatMessage{}, err
	}
	one := []ChatMessage{m}
	err = q.receivers(ctx, one)
	return one[0], err
}

// receivers fills To of the messages.
func (q *Postgres) receivers(ctx context.Context, messages []ChatMessage) error {
	if len(messages) == 0 {
		return nil
	}
	byID := map[string]*ChatMessage{}
	ids := make([]string, len(messages))
	for i := range messages {
		ids[i] = messages[i].ID.String()
		byID[ids[i]] = &messages[i]
	}
	rows, err := q.db.Query(ctx, `SELECT ref, session, session_uid, run, pool FROM triggers
		WHERE kind = 'chat' AND ref = ANY($1) ORDER BY session`, ids)
	if err != nil {
		return err
	}
	var (
		id string
		s  ChatSide
	)
	_, err = pgx.ForEachRow(rows, []any{&id, &s.Session, &s.SessionUID, &s.Run, &s.Pool}, func() error {
		byID[id].To = append(byID[id].To, s)
		return nil
	})
	return err
}

// Living returns the Sessions of the namespace that did not end, those that wait for their
// object too, by name.
func (q *Postgres) Living(ctx context.Context, namespace string) ([]Living, error) {
	rows, err := q.db.Query(ctx, `SELECT ns, name, uid, pool, coalesce((SELECT r.ended = '' AND r.open_since IS NOT NULL
			FROM runs r WHERE r.session_uid = s.uid AND s.uid <> '' ORDER BY r.run DESC LIMIT 1), false), key
		FROM sessions s WHERE ns = $1 AND ended_at IS NULL AND warm IS NULL ORDER BY name`, namespace)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (l Living, err error) {
		err = r.Scan(&l.Ref.Namespace, &l.Ref.Name, &l.UID, &l.Pool, &l.Working, &l.Key)
		return l, err
	})
}
