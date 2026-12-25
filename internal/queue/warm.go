package queue

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// A warm Session is a row of sessions with warm set and a claimed item of KindWarm. Taking it and
// ending it unused are one change of that row each, so one of the two wins.

// takeWarm gives the event an empty Session of its pool, unless something waits there that the
// event would overtake. It returns pgx.ErrNoRows, and changed nothing, if there is none.
func takeWarm(ctx context.Context, tx pgx.Tx, e Event) (i Item, row uuid.UUID, uid string, err error) {
	// Session before item. One that is locked is being ended or looked at: it is left alone.
	err = tx.QueryRow(ctx, `SELECT id, uid FROM sessions WHERE ns = $1 AND pool = $2 AND warm = $3 AND NOT held
		AND ended_at IS NULL
		AND NOT EXISTS (SELECT 1 FROM items WHERE pool_ns = $1 AND pool_name = $2 AND state = 'queued')
		ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`,
		e.Pool.Namespace, e.Pool.Name, e.PoolGeneration).Scan(&row, &uid)
	if err != nil {
		return Item{}, uuid.Nil, "", err
	}
	i, err = scanItem(tx.QueryRow(ctx, `UPDATE items SET kind = 'new', dedup_id = $2, prompt = $3, labels = $4,
		priority = $5, sort_priority = $5, created_at = now(), claimed_at = now()
		WHERE session = $1 AND kind = 'warm' AND state = 'claimed' RETURNING `+itemColumns,
		row, e.DedupID, e.Prompt, e.Labels, e.Priority))
	if err != nil {
		return Item{}, uuid.Nil, "", err
	}
	// A second caller with the key fails here; Store runs it again.
	if _, err := tx.Exec(ctx, `UPDATE sessions SET warm = NULL, key = $2, trigger = $3 WHERE id = $1`,
		row, e.Key, e.Trigger); err != nil {
		return Item{}, uuid.Nil, "", err
	}
	// This is its first claim, and it did not wait.
	first := i
	first.ClaimedAt = time.Time{}
	return i, row, uid, countFirstWait(ctx, tx, first)
}

// Warm brings the empty Sessions of all pools in line and returns the items of those that have to
// go, until they are dropped. The empty ones of a pool that is not given go too.
func (q *Postgres) Warm(ctx context.Context, pools []WarmPool) ([]Item, error) {
	given := map[PoolRef]WarmPool{}
	wanted := false
	for _, p := range pools {
		given[p.Pool] = p
		wanted = wanted || p.Want > 0
	}
	if !wanted {
		var there bool
		if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM items
			WHERE state IN ('queued', 'claimed') AND kind = 'warm')`).Scan(&there); err != nil || !there {
			return nil, err
		}
	}
	var out []Item
	err := q.locked(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id, ns, pool, warm, created_at FROM sessions
			WHERE warm IS NOT NULL AND ended_at IS NULL ORDER BY id FOR UPDATE`)
		if err != nil {
			return err
		}
		living := map[PoolRef][]warmRow{}
		var (
			r warmRow
			p PoolRef
		)
		if _, err := pgx.ForEachRow(rows, []any{&r.id, &p.Namespace, &p.Name, &r.generation, &r.created}, func() error {
			living[p] = append(living[p], r)
			return nil
		}); err != nil {
			return err
		}
		for p := range living {
			if _, ok := given[p]; !ok {
				given[p] = WarmPool{Pool: p}
			}
		}
		for _, p := range given {
			if err := warmUp(ctx, tx, p, living[p.Pool]); err != nil {
				return err
			}
		}
		found, err := tx.Query(ctx, `SELECT `+itemColumns+` FROM items i WHERE state IN ('queued', 'claimed') AND kind = 'warm'
			AND EXISTS (SELECT 1 FROM sessions s WHERE s.id = i.session AND s.ended_at IS NOT NULL) ORDER BY created_at, id`)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(found, func(r pgx.CollectableRow) (Item, error) { return scanItem(r) })
		return err
	})
	if err != nil {
		return nil, typed(err)
	}
	return out, nil
}

type warmRow struct {
	id         uuid.UUID
	generation int64
	created    time.Time
}

// warmUp ends what a pool has too many of, else makes what it lacks. rows are its living ones.
func warmUp(ctx context.Context, tx pgx.Tx, p WarmPool, rows []warmRow) error {
	var active, claimed, waiting int
	// Of a held pool only what may still start waits.
	if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'claimed' AND kind <> 'warm'),
		count(*) FILTER (WHERE state = 'claimed'),
		count(*) FILTER (WHERE state = 'queued' AND (kind = 'resume' OR (kind = 'new' AND NOT $3)))
		FROM items WHERE pool_ns = $1 AND pool_name = $2 AND state IN ('queued', 'claimed')`,
		p.Pool.Namespace, p.Pool.Name, p.Held).Scan(&active, &claimed, &waiting); err != nil {
		return err
	}
	want := max(0, min(p.Want, p.Slots-active-waiting))
	// The oldest are taken first and are the likeliest to be up: they stay.
	slices.SortFunc(rows, func(a, b warmRow) int { return a.created.Compare(b.created) })
	var keep, end []uuid.UUID
	for _, r := range rows {
		if r.generation == p.Generation && len(keep) < want {
			keep = append(keep, r.id)
		} else {
			end = append(end, r.id)
		}
	}
	if len(end) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE sessions SET ended_at = now(), reason = 'replaced' WHERE id = ANY($1)`, end); err != nil {
			return err
		}
	}
	if len(keep) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE sessions SET held = $2 WHERE id = ANY($1) AND held <> $2`, keep, p.Held); err != nil {
			return err
		}
	}
	n := min(want-len(keep), p.Slots-claimed-waiting)
	if p.Held || n <= 0 {
		return nil
	}
	var paused bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sessions WHERE ns = $1 AND pool = $2 AND warm IS NOT NULL
		AND reason = 'failed' AND ended_at > now() - interval '1 minute')`,
		p.Pool.Namespace, p.Pool.Name).Scan(&paused); err != nil || paused {
		return err
	}
	for range n {
		id := uuid.New()
		name := sessionName(id)
		if _, err := tx.Exec(ctx, `INSERT INTO sessions (id, ns, name, pool, warm) VALUES ($1, $2, $3, $4, $5)`,
			id, p.Pool.Namespace, name, p.Pool.Name, p.Generation); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO items
			(id, kind, state, pool_ns, pool_name, session_ns, session_name, session, claimed_at)
			VALUES ($1, 'warm', 'claimed', $2, $3, $2, $4, $1, now())`,
			id, p.Pool.Namespace, p.Pool.Name, name); err != nil {
			return err
		}
	}
	return nil
}

// Unused ends the Session unless an event took it, and reports whether it is over unused. It may
// be repeated; the first reason stays.
func (q *Postgres) Unused(ctx context.Context, s SessionRef, uid, reason string) (bool, error) {
	tag, err := q.db.Exec(ctx, `UPDATE sessions SET ended_at = coalesce(ended_at, now()),
		reason = CASE WHEN ended_at IS NULL THEN $4 ELSE reason END, uid = CASE WHEN uid = '' THEN $3 ELSE uid END
		WHERE ns = $1 AND name = $2 AND warm IS NOT NULL AND (uid = $3 OR uid = '' OR $3 = '')`,
		s.Namespace, s.Name, uid, reason)
	return tag.RowsAffected() > 0, err
}
