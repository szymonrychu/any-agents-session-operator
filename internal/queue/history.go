package queue

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// Run is a finished run in the history.
type Run struct {
	UID, Namespace, Session     string
	Run                         int32
	Agent, Pool                 string // Pool is empty without one
	Labels                      map[string]string
	Prompt, Reason              string
	Message                     string   // of the end
	Trigger                     *Trigger // of the Session; RecordRun does not read it
	StartedAt, EndedAt, EraseAt time.Time
	Context                     *metrics.Context // RecordRun does not read it
}

// RunCursor names a run in the order of the list.
type RunCursor struct {
	EndedAt time.Time
	UID     string
	Run     int32
}

// RunFilter: zero fields do not filter.
type RunFilter struct {
	Namespaces             []string // the served ones
	Namespace, Agent, Pool string
	Labels                 map[string]string // all must match
	Since, Until           time.Time         // Since <= end < Until
	After                  RunCursor
	Limit                  int
}

const runColumns = `session_uid, namespace, session, run, agent, pool, labels, prompt, reason, started_at, ended_at, erase_at, message, trigger, context`

func scanRun(row pgx.CollectableRow) (Run, error) {
	var r Run
	err := row.Scan(&r.UID, &r.Namespace, &r.Session, &r.Run, &r.Agent, &r.Pool, &r.Labels, &r.Prompt, &r.Reason,
		&r.StartedAt, &r.EndedAt, &r.EraseAt, &r.Message, &r.Trigger, &r.Context)
	return r, err
}

func (q *Postgres) runs(ctx context.Context, where string, args ...any) ([]Run, error) {
	rows, err := q.db.Query(ctx, `SELECT `+runColumns+` FROM history `+where, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRun)
}

// RecordRun puts a finished run into the history for hours from now. The three times of r are
// not read: the start is when its item was claimed. A run recorded before stays as it is.
func (q *Postgres) RecordRun(ctx context.Context, r Run, hours int32) error {
	// PostgreSQL refuses NUL, which would keep the run open for ever.
	clean := func(s string) string { return strings.ReplaceAll(s, "\x00", "") }
	labels := make(map[string]string, len(r.Labels))
	for k, v := range r.Labels {
		labels[clean(k)] = clean(v)
	}
	_, err := q.db.Exec(ctx, `INSERT INTO history (`+runColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, coalesce((SELECT max(claimed_at) FROM items
			WHERE session_ns = $2 AND session_name = $3 AND run = $4), now()), now(), now() + make_interval(hours => $10),
			$11, (SELECT trigger FROM sessions WHERE uid = $1 ORDER BY created_at DESC LIMIT 1),
			(SELECT state->'context' FROM runs WHERE session_uid = $1 AND run = $4))
		ON CONFLICT DO NOTHING`,
		r.UID, r.Namespace, r.Session, r.Run, r.Agent, r.Pool, labels, clean(r.Prompt), r.Reason, hours, clean(r.Message))
	return err
}

// ListRuns returns the runs that still have time, the one that ended last first.
func (q *Postgres) ListRuns(ctx context.Context, f RunFilter) ([]Run, error) {
	labels := f.Labels
	if labels == nil {
		labels = map[string]string{} // nil would be NULL
	}
	var since, until *time.Time
	if !f.Since.IsZero() {
		since = &f.Since
	}
	if !f.Until.IsZero() {
		until = &f.Until
	}
	return q.runs(ctx, `WHERE erase_at > now()
		AND (coalesce(cardinality($1::text[]), 0) = 0 OR namespace = ANY($1))
		AND ($2 = '' OR namespace = $2) AND ($3 = '' OR agent = $3) AND ($4 = '' OR pool = $4)
		AND labels @> $5
		AND ($6::timestamptz IS NULL OR ended_at >= $6) AND ($7::timestamptz IS NULL OR ended_at < $7)
		AND ($9 = '' OR (ended_at, session_uid, run) < ($8::timestamptz, $9, $10::integer))
		ORDER BY ended_at DESC, session_uid DESC, run DESC LIMIT nullif($11::integer, 0)`,
		f.Namespaces, f.Namespace, f.Agent, f.Pool, labels, since, until, f.After.EndedAt, f.After.UID, f.After.Run, f.Limit)
}

// GetRun returns ErrNotFound also for a run whose time is over.
func (q *Postgres) GetRun(ctx context.Context, uid string, run int32) (Run, error) {
	runs, err := q.runs(ctx, `WHERE session_uid = $1 AND run = $2 AND erase_at > now()`, uid, run)
	if err != nil {
		return Run{}, err
	}
	if len(runs) == 0 {
		return Run{}, ErrNotFound
	}
	return runs[0], nil
}

// EraseRun removes the row of a run.
func (q *Postgres) EraseRun(ctx context.Context, uid string, run int32) error {
	_, err := q.db.Exec(ctx, `DELETE FROM history WHERE session_uid = $1 AND run = $2`, uid, run)
	return err
}

// KeptRuns returns the runs of a Session that still have time.
func (q *Postgres) KeptRuns(ctx context.Context, uid string) ([]int, error) {
	rows, err := q.db.Query(ctx, `SELECT run FROM history WHERE session_uid = $1 AND erase_at > now() ORDER BY run`, uid)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int])
}

// DueRuns returns the runs whose time is over.
func (q *Postgres) DueRuns(ctx context.Context) ([]Run, error) {
	return q.runs(ctx, `WHERE erase_at <= now()`)
}

// EraseRuns removes all rows of a Session.
func (q *Postgres) EraseRuns(ctx context.Context, uid string) error {
	_, err := q.db.Exec(ctx, `DELETE FROM history WHERE session_uid = $1`, uid)
	return err
}
