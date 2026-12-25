package queue

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// maxModels is how many models one agent has series for; the rest count as metrics.Other.
const maxModels = 16

var endReasons = []string{ReasonIdle, ReasonSelfClosed, "stopped", "claude_died", "boot_failed", "never_started", "interrupted", "aborted", "lost"}

// RunState returns what was counted of a run, and up to which seq.
func (q *Postgres) RunState(ctx context.Context, uid string, run int32) (metrics.RunState, int64, error) {
	var (
		s   metrics.RunState
		seq int64
	)
	err := q.db.QueryRow(ctx, `SELECT state, seq FROM runs WHERE session_uid = $1 AND run = $2`, uid, run).Scan(&s, &seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return metrics.RunState{}, 0, nil
	}
	return s, seq, err
}

// RunContext is how full the agents of a run are, or were in the last run before that said so.
func (q *Postgres) RunContext(ctx context.Context, uid string, run int32) (*metrics.Context, error) {
	var out *metrics.Context
	err := q.db.QueryRow(ctx, `SELECT state->'context' FROM runs
		WHERE session_uid = $1 AND run <= $2 AND state ? 'context' ORDER BY run DESC LIMIT 1`, uid, run).Scan(&out)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return out, err
}

// lingerSeconds is how long the context of an ended run stays a gauge: two scrapes of 30 s.
const lingerSeconds = 120

// LiveContexts returns the context of the runs that did not end or ended a moment ago. Of the
// runs of one session name only the newest is given: its labels name one series.
func (q *Postgres) LiveContexts(ctx context.Context) ([]metrics.RunContext, error) {
	rows, err := q.db.Query(ctx, `SELECT DISTINCT ON (session_ns, session_name)
			session_ns, session_name, pool, agent, state->'context'
		FROM runs WHERE (ended = '' OR ended_at > now() - make_interval(secs => $1)) AND state ? 'context'
		ORDER BY session_ns, session_name, ended <> '', ended_at DESC, run DESC`, lingerSeconds)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (x metrics.RunContext, err error) {
		err = r.Scan(&x.Namespace, &x.Session, &x.Pool, &x.Agent, &x.Context)
		return x, err
	})
}

// inRun runs f in a transaction that holds the row of the run.
func (q *Postgres) inRun(ctx context.Context, run metrics.Run, f func(tx pgx.Tx, counted int64) error) error {
	return pgx.BeginFunc(ctx, q.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO runs (session_uid, run, session_ns, session_name, pool, agent)
			VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
			run.UID, run.Run, run.Namespace, run.Session, run.Pool, run.Agent); err != nil {
			return err
		}
		var counted int64
		if err := tx.QueryRow(ctx, `SELECT seq FROM runs WHERE session_uid = $1 AND run = $2 FOR UPDATE`,
			run.UID, run.Run).Scan(&counted); err != nil {
			return err
		}
		return f(tx, counted)
	})
}

// CountEvents stores the state of a run up to seq upTo and adds its samples to the counters. It
// does nothing when upTo was counted, and leaves out the samples of events counted before, so a
// range may be given again, alone or with more behind it.
func (q *Postgres) CountEvents(ctx context.Context, run metrics.Run, upTo int64, s metrics.RunState, samples []metrics.Sample) error {
	return q.inRun(ctx, run, func(tx pgx.Tx, counted int64) error {
		if upTo <= counted {
			return nil
		}
		var fresh []metrics.Sample
		for _, x := range samples {
			if x.Seq == 0 || int64(x.Seq) > counted {
				fresh = append(fresh, x)
			}
		}
		if err := q.limitModels(ctx, tx, run.Agent, fresh); err != nil {
			return err
		}
		// Always counters, days, windows: two runs must not take their rows in opposite order.
		if err := addCounters(ctx, tx, fresh); err != nil {
			return err
		}
		if err := addDays(ctx, tx, fresh); err != nil {
			return err
		}
		if err := setWindows(ctx, tx, run, s.Windows); err != nil {
			return err
		}
		var since *time.Time
		if !s.OpenSince.IsZero() {
			since = &s.OpenSince
		}
		_, err := tx.Exec(ctx, `UPDATE runs SET seq = $3, state = $4, open_since = $5 WHERE session_uid = $1 AND run = $2`,
			run.UID, run.Run, upTo, s, since)
		return err
	})
}

// limitModels renames the models beyond maxModels of the agent. It replaces the labels of
// samples and leaves those of the caller.
func (q *Postgres) limitModels(ctx context.Context, tx pgx.Tx, agent string, samples []metrics.Sample) error {
	if !slices.ContainsFunc(samples, func(x metrics.Sample) bool { return x.Name == metrics.Tokens }) {
		return nil
	}
	// Two runs of the agent must not both take the last place.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "aaso-models:"+q.schema+":"+agent); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT labels[2] FROM counters WHERE name = $1 AND labels[1] = $2 AND labels[2] <> $3`,
		metrics.Tokens, agent, metrics.Other)
	if err != nil {
		return err
	}
	models, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for i, x := range samples {
		if x.Name != metrics.Tokens || x.Labels[1] == metrics.Other || slices.Contains(models, x.Labels[1]) {
			continue
		}
		if len(models) < maxModels {
			models = append(models, x.Labels[1])
			continue
		}
		samples[i].Labels = []string{x.Labels[0], metrics.Other, x.Labels[2]}
	}
	return nil
}

// addCounters adds the samples to the totals.
func addCounters(ctx context.Context, tx pgx.Tx, samples []metrics.Sample) error {
	return addSeries(ctx, tx, samples, `INSERT INTO counters (name, labels, value) VALUES ($1, $2, $3)
		ON CONFLICT (name, labels) DO UPDATE SET value = counters.value + excluded.value`)
}

// addSeries runs the statement with name, labels and value once per series, in one order for all
// writers, so that two of them cannot deadlock.
func addSeries(ctx context.Context, tx pgx.Tx, samples []metrics.Sample, statement string) error {
	order := func(a, b metrics.Sample) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), slices.Compare(a.Labels, b.Labels))
	}
	sorted := slices.SortedFunc(slices.Values(samples), order)
	batch := &pgx.Batch{}
	for i := 0; i < len(sorted); {
		x, value := sorted[i], 0.0
		for ; i < len(sorted) && order(sorted[i], x) == 0; i++ {
			value += sorted[i].Value
		}
		batch.Queue(statement, x.Name, x.Labels, value)
	}
	return tx.SendBatch(ctx, batch).Close()
}

// EndRun counts the end of a run, with the first reason it is given.
func (q *Postgres) EndRun(ctx context.Context, run metrics.Run, reason string) error {
	if !slices.Contains(endReasons, reason) {
		reason = metrics.Other
	}
	return q.inRun(ctx, run, func(tx pgx.Tx, _ int64) error {
		// The same statement ends the run and reads it: its peaks are observed once.
		var s metrics.RunState
		err := tx.QueryRow(ctx, `UPDATE runs SET ended = $3, ended_at = now()
			WHERE session_uid = $1 AND run = $2 AND ended = '' RETURNING state`, run.UID, run.Run, reason).Scan(&s)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		return addCounters(ctx, tx, append(metrics.Peaks(run.Agent, s.Context),
			metrics.Sample{Name: metrics.Runs, Labels: []string{run.Pool, run.Agent, reason}, Value: 1}))
	})
}

// Totals returns every counter.
func (q *Postgres) Totals(ctx context.Context) ([]metrics.Sample, error) {
	rows, err := q.db.Query(ctx, `SELECT name, labels, value FROM counters`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (x metrics.Sample, err error) {
		err = r.Scan(&x.Name, &x.Labels, &x.Value)
		return x, err
	})
}

const poolLabel = `CASE WHEN pool_name = '' THEN 'none' ELSE pool_ns || '/' || pool_name END`

// Gauges returns the queued and claimed items, how long the oldest item waits for its first
// start, and how long the oldest turn of a run that did not end takes.
func (q *Postgres) Gauges(ctx context.Context) (g metrics.Gauges, err error) {
	gauge := func(name, sql string, args ...any) []metrics.Sample {
		if err != nil {
			return nil
		}
		var rows pgx.Rows
		if rows, err = q.db.Query(ctx, sql, args...); err != nil {
			return nil
		}
		var out []metrics.Sample
		out, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (metrics.Sample, error) {
			x := metrics.Sample{Name: name}
			return x, r.Scan(&x.Labels, &x.Value)
		})
		return out
	}
	g.Items = gauge(metrics.QueueItems, `SELECT ARRAY[`+poolLabel+`, state], count(*)::float8
		FROM items WHERE state IN ('queued', 'claimed') AND kind <> 'warm' GROUP BY 1`)
	g.OldestWait = gauge(metrics.QueueOldestWait, `SELECT ARRAY[`+poolLabel+`],
		greatest(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM items WHERE state = 'queued' AND claimed_at IS NULL GROUP BY 1`)
	// The time is the pod's word, so the age is bounded here.
	g.OldestTurn = gauge(metrics.OldestTurn, `SELECT ARRAY[pool, agent],
		least(greatest(extract(epoch FROM now() - min(open_since)), 0), $1)::float8
		FROM runs WHERE ended = '' AND open_since IS NOT NULL GROUP BY pool, agent`, metrics.MaxSeconds)
	return g, err
}

// countFirstWait records how long an item waited for its first claim.
func countFirstWait(ctx context.Context, tx pgx.Tx, i Item) error {
	if !i.ClaimedAt.IsZero() {
		return nil
	}
	var wait float64
	if err := tx.QueryRow(ctx, `SELECT extract(epoch FROM now() - $1::timestamptz)::float8`, i.CreatedAt).Scan(&wait); err != nil {
		return err
	}
	pool := "none"
	if i.Pool.Name != "" {
		pool = i.Pool.Namespace + "/" + i.Pool.Name
	}
	return addCounters(ctx, tx, metrics.Observe(metrics.QueueWait, []string{pool, string(i.Kind)}, wait, metrics.WaitBuckets))
}
