package queue

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// today is the UTC day of the database clock, which also says what the month is.
const today = `(now() AT TIME ZONE 'utc')::date`

// addDays adds the tokens and dollars to the sums of today.
func addDays(ctx context.Context, tx pgx.Tx, samples []metrics.Sample) error {
	var kept []metrics.Sample
	for _, x := range samples {
		if x.Name == metrics.Tokens || x.Name == metrics.Cost {
			kept = append(kept, x)
		}
	}
	return addSeries(ctx, tx, kept, `INSERT INTO counter_days (day, name, labels, value) VALUES (`+today+`, $1, $2, $3)
		ON CONFLICT (day, name, labels) DO UPDATE SET value = counter_days.value + excluded.value`)
}

// setWindows keeps the newest figure of each window of the login, in one order for all writers.
// The pod says when it reported, so no time counts as later than now, and a reset that no window
// can have is not stored.
func setWindows(ctx context.Context, tx pgx.Tx, run metrics.Run, windows map[string]metrics.Window) error {
	if run.Login == nil {
		return nil
	}
	batch := &pgx.Batch{}
	for _, name := range slices.Sorted(maps.Keys(windows)) {
		w, ahead := windows[name], 8*24*time.Hour
		if name == metrics.WindowFiveHour {
			ahead = 6 * time.Hour
		}
		batch.Queue(`INSERT INTO usage_windows AS u (ns, secret, key, win, percent, resets_at, at)
			SELECT $1, $2, $3, $4, $5::float8, $6::timestamptz, least($7::timestamptz, now())
			WHERE $6::timestamptz > now() AND $6::timestamptz <= now() + make_interval(secs => $8)
			ON CONFLICT (ns, secret, key, win) DO UPDATE
			SET percent = excluded.percent, resets_at = excluded.resets_at, at = excluded.at WHERE excluded.at > u.at`,
			run.Namespace, run.Login.Secret, run.Login.Key, name, w.Percent, w.ResetsAt, w.At, ahead.Seconds())
	}
	return tx.SendBatch(ctx, batch).Close()
}

// Usage returns the windows that did not reset yet and the dollars of this month.
func (q *Postgres) Usage(ctx context.Context) (metrics.Usage, error) {
	out := metrics.Usage{Windows: map[metrics.Credential]map[string]metrics.Window{}, Cost: map[string]float64{}}
	var (
		c    metrics.Credential
		name string
		w    metrics.Window
	)
	rows, err := q.db.Query(ctx, `SELECT ns, secret, key, win, percent, resets_at, at FROM usage_windows WHERE resets_at > now()`)
	if err != nil {
		return out, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&c.Namespace, &c.Secret, &c.Key, &name, &w.Percent, &w.ResetsAt, &w.At}, func() error {
		if out.Windows[c] == nil {
			out.Windows[c] = map[string]metrics.Window{}
		}
		out.Windows[c][name] = w
		return nil
	}); err != nil {
		return out, err
	}
	var (
		auth string
		cost float64
	)
	rows, err = q.db.Query(ctx, `SELECT labels[1], sum(value) FROM counter_days
		WHERE name = $1 AND day >= date_trunc('month', `+today+`)::date GROUP BY 1`, metrics.Cost)
	if err != nil {
		return out, err
	}
	_, err = pgx.ForEachRow(rows, []any{&auth, &cost}, func() error {
		out.Cost[auth] = cost
		return nil
	})
	return out, err
}

// TokenDays returns the tokens per day, agent and model.
func (q *Postgres) TokenDays(ctx context.Context, f TokenFilter) ([]TokenDay, error) {
	rows, err := q.db.Query(ctx, `SELECT day, labels[1], labels[2],
			coalesce(sum(value) FILTER (WHERE labels[3] = 'input'), 0),
			coalesce(sum(value) FILTER (WHERE labels[3] = 'output'), 0),
			coalesce(sum(value) FILTER (WHERE labels[3] = 'cache_read'), 0),
			coalesce(sum(value) FILTER (WHERE labels[3] = 'cache_creation'), 0)
		FROM counter_days
		WHERE name = $1 AND day BETWEEN $2::date AND $3::date
			AND (coalesce(cardinality($4::text[]), 0) = 0 OR split_part(labels[1], '/', 1) = ANY($4))
			AND ($5 = '' OR labels[1] = $5) AND ($6 = '' OR labels[2] = $6)
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, metrics.Tokens, f.Since, f.Until, f.Namespaces, f.Agent, f.Model)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[TokenDay])
}
