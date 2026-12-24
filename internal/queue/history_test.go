package queue

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

func record(t *testing.T, q *Postgres, r Run) {
	t.Helper()
	check(t, q.RecordRun(t.Context(), r, 1))
}

// endedAt sets the end of a run by hand, to order rows.
func endedAt(t *testing.T, q *Postgres, uid string, at time.Time) {
	t.Helper()
	_, err := q.db.Exec(t.Context(), `UPDATE history SET ended_at = $2 WHERE session_uid = $1`, uid, at)
	check(t, err)
}

func uids(runs []Run) []string {
	var out []string
	for _, r := range runs {
		out = append(out, r.UID)
	}
	return out
}

func TestARunIsRecordedOnce(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	s := SessionRef{"ns", "s"}
	must(q.EnqueueSession(ctx, s, PoolRef{}, 0))(t)
	item := must(q.Claim(ctx, wide))(t)
	must(q.Bind(ctx, s, 1))(t)
	check(t, q.ReleaseRun(ctx, s, 1))

	r := Run{
		UID: "u", Namespace: s.Namespace, Session: s.Name, Run: 1, Agent: "a", Pool: "p",
		Labels: map[string]string{"k\x00ey": "v\x00al"}, Prompt: "hi\x00", Reason: "idle",
	}
	check(t, q.RecordRun(ctx, r, 2))
	got := must(q.GetRun(ctx, "u", 1))(t)
	if !got.StartedAt.Equal(item.ClaimedAt) || got.EraseAt.Sub(got.EndedAt) != 2*time.Hour {
		t.Fatalf("times: claimed %v, %+v", item.ClaimedAt, got)
	}
	want := r
	want.Labels, want.Prompt = map[string]string{"key": "val"}, "hi"
	want.StartedAt, want.EndedAt, want.EraseAt = got.StartedAt, got.EndedAt, got.EraseAt
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, want %+v", got, want)
	}

	r.Reason = "lost"
	check(t, q.RecordRun(ctx, r, 5))
	if again := must(q.GetRun(ctx, "u", 1))(t); !reflect.DeepEqual(again, got) {
		t.Fatalf("the second record changed the row: %+v", again)
	}

	record(t, q, Run{UID: "none", Namespace: "ns", Session: "other", Run: 1})
	if got := must(q.GetRun(ctx, "none", 1))(t); !got.StartedAt.Equal(got.EndedAt) {
		t.Fatalf("start without an item: %+v", got)
	}

	check(t, q.Forget(ctx, s))
	must(q.GetRun(ctx, "u", 1))(t)
}

func TestListRuns(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	rows := []Run{
		{UID: "1", Namespace: "x", Agent: "a", Pool: "p", Labels: map[string]string{"team": "t", "ticket": "1"}},
		{UID: "2", Namespace: "x", Agent: "a", Labels: map[string]string{"team": "t"}},
		{UID: "3", Namespace: "y", Agent: "b", Pool: "p"},
		{UID: "4", Namespace: "y", Agent: "a"},
		{UID: "5", Namespace: "z", Agent: "a"},
		{UID: "6", Namespace: "x", Agent: "a"},
		{UID: "7", Namespace: "x", Agent: "a"},
	}
	for n, r := range rows {
		r.Run = 1
		record(t, q, r)
		// 4 and 5 end at the same time.
		if n == 4 {
			n = 3
		}
		endedAt(t, q, r.UID, base.Add(time.Duration(n)*time.Minute))
	}

	var all []string
	f := RunFilter{Limit: 2}
	for {
		page := must(q.ListRuns(ctx, f))(t)
		if len(page) == 0 {
			break
		}
		if len(page) > 2 {
			t.Fatalf("page of %d", len(page))
		}
		all = append(all, uids(page)...)
		last := page[len(page)-1]
		f.After = RunCursor{last.EndedAt, last.UID, last.Run}
		record(t, q, Run{UID: "new", Namespace: "x", Run: 1})
	}
	if want := []string{"7", "6", "5", "4", "3", "2", "1"}; !slices.Equal(all, want) {
		t.Fatalf("pages: %v", all)
	}
	check(t, q.EraseRuns(ctx, "new"))

	for name, c := range map[string]struct {
		filter RunFilter
		want   []string
	}{
		"served":     {RunFilter{Namespaces: []string{"y", "z"}}, []string{"5", "4", "3"}},
		"namespace":  {RunFilter{Namespace: "y"}, []string{"4", "3"}},
		"agent":      {RunFilter{Agent: "b"}, []string{"3"}},
		"pool":       {RunFilter{Pool: "p"}, []string{"3", "1"}},
		"label":      {RunFilter{Labels: map[string]string{"team": "t"}}, []string{"2", "1"}},
		"two labels": {RunFilter{Labels: map[string]string{"team": "t", "ticket": "1"}}, []string{"1"}},
		"since":      {RunFilter{Since: base.Add(5 * time.Minute)}, []string{"7", "6"}},
		"until":      {RunFilter{Until: base.Add(2 * time.Minute)}, []string{"2", "1"}},
	} {
		if got := uids(must(q.ListRuns(ctx, c.filter))(t)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

func TestRunsWhoseTimeIsOver(t *testing.T) {
	q, _ := newQueue(t)
	ctx := t.Context()
	for _, r := range []Run{{UID: "u", Run: 1}, {UID: "u", Run: 2}, {UID: "other", Run: 1}} {
		record(t, q, r)
	}
	_, err := q.db.Exec(ctx, `UPDATE history SET erase_at = now() - interval '1 second' WHERE session_uid = 'u' AND run = 1`)
	check(t, err)

	if due := must(q.DueRuns(ctx))(t); len(due) != 1 || due[0].UID != "u" || due[0].Run != 1 {
		t.Fatalf("due: %+v", due)
	}
	if listed := must(q.ListRuns(ctx, RunFilter{}))(t); len(listed) != 2 {
		t.Fatalf("listed: %+v", listed)
	}
	if _, err := q.GetRun(ctx, "u", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("over: %v", err)
	}
	must(q.GetRun(ctx, "u", 2))(t)
	if kept := must(q.KeptRuns(ctx, "u"))(t); !slices.Equal(kept, []int{2}) {
		t.Fatalf("kept: %v", kept)
	}

	check(t, q.EraseRun(ctx, "u", 1))
	check(t, q.EraseRun(ctx, "u", 1))
	if due := must(q.DueRuns(ctx))(t); len(due) != 0 {
		t.Fatalf("due: %+v", due)
	}
	must(q.GetRun(ctx, "u", 2))(t)
	check(t, q.EraseRuns(ctx, "u"))
	if got := uids(must(q.ListRuns(ctx, RunFilter{}))(t)); !slices.Equal(got, []string{"other"}) {
		t.Fatalf("left: %v", got)
	}
}
