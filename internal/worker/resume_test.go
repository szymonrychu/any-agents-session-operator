package worker_test

import (
	"context"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// decided runs then once, right after it said that a resume is due.
type decided struct {
	worker.Queue
	then func()
}

func (q *decided) Resumes(ctx context.Context, s queue.SessionRef, startFailed bool) (bool, error) {
	due, err := q.Queue.Resumes(ctx, s, startFailed)
	if q.then != nil {
		q.then()
		q.then = nil
	}
	return due, err
}

// The open resume goes away between the decision that one is due and the insert.
func TestAResumeDecidedBeforeTheOpenOneEndedIsNotQueued(t *testing.T) {
	for name, end := range map[string]func(context.Context, *queue.Postgres, queue.Item) error{
		"removed": func(ctx context.Context, q *queue.Postgres, i queue.Item) error { return q.Remove(ctx, i.ID) },
		"done":    func(ctx context.Context, q *queue.Postgres, i queue.Item) error { return q.Release(ctx, i.ID, true) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			ctx := t.Context()
			s := &v1alpha1.Session{ObjectMeta: w.meta("hand")}
			q := &decided{Queue: w.queue}
			resume := func() []queue.Item {
				must(t, worker.Resume(ctx, worker.Options{Queue: q}, s))
				items, err := w.queue.Active(ctx)
				must(t, err)
				return items
			}
			w.row(s)
			w.send("hand", "m1", "first")
			open := resume()
			if len(open) != 1 {
				t.Fatalf("queued %+v", open)
			}
			q.then = func() { must(t, end(ctx, w.queue, open[0])) }
			if items := resume(); len(items) != 0 {
				t.Fatalf("queued by the decision made before: %+v", items)
			}
		})
	}
}
