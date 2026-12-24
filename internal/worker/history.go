package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	runlog "github.com/szymonrychu/any-agents-session-operator/internal/history"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/redact"
)

// promptPreview is how much of the prompt the list of runs shows.
const promptPreview = 200

// Record puts a run that ended into the history, once: repeated, the first row stays.
func (f *follower) Record(ctx context.Context, s *v1alpha1.Session, reason string) error {
	hours, err := historyHours(ctx, f.reader, f.DefaultHistoryHours, s)
	if err != nil || hours == 0 {
		return err
	}
	// Masked before the cut: a cut token is not recognised.
	prompt, _ := runlog.Preview(redact.New().Redact(s.Spec.Prompt), promptPreview)
	labels := map[string]string{}
	for k, v := range s.Spec.Labels {
		labels[k] = string(v)
	}
	return f.Queue.RecordRun(ctx, queue.Run{
		UID: string(s.UID), Namespace: s.Namespace, Session: s.Name, Run: s.Status.Run,
		Agent: string(s.Spec.AgentRef), Pool: string(s.Spec.PoolRef),
		Labels: labels, Prompt: prompt, Reason: reason, Message: s.Status.Message,
	}, hours)
}

// historyHours is how long what s does now stays readable, 0 for no history; def is that of a
// Session without a pool.
func historyHours(ctx context.Context, reader client.Reader, def int32, s *v1alpha1.Session) (int32, error) {
	if s.Spec.PoolRef == "" {
		return def, nil
	}
	var pool v1alpha1.SessionPool
	err := reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}, &pool)
	switch {
	// Its 0 may have been what keeps the prompts from readers: deleting it must not undo that.
	case apierrors.IsNotFound(err):
		return 0, nil
	case err != nil:
		return 0, err
	}
	// The API server sets the default of the field.
	return ptr.Deref(pool.Spec.HistoryHours, 0), nil
}

// sweep erases the runs whose time is over, at once and then every HistorySweep.
func (c *cleaner) sweep(ctx context.Context) error {
	tick := time.NewTicker(c.HistorySweep)
	defer tick.Stop()
	for {
		if err := c.eraseDue(ctx); err != nil && ctx.Err() == nil {
			slog.Error("erasing the history failed", "err", err)
		}
		if err := c.Queue.EraseTriggers(ctx); err != nil && ctx.Err() == nil {
			slog.Error("erasing the trigger log failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// eraseDue is one pass over the runs whose time is over. A run that fails keeps its row, so
// the next pass tries it again.
func (c *cleaner) eraseDue(ctx context.Context) error {
	runs, err := c.Queue.DueRuns(ctx)
	if err != nil {
		return err
	}
	failed := 0
	for _, r := range runs {
		if err := c.eraseRun(ctx, r); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failed++
			slog.Error("erasing a run failed", "namespace", r.Namespace, "session", r.Session, "run", r.Run, "err", err)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d runs not erased", failed, len(runs))
	}
	return nil
}

// eraseRun erases a run whose time is over. While its Session is there, the events stay for
// those who read the Session.
func (c *cleaner) eraseRun(ctx context.Context, r queue.Run) error {
	var s v1alpha1.Session
	err := c.reader.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: r.Session}, &s)
	switch {
	case err == nil && string(s.UID) == r.UID:
		// The finalizer of a Session being deleted may have read this run as still kept, and
		// so left its events: the row stays until the Session is gone.
		if !s.DeletionTimestamp.IsZero() {
			return nil
		}
	case err == nil, apierrors.IsNotFound(err):
		k := archive.SessionKey{Namespace: r.Namespace, Name: r.Session, UID: r.UID}
		if err := c.Archive.DeleteRun(ctx, k, int(r.Run)); err != nil {
			return err
		}
	default:
		return err
	}
	return c.Queue.EraseRun(ctx, r.UID, r.Run)
}
