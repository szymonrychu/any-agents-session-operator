// Package schedule is the clock of the Schedules.
package schedule

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

// +kubebuilder:rbac:groups=any-agents.io,resources=schedules,verbs=get;list;watch
// +kubebuilder:rbac:groups=any-agents.io,resources=schedules/status,verbs=update

const (
	// late is how far behind its time a run is still on time.
	late = time.Minute
	// batch is how many runs are made up before the status is saved.
	batch = 100
)

// Queue is the part of the queue a run goes to.
type Queue interface {
	Store(ctx context.Context, e queue.Event) (queue.Stored, error)
	LogTrigger(ctx context.Context, e queue.TriggerEntry, l queue.Log) error
}

type reconciler struct {
	client client.Client
	// reader is past the cache: a status read late would run a time again.
	reader client.Reader
	queue  Queue
	now    func() time.Time
}

// Setup registers the clock; it runs on the leader only.
func Setup(mgr ctrl.Manager, q Queue) error {
	r := &reconciler{client: mgr.GetClient(), reader: mgr.GetAPIReader(), queue: q, now: time.Now}
	ofPool := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		var list v1alpha1.ScheduleList
		if err := r.client.List(ctx, &list, client.InNamespace(o.GetNamespace())); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "listing schedules failed")
		}
		var out []reconcile.Request
		for _, s := range list.Items {
			if string(s.Spec.PoolRef) == o.GetName() {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&s)})
			}
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.Schedule{}).Watches(&v1alpha1.SessionPool{}, ofPool).Complete(r)
}

// Reconcile runs what is due and comes again for the next time.
func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s v1alpha1.Schedule
	if err := r.reader.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := s.DeepCopy()
	condition := metav1.Condition{
		Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
		ObservedGeneration: s.Generation,
	}
	p, err := r.accept(ctx, &s)
	var refused refusal
	switch {
	case errors.As(err, &refused):
		condition.Status, condition.Reason, condition.Message = metav1.ConditionFalse, "Refused", refused.Error()
		s.Status.ObservedSchedule, s.Status.NextScheduleTime = "", nil
	case err != nil:
		return ctrl.Result{}, err
	}
	meta.SetStatusCondition(&s.Status.Conditions, condition)
	var wait time.Duration
	if condition.Status == metav1.ConditionTrue {
		if wait, err = r.tick(ctx, &s, p); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !equality.Semantic.DeepEqual(before, &s) {
		if err := r.client.Status().Update(ctx, &s); err != nil {
			return ctrl.Result{}, fmt.Errorf("update status: %w", err)
		}
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// refusal is why a Schedule cannot be used, as its status shows it.
type refusal struct{ error }

type accepted struct {
	plan cron.Schedule
	zone *time.Location
	// observed names what the next time is counted from.
	observed string
	pool     v1alpha1.SessionPool
}

func (a accepted) next(after time.Time) time.Time { return a.plan.Next(after.In(a.zone)).UTC() }

func (r *reconciler) accept(ctx context.Context, s *v1alpha1.Schedule) (accepted, error) {
	zone := s.Spec.TimeZone
	if zone == "" {
		zone = "Etc/UTC"
	}
	a := accepted{observed: zone + " " + s.Spec.Schedule}
	var err error
	if a.zone, err = time.LoadLocation(zone); err != nil {
		return a, refusal{fmt.Errorf("timeZone: %w", err)}
	}
	if strings.HasPrefix(s.Spec.Schedule, "TZ=") || strings.HasPrefix(s.Spec.Schedule, "CRON_TZ=") {
		return a, refusal{errors.New("schedule: set the zone in timeZone, not with TZ= or CRON_TZ=")}
	}
	if a.plan, err = cron.ParseStandard(s.Spec.Schedule); err != nil {
		return a, refusal{fmt.Errorf("schedule: %w", err)}
	}
	if a.plan.Next(r.now().In(a.zone)).IsZero() {
		return a, refusal{errors.New("schedule: no time matches it")}
	}
	err = r.client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}, &a.pool)
	if apierrors.IsNotFound(err) {
		return a, refusal{err}
	}
	return a, err
}

// tick runs every time that has come and returns how long to wait.
func (r *reconciler) tick(ctx context.Context, s *v1alpha1.Schedule, a accepted) (time.Duration, error) {
	now := r.now()
	if s.Status.ObservedSchedule != a.observed || s.Status.NextScheduleTime == nil {
		s.Status.ObservedSchedule = a.observed
		s.Status.NextScheduleTime = ptr.To(metav1.NewTime(a.next(now)))
	}
	next := s.Status.NextScheduleTime.Time
	for n := 0; n < batch && !next.After(now); n++ {
		if err := r.run(ctx, s, a, next); err != nil {
			return 0, err
		}
		s.Status.LastScheduleTime = ptr.To(metav1.NewTime(next))
		next = a.next(next)
		s.Status.NextScheduleTime = ptr.To(metav1.NewTime(next))
	}
	// Above 0 also when runs are still due, as 0 would not come again.
	return min(max(next.Sub(now), time.Millisecond), time.Minute), nil
}

// run is one planned time. Its id is fixed, so it is stored and logged once.
func (r *reconciler) run(ctx context.Context, s *v1alpha1.Schedule, a accepted, at time.Time) error {
	id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(string(s.UID)+" "+at.UTC().Format(time.RFC3339Nano)))
	p := queue.PoolRef{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}
	trigger := queue.Trigger{Kind: "schedule", Name: s.Name, ID: id.String(), At: at}
	entry := queue.Log{ID: id, Hours: ptr.Deref(s.Spec.HistoryHours, 72)}
	notRun := func(outcome queue.Outcome, reason string) error {
		return r.queue.LogTrigger(ctx, queue.TriggerEntry{
			Trigger: trigger, Namespace: p.Namespace, Pool: p.Name, Outcome: outcome, Reason: reason,
		}, entry)
	}
	if !s.Spec.QueueMissed && r.now().Sub(at) > late {
		return notRun(queue.OutcomeMissed, "operator_down")
	}
	e := queue.Event{
		Pool: p, DedupID: "aaso:" + id.String(), Prompt: s.Spec.StartPrompt, Trigger: trigger, Log: entry,
	}
	texts := []string{e.Prompt}
	if s.Spec.Reuse {
		e.Key, e.Followup = "schedule/"+s.Name, s.Spec.FollowupPrompt
		if e.Followup != "" {
			texts = append(texts, e.Followup)
		}
	}
	for _, text := range texts {
		if reason := session.CheckText(text); reason != "" {
			return notRun(queue.OutcomeFailed, reason)
		}
	}
	if !s.Spec.QueueMissed {
		e.Slots = int(a.pool.Spec.MaxSessions)
	}
	if _, err := r.queue.Store(ctx, e); err != nil {
		return fmt.Errorf("store the run: %w", err)
	}
	return nil
}
