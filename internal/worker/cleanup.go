package worker

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list;delete

const (
	cleanupFinalizer = "any-agents.io/cleanup"
	// readOn is how long the events of a run nobody keeps stay after the end, for the streams
	// that are open.
	readOn = 10 * time.Second
	// expiredNote holds the number of the last run of a Session the operator is about to
	// expire. A deletion without it is one by hand, which erases the history too.
	expiredNote = "any-agents.io/expired"
)

// cleaner deletes ended Sessions and everything they left.
type cleaner struct {
	Options
	client client.Client
	reader client.Reader
}

func setupCleanup(mgr ctrl.Manager, o Options) error {
	c := &cleaner{Options: o, client: mgr.GetClient(), reader: mgr.GetAPIReader()}
	return errors.Join(
		ctrl.NewControllerManagedBy(mgr).Named("cleanup").For(&v1alpha1.Session{}).
			WithOptions(crcontroller.Options{MaxConcurrentReconciles: max(o.Workers, 1)}).
			Complete(c),
		mgr.Add(manager.RunnableFunc(c.sweep)),
	)
}

func (c *cleaner) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	s := &v1alpha1.Session{}
	if err := c.client.Get(ctx, req.NamespacedName, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !s.DeletionTimestamp.IsZero() {
		return c.remove(ctx, s)
	}
	if !controller.Over(s, c.StartRetries) {
		return ctrl.Result{}, c.unmark(ctx, s)
	}
	// Ended already in most cases; not so the Sessions the version before kept.
	reason := "failed"
	switch {
	case s.Spec.Stop:
		reason = "stopped"
	case s.Status.Phase == v1alpha1.PhaseFinished:
		reason = "idle"
	}
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	if err := c.Queue.End(ctx, ref, string(s.UID), reason); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, c.expire(ctx, s)
}

// unmark takes the note of an expiry that did not happen off s.
func (c *cleaner) unmark(ctx context.Context, s *v1alpha1.Session) error {
	if _, noted := s.Annotations[expiredNote]; !noted {
		return nil
	}
	before := s.DeepCopy()
	delete(s.Annotations, expiredNote)
	return client.IgnoreNotFound(controller.PatchSession(ctx, c.client, s, before))
}

// expire notes on s that the operator deletes it, then does, unless s changed in between.
func (c *cleaner) expire(ctx context.Context, s *v1alpha1.Session) error {
	if run := strconv.Itoa(int(s.Status.Run)); s.Annotations[expiredNote] != run {
		before := s.DeepCopy()
		metav1.SetMetaDataAnnotation(&s.ObjectMeta, expiredNote, run)
		if err := controller.PatchSession(ctx, c.client, s, before); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	unchanged := client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}
	return client.IgnoreNotFound(c.client.Delete(ctx, s, unchanged))
}

// remove deletes what the archive holds, the volumes and the queue rows of a deleted Session,
// after its pod. Of an expired one the events of the runs that still have time stay.
func (c *cleaner) remove(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	var out ctrl.Result
	if !controllerutil.ContainsFinalizer(s, cleanupFinalizer) || controllerutil.ContainsFinalizer(s, controller.SlotFinalizer) {
		return out, nil
	}
	k := archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
	var keep []int
	var err error
	// A note of an earlier run is that of an expiry that failed: this deletion is by hand.
	if s.Annotations[expiredNote] == strconv.Itoa(int(s.Status.Run)) {
		keep, err = c.Queue.KeptRuns(ctx, k.UID)
		if err == nil && len(keep) == 0 && s.Status.Run > 0 && s.Status.LastActivity != nil {
			if left := time.Until(s.Status.LastActivity.Add(readOn)); left > 0 {
				out.RequeueAfter = left
				return out, nil
			}
		}
	} else {
		// The rows first: from then on nothing of the Session is listed.
		err = c.Queue.EraseRuns(ctx, k.UID)
	}
	if err != nil {
		return out, err
	}
	if err := c.Archive.Delete(ctx, k, keep...); err != nil {
		return out, err
	}
	var claims corev1.PersistentVolumeClaimList
	if err := c.reader.List(ctx, &claims, client.InNamespace(s.Namespace), client.MatchingLabels{render.LabelCreatedBy: s.Name}); err != nil {
		return out, err
	}
	for _, claim := range claims.Items {
		// The label alone can be set by anyone: the owner reference says who made the volume.
		if !slices.ContainsFunc(claim.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == s.UID }) {
			continue
		}
		if err := c.client.Delete(ctx, &claim, client.Preconditions{UID: &claim.UID}); client.IgnoreNotFound(err) != nil {
			return out, err
		}
	}
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	// Read before the Session is forgotten: the line below says why it ended.
	row, err := c.Queue.Session(ctx, ref)
	if err != nil && !errors.Is(err, queue.ErrNotFound) {
		return out, err
	}
	line := []any{"namespace", s.Namespace, "session", s.Name, "runs", s.Status.Run, "reason", row.Reason}
	// Never a message: it can quote the pod, and so what the agent wrote.
	for _, kind := range []string{controller.ConditionAborted, controller.ConditionStartFailed, controller.ConditionInterrupted} {
		if condition := meta.FindStatusCondition(s.Status.Conditions, kind); condition != nil {
			line = append(line, kind, condition.Reason)
		}
	}
	if err := c.Queue.Forget(ctx, ref); err != nil {
		return out, err
	}
	before := s.DeepCopy()
	controllerutil.RemoveFinalizer(s, cleanupFinalizer)
	if err := controller.PatchSession(ctx, c.client, s, before); err != nil {
		return out, err
	}
	slog.Info("session ended", line...)
	return out, nil
}
