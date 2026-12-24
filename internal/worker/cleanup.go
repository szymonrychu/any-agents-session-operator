package worker

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
	// expiredNote holds the number of the last run of a Session the operator is about to
	// expire. A deletion without it is one by hand, which erases the history too.
	expiredNote = "any-agents.io/expired"
)

// cleaner deletes expired Sessions and everything they left.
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
		return ctrl.Result{}, c.remove(ctx, s)
	}
	due, after, err := c.due(ctx, s)
	if !due || err != nil {
		return ctrl.Result{RequeueAfter: after}, errors.Join(err, c.unmark(ctx, s))
	}
	return ctrl.Result{}, c.expire(ctx, s)
}

// due reports that s has expired; if not, after is when to look again, 0 for at its next change.
func (c *cleaner) due(ctx context.Context, s *v1alpha1.Session) (due bool, after time.Duration, err error) {
	if s.Status.Phase != v1alpha1.PhaseFinished && s.Status.Phase != v1alpha1.PhaseFailed {
		return false, 0, nil
	}
	ttl, err := c.ttl(ctx, s)
	if err != nil {
		return false, 0, err
	}
	since := s.CreationTimestamp.Time
	if s.Status.LastActivity != nil {
		since = s.Status.LastActivity.Time
	}
	if left := time.Until(since.Add(ttl)); left > 0 {
		return false, left, nil
	}
	busy, err := c.busy(ctx, s)
	if err != nil || busy {
		return false, 5 * c.Poll, err
	}
	return true, 0, nil
}

// unmark takes the note of an expiry that did not happen off s.
func (c *cleaner) unmark(ctx context.Context, s *v1alpha1.Session) error {
	if _, noted := s.Annotations[expiredNote]; !noted {
		return nil
	}
	delete(s.Annotations, expiredNote)
	return client.IgnoreNotFound(c.client.Update(ctx, s))
}

// expire notes on s that the operator deletes it, then does, unless s changed in between.
func (c *cleaner) expire(ctx context.Context, s *v1alpha1.Session) error {
	if run := strconv.Itoa(int(s.Status.Run)); s.Annotations[expiredNote] != run {
		metav1.SetMetaDataAnnotation(&s.ObjectMeta, expiredNote, run)
		if err := c.client.Update(ctx, s); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	unchanged := client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}
	return client.IgnoreNotFound(c.client.Delete(ctx, s, unchanged))
}

func (c *cleaner) ttl(ctx context.Context, s *v1alpha1.Session) (time.Duration, error) {
	if s.Spec.PoolRef != "" {
		var pool v1alpha1.SessionPool
		err := c.client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}, &pool)
		if err == nil && pool.Spec.TTLAfterLastActivity.Duration > 0 {
			return pool.Spec.TTLAfterLastActivity.Duration, nil
		}
		if client.IgnoreNotFound(err) != nil {
			return 0, err
		}
	}
	return c.DefaultTTL, nil
}

// busy reports that the Session is queued or has messages that will start it again.
func (c *cleaner) busy(ctx context.Context, s *v1alpha1.Session) (bool, error) {
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	items, err := c.Queue.Active(ctx)
	if err != nil || slices.ContainsFunc(items, func(i queue.Item) bool { return i.Session == ref }) {
		return true, err
	}
	return c.resumes(ctx, c.client, s)
}

// remove deletes what the archive holds, the volumes and the queue rows of a deleted Session,
// after its pod. Of an expired one the events of the runs that still have time stay.
func (c *cleaner) remove(ctx context.Context, s *v1alpha1.Session) error {
	if !controllerutil.ContainsFinalizer(s, cleanupFinalizer) || controllerutil.ContainsFinalizer(s, controller.SlotFinalizer) {
		return nil
	}
	k := archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
	var keep []int
	var err error
	// A note of an earlier run is that of an expiry that failed: this deletion is by hand.
	if s.Annotations[expiredNote] == strconv.Itoa(int(s.Status.Run)) {
		keep, err = c.Queue.KeptRuns(ctx, k.UID)
	} else {
		// The rows first: from then on nothing of the Session is listed.
		err = c.Queue.EraseRuns(ctx, k.UID)
	}
	if err != nil {
		return err
	}
	if err := c.Archive.Delete(ctx, k, keep...); err != nil {
		return err
	}
	var claims corev1.PersistentVolumeClaimList
	if err := c.reader.List(ctx, &claims, client.InNamespace(s.Namespace), client.MatchingLabels{render.LabelCreatedBy: s.Name}); err != nil {
		return err
	}
	for _, claim := range claims.Items {
		// The label alone can be set by anyone: the owner reference says who made the volume.
		if !slices.ContainsFunc(claim.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == s.UID }) {
			continue
		}
		if err := c.client.Delete(ctx, &claim, client.Preconditions{UID: &claim.UID}); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	if err := c.Queue.Forget(ctx, queue.SessionRef{Namespace: s.Namespace, Name: s.Name}); err != nil {
		return err
	}
	controllerutil.RemoveFinalizer(s, cleanupFinalizer)
	return c.client.Update(ctx, s)
}
