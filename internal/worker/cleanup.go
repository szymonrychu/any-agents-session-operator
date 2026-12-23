package worker

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list;delete

const cleanupFinalizer = "any-agents.io/cleanup"

// cleaner deletes expired Sessions and everything they left.
type cleaner struct {
	Options
	client client.Client
	reader client.Reader
}

func setupCleanup(mgr ctrl.Manager, o Options) error {
	return ctrl.NewControllerManagedBy(mgr).Named("cleanup").For(&v1alpha1.Session{}).
		WithOptions(crcontroller.Options{MaxConcurrentReconciles: max(o.Workers, 1)}).
		Complete(&cleaner{Options: o, client: mgr.GetClient(), reader: mgr.GetAPIReader()})
}

func (c *cleaner) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	s := &v1alpha1.Session{}
	if err := c.client.Get(ctx, req.NamespacedName, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !s.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, c.remove(ctx, s)
	}
	if s.Status.Phase != v1alpha1.PhaseFinished && s.Status.Phase != v1alpha1.PhaseFailed {
		return ctrl.Result{}, nil
	}
	ttl, err := c.ttl(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}
	since := s.CreationTimestamp.Time
	if s.Status.LastActivity != nil {
		since = s.Status.LastActivity.Time
	}
	if left := time.Until(since.Add(ttl)); left > 0 {
		return ctrl.Result{RequeueAfter: left}, nil
	}
	busy, err := c.busy(ctx, s)
	if err != nil || busy {
		return ctrl.Result{RequeueAfter: 5 * c.Poll}, err
	}
	unchanged := client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}
	return ctrl.Result{}, client.IgnoreNotFound(c.client.Delete(ctx, s, unchanged))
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

// remove deletes the history, volumes and queue rows of a deleted Session, after its pod.
func (c *cleaner) remove(ctx context.Context, s *v1alpha1.Session) error {
	if !controllerutil.ContainsFinalizer(s, cleanupFinalizer) || controllerutil.ContainsFinalizer(s, controller.SlotFinalizer) {
		return nil
	}
	k := archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
	if err := c.Archive.Delete(ctx, k); err != nil {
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
