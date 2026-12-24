package controller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// PoolTokens makes the access token of each SessionPool. It never reads or deletes a Secret.
type PoolTokens struct {
	Client client.Client
	// Reader reads past the cache.
	Reader client.Reader
}

// SetupWithManager registers the controller. A pool's status changes often and does not wake it.
func (r *PoolTokens) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("pool-token").
		For(&v1alpha1.SessionPool{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

// Reconcile implements reconcile.Reconciler. The order of its steps is what keeps a token that was
// replaced from working: the new hash is written before the new token is stored anywhere.
func (r *PoolTokens) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pool v1alpha1.SessionPool
	if err := r.Reader.Get(ctx, req.NamespacedName, &pool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if pool.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return ctrl.Result{}, err
	}
	token := hex.EncodeToString(random)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: pool.Name + "-token", Namespace: pool.Namespace,
			// No blockOwnerDeletion, which would need another right.
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(), Kind: "SessionPool",
				Name: pool.Name, UID: pool.UID, Controller: ptr.To(true),
			}},
		},
		Data: map[string][]byte{"token": []byte(token)},
	}
	// The dry run tells whether the Secret is there without a right to read it.
	err := r.Client.Create(ctx, secret.DeepCopy(), client.DryRunAll)
	if apierrors.IsAlreadyExists(err) {
		return r.found(ctx, &pool, secret.Name)
	}
	if err != nil {
		// Without a condition nothing tells the user; a pool that is ready stays so.
		if meta.FindStatusCondition(pool.Status.Conditions, v1alpha1.ConditionTokenReady) == nil {
			setTokenReady(&pool, metav1.ConditionFalse, "Failed", notMade(secret.Name, err))
			return ctrl.Result{}, errors.Join(err, r.Client.Status().Update(ctx, &pool))
		}
		return ctrl.Result{}, err
	}

	// The old token stops here.
	hash := v1alpha1.HashToken(token)
	pool.Status.TokenHash = hash
	setTokenReady(&pool, metav1.ConditionFalse, "Making", "")
	if err := r.Client.Status().Update(ctx, &pool); apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}

	err = r.Client.Create(ctx, secret)
	if apierrors.IsAlreadyExists(err) {
		return r.found(ctx, &pool, secret.Name)
	}
	if err != nil {
		// The text of this error is dropped: a webhook may quote the token in it.
		message := notMade(secret.Name, err)
		return ctrl.Result{}, errors.Join(errors.New(message), r.settle(ctx, &pool, hash, metav1.ConditionFalse, "Failed", message))
	}
	return ctrl.Result{RequeueAfter: time.Minute},
		r.settle(ctx, &pool, hash, metav1.ConditionTrue, "Made", "")
}

// notMade says why there is no Secret without the text of the error, which may quote it.
func notMade(secret string, err error) string {
	return fmt.Sprintf("Secret %s could not be made (%s): check the admission webhooks, quotas and rights of the namespace",
		secret, cmp.Or(apierrors.ReasonForError(err), "Unknown"))
}

// found handles a Secret that is already there. Its token is known only if it was made here.
func (r *PoolTokens) found(ctx context.Context, pool *v1alpha1.SessionPool, secret string) (ctrl.Result, error) {
	later := ctrl.Result{RequeueAfter: time.Minute}
	if meta.IsStatusConditionTrue(pool.Status.Conditions, v1alpha1.ConditionTokenReady) {
		return later, nil
	}
	changed := setTokenReady(pool, metav1.ConditionFalse, "UnknownSecret", fmt.Sprintf(
		"Secret %s exists and its token is not known: delete it and the operator makes a new one", secret))
	if !changed && pool.Status.TokenHash == "" {
		return later, nil
	}
	pool.Status.TokenHash = ""
	if err := r.Client.Status().Update(ctx, pool); apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	return later, nil
}

// settle sets the condition of the token with this hash, unless the pool has another one by now.
// A token that failed is in no Secret, so its hash goes.
// Others write the same status, and a lost condition would close the pool on the next pass.
func (r *PoolTokens) settle(ctx context.Context, pool *v1alpha1.SessionPool, hash string,
	status metav1.ConditionStatus, reason, message string) error {
	key := client.ObjectKeyFromObject(pool)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var now v1alpha1.SessionPool
		if err := r.Reader.Get(ctx, key, &now); err != nil {
			return client.IgnoreNotFound(err)
		}
		if now.Status.TokenHash != hash {
			return nil
		}
		setTokenReady(&now, status, reason, message)
		if reason == "Failed" {
			now.Status.TokenHash = ""
		}
		return r.Client.Status().Update(ctx, &now)
	})
}

func setTokenReady(p *v1alpha1.SessionPool, status metav1.ConditionStatus, reason, message string) bool {
	return meta.SetStatusCondition(&p.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionTokenReady, Status: status, Reason: reason, Message: message,
		ObservedGeneration: p.Generation,
	})
}
