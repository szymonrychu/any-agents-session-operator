package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const (
	// pathField indexes the Webhooks by the last part of their address.
	pathField = "webhook.path"
	// secretAge is how long a Secret that was read counts.
	secretAge = 30 * time.Second
	// recheck finds what no watch reports: a Secret.
	recheck = time.Minute

	reasonPathTaken = "PathTaken"
)

// Options of New.
type Options struct {
	// Client reads Webhooks and SessionPools from the cache and writes the status.
	Client client.Client
	// Secrets reads from the API server: no Secret is listed or watched.
	Secrets client.Reader
	Queue   *queue.Postgres
	// PublicURL is what status.url starts with.
	PublicURL string
}

// Hooks takes the events of the Webhooks and keeps their status.
type Hooks struct {
	Options
	now      func() time.Time
	arriving *semaphore.Weighted // the bytes of the bodies held
	bodies   *semaphore.Weighted // the bodies parsed and stored
	bodyWait time.Duration

	mu      sync.Mutex
	rules   map[types.UID]compiled
	secrets map[secretName]read
	refused map[types.UID]time.Time // the last log line of a wrong login
}

type compiled struct {
	generation int64
	rules      *Rules
	err        error
}

type secretName struct{ namespace, name, key string }

type read struct {
	value string
	err   error
	until time.Time
}

func New(o Options) *Hooks {
	return &Hooks{
		Options: o, now: time.Now, bodyWait: bodyWait,
		arriving: semaphore.NewWeighted(arriveBudget), bodies: semaphore.NewWeighted(bodyBudget),
		rules: map[types.UID]compiled{}, secrets: map[secretName]read{}, refused: map[types.UID]time.Time{},
	}
}

// refusal is why a Webhook takes no event. Its message quotes no secret.
type refusal struct{ reason, message string }

func (r *refusal) Error() string { return r.message }

func pathOf(w *v1alpha1.Webhook) string { return cmp.Or(w.Spec.Path, string(w.UID)) }

func indexPath(o client.Object) []string {
	return []string{pathOf(o.(*v1alpha1.Webhook))}
}

// owner is the Webhook that serves path, the oldest one that names it; nil if none does.
func (h *Hooks) owner(ctx context.Context, path string) (*v1alpha1.Webhook, error) {
	var all v1alpha1.WebhookList
	if err := h.Client.List(ctx, &all, client.MatchingFields{pathField: path}); err != nil {
		return nil, err
	}
	if len(all.Items) == 0 {
		return nil, nil
	}
	w := slices.MinFunc(all.Items, func(a, b v1alpha1.Webhook) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time),
			strings.Compare(a.Namespace, b.Namespace), strings.Compare(a.Name, b.Name))
	})
	return &w, nil
}

// check returns the rules of w and the generation of its pool, or a *refusal when it takes no
// event.
func (h *Hooks) check(ctx context.Context, w *v1alpha1.Webhook) (*Rules, int64, error) {
	owner, err := h.owner(ctx, pathOf(w))
	if err != nil {
		return nil, 0, err
	}
	if owner != nil && (owner.Namespace != w.Namespace || owner.Name != w.Name) {
		return nil, 0, &refusal{reasonPathTaken, "an older Webhook has the path"}
	}
	var pool v1alpha1.SessionPool
	err = h.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: string(w.Spec.PoolRef)}, &pool)
	switch {
	case apierrors.IsNotFound(err):
		return nil, 0, &refusal{"PoolNotFound", fmt.Sprintf("SessionPool %q is not there", w.Spec.PoolRef)}
	case err != nil:
		return nil, 0, err
	}
	if w.Spec.Auth != nil {
		if _, err := h.secret(ctx, w); err != nil {
			return nil, 0, err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.rules[w.UID]
	if !ok || c.generation != w.Generation {
		c = compiled{generation: w.Generation}
		c.rules, c.err = Compile(w.Spec)
		// Without reuse and key the followupPrompt is never used, so it must not fail an event.
		if c.err == nil && !w.Spec.Reuse && w.Spec.Key == "" {
			c.rules.followup = c.rules.start
		}
		h.rules[w.UID] = c
	}
	if c.err != nil {
		return nil, 0, &refusal{"Invalid", c.err.Error()}
	}
	return c.rules, pool.Generation, nil
}

// login is where the sender puts its proof; nil without auth.
func login(a *v1alpha1.WebhookAuth) *v1alpha1.WebhookSecret {
	if a == nil {
		return nil
	}
	return cmp.Or(a.HMAC, a.Token)
}

// secret is the secret the login of w is checked against, read at most every secretAge.
func (h *Hooks) secret(ctx context.Context, w *v1alpha1.Webhook) (string, error) {
	l := login(w.Spec.Auth)
	if l == nil {
		return "", &refusal{"Invalid", "auth: set one of hmac and token"}
	}
	name := secretName{w.Namespace, l.SecretKeyRef.Name, l.SecretKeyRef.Key}
	h.mu.Lock()
	r, ok := h.secrets[name]
	h.mu.Unlock()
	if ok && h.now().Before(r.until) {
		return r.value, r.err
	}
	var s corev1.Secret
	err := h.Secrets.Get(ctx, types.NamespacedName{Namespace: name.namespace, Name: name.name}, &s)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", err
	}
	r = read{value: strings.TrimSpace(string(s.Data[name.key])), until: h.now().Add(secretAge)}
	switch {
	case err != nil:
		r.err = &refusal{"SecretNotFound", fmt.Sprintf("Secret %q is not there", name.name)}
	case r.value == "":
		r.err = &refusal{"SecretEmpty", fmt.Sprintf("Secret %q has nothing in the key %q", name.name, name.key)}
	}
	h.mu.Lock()
	h.secrets[name] = r
	h.mu.Unlock()
	return r.value, r.err
}

// Reconcile keeps the status of one Webhook.
func (h *Hooks) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var w v1alpha1.Webhook
	if err := h.Client.Get(ctx, req.NamespacedName, &w); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	accepted := metav1.Condition{
		Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted", ObservedGeneration: w.Generation,
	}
	url := h.PublicURL + "/hooks/" + pathOf(&w)
	if _, _, err := h.check(ctx, &w); err != nil {
		var no *refusal
		if !errors.As(err, &no) {
			return ctrl.Result{}, err
		}
		accepted.Status, accepted.Reason, accepted.Message = metav1.ConditionFalse, no.reason, no.message
		if no.reason == reasonPathTaken {
			url = "" // it leads to the other one
		}
	}
	status := *w.Status.DeepCopy()
	status.URL = url
	meta.SetStatusCondition(&status.Conditions, accepted)
	if !equality.Semantic.DeepEqual(status, w.Status) {
		w.Status = status
		if err := h.Client.Status().Update(ctx, &w); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	return ctrl.Result{RequeueAfter: recheck}, nil
}

// Setup indexes the Webhooks by their path, which every copy needs, and has the elected one
// keep their status.
func (h *Hooks) Setup(ctx context.Context, mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.Webhook{}, pathField, indexPath); err != nil {
		return err
	}
	// A path goes to another Webhook when one comes or goes, and a pool may be what was missing.
	all := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		var list v1alpha1.WebhookList
		if err := h.Client.List(ctx, &list); err != nil {
			return nil
		}
		var out []reconcile.Request
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
		return out
	})
	changed := builder.WithPredicates(predicate.GenerationChangedPredicate{})
	return ctrl.NewControllerManagedBy(mgr).Named("webhook").
		For(&v1alpha1.Webhook{}).
		Watches(&v1alpha1.Webhook{}, all, changed).
		Watches(&v1alpha1.SessionPool{}, all, changed).
		Complete(h)
}
