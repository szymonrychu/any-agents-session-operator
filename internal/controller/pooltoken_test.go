package controller_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

// failing is a client whose hooks run before a create or a status update, and may fail it.
type failing struct {
	client.Client
	create func(dryRun bool) error
	update func() error
}

func (f failing) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	if f.create != nil {
		applied := (&client.CreateOptions{}).ApplyOptions(opts)
		if err := f.create(len(applied.DryRun) > 0); err != nil {
			return err
		}
	}
	return f.Client.Create(ctx, o, opts...)
}

func (f failing) Status() client.SubResourceWriter {
	return failingStatus{f.Client.Status(), f.update}
}

type failingStatus struct {
	client.SubResourceWriter
	update func() error
}

func (f failingStatus) Update(ctx context.Context, o client.Object, opts ...client.SubResourceUpdateOption) error {
	if f.update != nil {
		if err := f.update(); err != nil {
			return err
		}
	}
	return f.SubResourceWriter.Update(ctx, o, opts...)
}

var errDown = errors.New("the API server is away")

func (w *world) newPool() {
	w.t.Helper()
	w.create(&v1alpha1.SessionPool{ObjectMeta: w.meta("p"),
		Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1}})
}

func (w *world) makeToken(c client.Client) (ctrl.Result, error) {
	r := &controller.PoolTokens{Client: c, Reader: k8s}
	return r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: w.ns, Name: "p"}})
}

func (w *world) reconcilePool() {
	w.t.Helper()
	res, err := w.makeToken(k8s)
	must(w.t, err)
	if res.RequeueAfter != time.Minute {
		w.t.Fatalf("the pool is looked at again after %v", res.RequeueAfter)
	}
}

func (w *world) pool() *v1alpha1.SessionPool {
	w.t.Helper()
	p := &v1alpha1.SessionPool{}
	must(w.t, w.get("p", p))
	return p
}

func (w *world) tokenSecret() *corev1.Secret {
	w.t.Helper()
	s := &corev1.Secret{}
	must(w.t, w.get("p-token", s))
	return s
}

func (w *world) deleteTokenSecret() {
	w.t.Helper()
	must(w.t, k8s.Delete(context.Background(), w.tokenSecret()))
}

func (w *world) ready() metav1.Condition {
	w.t.Helper()
	c := meta.FindStatusCondition(w.pool().Status.Conditions, v1alpha1.ConditionTokenReady)
	if c == nil {
		w.t.Fatal("no TokenReady condition")
	}
	return *c
}

// open fails unless the pool accepts exactly the token of its Secret and says so.
func (w *world) open() (token string) {
	w.t.Helper()
	token = string(w.tokenSecret().Data["token"])
	if got := w.pool().Status.TokenHash; got != v1alpha1.HashToken(token) {
		w.t.Fatalf("the hash %q is not the one of the token in the Secret", got)
	}
	if c := w.ready(); c.Status != metav1.ConditionTrue || c.Reason != "Made" {
		w.t.Fatalf("condition %+v", c)
	}
	return token
}

// closed fails unless the pool accepts no token because it does not know the one in the Secret.
func (w *world) closed() {
	w.t.Helper()
	if got := w.pool().Status.TokenHash; got != "" {
		w.t.Fatalf("the pool still has the hash %q", got)
	}
	c := w.ready()
	if c.Status != metav1.ConditionFalse || c.Reason != "UnknownSecret" ||
		c.Message != "Secret p-token exists and its token is not known: delete it and the operator makes a new one" {
		w.t.Fatalf("condition %+v", c)
	}
}

func TestAPoolGetsItsToken(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	w.reconcilePool()
	if token := w.open(); len(token) != 64 {
		t.Fatalf("a token of %d characters", len(token))
	}
	secret, pool := w.tokenSecret(), w.pool()
	want := []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "SessionPool",
		Name: "p", UID: pool.UID, Controller: ptr.To(true)}}
	if !equality.Semantic.DeepEqual(secret.OwnerReferences, want) {
		t.Fatalf("owners %+v", secret.OwnerReferences)
	}
	w.reconcilePool()
	if got := w.pool().ResourceVersion; got != pool.ResourceVersion {
		t.Error("the second pass wrote the pool")
	}
	if got := w.tokenSecret().ResourceVersion; got != secret.ResourceVersion {
		t.Error("the second pass wrote the Secret")
	}
}

func TestADeletedPoolTokenIsReplaced(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	w.reconcilePool()
	old := w.open()
	w.deleteTokenSecret()
	w.reconcilePool()
	if w.open() == old {
		t.Error("the old token is still the pool's")
	}
}

func TestAPoolTokenSurvivesNoCrashOpen(t *testing.T) {
	start := func(t *testing.T) (*world, string) {
		w := newWorld(t)
		w.newPool()
		w.reconcilePool()
		old := w.pool().Status.TokenHash
		w.deleteTokenSecret()
		return w, old
	}

	t.Run("the create fails", func(t *testing.T) {
		w, old := start(t)
		_, err := w.makeToken(failing{Client: k8s, create: func(dryRun bool) error {
			if dryRun {
				return nil
			}
			return errDown
		}})
		// The text of the error is not passed on: it can quote the token.
		if err == nil {
			t.Fatal("no error")
		}
		if got := w.pool().Status.TokenHash; got == old || got != "" {
			t.Fatalf("the pool has the hash %q", got)
		}
		if c := w.ready(); c.Status != metav1.ConditionFalse || c.Reason != "Failed" || c.Message == "" {
			t.Fatalf("condition %+v", c)
		}
		w.reconcilePool()
		w.open()
	})

	t.Run("no status write after the create", func(t *testing.T) {
		w, old := start(t)
		created := false
		_, err := w.makeToken(failing{Client: k8s,
			create: func(dryRun bool) error {
				created = created || !dryRun
				return nil
			},
			update: func() error {
				if created {
					return errDown
				}
				return nil
			},
		})
		if !errors.Is(err, errDown) {
			t.Fatal(err)
		}
		if w.pool().Status.TokenHash == old || w.ready().Status != metav1.ConditionFalse {
			t.Fatalf("status %+v", w.pool().Status)
		}
		w.reconcilePool()
		w.closed()
		w.deleteTokenSecret()
		w.reconcilePool()
		w.open()
	})
}

// quoting refuses the real create of a Secret with a text that quotes it, as a webhook may.
type quoting struct {
	client.Client
	token *string
}

func (q quoting) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	if len((&client.CreateOptions{}).ApplyOptions(opts).DryRun) > 0 {
		return q.Client.Create(ctx, o, opts...)
	}
	*q.token = string(o.(*corev1.Secret).Data["token"])
	return apierrors.NewBadRequest("refused: " + *q.token)
}

func TestARefusedPoolSecretDoesNotShowItsToken(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	var token string
	_, err := w.makeToken(quoting{Client: k8s, token: &token})
	if err == nil || token == "" || strings.Contains(err.Error(), token) {
		t.Fatalf("error %v", err)
	}
	pool := w.pool()
	if pool.Status.TokenHash != "" {
		t.Error("the refused token still opens the pool")
	}
	if c := w.ready(); c.Reason != "Failed" || !strings.Contains(c.Message, "BadRequest") {
		t.Errorf("condition %+v", c)
	}
	raw, err := json.Marshal(pool.Status)
	must(t, err)
	if strings.Contains(string(raw), token) {
		t.Errorf("status %s", raw)
	}
}

func TestAPoolWhoseSecretCannotBeMadeSaysSo(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	_, err := w.makeToken(failing{Client: k8s, create: func(bool) error { return errDown }})
	if !errors.Is(err, errDown) {
		t.Fatal(err)
	}
	if c := w.ready(); c.Status != metav1.ConditionFalse || c.Reason != "Failed" || c.Message == "" {
		t.Fatalf("condition %+v", c)
	}
	w.reconcilePool()
	w.open()
}

func TestAForeignPoolSecretIsLeftAlone(t *testing.T) {
	foreign := func(w *world) {
		w.create(&corev1.Secret{ObjectMeta: w.meta("p-token"), Data: map[string][]byte{"token": []byte("mine")}})
	}
	left := func(w *world, before string) {
		w.t.Helper()
		s := w.tokenSecret()
		if string(s.Data["token"]) != "mine" || s.ResourceVersion != before {
			w.t.Errorf("the Secret was changed: %+v", s.ObjectMeta)
		}
	}

	t.Run("made first", func(t *testing.T) {
		w := newWorld(t)
		foreign(w)
		before := w.tokenSecret().ResourceVersion
		w.newPool()
		w.reconcilePool()
		w.closed()
		pool := w.pool().ResourceVersion
		w.reconcilePool()
		if w.pool().ResourceVersion != pool {
			t.Error("a closed pool is written again")
		}
		left(w, before)
	})

	t.Run("made between dry run and create", func(t *testing.T) {
		w := newWorld(t)
		w.newPool()
		var before string
		res, err := w.makeToken(failing{Client: k8s, create: func(dryRun bool) error {
			if !dryRun {
				foreign(w)
				before = w.tokenSecret().ResourceVersion
			}
			return nil
		}})
		must(t, err)
		if res.RequeueAfter != time.Minute {
			t.Error("requeue after", res.RequeueAfter)
		}
		w.closed()
		left(w, before)
	})
}

// A pool made again under its old name meets the Secret the garbage collector has not removed yet.
func TestARemadePoolHealsFromItsOldSecret(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	w.reconcilePool()
	must(t, k8s.Delete(context.Background(), w.pool()))
	_, err := w.makeToken(k8s)
	must(t, err)
	w.newPool()
	w.reconcilePool()
	w.closed()
	w.deleteTokenSecret() // the garbage collector
	w.reconcilePool()
	w.open()
}

func TestAConflictDoesNotCloseThePool(t *testing.T) {
	w := newWorld(t)
	w.newPool()
	// count stands for the dispatcher, which writes the same status.
	count := func() {
		p := w.pool()
		p.Status.Queued++
		must(t, k8s.Status().Update(context.Background(), p))
	}

	writes := 0
	res, err := w.makeToken(failing{Client: k8s, update: func() error {
		count()
		return nil
	}})
	must(t, err)
	if res.RequeueAfter != time.Second {
		t.Error("requeue after", res.RequeueAfter)
	}
	if err := w.get("p-token", &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a Secret was made although its hash was not written: %v", err)
	}

	_, err = w.makeToken(failing{Client: k8s, update: func() error {
		if writes++; writes == 2 {
			count()
		}
		return nil
	}})
	must(t, err)
	token := w.open()

	status := w.pool().ResourceVersion
	_, err = w.makeToken(failing{Client: k8s, create: func(bool) error { return errDown }})
	if !errors.Is(err, errDown) {
		t.Fatal(err)
	}
	if w.pool().ResourceVersion != status || w.open() != token {
		t.Error("a failed dry run changed the pool")
	}
}
