package controller_test

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

func TestTheLimitOfAPool(t *testing.T) {
	w := newWorld(t)
	secret := &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}
	pool := func(name string, limit v1alpha1.UsageThreshold) *v1alpha1.SessionPool {
		limit.Enabled = true
		return &v1alpha1.SessionPool{ObjectMeta: w.meta(name),
			Spec: v1alpha1.SessionPoolSpec{AgentRef: "f", MaxSessions: 1, MaxUsageThreshold: &limit}}
	}
	for name, o := range map[string]client.Object{
		"monitorUsage with an endpoint": &v1alpha1.AgentAuth{ObjectMeta: w.meta("e"), Spec: v1alpha1.AgentAuthSpec{
			MonitorUsage: true, Endpoint: &v1alpha1.AuthEndpoint{URL: "https://llm.example.com"}}},
		"5h above 100": pool("q", v1alpha1.UsageThreshold{FiveHour: ptr.To[int32](101)}),
		"cost of 0":    pool("q", v1alpha1.UsageThreshold{Cost: ptr.To(0.0)}),
	} {
		if err := k8s.Create(context.Background(), o, client.DryRunAll); !apierrors.IsInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	must(t, err)
	must(t, controller.SetupConditions(mgr, map[string]string{"app": "operator"}, false))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		must(t, <-done)
	}()

	w.create(&v1alpha1.AgentAuth{ObjectMeta: w.meta("login"), Spec: v1alpha1.AgentAuthSpec{MonitorUsage: true, Subscription: secret}})
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("f"), Spec: v1alpha1.AgentSpec{AuthRef: "login", Harness: v1alpha1.Harness{Image: "img:1"}}})
	w.create(pool("p", v1alpha1.UsageThreshold{Cost: ptr.To(25.5)}))
	accepted := func(status metav1.ConditionStatus, message string) {
		t.Helper()
		eventually(t, "the pool "+string(status)+" "+message, func() bool {
			p := &v1alpha1.SessionPool{}
			if w.get("p", p) != nil {
				return false
			}
			c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionAccepted)
			return c != nil && c.Status == status && c.Message == message
		})
	}
	accepted(metav1.ConditionFalse, `maxUsageThreshold.cost: AgentAuth "login" is a subscription, it has 5h and weekly`)

	auth := &v1alpha1.AgentAuth{}
	must(t, w.get("login", auth))
	// A patch: the conditions of the AgentAuth are written meanwhile.
	before := client.MergeFrom(auth.DeepCopy())
	auth.Spec = v1alpha1.AgentAuthSpec{MonitorUsage: true, APIKey: secret}
	must(t, k8s.Patch(context.Background(), auth, before))
	accepted(metav1.ConditionTrue, "")
}
