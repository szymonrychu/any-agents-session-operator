package controller_test

import (
	"context"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

func TestAgentAuthRules(t *testing.T) {
	w := newWorld(t)
	secret := map[string]any{"secretKeyRef": map[string]any{"name": "s", "key": "k"}}
	endpoint := func(url string, more ...map[string]any) map[string]any {
		out := map[string]any{"url": url}
		for _, m := range more {
			for k, v := range m {
				out[k] = v
			}
		}
		return map[string]any{"endpoint": out}
	}
	model := func(name string) map[string]any {
		return map[string]any{"models": map[string]any{"default": name}}
	}
	const url = "https://llm.example.com"
	for name, c := range map[string]struct {
		kind string
		spec map[string]any
		ok   bool
	}{
		"subscription":           {"AgentAuth", map[string]any{"subscription": secret}, true},
		"api key":                {"AgentAuth", map[string]any{"apiKey": secret}, true},
		"endpoint with url only": {"AgentAuth", endpoint(url), true},
		"model with a suffix":    {"AgentAuth", endpoint(url, model("team/my-model[1m]")), true},
		"no block":               {"AgentAuth", map[string]any{}, false},
		"two blocks":             {"AgentAuth", map[string]any{"subscription": secret, "apiKey": secret}, false},
		"other header":           {"AgentAuth", endpoint(url, map[string]any{"header": "X-Other"}), false},
		"url with a query":       {"AgentAuth", endpoint(url + "/a?b=c"), false},
		"url with user info":     {"AgentAuth", endpoint("https://u@llm.example.com"), false},
		"model with a dollar":    {"AgentAuth", endpoint(url, model("a$b")), false},
		"model with a space":     {"AgentAuth", endpoint(url, model("a b")), false},
		"agent without authRef":  {"Agent", map[string]any{"harness": map[string]any{"image": "img:1"}}, false},
	} {
		o := &unstructured.Unstructured{Object: map[string]any{"spec": c.spec}}
		o.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind(c.kind))
		o.SetNamespace(w.ns)
		o.SetGenerateName("o-")
		err := k8s.Create(context.Background(), o, client.DryRunAll)
		if c.ok && err != nil || !c.ok && !apierrors.IsInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
		if name == "endpoint with url only" && err == nil {
			if got, _, _ := unstructured.NestedString(o.Object, "spec", "endpoint", "header"); got != "Authorization" {
				t.Errorf("%s: header %q", name, got)
			}
		}
	}
}

func TestTriggerKeyRules(t *testing.T) {
	w := newWorld(t)
	spec := v1alpha1.ScheduleSpec{PoolRef: "p", Schedule: "@daily", StartPrompt: "x", Key: "matrix/owner"}
	create := func(o client.Object) error {
		o.SetNamespace(w.ns)
		o.SetGenerateName("o-")
		return k8s.Create(context.Background(), o, client.DryRunAll)
	}
	must(t, create(&v1alpha1.Schedule{Spec: spec}))
	spec.Reuse = true
	if err := create(&v1alpha1.Schedule{Spec: spec}); !apierrors.IsInvalid(err) {
		t.Errorf("key and reuse: %v", err)
	}
	hook := v1alpha1.WebhookSpec{PoolRef: "p", StartPrompt: "x", Key: "schedule/x"}
	if err := create(&v1alpha1.Webhook{Spec: hook}); !apierrors.IsInvalid(err) {
		t.Errorf("a key of the operator: %v", err)
	}
}

func TestAnAgentFollowsItsAuth(t *testing.T) {
	w := newWorld(t)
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

	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("f"), Spec: v1alpha1.AgentSpec{AuthRef: "later", Harness: v1alpha1.Harness{Image: "img:1"}}})
	w.create(&v1alpha1.SessionPool{ObjectMeta: w.meta("p"), Spec: v1alpha1.SessionPoolSpec{AgentRef: "f", MaxSessions: 1}})

	// accepted waits for the Accepted condition; a refusal must hold why.
	accepted := func(name string, o client.Object, conditions *[]metav1.Condition, status metav1.ConditionStatus, why string) {
		t.Helper()
		eventually(t, name+" "+string(status)+" "+why, func() bool {
			if w.get(name, o) != nil {
				return false
			}
			c := meta.FindStatusCondition(*conditions, v1alpha1.ConditionAccepted)
			return c != nil && c.Status == status && strings.Contains(c.Message, why)
		})
	}
	agent, pool, auth := &v1alpha1.Agent{}, &v1alpha1.SessionPool{}, &v1alpha1.AgentAuth{}
	accepted("f", agent, &agent.Status.Conditions, metav1.ConditionFalse, "authRef: ")
	accepted("p", pool, &pool.Status.Conditions, metav1.ConditionFalse, `AgentAuth "later" of Agent "f" is missing`)

	secret := v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}
	w.create(&v1alpha1.AgentAuth{ObjectMeta: w.meta("later"), Spec: v1alpha1.AgentAuthSpec{Subscription: &secret}})
	accepted("f", agent, &agent.Status.Conditions, metav1.ConditionTrue, "")
	accepted("p", pool, &pool.Status.Conditions, metav1.ConditionTrue, "")
	want := &v1alpha1.AgentLogin{Host: "api.anthropic.com", Port: 443,
		Paths: []string{"/v1/messages", "/v1/messages/*"}, Header: "Authorization"}
	if !reflect.DeepEqual(agent.Status.Login, want) {
		t.Errorf("login %+v", agent.Status.Login)
	}

	must(t, w.get("later", auth))
	auth.Spec = v1alpha1.AgentAuthSpec{Endpoint: &v1alpha1.AuthEndpoint{URL: "http://llm"}}
	must(t, k8s.Update(context.Background(), auth))
	accepted("later", auth, &auth.Status.Conditions, metav1.ConditionFalse, "spec.endpoint.url")
	accepted("f", agent, &agent.Status.Conditions, metav1.ConditionFalse, "authRef: ")
	if agent.Status.Login != nil {
		t.Errorf("login kept: %+v", agent.Status.Login)
	}

	w.create(&v1alpha1.AgentHttpEgress{ObjectMeta: w.meta("own"), Spec: v1alpha1.HttpEgressSpec{
		Rules: []v1alpha1.EgressRule{{Host: "api.anthropic.com"}}}})
	must(t, w.get("later", auth))
	auth.Spec = v1alpha1.AgentAuthSpec{Subscription: &secret}
	must(t, k8s.Update(context.Background(), auth))
	accepted("f", agent, &agent.Status.Conditions, metav1.ConditionTrue, "")
	agent.Spec.EgressRefs = []v1alpha1.ObjectName{"own"}
	must(t, k8s.Update(context.Background(), agent))
	accepted("f", agent, &agent.Status.Conditions, metav1.ConditionFalse, "is the login host")
}
