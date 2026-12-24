package controller_test

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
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
