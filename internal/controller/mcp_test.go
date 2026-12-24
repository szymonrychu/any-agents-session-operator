package controller_test

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// An unset allowedTools allows every tool and an empty one none: the API server must keep them
// apart.
func TestAllowedToolsKeepsEmptyApartFromUnset(t *testing.T) {
	w := newWorld(t)
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("lists"), Spec: v1alpha1.AgentSpec{
		AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}, McpServerRefs: []v1alpha1.McpServerRef{
			{Name: "all"}, {Name: "none", AllowedTools: &[]v1alpha1.ToolName{}},
		},
	}})
	got := &v1alpha1.Agent{}
	must(t, w.get("lists", got))
	refs := got.Spec.McpServerRefs
	if refs[0].AllowedTools != nil || refs[1].AllowedTools == nil || len(*refs[1].AllowedTools) != 0 {
		t.Errorf("%+v", refs)
	}
}

func TestMcpObjectRules(t *testing.T) {
	w := newWorld(t)
	ref := map[string]any{"name": "s", "key": "k"}
	oidc := func(grant string, more ...string) map[string]any {
		out := map[string]any{"grant": grant, "tokenURL": "https://auth.example.com/token", "clientID": "c"}
		for _, field := range more {
			out[field] = ref
		}
		return map[string]any{"oidc": out}
	}
	token := map[string]any{"token": map[string]any{"secretRef": ref}}
	header := func(name string, fields ...string) []any {
		out := map[string]any{"name": name}
		for _, field := range fields {
			if field == "value" {
				out[field] = "v"
			} else {
				out[field] = ref
			}
		}
		return []any{out}
	}
	server := func(auth map[string]any, headers []any) map[string]any {
		out := map[string]any{"url": "https://mcp.example.com/mcp"}
		if auth != nil {
			out["auth"] = auth
		}
		if headers != nil {
			out["headers"] = headers
		}
		return out
	}
	for name, c := range map[string]struct {
		kind string
		spec map[string]any
		ok   bool
	}{
		"token":                    {"AgentMcpServer", server(token, header("X-Name", "value")), true},
		"client credentials":       {"AgentMcpServer", server(oidc("ClientCredentials", "clientSecretRef"), nil), true},
		"refresh token":            {"AgentMcpServer", server(oidc("RefreshToken", "refreshTokenRef"), nil), true},
		"authorization, no auth":   {"AgentMcpServer", server(nil, header("Authorization", "secretRef")), true},
		"no kind of auth":          {"AgentMcpServer", server(map[string]any{}, nil), false},
		"two kinds of auth":        {"AgentMcpServer", server(map[string]any{"token": token["token"], "oidc": oidc("RefreshToken", "refreshTokenRef")["oidc"]}, nil), false},
		"no refresh token":         {"AgentMcpServer", server(oidc("RefreshToken"), nil), false},
		"a needless refresh token": {"AgentMcpServer", server(oidc("ClientCredentials", "clientSecretRef", "refreshTokenRef"), nil), false},
		"no client secret":         {"AgentMcpServer", server(oidc("ClientCredentials"), nil), false},
		"header without a value":   {"AgentMcpServer", server(nil, header("X-Name")), false},
		"header with both":         {"AgentMcpServer", server(nil, header("X-Name", "value", "secretRef")), false},
		"authorization with auth":  {"AgentMcpServer", server(token, header("authorization", "value")), false},
		"override of nothing":      {"AgentMcpServerToolOverride", map[string]any{"mcpServerRef": "s", "tool": "t"}, false},
		"override":                 {"AgentMcpServerToolOverride", map[string]any{"mcpServerRef": "s", "tool": "t", "name": "n"}, true},
	} {
		o := &unstructured.Unstructured{Object: map[string]any{"spec": c.spec}}
		o.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind(c.kind))
		o.SetNamespace(w.ns)
		o.SetGenerateName("o-")
		err := k8s.Create(context.Background(), o, client.DryRunAll)
		if c.ok && err != nil || !c.ok && !apierrors.IsInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The gateway key is made for each run and goes with it. The server needs no Service to be found.
func TestEachRunHasItsOwnGatewayKey(t *testing.T) {
	w := newWorld(t)
	w.rec.Gateway = render.Gateway{Service: "gw", Port: 8080, Key: []byte("0123456789abcdef0123456789abcdef")}
	w.create(&v1alpha1.AgentMcpServer{ObjectMeta: w.meta("docs"), Spec: v1alpha1.McpServerSpec{URL: "http://docs.elsewhere.svc:8080/mcp"}})
	agent := &v1alpha1.Agent{}
	must(t, w.get("a", agent))
	agent.Spec.McpServerRefs = []v1alpha1.McpServerRef{{Name: "docs"}}
	must(t, k8s.Update(context.Background(), agent))
	w.newSession("s")
	keys := func() []metav1.ObjectMeta {
		var secrets corev1.SecretList
		must(t, k8s.List(context.Background(), &secrets, client.InNamespace(w.ns)))
		var out []metav1.ObjectMeta
		for _, s := range secrets.Items {
			if strings.HasSuffix(s.Name, render.SuffixMCPKey) {
				out = append(out, s.ObjectMeta)
			}
		}
		return out
	}
	for _, run := range []string{"s-1", "s-2"} {
		w.slots.grant(run)
		w.reconcile("s")
		got := keys()
		if len(got) != 1 || got[0].Name != w.real(run)+render.SuffixMCPKey || !metav1.IsControlledBy(&got[0], w.session("s")) {
			t.Fatalf("%s: %+v, %+v", run, got, w.session("s").Status)
		}
		w.endJob(run, true)
		w.reconcile("s")
	}
}
