package mcpgateway

import (
	"context"
	"net/http"
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

var sessionHeaderValues = map[string]string{
	"X-Aaso-Namespace": "sessions", "X-Aaso-Session": "one", "X-Aaso-Session-Uid": "uid-one",
}

// checkSessionHeaders wants one value of each header, or none of them.
func checkSessionHeaders(t *testing.T, got []received, want bool) {
	t.Helper()
	for _, r := range got {
		for name, value := range sessionHeaderValues {
			var expected []string
			if want {
				expected = []string{value}
			}
			if !slices.Equal(r.header.Values(name), expected) {
				t.Errorf("%s: %s is %q, want %q", r.method, name, r.header.Values(name), expected)
			}
		}
	}
}

func TestSessionHeaders(t *testing.T) {
	forged := []string{"X-Aaso-Namespace", "other", "x-aaso-session", "two", "X-AASO-SESSION-UID", "uid-two"}
	for name, on := range map[string]bool{"on": true, "off": false} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.update("notes", &v1alpha1.AgentMcpServer{}, func(o client.Object) {
				o.(*v1alpha1.AgentMcpServer).Spec.SessionHeaders = on
			}, false)
			h.post(toolCall("items"), forged...)
			h.do(http.MethodGet, Path+"notes", nil, forged...)
			h.do(http.MethodDelete, Path+"notes", nil, forged...)
			got := h.requests()
			if len(got) != 3 {
				t.Fatalf("%d requests", len(got))
			}
			checkSessionHeaders(t, got, on)
		})
	}

	t.Run("after a 401", func(t *testing.T) {
		objs := objects()
		for _, o := range objs {
			if s, ok := o.(*v1alpha1.AgentMcpServer); ok {
				s.Spec.SessionHeaders = true
				s.Spec.Auth = &v1alpha1.McpAuth{Token: &v1alpha1.McpTokenAuth{SecretRef: *ref("token")}}
			}
		}
		h := newHarness(t, append(objs, adminSecret("sessions"))...)
		h.mcp = func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "Bearer t1" {
				setSecret(t, h.kube, "sessions", "token", "t2")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			reply(w, "application/json", `{"jsonrpc":"2.0","id":1,"result":{}}`)
		}
		h.post(toolCall("items"))
		got := h.requests()
		if len(got) != 2 {
			t.Fatalf("%d requests", len(got))
		}
		checkSessionHeaders(t, got, true)
	})

	t.Run("discovery", func(t *testing.T) {
		h := newHarness(t)
		server := &v1alpha1.AgentMcpServer{}
		h.update("notes", server, func(o client.Object) {
			o.(*v1alpha1.AgentMcpServer).Spec.SessionHeaders = true
		}, false)
		h.mcp = (&mcpServer{legacy: true, pages: [][]string{{"read"}}}).ServeHTTP
		if _, err := discoverer(h.gateway).discover(context.Background(), server); err != nil {
			t.Fatal(err)
		}
		got := h.requests()
		if !slices.ContainsFunc(got, func(r received) bool { return r.method == http.MethodDelete }) {
			t.Fatalf("no DELETE in %d requests", len(got))
		}
		checkSessionHeaders(t, got, false)
	})
}

func TestReservedHeaderNames(t *testing.T) {
	ns := namespace(t)
	for name, ok := range map[string]bool{"X-Aaso-Session": false, "x-aaso-other": false, "X-Client": true} {
		err := api.kube.Create(context.Background(), &v1alpha1.AgentMcpServer{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, GenerateName: "s-"},
			Spec: v1alpha1.McpServerSpec{
				URL: "https://mcp.example.com/mcp", Headers: []v1alpha1.McpHeader{{Name: name, Value: "v"}},
			},
		}, client.DryRunAll)
		if ok && err != nil || !ok && !apierrors.IsInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
