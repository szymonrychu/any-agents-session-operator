package mcpgateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

var testKey = []byte(strings.Repeat("k", mcpkey.MinSecretLen))

type received struct {
	method, path, query string
	header              http.Header
	body                []byte
}

type harness struct {
	t       *testing.T
	kube    client.Client
	gateway *Gateway
	url     string // of the gateway
	token   string

	mu   sync.Mutex
	got  []received
	mcp  http.HandlerFunc // what the MCP server answers
	read func(received)   // sees every request of the MCP server
}

func objectMeta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: "sessions", Name: name}
}

func names(n ...v1alpha1.ToolName) *[]v1alpha1.ToolName {
	out := append([]v1alpha1.ToolName{}, n...)
	return &out
}

func override(name, tool, newName, description string) *v1alpha1.AgentMcpServerToolOverride {
	return &v1alpha1.AgentMcpServerToolOverride{ObjectMeta: objectMeta(name), Spec: v1alpha1.McpToolOverrideSpec{
		McpServerRef: "notes", Tool: v1alpha1.ToolName(tool), Name: v1alpha1.ToolName(newName), Description: description,
	}}
}

func session(name, uid, agent string, phase v1alpha1.SessionPhase) *v1alpha1.Session {
	s := &v1alpha1.Session{ObjectMeta: objectMeta(name), Spec: v1alpha1.SessionSpec{AgentRef: v1alpha1.ObjectName(agent)}}
	s.UID = types.UID(uid)
	s.Status.Phase, s.Status.Run = phase, 2
	return s
}

// The default world: the agent "helper" may use every tool of "notes" but delete_note, sees
// list_items as items and is told more about list_notes.
func objects() []client.Object {
	return []client.Object{
		session("one", "uid-one", "helper", v1alpha1.PhaseRunning),
		&v1alpha1.Agent{ObjectMeta: objectMeta("helper"), Spec: v1alpha1.AgentSpec{
			AuthRef:             "auth",
			McpServerRefs:       []v1alpha1.McpServerRef{{Name: "notes", DeniedTools: []v1alpha1.ToolName{"delete_note"}}},
			McpToolOverrideRefs: []v1alpha1.ObjectName{"items", "noteslist"},
		}},
		&v1alpha1.AgentMcpServer{
			ObjectMeta: objectMeta("notes"),
			Spec: v1alpha1.McpServerSpec{
				URL:     "http://fake.tools.svc:8080/mcp",
				Headers: []v1alpha1.McpHeader{{Name: "X-Static", Value: "yes"}},
			},
			Status: v1alpha1.AgentMcpServerStatus{Tools: []string{"list_items", "list_notes", "delete_note"}},
		},
		override("items", "list_items", "items", ""),
		override("noteslist", "list_notes", "", "Lists the notes."),
	}
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	if objs == nil {
		objs = objects()
	}
	h := &harness{t: t}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	h.kube = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.Session{}, &v1alpha1.AgentMcpServer{}).Build()
	for _, o := range objs {
		// The fake client drops the status of what it creates with a status subresource.
		switch v := o.(type) {
		case *v1alpha1.Session:
			status := v.Status
			h.update(v.Name, &v1alpha1.Session{}, func(o client.Object) { o.(*v1alpha1.Session).Status = status }, true)
		case *v1alpha1.AgentMcpServer:
			status := v.Status
			h.update(v.Name, &v1alpha1.AgentMcpServer{}, func(o client.Object) { o.(*v1alpha1.AgentMcpServer).Status = status }, true)
		}
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		got := received{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Clone(), body}
		h.mu.Lock()
		h.got = append(h.got, got)
		answer, read := h.mcp, h.read
		h.mu.Unlock()
		if read != nil {
			read(got)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		if answer != nil {
			answer(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{}}`)
	}))
	t.Cleanup(upstream.Close)
	h.gateway = New(Options{
		Client: h.kube, Direct: h.kube, Key: testKey, ServiceNamespaces: []string{"tools"},
		Transport: &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, upstream.Listener.Addr().String())
		}},
	})
	front := httptest.NewServer(h.gateway)
	t.Cleanup(front.Close)
	t.Cleanup(h.gateway.Close)
	h.url = front.URL
	h.token = mcpkey.Sign(testKey, mcpkey.Claims{Namespace: "sessions", Session: "one", UID: "uid-one", Run: 2})
	return h
}

func (h *harness) update(name string, o client.Object, change func(client.Object), status bool) {
	h.t.Helper()
	ctx := context.Background()
	if err := h.kube.Get(ctx, client.ObjectKey{Namespace: "sessions", Name: name}, o); err != nil {
		h.t.Fatal(err)
	}
	change(o)
	var err error
	if status {
		err = h.kube.Status().Update(ctx, o)
	} else {
		err = h.kube.Update(ctx, o)
	}
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) requests() []received {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]received(nil), h.got...)
}

func (h *harness) answer(contentType, body string) {
	h.mcp = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		_, _ = io.WriteString(w, body)
	}
}

type response struct {
	status int
	header http.Header
	body   string
}

// do sends a request to the gateway with the key of the session; header overrides.
func (h *harness) do(method, path string, body io.Reader, header ...string) response {
	h.t.Helper()
	req, err := http.NewRequest(method, h.url+path, body)
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		h.t.Fatal(err)
	}
	return response{resp.StatusCode, resp.Header, string(out)}
}

func (h *harness) post(body string, header ...string) response {
	h.t.Helper()
	return h.do(http.MethodPost, Path+"notes", strings.NewReader(body), header...)
}

func toolCall(name string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + name + `","arguments":{}}}`
}
