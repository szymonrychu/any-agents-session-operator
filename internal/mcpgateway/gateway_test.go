package mcpgateway

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

func TestForwardedCall(t *testing.T) {
	h := newHarness(t)
	args := `{"big":123456789012345678901234567890,"dec":0.1000000000000000000001,"exp":1E400,"text":"zażółć 😀 <&> \u0000"}`
	h.mcp = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", "a=b")
		w.Header().Set("Www-Authenticate", "Bearer")
		w.Header().Set("Mcp-Session-Id", "s1")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"content":[]}}`)
	}
	res := h.post(`{"params":{"arguments":`+args+`,"name":"items"},"method":"tools/call","id":1,"jsonrpc":"2.0"}`,
		"Cookie", "c=d", "X-Forwarded-For", "1.2.3.4", "Mcp-Session-Id", "s1", "Mcp-Param-Region", "eu")
	if res.status != http.StatusOK || res.header.Get("Set-Cookie") != "" || res.header.Get("Www-Authenticate") != "" ||
		res.header.Get("Mcp-Session-Id") != "s1" || !strings.Contains(res.body, `"content"`) {
		t.Fatalf("answer %+v", res)
	}
	got := h.requests()
	if len(got) != 1 {
		t.Fatalf("%d requests", len(got))
	}
	sent, err := decode(got[0].body)
	if err != nil {
		t.Fatal(err)
	}
	params := sent["params"].(map[string]any)
	want, _ := decode([]byte(args))
	a, _ := encode(params["arguments"].(map[string]any))
	b, _ := encode(want)
	if params["name"] != "list_items" || string(a) != string(b) || !strings.Contains(string(a), "123456789012345678901234567890") {
		t.Errorf("sent %s", got[0].body)
	}
	header := got[0].header
	if header.Get("Authorization") != "" || header.Get("Cookie") != "" || header.Get("X-Forwarded-For") != "" ||
		header.Get("X-Static") != "yes" || header.Get("Mcp-Method") != "tools/call" || header.Get("Mcp-Name") != "list_items" ||
		header.Get("Mcp-Session-Id") != "s1" || header.Get("Mcp-Param-Region") != "eu" {
		t.Errorf("headers %v", header)
	}
}

const listResult = `"result":{"tools":[{"name":"list_items","description":"a"},{"name":"list_notes","description":"b"},` +
	`{"name":"delete_note"},{"name":"items"}],"nextCursor":"2","Tools":[{"name":"delete_note"}]}`

// offered are the names and descriptions of the tool list in one message.
func offered(t *testing.T, message string) []string {
	t.Helper()
	var m struct {
		Result struct {
			Tools      []v1alpha1.McpTool
			NextCursor string
		}
	}
	if err := json.Unmarshal([]byte(message), &m); err != nil {
		t.Fatalf("%q: %v", message, err)
	}
	var out []string
	for _, tool := range m.Result.Tools {
		out = append(out, tool.Name+":"+tool.Description)
	}
	return out
}

func dataLines(body string) []string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if d, ok := strings.CutPrefix(line, "data: "); ok {
			out = append(out, d)
		}
	}
	return out
}

func TestToolList(t *testing.T) {
	want := []string{"items:a", "list_notes:Lists the notes."}
	list := `{"jsonrpc":"2.0","id":7,"method":"tools/list"}`
	answer := `{"jsonrpc":"2.0","id":7,` + listResult + `}`

	t.Run("json", func(t *testing.T) {
		h := newHarness(t)
		h.answer("application/json", answer)
		res := h.post(list)
		if got := offered(t, res.body); !slices.Equal(got, want) || strings.Contains(res.body, "delete_note") {
			t.Errorf("%v from %s", got, res.body)
		}
	})
	// The client may end lines with CR alone, so a line hidden behind one must not get through.
	for name, stream := range map[string]string{
		"stream":   "event: message\nid: 1\ndata: " + answer + "\n\n",
		"CR lines": "\ufeff: hi\rid: 1\rdata: " + answer + "\r\r",
		"hidden":   "data: " + answer + "\rdata:\n\n",
		"server request first": `data: {"jsonrpc":"2.0","id":7,"method":"roots/list"}` + "\r\n\r\ndata: " +
			answer + "\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.answer("text/event-stream", stream)
			res := h.post(list)
			if strings.Contains(res.body, "delete_note") {
				t.Fatalf("leaked: %q", res.body)
			}
			data := dataLines(res.body)
			if got := offered(t, data[len(data)-1]); !slices.Equal(got, want) {
				t.Errorf("%v from %q", got, res.body)
			}
		})
	}
	// A list the client did not ask for on this stream is filtered all the same.
	t.Run("get stream", func(t *testing.T) {
		h := newHarness(t)
		h.answer("text/event-stream", "data: "+answer+"\n\ndata: ["+answer+"]\n\nevent: other\ndata: "+answer+"\n\n")
		res := h.do(http.MethodGet, Path+"notes", nil)
		data := dataLines(res.body)
		if len(data) != 1 || strings.Contains(res.body, "delete_note") || !slices.Equal(offered(t, data[0]), want) {
			t.Errorf("%q", res.body)
		}
	})
	for name, c := range map[string]struct{ contentType, body string }{
		"duplicate keys":      {"application/json", `{"jsonrpc":"2.0","id":7,"result":{"tools":[]},"result":{"tools":[{"name":"delete_note"}]}}`},
		"not json":            {"text/plain", answer},
		"batch":               {"application/json", "[" + answer + "]"},
		"odd tools":           {"application/json", `{"jsonrpc":"2.0","id":7,"result":{"tools":{"delete_note":{}}}}`},
		"no tools":            {"application/json", `{"jsonrpc":"2.0","id":7,"result":{"Tools":[{"name":"delete_note"}]}}`},
		"event without tools": {"text/event-stream", `data: {"jsonrpc":"2.0","id":7,"result":["delete_note"]}` + "\n\n"},
	} {
		t.Run("unreadable "+name, func(t *testing.T) {
			h := newHarness(t)
			h.answer(c.contentType, c.body)
			res := h.post(list)
			if strings.Contains(res.body, "delete_note") || !strings.Contains(res.body, errAnswer.Error()) {
				t.Errorf("%q", res.body)
			}
		})
	}
}

func TestStreamEndsWithTheClient(t *testing.T) {
	h := newHarness(t)
	gone := make(chan struct{})
	h.mcp = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`+"\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(gone)
	}
	req, _ := http.NewRequest(http.MethodGet, h.url+Path+"notes", nil)
	req.Header.Set("Authorization", "Bearer "+h.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.Contains(line, "list_changed") {
		t.Fatalf("%q %v", line, err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	<-gone
}

func TestShutdownDoesNotCutADelete(t *testing.T) {
	h := newHarness(t)
	h.mcp = func(w http.ResponseWriter, r *http.Request) {
		h.gateway.Close()
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second): // what a cut would take to arrive
			w.WriteHeader(http.StatusAccepted)
		}
	}
	if res := h.do(http.MethodDelete, Path+"notes", nil); res.status != http.StatusAccepted {
		t.Errorf("%d %s", res.status, res.body)
	}
}

func TestChangedListAppliesAtOnce(t *testing.T) {
	h := newHarness(t)
	h.post(toolCall("items"))
	h.update("helper", &v1alpha1.Agent{}, func(o client.Object) {
		o.(*v1alpha1.Agent).Spec.McpServerRefs[0].AllowedTools = names()
	}, false)
	res := h.post(toolCall("items"))
	if len(h.requests()) != 1 || !strings.Contains(res.body, "tool not allowed") {
		t.Errorf("%d requests, %s", len(h.requests()), res.body)
	}
}

func TestRefusedByTheGateway(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*v1alpha1.McpServerSpec)
		want   string
	}{
		"missing secret": {func(s *v1alpha1.McpServerSpec) {
			s.Headers = []v1alpha1.McpHeader{{Name: "X-Key", SecretRef: &v1alpha1.SecretKeyRef{Name: "s", Key: "k"}}}
		}, errLogin},
		"login over plain http": {func(s *v1alpha1.McpServerSpec) {
			s.URL = "http://mcp.example.com/mcp"
			s.Auth = &v1alpha1.McpAuth{Token: &v1alpha1.McpTokenAuth{SecretRef: v1alpha1.SecretKeyRef{Name: "s", Key: "k"}}}
		}, errPlainLogin.Error()},
		"unlisted namespace": {func(s *v1alpha1.McpServerSpec) { s.URL = "http://api.other.svc/mcp" }, "cannot be reached"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.update("notes", &v1alpha1.AgentMcpServer{}, func(o client.Object) { c.change(&o.(*v1alpha1.AgentMcpServer).Spec) }, false)
			res := h.post(toolCall("items"))
			if res.status != http.StatusOK || !strings.Contains(res.body, c.want) || len(h.requests()) != 0 {
				t.Errorf("%+v, %d requests", res, len(h.requests()))
			}
		})
	}
	t.Run("redirect", func(t *testing.T) {
		h := newHarness(t)
		h.mcp = func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/elsewhere", http.StatusFound) }
		res := h.post(toolCall("items"))
		if !strings.Contains(res.body, "redirects") || res.header.Get("Location") != "" || len(h.requests()) != 1 {
			t.Errorf("%+v, %d requests", res, len(h.requests()))
		}
	})
}

func TestServerURL(t *testing.T) {
	listed := map[string]bool{"tools": true}
	for address, ok := range map[string]bool{
		"http://a.tools.svc:8080/mcp":             true,
		"http://a.tools.svc.cluster.local/mcp":    true,
		"https://mcp.example.com/mcp":             true,
		"http://a.other.svc/mcp":                  false,
		"http://a.other.svc.cluster.local/mcp":    false,
		"http://a.other.svc.cluster.local./mcp":   false,
		"http://10-0-0-1.other.pod.cluster.local": false,
		"http://kubernetes/mcp":                   false,
		"http://127.0.0.1/mcp":                    false,
		"http://[::1]/mcp":                        false,
		"http://A.other.SVC/mcp":                  false,
		"http://u:p@a.tools.svc/mcp":              false,
	} {
		_, err := serverURL(&v1alpha1.AgentMcpServer{Spec: v1alpha1.McpServerSpec{URL: address}}, listed)
		if (err == nil) != ok {
			t.Errorf("%s: %v", address, err)
		}
	}
}

func TestCredentialOverHTTP(t *testing.T) {
	ref := v1alpha1.SecretKeyRef{Name: "s", Key: "k"}
	for name, spec := range map[string]v1alpha1.McpServerSpec{
		"auth":          {Auth: &v1alpha1.McpAuth{Token: &v1alpha1.McpTokenAuth{SecretRef: ref}}},
		"secret header": {Headers: []v1alpha1.McpHeader{{Name: "X-Key", SecretRef: &ref}}},
	} {
		for address, ok := range map[string]bool{
			"http://mcp.example.com/mcp":           false,
			"http://a.tools/mcp":                   false,
			"https://mcp.example.com/mcp":          true,
			"http://a.tools.svc/mcp":               true,
			"http://a.tools.svc.cluster.local/mcp": true,
		} {
			spec.URL = address
			if _, err := serverURL(&v1alpha1.AgentMcpServer{Spec: spec}, nil); (err == nil) != ok {
				t.Errorf("%s to %s: %v", name, address, err)
			}
		}
	}
}

func TestPolicy(t *testing.T) {
	spec := func(tool, name string) v1alpha1.McpToolOverrideSpec {
		return v1alpha1.McpToolOverrideSpec{Tool: v1alpha1.ToolName(tool), Name: v1alpha1.ToolName(name), Description: "d"}
	}
	known := []string{"a", "b", "c"}
	for name, c := range map[string]struct {
		ref       v1alpha1.McpServerRef
		overrides []v1alpha1.McpToolOverrideSpec
		known     []string
		// calls maps a name the agent sends to the server tool it reaches, "" when refused.
		calls map[string]string
	}{
		"no lists":          {calls: map[string]string{"a": "a", "new": "new", "a b": "", "": ""}},
		"empty allow":       {ref: v1alpha1.McpServerRef{AllowedTools: names()}, calls: map[string]string{"a": ""}},
		"allow and deny":    {ref: v1alpha1.McpServerRef{AllowedTools: names("a", "b"), DeniedTools: []v1alpha1.ToolName{"b"}}, calls: map[string]string{"a": "a", "b": "", "c": "", "A": ""}},
		"deny ignores case": {ref: v1alpha1.McpServerRef{DeniedTools: []v1alpha1.ToolName{"a"}}, calls: map[string]string{"A": "", "c": "c"}},
		"rename": {ref: v1alpha1.McpServerRef{AllowedTools: names("a")}, overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "x")},
			calls: map[string]string{"x": "a", "a": "", "A": "", "X": ""}},
		"rename of a denied tool": {ref: v1alpha1.McpServerRef{DeniedTools: []v1alpha1.ToolName{"a"}}, overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "x")},
			calls: map[string]string{"x": "", "a": ""}},
		"name in use":             {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "b")}, known: known, calls: map[string]string{"a": "", "b": "b"}},
		"two for one tool":        {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "x"), spec("a", "y")}, known: known, calls: map[string]string{"a": "", "x": "", "y": "", "b": "b"}},
		"one name for two":        {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "x"), spec("b", "x")}, known: known, calls: map[string]string{"a": "", "b": "", "x": "", "c": "c"}},
		"swap":                    {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "b"), spec("b", "a")}, calls: map[string]string{"a": "", "b": ""}},
		"description only":        {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "")}, known: known, calls: map[string]string{"a": "a"}},
		"a tool the server lacks": {overrides: []v1alpha1.McpToolOverrideSpec{spec("gone", "x")}, known: known, calls: map[string]string{"x": "", "gone": "", "a": "a"}},
		"unknown, not listed":     {overrides: []v1alpha1.McpToolOverrideSpec{spec("a", "x")}, calls: map[string]string{"x": "a", "a": ""}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPolicy(c.ref, c.overrides, c.known)
			for sent, want := range c.calls {
				tool, ok := p.call(sent)
				if !ok {
					tool = ""
				}
				if tool != want {
					t.Errorf("call(%q) = %q, want %q", sent, tool, want)
				}
			}
		})
	}
}

// slowSecrets holds every read back until released.
type slowSecrets struct {
	client.Client
	in, release chan struct{}
	once        sync.Once
}

func (s *slowSecrets) Get(ctx context.Context, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	s.once.Do(func() { close(s.in) })
	<-s.release
	return s.Client.Get(ctx, k, o, opts...)
}

func TestDeniedWhileTheLoginWaits(t *testing.T) {
	h := newHarness(t)
	in, release := make(chan struct{}), make(chan struct{})
	h.update("notes", &v1alpha1.AgentMcpServer{}, func(o client.Object) {
		s := o.(*v1alpha1.AgentMcpServer)
		s.Spec.Headers = append(s.Spec.Headers, v1alpha1.McpHeader{Name: "X-Key", SecretRef: ref("token")})
	}, false)
	h.gateway.logins.kube = &slowSecrets{Client: fakeKube(t, adminSecret("sessions")), in: in, release: release}
	done := make(chan response)
	go func() { done <- h.post(toolCall("items")) }()
	<-in
	h.update("helper", &v1alpha1.Agent{}, func(o client.Object) {
		o.(*v1alpha1.Agent).Spec.McpServerRefs[0].DeniedTools = []v1alpha1.ToolName{"list_items"}
	}, false)
	close(release)
	if res := <-done; !strings.Contains(res.body, "tool not allowed") || len(h.requests()) != 0 {
		t.Errorf("%s, %d requests", res.body, len(h.requests()))
	}
}

func TestConfiguredHeaderWins(t *testing.T) {
	h := newHarness(t)
	h.update("notes", &v1alpha1.AgentMcpServer{}, func(o client.Object) {
		o.(*v1alpha1.AgentMcpServer).Spec.Headers = []v1alpha1.McpHeader{{Name: "Mcp-Param-Region", Value: "configured"}}
	}, false)
	h.post(toolCall("items"), "Mcp-Param-Region", "asked")
	if got := h.requests(); len(got) != 1 || got[0].header.Get("Mcp-Param-Region") != "configured" {
		t.Errorf("%+v", got)
	}
}
