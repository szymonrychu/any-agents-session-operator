package worker_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpserver"
)

// From the events of a pod to the same context in the API and in the MCP tools, while the run
// goes and once it is in the history.
func TestTheContextOfARunIsReadFromTheAPIAndOverMCP(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.operate()
	s, p := w.running("p")
	p.say("subagent.started", map[string]any{"agent_id": "x", "agent_type": "Explore"})
	p.say("agent.usage", map[string]any{"agent_id": "x", "model": "claude-a-1", "context_window": 200000,
		"usage": map[string]any{"input_tokens": 5, "cache_read_tokens": 100}})
	p.uses(300)

	token := filepath.Join(t.TempDir(), "admin")
	must(t, os.WriteFile(token, []byte("admin"), 0o600))
	backend := &api.Server{Client: k8s, Reader: k8s, Queue: w.queue, Archive: w.archive,
		Namespaces: []string{w.ns}, AdminTokenFile: token}
	plain, tools := httptest.NewServer(backend.Handler()), httptest.NewServer(mcpserver.Handler(backend, mcpserver.Commands{}))
	t.Cleanup(plain.Close)
	t.Cleanup(tools.Close)
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: tools.URL, DisableStandaloneSSE: true}, nil)
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	contextOf := func(raw []byte, list string) string {
		var out map[string]any
		must(t, json.Unmarshal(raw, &out))
		if list != "" {
			entries, _ := out[list].([]any)
			if len(entries) == 0 {
				return "null"
			}
			out, _ = entries[0].(map[string]any)
		}
		c, err := json.Marshal(out["context"])
		must(t, err)
		return string(c)
	}
	get := func(path, list string) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, plain.URL+path, nil)
		must(t, err)
		req.Header.Set("Authorization", "Bearer admin")
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		defer func() { _ = res.Body.Close() }()
		var raw json.RawMessage
		must(t, json.NewDecoder(res.Body).Decode(&raw))
		return contextOf(raw, list)
	}
	call := func(tool, list string, args map[string]any) string {
		res, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		must(t, err)
		text := res.Content[0].(*mcp.TextContent).Text
		if res.IsError {
			t.Fatalf("%s: %s", tool, text)
		}
		return contextOf([]byte(text), list)
	}

	want := `{"main":{"compactions":0,"firstTokens":300,"model":"claude-a-1","peakTokens":300,"tokens":300},` +
		`"subagents":[{"compactions":0,"firstTokens":105,"id":"x","model":"claude-a-1","peakTokens":105,` +
		`"tokens":105,"type":"Explore","windowTokens":200000}]}`
	w.eventually("the session tells its context", func() bool {
		return get("/v1/sessions/"+w.ns+"/"+s, "") == want
	})
	one := map[string]any{"namespace": w.ns, "name": s}
	if got := call("session_get", "", one); got != want {
		t.Errorf("session_get %s", got)
	}
	if got := call("session_list", "sessions", map[string]any{}); got != want {
		t.Errorf("session_list %s", got)
	}

	p.say("turn.completed", nil)
	p.exit()
	w.eventually("the run is in the history", func() bool { return len(w.runsOf(s)) == 1 })
	run := w.runsOf(s)[0]
	for name, got := range map[string]string{
		"GET /v1/history":       get("/v1/history", "runs"),
		"GET /v1/history/{run}": get("/v1/history/"+run.UID+"/1", ""),
		"history_list":          call("history_list", "runs", map[string]any{}),
		"history_get":           call("history_get", "", map[string]any{"uid": run.UID, "run": 1}),
	} {
		if got != want {
			t.Errorf("%s: %s", name, got)
		}
	}
}
