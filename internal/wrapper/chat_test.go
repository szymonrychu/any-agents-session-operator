package wrapper

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type chatRequest struct{ method, path, auth, body string }

// chatPort stands for the chat port behind the sidecar; it answers each path with answers[path].
type chatPort struct {
	*httptest.Server
	mu   sync.Mutex
	seen []chatRequest
}

func newChatPort(t *testing.T, answers map[string]struct {
	code int
	body string
}) *chatPort {
	t.Helper()
	p := &chatPort{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		body, _ := io.ReadAll(q.Body)
		p.mu.Lock()
		p.seen = append(p.seen, chatRequest{q.Method, q.URL.Path, q.Header.Get("Authorization"), string(body)})
		p.mu.Unlock()
		a := answers[q.URL.Path]
		w.WriteHeader(a.code)
		_, _ = io.WriteString(w, a.body)
	}))
	t.Cleanup(p.Close)
	return p
}

func (p *chatPort) requests() []chatRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.seen)
}

func withChat(url string) func(*Config) {
	return func(c *Config) { c.ChatURL = url + "/v1/chat/" }
}

// toolsOf lists the server "session" claude was given.
func toolsOf(t *testing.T, g *rig) []*mcp.Tool {
	t.Helper()
	argv, _ := g.fakeLog("start")[0]["argv"].([]any)
	i := slices.Index(argv, any("--mcp-config"))
	if i < 0 || i+1 >= len(argv) {
		t.Fatalf("argv = %v", argv)
	}
	var file struct {
		Servers map[string]struct{ URL string } `json:"mcpServers"`
	}
	b, err := os.ReadFile(fmt.Sprint(argv[i+1]))
	if err == nil {
		err = json.Unmarshal(b, &file)
	}
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(ctx,
		&mcp.StreamableClientTransport{Endpoint: file.Servers["session"].URL, DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	out, err := client.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out.Tools
}

func TestChatTools(t *testing.T) {
	const (
		members = `{"chats":[{"name":"feature-x","sessions":[],"pools":[]}]}`
		sent    = `{"id":"m-1","sessions":["reviewer-1"]}`
		history = `{"messages":[],"next":"c"}`
		ended   = "no such session in this chat, it may have ended"
	)
	port := newChatPort(t, map[string]struct {
		code int
		body string
	}{
		"/v1/chat/members": {200, members},
		"/v1/chat/send":    {200, sent},
		"/v1/chat/history": {404, `{"error":"not_found","message":"` + ended + `"}`},
	})
	g := newRig(t, scripted(t,
		turnOf("^go",
			call("chat_members", map[string]any{}),
			call("chat_send", map[string]any{"chat": "feature-x", "text": "look at it", "pool": "reviewers"}),
			call("chat_history", map[string]any{"chat": "feature-x", "limit": 5, "after": "c"})),
		turnOf("^gone", call("chat_members", map[string]any{"chat": "feature-x"}))),
		withChat(port.URL))
	ev := g.events("")
	g.start("go")
	ev.wait(t, "completed", typed("turn.completed"))

	var names []string
	for _, tool := range toolsOf(t, g) {
		names = append(names, tool.Name)
		if tool.Meta["anthropic/alwaysLoad"] != true {
			t.Errorf("%s: meta %v", tool.Name, tool.Meta)
		}
	}
	slices.Sort(names)
	if want := []string{"chat_history", "chat_members", "chat_send"}; !slices.Equal(names, want) {
		t.Errorf("tools = %v", names)
	}

	want := []struct{ path, body string }{
		{"/v1/chat/members", `{}`},
		{"/v1/chat/send", `{"chat":"feature-x","pool":"reviewers","text":"look at it"}`},
		{"/v1/chat/history", `{"after":"c","chat":"feature-x","limit":5}`},
	}
	got := port.requests()
	if len(got) != len(want) {
		t.Fatalf("requests = %v", got)
	}
	for i, w := range want {
		if r := got[i]; r.method != "POST" || r.path != w.path || r.body != w.body ||
			r.auth != "Bearer aaso-egress-placeholder" {
			t.Errorf("request %d = %+v", i, r)
		}
	}
	var results []string
	for _, e := range ev.all() {
		if e.Type == "agent.tool_result" {
			results = append(results, fmt.Sprint(e.Data["is_error"] == true, " ", e.Data["text"]))
		}
	}
	if want := []string{"false " + members, "false " + sent, "true not_found: " + ended}; !slices.Equal(results, want) {
		t.Errorf("results = %q", results)
	}

	port.Close()
	if code, out := g.message("m1", "gone"); code != 202 {
		t.Fatalf("message = %d %v", code, out)
	}
	ev.wait(t, "a tool error", func(e sse) bool {
		text, _ := e.Data["text"].(string)
		return e.Type == "agent.tool_result" && e.Data["is_error"] == true && strings.Contains(text, port.URL)
	})

	both := newRig(t, "", withChat(port.URL), withTools(defaultList))
	ev = both.events("")
	both.start("x")
	ev.wait(t, "completed", typed("turn.completed"))
	if n := len(toolsOf(t, both)); n != 5 {
		t.Errorf("with both: %d tools", n)
	}
}

func TestChatDuringTheHandover(t *testing.T) {
	const sent = `{"id":"m-1","sessions":["planner"]}`
	port := newChatPort(t, map[string]struct {
		code int
		body string
	}{"/v1/chat/send": {200, sent}})
	g := newRig(t, scripted(t, turnOf("Stop now",
		call("chat_send", map[string]any{"chat": "feature-x", "session": "planner", "text": "I have to stop"}),
		map[string]any{"text": "handover written"})),
		withChat(port.URL), func(c *Config) { c.StopMessage, c.StopGrace = stopMessage, 30*time.Second })
	ev := g.events("")
	g.start("go")
	ev.wait(t, "completed", typed("turn.completed"))
	last := g.stopping(ev)
	g.do("POST", "/v1/saved", fmt.Sprintf(`{"seq":%d}`, last.ID))
	if index(ev.all(), result(sent)) < 0 || len(port.requests()) != 1 {
		t.Errorf("requests %v, events %v", port.requests(), ev.all())
	}
}
