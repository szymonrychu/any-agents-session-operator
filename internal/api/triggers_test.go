package api_test

import (
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpserver"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

// keepLog gives both pools history hours: the fake client sets no default.
func (h *harness) keepLog() {
	h.t.Helper()
	for _, name := range []string{"a", "b"} {
		p := &v1alpha1.SessionPool{}
		check(h.t, h.kube.Get(h.t.Context(), types.NamespacedName{Namespace: "team", Name: name}, p))
		p.Spec.HistoryHours = new(int32(72))
		check(h.t, h.kube.Update(h.t.Context(), p))
	}
}

func TestMessagesToAnEndedSession(t *testing.T) {
	h := newHarness(t)
	served := httptest.NewServer(mcpserver.Handler(h.server))
	t.Cleanup(served.Close)
	client, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: served.URL, DisableStandaloneSSE: true}, nil)
	check(t, err)
	t.Cleanup(func() { _ = client.Close() })
	// tool is message_send to a Session: the text of the answer.
	tool := func(name, id string) string {
		res, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: "message_send", Arguments: toSession(name, id)})
		check(t, err)
		return res.Content[0].(*mcp.TextContent).Text
	}
	ended := func(token, pool, name string) {
		t.Helper()
		h.want(404, token, "POST", messagesURL, toSession(name, "new-"+pool))
		if got := h.want(202, token, "POST", messagesURL, toSession(name, "before")); got["duplicate"] != true {
			t.Fatalf("%s: %v", name, got)
		}
		if got := tool(name, "new-mcp"); !strings.Contains(got, "not_found") {
			t.Fatalf("%s: %s", name, got)
		}
		if got := tool(name, "before"); !strings.Contains(got, `"duplicate":true`) {
			t.Fatalf("%s: %s", name, got)
		}
	}
	for _, pool := range []string{"a", "b"} {
		h.want(202, "pool-"+pool, "POST", messagesURL, toSession("s-"+pool, "before"))
	}
	h.want(202, "pool-a", "POST", "/v1/sessions/team/s-a/stop", nil)
	for _, token := range []string{adminToken, "pool-a"} {
		ended(token, "a", "s-a")
	}
	h.want(202, adminToken, "DELETE", "/v1/sessions/team/s-b", nil)
	for _, token := range []string{adminToken, "pool-b"} {
		ended(token, "b", "s-b")
	}

	t.Run("stopped past the API: the object says so before the row does", func(t *testing.T) {
		h := newHarness(t)
		h.want(202, adminToken, "POST", messagesURL, toSession("s-a", "before"))
		s := h.session("s-a")
		s.Spec.Stop = true
		check(t, h.kube.Update(t.Context(), s))
		h.want(404, adminToken, "POST", messagesURL, toSession("s-a", "new"))
		if got := h.want(202, adminToken, "POST", messagesURL, toSession("s-a", "before")); got["duplicate"] != true {
			t.Fatalf("repeated: %v", got)
		}
	})
}

func TestMessagesByKey(t *testing.T) {
	h := newHarness(t)
	h.keepLog()
	keyed := func(id string) map[string]any {
		m := with(with(toPool("a", id), "key", "matrix/owner"), "followupText", "more "+id)
		return with(m, "trigger", map[string]any{"kind": "matrix", "name": "owner", "id": "$" + id, "from": "@anna:example.org"})
	}
	first := h.want(202, "pool-a", "POST", messagesURL, keyed("1"))
	if first["state"] != "queued" || first["item"] == nil || first["session"] != "" || first["trigger"] == nil {
		t.Fatalf("first: %v", first)
	}
	joined := h.want(202, "pool-a", "POST", messagesURL, keyed("2"))
	name, _ := joined["session"].(string)
	if _, ok := joined["item"]; ok || name != "session-"+first["item"].(string) || joined["state"] != "pending" ||
		joined["position"] != 1.0 || joined["trigger"] == nil || joined["trigger"] == first["trigger"] {
		t.Fatalf("joined: %v", joined)
	}
	again := h.want(202, "pool-a", "POST", messagesURL, keyed("2"))
	if again["duplicate"] != true || again["session"] != name || again["trigger"] != joined["trigger"] {
		t.Fatalf("repeated: %v", again)
	}
	pending, err := h.queue.Pending(t.Context(), queue.SessionRef{Namespace: "team", Name: name})
	check(t, err)
	if len(pending) != 1 || pending[0].Text != "more 2" || pending[0].Trigger.Kind != "matrix" ||
		pending[0].Trigger.ID != "$2" || pending[0].Trigger.From != "@anna:example.org" {
		t.Fatalf("message: %+v", pending)
	}

	// Its Session, once the object is there.
	check(t, h.kube.Create(t.Context(), &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name, UID: "uid-keyed"},
		Spec:       v1alpha1.SessionSpec{AgentRef: "agent", PoolRef: "a"},
	}))
	if got := h.want(200, "pool-a", "GET", "/v1/sessions/team/"+name, nil); got["key"] != "matrix/owner" || got["unread"] != 1.0 {
		t.Fatalf("session: %v", got)
	}
	listed := h.want(200, "pool-a", "GET", "/v1/sessions/team/"+name+"/messages", nil)["messages"].([]any)
	if got := listed[0].(map[string]any)["trigger"].(map[string]any); got["kind"] != "matrix" || got["from"] != "@anna:example.org" {
		t.Fatalf("messages: %v", listed)
	}

	long := strings.Repeat("é", 257)
	for _, body := range []map[string]any{
		with(toPool("a", "3"), "key", "webhook/x"),
		with(toPool("a", "3"), "key", "schedule/x"),
		with(toPool("a", "3"), "key", "a\x00b"),
		with(toPool("a", "3"), "key", "a\nb"),
		with(toPool("a", "3"), "key", long),
		with(toPool("a", "3"), "followupText", "more"),
		with(toPool("a", "3"), "trigger", map[string]any{"kind": "webhook"}),
		with(toPool("a", "3"), "trigger", map[string]any{}),
		with(toPool("a", "3"), "trigger", map[string]any{"kind": "matrix", "name": "a\x00b"}),
		with(toPool("a", "3"), "trigger", map[string]any{"kind": "matrix", "id": "a\x00b"}),
		with(toPool("a", "3"), "trigger", map[string]any{"kind": "matrix", "from": long}),
		with(toSession("s-a", "3"), "key", "k"),
		with(toSession("s-a", "3"), "trigger", map[string]any{"kind": "matrix"}),
	} {
		h.want(400, adminToken, "POST", messagesURL, body)
	}
	h.want(422, adminToken, "POST", messagesURL, with(keyed("3"), "followupText", "/exit"))
}

func TestTriggers(t *testing.T) {
	h := newHarness(t)
	h.keepLog()
	one := h.want(202, "pool-a", "POST", messagesURL, toPool("a", "1"))["trigger"].(string)
	two := h.want(202, "pool-a", "POST", messagesURL, toSession("s-a", "2"))["trigger"].(string)
	other := h.want(202, "pool-b", "POST", messagesURL, toPool("b", "3"))["trigger"].(string)
	_, err := h.queue.EnqueueSession(t.Context(), queue.SessionRef{Namespace: "team", Name: "hand"}, "uid-hand",
		queue.PoolRef{}, 0, queue.Trigger{Kind: "resource"}, queue.Log{Hours: 1})
	check(t, err)
	big := strings.Repeat("x", 1<<20)
	webhook := uuid.New()
	check(t, h.queue.LogTrigger(t.Context(), queue.TriggerEntry{
		ID: webhook, Trigger: queue.Trigger{Kind: "webhook", Name: "gh", ID: webhook.String(), At: time.Now()},
		Namespace: "team", Pool: "a", Outcome: queue.OutcomeFiltered,
	}, queue.Log{Hours: 1, Headers: map[string]string{"x-event": "issues"}, Body: []byte("{\"a\":\"<\xff\",\"big\":\"" + big + "\"}")}))

	list := func(token, query string) (ids []string, next string) {
		t.Helper()
		got := h.want(200, token, "GET", "/v1/triggers?"+query, nil)
		for _, v := range got["triggers"].([]any) {
			if _, ok := v.(map[string]any)["event"]; ok {
				t.Fatalf("the list has an event: %v", v)
			}
			ids = append(ids, v.(map[string]any)["id"].(string))
		}
		next, _ = got["next"].(string)
		return ids, next
	}
	all, _ := list(adminToken, "")
	if len(all) != 5 || all[0] != webhook.String() || all[4] != one {
		t.Fatalf("newest first: %v", all)
	}
	hand := all[1]
	for query, want := range map[string][]string{
		"kind=webhook&name=gh":                 {webhook.String()},
		"outcome=sent":                         {two},
		"pool=b":                               {other},
		"sessionUid=uid-a":                     {two},
		"namespace=elsewhere":                  nil,
		"until=2000-01-01T00:00:00Z":           nil,
		"since=2000-01-01T00:00:00Z&limit=200": all,
	} {
		if got, _ := list(adminToken, query); !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", query, got, want)
		}
	}
	var paged []string
	for after := ""; ; {
		ids, next := list(adminToken, "limit=2&after="+after)
		paged = append(paged, ids...)
		if next == "" {
			break
		}
		after = next
	}
	if !slices.Equal(paged, all) {
		t.Fatalf("pages: %v, want %v", paged, all)
	}
	for _, query := range []string{"limit=0", "limit=201", "after=x", "run=-1", "since=today", "name=%00"} {
		h.want(400, adminToken, "GET", "/v1/triggers?"+query, nil)
	}
	if got, _ := list("pool-a", ""); !slices.Equal(got, []string{webhook.String(), two, one}) {
		t.Fatalf("pool a: %v", got)
	}
	if got, _ := list("pool-b", "pool=a"); got != nil {
		t.Fatalf("filter opens another pool: %v", got)
	}
	for token, code := range map[string]int{"": 401, "pool-b": 404, "nobody": 404} {
		h.want(code, token, "GET", "/v1/triggers/"+webhook.String(), nil)
	}
	h.want(401, "", "GET", "/v1/triggers", nil)
	h.want(401, "nobody", "GET", "/v1/triggers", nil)
	h.want(404, "pool-a", "GET", "/v1/triggers/"+hand, nil)
	h.want(404, adminToken, "GET", "/v1/triggers/"+uuid.NewString(), nil)
	h.want(404, adminToken, "GET", "/v1/triggers/x", nil)
	if got := h.want(200, adminToken, "GET", "/v1/triggers/"+hand, nil); got["sessionUid"] != "uid-hand" || got["event"] != nil {
		t.Fatalf("hand: %v", got)
	}
	got := h.want(200, "pool-a", "GET", "/v1/triggers/"+webhook.String(), nil)
	event, _ := got["event"].(map[string]any)
	body, _ := json.Marshal(event["body"])
	var sent struct{ A, Big string }
	check(t, json.Unmarshal(body, &sent))
	if sent.A != "<\ufffd" || sent.Big != big || event["headers"].(map[string]any)["x-event"] != "issues" || got["outcome"] != "filtered" {
		t.Fatalf("event: a=%q, %d bytes, headers %v", sent.A, len(sent.Big), event["headers"])
	}

	check(t, h.queue.RecordRun(t.Context(), queue.Run{
		UID: "uid-hand", Namespace: "team", Session: "hand", Run: 1, Message: "no such image",
	}, 1))
	run := h.want(200, "", "GET", "/v1/history", nil)["runs"].([]any)[0].(map[string]any)
	if run["message"] != "no such image" || run["trigger"].(map[string]any)["kind"] != "resource" {
		t.Fatalf("run: %v", run)
	}

	h.server.Namespaces = []string{"elsewhere"}
	h.want(404, adminToken, "GET", "/v1/triggers/"+webhook.String(), nil)
	if ids, _ := list(adminToken, ""); ids != nil {
		t.Fatalf("not served: %v", ids)
	}
}

func TestAStreamOutlivesItsSession(t *testing.T) {
	h := newHarness(t)
	h.server.Poll = 300 * time.Millisecond // the object is gone before the next look at the archive
	h.status("s-a", v1alpha1.PhaseQueued, 1, "")
	h.archive.add(keyA, 1, 1, 1)
	s := h.follow("", "")
	s.want("1.1")
	h.archive.add(keyA, 1, 2, 3)
	h.archive.complete(keyA, 1)
	check(t, h.kube.Delete(t.Context(), h.session("s-a")))
	s.want("1.2", "1.3", "1.done")
	s.end()
}
