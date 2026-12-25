package api_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

var chatKey = []byte(strings.Repeat("k", mcpkey.MinSecretLen))

// chatPort puts s-a and s-b into the room dev, both in their first run, and serves the port.
// The returned harness calls it.
func chatPort(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	check(t, h.kube.Create(t.Context(), &v1alpha1.AgentsChat{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "dev"}}))
	for _, name := range []string{"s-a", "s-b"} {
		s := h.session(name)
		s.Spec.ChatRefs = []v1alpha1.ChatRef{{Name: "dev", AllowRoomMessages: true}}
		check(t, h.kube.Update(t.Context(), s))
		h.status(name, v1alpha1.PhaseRunning, 1, "")
	}
	srv := httptest.NewServer(h.server.ChatHandler(chatKey))
	t.Cleanup(srv.Close)
	h.url = srv.URL
	return h
}

func claimsOf(name string) mcpkey.Claims {
	return mcpkey.Claims{Namespace: "team", Session: "s-" + name, UID: "uid-" + name, Run: 1}
}

func chatToken(name string) string { return mcpkey.Sign(chatKey, claimsOf(name)) }

func (h *harness) pending(name string) []queue.Message {
	h.t.Helper()
	out, err := h.queue.Pending(h.t.Context(), queue.SessionRef{Namespace: "team", Name: name})
	check(h.t, err)
	return out
}

func TestTheKeyOfTheRun(t *testing.T) {
	h := chatPort(t)
	const path = "/v1/chat/send"
	send := map[string]any{"chat": "dev", "text": "hi", "session": "s-b"}
	changed := func(change func(*mcpkey.Claims)) string {
		c := claimsOf("a")
		change(&c)
		return mcpkey.Sign(chatKey, c)
	}
	// The payload of s-b under the signature of s-a.
	of := func(token string) []string { return strings.Split(token, ".") }
	forged := of(chatToken("a"))[0] + "." + of(chatToken("b"))[1] + "." + of(chatToken("a"))[2]

	refused := func(status int, code, token string) {
		t.Helper()
		if got := h.want(status, token, "POST", path, send); got["error"] != code || got["message"] == "" {
			t.Fatalf("%v, want %s", got, code)
		}
	}
	refused(401, "unauthorized", "")
	refused(401, "unauthorized", mcpkey.Sign([]byte(strings.Repeat("x", mcpkey.MinSecretLen)), claimsOf("a")))
	refused(401, "unauthorized", forged)
	refused(401, "unauthorized", adminToken)
	refused(403, "run_over", changed(func(c *mcpkey.Claims) { c.Run = 0 }))
	refused(403, "run_over", changed(func(c *mcpkey.Claims) { c.UID = "uid-before" }))
	refused(403, "run_over", changed(func(c *mcpkey.Claims) { c.Namespace = "far" }))
	refused(403, "run_over", changed(func(c *mcpkey.Claims) { c.Session = "s-nobody" }))
	h.status("s-a", v1alpha1.PhaseFinished, 1, "")
	refused(403, "run_over", chatToken("a"))
	if got := h.pending("s-b"); len(got) != 0 {
		t.Fatalf("stored %+v", got)
	}

	h.status("s-a", v1alpha1.PhaseRunning, 1, "")
	// The body cannot say who sends.
	h.want(400, chatToken("a"), "POST", path, map[string]any{"chat": "dev", "text": "hi", "session": "s-b", "from": "s-b"})
	out := h.want(200, chatToken("a"), "POST", path, send)
	got := h.pending("s-b")
	if len(got) != 1 || got[0].Trigger.From != "s-a" || got[0].Trigger.ID != out["id"] ||
		!strings.HasPrefix(got[0].Text, "Message from the agent s-a (agent) in the chat dev:\nhi\n") {
		t.Fatalf("pending %+v", got)
	}
}

func TestSendAndReadOverTheChatPort(t *testing.T) {
	h := chatPort(t)
	call := func(status int, name, call string, body any) map[string]any {
		t.Helper()
		return h.want(status, chatToken(name), "POST", "/v1/chat/"+call, body)
	}
	chats := call(200, "a", "members", map[string]any{})["chats"].([]any)
	if len(chats) != 1 || len(chats[0].(map[string]any)["sessions"].([]any)) != 2 {
		t.Fatalf("members %v", chats)
	}
	call(200, "a", "send", map[string]any{"chat": "dev", "text": "one", "room": true})
	call(200, "b", "send", map[string]any{"chat": "dev", "text": "two", "session": "s-a"})

	page := call(200, "a", "history", map[string]any{"chat": "dev", "limit": 1})
	newest := page["messages"].([]any)[0].(map[string]any)
	from, to := newest["from"].(map[string]any), newest["to"].([]any)[0].(map[string]any)
	if newest["text"] != "two" || from["session"] != "s-b" || from["sessionUid"] != "uid-b" || to["session"] != "s-a" {
		t.Fatalf("history %v", page)
	}
	older := call(200, "a", "history", map[string]any{"chat": "dev", "after": page["next"]})
	if m := older["messages"].([]any); len(m) != 1 || m[0].(map[string]any)["text"] != "one" || older["next"] != nil {
		t.Fatalf("older %v", older)
	}

	for _, c := range []struct {
		status     int
		code, call string
		body       any
	}{
		{404, "not_found", "history", map[string]any{"chat": "nope"}},
		{404, "not_found", "send", map[string]any{"chat": "dev", "text": "x", "session": "s-nobody"}},
		{409, "own_session", "send", map[string]any{"chat": "dev", "text": "x", "session": "s-a"}},
		{403, "new_sessions_not_allowed", "send", map[string]any{"chat": "dev", "text": "x", "pool": "a"}},
		{422, "bad_text", "send", map[string]any{"chat": "dev", "room": true}},
		{400, "bad_request", "history", map[string]any{"chat": "dev", "limit": 201}},
		{400, "bad_request", "history", map[string]any{"chat": "dev", "after": "x"}},
		{400, "bad_request", "members", "not json"},
	} {
		if got := call(c.status, "a", c.call, c.body); got["error"] != c.code {
			t.Errorf("%s %v: %v, want %s", c.call, c.body, got, c.code)
		}
	}
}

// A Session that holds its share of the bodies does not stop the others.
func TestTheChatBudgetOfASession(t *testing.T) {
	h := chatPort(t)
	hold := func() int {
		t.Helper()
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(h.url, "http://"))
		check(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		check(t, conn.SetDeadline(time.Now().Add(time.Minute)))
		_, err = fmt.Fprintf(conn, "POST /v1/chat/send HTTP/1.1\r\nHost: api\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n",
			chatToken("a"), 2<<20)
		check(t, err)
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		check(t, err)
		_ = res.Body.Close()
		return res.StatusCode
	}
	for range 4 {
		if got := hold(); got != 100 {
			t.Fatalf("held: %d", got)
		}
	}
	body, err := json.Marshal(map[string]any{})
	check(t, err)
	if got := h.want(503, chatToken("a"), "POST", "/v1/chat/members", string(body)); got["error"] != "too_many_requests" {
		t.Fatalf("over the share: %v", got)
	}
	h.want(200, chatToken("b"), "POST", "/v1/chat/members", string(body))
}

// A call holds its place until its answer is written.
func TestAnAnswerThatIsNotReadKeepsItsPlace(t *testing.T) {
	h := chatPort(t)
	// Small buffers, so that the answer does not fit into them.
	srv := httptest.NewUnstartedServer(h.server.ChatHandler(chatKey))
	srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateNew {
			_ = c.(*net.TCPConn).SetWriteBuffer(4 << 10)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	h.url = srv.URL
	h.want(200, chatToken("b"), "POST", "/v1/chat/send", map[string]any{"chat": "dev", "text": strings.Repeat("a", 250<<10), "room": true})

	open := func(call, headers, body string) (net.Conn, int) {
		t.Helper()
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(h.url, "http://"))
		check(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		check(t, conn.(*net.TCPConn).SetReadBuffer(4<<10))
		check(t, conn.SetDeadline(time.Now().Add(time.Minute)))
		_, err = fmt.Fprintf(conn, "POST /v1/chat/%s HTTP/1.1\r\nHost: api\r\nAuthorization: Bearer %s\r\n%s\r\n%s",
			call, chatToken("a"), headers, body)
		check(t, err)
		// The status line and nothing after it.
		status := make([]byte, len("HTTP/1.1 200"))
		_, err = io.ReadFull(conn, status)
		check(t, err)
		code, err := strconv.Atoi(string(status[9:]))
		check(t, err)
		return conn, code
	}
	// Bodies on the way fill the share of s-a but for one call.
	for _, n := range []int{2 << 20, 2 << 20, 2 << 20, 2<<20 - 256<<10} {
		if _, code := open("send", fmt.Sprintf("Content-Length: %d\r\nExpect: 100-continue\r\n", n), ""); code != 100 {
			t.Fatalf("held: %d", code)
		}
	}
	const body = `{"chat":"dev"}`
	unread, code := open("history", fmt.Sprintf("Content-Length: %d\r\n", len(body)), body)
	if code != 200 {
		t.Fatalf("history: %d", code)
	}
	if got := h.want(503, chatToken("a"), "POST", "/v1/chat/members", "{}"); got["error"] != "too_many_requests" {
		t.Fatalf("over the share: %v", got)
	}
	check(t, unread.Close())
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(10 * time.Millisecond) {
		status, got := h.call(chatToken("a"), "POST", "/v1/chat/members", "{}")
		if status == 200 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the place is still held: %d %v", status, got)
		}
	}
}

func TestChatHistoryDoesNotEscapeTheText(t *testing.T) {
	h := chatPort(t)
	h.want(200, chatToken("b"), "POST", "/v1/chat/send", map[string]any{"chat": "dev", "text": "a < b && c > d", "room": true})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.url+"/v1/chat/history", strings.NewReader(`{"chat":"dev"}`))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+chatToken("a"))
	res, err := http.DefaultClient.Do(req)
	check(t, err)
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	check(t, err)
	if !strings.Contains(string(body), "a < b && c > d") {
		t.Fatalf("history %s", body)
	}
}

func TestTheChatPortServesNothingElse(t *testing.T) {
	h := chatPort(t)
	for _, path := range []string{"/v1/history", "/v1/sessions", "/v1/messages", "/healthz", "/readyz", "/v1/chat/", "/v1/chats"} {
		h.want(404, adminToken, "GET", path, nil)
		h.want(404, chatToken("a"), "POST", path, nil)
	}
}
