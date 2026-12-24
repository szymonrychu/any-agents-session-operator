package api_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// post sends the headers of a message of size bytes and no body; status reads the next answer.
func (h *harness) post(token string, size int) (conn net.Conn, status func() int) {
	h.t.Helper()
	conn, err := (&net.Dialer{}).DialContext(h.t.Context(), "tcp", strings.TrimPrefix(h.url, "http://"))
	check(h.t, err)
	h.t.Cleanup(func() { _ = conn.Close() })
	check(h.t, conn.SetDeadline(time.Now().Add(time.Minute)))
	_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: api\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n",
		messagesURL, token, size)
	check(h.t, err)
	answers := bufio.NewReader(conn)
	return conn, func() int {
		h.t.Helper()
		res, err := http.ReadResponse(answers, nil)
		check(h.t, err)
		_, err = io.Copy(io.Discard, res.Body)
		check(h.t, err)
		return res.StatusCode
	}
}

// The API holds a body in memory to decode it, so bodies are bounded and read after the login.
func TestLargeBodies(t *testing.T) {
	h := newHarness(t)
	const size = 2 << 20

	// 100 Continue is sent at the first read of the body: the handler reads none for a token
	// that opens nothing. The server of cmd/operator still reads it before the answer (drained).
	if _, status := h.post("nobody", size); status() != 404 {
		t.Fatal("the body of an unknown token was asked for")
	}

	var last net.Conn
	var lastStatus func() int
	hold := func(token string) {
		t.Helper()
		for range 4 {
			conn, status := h.post(token, size)
			if got := status(); got != 100 {
				t.Fatalf("held: %d", got)
			}
			last, lastStatus = conn, status
		}
	}
	// One pool has half of the room: the other pool and the admin still get through.
	hold("pool-a")
	if _, status := h.post("pool-a", size); status() != 503 {
		t.Fatal("a pool got more than its share")
	}
	h.want(202, "pool-b", "POST", messagesURL, toPool("b", "1"))
	h.want(202, adminToken, "POST", messagesURL, toPool("b", "2"))
	hold("pool-b")
	if got := h.want(503, adminToken, "POST", messagesURL, toPool("a", "1")); got["error"] != "too_many_requests" {
		t.Fatalf("one more: %v", got)
	}
	h.want(200, "", "GET", "/healthz", nil)
	h.want(200, adminToken, "GET", "/v1/sessions", nil)

	message, err := json.Marshal(toPool("b", "held"))
	check(t, err)
	_, err = fmt.Fprintf(last, "%s%s", message, strings.Repeat(" ", size-len(message)))
	check(t, err)
	if got := lastStatus(); got != 202 {
		t.Fatalf("held, sent: %d", got)
	}
	h.want(202, adminToken, "POST", messagesURL, toPool("a", "1"))
}
