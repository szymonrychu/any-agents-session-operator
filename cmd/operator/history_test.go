package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

type noRuns struct{ queue.Queue }

func (noRuns) ListRuns(context.Context, queue.RunFilter) ([]queue.Run, error) { return nil, nil }

// The history has few places and needs no token, so a request that declares a body and stays
// silent must not hold one. drained is what waits for such a body.
func TestSilentBodiesHoldNoHistoryPlace(t *testing.T) {
	srv := httptest.NewServer(drained((&api.Server{Queue: noRuns{}}).Handler()))
	defer srv.Close()
	for i := range 8 {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if err := conn.SetDeadline(time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		declared := "Content-Length: 100"
		if i%2 == 1 {
			declared = "Transfer-Encoding: chunked"
		}
		if _, err := io.WriteString(conn, "GET /v1/history HTTP/1.1\r\nHost: api\r\n"+declared+"\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil || res.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: %v %v", declared, res, err)
		}
	}
	client := &http.Client{Timeout: time.Minute}
	res, err := client.Get(srv.URL + "/v1/history")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
}
