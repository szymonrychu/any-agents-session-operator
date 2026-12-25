package mcpgateway

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestLargeAnswers(t *testing.T) {
	h := newHarness(t)
	answered := func(want string) {
		t.Helper()
		if res := h.post(toolCall("items")); res.status != http.StatusOK || !strings.Contains(res.body, want) {
			t.Errorf("status %d, %.200s", res.status, res.body)
		}
	}
	// An ordinary large answer passes, one of countless tiny values or too large does not.
	h.answer("application/json", `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"`+
		strings.Repeat("a", maxAnswer-200)+`"}]}}`)
	answered(`"content"`)
	h.answer("application/json", `{"jsonrpc":"2.0","id":1,"result":{"a":[`+strings.Repeat("{},", maxItems)+`{}]}}`)
	answered(errTooMany.Error() + mayHaveRun)
	h.answer("application/json", strings.Repeat(" ", maxAnswer+1))
	answered(errAnswer.Error() + mayHaveRun)
	h.answer("text/event-stream", "data: "+strings.Repeat("a", maxEvent)+"\n\n")
	answered(errAnswer.Error() + mayHaveRun)
}

// gated is an MCP server that answers nothing until released, and discards what it gets.
type gated struct {
	arrived chan struct{}
	release chan struct{}
}

func newGated(t *testing.T, h *harness, expect int, answer func(http.ResponseWriter)) *gated {
	t.Helper()
	g := &gated{arrived: make(chan struct{}, expect), release: make(chan struct{})}
	h.gateway.client.Transport = serve(t, map[string]http.HandlerFunc{
		"fake.tools.svc": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			g.arrived <- struct{}{}
			<-g.release
			answer(w)
		},
	})
	return g
}

func empty(w http.ResponseWriter) {
	reply(w, "application/json", `{"jsonrpc":"2.0","id":1,"result":{}}`)
}

// Calls that wait for a slow tool hold no more than the share of their Session.
func TestWaitingCallsAreBounded(t *testing.T) {
	const calls, fit = 20, sessionRequests / maxRequest
	h := newHarness(t)
	h.gateway.wait = 10 * time.Millisecond
	server := newGated(t, h, calls, empty)
	body := rawCall(`{"name":"items","arguments":{"a":"` + strings.Repeat("a", maxRequest-200) + `"}}`)
	status := make(chan int, calls)
	for range calls {
		go func() { status <- h.post(body).status }()
	}
	// The refused ones come back while the others still wait.
	for range calls - fit {
		if got := <-status; got != http.StatusServiceUnavailable {
			t.Errorf("status %d", got)
		}
	}
	for range fit {
		<-server.arrived
	}
	close(server.release)
	for range fit {
		if got := <-status; got != http.StatusOK {
			t.Errorf("status %d", got)
		}
	}
	if high := h.gateway.requests.high.Load(); high > sessionRequests || h.gateway.requests.held.Load() != 0 {
		t.Errorf("held %d at most, %d now", high, h.gateway.requests.held.Load())
	}
}

// A Session has only so many calls in flight, streams included.
func TestCallsPerSession(t *testing.T) {
	h := newHarness(t)
	server := newGated(t, h, sessionCalls, empty)
	done := make(chan int, sessionCalls)
	for range sessionCalls {
		go func() { done <- h.do(http.MethodGet, Path+"notes", nil).status }()
	}
	for range sessionCalls {
		<-server.arrived
	}
	if res := h.post(toolCall("items")); res.status != http.StatusServiceUnavailable {
		t.Errorf("one more: %+v", res)
	}
	if n := testutil.ToFloat64(h.gateway.Requests.WithLabelValues(http.MethodPost, "session_limit")); n != 1 {
		t.Errorf("%v at the session limit", n)
	}
	close(server.release)
	for range sessionCalls {
		<-done
	}
}

// A full pool shows in the gauge, and what it refuses counts as busy.
func TestFullPool(t *testing.T) {
	h := newHarness(t)
	h.gateway.wait = 10 * time.Millisecond
	release, err := h.gateway.requests.take(t.Context(), 0, requestPool)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if res := h.post(toolCall("items")); res.status != http.StatusServiceUnavailable {
		t.Errorf("%+v", res)
	}
	if n := testutil.ToFloat64(h.gateway.Requests.WithLabelValues(http.MethodPost, "busy")); n != 1 {
		t.Errorf("%v busy", n)
	}
	want := `
# HELP aaso_mcp_gateway_pool_used_ratio Used share of a memory pool of the gateway.
# TYPE aaso_mcp_gateway_pool_used_ratio gauge
aaso_mcp_gateway_pool_used_ratio{pool="answers"} 0
aaso_mcp_gateway_pool_used_ratio{pool="decoding"} 0
aaso_mcp_gateway_pool_used_ratio{pool="requests"} 1
`
	if err := testutil.CollectAndCompare(h.gateway.PoolUsed, strings.NewReader(want)); err != nil {
		t.Error(err)
	}
}

// An answer that does not end is given up, an idle stream is not.
func TestAnswerThatDoesNotEnd(t *testing.T) {
	for name, c := range map[string]struct{ contentType, start string }{
		"json":  {"application/json", `{"jsonrpc":"2.0",`},
		"event": {"text/event-stream", "data: {\n"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.gateway.finish = 50 * time.Millisecond
			h.mcp = func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", c.contentType)
				_, _ = io.WriteString(w, c.start)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}
			if res := h.post(toolCall("items")); !strings.Contains(res.body, errSlow.Error()+mayHaveRun) {
				t.Errorf("%+v", res)
			}
		})
	}
}
