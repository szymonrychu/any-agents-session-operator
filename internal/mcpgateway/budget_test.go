package mcpgateway

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

// costly is the most expensive message of the size: as many one member objects as are accepted,
// padded with one long string.
func costly(size int) string {
	items := strings.TrimSuffix(strings.Repeat(`{"":0},`, maxItems/2-10), ",")
	return `[` + items + `,"` + strings.Repeat("a", size-len(items)-200) + `"]`
}

// peakHeap runs f and returns the largest heap seen meanwhile, in MiB.
func peakHeap(f func()) uint64 {
	runtime.GC()
	stop, out := make(chan struct{}), make(chan uint64)
	go func() {
		var top uint64
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			top = max(top, m.HeapInuse)
			select {
			case <-stop:
				out <- top
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	f()
	close(stop)
	return <-out >> 20
}

// The worst of all three pools at once, against the 1Gi limit of the chart: the request pool
// full with calls that wait, costly requests and costly answers, whole and streamed. Nothing may
// be refused: what is sent is waited for.
func TestMemory(t *testing.T) {
	const at, limit = 8, 768
	// As the binary sets it from the limit of the container.
	old := debug.SetMemoryLimit(1 << 30 / 10 * 9)
	t.Cleanup(func() { debug.SetMemoryLimit(old) })

	h := newHarness(t, append(objects(), session("two", "uid-two", "helper", v1alpha1.PhaseRunning))...)
	h.gateway.wait = 0
	answer := `{"jsonrpc":"2.0","id":1,"result":{"structuredContent":` + costly(maxAnswer-200) + `}}`
	arrived, release := make(chan struct{}, at), make(chan struct{})
	var streamed atomic.Int64
	h.gateway.client.Transport = serve(t, map[string]http.HandlerFunc{"fake.tools.svc": func(w http.ResponseWriter, r *http.Request) {
		// Read here, so the body does not stay while the call waits.
		waits := func() bool {
			body, _ := io.ReadAll(r.Body)
			return bytes.Contains(body, []byte("waits"))
		}()
		switch {
		case waits:
			arrived <- struct{}{}
			<-release
			empty(w)
		case streamed.Add(1)%2 == 0:
			w.Header().Set("Content-Type", "text/event-stream")
			for _, part := range []string{"data: ", answer, "\n\n"} {
				_, _ = io.WriteString(w, part)
			}
		default:
			reply(w, "application/json", answer)
		}
	}})
	request := rawCall(`{"name":"items","arguments":{"a":` + costly(maxRequest-200) + `}}`)
	waiting := rawCall(`{"name":"items","arguments":{"a":"waits` + strings.Repeat("a", maxRequest-200) + `"}}`)
	other := "Bearer " + mcpkey.Sign(testKey, mcpkey.Claims{Namespace: "sessions", Session: "two", UID: "uid-two", Run: 2})

	peak := peakHeap(func() {
		var held, wg sync.WaitGroup
		for range at {
			held.Go(func() {
				if res := h.do(http.MethodPost, Path+"notes", strings.NewReader(waiting), "Authorization", other); res.status != http.StatusOK {
					t.Errorf("waiting: %+v", res)
				}
			})
		}
		for range at {
			<-arrived
		}
		for _, body := range []string{request, toolCall("items")} {
			for range at {
				wg.Go(func() {
					if res := h.post(body); res.status != http.StatusOK || !strings.Contains(res.body, `"structuredContent"`) {
						t.Errorf("status %d, %.200s", res.status, res.body)
					}
				})
			}
		}
		wg.Wait()
		close(release)
		held.Wait()
	})
	t.Logf("%d waiting and %d costly requests of 4 MiB and %d costly answers of 8 MiB: peak heap %d MiB", at, at, 2*at, peak)
	if peak > limit {
		t.Errorf("%d MiB", peak)
	}
}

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

// A request that finds no share is refused before it is sent.
func TestBusy(t *testing.T) {
	h := newHarness(t)
	h.gateway.requests, h.gateway.wait = newPool(minShare), 10*time.Millisecond
	release, err := h.gateway.requests.take(context.Background(), 0, minShare)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	res := h.post(toolCall("items"))
	if res.status != http.StatusServiceUnavailable || len(h.requests()) != 0 {
		t.Errorf("%+v, %d requests", res, len(h.requests()))
	}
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

// Answers that arrive together, more than the pools hold, are all passed on.
func TestAnswersArrivingTogether(t *testing.T) {
	const calls = 30
	h := newHarness(t)
	h.gateway.wait = 0
	answer := `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"` + strings.Repeat("a", maxAnswer-200) + `"}]}}`
	server := newGated(t, h, calls, func(w http.ResponseWriter) { reply(w, "application/json", answer) })
	body := make(chan string, calls)
	for range calls {
		go func() { body <- h.post(toolCall("items")).body }()
	}
	for range calls {
		<-server.arrived
	}
	close(server.release)
	for range calls {
		if got := <-body; !strings.Contains(got, `"content"`) {
			t.Errorf("%.200s", got)
		}
	}
	if a, d := h.gateway.answers.high.Load(), h.gateway.decoding.high.Load(); a > answerPool || d > decodePool {
		t.Errorf("held %d of answers and %d of decoding at most", a, d)
	}
}

// Events of countless empty data lines take one buffer each.
func TestEmptyDataLines(t *testing.T) {
	const streams = 6
	h := newHarness(t)
	h.answer("text/event-stream", strings.Repeat("data:\n", maxAnswer/6)+"\n")
	before := peakHeap(func() {})
	peak := peakHeap(func() {
		var wg sync.WaitGroup
		for range streams {
			wg.Go(func() { h.do(http.MethodGet, Path+"notes", nil) })
		}
		wg.Wait()
	})
	// The answer of the fake server is in the heap too, once.
	if peak > before+256 {
		t.Errorf("%d MiB over %d MiB", peak-before, before)
	}
	if high := h.gateway.answers.high.Load(); high > answerPool || h.gateway.answers.held.Load() != 0 {
		t.Errorf("held %d", high)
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
	close(server.release)
	for range sessionCalls {
		<-done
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

// The idle GET streams of as many servers as an Agent may have leave room for calls.
func TestIdleStreamsLeaveRoom(t *testing.T) {
	const servers = 32
	h := newHarness(t)
	open := make(chan struct{}, servers)
	h.mcp = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			open <- struct{}{}
			<-r.Context().Done()
			return
		}
		empty(w)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for range servers {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url+Path+"notes", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+h.token)
		wg.Go(func() {
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		})
	}
	for range servers {
		<-open
	}
	if res := h.post(toolCall("items")); res.status != http.StatusOK {
		t.Errorf("%+v", res)
	}
}

func TestLongLineWithoutColon(t *testing.T) {
	h := newHarness(t)
	h.answer("text/event-stream", strings.Repeat("a", smallEvent+1)+"\n\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"after\"}\n\n")
	if res := h.do(http.MethodGet, Path+"notes", nil); !strings.Contains(res.body, "after") {
		t.Errorf("%+v", res)
	}
}
