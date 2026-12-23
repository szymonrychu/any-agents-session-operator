package mcpgateway

import (
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/semaphore"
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

func TestMemory(t *testing.T) {
	const at, limit = 8, 768 // the chart limits the pod to 1Gi
	together := func(f func()) uint64 {
		return peakHeap(func() {
			var wg sync.WaitGroup
			for range at {
				wg.Go(f)
			}
			wg.Wait()
		})
	}
	answered := func(h *harness, request, want string) func() {
		return func() {
			if res := h.post(request); res.status != http.StatusOK || !strings.Contains(res.body, want) {
				t.Errorf("status %d, %.200s", res.status, res.body)
			}
		}
	}

	h := newHarness(t)
	request := rawCall(`{"name":"items","arguments":{"a":` + costly(maxRequest-200) + `}}`)
	peak := together(answered(h, request, `"result"`))
	t.Logf("%d costly requests of 4 MiB at once: peak heap %d MiB", at, peak)
	if peak > limit {
		t.Errorf("requests: %d MiB", peak)
	}

	h = newHarness(t)
	h.answer("application/json", `{"jsonrpc":"2.0","id":1,"result":{"structuredContent":`+costly(maxAnswer-200)+`}}`)
	peak = together(answered(h, toolCall("items"), `"structuredContent"`))
	t.Logf("%d costly answers of 8 MiB at once: peak heap %d MiB", at, peak)
	if peak > limit {
		t.Errorf("answers: %d MiB", peak)
	}

	// An ordinary large answer passes, one of countless tiny values does not.
	h.answer("application/json", `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"`+
		strings.Repeat("a", maxAnswer-200)+`"}]}}`)
	answered(h, toolCall("items"), `"content"`)()
	h.answer("application/json", `{"jsonrpc":"2.0","id":1,"result":{"a":[`+strings.Repeat("{},", maxItems)+`{}]}}`)
	answered(h, toolCall("items"), errTooMany.Error())()
}

func TestBusy(t *testing.T) {
	h := newHarness(t)
	h.gateway.budget, h.gateway.wait = semaphore.NewWeighted(1), 10*time.Millisecond
	res := h.post(toolCall("items"))
	if res.status != http.StatusServiceUnavailable || len(h.requests()) != 0 {
		t.Errorf("%+v, %d requests", res, len(h.requests()))
	}
}
