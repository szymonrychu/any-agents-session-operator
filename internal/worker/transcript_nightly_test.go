//go:build nightly

package worker_test

import (
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func TestHostileTranscriptsStayInBounds(t *testing.T) {
	const under = 8<<20 - 1024
	two := func(one func() io.Reader) func() io.Reader {
		return func() io.Reader { return io.MultiReader(one(), one()) }
	}
	for name, transcript := range map[string]func() io.Reader{
		"many objects": func() io.Reader { return line(`{"aaso":[`, "{},", 16<<20, "{}]}") },
		"blanks":       func() io.Reader { return line("", " ", 64<<20, "aaso") },
		// One line each: the race detector is slow on millions of blocks and markers.
		"many blocks": func() io.Reader {
			return line(`{"type":"user","message":{"content":[`, "{},", under, `{"type":"text","text":"aaso"}]}}`)
		},
		"one escaped text": two(func() io.Reader {
			return line(`{"type":"user","message":{"content":"aaso`, `\n`, under, `"}}`)
		}),
		"one escaped block": two(func() io.Reader {
			return line(`{"type":"user","message":{"content":[{"type":"text","text":"aaso`, `\n`, under, `"}]}}`)
		}),
		"many markers": func() io.Reader {
			return line(`{"type":"user","message":{"content":"`, "<!--aaso message:x-->", under, `"}}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			o := worker.Options{Queue: inbox{messages: typedMessages(1), delivered: &sync.Map{}}, Archive: kept{transcript: transcript}}
			before := heap()
			stop, peak := make(chan struct{}), make(chan int64)
			go func() {
				var most int64
				var m runtime.MemStats
				for {
					runtime.ReadMemStats(&m)
					most = max(most, int64(m.HeapAlloc))
					select {
					case <-stop:
						peak <- most
						return
					case <-time.After(5 * time.Millisecond):
					}
				}
			}()
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					if _, err := worker.Recover(t.Context(), o, controller.SessionRef{Run: 1}); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			close(stop)
			grew := <-peak - before
			t.Logf("four readers: %d MiB of extra heap", grew>>20)
			if grew > 200<<20 {
				t.Errorf("heap grew by %d MiB", grew>>20)
			}
		})
	}
}

// cycle repeats unit up to n bytes.
type cycle struct {
	unit    string
	n, seen int
}

func (c *cycle) Read(p []byte) (int, error) {
	if c.seen >= c.n {
		return 0, io.EOF
	}
	p = p[:min(len(p), c.n-c.seen)]
	for i := 0; i < len(p); {
		copied := copy(p[i:], c.unit[(c.seen+i)%len(c.unit):])
		i += copied
	}
	c.seen += len(p)
	return len(p), nil
}

// line is head, unit repeated over about n bytes, and tail.
func line(head, unit string, n int, tail string) io.Reader {
	return io.MultiReader(strings.NewReader(head), &cycle{unit: unit, n: n / len(unit) * len(unit)}, strings.NewReader(tail+"\n"))
}
