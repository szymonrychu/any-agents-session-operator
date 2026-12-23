package worker_test

import (
	"context"
	"encoding/json"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// kept is an archive with one saved transcript, made as it is read.
type kept struct {
	worker.Archive
	transcript func() io.Reader
}

func (k kept) Transcript(context.Context, archive.SessionKey) (io.ReadCloser, string, error) {
	return io.NopCloser(k.transcript()), "claude", nil
}

// inbox is a queue with the messages typed into a run.
type inbox struct {
	worker.Queue
	messages  []queue.Message
	delivered *sync.Map
}

func (i inbox) Messages(context.Context, queue.SessionRef) ([]queue.Message, error) {
	return i.messages, nil
}

func (i inbox) MarkDelivered(_ context.Context, id uuid.UUID, _ string) error {
	i.delivered.Store(id, true)
	return nil
}

func typedMessages(n int) (out []queue.Message) {
	for range n {
		out = append(out, queue.Message{ID: uuid.New(), Text: "hi", State: queue.MessagePending, SentRun: 1})
	}
	return out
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

func TestJoinedMessagesAreRecorded(t *testing.T) {
	messages := typedMessages(4)
	var text strings.Builder
	for _, m := range messages {
		// json.Marshal writes six bytes for each of these.
		text.WriteString(strings.Repeat("<", 256<<10) + "\n\n<!-- aaso message: " + m.ID.String() + " -->\n")
	}
	record, err := json.Marshal(map[string]any{"type": "user", "message": map[string]any{"content": text.String()}})
	must(t, err)
	i := inbox{messages: messages, delivered: &sync.Map{}}
	o := worker.Options{Queue: i, Archive: kept{transcript: func() io.Reader { return strings.NewReader(string(record) + "\n") }}}
	_, err = worker.Recover(t.Context(), o, controller.SessionRef{Run: 1})
	must(t, err)
	for n, m := range messages {
		if _, ok := i.delivered.Load(m.ID); !ok {
			t.Errorf("message %d would be typed again", n)
		}
	}
}
