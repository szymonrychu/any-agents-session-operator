package worker_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"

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
