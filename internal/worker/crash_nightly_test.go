//go:build nightly

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

func TestACutRunIsContinuedUpToTheLimit(t *testing.T) {
	w, s, _ := holding(t, 100*time.Millisecond, nil)
	// The first pod dies in the middle of a tool call.
	w.eventually("a turn", func() bool { return len(w.given(s)) == 1 })
	first := w.pod(s)
	first.mu.Lock()
	first.publishLocked("agent.tool_use", map[string]any{"name": "Bash"})
	first.mu.Unlock()
	w.crashRun(s, 1, 1)
	// The prompt is in the saved transcript: only the note goes to the next runs.
	for run := int32(2); run <= 4; run++ {
		w.crashRun(s, run, 1)
		if got := w.given(s); !slices.Equal(got, []string{"note"}) {
			t.Fatalf("run %d got %v", run, got)
		}
	}
	w.eventually("given up", func() bool { return w.gone(s) })
	if got := w.runsOf(s); len(got) != 4 || !strings.Contains(got[0].Message, "limit of Agent spec.maxCrashRestarts is 3") {
		t.Errorf("%+v", got)
	}
	time.Sleep(time.Second)
	if _, jobs, _ := w.ran(); len(jobs) != 4 || w.continued(s) != 3 {
		t.Errorf("jobs %v, %d events", jobs, w.continued(s))
	}
	var event struct {
		Run, Restarts, Limit int
		Reason               string
	}
	if got := w.archive.first(s, "run.continued", &event); got != 2 || event.Run != 2 || event.Restarts != 1 ||
		event.Limit != 3 || event.Reason == "" {
		t.Errorf("event of run %d: %+v", got, event)
	}
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s}, "m", "go on",
		queue.LaneRegular, queue.Trigger{}, queue.Log{})
	if !errors.Is(err, queue.ErrNotFound) {
		t.Errorf("a message to a Session that was given up: %v", err)
	}
	w.clean()
}

// first decodes the first event of a type and returns its run.
func (a *memory) first(name, kind string, into any) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, events := range a.events {
		if k.Name != name {
			continue
		}
		for _, e := range events {
			var d struct{ Type string }
			if json.Unmarshal(e.Data, &d) == nil && d.Type == kind {
				_ = json.Unmarshal(e.Data, into)
				return e.Run
			}
		}
	}
	return 0
}
