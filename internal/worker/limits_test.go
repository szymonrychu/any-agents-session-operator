package worker_test

import (
	"bytes"
	"encoding/json"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

// publish adds events of the given type, each with a text of size bytes.
func (p *pod) publish(kind string, n, size int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	text := strings.Repeat("a", size)
	for range n {
		p.publishLocked(kind, map[string]any{"text": text})
	}
}

// count of the archived events of a session. It parses none: that takes long for 100 MiB, under
// the lock an append needs. A quote inside a string is escaped, so the key matches no text.
func (a *memory) count(session, kind string) (n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := []byte(`"type":"` + kind + `"`)
	for k, events := range a.events {
		if k.Name != session {
			continue
		}
		for _, e := range events {
			if bytes.Contains(e.Data, key) {
				n++
			}
		}
	}
	return n
}

func heap() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func TestAFailingArchiveHoldsOnlyItsRun(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.operate()
	s, p := w.running("p")
	w.archive.mu.Lock()
	w.archive.down = s
	w.archive.mu.Unlock()
	const n, size = 400, 256 << 10 // 100 MiB
	// The pod's own copy is in the heap from here on.
	p.publish("agent.message", n, size)
	before, sent := heap(), int64(0)
	w.eventually("the stream to stop", func() bool {
		was := sent
		time.Sleep(time.Second)
		sent = p.wrote.Load()
		return sent > 4<<20 && sent == was
	})
	held := heap() - before
	w.archive.mu.Lock()
	most := w.archive.most
	w.archive.mu.Unlock()
	// What left the pod is the chunk, one event and the buffers on the way.
	t.Logf("sent %d, largest append %d, heap grew %d", sent, most, held)
	if sent > 24<<20 || most > 5<<20 {
		t.Errorf("sent %d of %d, largest append %d", sent, n*size, most)
	}
	// Far above that and far below the 100 MiB a run that held everything would take.
	if held > 48<<20 {
		t.Errorf("heap grew by %d", held)
	}

	other := name(w.enqueue(w.pool("q", 1), "task"))
	w.eventually("its turn", func() bool { return slices.Equal(w.done(other), []string{"task"}) })
	w.pod(other).exit()
	w.eventually("another run saved", func() bool { return w.archived(other, "run.ended") && w.pod(other).savedUpTo() > 0 })

	w.archive.mu.Lock()
	w.archive.down = ""
	w.archive.mu.Unlock()
	w.eventually("all of it", func() bool { return w.archive.count(s, "agent.message") == n })
	p.exit()
	w.eventually("the end", func() bool { return p.savedUpTo() > 0 })
	w.clean()
}

func TestARunPastItsLimitKeepsItsTurns(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	w.archive.past = 2 << 30
	w.operate()
	s, p := w.running("p")
	for _, kind := range []string{"agent.message", "user.message", "subagent.started"} {
		p.publish(kind, 1, 1)
	}
	p.publish("turn.completed", 1, 1)
	p.exit()
	w.eventually("the end", func() bool { return p.savedUpTo() > 0 })
	types, _, _ := w.archive.saved(s)
	types = slices.DeleteFunc(types, func(t string) bool { return t == "run.complete" })
	want := []string{"session.started", "turn.started", "turn.completed", "run.closing", "run.ended"}
	if !slices.Equal(types, want) {
		t.Errorf("archived %v", types)
	}
	w.archive.mu.Lock()
	defer w.archive.mu.Unlock()
	var seqs []int
	for k, events := range w.archive.events {
		for _, e := range events {
			var d struct{ Seq int }
			if k.Name == s && json.Unmarshal(e.Data, &d) == nil && d.Seq > 0 {
				seqs = append(seqs, d.Seq)
			}
		}
	}
	if !slices.Equal(seqs, []int{1, 2, 6, 7, 8}) {
		t.Errorf("no gap where events were dropped: %v", seqs)
	}
}

// The listing alone does not say that a run ended: a restarted operator reads its last chunk.
func TestAnArchivedEndIsToldAfterARestart(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	stop := w.operate()
	s, p := w.running("p")
	p.mu.Lock()
	p.deaf = true
	p.mu.Unlock()
	p.exit()
	w.eventually("the end archived", func() bool { return w.archived(s, "run.ended") })
	stop()
	p.mu.Lock()
	p.deaf = false
	p.mu.Unlock()
	w.operate()
	w.eventually("told that it is saved", func() bool { return p.savedUpTo() > 0 })
	w.clean()
}

func TestSubagentFilesAreSaved(t *testing.T) {
	for name, hangs := range map[string]bool{"saved": false, "download hangs": true} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.cluster.idle = time.Hour
			w.options = func(o *worker.Options) { o.SubagentTimeout = time.Second }
			w.operate()
			s, p := w.running("p")
			p.mu.Lock()
			p.subagents, p.hangs = "a tar of files", hangs
			p.mu.Unlock()
			p.exit()
			w.eventually("told that it is saved", func() bool { return p.savedUpTo() > 0 })
			want := "a tar of files"
			if hangs {
				want = ""
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.savedWith != want {
				t.Errorf("%s: archive had %q", s, p.savedWith)
			}
		})
	}
}
