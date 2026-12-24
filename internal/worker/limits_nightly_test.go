//go:build nightly

package worker_test

import (
	"runtime"
	"slices"
	"testing"
	"time"
)

func TestAFailingArchiveHoldsOnlyItsRun(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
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

func heap() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}
