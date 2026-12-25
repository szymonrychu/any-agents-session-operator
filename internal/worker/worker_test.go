package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/util/retry"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

func (w *world) poolStatus(name string) (queued, running int32) {
	var p v1alpha1.SessionPool
	if err := w.get(name, &p); err != nil {
		return -1, -1
	}
	return p.Status.Queued, p.Status.Running
}

func TestEventsRunOneAfterTheOther(t *testing.T) {
	w := newWorld(t)
	p := w.pool("p", 1)
	one, two := w.enqueue(p, "one"), w.enqueue(p, "two")
	w.operate()

	w.eventually("the counts", func() bool {
		queued, running := w.poolStatus("p")
		return queued == 1 && running == 1
	})
	w.eventually("both", func() bool {
		return w.over(name(one)) && w.over(name(two))
	})
	if !slices.Equal(w.done(name(one)), []string{"one"}) || !slices.Equal(w.done(name(two)), []string{"two"}) {
		t.Errorf("processed %v %v", w.done(name(one)), w.done(name(two)))
	}
	if peak, jobs, _ := w.ran(); peak != 1 || len(jobs) != 2 || !strings.HasPrefix(jobs[0], name(one)) {
		t.Errorf("peak %d, jobs %v", peak, jobs)
	}
	if got := w.archive.completed(name(one)); !slices.Equal(got, []int{1}) {
		t.Errorf("completed runs %v", got)
	}
	types, transcript, _ := w.archive.saved(name(one))
	if !slices.Contains(types, "turn.completed") || !slices.Contains(types, "run.closing") || transcript != "one\n" {
		t.Errorf("saved %v %q", types, transcript)
	}
	w.eventually("empty counts", func() bool {
		queued, running := w.poolStatus("p")
		return queued == 0 && running == 0 && w.claimed() == 0
	})
	w.clean()
}

func TestAPoolNeverExceedsItsSize(t *testing.T) {
	w := newWorld(t)
	p := w.pool("p", 2)
	var items []queue.Item
	for _, prompt := range []string{"1", "2", "3", "4"} {
		items = append(items, w.enqueue(p, prompt))
	}
	w.operate()
	w.eventually("all four", func() bool {
		return !slices.ContainsFunc(items, func(i queue.Item) bool { return !w.over(name(i)) })
	})
	if peak, jobs, _ := w.ran(); peak != 2 || len(jobs) != 4 {
		t.Errorf("peak %d, jobs %v", peak, jobs)
	}
	w.clean()
}

func TestCrashBetweenClaimAndCreate(t *testing.T) {
	w := newWorld(t)
	p := w.pool("p", 1)
	// An event of a pool that is gone is dropped and blocks nothing.
	gone := w.enqueue(queue.PoolRef{Namespace: w.ns, Name: "gone"}, "lost")
	one := w.enqueue(p, "one")
	claimed, err := w.queue.Claim(context.Background(), queue.Limits{Pools: map[queue.PoolRef]int{p: 1}})
	must(t, err)
	for claimed.ID != one.ID {
		claimed, err = w.queue.Claim(context.Background(), queue.Limits{Pools: map[queue.PoolRef]int{p: 1}})
		must(t, err)
	}
	w.operate()
	w.eventually("the session", func() bool { return w.over(name(one)) })
	if _, jobs, _ := w.ran(); !slices.Equal(w.done(name(one)), []string{"one"}) || len(jobs) != 1 {
		t.Errorf("processed %v, jobs %v", w.done(name(one)), jobs)
	}
	w.eventually("the lost event", func() bool {
		i, err := w.queue.Get(context.Background(), gone.ID)
		return err == nil && i.State == queue.StateRemoved && i.Reason == "pool_deleted"
	})
}

func TestRestartKeepsTheRunningSession(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	stop := w.operate()
	w.eventually("the first turn", func() bool {
		types, _, _ := w.archive.saved(name(one))
		return slices.Contains(types, "turn.completed")
	})
	stop()
	w.send(name(one), "m1", "two")
	two := w.enqueue(p, "three")
	w.operate()

	w.eventually("the message", func() bool {
		types, transcript, _ := w.archive.saved(name(one))
		return transcript == "one\ntwo\n" && len(types) == 5
	})
	if _, jobs, _ := w.ran(); len(jobs) != 1 || w.claimed() != 1 || w.session(name(two)).Phase == v1alpha1.PhaseRunning {
		t.Fatalf("jobs %v, claimed %d", jobs, w.claimed())
	}
	w.pod(name(one)).exit()
	w.eventually("the next", func() bool { return len(w.done(name(two))) == 1 })
	w.clean()
}

func TestEventsAreSavedDuringATurn(t *testing.T) {
	w := newWorld(t)
	p := w.pool("p", 1)
	one := w.enqueue(p, "long one")
	w.operate()
	w.eventually("the events of the unfinished turn", func() bool {
		types, _, _ := w.archive.saved(name(one))
		return slices.Contains(types, "turn.started")
	})
	if got := w.archive.completed(name(one)); len(got) != 0 {
		t.Errorf("a running run is closed: %v", got)
	}
}

// Removing what a Session created by hand waits for ends it.
func TestRemovingAQueuedItemFinishesItsSession(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1)
	blocker := w.enqueue(p, "blocker")
	w.operate()
	w.eventually("the blocker", func() bool { return len(w.done(name(blocker))) == 1 })
	// Held, so that what its status says can be read before it is deleted.
	hand := &v1alpha1.Session{ObjectMeta: w.meta("hand"), Spec: v1alpha1.SessionSpec{AgentRef: "a", PoolRef: "p", Prompt: "by hand"}}
	hand.Finalizers = []string{"test/hold"}
	w.create(hand)
	remove := func() {
		var id queue.Item
		w.eventually("the queued item", func() bool {
			items, err := w.queue.Active(context.Background())
			must(t, err)
			for _, i := range items {
				if i.Session.Name == "hand" && i.State == queue.StateQueued {
					id = i
					return true
				}
			}
			return false
		})
		must(t, w.queue.Remove(context.Background(), id.ID))
	}
	remove()
	w.eventually("finished", func() bool { return w.session("hand").Phase == v1alpha1.PhaseFinished })
	if got := w.session("hand"); got.Message != "removed from the queue" || got.Run != 0 {
		t.Errorf("%+v", got)
	}

	// A removed Session has ended: it takes no message.
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: "hand"}, "m1", "first",
		queue.LaneRegular, queue.Trigger{}, queue.Log{})
	if !errors.Is(err, queue.ErrNotFound) {
		t.Errorf("a message to a removed Session: %v", err)
	}
}

// A slash or shell command leaves no marker in the transcript: one that may have reached a pod is not
// sent to the next one.
func TestACommandOfUnknownFateIsNotRepeated(t *testing.T) {
	for _, command := range []string{"/compact", "!echo x"} {
		t.Run(command, func(t *testing.T) { commandNotRepeated(t, command) })
	}
}

func commandNotRepeated(t *testing.T, command string) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) { o.ContinueBackoff = 100 * time.Millisecond }
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning && len(w.done(name(one))) == 1 })
	first := w.pod(name(one))
	first.mu.Lock()
	first.loseNext = true
	first.mu.Unlock()
	w.send(name(one), "m1", command)
	w.eventually("the state", func() bool {
		messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: name(one)})
		must(t, err)
		return len(messages) == 2 && messages[1].State == queue.MessageUnconfirmed
	})
	if got := w.done(name(one)); !slices.Equal(got, []string{"one", command}) {
		t.Errorf("processed %v", got)
	}
	w.eventually("the continued run", func() bool { return w.session(name(one)).Run == 2 })
	time.Sleep(500 * time.Millisecond)
	if got := w.done(name(one)); !slices.Equal(got, []string{"one", command}) {
		t.Errorf("repeated: %v", got)
	}
}

func TestAMessageLostInACrashRunsAgain(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) { o.ContinueBackoff = 100 * time.Millisecond }
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning && len(w.done(name(one))) == 1 })
	// claude has not recorded it when the pod dies.
	w.send(name(one), "m1", "slow here")
	w.eventually("typed", func() bool { return len(w.given(name(one))) == 2 && w.pod(name(one)).heard() })
	w.pod(name(one)).crash()
	// The operator says that the run was cut before it gives the message again.
	w.eventually("the message again", func() bool {
		return w.session(name(one)).Run == 2 && slices.Equal(w.given(name(one)), []string{"note", "slow here"})
	})
}

// The last transcript is not given up on because one read and one upload failed.
func TestTheFinalTranscriptIsRetried(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("the first turn", func() bool {
		types, transcript, _ := w.archive.saved(name(one))
		return slices.Contains(types, "turn.completed") && transcript == "one\n" && w.session(name(one)).Phase == v1alpha1.PhaseRunning
	})
	w.archive.mu.Lock()
	// The archive being slow must not make the transcript wait for the events.
	w.archive.failPuts, w.archive.slow = 5, time.Second
	w.archive.mu.Unlock()
	w.send(name(one), "m1", "two")
	w.eventually("the second turn", func() bool { return len(w.done(name(one))) == 2 })
	w.pod(name(one)).exit()
	w.eventually("the saved history", func() bool {
		_, transcript, _ := w.archive.saved(name(one))
		// The run is recorded, and the Session deleted, only once the last history is saved.
		return transcript == "one\ntwo\n" && w.over(name(one))
	})
}

func TestAPodThatBreaksTheProtocolIsGivenUp(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning && len(w.done(name(one))) == 1 })
	w.pod(name(one)).violate()
	w.eventually("given up", func() bool { return w.over(name(one)) && w.claimed() == 0 })
	if got := w.runsOf(name(one))[0]; got.Reason != "aborted" || !strings.Contains(got.Message, "protocol violation") {
		t.Errorf("%+v", got)
	}
	if _, jobs, _ := w.ran(); len(jobs) != 1 {
		t.Errorf("jobs %v", jobs)
	}
}

func TestSessionsGetTheRoomsOfTheirPool(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	w.options = func(o *worker.Options) {
		o.Chat = render.Gateway{Service: "aaso-chat", Port: 8070, Key: []byte("0123456789abcdef0123456789abcdef")}
	}
	w.create(&v1alpha1.AgentsChat{ObjectMeta: w.meta("feature")})
	rooms := []v1alpha1.ChatRef{{Name: "feature", AllowRoomMessages: true}}
	p := w.pool("p", 2, func(p *v1alpha1.SessionPool) { p.Spec.ChatRefs, p.Spec.Description = rooms, "reviews" })
	one := w.enqueue(p, "one")
	w.operate()
	spec := func(i queue.Item) v1alpha1.SessionSpec {
		var s v1alpha1.Session
		_ = w.get(name(i), &s)
		return s.Spec
	}
	w.eventually("the session", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning })

	must(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var now v1alpha1.SessionPool
		if err := w.get("p", &now); err != nil {
			return err
		}
		now.Spec.ChatRefs, now.Spec.Description = nil, "tests"
		return k8s.Update(context.Background(), &now)
	}))
	// The next Session shows that the operator has seen the change.
	two := w.enqueue(p, "two")
	w.eventually("the changed pool", func() bool { return spec(two).Description == "tests" })
	if got := spec(one); !slices.Equal(got.ChatRefs, rooms) || got.Description != "reviews" {
		t.Errorf("%+v", got)
	}
}
