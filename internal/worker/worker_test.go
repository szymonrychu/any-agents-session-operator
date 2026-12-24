package worker_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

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
		return w.session(name(one)).Phase == v1alpha1.PhaseFinished && w.session(name(two)).Phase == v1alpha1.PhaseFinished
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
	if got := w.session(name(one)); got.ClaudeSessionID == "" || got.LastActivity == nil {
		t.Errorf("%+v", got)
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
		return !slices.ContainsFunc(items, func(i queue.Item) bool { return w.session(name(i)).Phase != v1alpha1.PhaseFinished })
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
	w.options = func(o *worker.Options) { o.MaxSessions = 1 }
	w.operate()
	w.eventually("the session", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseFinished })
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
	w.cluster.idle = time.Hour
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

func TestARunThatCannotStartFreesItsSlot(t *testing.T) {
	w := newWorld(t)
	w.cluster.broken = "broken"
	w.options = func(o *worker.Options) { o.StartTimeout, o.Backoff = 2*time.Second, 5*time.Second }
	p := w.pool("p", 1)
	broken, ok := w.enqueue(p, "broken"), w.enqueue(p, "ok")
	w.operate()
	w.eventually("the next run", func() bool { return len(w.done(name(ok))) == 1 })
	got := w.session(name(broken))
	if got.Phase != v1alpha1.PhaseFailed || !strings.Contains(got.Message, `secret "absent" not found`) {
		t.Errorf("%+v", got)
	}
	if got := w.archive.completed(name(broken)); !slices.Equal(got, []int{1}) {
		t.Errorf("a run that saved nothing is not closed: %v", got)
	}
	// It waits its backoff out, whatever arrives meanwhile.
	w.send(name(broken), "m", "again")
	w.eventually("one retry", func() bool {
		s := w.session(name(broken))
		return s.Run == 2 && s.Phase == v1alpha1.PhaseFailed
	})
	time.Sleep(time.Second)
	if run := w.session(name(broken)).Run; run != 2 {
		t.Errorf("run %d: a failing session is retried for ever", run)
	}
}

func TestAMessageRacingTheExitRunsOnce(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("the first turn", func() bool { return len(w.done(name(one))) == 1 })
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning })

	first := w.pod(name(one))
	first.mu.Lock()
	first.exitOnNextIn = true
	first.mu.Unlock()
	w.send(name(one), "m1", "raced")
	w.send(name(one), "m2", "/exit")
	w.send(name(one), "m3", "after")

	w.eventually("the resumed run", func() bool { return len(w.done(name(one))) == 3 })
	time.Sleep(500 * time.Millisecond)
	if got := w.done(name(one)); !slices.Equal(got, []string{"one", "raced", "after"}) {
		t.Errorf("processed %v", got)
	}
	claude := w.session(name(one)).ClaudeSessionID
	_, _, starts := w.ran()
	if got := starts[name(one)]; !slices.Equal(got, []string{"|", "|" + claude}) {
		t.Errorf("starts %v", got)
	}
	w.eventually("the history", func() bool {
		_, transcript, _ := w.archive.saved(name(one))
		return transcript == "one\nraced\nafter\n"
	})
	refused, created, err := w.queue.AddMessage(context.Background(),
		queue.SessionRef{Namespace: w.ns, Name: name(one)}, "m2", "/exit", queue.LaneRegular)
	must(t, err)
	if created || refused.State != queue.MessageDelivered || refused.Reason != "blocked_command" {
		t.Errorf("%+v", refused)
	}
	w.clean()
}

func TestCleanupDeletesOnlyWhatTheSessionMade(t *testing.T) {
	w := newWorld(t)
	short := w.pool("short", 1, func(p *v1alpha1.SessionPool) {
		p.Spec.TTLAfterLastActivity.Duration = 2 * time.Second
		p.Spec.HistoryHours = ptr.To[int32](0) // with history the events of a run outlive it
		p.Spec.Mounts = []v1alpha1.Mount{{Name: "work", MountPath: "/workspace", Template: &v1alpha1.VolumeTemplate{Size: resource.MustParse("1Gi")}}}
	})
	long := w.pool("long", 1)
	kept, gone := w.enqueue(long, "kept"), w.enqueue(short, "gone")
	// Someone's volume that claims to be the Session's.
	foreign := &corev1.PersistentVolumeClaim{ObjectMeta: w.meta("foreign"), Spec: corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
	}}
	foreign.Labels = map[string]string{render.LabelCreatedBy: name(gone)}
	w.create(foreign)
	w.operate()

	w.eventually("the finished run", func() bool { return len(w.done(name(gone))) == 1 })
	w.eventually("the cleanup", func() bool {
		err := w.get(name(gone), &v1alpha1.Session{})
		return apierrors.IsNotFound(err)
	})
	if _, transcript, keys := w.archive.saved(name(gone)); keys != 0 || transcript != "" {
		t.Errorf("history stays: %d %q", keys, transcript)
	}
	var pvc corev1.PersistentVolumeClaim
	must(t, w.get(name(gone)+".work", &pvc))
	if pvc.DeletionTimestamp == nil {
		t.Error("the session's volume stays")
	}
	must(t, w.get("foreign", &pvc))
	if pvc.DeletionTimestamp != nil {
		t.Error("a volume the operator did not make was deleted")
	}
	if _, transcript, _ := w.archive.saved(name(kept)); transcript != "kept\n" {
		t.Errorf("another session lost its history: %q", transcript)
	}
	must(t, w.get(name(kept), &v1alpha1.Session{}))
	// The redelivery of its event does not run it again.
	if _, created, err := w.queue.Enqueue(context.Background(), queue.Event{Pool: short, Prompt: "gone", DedupID: "gone"}); err != nil || created {
		t.Errorf("redelivery: created=%v %v", created, err)
	}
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

// Removing what a Session created by hand waits for ends the wait; a newer message revives it.
func TestRemovingAQueuedItemFinishesItsSession(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	p := w.pool("p", 1)
	blocker := w.enqueue(p, "blocker")
	w.operate()
	w.eventually("the blocker", func() bool { return len(w.done(name(blocker))) == 1 })
	w.create(&v1alpha1.Session{ObjectMeta: w.meta("hand"), Spec: v1alpha1.SessionSpec{AgentRef: "a", PoolRef: "p", Prompt: "by hand"}})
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

	// A removed resume stays removed: the messages before the removal wait for a newer one.
	w.send("hand", "m1", "first")
	remove()
	time.Sleep(time.Second)
	items, err := w.queue.Active(context.Background())
	must(t, err)
	if len(items) != 1 {
		t.Fatalf("the removed item came back: %+v", items)
	}
	w.send("hand", "m2", "second")
	w.pod(name(blocker)).exit()
	w.eventually("the revived session", func() bool {
		return slices.Equal(w.done("hand"), []string{"by hand", "first", "second"})
	})
}

// A slash command leaves no marker in the transcript: one that may have reached a pod is not
// sent to the next one.
func TestACommandOfUnknownFateIsNotRepeated(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning && len(w.done(name(one))) == 1 })
	first := w.pod(name(one))
	first.mu.Lock()
	first.loseNext = true
	first.mu.Unlock()
	w.send(name(one), "m1", "/compact")
	w.eventually("the state", func() bool {
		messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: name(one)})
		must(t, err)
		return len(messages) == 2 && messages[1].State == queue.MessageUnconfirmed
	})
	if got := w.done(name(one)); !slices.Equal(got, []string{"one", "/compact"}) {
		t.Errorf("processed %v", got)
	}
	if _, jobs, _ := w.ran(); len(jobs) != 1 {
		t.Errorf("a run for nothing: %v", jobs)
	}
}

func TestItemsOfAnUnacceptedPoolWait(t *testing.T) {
	w := newWorld(t)
	late := w.pool("late", 1, func(p *v1alpha1.SessionPool) { p.Spec.AgentRef = "later" })
	other := w.pool("p", 1)
	w.operate()
	w.eventually("refused", func() bool {
		var p v1alpha1.SessionPool
		return w.get("late", &p) == nil && meta.IsStatusConditionFalse(p.Status.Conditions, v1alpha1.ConditionAccepted)
	})
	one, two := w.enqueue(late, "one"), w.enqueue(other, "two")
	w.eventually("the other pool", func() bool { return len(w.done(name(two))) == 1 })
	if got, err := w.queue.Get(context.Background(), one.ID); err != nil || got.State != queue.StateQueued {
		t.Fatalf("%+v %v", got, err)
	}
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("later"), Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}}})
	w.eventually("the waiting item", func() bool { return len(w.done(name(one))) == 1 })
}

// A claude that never gets ready is retried with a growing pause, a few times.
func TestFailedStartsBackOffAndStop(t *testing.T) {
	w := newWorld(t)
	w.options = func(o *worker.Options) { o.Backoff, o.StartRetries = time.Second, 3 }
	p := w.pool("p", 1)
	one := w.enqueue(p, "bootfails")
	w.send(name(one), "m", "hi")
	begun := time.Now()
	w.operate()
	w.eventually("three runs", func() bool {
		s := w.session(name(one))
		return s.StartFailures == 3 && s.Phase == v1alpha1.PhaseFailed
	})
	if took := time.Since(begun); took < 3*time.Second {
		t.Errorf("three runs in %s: no backoff", took)
	}
	time.Sleep(5 * time.Second)
	if _, jobs, starts := w.ran(); len(jobs) != 3 || !slices.Equal(starts[name(one)][:2], []string{"|", "|"}) {
		t.Errorf("jobs %v, starts %v", jobs, starts)
	}
	w.send(name(one), "m2", "again")
	w.eventually("a newer message", func() bool { return w.session(name(one)).Run == 4 })
}

func TestAMessageLostInACrashRunsAgain(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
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
	w.cluster.idle = time.Hour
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
		s := w.session(name(one))
		return transcript == "one\ntwo\n" && s.Phase == v1alpha1.PhaseFinished &&
			!meta.IsStatusConditionFalse(s.Conditions, "TranscriptSaved")
	})
}

func TestAPodThatBreaksTheProtocolIsGivenUp(t *testing.T) {
	w := newWorld(t)
	w.cluster.idle = time.Hour
	p := w.pool("p", 1)
	one := w.enqueue(p, "one")
	w.operate()
	w.eventually("running", func() bool { return w.session(name(one)).Phase == v1alpha1.PhaseRunning && len(w.done(name(one))) == 1 })
	w.pod(name(one)).violate()
	w.eventually("given up", func() bool {
		s := w.session(name(one))
		return s.Phase == v1alpha1.PhaseFailed && strings.Contains(s.Message, "protocol violation") && w.claimed() == 0
	})
	if _, jobs, _ := w.ran(); len(jobs) != 1 {
		t.Errorf("jobs %v", jobs)
	}
}
