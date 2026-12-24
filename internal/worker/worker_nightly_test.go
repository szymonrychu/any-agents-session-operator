//go:build nightly

package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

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

func TestCleanupDeletesOnlyWhatTheSessionMade(t *testing.T) {
	w := newWorld(t)
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("stays"), Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}}})
	short := w.pool("short", 1, func(p *v1alpha1.SessionPool) {
		p.Spec.HistoryHours = ptr.To[int32](0) // with history the events of a run outlive it
		p.Spec.Mounts = []v1alpha1.Mount{{Name: "work", MountPath: "/workspace", Template: &v1alpha1.VolumeTemplate{Size: resource.MustParse("1Gi")}}}
	})
	long := w.pool("long", 1, func(p *v1alpha1.SessionPool) { p.Spec.AgentRef = "stays" })
	kept, gone := w.enqueue(long, "kept"), w.enqueue(short, "gone")
	// Someone's volume that claims to be the Session's.
	foreign := &corev1.PersistentVolumeClaim{ObjectMeta: w.meta("foreign"), Spec: corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
	}}
	foreign.Labels = map[string]string{render.LabelCreatedBy: name(gone)}
	w.create(foreign)
	w.operate()

	var uid string
	w.eventually("the finished run", func() bool {
		var s v1alpha1.Session
		if w.get(name(gone), &s) == nil {
			uid = string(s.UID)
		}
		return len(w.done(name(gone))) == 1 && uid != ""
	})
	w.eventually("the cleanup", func() bool {
		err := w.get(name(gone), &v1alpha1.Session{})
		return apierrors.IsNotFound(err)
	})
	k := archive.SessionKey{Namespace: w.ns, Name: name(gone), UID: uid}
	if _, _, err := w.archive.Transcript(context.Background(), k); !errors.Is(err, archive.ErrNotFound) {
		t.Errorf("the transcript stays: %v", err)
	}
	if len(w.eventsOf(name(gone))) != 0 {
		t.Errorf("events stay: %v", w.eventsOf(name(gone)))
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
	if out, err := w.queue.Store(context.Background(), queue.Event{Pool: short, Prompt: "gone", DedupID: "gone"}); err != nil || !out.Duplicate {
		t.Errorf("redelivery: %+v %v", out, err)
	}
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
	w.eventually("three runs", func() bool { return w.over(name(one)) })
	if took := time.Since(begun); took < 3*time.Second {
		t.Errorf("three runs in %s: no backoff", took)
	}
	time.Sleep(time.Second)
	if _, jobs, starts := w.ran(); len(jobs) != 3 || len(w.runsOf(name(one))) != 3 || !slices.Equal(starts[name(one)][:2], []string{"|", "|"}) {
		t.Errorf("jobs %v, starts %v", jobs, starts)
	}
	_, err := w.queue.AddMessage(context.Background(), queue.SessionRef{Namespace: w.ns, Name: name(one)}, "m2", "again",
		queue.LaneRegular, queue.Trigger{}, queue.Log{})
	if !errors.Is(err, queue.ErrNotFound) {
		t.Errorf("a message to a Session that was given up: %v", err)
	}
}
