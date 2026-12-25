package controller_test

import (
	"context"
	"slices"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

// newWarm is a Session s as the dispatcher makes it for a pool, with its slot.
func (w *world) newWarm() {
	w.t.Helper()
	w.slots.warm, w.slots.unused = map[string]bool{"s": true}, map[string]string{}
	w.create(&v1alpha1.Session{ObjectMeta: w.meta("s"), Spec: v1alpha1.SessionSpec{AgentRef: "a"}})
	w.slots.grant("s-1")
}

func (w *world) take() {
	w.slots.mu.Lock()
	defer w.slots.mu.Unlock()
	w.slots.taken = map[string]string{"s": "go"}
}

func (w *world) theJob() *batchv1.Job {
	w.t.Helper()
	job := &batchv1.Job{}
	must(w.t, w.get("s-1", job))
	return job
}

func startTimeout(job *batchv1.Job) string {
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "WRAPPER_START_TIMEOUT" {
			return e.Value
		}
	}
	return ""
}

// waits checks that s is warm with its pod up and nothing typed into it.
func (w *world) waits() {
	w.t.Helper()
	got := w.session("s").Status
	if got.Phase != v1alpha1.PhaseWarm || got.PodIP != "192.0.2.1" || len(w.pod.calls) != 0 {
		w.t.Fatalf("%+v, calls %v", got, w.pod.calls)
	}
}

// started checks that s runs the event after one start.
func (w *world) started() {
	w.t.Helper()
	s := w.session("s")
	if s.Status.Phase != v1alpha1.PhaseRunning || s.Status.Run != 1 || !slices.Equal(w.pod.calls, []string{"start "}) {
		w.t.Fatalf("%+v, calls %v", s.Status, w.pod.calls)
	}
	if s.Spec.Prompt != "go" || s.Spec.Labels["from"] != "event" || s.Spec.Priority != 1 {
		w.t.Fatalf("%+v", s.Spec)
	}
}

func TestAWarmSession(t *testing.T) {
	t.Run("taken when its pod is up", func(t *testing.T) {
		w := newWorld(t)
		w.newWarm()
		w.reconcile("s")
		job := w.theJob()
		if got := w.session("s").Status.Phase; got != v1alpha1.PhaseWarm || startTimeout(job) != "0" {
			t.Fatalf("%s, start timeout %q", got, startTimeout(job))
		}
		w.runPod("s-1")
		w.reconcile("s")
		w.waits()
		w.pod.deaf = true
		w.reconcile("s")
		w.waits()
		w.pod.deaf = false

		w.take()
		w.reconcile("s")
		w.started()
		if w.theJob().UID != job.UID {
			t.Error("another pod")
		}
	})
	t.Run("taken before its pod is up", func(t *testing.T) {
		w := newWorld(t)
		w.newWarm()
		w.reconcile("s")
		w.take()
		w.reconcile("s")
		if got := w.session("s"); got.Status.Phase != v1alpha1.PhaseStarting || got.Spec.Prompt != "go" {
			t.Fatalf("%+v %+v", got.Spec, got.Status)
		}
		w.runPod("s-1")
		w.reconcile("s")
		w.started()
	})
	t.Run("taken before the first reconcile", func(t *testing.T) {
		w := newWorld(t)
		w.newWarm()
		w.take()
		w.reconcile("s")
		if got := startTimeout(w.theJob()); got != "" {
			t.Fatalf("start timeout %q", got)
		}
		w.runPod("s-1")
		w.reconcile("s")
		w.started()
	})
}

func (w *world) newImage() {
	w.t.Helper()
	agent := &v1alpha1.Agent{}
	must(w.t, w.get("a", agent))
	agent.Spec.Harness.Image = "img:2"
	must(w.t, k8s.Update(context.Background(), agent))
}

func (w *world) warmAndUp() {
	w.t.Helper()
	w.newWarm()
	w.reconcile("s")
	w.runPod("s-1")
	w.reconcile("s")
	w.waits()
}

// age sets back when the pod of s was asked for.
func (w *world) age(by time.Duration) {
	w.t.Helper()
	s := w.session("s")
	before := s.DeepCopy()
	s.Status.LastActivity = &metav1.Time{Time: time.Now().Add(-by)}
	must(w.t, k8s.Status().Patch(context.Background(), s, client.MergeFrom(before)))
}

func TestAnOutdatedWarmSession(t *testing.T) {
	for name, outdate := range map[string]func(*world){
		"the Agent changed": (*world).newImage,
		"a day old":         func(w *world) { w.age(25 * time.Hour) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.warmAndUp()
			outdate(w)
			w.reconcile("s")
			if got := w.slots.unused["s"]; got != "replaced" || len(w.pod.calls) != 0 {
				t.Errorf("unused %q, calls %v", got, w.pod.calls)
			}
		})
	}

	t.Run("an event came first", func(t *testing.T) {
		w := newWorld(t)
		w.warmAndUp()
		old := w.theJob()
		w.newImage()
		w.take()
		w.reconcile("s")
		job := w.theJob()
		if job.DeletionTimestamp == nil || len(w.pod.calls) != 0 {
			t.Fatalf("the old pod stays or was started: %v, calls %v", job.DeletionTimestamp, w.pod.calls)
		}
		// The garbage collector's part.
		job.Finalizers = nil
		must(t, k8s.Update(context.Background(), job))
		must(t, k8s.Delete(context.Background(), &corev1.Pod{ObjectMeta: w.meta(job.Name + "-x")}, client.GracePeriodSeconds(0)))
		w.reconcile("s")
		job = w.theJob()
		if job.UID == old.UID || job.Spec.Template.Spec.Containers[0].Image != "img:2" || startTimeout(job) != "" {
			t.Fatalf("%+v", job.Spec.Template.Spec.Containers[0])
		}
		w.runPod("s-1")
		w.reconcile("s")
		w.started()
	})
}

// follower counts what is kept of the runs.
type follower struct {
	controller.Follower
	ended, recorded int
}

func (f *follower) Follow(controller.SessionRef, string)                  {}
func (f *follower) Drain(controller.SessionRef) bool                      { return true }
func (f *follower) Complete(context.Context, controller.SessionRef) error { return nil }
func (f *follower) Report(context.Context, controller.SessionRef) (controller.RunReport, error) {
	return controller.RunReport{Code: -1}, nil
}

func (f *follower) Ended(context.Context, controller.SessionRef, string) error {
	f.ended++
	return nil
}

func (f *follower) Record(context.Context, *v1alpha1.Session, string) error {
	f.recorded++
	return nil
}

// An unused one is not repaired: it ends, and the dispatcher deletes it.
func TestAWarmPodThatFails(t *testing.T) {
	for name, c := range map[string]struct {
		end    func(*world)
		reason string
	}{
		"job failed": {func(w *world) { w.endJob("s-1", false) }, "failed"},
		"job deleted": {func(w *world) {
			job := w.theJob()
			must(w.t, k8s.Delete(context.Background(), job, client.PropagationPolicy(metav1.DeletePropagationBackground)))
			must(w.t, k8s.Delete(context.Background(), &corev1.Pod{ObjectMeta: w.meta(job.Name + "-x")}, client.GracePeriodSeconds(0)))
		}, "failed"},
		"never up": {func(w *world) {
			s := w.session("s")
			before := s.DeepCopy()
			s.Status.PodIP = ""
			must(w.t, k8s.Status().Patch(context.Background(), s, client.MergeFrom(before)))
			w.pod.deaf = true
			w.rec.StartTimeout = time.Hour
			w.age(2 * time.Hour)
		}, "failed"},
		"stopped by hand": {func(w *world) {
			s := w.session("s")
			s.Spec.Stop = true
			must(w.t, k8s.Update(context.Background(), s))
		}, "stopped"},
		"deleted by hand": {func(w *world) { must(w.t, k8s.Delete(context.Background(), w.session("s"))) }, "removed"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			kept := &follower{}
			w.rec.Follower = kept
			w.warmAndUp()
			name := w.theJob().Name
			c.end(w)
			collect := func() {
				job := &batchv1.Job{}
				if err := w.get(name, job); err == nil && job.DeletionTimestamp != nil {
					job.Finalizers = nil
					must(t, k8s.Update(context.Background(), job))
				}
			}
			w.reconcile("s")
			collect()
			w.reconcile("s")
			if got := w.slots.unused["s"]; got != c.reason {
				t.Fatalf("unused %q", got)
			}

			// The dispatcher's part.
			if c.reason != "removed" {
				must(t, k8s.Delete(context.Background(), w.session("s")))
			}
			w.reconcile("s")
			collect()
			w.reconcile("s")
			if err := w.get("s", &v1alpha1.Session{}); !apierrors.IsNotFound(err) {
				t.Errorf("the Session stays: %v", err)
			}
			if kept.ended != 0 || kept.recorded != 0 || len(w.jobs()) != 0 || len(w.pod.calls) != 0 {
				t.Errorf("%+v, jobs %v, calls %v", kept, w.jobs(), w.pod.calls)
			}
			if !slices.Contains(w.slots.released, "s-1") {
				t.Errorf("released %v", w.slots.released)
			}
		})
	}
}
