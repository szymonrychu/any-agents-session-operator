package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
)

const expiredNote = "any-agents.io/expired"

// promptPreview is how much of the prompt the list of runs may show.
const promptPreview = 200

var errInjected = errors.New("injected")

// runs are those the history lists, the one that ended last first.
func (w *world) runs() []queue.Run {
	w.t.Helper()
	runs, err := w.queue.ListRuns(context.Background(), queue.RunFilter{})
	must(w.t, err)
	return runs
}

// due are the runs whose time is over and that are not erased yet.
func (w *world) due() (out []string) {
	w.t.Helper()
	runs, err := w.queue.DueRuns(context.Background())
	must(w.t, err)
	for _, r := range runs {
		out = append(out, fmt.Sprintf("%s/%d", r.Session, r.Run))
	}
	slices.Sort(out)
	return out
}

// expireRow ends the time of one run now.
func (w *world) expireRow(uid string, run int32) {
	w.t.Helper()
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn)
	must(w.t, err)
	defer func() { _ = c.Close(ctx) }()
	tag, err := c.Exec(ctx, `UPDATE `+w.schema+`.history SET erase_at = now() - interval '1 minute'
		WHERE session_uid = $1 AND run = $2`, uid, run)
	must(w.t, err)
	if tag.RowsAffected() != 1 {
		w.t.Fatalf("%s/%d: no row", uid, run)
	}
}

// eventRuns are the runs of which the archive has events, by session UID.
func (w *world) eventRuns(uid string) (runs []int) {
	w.archive.mu.Lock()
	defer w.archive.mu.Unlock()
	for k, events := range w.archive.events {
		for _, e := range events {
			if k.UID == uid && !slices.Contains(runs, e.Run) {
				runs = append(runs, e.Run)
			}
		}
	}
	slices.Sort(runs)
	return runs
}

func (w *world) object(name string) *v1alpha1.Session {
	w.t.Helper()
	s := &v1alpha1.Session{}
	must(w.t, w.get(name, s))
	return s
}

func TestAFinishedRunIsInTheHistory(t *testing.T) {
	w := newWorld(t)
	w.idle(0)
	p := w.pool("p", 1, func(p *v1alpha1.SessionPool) {
		p.Labels = map[string]string{"team": "x", "helm.sh/chart": "c", "app.kubernetes.io/name": "n"}
	})
	// A token shape across the end of the preview, put together here so that no scanner sees it.
	token := "gh" + "p_" + strings.Repeat("A1", 15)
	prompt := strings.Repeat("a", promptPreview-11) + " " + token + " " + strings.Repeat("b", promptPreview)
	stored, err := w.queue.Store(context.Background(), queue.Event{
		Pool: p, Prompt: prompt, DedupID: "one", Labels: map[string]string{"team": "y", "ticket": "7"},
	})
	must(t, err)
	item := stored.Item
	w.operate()

	w.eventually("the turn", func() bool {
		return len(w.done(name(item))) == 1 && w.session(name(item)).Phase == v1alpha1.PhaseRunning
	})
	if got := w.runs(); len(got) != 0 {
		t.Fatalf("a running run is listed: %+v", got)
	}
	uid := string(w.object(name(item)).UID)
	w.pod(name(item)).exit()
	w.eventually("the run", func() bool { return len(w.runs()) == 1 })
	got := w.runs()[0]
	if !maps.Equal(got.Labels, map[string]string{"team": "x", "ticket": "7"}) {
		t.Errorf("labels %v", got.Labels)
	}
	if got.UID != uid || got.Namespace != w.ns || got.Session != name(item) || got.Run != 1 ||
		got.Agent != "a" || got.Pool != "p" || got.Reason != "idle" {
		t.Errorf("%+v", got)
	}
	if utf8.RuneCountInString(got.Prompt) > promptPreview || !strings.HasPrefix(got.Prompt, "aaa") ||
		strings.Contains(got.Prompt, token[:4]) {
		t.Errorf("prompt %q", got.Prompt)
	}
	if !got.StartedAt.Before(got.EndedAt) || got.EraseAt.Sub(got.EndedAt) != 72*time.Hour {
		t.Errorf("times %v %v %v", got.StartedAt, got.EndedAt, got.EraseAt)
	}
}

type brokenQueue struct {
	worker.Queue
	record, kept, forget func() error
	// after fails a record that was made.
	after func() error
}

func (q brokenQueue) RecordRun(ctx context.Context, r queue.Run, hours int32) error {
	if q.record != nil {
		if err := q.record(); err != nil {
			return err
		}
	}
	if err := q.Queue.RecordRun(ctx, r, hours); err != nil || q.after == nil {
		return err
	}
	return q.after()
}

func (q brokenQueue) KeptRuns(ctx context.Context, uid string) ([]int, error) {
	if q.kept != nil {
		if err := q.kept(); err != nil {
			return nil, err
		}
	}
	return q.Queue.KeptRuns(ctx, uid)
}

func (q brokenQueue) Forget(ctx context.Context, s queue.SessionRef) error {
	if q.forget != nil {
		if err := q.forget(); err != nil {
			return err
		}
	}
	return q.Queue.Forget(ctx, s)
}

type brokenArchive struct {
	worker.Archive
	complete, delete, deleteRun func() error
}

func (a brokenArchive) AppendEvents(ctx context.Context, k archive.SessionKey, run int, events []archive.Event) error {
	if a.complete != nil && events[0].Seq == archive.RunCompleteSeq {
		if err := a.complete(); err != nil {
			return err
		}
	}
	return a.Archive.AppendEvents(ctx, k, run, events)
}

func (a brokenArchive) Delete(ctx context.Context, k archive.SessionKey, keep ...int) error {
	if a.delete != nil {
		if err := a.delete(); err != nil {
			return err
		}
	}
	return a.Archive.Delete(ctx, k, keep...)
}

func (a brokenArchive) DeleteRun(ctx context.Context, k archive.SessionKey, run int) error {
	if a.deleteRun != nil {
		if err := a.deleteRun(); err != nil {
			return err
		}
	}
	return a.Archive.DeleteRun(ctx, k, run)
}

func TestClosingARunSurvivesACrash(t *testing.T) {
	for _, c := range []struct {
		name   string
		rows   int
		break_ func(o *worker.Options, fail func() error)
	}{
		{"run-complete", 0, func(o *worker.Options, fail func() error) {
			o.Archive = brokenArchive{Archive: o.Archive, complete: fail}
		}},
		{"before the insert", 0, func(o *worker.Options, fail func() error) {
			o.Queue = brokenQueue{Queue: o.Queue, record: fail}
		}},
		{"after the insert", 1, func(o *worker.Options, fail func() error) {
			o.Queue = brokenQueue{Queue: o.Queue, after: fail}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			var failed atomic.Int32
			w.options = func(o *worker.Options) {
				c.break_(o, func() error { failed.Add(1); return errInjected })
			}
			one := w.enqueue(w.pool("p", 1), "one")
			stop := w.operate()
			w.eventually("two tries", func() bool { return failed.Load() >= 2 })
			stop()
			if got := w.session(name(one)).Phase; got == v1alpha1.PhaseFinished || w.gone(name(one)) {
				t.Errorf("finished: %q", got)
			}
			before := w.runs()
			if len(before) != c.rows {
				t.Fatalf("rows %+v", before)
			}

			w.options = nil
			w.operate()
			w.eventually("finished", func() bool { return w.over(name(one)) })
			got := w.runs()
			if len(got) != 1 || got[0].Reason != "idle" || c.rows == 1 && !got[0].EndedAt.Equal(before[0].EndedAt) {
				t.Errorf("rows %+v, before %+v", got, before)
			}
		})
	}
}

func TestRunsThatNeverStartedOrWereCut(t *testing.T) {
	t.Run("boot failure", func(t *testing.T) {
		w := newWorld(t)
		w.enqueue(w.pool("p", 1), "bootfails")
		w.operate()
		w.eventually("failed", func() bool { return len(w.runs()) == 1 })
		if got := w.runs(); len(got) != 1 || got[0].Run != 1 || got[0].Reason != "boot_failed" {
			t.Errorf("%+v", got)
		}
	})
	t.Run("cut and continued", func(t *testing.T) {
		w, s, _ := holding(t, 100*time.Millisecond, nil)
		w.crashRun(s, 1, 1)
		w.saved(s, 2, 1)
		w.pod(s).exit()
		w.eventually("finished", func() bool { return w.over(s) })
		got := w.runs()
		if len(got) != 2 || got[0].Run != 2 || got[0].Reason != "idle" ||
			got[1].Run != 1 || got[1].Reason != "lost" && got[1].Reason != "claude_died" {
			t.Errorf("%+v", got)
		}
	})
}

// hand makes a Session without a pool.
func (w *world) hand(name string) {
	w.create(&v1alpha1.Session{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionSpec{AgentRef: "a", Prompt: "by hand"}})
}

func TestHistoryHours(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		w := newWorld(t)
		w.idle(0)
		w.options = func(o *worker.Options) { o.DefaultHistoryHours = 0 }
		off := w.enqueue(w.pool("off", 1, func(p *v1alpha1.SessionPool) { p.Spec.HistoryHours = ptr.To[int32](0) }), "off")
		gone := w.enqueue(w.pool("gone", 1), "gone")
		w.hand("hand")
		w.operate()
		sessions := []string{name(off), name(gone), "hand"}
		w.eventually("the turns", func() bool {
			return !slices.ContainsFunc(sessions, func(s string) bool {
				return len(w.done(s)) != 1 || w.session(s).Phase != v1alpha1.PhaseRunning
			})
		})
		must(t, k8s.Delete(context.Background(), &v1alpha1.SessionPool{ObjectMeta: w.meta("gone")}))
		for _, s := range sessions {
			w.pod(s).exit()
		}
		w.eventually("finished", func() bool {
			return !slices.ContainsFunc(sessions, func(s string) bool { return !w.gone(s) })
		})
		if got := w.runs(); len(got) != 0 {
			t.Errorf("%+v", got)
		}
		for _, s := range sessions {
			if got := w.eventsOf(s); len(got) != 0 {
				t.Errorf("%s: events %v", s, got)
			}
		}
	})
	t.Run("without a pool", func(t *testing.T) {
		w := newWorld(t)
		w.options = func(o *worker.Options) { o.DefaultHistoryHours = 5 }
		w.hand("hand")
		w.operate()
		w.eventually("finished", func() bool { return w.over("hand") })
		if got := w.runs(); len(got) != 1 || got[0].Pool != "" || got[0].EraseAt.Sub(got[0].EndedAt) != 5*time.Hour ||
			got[0].Trigger == nil || got[0].Trigger.Kind != "resource" || got[0].Trigger.Name+got[0].Trigger.ID != "" {
			t.Errorf("%+v", got)
		}
	})
}

// ended is a finished Session with a volume and messages: the time of its run 1 is over, run 2
// has time left.
func ended(w *world, name string) *v1alpha1.Session {
	w.t.Helper()
	ctx := context.Background()
	s := &v1alpha1.Session{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionSpec{AgentRef: "a"}}
	s.Finalizers = []string{"any-agents.io/cleanup"}
	w.create(s)
	w.status(name, v1alpha1.PhaseFinished, 2)

	claim := &corev1.PersistentVolumeClaim{ObjectMeta: w.meta(name + ".work"), Spec: corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
	}}
	claim.Labels = map[string]string{render.LabelCreatedBy: name}
	claim.OwnerReferences = []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Session", Name: name, UID: s.UID}}
	w.create(claim)
	// Only the label, which anyone can set: not the Session's to delete.
	w.create(&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name + ".foreign", Labels: claim.Labels}, Spec: claim.Spec})

	w.row(s)
	w.send(name, "m", "said")
	messages, err := w.queue.Messages(ctx, queue.SessionRef{Namespace: w.ns, Name: name})
	must(w.t, err)
	must(w.t, w.queue.MarkDelivered(ctx, messages[0].ID, "t"))

	k := archive.SessionKey{Namespace: w.ns, Name: name, UID: string(s.UID)}
	must(w.t, w.archive.PutTranscript(ctx, k, 2, "c", strings.NewReader("{}\n"), 3))
	must(w.t, w.archive.PutSubagents(ctx, k, 2, strings.NewReader("files")))
	for run := range int32(2) {
		w.record(s, run+1)
	}
	w.expireRow(string(s.UID), 1)
	return w.object(name)
}

// record gives the run events and a row in the history.
func (w *world) record(s *v1alpha1.Session, run int32) {
	w.t.Helper()
	ctx := context.Background()
	k := archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
	must(w.t, w.archive.AppendEvents(ctx, k, int(run), []archive.Event{{Seq: 1, Data: []byte(`{"type":"agent.message"}`)}}))
	must(w.t, w.queue.RecordRun(ctx, queue.Run{
		UID: k.UID, Namespace: k.Namespace, Session: k.Name, Run: run, Agent: "a", Reason: "idle",
	}, 1))
}

func (w *world) status(name string, phase v1alpha1.SessionPhase, run int32) {
	w.t.Helper()
	s := w.object(name)
	s.Status.Phase, s.Status.Run = phase, run
	s.Status.LastActivity = &metav1.Time{Time: time.Now().Add(-time.Hour)}
	must(w.t, k8s.Status().Update(context.Background(), s))
}

func (w *world) cleanerOptions() worker.Options {
	return worker.Options{Queue: w.queue, Archive: w.archive, Poll: time.Second, StartRetries: 8}
}

func watching(t *testing.T, f interceptor.Funcs) client.Client {
	t.Helper()
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	must(t, err)
	return interceptor.NewClient(c, f)
}

// cleanUp runs the cleaner on a Session until it is gone or a step fails.
func (w *world) cleanUp(o worker.Options, c client.Client, name string) error {
	w.t.Helper()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: w.ns, Name: name}}
	for range 3 {
		if _, err := worker.Cleaner(o, c).Reconcile(context.Background(), req); err != nil {
			return err
		}
	}
	return nil
}

// left fails the test unless the Session and all it left are gone but the events of the runs.
func (w *world) left(s *v1alpha1.Session, runs ...int) {
	w.t.Helper()
	if err := w.get(s.Name, &v1alpha1.Session{}); !apierrors.IsNotFound(err) {
		w.t.Errorf("the Session is there: %v", err)
	}
	if got := w.eventRuns(string(s.UID)); !slices.Equal(got, runs) {
		w.t.Errorf("events of runs %v, want %v", got, runs)
	}
	var listed []int
	for _, r := range w.runs() {
		listed = append(listed, int(r.Run))
	}
	if !slices.Equal(listed, runs) {
		w.t.Errorf("listed %v, want %v", listed, runs)
	}
	k := archive.SessionKey{Namespace: w.ns, Name: s.Name, UID: string(s.UID)}
	if _, _, err := w.archive.Transcript(context.Background(), k); !errors.Is(err, archive.ErrNotFound) {
		w.t.Errorf("the transcript is there: %v", err)
	}
	w.archive.mu.Lock()
	files := w.archive.subagents[s.Name]
	w.archive.mu.Unlock()
	if files != "" {
		w.t.Error("subagent files are there")
	}
	var claim corev1.PersistentVolumeClaim
	if err := w.get(s.Name+".work", &claim); !apierrors.IsNotFound(err) && (err != nil || claim.DeletionTimestamp == nil) {
		w.t.Errorf("the volume stays: %v", err)
	}
	var foreign corev1.PersistentVolumeClaim
	if err := w.get(s.Name+".foreign", &foreign); err != nil || foreign.DeletionTimestamp != nil {
		w.t.Errorf("a volume of another is deleted: %v", err)
	}
	messages, err := w.queue.Messages(context.Background(), queue.SessionRef{Namespace: w.ns, Name: s.Name})
	must(w.t, err)
	if len(messages) != 0 {
		w.t.Errorf("queue rows stay: %+v", messages)
	}
}

// Go would write the size back as 1Gi and leave out readOnly, and the spec is immutable.
func TestASessionAsWrittenByHandGoes(t *testing.T) {
	w := newWorld(t)
	w.create(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.GroupVersion.String(), "kind": "Session",
		"metadata": map[string]any{"name": "s", "namespace": w.ns, "finalizers": []any{"any-agents.io/cleanup"}},
		"spec": map[string]any{
			"agentRef": "a",
			"volumeClaimTemplates": []any{map[string]any{
				"metadata": map[string]any{"name": "work"},
				"spec": map[string]any{
					"accessModes": []any{"ReadWriteOnce"},
					"resources":   map[string]any{"requests": map[string]any{"storage": "1024Mi"}},
				},
			}},
			"volumeMounts": []any{map[string]any{"name": "work", "mountPath": "/work", "readOnly": false}},
		},
	}})
	w.status("s", v1alpha1.PhaseFinished, 1)
	s := w.object("s")
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: w.meta("s.work"), Spec: s.Spec.VolumeClaimTemplates[0].Spec}
	claim.Labels = map[string]string{render.LabelCreatedBy: "s"}
	claim.OwnerReferences = []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Session", Name: "s", UID: s.UID}}
	w.create(claim)

	must(t, w.cleanUp(w.cleanerOptions(), k8s, "s"))
	if !w.gone("s") {
		t.Error("the Session is there")
	}
	if err := w.get("s.work", claim); !apierrors.IsNotFound(err) && (err != nil || claim.DeletionTimestamp == nil) {
		t.Errorf("the volume stays: %v", err)
	}
}

// With the whole operator, whose hourly clean-up then erases the run that was kept.
func TestExpiryKeepsRunsWithTimeLeft(t *testing.T) {
	w := newWorld(t)
	w.options = func(o *worker.Options) { o.HistorySweep = 200 * time.Millisecond }
	s := ended(w, "s")
	w.operate()
	w.eventually("expired", func() bool { return apierrors.IsNotFound(w.get("s", &v1alpha1.Session{})) })
	w.left(s, 2)

	w.expireRow(string(s.UID), 2)
	w.eventually("erased", func() bool { return len(w.eventRuns(string(s.UID))) == 0 && len(w.due()) == 0 })
}

func TestADeleteByHandErasesEverything(t *testing.T) {
	erased := func(w *world, s *v1alpha1.Session) {
		w.t.Helper()
		must(w.t, k8s.Delete(context.Background(), s))
		must(w.t, w.cleanUp(w.cleanerOptions(), k8s, s.Name))
		w.left(s)
		if got := w.due(); len(got) != 0 {
			w.t.Errorf("rows stay: %v", got)
		}
	}
	t.Run("plainly", func(t *testing.T) {
		w := newWorld(t)
		erased(w, ended(w, "s"))
	})
	t.Run("after an expiry that failed", func(t *testing.T) {
		w := newWorld(t)
		s := ended(w, "s")
		refused := watching(t, interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return errInjected
			},
		})
		if err := w.cleanUp(w.cleanerOptions(), refused, "s"); !errors.Is(err, errInjected) {
			t.Fatal(err)
		}
		if got := w.object("s").Annotations[expiredNote]; got != "2" {
			t.Fatalf("note %q", got)
		}
		w.status("s", v1alpha1.PhaseStarting, 3)
		must(t, w.cleanUp(w.cleanerOptions(), k8s, "s"))
		if note, ok := w.object("s").Annotations[expiredNote]; ok {
			t.Fatalf("the note %q stays", note)
		}
		w.record(s, 3)
		w.status("s", v1alpha1.PhaseFinished, 3)
		erased(w, w.object("s"))
	})
	t.Run("with the note of an older run", func(t *testing.T) {
		w := newWorld(t)
		s := ended(w, "s")
		s.Annotations = map[string]string{expiredNote: "1"}
		must(t, k8s.Update(context.Background(), s))
		erased(w, s)
	})
}

// A status message can quote the pod, and so what the agent wrote: the log names the cause only.
func TestTheEndOfASessionLogsNoStatusMessage(t *testing.T) {
	w := newWorld(t)
	out, before := &syncBuffer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	s := &v1alpha1.Session{ObjectMeta: w.meta("s"), Spec: v1alpha1.SessionSpec{AgentRef: "a"}}
	s.Finalizers = []string{"any-agents.io/cleanup"}
	w.create(s)
	s.Status.Conditions = []metav1.Condition{{Type: controller.ConditionStartFailed, Status: metav1.ConditionTrue,
		Reason: "NeverReady", Message: "marker-of-the-agent", LastTransitionTime: metav1.Now()}}
	must(t, k8s.Status().Update(context.Background(), s))
	must(t, k8s.Delete(context.Background(), s))
	must(t, w.cleanUp(w.cleanerOptions(), k8s, "s"))
	var line string
	for l := range strings.Lines(out.String()) {
		if strings.Contains(l, `msg="session ended" namespace=`+w.ns+" ") {
			line = l
		}
	}
	if !strings.Contains(line, "NeverReady") || strings.Contains(line, "marker-of-the-agent") {
		t.Errorf("%q", line)
	}
}

// A Session that changed after the note, one resumed say, is not the one that expired.
func TestExpirySparesASessionThatChanged(t *testing.T) {
	w := newWorld(t)
	s := ended(w, "s")
	changed := watching(t, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
			now := w.object("s")
			now.Labels = map[string]string{"changed": "yes"}
			must(t, k8s.Update(ctx, now))
			return c.Delete(ctx, o, opts...)
		},
	})
	if err := w.cleanUp(w.cleanerOptions(), changed, "s"); !apierrors.IsConflict(err) {
		t.Errorf("the delete: %v", err)
	}
	if !w.object("s").DeletionTimestamp.IsZero() {
		t.Error("the Session is being deleted")
	}
	if got := w.eventRuns(string(s.UID)); !slices.Equal(got, []int{1, 2}) || len(w.runs()) != 1 {
		t.Errorf("events of runs %v, rows %+v", got, w.runs())
	}
}

func TestExpirySurvivesACrash(t *testing.T) {
	fail := func() error { return errInjected }
	// update fails the writes of a Session that is being deleted, or of one that is not.
	update := func(deleting bool) interceptor.Funcs {
		return interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			if _, ok := o.(*v1alpha1.Session); ok && o.GetDeletionTimestamp().IsZero() != deleting {
				return errInjected
			}
			return c.Patch(ctx, o, p, opts...)
		}}
	}
	for _, c := range []struct {
		name  string
		funcs interceptor.Funcs
		wrap  func(o *worker.Options)
	}{
		{name: "the note", funcs: update(false)},
		{name: "the delete", funcs: interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
				if _, ok := o.(*v1alpha1.Session); ok {
					return errInjected
				}
				return c.Delete(ctx, o, opts...)
			},
		}},
		{name: "the kept runs", wrap: func(o *worker.Options) { o.Queue = brokenQueue{Queue: o.Queue, kept: fail} }},
		{name: "the archive", wrap: func(o *worker.Options) { o.Archive = brokenArchive{Archive: o.Archive, delete: fail} }},
		{name: "forget", wrap: func(o *worker.Options) { o.Queue = brokenQueue{Queue: o.Queue, forget: fail} }},
		{name: "the finalizer", funcs: update(true)},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			s := ended(w, "s")
			o := w.cleanerOptions()
			if c.wrap != nil {
				c.wrap(&o)
			}
			if err := w.cleanUp(o, watching(t, c.funcs), "s"); !errors.Is(err, errInjected) {
				t.Fatal(err)
			}
			must(t, w.cleanUp(w.cleanerOptions(), k8s, "s"))
			w.left(s, 2)
		})
	}
}

func TestEraseDue(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	session := func(name string, finalizers ...string) *v1alpha1.Session {
		s := &v1alpha1.Session{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionSpec{AgentRef: "a"}}
		s.Finalizers = finalizers
		w.create(s)
		return s
	}
	there := session("there")
	going := session("going", "test/hold")
	must(t, k8s.Delete(ctx, going))
	session("replaced")
	gone := func(name, uid string) *v1alpha1.Session {
		s := &v1alpha1.Session{ObjectMeta: w.meta(name)}
		s.UID = types.UID(uid)
		return s
	}
	all := []*v1alpha1.Session{there, going, gone("replaced", "old"), gone("absent", "absent"), gone("control", "control")}
	for _, s := range all {
		w.record(s, 1)
		if s.Name != "control" {
			w.expireRow(string(s.UID), 1)
		}
	}
	events := func() (out []string) {
		for _, s := range all {
			if len(w.eventRuns(string(s.UID))) > 0 {
				out = append(out, s.Name)
			}
		}
		return out
	}

	o := w.cleanerOptions()
	broken := o
	broken.Archive = brokenArchive{Archive: o.Archive, deleteRun: func() error { return errInjected }}
	if err := worker.EraseDue(ctx, broken, k8s); err == nil {
		t.Error("no error")
	}
	if got := w.due(); !slices.Equal(got, []string{"absent/1", "going/1", "replaced/1"}) {
		t.Errorf("rows %v", got)
	}

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if err := worker.EraseDue(ctx, o, k8s); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := w.due(); !slices.Equal(got, []string{"going/1"}) {
		t.Errorf("rows %v", got)
	}
	if got := events(); !slices.Equal(got, []string{"there", "going", "control"}) {
		t.Errorf("events %v", got)
	}
	if got := w.runs(); len(got) != 1 || got[0].Session != "control" {
		t.Errorf("listed %+v", got)
	}
}

func TestPoolLabelsFit(t *testing.T) {
	w := newWorld(t)
	message, pool, want := map[string]string{}, map[string]string{}, map[string]v1alpha1.LabelValue{}
	for i := range 60 {
		pool[fmt.Sprintf("p%02d", i)] = "pool"
	}
	for i := range 32 {
		key := fmt.Sprintf("m%02d", i)
		message[key], want[key] = "message", "message"
		want[fmt.Sprintf("p%02d", i)] = "pool"
	}
	p := w.pool("p", 1, func(p *v1alpha1.SessionPool) { p.Labels = pool })
	stored, err := w.queue.Store(context.Background(), queue.Event{Pool: p, Prompt: "one", DedupID: "one", Labels: message})
	must(t, err)
	item := stored.Item
	w.operate()
	w.eventually("the session", func() bool { return w.get(name(item), &v1alpha1.Session{}) == nil })
	if got := w.object(name(item)).Spec.Labels; !maps.Equal(got, want) {
		t.Errorf("%d labels: %v", len(got), got)
	}
}

// syncBuffer takes the log lines of every test that runs meanwhile.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
