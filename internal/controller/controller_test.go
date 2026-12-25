package controller_test

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

var (
	cfg    *rest.Config
	k8s    client.Client
	scheme = runtime.NewScheme()
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		log.Fatal("KUBEBUILDER_ASSETS is not set: use mise run test")
	}
	_ = clientgoscheme.AddToScheme(scheme)
	_ = v1alpha1.AddToScheme(scheme)
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd", "testdata"}, ErrorIfCRDPathMissing: true}
	var err error
	if cfg, err = env.Start(); err != nil {
		log.Fatal(err)
	}
	if k8s, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = env.Stop()
	os.Exit(code)
}

// slots is an in-memory Dispatcher: a run is assigned until it is released.
type slots struct {
	mu       sync.Mutex
	assigned map[string]bool
	released []string
	// warm names the Sessions made for a pool, taken holds the prompt of the event that took
	// one, unused why one ended without one.
	warm   map[string]bool
	taken  map[string]string
	unused map[string]string
}

func key(r controller.SessionRef) string { return r.Name + "-" + strconv.Itoa(int(r.Run)) }

func (s *slots) grant(run string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.assigned == nil {
		s.assigned = map[string]bool{}
	}
	s.assigned[run] = true
}

func (s *slots) Assigned(_ context.Context, r controller.SessionRef) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.assigned[key(r)], nil
}

func (s *slots) Released(_ context.Context, r controller.SessionRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.assigned, key(r))
	s.released = append(s.released, key(r))
	return nil
}

func (s *slots) Enqueue(context.Context, *v1alpha1.Session) error { return nil }

func (s *slots) Ended(context.Context, controller.SessionRef) (string, string, bool, error) {
	return "", "", false, nil
}

func (s *slots) End(context.Context, controller.SessionRef, string) error { return nil }

func (s *slots) Cancel(context.Context, controller.SessionRef) error { return nil }

func (s *slots) Event(_ context.Context, session *v1alpha1.Session) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prompt, taken := s.taken[session.Name]
	if taken && session.Spec.Prompt == "" {
		session.Spec.Prompt, session.Spec.Labels, session.Spec.Priority = prompt, map[string]v1alpha1.LabelValue{"from": "event"}, 1
	}
	return s.warm[session.Name] && !taken, nil
}

func (s *slots) Unused(_ context.Context, r controller.SessionRef, reason string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.taken[r.Name]; taken || !s.warm[r.Name] {
		return false, nil
	}
	if s.unused[r.Name] == "" {
		s.unused[r.Name] = reason
	}
	return true, nil
}

func (s *slots) Continue(context.Context, *v1alpha1.Session, controller.SessionRef, int32, string, bool) error {
	return nil
}

type transcripts map[string]string

func (t transcripts) Get(_ context.Context, r controller.SessionRef) (io.ReadCloser, string, error) {
	text, ok := t[r.Name]
	if !ok {
		return nil, "", controller.ErrNoTranscript
	}
	return io.NopCloser(strings.NewReader(text)), "11111111-1111-4111-8111-111111111111", nil
}

// pod is an in-memory Wrapper of one pod.
type pod struct {
	calls []string
	state string
	id    string
	// lose takes the next start and loses the answer.
	lose bool
	// deaf answers no probe.
	deaf bool
}

func (p *pod) Ready(context.Context, wrapperclient.Target) error {
	if p.deaf {
		return errors.New("connection refused")
	}
	return nil
}

func (p *pod) State(context.Context, wrapperclient.Target) (wrapperclient.State, error) {
	if p.state == "" {
		p.state = "waiting"
	}
	return wrapperclient.State{State: p.state, ClaudeSessionID: p.id, ReadyOnce: p.state != "waiting"}, nil
}

func (p *pod) PutTranscript(_ context.Context, _ wrapperclient.Target, id string, r io.Reader) error {
	raw, err := io.ReadAll(r)
	p.calls = append(p.calls, "put "+id+" "+string(raw))
	return err
}

func (p *pod) Start(_ context.Context, _ wrapperclient.Target, resume string) (string, error) {
	p.calls = append(p.calls, "start "+resume)
	p.state, p.id = "busy", resume
	if p.id == "" {
		p.id = "22222222-2222-4222-8222-222222222222"
	}
	if p.lose {
		p.lose = false
		return "", errors.New("connection reset")
	}
	return p.id, nil
}

type world struct {
	t     *testing.T
	ns    string
	slots *slots
	saved transcripts
	pod   *pod
	rec   *controller.SessionReconciler
}

func newWorld(t *testing.T) *world {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "t-"}}
	must(t, k8s.Create(context.Background(), ns))
	w := &world{t: t, ns: ns.Name, slots: &slots{}, saved: transcripts{}, pod: &pod{}}
	w.restart(k8s)
	w.create(&v1alpha1.AgentAuth{ObjectMeta: w.meta("auth"), Spec: v1alpha1.AgentAuthSpec{
		Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}})
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("a"), Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}}})
	return w
}

// restart stands for a new operator process: only the cluster and the seams survive.
func (w *world) restart(c client.Client) {
	w.rec = &controller.SessionReconciler{
		Client: c, Reader: k8s, Dispatcher: w.slots, Transcripts: w.saved, Wrapper: w.pod,
		OperatorNamespace: "aaso-system", OperatorLabels: map[string]string{"app": "operator"},
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (w *world) meta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: w.ns}
}

func (w *world) create(o client.Object) {
	w.t.Helper()
	must(w.t, k8s.Create(context.Background(), o))
}

func (w *world) get(name string, o client.Object) error {
	return k8s.Get(context.Background(), types.NamespacedName{Namespace: w.ns, Name: w.real(name)}, o)
}

func (w *world) session(name string) *v1alpha1.Session {
	w.t.Helper()
	s := &v1alpha1.Session{}
	must(w.t, w.get(name, s))
	return s
}

func (w *world) newSession(name string) {
	w.create(&v1alpha1.Session{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionSpec{AgentRef: "a", Prompt: "hello"}})
}

// reconcile runs the reconciler a few times, as the watches would.
func (w *world) reconcile(name string) {
	w.t.Helper()
	for range 4 {
		_, err := w.rec.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: w.ns, Name: name}})
		if err != nil && !apierrors.IsConflict(err) {
			w.t.Fatal(err)
		}
	}
}

func (w *world) jobs() []string {
	w.t.Helper()
	var list batchv1.JobList
	must(w.t, k8s.List(context.Background(), &list, client.InNamespace(w.ns)))
	var out []string
	for _, j := range list.Items {
		j.Name = uidPiece.ReplaceAllString(j.Name, "-$1")
		if j.DeletionTimestamp == nil || len(j.Finalizers) == 0 {
			out = append(out, j.Name)
		}
	}
	return out
}

// runPod plays the Job controller and the kubelet.
var uidPiece = regexp.MustCompile(`-[0-9a-f]{8}-([0-9]+)$`)

var runName = regexp.MustCompile(`^s-([0-9]{1,3})(-ca.*)?$`)

// real is the name of what the tests call s-<run><suffix>, an object of a run of Session s.
func (w *world) real(name string) string {
	m := runName.FindStringSubmatch(name)
	if m == nil {
		return name
	}
	var s v1alpha1.Session
	must(w.t, k8s.Get(context.Background(), types.NamespacedName{Namespace: w.ns, Name: "s"}, &s))
	run, _ := strconv.Atoi(m[1])
	return render.RunName("s", s.UID, int32(run)) + m[2]
}

func (w *world) runPod(job string) {
	w.t.Helper()
	job = w.real(job)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job + "-x", Namespace: w.ns, Labels: map[string]string{"job-name": job}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "img"}}},
	}
	w.create(p)
	p.Status.PodIP, p.Status.PodIPs = "192.0.2.1", []corev1.PodIP{{IP: "192.0.2.1"}}
	must(w.t, k8s.Status().Update(context.Background(), p))
	w.pod.state = ""
}

func (w *world) endJob(name string, ok bool) {
	w.t.Helper()
	name = w.real(name)
	job := &batchv1.Job{}
	must(w.t, w.get(name, job))
	now := metav1.Now()
	first, then := batchv1.JobFailureTarget, batchv1.JobFailed
	if ok {
		first, then = batchv1.JobSuccessCriteriaMet, batchv1.JobComplete
		job.Status.CompletionTime, job.Status.Succeeded = &now, 1
	}
	job.Status.StartTime = &now
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: first, Status: corev1.ConditionTrue}, {Type: then, Status: corev1.ConditionTrue},
	}
	must(w.t, k8s.Status().Update(context.Background(), job))
}

func TestOneJobPerRunThenResume(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	w.reconcile("s")
	if got := w.session("s").Status; got.Phase != v1alpha1.PhaseQueued || len(w.jobs()) != 0 {
		t.Fatalf("without a slot: %+v, jobs %v", got, w.jobs())
	}

	w.slots.grant("s-1")
	w.reconcile("s")
	w.reconcile("s")
	if got := w.jobs(); !slices.Equal(got, []string{"s-1"}) {
		t.Fatalf("jobs %v", got)
	}
	w.runPod("s-1")
	w.reconcile("s")
	got := w.session("s").Status
	if got.Phase != v1alpha1.PhaseRunning || got.Run != 1 || got.JobName != w.real("s-1") || got.PodIP != "192.0.2.1" || got.ClaudeSessionID == "" {
		t.Fatalf("%+v", got)
	}
	if !slices.Equal(w.pod.calls, []string{"start "}) {
		t.Fatalf("calls %v", w.pod.calls)
	}

	w.endJob("s-1", true)
	w.reconcile("s")
	if got := w.session("s").Status; got.Phase != v1alpha1.PhaseFinished {
		t.Fatalf("%+v", got)
	}
	if !slices.Equal(w.slots.released, []string{"s-1"}) {
		t.Fatalf("released %v", w.slots.released)
	}

	w.saved["s"] = "history"
	w.pod.calls = nil
	w.slots.grant("s-2")
	w.reconcile("s")
	if got := w.jobs(); !slices.Equal(got, []string{"s-2"}) {
		t.Fatalf("jobs %v", got)
	}
	var secrets corev1.SecretList
	must(t, k8s.List(context.Background(), &secrets, client.InNamespace(w.ns)))
	if len(secrets.Items) != 1 || secrets.Items[0].Name != w.real("s-2-ca") {
		t.Errorf("the CA of the old run stays: %v", secrets.Items)
	}
	w.runPod("s-2")
	w.reconcile("s")
	want := []string{"put 11111111-1111-4111-8111-111111111111 history", "start 11111111-1111-4111-8111-111111111111"}
	if !slices.Equal(w.pod.calls, want) {
		t.Errorf("calls %v", w.pod.calls)
	}

	w.endJob("s-2", false)
	w.reconcile("s")
	w.reconcile("s")
	if got := w.session("s").Status; got.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("%+v", got)
	}
	if !slices.Equal(w.slots.released, []string{"s-1", "s-2"}) {
		t.Errorf("released %v", w.slots.released)
	}
}

func TestAgentChangeAppliesToTheNextRun(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	w.slots.grant("s-1")
	w.reconcile("s")
	agent := &v1alpha1.Agent{}
	must(t, w.get("a", agent))
	agent.Spec.Harness.Image = "img:2"
	must(t, k8s.Update(context.Background(), agent))
	w.reconcile("s")
	image := func(job string) string {
		j := &batchv1.Job{}
		must(t, w.get(job, j))
		return j.Spec.Template.Spec.Containers[0].Image
	}
	if got := image("s-1"); got != "img:1" {
		t.Fatalf("running job changed to %s", got)
	}
	w.endJob("s-1", true)
	w.slots.grant("s-2")
	w.reconcile("s")
	w.reconcile("s")
	if got := image("s-2"); got != "img:2" {
		t.Errorf("next run uses %s", got)
	}
}

// crashing fails one call, as a process that died right before it.
type crashing struct {
	client.Client
	create, status bool
}

var errCrash = errors.New("crash")

func (c *crashing) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	if _, job := o.(*batchv1.Job); job && c.create {
		return errCrash
	}
	return c.Client.Create(ctx, o, opts...)
}

func (c *crashing) Status() client.SubResourceWriter { return crashingStatus{c.Client.Status(), c} }

type crashingStatus struct {
	client.SubResourceWriter
	c *crashing
}

func (s crashingStatus) Update(ctx context.Context, o client.Object, opts ...client.SubResourceUpdateOption) error {
	if s.c.status {
		return errCrash
	}
	return s.SubResourceWriter.Update(ctx, o, opts...)
}

func (w *world) crash(name string) {
	w.t.Helper()
	_, err := w.rec.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: w.ns, Name: name}})
	if !errors.Is(err, errCrash) {
		w.t.Fatalf("no crash: %v", err)
	}
}

func (w *world) step(name string) {
	w.t.Helper()
	_, err := w.rec.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: w.ns, Name: name}})
	must(w.t, err)
}

func TestOperatorRestartInTheMiddle(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	w.slots.grant("s-1")
	w.step("s") // the finalizer
	w.step("s") // the run is taken
	broken := &crashing{Client: k8s, create: true}
	w.restart(broken)

	// Dies after the CA and the policy, before the Job.
	w.crash("s")
	w.restart(k8s)
	w.reconcile("s")
	if got := w.jobs(); !slices.Equal(got, []string{"s-1"}) {
		t.Fatalf("jobs %v", got)
	}
	secret, cert := &corev1.Secret{}, &corev1.ConfigMap{}
	must(t, w.get("s-1-ca", secret))
	must(t, w.get("s-1-ca-cert", cert))
	if string(secret.Data["ca.crt"]) != cert.Data["ca.crt"] {
		t.Fatal("the agent trusts another CA than the sidecar signs with")
	}

	// Dies after claude started, before the status says so.
	w.runPod("s-1")
	w.step("s") // claude is booted
	broken = &crashing{Client: k8s, status: true}
	w.restart(broken)
	w.crash("s")
	w.restart(k8s)
	w.reconcile("s")
	if got := w.session("s").Status; got.Phase != v1alpha1.PhaseRunning || got.ClaudeSessionID != w.pod.id {
		t.Fatalf("%+v", got)
	}
	if len(w.pod.calls) != 1 {
		t.Errorf("started twice: %v", w.pod.calls)
	}

	// Dies after the release: the release repeats for the same run only.
	w.endJob("s-1", true)
	broken.status = true
	w.restart(broken)
	w.crash("s")
	w.slots.grant("s-2")
	w.restart(k8s)
	w.reconcile("s")
	if got := w.slots.released; !slices.Equal(got, []string{"s-1", "s-1"}) {
		t.Errorf("released %v", got)
	}
	if ok, _ := w.slots.Assigned(context.Background(), controller.SessionRef{Name: "s", Run: 2}); !ok {
		t.Error("the slot of the next run was released")
	}
}

func TestStopDeletesTheJobInForegroundAndReleases(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	w.slots.grant("s-1")
	w.reconcile("s")
	w.runPod("s-1")
	w.reconcile("s")
	s := w.session("s")
	s.Spec.Stop = true
	must(t, k8s.Update(context.Background(), s))
	w.reconcile("s")
	job := &batchv1.Job{}
	must(t, w.get("s-1", job))
	if job.DeletionTimestamp == nil || !slices.Contains(job.Finalizers, metav1.FinalizerDeleteDependents) {
		t.Fatalf("not deleted in foreground: %+v", job.ObjectMeta)
	}
	if len(w.slots.released) != 0 {
		t.Fatalf("released while the pod may run: %v", w.slots.released)
	}
	job.Finalizers = nil // the garbage collector's part
	must(t, k8s.Update(context.Background(), job))
	w.reconcile("s")
	if got := w.session("s").Status; got.Phase != v1alpha1.PhaseFinished {
		t.Fatalf("%+v", got)
	}
	policy := &unstructured.Unstructured{}
	policy.SetGroupVersionKind(render.PolicyGVK)
	if err := w.get("s-1", policy); !apierrors.IsNotFound(err) {
		t.Errorf("policy stays: %v", err)
	}
	if !slices.Equal(w.slots.released, []string{"s-1"}) {
		t.Errorf("released %v", w.slots.released)
	}
}

func TestDeletedSessionReleasesItsSlot(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	w.slots.grant("s-1")
	w.reconcile("s")
	must(t, k8s.Delete(context.Background(), w.session("s")))
	w.reconcile("s")
	if len(w.slots.released) != 0 {
		t.Fatalf("released while the pod may run: %v", w.slots.released)
	}
	job := &batchv1.Job{}
	must(t, w.get("s-1", job))
	job.Finalizers = nil // the garbage collector's part
	must(t, k8s.Update(context.Background(), job))
	w.reconcile("s")
	if err := w.get("s", &v1alpha1.Session{}); !apierrors.IsNotFound(err) {
		t.Errorf("session stays: %v", err)
	}
	if !slices.Equal(w.slots.released, []string{"s-1"}) {
		t.Errorf("released %v", w.slots.released)
	}
}

// The port list of a Container has a key with a default, which a CRD has to carry.
func TestASidecarWithPortsIsAccepted(t *testing.T) {
	w := newWorld(t)
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("sidecar"), Spec: v1alpha1.AgentSpec{
		AuthRef:           "auth",
		Harness:           v1alpha1.Harness{Image: "img:1"},
		SidecarContainers: []corev1.Container{{Name: "db", Image: "db:1", Ports: []corev1.ContainerPort{{ContainerPort: 5432}}}},
		StartHooks:        []v1alpha1.Hook{{Name: "clone", Shell: "true"}},
		ResumeHooks:       []v1alpha1.Hook{{Name: "pull", ConfigMapRef: &v1alpha1.ConfigMapKeyRef{Name: "hooks", Key: "pull.sh"}}},
	}})
}

func TestRefusedAgentFailsTheRunAndReleases(t *testing.T) {
	w := newWorld(t)
	agent := &v1alpha1.Agent{}
	must(t, w.get("a", agent))
	agent.Spec.Volumes = []corev1.Volume{{Name: "h", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}}}
	must(t, k8s.Update(context.Background(), agent))
	w.newSession("s")
	w.slots.grant("s-1")
	w.reconcile("s")
	got := w.session("s").Status
	if got.Phase != v1alpha1.PhaseFailed || !strings.Contains(got.Message, "volumes[0].hostPath") || len(w.jobs()) != 0 {
		t.Errorf("%+v", got)
	}
	if !slices.Equal(w.slots.released, []string{"s-1"}) {
		t.Errorf("released %v", w.slots.released)
	}
}

func TestSessionSpecIsImmutableExceptStop(t *testing.T) {
	w := newWorld(t)
	w.newSession("s")
	s := w.session("s")
	s.Spec.Prompt = "other"
	if err := k8s.Update(context.Background(), s); !apierrors.IsInvalid(err) {
		t.Errorf("prompt changed: %v", err)
	}
	s = w.session("s")
	s.Spec.VolumeClaimTemplates = []v1alpha1.VolumeClaimTemplate{claimTemplate("work")}
	if err := k8s.Update(context.Background(), s); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "volumeClaimTemplates is immutable") {
		t.Errorf("volumeClaimTemplates changed: %v", err)
	}
	s = w.session("s")
	s.Spec.VolumeMounts = []corev1.VolumeMount{{Name: "work", MountPath: "/work"}}
	if err := k8s.Update(context.Background(), s); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "volumeMounts is immutable") {
		t.Errorf("volumeMounts changed: %v", err)
	}
	s = w.session("s")
	s.Spec.Stop = true
	must(t, k8s.Update(context.Background(), s))

	w.create(&v1alpha1.Session{ObjectMeta: w.meta("bare"), Spec: v1alpha1.SessionSpec{AgentRef: "a"}})
	patch := func(spec string) error {
		return k8s.Patch(context.Background(), &v1alpha1.Session{ObjectMeta: w.meta("bare")},
			client.RawPatch(types.MergePatchType, []byte(`{"spec":`+spec+`}`)))
	}
	if err := patch(`{"labels":{"a":"b"}}`); !apierrors.IsInvalid(err) {
		t.Errorf("labels without a prompt: %v", err)
	}
	must(t, patch(`{"prompt":"go","labels":{"a":"b"},"priority":1}`))
	if err := patch(`{"prompt":"again"}`); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "prompt is immutable once set") {
		t.Errorf("second prompt: %v", err)
	}
}

func TestWarmSessionsFitThePool(t *testing.T) {
	w := newWorld(t)
	pool := func(name string, warm int32) error {
		return k8s.Create(context.Background(), &v1alpha1.SessionPool{ObjectMeta: w.meta(name),
			Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 2, WarmSessions: warm}})
	}
	if err := pool("over", 3); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "warmSessions must not be above maxSessions") {
		t.Errorf("3 of 2: %v", err)
	}
	must(t, pool("full", 2))
}

// TestManager runs the controllers as the operator does, against the watches.
func TestManager(t *testing.T) {
	w := newWorld(t)
	// Only this namespace: the Sessions of the other tests would take the slots.
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	must(t, err)
	w.rec.Client, w.rec.Reader = mgr.GetClient(), mgr.GetAPIReader()
	must(t, w.rec.SetupWithManager(mgr))
	must(t, controller.SetupConditions(mgr, map[string]string{"app": "operator"}, false))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		must(t, <-done)
	}()

	w.create(&v1alpha1.AgentHttpEgress{ObjectMeta: w.meta("bad"), Spec: v1alpha1.HttpEgressSpec{Rules: []v1alpha1.EgressRule{
		{Host: "x.example.com"},
		{Host: "x.example.com", Action: v1alpha1.Deny, Paths: []v1alpha1.Path{"/a"}},
	}}})
	w.create(&v1alpha1.SessionPool{ObjectMeta: w.meta("p"), Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1}})
	w.create(&v1alpha1.Session{ObjectMeta: w.meta("s"), Spec: v1alpha1.SessionSpec{AgentRef: "a", PoolRef: "p"}})
	w.slots.grant("s-1")

	eventually(t, "the job", func() bool { return slices.Equal(w.jobs(), []string{"s-1"}) })
	eventually(t, "the refused egress", func() bool {
		e := &v1alpha1.AgentHttpEgress{}
		return w.get("bad", e) == nil && meta.IsStatusConditionFalse(e.Status.Conditions, v1alpha1.ConditionAccepted)
	})
	eventually(t, "the pool", func() bool {
		p := &v1alpha1.SessionPool{}
		return w.get("p", p) == nil && meta.IsStatusConditionTrue(p.Status.Conditions, v1alpha1.ConditionAccepted)
	})

	// An Agent and its pools are refused while something it links is missing.
	agent := &v1alpha1.Agent{}
	must(t, w.get("a", agent))
	agent.Spec.McpToolOverrideRefs = []v1alpha1.ObjectName{"rename"}
	must(t, k8s.Update(context.Background(), agent))
	accepted := func(want metav1.ConditionStatus) func() bool {
		return func() bool {
			a, p := &v1alpha1.Agent{}, &v1alpha1.SessionPool{}
			if w.get("a", a) != nil || w.get("p", p) != nil {
				return false
			}
			return meta.IsStatusConditionPresentAndEqual(a.Status.Conditions, v1alpha1.ConditionAccepted, want) &&
				meta.IsStatusConditionPresentAndEqual(p.Status.Conditions, v1alpha1.ConditionAccepted, want)
		}
	}
	eventually(t, "the missing override", accepted(metav1.ConditionFalse))
	w.create(&v1alpha1.AgentMcpServerToolOverride{ObjectMeta: w.meta("rename"),
		Spec: v1alpha1.McpToolOverrideSpec{McpServerRef: "docs", Tool: "t", Name: "n"}})
	eventually(t, "the override", accepted(metav1.ConditionTrue))
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// An object that is not this Session's is neither deleted nor taken over.
func TestForeignObjectsAreLeftAlone(t *testing.T) {
	for _, kind := range []string{"ConfigMap", "Job"} {
		t.Run(kind, func(t *testing.T) {
			w := newWorld(t)
			w.newSession("web")
			name := render.RunName("web", w.session("web").UID, 1)
			var foreign client.Object = &corev1.ConfigMap{ObjectMeta: w.meta(name + render.SuffixCACert), Data: map[string]string{"mine": "x"}}
			if kind == "Job" {
				foreign = &batchv1.Job{ObjectMeta: w.meta(name), Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "c", Image: "i"}}},
				}}}
			}
			w.create(foreign)
			uid := foreign.GetUID()
			w.slots.grant("web-1")
			w.reconcile("web")
			got := w.session("web").Status
			if got.Phase != v1alpha1.PhaseFailed || !strings.Contains(got.Message, "not of this Session") {
				t.Errorf("%+v", got)
			}
			must(t, w.get(foreign.GetName(), foreign))
			if foreign.GetUID() != uid || foreign.GetDeletionTimestamp() != nil {
				t.Error("the foreign object was touched")
			}
		})
	}
}

// What a crash between the Secret and the Job leaves does not match the next CA certificate.
func TestALeftoverCASecretIsReplaced(t *testing.T) {
	w := newWorld(t)
	w.newSession("web")
	leftover := &corev1.Secret{ObjectMeta: w.meta(render.RunName("web", w.session("web").UID, 1) + render.SuffixCASecret)}
	w.create(leftover)
	uid := leftover.UID
	w.slots.grant("web-1")
	w.reconcile("web")
	must(t, w.get(leftover.Name, leftover))
	if leftover.UID == uid || w.session("web").Status.Phase == v1alpha1.PhaseFailed {
		t.Errorf("%+v", w.session("web").Status)
	}
}

// The exit code of the wrapper says whether claude got the prompt.
func TestExitCodes(t *testing.T) {
	for _, c := range []struct {
		code     int32
		failures int32
		resume   string
		message  string // the container's termination message
		want     string // the start of the Session's message, "" for none of the container's
	}{
		{code: 3, failures: 1, resume: "start "},
		{code: 4, failures: 1, resume: "start "},
		{code: 5, resume: "start "},
		{code: 128, failures: 1, resume: "start ", message: "gVisor did not start: x", want: "gVisor did not start: x"},
		{code: 3, failures: 1, resume: "start ", message: "gVisor did not start: x"},
		// An agent can write it, so it is cut, here inside a rune.
		{code: 128, failures: 1, resume: "start ", message: "x" + strings.Repeat("\u00e9", 2500), want: "x" + strings.Repeat("\u00e9", 511)},
	} {
		t.Run(strconv.Itoa(int(c.code)), func(t *testing.T) {
			w := newWorld(t)
			w.newSession("s")
			w.slots.grant("s-1")
			w.reconcile("s")
			w.runPod("s-1")
			// A pod with a message never served its wrapper: the Session stays Starting.
			if c.message == "" {
				w.reconcile("s")
			}
			p := &corev1.Pod{}
			must(t, w.get(w.real("s-1")+"-x", p))
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "agent", Image: "img", ImageID: "img",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: c.code, Message: c.message}}}}
			must(t, k8s.Status().Update(t.Context(), p))
			w.endJob("s-1", false)
			job := &batchv1.Job{}
			must(t, w.get(w.real("s-1"), job))
			job.Status.Conditions[1].Message = "Job has reached the specified backoff limit"
			must(t, k8s.Status().Update(t.Context(), job))
			w.reconcile("s")
			if got := w.session("s").Status; got.Phase != v1alpha1.PhaseFailed || got.StartFailures != c.failures {
				t.Errorf("%+v", got)
			}
			got, want := w.session("s").Status.Message, c.want
			if want == "" {
				want = "Job has reached the specified backoff limit"
			}
			// A run that was ready keeps its own message.
			if c.code != 5 && got != want {
				t.Errorf("message %q, want %q", got, want)
			}
			w.pod.calls, w.pod.state = nil, ""
			w.slots.grant("s-2")
			w.reconcile("s")
			w.runPod("s-2")
			w.reconcile("s")
			if !slices.Equal(w.pod.calls, []string{c.resume}) {
				t.Errorf("calls %v", w.pod.calls)
			}
		})
	}
}

// The API server turns the nudges on with their defaults, also for an Agent without the block.
func TestSelfCompactionDefaults(t *testing.T) {
	w := newWorld(t)
	agent := &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "plain"},
		Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}}}
	must(t, k8s.Create(context.Background(), agent))
	got := &v1alpha1.Agent{}
	must(t, w.get("plain", got))
	want := &v1alpha1.SelfCompaction{Enabled: ptr.To(true), MinTokens: 200_000, MaxTokens: 400_000, RepeatTokens: 50_000,
		IdleAfter: metav1.Duration{Duration: 15 * time.Minute}, UrgentIdleAfter: metav1.Duration{Duration: 45 * time.Minute}}
	if !reflect.DeepEqual(got.Spec.SelfCompaction, want) {
		t.Errorf("%+v", got.Spec.SelfCompaction)
	}
}

// The API server fills in the default list and checks the entries. An empty list is not the
// default one.
func TestSelfCommandList(t *testing.T) {
	w := newWorld(t)
	for name, c := range map[string]struct {
		list any
		want []v1alpha1.AllowedCommand
		ok   bool
	}{
		"unset":     {nil, []v1alpha1.AllowedCommand{"compact *", "reload-plugins", "reload-skills", "self-close"}, true},
		"own":       {[]any{"deploy *", "a:b-c_d"}, []v1alpha1.AllowedCommand{"deploy *", "a:b-c_d"}, true},
		"empty":     {[]any{}, []v1alpha1.AllowedCommand{}, true},
		"slash":     {[]any{"/compact"}, nil, false},
		"arguments": {[]any{"effort low"}, nil, false},
	} {
		self := map[string]any{"enabled": true}
		if c.list != nil {
			self["allowedCommands"] = c.list
		}
		o := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
			"authRef": "auth", "harness": map[string]any{"image": "img:1"}, "selfCommand": self,
		}}}
		o.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("Agent"))
		o.SetNamespace(w.ns)
		o.SetName(name)
		err := k8s.Create(context.Background(), o)
		if !c.ok {
			if !apierrors.IsInvalid(err) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		must(t, err)
		got := &v1alpha1.Agent{}
		must(t, w.get(name, got))
		if !reflect.DeepEqual(got.Spec.SelfCommand.AllowedCommands, c.want) {
			t.Errorf("%s: %#v", name, got.Spec.SelfCommand.AllowedCommands)
		}
	}
}
