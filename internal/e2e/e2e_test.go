//go:build linux

// Package e2e_test runs the whole operator in one process: PostgreSQL, S3, an API server from
// envtest, the API, the workers, and the real wrapper with the fake claude as local processes in
// place of pods.
//
// E2E_DATABASE_URL and E2E_S3_ENDPOINT name running servers (S3 with the keys below); without
// them both are started with Docker. KUBEBUILDER_ASSETS is required.
package e2e_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakebin"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	ns        = "e2e"
	token     = "admin-token-of-the-e2e-test"
	accessKey = "test-access"
	secretKey = "test-secret-key"
	bucket    = "aaso"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// container starts one that stops by itself and returns the address of port.
func container(port string, args ...string) (string, func(), error) {
	out, err := exec.Command("docker", append([]string{"run", "-d", "--rm", "-p", "127.0.0.1::" + port}, args...)...).Output()
	if err != nil {
		return "", nil, fmt.Errorf("docker run: %w", err)
	}
	id := strings.TrimSpace(string(out))
	stop := func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() }
	published, err := exec.Command("docker", "port", id, port+"/tcp").Output()
	if err != nil {
		stop()
		return "", nil, err
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(published)), "\n")
	return addr, stop, nil
}

func database(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("E2E_DATABASE_URL")
	if dsn == "" {
		addr, stop, err := container("5432", "--tmpfs", "/var/lib/postgresql/data", "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "--entrypoint", "timeout",
			"postgres:17-alpine", "600", "docker-entrypoint.sh", "postgres")
		check(t, err)
		t.Cleanup(stop)
		dsn = "postgres://postgres@" + addr + "/postgres?sslmode=disable"
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		c, err := pgx.Connect(t.Context(), dsn)
		if err == nil {
			_ = c.Close(t.Context())
			return dsn
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func objectStore(t *testing.T) *archive.S3 {
	t.Helper()
	store, _, _ := bucketStore(t)
	return store
}

// bucketStore also returns a plain client and the prefix of the archive, to see every object.
func bucketStore(t *testing.T) (*archive.S3, *minio.Client, string) {
	t.Helper()
	endpoint := os.Getenv("E2E_S3_ENDPOINT")
	if endpoint == "" {
		addr, stop, err := container("7070", "-e", "ROOT_ACCESS_KEY="+accessKey, "-e", "ROOT_SECRET_KEY="+secretKey,
			"--entrypoint", "timeout", "versity/versitygw:v1.12.0", "600", "versitygw", "posix", "/tmp")
		check(t, err)
		t.Cleanup(stop)
		endpoint = "http://" + addr
	}
	host := strings.TrimPrefix(endpoint, "http://")
	s3, err := minio.New(host, &minio.Options{Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Region: "us-east-1"})
	check(t, err)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		err := s3.MakeBucket(t.Context(), bucket, minio.MakeBucketOptions{})
		if code := minio.ToErrorResponse(err).Code; err == nil || code == "BucketAlreadyOwnedByYou" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	prefix := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	store, err := archive.New(archive.Config{Endpoint: endpoint, Region: "us-east-1", Bucket: bucket,
		Prefix: prefix, AccessKey: accessKey, SecretKey: secretKey, PathStyle: true})
	check(t, err)
	return store, s3, prefix + "/"
}

type process struct {
	cmd    *exec.Cmd
	exited chan struct{}
	pod    string
}

// kubelet plays the Job controller, the kubelet and the garbage collector: a Job's pod is a
// wrapper process on an address of its own.
type kubelet struct {
	t               *testing.T
	k8s             client.Client
	wrapper, claude string
	dir             string
	running         map[string]*process // by Job
	next            int
}

func (k *kubelet) run(ctx context.Context) {
	for ctx.Err() == nil {
		var jobs batchv1.JobList
		if err := k.k8s.List(ctx, &jobs, client.InNamespace(ns)); err == nil {
			for i := range jobs.Items {
				k.step(ctx, &jobs.Items[i])
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	for _, p := range k.running {
		_ = p.cmd.Process.Kill()
		<-p.exited
	}
}

func (k *kubelet) step(ctx context.Context, job *batchv1.Job) {
	p := k.running[job.Name]
	if !job.DeletionTimestamp.IsZero() {
		if p != nil {
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-p.exited:
			default:
				return
			}
			_ = k.k8s.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: p.pod, Namespace: ns}}, client.GracePeriodSeconds(0))
		}
		job.Finalizers = nil
		_ = k.k8s.Update(ctx, job)
		return
	}
	if len(job.Status.Conditions) > 0 {
		return
	}
	if p == nil {
		k.start(ctx, job)
		return
	}
	select {
	case <-p.exited:
	default:
		return
	}
	var pod corev1.Pod
	if err := k.k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.pod}, &pod); err != nil {
		return
	}
	pod.Status.Phase = corev1.PodSucceeded
	ok := p.cmd.ProcessState.Success()
	if !ok {
		pod.Status.Phase = corev1.PodFailed
	}
	if err := k.k8s.Status().Update(ctx, &pod); err != nil {
		return
	}
	now := metav1.Now()
	job.Status.Active, job.Status.Ready = 0, ptr.To[int32](0)
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue},
		{Type: batchv1.JobFailed, Status: corev1.ConditionTrue},
	}
	job.Status.Failed = 1
	if ok {
		job.Status.Succeeded, job.Status.Failed, job.Status.CompletionTime = 1, 0, &now
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}
	}
	if err := k.k8s.Status().Update(ctx, job); err != nil {
		k.t.Log(err)
	}
}

func (k *kubelet) start(ctx context.Context, job *batchv1.Job) {
	env := map[string]string{}
	for _, c := range job.Spec.Template.Spec.Containers {
		for _, e := range c.Env {
			env[e.Name] = e.Value
		}
	}
	k.next++
	ip := fmt.Sprintf("127.0.7.%d", k.next)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Namespace: ns, Labels: map[string]string{
			"job-name": job.Name, render.LabelSession: job.Labels[render.LabelSession], render.LabelRun: job.Labels[render.LabelRun],
		}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "img"}}},
	}
	if err := k.k8s.Create(ctx, pod); err != nil {
		k.t.Log(err)
		return
	}
	// Every pod has its own disk: a resume can only come from the archive.
	dir := filepath.Join(k.dir, job.Name)
	cmd := exec.Command(k.wrapper)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + dir,
		"WRAPPER_LISTEN=" + net.JoinHostPort(ip, "8080"), "WRAPPER_CLAUDE_BIN=" + k.claude,
		"WRAPPER_WORKDIR=" + filepath.Join(dir, "work"), "CLAUDE_CONFIG_DIR=" + filepath.Join(dir, "config"),
		"WRAPPER_RUN_ID=" + env["WRAPPER_RUN_ID"], "WRAPPER_PROTOCOL=" + env["WRAPPER_PROTOCOL"], "WRAPPER_IDLE_TIMEOUT=" + env["WRAPPER_IDLE_TIMEOUT"],
		"WRAPPER_STOP_GRACE=20s", "FAKE_CLAUDE_SCENARIO=" + env["FAKE_CLAUDE_SCENARIO"],
	}
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		k.t.Error(err)
		return
	}
	p := &process{cmd: cmd, exited: make(chan struct{}), pod: pod.Name}
	go func() {
		_ = cmd.Wait()
		close(p.exited)
	}()
	k.running[job.Name] = p
	pod.Status.Phase, pod.Status.PodIP, pod.Status.PodIPs = corev1.PodRunning, ip, []corev1.PodIP{{IP: ip}}
	if err := k.k8s.Status().Update(ctx, pod); err != nil {
		k.t.Error(err)
	}
	now := metav1.Now()
	job.Status.Active, job.Status.Ready, job.Status.StartTime = 1, ptr.To[int32](1), &now
	if err := k.k8s.Status().Update(ctx, job); err != nil {
		k.t.Log(err)
	}
}

type event struct {
	id, kind string
	text     string
}

// stream collects one event stream of the API.
type stream struct {
	mu     sync.Mutex
	events []event
}

func (s *stream) all() []event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *stream) read(body io.Reader) {
	lines := bufio.NewScanner(body)
	lines.Buffer(nil, 1<<20)
	var e event
	for lines.Scan() {
		field, value, _ := strings.Cut(lines.Text(), ": ")
		switch field {
		case "id":
			e.id = value
		case "event":
			e.kind = value
		case "data":
			var data struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal([]byte(value), &data)
			e.text = data.Text
		case "":
			if e.kind != "" {
				s.mu.Lock()
				s.events = append(s.events, e)
				s.mu.Unlock()
			}
			e = event{}
		}
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestPromptThenMessageAfterTheIdleExit(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set")
	}
	ctrl.SetLogger(logr.Discard())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tmp := t.TempDir()

	wrapper := filepath.Join(tmp, "wrapper")
	if out, err := exec.Command("go", "build", "-o", wrapper, "../../cmd/wrapper").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	claude, remove, err := fakebin.Build()
	check(t, err)
	defer remove()

	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd", "../controller/testdata"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	check(t, err)
	defer func() { _ = env.Stop() }()
	scheme := runtime.NewScheme()
	check(t, errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)))
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	check(t, err)
	check(t, k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))

	store, err := queue.Open(ctx, queue.Config{DSN: database(t), Schema: fmt.Sprintf("e2e%d", time.Now().UnixNano())})
	check(t, err)
	defer store.Close()
	history, s3, prefix := bucketStore(t)

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	check(t, err)
	wrappers := &wrapperclient.Client{}
	check(t, worker.Setup(mgr, worker.Options{
		Queue: store, Archive: history, Wrapper: wrappers,
		OperatorNamespace: "aaso-system", OperatorLabels: map[string]string{"app": "operator"},
		Namespaces: []string{ns}, MaxSessions: 2, StartTimeout: 30 * time.Second, Workers: 1,
		DefaultTTL: time.Hour, DedupRetention: time.Hour, Poll: 200 * time.Millisecond,
		Gateway: render.Gateway{Service: "mcp-gateway", Port: 8080, Key: gatewayKey},
	}))
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()

	pods := &kubelet{t: t, k8s: k8s, wrapper: wrapper, claude: claude, dir: tmp, running: map[string]*process{}}
	played := make(chan struct{})
	go func() { pods.run(ctx); close(played) }()
	defer func() {
		cancel()
		<-played
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("the cache did not sync")
	}

	tokenFile := filepath.Join(tmp, "token")
	check(t, os.WriteFile(tokenFile, []byte(token), 0o600))
	server := httptest.NewServer((&api.Server{
		Client: mgr.GetClient(), Queue: store, Archive: history,
		Wrapper: wrappers, AdminTokenFile: tokenFile, Namespaces: []string{ns}, Poll: 200 * time.Millisecond,
	}).Handler())
	defer server.Close()

	check(t, k8s.Create(ctx, &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth", Namespace: ns},
		Spec: v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}))
	check(t, k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: ns},
		Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}, IdleTimeout: metav1.Duration{Duration: 3 * time.Second},
			Envs: []corev1.EnvVar{{Name: "FAKE_CLAUDE_SCENARIO", Value: `{"turns": [{"match": "long", "steps": [{"tool": "Bash", "sleep": 30}]}]}`}}}}))
	check(t, k8s.Create(ctx, &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: ns},
		Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1}}))

	// The calls go with the token the operator makes: controller, status and API agree on one hash.
	var made corev1.Secret
	eventually(t, "the token of the pool", func() bool {
		return k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: "p-token"}, &made) == nil
	})

	call := func(method, path, body string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, strings.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+string(made.Data["token"]))
		return http.DefaultClient.Do(req)
	}
	post := func(path, body string) map[string]any {
		t.Helper()
		res, err := call(http.MethodPost, path, body)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		out := map[string]any{}
		check(t, json.NewDecoder(res.Body).Decode(&out))
		if res.StatusCode != http.StatusAccepted {
			t.Fatalf("%s: %d %v", path, res.StatusCode, out)
		}
		return out
	}

	eventually(t, "the pool in the cache of the API", func() bool {
		res, err := call(http.MethodGet, "/v1/pools/"+ns+"/p/queue", "")
		check(t, err)
		_ = res.Body.Close()
		return res.StatusCode == http.StatusOK
	})
	var session string
	eventually(t, "the session", func() bool {
		session, _ = post("/v1/messages", `{"namespace":"`+ns+`","pool":"p","id":"e1","text":"hello"}`)["session"].(string)
		return session != ""
	})
	path := "/v1/sessions/" + ns + "/" + session
	send := func(fields string) {
		t.Helper()
		post("/v1/messages", `{"namespace":"`+ns+`","session":"`+session+`",`+fields+`}`)
	}
	var res *http.Response
	eventually(t, "the event stream", func() bool {
		res, err = call(http.MethodGet, "/v1/events?namespace="+ns+"&session="+session, "")
		if err == nil && res.StatusCode != http.StatusOK {
			_ = res.Body.Close()
			return false
		}
		return err == nil
	})
	defer func() { _ = res.Body.Close() }()
	out := &stream{}
	go out.read(res.Body)

	answered := func(run, text string) func() bool {
		return func() bool {
			return slices.ContainsFunc(out.all(), func(e event) bool {
				return e.kind == "turn.completed" && e.text == text && strings.HasPrefix(e.id, run+".")
			})
		}
	}
	phase := func() v1alpha1.SessionPhase {
		var s v1alpha1.Session
		_ = k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: session}, &s)
		return s.Status.Phase
	}
	eventually(t, "the answer", answered("1", "echo: hello"))
	eventually(t, "the idle exit", func() bool { return phase() == v1alpha1.PhaseFinished })

	send(`"id":"m1","text":"again"`)
	eventually(t, "the answer of the resumed run", answered("2", "echo: again"))
	eventually(t, "the second idle exit", func() bool {
		return phase() == v1alpha1.PhaseFinished &&
			slices.ContainsFunc(out.all(), func(e event) bool { return e.kind == "run.complete" && strings.HasPrefix(e.id, "2.") })
	})

	var completed, order []string
	for _, e := range out.all() {
		run, _, _ := strings.Cut(e.id, ".")
		order = append(order, run)
		if e.kind == "turn.completed" {
			completed = append(completed, run+" "+e.text)
		}
		if e.kind == "gap" {
			t.Errorf("events lost: %v", e)
		}
	}
	// Each turn once, and the runs one after the other: the prompt was not run again.
	if !slices.Equal(completed, []string{"1 echo: hello", "2 echo: again"}) || !slices.IsSorted(order) {
		t.Errorf("turns %v, runs %v", completed, slices.Compact(order))
	}
	transcript, err := call(http.MethodGet, path+"/transcript", "")
	check(t, err)
	defer func() { _ = transcript.Body.Close() }()
	saved, err := io.ReadAll(transcript.Body)
	check(t, err)
	if !strings.Contains(string(saved), "echo: hello") || !strings.Contains(string(saved), "echo: again") {
		t.Errorf("transcript: %s", saved)
	}
	// The finished runs are listed and read without a token, the event stream is not.
	open := func(url string, out any) {
		t.Helper()
		res, err := http.Get(server.URL + url)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d", url, res.StatusCode)
		}
		check(t, json.NewDecoder(res.Body).Decode(out))
	}
	type runs struct {
		Runs []struct {
			UID, Session string
			Run          int
		}
	}
	var listed runs
	open("/v1/history?pool=p", &listed)
	if len(listed.Runs) != 2 || listed.Runs[0].Run != 2 || listed.Runs[1].Run != 1 || listed.Runs[1].Session != session {
		t.Fatalf("history: %+v", listed.Runs)
	}
	uid := listed.Runs[1].UID
	var content struct {
		Events []struct{ Type, Text string }
	}
	open("/v1/history/"+uid+"/1", &content)
	said := map[string]bool{}
	for _, e := range content.Events {
		said[e.Type+" "+e.Text] = true
	}
	if !said["user.message hello"] || !said["agent.message echo: hello"] {
		t.Errorf("content of run 1: %+v", content.Events)
	}
	anonymous, err := http.Get(server.URL + "/v1/events?namespace=" + ns + "&session=" + session)
	check(t, err)
	_ = anonymous.Body.Close()
	if anonymous.StatusCode != http.StatusUnauthorized {
		t.Errorf("events without a token: %d", anonymous.StatusCode)
	}

	dataOverMCP(t, k8s, &api.Server{
		Client: mgr.GetClient(), Queue: store, Archive: history,
		Wrapper: wrappers, AdminTokenFile: tokenFile, Namespaces: []string{ns},
	}, session, func(name string) (keys []string) {
		for o := range s3.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix + ns + "/" + name + "/", Recursive: true}) {
			check(t, o.Err)
			keys = append(keys, o.Key)
		}
		return keys
	})

	// The interrupt lane goes out while claude has not recorded the message ahead of it.
	send(`"id":"m2","text":"long job"`)
	eventually(t, "the long turn", func() bool {
		return slices.ContainsFunc(out.all(), func(e event) bool { return e.kind == "user.message" && e.text == "long job" })
	})
	time.Sleep(2 * time.Second) // the tool is running
	send(`"id":"m3","text":"later"`)
	time.Sleep(time.Second)
	send(`"id":"m4","text":"now","lane":"interrupt"`)
	asked := time.Now()
	eventually(t, "the interrupt lane", func() bool {
		res, err := call(http.MethodGet, path+"/messages", "")
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		var got struct {
			Messages []struct{ SenderID, State string }
		}
		check(t, json.NewDecoder(res.Body).Decode(&got))
		return slices.ContainsFunc(got.Messages, func(m struct{ SenderID, State string }) bool {
			return m.SenderID == "m4" && m.State == "delivered"
		})
	})
	// The tool of the long job runs for 30s: the message did not wait for its end.
	if took := time.Since(asked); took > 10*time.Second {
		t.Errorf("claude got the interrupt after %s", took)
	}
	log.Printf("stream: %d events", len(out.all()))

	// A delete by hand leaves nothing of the Session, not in the history and not in the bucket.
	objects := func() (keys []string) {
		t.Helper()
		for o := range s3.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix + ns + "/" + session + "/", Recursive: true}) {
			check(t, o.Err)
			keys = append(keys, o.Key)
		}
		return keys
	}
	if len(objects()) == 0 {
		t.Fatal("no object before the delete")
	}
	deleted, err := call(http.MethodDelete, path, "")
	check(t, err)
	_ = deleted.Body.Close()
	if deleted.StatusCode != http.StatusAccepted {
		t.Fatalf("delete: %d", deleted.StatusCode)
	}
	eventually(t, "the session to be gone", func() bool {
		return apierrors.IsNotFound(k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: session}, &v1alpha1.Session{}))
	})
	var left runs
	open("/v1/history", &left)
	if len(left.Runs) != 0 {
		t.Errorf("history after the delete: %+v", left.Runs)
	}
	if keys := objects(); len(keys) != 0 {
		t.Errorf("objects after the delete: %v", keys)
	}
}
