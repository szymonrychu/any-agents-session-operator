//go:build linux && nightly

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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
	"k8s.io/apimachinery/pkg/api/meta"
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
	"github.com/szymonrychu/any-agents-session-operator/internal/webhook"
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
	cmd          *exec.Cmd
	exited       chan struct{}
	pod, session string
}

// kubelet plays the Job controller, the kubelet and the garbage collector: a Job's pod is a
// wrapper process on an address of its own.
type kubelet struct {
	t               *testing.T
	k8s             client.Client
	wrapper, claude string
	chat            string // URL of the chat port
	dir             string
	running         map[string]*process // by Job
	next            int
	subnet          int // of the pod addresses: stacks run at the same time
	// kill takes the name of a Session whose pod is lost: no signal reaches its wrapper.
	kill chan string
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
		case session := <-k.kill:
			for _, p := range k.running {
				if p.session == session {
					_ = p.cmd.Process.Kill()
				}
			}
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
	ip := fmt.Sprintf("127.0.%d.%d", k.subnet, k.next)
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
		"WRAPPER_RUN_ID=" + env["WRAPPER_RUN_ID"], "WRAPPER_PROTOCOL=" + env["WRAPPER_PROTOCOL"],
		"WRAPPER_STOP_GRACE=20s", "FAKE_CLAUDE_SCENARIO=" + env["FAKE_CLAUDE_SCENARIO"],
	}
	if usage := env["WRAPPER_USAGE"]; usage != "" {
		cmd.Env = append(cmd.Env, "WRAPPER_USAGE="+usage)
	}
	if list := env["WRAPPER_SELF_COMMAND"]; list != "" {
		cmd.Env = append(cmd.Env, "WRAPPER_SELF_COMMAND="+list)
	}
	if env["WRAPPER_CHAT_URL"] != "" {
		sidecar, err := k.sidecar(ctx, job)
		if err != nil {
			k.t.Error(err)
			return
		}
		cmd.Env = append(cmd.Env, "WRAPPER_CHAT_URL="+sidecar+"/v1/chat/")
	}
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		k.t.Error(err)
		return
	}
	p := &process{cmd: cmd, exited: make(chan struct{}), pod: pod.Name, session: job.Labels[render.LabelSession]}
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

// sidecar is that of one pod, for the chat port only: it puts the key of the run, from the Secret
// that the run got, into the header.
func (k *kubelet) sidecar(ctx context.Context, job *batchv1.Job) (string, error) {
	var session v1alpha1.Session
	if err := k.k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: job.Labels[render.LabelSession]}, &session); err != nil {
		return "", err
	}
	run, err := strconv.ParseInt(job.Labels[render.LabelRun], 10, 32)
	if err != nil {
		return "", err
	}
	var secret corev1.Secret
	name := render.RunName(session.Name, session.UID, int32(run)) + render.SuffixMCPKey
	if err := k.k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &secret); err != nil {
		return "", err
	}
	target, err := url.Parse(k.chat)
	if err != nil {
		return "", err
	}
	proxy := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(target)
		r.Out.Header.Set("Authorization", "Bearer "+string(secret.Data["key"]))
	}})
	k.t.Cleanup(proxy.Close)
	return proxy.URL, nil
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
	within(t, time.Minute, what, ok)
}

func within(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// stack is one whole operator with an API server of its own.
type stack struct {
	k8s       client.Client
	mgr       ctrl.Manager
	queue     *queue.Postgres
	history   *archive.S3
	s3        *minio.Client
	prefix    string
	wrappers  *wrapperclient.Client
	hooks     *webhook.Hooks
	tokenFile string
	url       string // of the API
	kill      func(session string)
}

func operate(ctx context.Context, t *testing.T, subnet int) stack {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set")
	}
	ctrl.SetLogger(logr.Discard())
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	tmp := t.TempDir()

	wrapper := filepath.Join(tmp, "wrapper")
	if out, err := exec.Command("go", "build", "-o", wrapper, "../../cmd/wrapper").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	claude, remove, err := fakebin.Build()
	check(t, err)
	t.Cleanup(remove)

	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd", "../controller/testdata"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	check(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	scheme := runtime.NewScheme()
	check(t, errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)))
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	check(t, err)
	check(t, k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))

	store, err := queue.Open(ctx, queue.Config{DSN: database(t), Schema: fmt.Sprintf("e2e%d", time.Now().UnixNano())})
	check(t, err)
	t.Cleanup(store.Close)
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
		Namespaces: []string{ns}, StartTimeout: 30 * time.Second, Workers: 1,
		Backoff: time.Second, ContinueBackoff: time.Second,
		DedupRetention: time.Hour, Poll: 200 * time.Millisecond,
		Gateway: render.Gateway{Service: "mcp-gateway", Port: 8080, Key: gatewayKey},
		Chat:    render.Gateway{Service: "chat", Port: 8070, Key: gatewayKey},
	}))
	hooks := webhook.New(webhook.Options{Client: mgr.GetClient(), Secrets: k8s, Queue: store, PublicURL: "http://hooks"})
	check(t, hooks.Setup(ctx, mgr))
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()

	tokenFile := filepath.Join(tmp, "token")
	check(t, os.WriteFile(tokenFile, []byte(token), 0o600))
	backend := &api.Server{
		Client: mgr.GetClient(), Queue: store, Archive: history,
		Wrapper: wrappers, AdminTokenFile: tokenFile, Namespaces: []string{ns}, Poll: 200 * time.Millisecond,
	}
	chat := httptest.NewServer(backend.ChatHandler(gatewayKey))
	t.Cleanup(chat.Close)

	pods := &kubelet{t: t, k8s: k8s, wrapper: wrapper, claude: claude, dir: tmp, running: map[string]*process{},
		chat:   chat.URL,
		subnet: subnet,
		kill:   make(chan string)}
	played := make(chan struct{})
	go func() { pods.run(ctx); close(played) }()
	t.Cleanup(func() {
		cancel()
		<-played
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("the cache did not sync")
	}
	kill := func(session string) { pods.kill <- session }

	server := httptest.NewServer(backend.Handler())
	t.Cleanup(server.Close)

	return stack{k8s: k8s, mgr: mgr, queue: store, history: history, s3: s3, prefix: prefix, wrappers: wrappers,
		hooks: hooks, tokenFile: tokenFile, url: server.URL, kill: kill}
}

func TestASessionFromItsPromptToItsEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := operate(ctx, t, 7)
	k8s, mgr, store, history, s3, prefix := st.k8s, st.mgr, st.queue, st.history, st.s3, st.prefix
	wrappers, tokenFile, kill := st.wrappers, st.tokenFile, st.kill
	sender := httptest.NewServer(st.hooks.Handler())
	defer sender.Close()

	check(t, k8s.Create(ctx, &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth", Namespace: ns},
		Spec: v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}))
	agent := func(name string, idle time.Duration, envs ...corev1.EnvVar) {
		t.Helper()
		check(t, k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"},
				IdleTimeout: metav1.Duration{Duration: idle}, Envs: envs}}))
	}
	// Long enough to lose the pod of an idle Session before it ends.
	agent("short", 10*time.Second)
	agent("long", time.Hour, corev1.EnvVar{Name: "FAKE_CLAUDE_SCENARIO",
		Value: `{"turns": [{"match": "long", "steps": [{"tool": "Bash", "sleep": 30}]}]}`})
	pool := func(name, agent string, size int32) {
		t.Helper()
		check(t, k8s.Create(ctx, &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.SessionPoolSpec{AgentRef: v1alpha1.ObjectName(agent), MaxSessions: size}}))
	}
	pool("p", "short", 1)
	pool("q", "long", 2)
	pool("clock", "short", 1)

	// The calls go with the token the operator makes: controller, status and API agree on one hash.
	tokenOf := func(pool string) string {
		t.Helper()
		var made corev1.Secret
		eventually(t, "the token of the pool "+pool, func() bool {
			return k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: pool + "-token"}, &made) == nil
		})
		return string(made.Data["token"])
	}
	call := func(bearer, method, path, body string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, method, st.url+path, strings.NewReader(body))
		if err != nil {
			return nil, err
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		return http.DefaultClient.Do(req)
	}
	// read decodes the answer of a call and returns its status.
	read := func(bearer, method, path, body string, out any) int {
		t.Helper()
		res, err := call(bearer, method, path, body)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		check(t, json.NewDecoder(res.Body).Decode(out))
		return res.StatusCode
	}
	mine, kept := tokenOf("p"), tokenOf("q")
	for name, bearer := range map[string]string{"p": mine, "q": kept} {
		eventually(t, "the pool "+name+" in the cache of the API", func() bool {
			res, err := call(bearer, http.MethodGet, "/v1/pools/"+ns+"/"+name+"/queue", "")
			check(t, err)
			_ = res.Body.Close()
			return res.StatusCode == http.StatusOK
		})
	}

	// A Schedule of the next minute, with time to be accepted before it.
	due := time.Now().UTC().Add(10 * time.Second).Truncate(time.Minute).Add(time.Minute)
	check(t, k8s.Create(ctx, &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: ns},
		Spec: v1alpha1.ScheduleSpec{PoolRef: "clock", Schedule: fmt.Sprintf("%d %d * * *", due.Minute(), due.Hour()),
			StartPrompt: "from the clock"}}))

	secret := strings.Repeat("s", 40)
	check(t, k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "hook", Namespace: ns},
		Data: map[string][]byte{"secret": []byte(secret)}}))
	hook := &v1alpha1.Webhook{ObjectMeta: metav1.ObjectMeta{Name: "events", Namespace: ns},
		Spec: v1alpha1.WebhookSpec{PoolRef: "p", Path: "events", Reuse: true,
			Auth:        &v1alpha1.WebhookAuth{HMAC: &v1alpha1.WebhookSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "hook", Key: "secret"}}},
			StartPrompt: "start {{ .body.word }}", FollowupPrompt: "more {{ .body.word }}"}}
	check(t, k8s.Create(ctx, hook))
	eventually(t, "the webhook to be accepted", func() bool {
		return k8s.Get(ctx, client.ObjectKeyFromObject(hook), hook) == nil &&
			meta.IsStatusConditionTrue(hook.Status.Conditions, v1alpha1.ConditionAccepted)
	})
	// deliver posts a signed event and returns its entry in the trigger log.
	deliver := func(word string) api.TriggerView {
		t.Helper()
		body := `{"word":"` + word + `"}`
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(body))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, sender.URL+"/hooks/events", strings.NewReader(body))
		check(t, err)
		req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		res, err := http.DefaultClient.Do(req)
		check(t, err)
		defer func() { _ = res.Body.Close() }()
		var answer struct{ Trigger string }
		check(t, json.NewDecoder(res.Body).Decode(&answer))
		if res.StatusCode != http.StatusAccepted || answer.Trigger == "" {
			t.Fatalf("the event %s: %d %+v", word, res.StatusCode, answer)
		}
		var entry api.TriggerView
		if status := read(mine, http.MethodGet, "/v1/triggers/"+answer.Trigger, "", &entry); status != http.StatusOK {
			t.Fatalf("the entry of %s: %d", word, status)
		}
		return entry
	}

	first := deliver("one")
	second := deliver("two")
	if first.Outcome != queue.OutcomeStarted || second.Outcome != queue.OutcomeSent || second.Session != first.Session {
		t.Fatalf("triggers: %+v and %+v", first, second)
	}
	session := first.Session
	events := "/v1/events?namespace=" + ns + "&session=" + session
	var res *http.Response
	var err error
	eventually(t, "the event stream", func() bool {
		res, err = call(mine, http.MethodGet, events, "")
		if err == nil && res.StatusCode != http.StatusOK {
			_ = res.Body.Close()
			return false
		}
		return err == nil
	})
	defer func() { _ = res.Body.Close() }()
	out := &stream{}
	ended := make(chan struct{})
	go func() { out.read(res.Body); close(ended) }()

	answered := func(run, text string) func() bool {
		return func() bool {
			return slices.ContainsFunc(out.all(), func(e event) bool {
				return e.kind == "turn.completed" && e.text == text && strings.HasPrefix(e.id, run+".")
			})
		}
	}
	// saved tells whether the archived conversation of a Session holds every text.
	saved := func(bearer, session string, texts ...string) func() bool {
		return func() bool {
			res, err := call(bearer, http.MethodGet, "/v1/sessions/"+ns+"/"+session+"/transcript", "")
			check(t, err)
			defer func() { _ = res.Body.Close() }()
			raw, err := io.ReadAll(res.Body)
			check(t, err)
			return !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(string(raw), text) })
		}
	}
	eventually(t, "the answer to the first event", answered("1", "echo: start one"))
	eventually(t, "the answer to the second event", answered("1", "echo: more two"))
	eventually(t, "the conversation to be saved", saved(mine, session, "echo: start one", "echo: more two"))

	kill(session)
	eventually(t, "the pod of the second run", func() bool {
		return slices.ContainsFunc(out.all(), func(e event) bool { return e.kind == "run.ready" && strings.HasPrefix(e.id, "2.") })
	})
	third := deliver("three")
	if third.Outcome != queue.OutcomeSent || third.Session != session {
		t.Fatalf("trigger after the loss of the pod: %+v", third)
	}
	eventually(t, "the answer of the second run", answered("2", "echo: more three"))
	eventually(t, "the whole conversation", saved(mine, session, "echo: start one", "echo: more two", "echo: more three"))

	select {
	case <-ended:
	case <-time.After(time.Minute):
		t.Fatal("the stream did not end")
	}
	eventually(t, "the session to be gone", func() bool {
		return apierrors.IsNotFound(k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: session}, &v1alpha1.Session{}))
	})
	var completed, typed, order []string
	all := out.all()
	for _, e := range all {
		run, _, _ := strings.Cut(e.id, ".")
		order = append(order, run)
		switch e.kind {
		case "turn.completed":
			completed = append(completed, run+" "+e.text)
		case "user.message":
			typed = append(typed, run+" "+e.text)
		case "gap":
			t.Errorf("events lost: %v", e)
		}
	}
	// Each turn once, the runs one after the other, and nothing typed for the lost idle pod.
	if !slices.Equal(completed, []string{"1 echo: start one", "1 echo: more two", "2 echo: more three"}) ||
		!slices.Equal(typed, []string{"1 start one", "1 more two", "2 more three"}) || !slices.IsSorted(order) {
		t.Errorf("turns %q, typed %q, runs %v", completed, typed, slices.Compact(order))
	}
	if len(all) == 0 || all[len(all)-1].kind != "run.complete" || !strings.HasPrefix(all[len(all)-1].id, "2.") {
		t.Errorf("the stream does not end with the end of the second run: %v", all)
	}
	var refused map[string]any
	if status := read(mine, http.MethodPost, "/v1/messages",
		`{"namespace":"`+ns+`","session":"`+session+`","id":"late","text":"again"}`, &refused); status != http.StatusNotFound {
		t.Errorf("a message to the ended session: %d %v", status, refused)
	}

	// From the log to both runs in the history.
	var log api.TriggerList
	read(mine, http.MethodGet, "/v1/triggers?kind=webhook&name=events", "", &log)
	runOf := map[string]int32{}
	for _, e := range log.Triggers {
		if e.Session != session || e.SessionUID == "" {
			t.Errorf("entry: %+v", e)
		}
		runOf[e.ID] = e.Run
	}
	if want := map[string]int32{first.ID: 1, second.ID: 1, third.ID: 2}; !maps.Equal(runOf, want) {
		t.Fatalf("runs of the entries %v, want %v", runOf, want)
	}
	said := func(uid string, run int32) (out []string) {
		t.Helper()
		var content struct {
			Events []struct{ Type, Text string }
		}
		// No token is needed for the history.
		if status := read("", http.MethodGet, fmt.Sprintf("/v1/history/%s/%d", uid, run), "", &content); status != http.StatusOK {
			t.Fatalf("history of run %d: %d", run, status)
		}
		for _, e := range content.Events {
			out = append(out, e.Type+" "+e.Text)
		}
		return out
	}
	uid := log.Triggers[0].SessionUID
	if got := said(uid, 1); !slices.Contains(got, "user.message start one") || !slices.Contains(got, "agent.message echo: more two") {
		t.Errorf("content of run 1: %q", got)
	}
	if got := said(uid, 2); !slices.Contains(got, "agent.message echo: more three") {
		t.Errorf("content of run 2: %q", got)
	}
	anonymous, err := call("", http.MethodGet, events, "")
	check(t, err)
	_ = anonymous.Body.Close()
	if anonymous.StatusCode != http.StatusUnauthorized {
		t.Errorf("events without a token: %d", anonymous.StatusCode)
	}

	var scheduled api.TriggerList
	within(t, 2*time.Minute, "the run of the schedule in the history", func() bool {
		read(token, http.MethodGet, "/v1/triggers?kind=schedule&name=nightly", "", &scheduled)
		if len(scheduled.Triggers) == 0 || scheduled.Triggers[0].SessionUID == "" {
			return false
		}
		var content map[string]any
		return read("", http.MethodGet, "/v1/history/"+scheduled.Triggers[0].SessionUID+"/1", "", &content) == http.StatusOK
	})
	if e := scheduled.Triggers[0]; len(scheduled.Triggers) != 1 || e.Outcome != queue.OutcomeStarted || !e.Trigger.At.Equal(due) {
		t.Errorf("triggers of the schedule: %+v", scheduled.Triggers)
	}
	if got := said(scheduled.Triggers[0].SessionUID, 1); !slices.Contains(got, "agent.message echo: from the clock") {
		t.Errorf("content of the scheduled run: %q", got)
	}

	// A Session that does not idle out, started through the API.
	var started api.MessageAnswer
	eventually(t, "the kept session", func() bool {
		if status := read(kept, http.MethodPost, "/v1/messages",
			`{"namespace":"`+ns+`","pool":"q","id":"e1","text":"hello"}`, &started); status != http.StatusAccepted {
			t.Fatalf("message: %d %+v", status, started)
		}
		return started.Session != ""
	})
	session = started.Session
	path := "/v1/sessions/" + ns + "/" + session
	send := func(fields string) {
		t.Helper()
		var answer map[string]any
		if status := read(kept, http.MethodPost, "/v1/messages",
			`{"namespace":"`+ns+`","session":"`+session+`",`+fields+`}`, &answer); status != http.StatusAccepted {
			t.Fatalf("message: %d %v", status, answer)
		}
	}
	eventually(t, "the answer of the kept session", saved(kept, session, "echo: hello"))
	var live *http.Response
	eventually(t, "the event stream of the kept session", func() bool {
		live, err = call(kept, http.MethodGet, "/v1/events?namespace="+ns+"&session="+session, "")
		if err == nil && live.StatusCode != http.StatusOK {
			_ = live.Body.Close()
			return false
		}
		return err == nil
	})
	defer func() { _ = live.Body.Close() }()
	out = &stream{}
	go out.read(live.Body)
	kill(session)
	eventually(t, "the pod of its second run", func() bool {
		return slices.ContainsFunc(out.all(), func(e event) bool { return e.kind == "run.ready" && strings.HasPrefix(e.id, "2.") })
	})

	dataOverMCP(t, k8s, &api.Server{
		Client: mgr.GetClient(), Queue: store, Archive: history,
		Wrapper: wrappers, AdminTokenFile: tokenFile, Namespaces: []string{ns},
	}, "q", session, kill, func(name string) (keys []string) {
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
		var got struct {
			Messages []struct{ SenderID, State string }
		}
		read(kept, http.MethodGet, path+"/messages", "", &got)
		return slices.ContainsFunc(got.Messages, func(m struct{ SenderID, State string }) bool {
			return m.SenderID == "m4" && m.State == "delivered"
		})
	})
	// The tool of the long job runs for 30s: the message did not wait for its end.
	if took := time.Since(asked); took > 10*time.Second {
		t.Errorf("claude got the interrupt after %s", took)
	}

	// A delete by hand leaves nothing of the Session, not in the history and not in the bucket.
	objects := func() (keys []string) {
		t.Helper()
		for o := range s3.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix + ns + "/" + session + "/", Recursive: true}) {
			check(t, o.Err)
			keys = append(keys, o.Key)
		}
		return keys
	}
	type runs struct {
		Runs []struct{ Session string }
	}
	listed := func() int {
		var list runs
		read("", http.MethodGet, "/v1/history?pool=q", "", &list)
		return len(slices.DeleteFunc(list.Runs, func(r struct{ Session string }) bool { return r.Session != session }))
	}
	if len(objects()) == 0 || listed() == 0 {
		t.Fatal("no object or no run before the delete")
	}
	deleted, err := call(kept, http.MethodDelete, path, "")
	check(t, err)
	_ = deleted.Body.Close()
	if deleted.StatusCode != http.StatusAccepted {
		t.Fatalf("delete: %d", deleted.StatusCode)
	}
	eventually(t, "the session to be gone", func() bool {
		return apierrors.IsNotFound(k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: session}, &v1alpha1.Session{}))
	})
	if n := listed(); n != 0 {
		t.Errorf("%d runs in the history after the delete", n)
	}
	if keys := objects(); len(keys) != 0 {
		t.Errorf("objects after the delete: %v", keys)
	}
}
