//go:build linux && nightly

package e2e_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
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
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakebin"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// prometheusServer scrapes target every second and returns its address. E2E_PROMETHEUS_URL names
// a running one instead, which must scrape E2E_METRICS_ADDRESS.
func prometheusServer(t *testing.T, target string) string {
	t.Helper()
	if running := os.Getenv("E2E_PROMETHEUS_URL"); running != "" {
		return running
	}
	free, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	address := free.Addr().String()
	check(t, free.Close())
	configuration := "scrape_configs: [{job_name: aaso, scrape_interval: 1s, static_configs: [{targets: ['" + target + "']}]}]"
	out, err := exec.Command("docker", "run", "-d", "--rm", "--network", "host", "-e", "CONFIG="+configuration, "--entrypoint", "sh",
		"prom/prometheus:v3.17.0", "-c", `printf %s "$CONFIG" > /tmp/prometheus.yml && exec timeout 600 prometheus `+
			`--config.file=/tmp/prometheus.yml --storage.tsdb.path=/tmp/data --web.listen-address=`+address).Output()
	if err != nil {
		t.Fatalf("docker run: %v", err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() })
	return "http://" + address
}

// series are what Prometheus has of the operator, without the parts of histograms that depend on
// how long things took.
func series(t *testing.T, server string) map[string]float64 {
	res, err := http.Get(server + "/api/v1/query?query=" + url.QueryEscape(`{__name__=~"aaso_.*"}`))
	if err != nil {
		return nil
	}
	defer func() { _ = res.Body.Close() }()
	var answer struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  [2]any
			}
		}
	}
	if json.NewDecoder(res.Body).Decode(&answer) != nil {
		return nil
	}
	out := map[string]float64{}
	for _, r := range answer.Data.Result {
		name := r.Metric["__name__"]
		if strings.HasSuffix(name, "_bucket") || strings.HasSuffix(name, "_sum") {
			continue
		}
		var labels []string
		for _, k := range slices.Sorted(maps.Keys(r.Metric)) {
			if k != "__name__" && k != "job" && k != "instance" {
				labels = append(labels, k+"="+r.Metric[k])
			}
		}
		value, err := strconv.ParseFloat(fmt.Sprint(r.Value[1]), 64)
		check(t, err)
		out[name+"{"+strings.Join(labels, ",")+"}"] = value
	}
	return out
}

func TestPrometheusSeesExactTotals(t *testing.T) {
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
	store, err := queue.Open(ctx, queue.Config{DSN: database(t), Schema: fmt.Sprintf("e2em%d", time.Now().UnixNano())})
	check(t, err)
	defer store.Close()
	history := objectStore(t)

	// The endpoint outlives the operator, as the address of a Service does.
	var registry atomic.Pointer[prometheus.Registry]
	listener, err := net.Listen("tcp", cmp.Or(os.Getenv("E2E_METRICS_ADDRESS"), "127.0.0.1:0"))
	check(t, err)
	exporter := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		promhttp.HandlerFor(registry.Load(), promhttp.HandlerOpts{}).ServeHTTP(w, r)
	})}
	defer func() { _ = exporter.Close() }()

	// operate starts an operator and returns how to stop it.
	operate := func() func() {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
			Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		})
		check(t, err)
		fresh := prometheus.NewRegistry()
		check(t, worker.Setup(mgr, worker.Options{
			Queue: store, Archive: history, Wrapper: &wrapperclient.Client{}, Registry: fresh,
			OperatorNamespace: "aaso-system", OperatorLabels: map[string]string{"app": "operator"},
			Namespaces: []string{ns}, StartTimeout: 30 * time.Second, Workers: 1,
			DedupRetention: time.Hour, Poll: 200 * time.Millisecond,
		}))
		registry.Store(fresh)
		run, stop := context.WithCancel(ctx)
		stopped := make(chan error, 1)
		go func() { stopped <- mgr.Start(run) }()
		return func() {
			stop()
			if err := <-stopped; err != nil {
				t.Error(err)
			}
		}
	}
	stop := operate()
	go func() { _ = exporter.Serve(listener) }()
	scraper := prometheusServer(t, listener.Addr().String())

	pods := &kubelet{t: t, k8s: k8s, wrapper: wrapper, claude: claude, dir: tmp, running: map[string]*process{}}
	played := make(chan struct{})
	go func() { pods.run(ctx); close(played) }()
	defer func() {
		stop()
		cancel()
		<-played
	}()

	line := func(kind, id string, content any) string {
		message := map[string]any{"role": kind, "content": content}
		if kind == "assistant" {
			message["id"], message["model"], message["usage"] = id, "claude-test-1", map[string]any{"input_tokens": 1, "output_tokens": 2}
		}
		b, err := json.Marshal(map[string]any{"type": kind, "isSidechain": true, "message": message})
		check(t, err)
		return string(b)
	}
	file := func(name string, lines ...string) map[string]any {
		return map[string]any{"write": map[string]any{"file": "subagents/" + name, "lines": lines}}
	}
	meta := `{"agentType":"general-purpose","description":"d","toolUseId":"toolu_sub","spawnDepth":1`
	resets := time.Now().Add(time.Hour).Unix()
	scenario, err := json.Marshal(map[string]any{"turns": []any{map[string]any{"match": "work", "steps": []any{
		map[string]any{"tool": "Bash", "result": "fine", "sleep": 4},
		map[string]any{"tool": "Read", "result": "no such file", "fail": true},
		file("agent-one.meta.json", meta+"}"),
		file("agent-one.jsonl", line("user", "", "task"),
			line("assistant", "s1", []any{map[string]any{"type": "text", "text": "looking"}}),
			line("assistant", "s2", []any{map[string]any{"type": "text", "text": "done"}})),
		map[string]any{"sleep": 1.5},
		file("agent-one.meta.json", meta+`,"finished":true}`),
		map[string]any{"sleep": 1.5},
		// What claude shows after an answer, which the wrapper reports.
		map[string]any{"status": map[string]any{"rate_limits": map[string]any{
			"seven_day": map[string]any{"used_percentage": 12, "resets_at": resets}}}},
		map[string]any{"text": "did it"},
	}}}})
	check(t, err)
	check(t, k8s.Create(ctx, &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth", Namespace: ns},
		Spec: v1alpha1.AgentAuthSpec{MonitorUsage: true, Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}))
	check(t, k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: ns},
		Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}, IdleTimeout: metav1.Duration{Duration: 8 * time.Second},
			Envs: []corev1.EnvVar{{Name: "FAKE_CLAUDE_SCENARIO", Value: string(scenario)}}}}))
	check(t, k8s.Create(ctx, &v1alpha1.SessionPool{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: ns},
		Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1}}))
	stored, err := store.Store(ctx, queue.Event{Pool: queue.PoolRef{Namespace: ns, Name: "p"}, Prompt: "work", DedupID: "e1"})
	check(t, err)
	name := "session-" + stored.Item.ID.String()
	var session v1alpha1.Session
	phase := func() v1alpha1.SessionPhase {
		_ = k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &session)
		return session.Status.Phase
	}
	counted := func(ok func(turns, open bool) bool) func() bool {
		return func() bool {
			if phase() == "" {
				return false
			}
			s, _, err := store.RunState(ctx, string(session.UID), 1)
			check(t, err)
			return ok(s.Turns, s.Open)
		}
	}

	eventually(t, "the first turn", counted(func(_, open bool) bool { return open }))
	stop()
	stop = operate()
	eventually(t, "the end of the first turn", counted(func(turns, open bool) bool { return turns && !open }))
	_, err = store.AddMessage(ctx, queue.SessionRef{Namespace: ns, Name: name}, "m1", "again", queue.LaneRegular,
		queue.Trigger{}, queue.Log{})
	check(t, err)
	eventually(t, "the idle end", func() bool {
		return apierrors.IsNotFound(k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &v1alpha1.Session{}))
	})

	pool, agent := "pool="+ns+"/p", "agent="+ns+"/a"
	of := func(name string, labels ...string) string {
		slices.Sort(labels)
		return name + "{" + strings.Join(labels, ",") + "}"
	}
	want := map[string]float64{
		of("aaso_queue_wait_seconds_count", pool, "kind=new"):           1,
		of("aaso_runs_total", pool, agent, "reason=idle"):               1,
		of("aaso_turns_total", pool, agent, "result=completed"):         2,
		of("aaso_turn_duration_seconds_count", agent):                   2,
		of("aaso_tool_calls_total", agent, "tool=Bash", "result=ok"):    1,
		of("aaso_tool_calls_total", agent, "tool=Read", "result=error"): 1,
		// The fake claude names a model that is no label; its subagent one that is.
		of("aaso_tokens_total", agent, "model=other", "type=input"):                   40,
		of("aaso_tokens_total", agent, "model=other", "type=output"):                  20,
		of("aaso_tokens_total", agent, "model=claude-test-1", "type=input"):           2,
		of("aaso_tokens_total", agent, "model=claude-test-1", "type=output"):          4,
		of("aaso_context_peak_tokens_count", agent, "kind=main"):                      1,
		of("aaso_context_peak_tokens_count", agent, "kind=subagent"):                  1,
		of("aaso_usage_percent", "auth="+ns+"/auth", "window=weekly"):                 12,
		of("aaso_usage_reset_timestamp_seconds", "auth="+ns+"/auth", "window=weekly"): float64(resets),
	}
	var got map[string]float64
	for end := time.Now().Add(time.Minute); !maps.Equal(got, want); time.Sleep(500 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("Prometheus has %v", got)
		}
		got = series(t, scraper)
	}
	for k := range got {
		if strings.Contains(k, name) || strings.Contains(k, string(session.UID)) || strings.Contains(k, "turn_id") {
			t.Errorf("a label names a session: %s", k)
		}
	}
}
