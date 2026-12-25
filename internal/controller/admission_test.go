package controller_test

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
)

const (
	admissionRelease = "r-any-agents-session-operator"
	admissionSecret  = admissionRelease + "-admission"
)

// rendered is what the chart makes of one kind.
func rendered[T any](t *testing.T, chart, kind string) []T {
	t.Helper()
	var out []T
	documents := yaml.NewYAMLOrJSONDecoder(strings.NewReader(chart), 4096)
	for {
		var raw json.RawMessage
		if err := documents.Decode(&raw); errors.Is(err, io.EOF) {
			return out
		} else if err != nil {
			t.Fatal(err)
		}
		var head metav1.TypeMeta
		if len(raw) == 0 || json.Unmarshal(raw, &head) != nil || head.Kind != kind {
			continue
		}
		var o T
		must(t, json.Unmarshal(raw, &o))
		out = append(out, o)
	}
}

// admissionChart is the chart with what it needs beside the operator itself, released in "ops".
func admissionChart(t *testing.T, namespaces string) string {
	t.Helper()
	return renderChart(t, "--namespace", "ops", "--set", "namespaces={"+namespaces+"}",
		"--set", "cnpg.enabled=true", "--set", "s3.endpoint=http://s:1", "--set", "s3.bucket=b",
		"--set", "s3.accessKey.value=a", "--set", "s3.secretKey.value=b")
}

func admissionConfig(t *testing.T, chart string) admissionregistrationv1.ValidatingWebhookConfiguration {
	t.Helper()
	configs := rendered[admissionregistrationv1.ValidatingWebhookConfiguration](t, chart, "ValidatingWebhookConfiguration")
	if len(configs) != 1 {
		t.Fatalf("%d ValidatingWebhookConfigurations", len(configs))
	}
	return configs[0]
}

func as(t *testing.T, user string) client.Client {
	t.Helper()
	c := rest.CopyConfig(cfg)
	c.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:masters"}}
	out, err := client.New(c, client.Options{Scheme: scheme})
	must(t, err)
	return out
}

// lock runs the admission webhook for the namespace of w, as the chart configures it.
func lock(t *testing.T, w *world) *httptest.Server {
	t.Helper()
	ctx := context.Background()
	server := httptest.NewTLSServer((&api.Server{Reader: k8s}).AdmissionHandler())
	t.Cleanup(server.Close)
	config := admissionConfig(t, admissionChart(t, w.ns))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	for i := range config.Webhooks {
		config.Webhooks[i].ClientConfig = admissionregistrationv1.WebhookClientConfig{URL: &server.URL, CABundle: ca}
	}
	must(t, k8s.Create(ctx, &config))
	t.Cleanup(func() { must(t, k8s.Delete(ctx, &config)) })
	return server
}

func TestTheLock(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t) // Agent "a" and AgentAuth "auth" are there already.
	server := lock(t, w)
	t.Cleanup(func() { must(t, k8s.DeleteAllOf(ctx, &v1alpha1.Session{}, client.InNamespace(w.ns))) })

	session := func(name string, spec v1alpha1.SessionSpec) *v1alpha1.Session {
		return &v1alpha1.Session{ObjectMeta: w.meta(name), Spec: spec}
	}
	full := v1alpha1.SessionSpec{AgentRef: "full", PoolRef: "p", ChatRefs: []v1alpha1.ChatRef{{Name: "room"}}}
	// Each of the seven kinds; the login and the room come last.
	objects := []client.Object{
		&v1alpha1.Agent{ObjectMeta: w.meta("full"), Spec: v1alpha1.AgentSpec{
			AuthRef: "login", Harness: v1alpha1.Harness{Image: "img:1"},
			McpServerRefs:       []v1alpha1.McpServerRef{{Name: "docs"}},
			McpToolOverrideRefs: []v1alpha1.ObjectName{"short"},
			EgressRefs:          []v1alpha1.ObjectName{"web"},
		}},
		&v1alpha1.AgentMcpServer{ObjectMeta: w.meta("docs"), Spec: v1alpha1.McpServerSpec{URL: "https://mcp.example.com"}},
		&v1alpha1.AgentMcpServerToolOverride{ObjectMeta: w.meta("short"),
			Spec: v1alpha1.McpToolOverrideSpec{McpServerRef: "docs", Tool: "t", Name: "n"}},
		&v1alpha1.AgentHttpEgress{ObjectMeta: w.meta("web"),
			Spec: v1alpha1.HttpEgressSpec{Rules: []v1alpha1.EgressRule{{Host: "x.example.com"}}}},
		&v1alpha1.SessionPool{ObjectMeta: w.meta("p"), Spec: v1alpha1.SessionPoolSpec{AgentRef: "full", MaxSessions: 1}},
		&v1alpha1.AgentAuth{ObjectMeta: w.meta("login"), Spec: v1alpha1.AgentAuthSpec{
			Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}},
		&v1alpha1.AgentsChat{ObjectMeta: w.meta("room")},
	}
	for _, o := range objects[:5] {
		w.create(o)
	}
	// The API server takes a moment to use a new configuration.
	eventually(t, "the webhook", func() bool {
		return apierrors.IsForbidden(k8s.Create(ctx, session("probe", full), client.DryRunAll))
	})
	const missing = `AgentAuth "login" of Agent "full" is missing; AgentsChat "room" is missing`
	for _, options := range [][]client.CreateOption{{client.DryRunAll}, nil} {
		err := k8s.Create(ctx, session("s", full), options...)
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), missing) {
			t.Fatalf("created without its login and room: %v", err)
		}
	}
	w.create(objects[5])
	w.create(objects[6])
	must(t, k8s.Create(ctx, session("s", full)))
	controller := as(t, "system:serviceaccount:ops:"+admissionRelease+"-controller")
	must(t, controller.Create(ctx, session("own", v1alpha1.SessionSpec{AgentRef: "a", ChatRefs: []v1alpha1.ChatRef{{Name: "gone"}}})))

	refused := func(what string, err error) {
		t.Helper()
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), `is used by Session "s"`) {
			t.Errorf("%s: %v", what, err)
		}
	}
	for _, o := range objects {
		refused(o.GetName(), k8s.Delete(ctx, o))
	}
	refused("all rooms", k8s.DeleteAllOf(ctx, &v1alpha1.AgentsChat{}, client.InNamespace(w.ns)))
	for _, o := range []client.Object{
		&v1alpha1.Webhook{ObjectMeta: w.meta("hook"), Spec: v1alpha1.WebhookSpec{PoolRef: "p", StartPrompt: "x"}},
		&v1alpha1.Schedule{ObjectMeta: w.meta("daily"), Spec: v1alpha1.ScheduleSpec{PoolRef: "p", Schedule: "@daily", StartPrompt: "x"}},
	} {
		w.create(o)
		must(t, k8s.Delete(ctx, o))
	}
	must(t, k8s.Delete(ctx, w.session("own")))

	s := w.session("s")
	s.Status.Phase = v1alpha1.PhaseFinished
	must(t, k8s.Status().Update(ctx, s))
	for _, o := range objects {
		if err := k8s.Delete(ctx, o); err != nil {
			t.Errorf("%s after the Session finished: %v", o.GetName(), err)
		}
	}
	must(t, k8s.Delete(ctx, s))

	// Without an answer both are refused, and what must go on does.
	must(t, k8s.Create(ctx, session("last", v1alpha1.SessionSpec{AgentRef: "a"})))
	server.CloseClientConnections()
	server.Close()
	a := &v1alpha1.Agent{ObjectMeta: w.meta("a")}
	if err := k8s.Delete(ctx, a); err == nil {
		t.Error("deleted while the webhook is down")
	}
	if err := k8s.Create(ctx, session("down", v1alpha1.SessionSpec{AgentRef: "a"})); err == nil {
		t.Error("created while the webhook is down")
	}
	must(t, as(t, "system:serviceaccount:kube-system:namespace-controller").Delete(ctx, a))
	must(t, controller.Create(ctx, session("own", v1alpha1.SessionSpec{AgentRef: "a"})))
}

func TestMonitoringInUse(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t)
	lock(t, w)
	login := &v1alpha1.AgentAuth{ObjectMeta: w.meta("login"), Spec: v1alpha1.AgentAuthSpec{
		MonitorUsage: true,
		Subscription: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "token"}}}}
	w.create(login)
	w.create(&v1alpha1.Agent{ObjectMeta: w.meta("watched"), Spec: v1alpha1.AgentSpec{AuthRef: "login", Harness: v1alpha1.Harness{Image: "img:1"}}})
	weekly := int32(80)
	pools := []*v1alpha1.SessionPool{}
	for _, name := range []string{"a", "b"} {
		pool := &v1alpha1.SessionPool{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionPoolSpec{
			AgentRef: "watched", MaxSessions: 1,
			MaxUsageThreshold: &v1alpha1.UsageThreshold{Enabled: true, Weekly: &weekly}}}
		w.create(pool)
		pools = append(pools, pool)
	}
	change := func(edit func(*v1alpha1.AgentAuth), options ...client.UpdateOption) error {
		a := &v1alpha1.AgentAuth{}
		must(t, w.get("login", a))
		edit(a)
		return k8s.Update(ctx, a, options...)
	}
	off := func(a *v1alpha1.AgentAuth) { a.Spec.MonitorUsage = false }

	const want = `SessionPool "a", SessionPool "b" rely on it: maxUsageThreshold: monitorUsage of AgentAuth "login" is off`
	// The API server takes a moment to use a new configuration.
	eventually(t, "the webhook", func() bool { return apierrors.IsForbidden(change(off, client.DryRunAll)) })
	if err := change(off); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), want) {
		t.Errorf("monitoring off: %v", err)
	}
	err := change(func(a *v1alpha1.AgentAuth) { a.Spec.APIKey, a.Spec.Subscription = a.Spec.Subscription, nil })
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "is an API key") {
		t.Errorf("another kind: %v", err)
	}
	must(t, change(func(a *v1alpha1.AgentAuth) {
		a.Labels = map[string]string{"team": "x"}
		a.Spec.Subscription.SecretKeyRef.Name = "other"
	}))
	for _, pool := range pools {
		must(t, w.get(pool.Name, pool))
		pool.Spec.MaxUsageThreshold.Enabled = false
		must(t, k8s.Update(ctx, pool))
	}
	must(t, change(off))
}

func TestTheAdmissionCertificate(t *testing.T) {
	chart := admissionChart(t, "one,two")
	secrets := rendered[corev1.Secret](t, chart, "Secret")
	i := slices.IndexFunc(secrets, func(s corev1.Secret) bool { return s.Name == admissionSecret })
	if i < 0 {
		t.Fatal("no Secret " + admissionSecret)
	}
	block, _ := pem.Decode(secrets[i].Data["tls.crt"])
	if block == nil {
		t.Fatal("no certificate in the Secret")
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	must(t, err)

	config := admissionConfig(t, chart)
	var guarded []string
	for _, hook := range config.Webhooks {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(hook.ClientConfig.CABundle) {
			t.Fatalf("%s: no caBundle", hook.Name)
		}
		service := hook.ClientConfig.Service
		if _, err := certificate.Verify(x509.VerifyOptions{Roots: roots, DNSName: service.Name + "." + service.Namespace + ".svc"}); err != nil {
			t.Errorf("%s: %v", hook.Name, err)
		}
		for _, rule := range hook.Rules {
			if slices.Contains(rule.Operations, admissionregistrationv1.Delete) {
				guarded = append(guarded, rule.Resources...)
			}
		}
	}
	slices.Sort(guarded)
	if want := []string{"agentauths", "agenthttpegresses", "agentmcpservers", "agentmcpservertooloverrides",
		"agents", "agentschats", "sessionpools"}; !slices.Equal(guarded, want) {
		t.Errorf("guarded: %v", guarded)
	}
	mounted := slices.ContainsFunc(rendered[appsv1.Deployment](t, chart, "Deployment"), func(d appsv1.Deployment) bool {
		return d.Name == admissionRelease+"-api" && slices.ContainsFunc(d.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool {
			return v.Secret != nil && v.Secret.SecretName == admissionSecret
		})
	})
	if !mounted {
		t.Error("the API does not mount the Secret")
	}
}
