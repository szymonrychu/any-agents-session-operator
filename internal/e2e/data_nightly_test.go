//go:build linux && nightly

package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpauth"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpgateway"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpserver"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakelogin"
)

var gatewayKey = []byte(strings.Repeat("g", 32))

const (
	staticToken  = "static-token-of-the-mcp-end-to-end-test"
	clientSecret = "client-secret-of-the-e2e-test"
	audience     = "session-operator"
	// The names under which the gateway reaches the servers of this test.
	mcpHost   = "sessions-mcp-server.aaso-system.svc:8090"
	loginHost = "login.aaso-system.svc:8080"
)

// services leads the Service names to local servers and records what the MCP server is sent.
type services struct {
	to map[string]string // host to address

	mu   sync.Mutex
	sent []string // Authorization headers to the MCP server
}

func (s *services) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == mcpHost {
		s.mu.Lock()
		s.sent = append(s.sent, r.Header.Get("Authorization"))
		s.mu.Unlock()
	}
	r = r.Clone(r.Context())
	// The Host goes too: the SDK refuses a foreign one on a loopback address.
	r.URL.Host, r.Host = s.to[r.URL.Host], ""
	return http.DefaultTransport.RoundTrip(r)
}

type bearerToken string

func (b bearerToken) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

func connect(ctx context.Context, endpoint, token string) (*mcp.ClientSession, error) {
	return mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "1"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint, HTTPClient: &http.Client{Transport: bearerToken(token)}, DisableStandaloneSSE: true,
	}, nil)
}

// use calls a tool that must work and decodes its answer into out.
func use(t *testing.T, c *mcp.ClientSession, tool string, args map[string]any, out any) {
	t.Helper()
	res, err := c.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	check(t, err)
	text, ok := res.Content[0].(*mcp.TextContent)
	if !ok || res.IsError {
		t.Fatalf("%s: %+v", tool, res.Content[0])
	}
	check(t, json.Unmarshal([]byte(text.Text), out))
}

// dataOverMCP reads the runs of the living Session first of pool with a second Session through the
// real gateway, once per login of the MCP server, and deletes a Session straight at the server. It
// leaves no Session of its own behind.
func dataOverMCP(t *testing.T, k8s client.Client, backend *api.Server, pool, first string,
	kill func(session string), objects func(session string) []string,
) {
	t.Helper()
	ctx := t.Context()

	login := fakelogin.New(audience)
	defer login.Close()
	issuer, err := url.Parse(login.Issuer())
	check(t, err)
	tokenFile := filepath.Join(t.TempDir(), "mcp-token")
	check(t, os.WriteFile(tokenFile, []byte(staticToken), 0o600))
	auth, err := mcpauth.New(ctx, mcpauth.Config{TokenFile: tokenFile, Issuer: login.Issuer(), Audience: audience})
	check(t, err)
	server := httptest.NewServer(auth.Handler(mcpserver.Handler(backend, mcpserver.Commands{})))
	defer server.Close()

	anonymous, err := http.Post(server.URL+"/mcp", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	check(t, err)
	_ = anonymous.Body.Close()
	if anonymous.StatusCode != http.StatusUnauthorized {
		t.Errorf("mcp without a login: %d", anonymous.StatusCode)
	}

	routes := &services{to: map[string]string{mcpHost: server.Listener.Addr().String(), loginHost: issuer.Host}}
	gateway := mcpgateway.New(mcpgateway.Options{
		Client: backend.Client, Direct: k8s, Key: gatewayKey, ServiceNamespaces: []string{"aaso-system"}, Transport: routes,
	})
	front := httptest.NewServer(gateway)
	defer front.Close()
	defer gateway.Close()

	secret := func(name, value string) v1alpha1.SecretKeyRef {
		check(t, k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Data: map[string][]byte{"value": []byte(value)}}))
		return v1alpha1.SecretKeyRef{Name: name, Key: "value"}
	}
	logins := map[string]*v1alpha1.McpAuth{
		"data-token": {Token: &v1alpha1.McpTokenAuth{SecretRef: secret("data-token", staticToken)}},
		"data-oidc": {Oidc: &v1alpha1.McpOidcAuth{Grant: v1alpha1.GrantClientCredentials, TokenURL: "http://" + loginHost + "/token",
			ClientID: "reader-client", ClientSecretRef: new(secret("data-oidc", clientSecret))}},
	}
	var refs []v1alpha1.McpServerRef
	for name, how := range logins {
		check(t, k8s.Create(ctx, &v1alpha1.AgentMcpServer{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.McpServerSpec{URL: "http://" + mcpHost + "/mcp", Auth: how}}))
		refs = append(refs, v1alpha1.McpServerRef{Name: v1alpha1.ObjectName(name),
			AllowedTools: &[]v1alpha1.ToolName{"history_list", "history_get"}})
	}
	check(t, k8s.Create(ctx, &v1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: ns},
		Spec: v1alpha1.AgentSpec{AuthRef: "auth", Harness: v1alpha1.Harness{Image: "img:1"}, IdleTimeout: metav1.Duration{Duration: 3 * time.Second},
			McpServerRefs: refs,
			Envs:          []corev1.EnvVar{{Name: "FAKE_CLAUDE_SCENARIO", Value: `{"turns": [{"match": "long", "steps": [{"tool": "Bash", "sleep": 300}]}]}`}}}}))
	reader := &v1alpha1.Session{ObjectMeta: metav1.ObjectMeta{Name: "reader", Namespace: ns},
		Spec: v1alpha1.SessionSpec{AgentRef: "reader", Prompt: "long read"}}
	check(t, k8s.Create(ctx, reader))
	gone := func(name string) func() bool {
		return func() bool {
			return apierrors.IsNotFound(k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &v1alpha1.Session{}))
		}
	}
	// Both workers are needed again after this.
	defer func() {
		check(t, k8s.Delete(context.WithoutCancel(ctx), reader))
		eventually(t, "the reading session to be gone", gone(reader.Name))
	}()

	// The key of the run is the one the operator put into its Secret.
	run := render.RunName(reader.Name, reader.UID, 1)
	var keySecret corev1.Secret
	eventually(t, "the live run of the reading session", func() bool {
		var s v1alpha1.Session
		return k8s.Get(ctx, client.ObjectKeyFromObject(reader), &s) == nil && s.Status.Phase == v1alpha1.PhaseRunning &&
			k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: run + render.SuffixMCPKey}, &keySecret) == nil
	})
	key := string(keySecret.Data["key"])

	type runList struct {
		Runs []api.RunView `json:"runs"`
	}
	for name := range logins {
		var c *mcp.ClientSession
		// The discovery of the login server runs beside the start.
		eventually(t, "the gateway to reach "+name, func() bool {
			c, err = connect(ctx, front.URL+mcpgateway.Path+name, key)
			return err == nil
		})
		defer func() { _ = c.Close() }()
		var listed runList
		use(t, c, "history_list", map[string]any{"pool": pool}, &listed)
		i := slices.IndexFunc(listed.Runs, func(r api.RunView) bool { return r.Session == first && r.Run == 1 })
		if i < 0 {
			t.Fatalf("%s: no run of %s in %+v", name, first, listed.Runs)
		}
		var page struct {
			Events []struct{ Type, Text string }
		}
		use(t, c, "history_get", map[string]any{"uid": listed.Runs[i].UID, "run": 1}, &page)
		if !slices.Contains(page.Events, struct{ Type, Text string }{"agent.message", "echo: hello"}) {
			t.Errorf("%s: content of run 1: %+v", name, page.Events)
		}
		_, err = c.CallTool(ctx, &mcp.CallToolParams{Name: "session_delete", Arguments: map[string]any{"namespace": ns, "name": first}})
		if err == nil || !strings.Contains(err.Error(), "tool not allowed") {
			t.Errorf("%s: session_delete through the gateway: %v", name, err)
		}
	}
	var kept v1alpha1.Session
	check(t, k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: first}, &kept))
	if !kept.DeletionTimestamp.IsZero() {
		t.Error("a refused delete deleted the session")
	}

	// Each login went to the server, and nothing of them is in what the run is made of.
	routes.mu.Lock()
	sent := slices.Compact(slices.Sorted(slices.Values(routes.sent)))
	routes.mu.Unlock()
	secrets := []string{clientSecret}
	for _, header := range sent {
		secrets = append(secrets, strings.TrimPrefix(header, "Bearer "))
	}
	if len(sent) != 2 || !slices.Contains(secrets, staticToken) {
		t.Fatalf("want the static and one access token sent to the server, got %d", len(sent))
	}
	made := ofRun(t, k8s, run)
	if !strings.Contains(made, key) {
		t.Error("the key of the run is not in its objects")
	}
	for i, s := range secrets {
		if strings.Contains(made, s) {
			t.Errorf("secret %d is in the objects of the run", i)
		}
	}

	straight, err := connect(ctx, server.URL+"/mcp", staticToken)
	check(t, err)
	defer func() { _ = straight.Close() }()
	var started api.MessageAnswer
	use(t, straight, "session_start", map[string]any{"namespace": ns, "pool": pool, "text": "hello"}, &started)
	// The item names the Session once it has one.
	eventually(t, "the made session", func() bool {
		var item api.ItemView
		use(t, straight, "queue_get", map[string]any{"item": started.Item}, &item)
		started.Session = item.Session
		return started.Session != ""
	})
	history := func() []api.RunView {
		var listed runList
		use(t, straight, "history_list", map[string]any{"pool": pool}, &listed)
		return slices.DeleteFunc(listed.Runs, func(r api.RunView) bool { return r.Session != started.Session })
	}
	// Its pod is lost once: a run of it is in the history while it lives on.
	eventually(t, "the made session to run", func() bool {
		var s v1alpha1.Session
		return k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: started.Session}, &s) == nil &&
			s.Status.Phase == v1alpha1.PhaseRunning
	})
	kill(started.Session)
	eventually(t, "the run of the made session in the history", func() bool { return len(history()) == 1 })
	if len(objects(started.Session)) == 0 {
		t.Fatal("no object of the made session")
	}
	var answer struct{ Status string }
	use(t, straight, "session_delete", map[string]any{"namespace": ns, "name": started.Session}, &answer)
	eventually(t, "the made session to be gone", gone(started.Session))
	if left := history(); len(left) != 0 {
		t.Errorf("history after session_delete: %+v", left)
	}
	if keys := objects(started.Session); len(keys) != 0 {
		t.Errorf("objects after session_delete: %v", keys)
	}
}

// ofRun is the text of the Job, the Secrets, the ConfigMaps and the policy of a run.
func ofRun(t *testing.T, k8s client.Client, run string) string {
	t.Helper()
	ctx := t.Context()
	var all strings.Builder
	found := map[string]int{}
	add := func(kind string, o client.Object) {
		if !strings.HasPrefix(o.GetName(), run) {
			return
		}
		found[kind]++
		raw, err := json.Marshal(o)
		check(t, err)
		all.Write(raw)
		// JSON holds the data of a Secret in base64.
		if s, ok := o.(*corev1.Secret); ok {
			for _, v := range s.Data {
				all.Write(v)
			}
		}
	}
	var jobs batchv1.JobList
	var secrets corev1.SecretList
	var configs corev1.ConfigMapList
	policies := &unstructured.UnstructuredList{}
	policies.SetAPIVersion("cilium.io/v2")
	policies.SetKind("CiliumNetworkPolicyList")
	for _, list := range []client.ObjectList{&jobs, &secrets, &configs, policies} {
		check(t, k8s.List(ctx, list, client.InNamespace(ns)))
	}
	for i := range jobs.Items {
		add("job", &jobs.Items[i])
	}
	for i := range secrets.Items {
		add("secret", &secrets.Items[i])
	}
	for i := range configs.Items {
		add("configmap", &configs.Items[i])
	}
	for i := range policies.Items {
		add("policy", &policies.Items[i])
	}
	if len(found) != 4 {
		t.Fatalf("objects of run %s: %v", run, found)
	}
	return all.String()
}
