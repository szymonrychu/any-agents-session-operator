package mcpgateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// idp is a login server that replaces the refresh token and cancels the access token of before at
// every use, and the MCP server behind it, which takes the newest access token only.
type idp struct {
	mu                sync.Mutex
	refresh, access   string
	issued, reused    int
	lifetime          int
	delay             time.Duration
	status            int  // answered instead of a token
	keepRefresh       bool // the answer has no new refresh token
	grants, passwords []string
	called            []string // the login of every request of the MCP server
	mcpStatus         int      // answered to a request with the right login
	static            string   // the login the MCP server takes, instead of the newest token
}

const secretText = "s3cret-of-the-client"

func newIdp() *idp { return &idp{refresh: "first", lifetime: 600} }

func (p *idp) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	time.Sleep(p.delay)
	p.mu.Lock()
	defer p.mu.Unlock()
	_, password, _ := r.BasicAuth()
	p.grants, p.passwords = append(p.grants, r.Form.Get("grant_type")), append(p.passwords, password)
	if p.status != 0 {
		w.WriteHeader(p.status)
		reply(w, "application/json", `{"error":"leak `+password+r.Form.Get("refresh_token")+`"}`)
		return
	}
	if r.Form.Get("grant_type") == "refresh_token" && r.Form.Get("refresh_token") != p.refresh {
		p.reused++
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p.issued++
	p.access = "access-" + strconv.Itoa(p.issued)
	next := ""
	if !p.keepRefresh && r.Form.Get("grant_type") == "refresh_token" {
		p.refresh = "refresh-" + strconv.Itoa(p.issued)
		next = `,"refresh_token":"` + p.refresh + `"`
	}
	reply(w, "application/json", fmt.Sprintf(`{"access_token":%q,"token_type":"Bearer","expires_in":%d%s}`, p.access, p.lifetime, next))
}

func (p *idp) mcp(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	login := r.Header.Get("Authorization")
	p.called = append(p.called, login)
	want := p.static
	if want == "" {
		want = "Bearer " + p.access
	}
	switch {
	case login != want:
		w.WriteHeader(http.StatusUnauthorized)
	case p.mcpStatus != 0:
		w.WriteHeader(p.mcpStatus)
	default:
		reply(w, "application/json", `{"jsonrpc":"2.0","id":1,"result":{}}`)
	}
}

func (p *idp) set(change func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change()
}

func (p *idp) count() (exchanges, reused, calls int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.grants), p.reused, len(p.called)
}

func ref(key string) *v1alpha1.SecretKeyRef { return &v1alpha1.SecretKeyRef{Name: "admin", Key: key} }

// loginServer is an AgentMcpServer of the idp with the oidc grant.
func loginServer(ns, name string, grant v1alpha1.OidcGrant) *v1alpha1.AgentMcpServer {
	oidc := &v1alpha1.McpOidcAuth{
		Grant: grant, TokenURL: "http://auth.tools.svc:8080/token", ClientID: "client", ClientSecretRef: ref("clientSecret"),
	}
	if grant == v1alpha1.GrantRefreshToken {
		oidc.RefreshTokenRef = ref("refresh")
	}
	return &v1alpha1.AgentMcpServer{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1alpha1.McpServerSpec{URL: "http://mcp.tools.svc:8080/mcp", Auth: &v1alpha1.McpAuth{Oidc: oidc}},
	}
}

func adminSecret(ns string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "admin"}, Data: map[string][]byte{
		"clientSecret": []byte(secretText + "\n"), "refresh": []byte("first"), "token": []byte("t1"),
		"user": []byte("u"), "password": []byte("p"),
	}}
}

// gatewayOn is one copy of the gateway that talks to the idp.
func gatewayOn(t *testing.T, kube client.Client, p *idp, c *clock) *Gateway {
	t.Helper()
	g := New(Options{
		Direct: kube, ServiceNamespaces: []string{"tools"},
		Transport: serve(t, map[string]http.HandlerFunc{"auth.tools.svc": p.token, "mcp.tools.svc": p.mcp}),
	})
	g.logins.now, g.logins.retryStore = c.now, 20*time.Millisecond
	t.Cleanup(g.Close)
	return g
}

// ping sends one request and returns the status the server answered.
func ping(g *Gateway, s *v1alpha1.AgentMcpServer) (int, error) {
	resp, err := g.send(context.Background(), s, http.MethodPost, http.Header{}, []byte(`{}`), nil)
	if err != nil {
		return 0, err
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, errors.Join(err, resp.Body.Close())
}

func mustPing(t *testing.T, g *Gateway, s *v1alpha1.AgentMcpServer) {
	t.Helper()
	if status, err := ping(g, s); err != nil || status != http.StatusOK {
		t.Fatalf("status %d, %v", status, err)
	}
}

func fakeKube(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func setSecret(t *testing.T, kube client.Client, ns, key, value string) {
	t.Helper()
	var s corev1.Secret
	if err := kube.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "admin"}, &s); err != nil {
		t.Fatal(err)
	}
	s.Data[key] = []byte(value)
	if err := kube.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
}

func TestSecretLogins(t *testing.T) {
	for name, c := range map[string]struct {
		spec       v1alpha1.McpServerSpec
		key, login string
		changed    string
	}{
		"token": {v1alpha1.McpServerSpec{Auth: &v1alpha1.McpAuth{Token: &v1alpha1.McpTokenAuth{SecretRef: *ref("token")}}},
			"token", "Bearer t1", "Bearer t2"},
		"user and password": {v1alpha1.McpServerSpec{Auth: &v1alpha1.McpAuth{UserPassword: &v1alpha1.McpUserPasswordAuth{
			UsernameRef: *ref("user"), PasswordRef: *ref("password")}}}, "password", "Basic dTpw", "Basic dTp0Mg=="},
		"secret header": {v1alpha1.McpServerSpec{Headers: []v1alpha1.McpHeader{{Name: "Authorization", SecretRef: ref("token")}}},
			"token", "t1", "t2"},
	} {
		t.Run(name, func(t *testing.T) {
			p, clk := newIdp(), &clock{}
			kube := fakeKube(t, adminSecret("sessions"))
			g := gatewayOn(t, kube, p, clk)
			s := loginServer("sessions", "s", "")
			c.spec.URL = s.Spec.URL
			s.Spec = c.spec
			p.static = c.login
			mustPing(t, g, s)

			// A changed Secret is used within the time it is kept.
			setSecret(t, kube, "sessions", c.key, "t2")
			p.set(func() { p.static = c.changed })
			clk.advance(secretTTL)
			mustPing(t, g, s)
			if _, _, calls := p.count(); calls != 2 {
				t.Errorf("%d requests, want 2", calls)
			}

			// And at once after a 401, with one retry.
			setSecret(t, kube, "sessions", c.key, string(adminSecret("sessions").Data[c.key]))
			p.set(func() { p.static = c.login })
			mustPing(t, g, s)
			if _, _, calls := p.count(); calls != 4 {
				t.Errorf("%d requests, want 4", calls)
			}
			// No retry without a new login, nor after anything but a 401.
			for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
				p.set(func() {
					p.static, p.mcpStatus = c.login, status
					if status == http.StatusUnauthorized {
						p.static = "other"
					}
				})
				_, _, before := p.count()
				if got, err := ping(g, s); err != nil || got != status {
					t.Errorf("status %d, %v; want %d", got, err, status)
				}
				if _, _, calls := p.count(); calls != before+1 {
					t.Errorf("%d requests after a %d", calls-before, status)
				}
			}
		})
	}
}

func TestClientCredentials(t *testing.T) {
	p, clk := newIdp(), &clock{}
	p.delay = 20 * time.Millisecond
	kube := fakeKube(t, adminSecret("sessions"))
	g := gatewayOn(t, kube, p, clk)
	s := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if status, err := ping(g, s); err != nil || status != http.StatusOK {
				t.Errorf("status %d, %v", status, err)
			}
		}()
	}
	wg.Wait()
	if n, _, _ := p.count(); n != 1 || p.passwords[0] != secretText {
		t.Fatalf("%d exchanges with %q", n, p.passwords)
	}
	// Renewed before it expires.
	clk.advance(560 * time.Second)
	mustPing(t, g, s)
	if n, _, _ := p.count(); n != 2 {
		t.Errorf("%d exchanges, want 2", n)
	}
	// A failing renewal leaves a token that still works.
	clk.advance(560 * time.Second)
	p.set(func() { p.status = http.StatusInternalServerError })
	mustPing(t, g, s)
	p.set(func() { p.status = 0 })
	clk.advance(firstBackoff)
	mustPing(t, g, s)
	// A rejected token is renewed and the request sent once more.
	p.set(func() { p.access = "cancelled" })
	clk.advance(minRenewal)
	_, _, before := p.count()
	mustPing(t, g, s)
	if _, _, calls := p.count(); calls != before+2 {
		t.Errorf("%d requests, want 2", calls-before)
	}
	// No token: nothing is sent, and the error tells nothing of the request or the answer.
	clk.advance(time.Hour)
	p.set(func() { p.status = http.StatusUnauthorized })
	_, _, before = p.count()
	status, err := ping(g, s)
	if _, login := errors.AsType[loginError](err); !login || strings.Contains(err.Error(), secretText) || strings.Contains(err.Error(), "leak") {
		t.Errorf("status %d, %v", status, err)
	}
	if _, _, calls := p.count(); calls != before {
		t.Error("a request was sent without a token")
	}
}

func TestTokenEndpointRules(t *testing.T) {
	for address, want := range map[string]string{
		"http://auth.example.com/token":    "only to a Service",
		"http://auth.other.svc/token":      "not listed",
		"https://10.0.0.1/token":           "DNS name",
		"http://redirect.tools.svc/token":  "answers 307",
		"http://endless.tools.svc/token":   "cannot be used",
		"http://not-json.tools.svc/token":  "cannot be used",
		"http://bad-token.tools.svc/token": "cannot be used",
	} {
		p := newIdp()
		g := New(Options{
			Direct: fakeKube(t, adminSecret("sessions")), ServiceNamespaces: []string{"tools"},
			Transport: serve(t, map[string]http.HandlerFunc{
				"auth.tools.svc": p.token,
				"redirect.tools.svc": func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://auth.tools.svc/token", http.StatusTemporaryRedirect)
				},
				"endless.tools.svc": func(w http.ResponseWriter, _ *http.Request) {
					reply(w, "application/json", `{"access_token":"`+strings.Repeat("a", maxTokenAnswer)+`"}`)
				},
				"not-json.tools.svc": func(w http.ResponseWriter, _ *http.Request) { reply(w, "text/plain", "leak") },
				"bad-token.tools.svc": func(w http.ResponseWriter, _ *http.Request) {
					reply(w, "application/json", `{"access_token":"leak\n"}`)
				},
			}),
		})
		s := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)
		s.Spec.Auth.Oidc.TokenURL = address
		_, err := ping(g, s)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "leak") {
			t.Errorf("%s: %v, want %q", address, err, want)
		}
		if n, _, _ := p.count(); n != 0 {
			t.Errorf("%s: the token endpoint was reached", address)
		}
		g.Close()
	}
}

func TestOauthName(t *testing.T) {
	long := strings.Repeat("a", 235) + ".-." + strings.Repeat("b", 15)
	seen := map[string]bool{}
	for _, name := range []string{"s", strings.Repeat("a", 243), strings.Repeat("a", 244), long, long + "c"} {
		got := oauthName(name)
		if errs := validation.IsDNS1123Subdomain(got); len(errs) > 0 || seen[got] {
			t.Errorf("%d characters: %q %v", len(name), got, errs)
		}
		seen[got] = true
	}
}

// refreshWorld is a namespace of the API server with a server of the grant RefreshToken.
func refreshWorld(t *testing.T, name string) *v1alpha1.AgentMcpServer {
	t.Helper()
	ns := namespace(t)
	s := loginServer(ns, name, v1alpha1.GrantRefreshToken)
	create(t, adminSecret(ns), s)
	return s
}

func stored(t *testing.T, s *v1alpha1.AgentMcpServer) *corev1.Secret {
	t.Helper()
	var out corev1.Secret
	key := types.NamespacedName{Namespace: s.Namespace, Name: oauthName(s.Name)}
	if err := api.kube.Get(context.Background(), key, &out); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return &out
}

func TestRefreshToken(t *testing.T) {
	p, clk := newIdp(), &clock{}
	// A name too long for the suffix still gives a Secret and a Lease.
	s := refreshWorld(t, strings.Repeat("long-", 49)+"end")
	g := gatewayOn(t, api.kube, p, clk)
	mustPing(t, g, s)
	secret := stored(t, s)
	if string(secret.Data[keyRefresh]) != "refresh-1" || len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].UID != s.UID {
		t.Fatalf("stored %q owned by %v", secret.Data, secret.OwnerReferences)
	}
	var lease coordinationv1.Lease
	if err := api.kube.Get(context.Background(), client.ObjectKeyFromObject(secret), &lease); err != nil || lease.Spec.HolderIdentity != nil {
		t.Fatalf("lease %+v, %v", lease.Spec, err)
	}

	// After a restart the stored token is used as it is, and renewed with the stored refresh token.
	g = gatewayOn(t, api.kube, p, clk)
	mustPing(t, g, s)
	clk.advance(10 * time.Minute)
	p.set(func() { p.keepRefresh = true })
	mustPing(t, g, s)
	// An answer without a refresh token keeps the old one.
	if n, reused, _ := p.count(); n != 2 || reused != 0 || string(stored(t, s).Data[keyRefresh]) != "refresh-1" {
		t.Fatalf("%d exchanges, %d reused, %q", n, reused, stored(t, s).Data)
	}
	// A new value of the admin replaces the stored one.
	setSecret(t, api.kube, s.Namespace, "refresh", "second")
	p.set(func() { p.refresh, p.keepRefresh = "second", false })
	clk.advance(secretTTL)
	mustPing(t, g, s)
	if n, reused, _ := p.count(); n != 3 || reused != 0 || string(stored(t, s).Data[keyRefresh]) != "refresh-3" {
		t.Fatalf("%d exchanges, %d reused, %q", n, reused, stored(t, s).Data)
	}
}

// A Secret of the name that the server does not own is neither used nor changed.
func TestRefreshTokenForeignSecret(t *testing.T) {
	p := newIdp()
	s := refreshWorld(t, "s")
	create(t, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: oauthName(s.Name), OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "v1", Kind: "ConfigMap", Name: "s", UID: "another"},
		}},
		Data: map[string][]byte{keyAccess: []byte("theirs")},
	})
	_, err := ping(gatewayOn(t, api.kube, p, &clock{}), s)
	if err == nil || !strings.Contains(err.Error(), "not owned by this AgentMcpServer") {
		t.Fatal(err)
	}
	if n, _, calls := p.count(); n != 0 || calls != 0 || string(stored(t, s).Data[keyAccess]) != "theirs" {
		t.Errorf("%d exchanges, %d requests, %q", n, calls, stored(t, s).Data)
	}
}

// failingStore refuses to write Secrets while failures are left.
type failingStore struct {
	client.Client
	mu       sync.Mutex
	failures int
}

func (f *failingStore) Create(ctx context.Context, o client.Object, opts ...client.CreateOption) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, secret := o.(*corev1.Secret); secret && f.failures > 0 {
		f.failures--
		return errors.New("the API server is away")
	}
	return f.Client.Create(ctx, o, opts...)
}

func TestRefreshTokenStoreFails(t *testing.T) {
	p := newIdp()
	s := refreshWorld(t, "s")
	g := gatewayOn(t, &failingStore{Client: api.kube, failures: 3}, p, &clock{})
	// The token is not used before it is stored.
	if _, err := ping(g, s); err == nil {
		t.Fatal("used a token that is not stored")
	}
	if _, _, calls := p.count(); calls != 0 {
		t.Fatal("a request was sent")
	}
	// It is stored without another exchange, and no request.
	for deadline := time.Now().Add(3 * time.Second); string(stored(t, s).Data[keyRefresh]) == ""; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("not stored")
		}
	}
	mustPing(t, g, s)
	if n, _, _ := p.count(); n != 1 {
		t.Errorf("%d exchanges", n)
	}
}

// Two copies renew the tokens of one server: the refresh token works once, and every renewal
// cancels the access token the other copy holds.
func TestRefreshTokenTwoCopies(t *testing.T) {
	p, clk := newIdp(), &clock{}
	p.delay = 100 * time.Millisecond
	s := refreshWorld(t, "s")
	copies := []*Gateway{gatewayOn(t, api.kube, p, clk), gatewayOn(t, api.kube, p, clk)}
	for round := range 3 {
		var wg sync.WaitGroup
		for _, g := range slices.Repeat(copies, 3) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, err := ping(g, s); err != nil || status != http.StatusOK {
					t.Errorf("round %d: status %d, %v", round, status, err)
				}
			}()
		}
		wg.Wait()
		clk.advance(10 * time.Minute)
	}
	// One copy renews on its own; the other learns of it from the 401.
	mustPing(t, copies[0], s)
	clk.advance(time.Second)
	mustPing(t, copies[1], s)
	mustPing(t, copies[0], s)
	if n, reused, _ := p.count(); reused != 0 || n != 4 {
		t.Errorf("%d exchanges, %d with a used refresh token; want 4 and 0", n, reused)
	}
}

func TestRefreshTokenChangedConfiguration(t *testing.T) {
	p, moved, clk := newIdp(), newIdp(), &clock{}
	kube := fakeKube(t, adminSecret("sessions"))
	s := loginServer("sessions", "s", v1alpha1.GrantRefreshToken)
	g := New(Options{Direct: kube, ServiceNamespaces: []string{"tools"}, Transport: serve(t, map[string]http.HandlerFunc{
		"auth.tools.svc": p.token, "new.tools.svc": moved.token, "mcp.tools.svc": p.mcp,
	})})
	t.Cleanup(g.Close)
	g.logins.now = clk.now
	mustPing(t, g, s)

	// Other scopes or another client secret renew at once, with the rotated refresh token: the
	// admin's is used up.
	s.Spec.Auth.Oidc.Scopes = []string{"narrow"}
	mustPing(t, g, s)
	setSecret(t, kube, "sessions", "clientSecret", "other")
	clk.advance(secretTTL)
	mustPing(t, g, s)
	if n, reused, _ := p.count(); n != 3 || reused != 0 {
		t.Fatalf("%d exchanges, %d with a used refresh token", n, reused)
	}
	// The rotated token does not go to another token endpoint.
	s.Spec.Auth.Oidc.TokenURL = "http://new.tools.svc/token"
	_, _ = ping(g, s)
	if n, reused, _ := moved.count(); n != 1 || reused != 0 {
		t.Errorf("%d exchanges, %d with a token of another endpoint", n, reused)
	}
}

func TestFailedExchangeBacksOff(t *testing.T) {
	p, clk := newIdp(), &clock{}
	p.status, p.delay = http.StatusServiceUnavailable, 50*time.Millisecond
	kube := fakeKube(t, adminSecret("sessions"))
	s := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)
	g := gatewayOn(t, kube, p, clk)
	exchanges := func(want int) {
		t.Helper()
		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() { _, _ = ping(g, s) })
		}
		wg.Wait()
		if n, _, _ := p.count(); n != want {
			t.Errorf("%d exchanges, want %d", n, want)
		}
	}
	exchanges(1)
	clk.advance(firstBackoff)
	exchanges(2)
	clk.advance(firstBackoff) // the second pause is twice as long
	exchanges(2)
	// A changed Secret ends the pause.
	setSecret(t, kube, "sessions", "clientSecret", "other")
	clk.advance(secretTTL - 2*firstBackoff)
	exchanges(3)
}

// Copy a has the admin's value of before while copy b already used up the new one.
func TestRefreshTokenReplacedWhileCached(t *testing.T) {
	p, clk := newIdp(), &clock{}
	p.lifetime = 20
	kube := fakeKube(t, adminSecret("sessions"))
	s := loginServer("sessions", "s", v1alpha1.GrantRefreshToken)
	a, b := gatewayOn(t, kube, p, clk), gatewayOn(t, kube, p, clk)
	mustPing(t, a, s)
	clk.advance(16 * time.Second)
	p.lifetime = 3600
	mustPing(t, a, s) // its token is read now
	clk.advance(15 * time.Second)
	mustPing(t, a, s) // and the admin's Secret now
	setSecret(t, kube, "sessions", "refresh", "second")
	p.set(func() { p.refresh = "second" })
	mustPing(t, b, s)
	clk.advance(16 * time.Second) // a reads its token again, not yet the admin's Secret
	_, err := ping(a, s)
	if _, reused, _ := p.count(); err != nil || reused != 0 {
		t.Errorf("%v, %d used up refresh tokens sent", err, reused)
	}
}

func TestLoginOfAGoneServerIsDropped(t *testing.T) {
	p := newIdp()
	g := gatewayOn(t, fakeKube(t, adminSecret("sessions")), p, &clock{})
	s := loginServer("sessions", "s", v1alpha1.GrantClientCredentials)
	s.UID = "u"
	mustPing(t, g, s)
	// A token that is not stored yet is kept: losing it would use up the refresh token.
	g.logins.server("kept").pending = &pending{}
	g.Forget(s)
	g.Forget(&v1alpha1.AgentMcpServer{ObjectMeta: metav1.ObjectMeta{UID: "kept"}})
	if _, gone := g.logins.servers["u"]; gone || g.logins.servers["kept"] == nil {
		t.Errorf("%v", g.logins.servers)
	}
}
