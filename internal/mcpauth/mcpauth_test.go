package mcpauth

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"github.com/szymonrychu/any-agents-session-operator/internal/testing/fakelogin"
)

const audience = "session-data"

// secret is a static token made at run time.
func secret() string { return rand.Text() + rand.Text() }

func tokenFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, content)
	return path
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func login(t *testing.T) *fakelogin.Server {
	t.Helper()
	s := fakelogin.New(audience)
	t.Cleanup(s.Close)
	return s
}

func open(t *testing.T, c Config) *Auth {
	t.Helper()
	a, err := New(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// call sends a request through a.Handler; the served handler writes who passed.
func call(t *testing.T, a *Auth, path, authorization string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil)
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	a.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(From(r.Context()))
	})).ServeHTTP(w, r)
	return w
}

func bearer(t *testing.T, a *Auth, token string) *httptest.ResponseRecorder {
	t.Helper()
	return call(t, a, "/mcp", "Bearer "+token)
}

func expect(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status %d, want %d: %s %s", w.Code, status, w.Header().Get("WWW-Authenticate"), w.Body)
	}
}

// eventually waits out the discovery that runs since New.
func eventually(t *testing.T, a *Auth, token string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for bearer(t, a, token).Code != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("the token never passed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}

func logs(t *testing.T) *lockedBuffer {
	t.Helper()
	b, before := &lockedBuffer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(b, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	return b
}

func TestStaticToken(t *testing.T) {
	token := secret()
	path := tokenFile(t, token+"\n")
	a := open(t, Config{TokenFile: path})

	expect(t, bearer(t, a, token), http.StatusOK)
	for _, header := range []string{"", "Bearer " + secret(), "Bearer " + token[:40], "Bearer ", "Basic " + token, token} {
		w := call(t, a, "/mcp", header)
		expect(t, w, http.StatusUnauthorized)
		if got := w.Header().Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer") {
			t.Errorf("WWW-Authenticate %q", got)
		}
	}

	next := secret()
	write(t, path, next)
	expect(t, bearer(t, a, next), http.StatusOK)
	expect(t, bearer(t, a, token), http.StatusUnauthorized)

	write(t, path, "tenletters")
	expect(t, bearer(t, a, "tenletters"), http.StatusUnauthorized)
	expect(t, bearer(t, a, next), http.StatusUnauthorized)

	for name, c := range map[string]Config{
		"missing file":            {TokenFile: filepath.Join(t.TempDir(), "none")},
		"short token":             {TokenFile: path},
		"no login":                {},
		"issuer without audience": {TokenFile: tokenFile(t, token), Issuer: "https://login.example.com"},
		"audience without issuer": {TokenFile: tokenFile(t, token), Audience: audience},
		"path in public URL":      {TokenFile: tokenFile(t, token), PublicURL: "https://example.com/data"},
		"query in public URL":     {TokenFile: tokenFile(t, token), PublicURL: "https://example.com?a=b"},
	} {
		if _, err := New(t.Context(), c); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
}

func TestOIDCToken(t *testing.T) {
	log := logs(t)
	server, other := login(t), login(t)
	a := open(t, Config{Issuer: server.Issuer(), Audience: audience})
	eventually(t, a, server.Token(nil))

	now := time.Now()
	in := func(d time.Duration) int64 { return now.Add(d).Unix() }
	header := func(alg string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"` + alg + `","kid":"key-1"}`))
	}
	_, payload, _ := strings.Cut(server.Token(nil), ".")
	payload, _, _ = strings.Cut(payload, ".")

	for _, c := range []struct {
		name, token, reason string
	}{
		{"valid", server.Token(nil), ""},
		{"aud as list", server.Token(map[string]any{"aud": []string{"other", audience}}), ""},
		{"wrong audience", server.Token(map[string]any{"aud": "other"}), "wrong audience"},
		{"wrong issuer", server.Token(map[string]any{"iss": other.Issuer()}), "wrong issuer"},
		{"other key, same id", other.Token(map[string]any{"iss": server.Issuer()}), "bad signature"},
		{"none", header("none") + "." + payload + ".", "malformed"},
		{"HS256 with the public key", hmacToken(t, server), "malformed"},
		{"no JWT", secret(), "malformed"},
		{"no exp", server.Token(map[string]any{"exp": nil}), "malformed"},
		{"exp 20 s ago", server.Token(map[string]any{"exp": in(-20 * time.Second)}), ""},
		{"exp 40 s ago", server.Token(map[string]any{"exp": in(-40 * time.Second)}), "expired"},
		{"nbf in 20 s", server.Token(map[string]any{"nbf": in(20 * time.Second)}), ""},
		{"nbf in 40 s", server.Token(map[string]any{"nbf": in(40 * time.Second)}), "not yet valid"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a.refused = every{} // each refusal is logged, so that the log can be searched
			w := bearer(t, a, c.token)
			if c.reason == "" {
				expect(t, w, http.StatusOK)
				return
			}
			expect(t, w, http.StatusUnauthorized)
			want := `error="invalid_token", error_description="` + c.reason + `"`
			if got := w.Header().Get("WWW-Authenticate"); !strings.Contains(got, want) {
				t.Errorf("WWW-Authenticate %q, want %q", got, want)
			}
			parts := strings.Split(c.token, ".")
			seen := fmt.Sprint(w.Header(), w.Body.String(), log.String())
			for _, part := range parts {
				if len(part) > 0 && strings.Contains(seen, part) {
					t.Errorf("the token is quoted: %s", seen)
				}
			}
		})
	}
	if !strings.Contains(log.String(), "expired") {
		t.Errorf("the reason is not logged: %s", log.String())
	}
}

// hmacToken signs the claims of a valid token with the public key of the server as HMAC key.
func hmacToken(t *testing.T, server *fakelogin.Server) string {
	t.Helper()
	response, err := http.Get(server.Issuer() + "/keys")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var set jose.JSONWebKeySet
	if err := json.NewDecoder(response.Body).Decode(&set); err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(set.Keys[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(server.Token(nil), ".")[1])
	if err != nil {
		t.Fatal(err)
	}
	return sign(t, jose.HS256, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), "key-1", payload)
}

func sign(t *testing.T, alg jose.SignatureAlgorithm, key any, kid string, payload []byte) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: key},
		(&jose.SignerOptions{}).WithHeader("kid", kid))
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(payload)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signed.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestBothLogins(t *testing.T) {
	server, token := login(t), secret()
	a := open(t, Config{TokenFile: tokenFile(t, token), Issuer: server.Issuer(), Audience: audience})
	access := server.Token(map[string]any{"sub": "someone", "azp": strings.Repeat("c", 200)})
	eventually(t, a, access)

	for bearerToken, want := range map[string]Login{
		token:  {Kind: "token"},
		access: {Kind: "oidc", Subject: "someone", Client: strings.Repeat("c", 128)},
	} {
		w := bearer(t, a, bearerToken)
		expect(t, w, http.StatusOK)
		var got Login
		if err := json.NewDecoder(w.Body).Decode(&got); err != nil || got != want {
			t.Errorf("From = %+v (%v), want %+v", got, err, want)
		}
	}
}

func TestLoginServerDown(t *testing.T) {
	server, token := login(t), secret()
	server.SetDown(true)
	a := open(t, Config{TokenFile: tokenFile(t, token), Issuer: server.Issuer(), Audience: audience})
	access := server.Token(nil)

	expect(t, bearer(t, a, token), http.StatusOK)
	expect(t, bearer(t, a, access), http.StatusServiceUnavailable)

	server.SetDown(false)
	later := time.Now().Add(discoveryPause)
	a.now = func() time.Time { return later }
	eventually(t, a, access)

	server.SetDown(true)
	a.now = func() time.Time { return later.Add(time.Minute) }
	expect(t, bearer(t, a, access), http.StatusOK)
}

// refetched sends the token until the key endpoint is asked again, and wants want then. go-oidc
// releases a fetch after it answered, so a request right after one can still join it and get its
// answer, which is stale.
func refetched(t *testing.T, a *Auth, server *fakelogin.Server, token string, stale, want int) {
	t.Helper()
	fetches, deadline := server.KeyFetches(), time.Now().Add(time.Minute)
	for {
		w := bearer(t, a, token)
		if server.KeyFetches() > fetches {
			expect(t, w, want)
			return
		}
		expect(t, w, stale)
		if time.Now().After(deadline) {
			t.Fatal("the keys were not fetched again")
		}
	}
}

func TestKeyRotation(t *testing.T) {
	log := logs(t)
	server := login(t)
	a := open(t, Config{Issuer: server.Issuer(), Audience: audience})
	now := time.Now()
	a.now = func() time.Time { return now }
	eventually(t, a, server.Token(nil))

	server.Rotate()
	fresh := server.Token(nil)
	expect(t, bearer(t, a, fresh), http.StatusUnauthorized)
	now = now.Add(keyPause)
	refetched(t, a, server, fresh, http.StatusUnauthorized, http.StatusOK)

	// While the keys cannot be fetched, a token with an unknown key is not known to be forged.
	server.Rotate()
	fresh = server.Token(nil)
	for n, fail := range []func(){
		func() { server.SetDown(true) },
		func() { server.SetDown(false); server.SetKeys(`{"keys":[]}`) },
		func() { server.SetKeys("null") },
	} {
		fail()
		now = now.Add(keyPause)
		stale := http.StatusServiceUnavailable
		if n == 0 {
			stale = http.StatusUnauthorized // the fetch before worked
		}
		refetched(t, a, server, fresh, stale, http.StatusServiceUnavailable)
		fetches := server.KeyFetches()
		for range 3 {
			expect(t, bearer(t, a, fresh), http.StatusServiceUnavailable)
		}
		if got := server.KeyFetches(); got != fetches {
			t.Errorf("%d key fetches within the pause", got-fetches)
		}
		if got := strings.Count(log.String(), "mcp login keys not fetched"); got != n+1 {
			t.Errorf("%d log lines after %d failed fetches: %s", got, n+1, log.String())
		}
	}
	server.SetKeys("")
	now = now.Add(keyPause)
	refetched(t, a, server, fresh, http.StatusServiceUnavailable, http.StatusOK)

	// A key of a kind that is not supported does not make the set unusable.
	server.Rotate()
	fresh = server.Token(nil)
	server.AddKey(`{"kty":"EC","crv":"secp256k1","alg":"ES256K","kid":"other","x":"AA","y":"AA"}`)
	now = now.Add(keyPause)
	refetched(t, a, server, fresh, http.StatusUnauthorized, http.StatusOK)

	now = now.Add(keyPause)
	before := server.KeyFetches()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := json.Marshal(map[string]any{"iss": server.Issuer(), "aud": audience, "exp": now.Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		expect(t, bearer(t, a, sign(t, jose.EdDSA, key, fmt.Sprint("forged-", i), claims)), http.StatusUnauthorized)
	}
	if got := server.KeyFetches() - before; got > 1 {
		t.Errorf("%d key fetches for forged tokens", got)
	}
}

func TestMetadata(t *testing.T) {
	server := login(t)
	const path = "/.well-known/oauth-protected-resource/mcp"
	c := Config{Issuer: server.Issuer(), Audience: audience, PublicURL: "https://data.example.com"}
	a := open(t, c)

	w := call(t, a, "/mcp", "")
	expect(t, w, http.StatusUnauthorized)
	if got, want := w.Header().Get("WWW-Authenticate"), `Bearer resource_metadata="`+c.PublicURL+path+`"`; got != want {
		t.Errorf("WWW-Authenticate %q, want %q", got, want)
	}
	w = call(t, a, path, "")
	expect(t, w, http.StatusOK)
	var document struct {
		Resource string   `json:"resource"`
		Servers  []string `json:"authorization_servers"`
	}
	body, _ := io.ReadAll(w.Body)
	if err := json.Unmarshal(body, &document); err != nil {
		t.Fatal(err)
	}
	if document.Resource != c.PublicURL+"/mcp" || len(document.Servers) != 1 || document.Servers[0] != server.Issuer() {
		t.Errorf("document %s", body)
	}

	c.PublicURL = ""
	a = open(t, c)
	if got := call(t, a, "/mcp", "").Header().Get("WWW-Authenticate"); got != "Bearer" {
		t.Errorf("WWW-Authenticate %q", got)
	}
	expect(t, call(t, a, path, ""), http.StatusNotFound)
}
