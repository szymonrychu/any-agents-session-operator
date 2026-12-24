package mcpauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

const (
	loginTimeout   = 10 * time.Second
	discoveryPause = 10 * time.Second
	keyPause       = 30 * time.Second
	skew           = 30 * time.Second
	maxAnswer      = 1 << 20
	maxClaim       = 128
)

// The asymmetric algorithms; never "none" or HMAC.
var algorithms = []jose.SignatureAlgorithm{
	jose.RS256, jose.RS384, jose.RS512, jose.PS256, jose.PS384, jose.PS512,
	jose.ES256, jose.ES384, jose.ES512, jose.EdDSA,
}

// startDiscovery makes the clients of the login server and tries it once in the background.
// The key set keeps the context it is made with for later fetches, so both come from ctx.
func (a *Auth) startDiscovery(ctx context.Context) {
	limited := capped{&http.Client{Timeout: loginTimeout}}
	a.discovery = oidc.ClientContext(ctx, &http.Client{Transport: limited})
	a.fetch = &paused{next: limited, now: func() time.Time { return a.now() }}
	a.keys = oidc.ClientContext(ctx, &http.Client{Transport: a.fetch})
	a.trying, a.tried = true, a.now()
	go a.discover()
}

// idTokens is the verifier, or nil while the login server was not reached.
func (a *Auth) idTokens() *oidc.IDTokenVerifier {
	a.mu.Lock()
	v := a.verifier
	if v != nil || a.trying || a.now().Sub(a.tried) < discoveryPause {
		a.mu.Unlock()
		return v
	}
	a.trying, a.tried = true, a.now()
	a.mu.Unlock()
	return a.discover()
}

// discover is called by the one that set trying.
func (a *Auth) discover() *oidc.IDTokenVerifier {
	var verifier *oidc.IDTokenVerifier
	provider, err := oidc.NewProvider(a.discovery, a.config.Issuer)
	if err != nil {
		slog.Error("mcp login server not reachable", "err", cut(err.Error(), 200))
	} else {
		supported := make([]string, len(algorithms))
		for i, alg := range algorithms {
			supported[i] = string(alg)
		}
		// exp and nbf are checked here, with a skew of our own.
		verifier = provider.VerifierContext(a.keys, &oidc.Config{
			ClientID: a.config.Audience, SupportedSigningAlgs: supported, SkipExpiryCheck: true,
		})
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.verifier, a.trying = verifier, false
	return verifier
}

func (a *Auth) checkOIDC(ctx context.Context, token string) (Login, string) {
	signed, err := jose.ParseSignedCompact(token, algorithms)
	if err != nil {
		return Login{}, malformed
	}
	verifier := a.idTokens()
	if verifier == nil {
		return Login{}, unavailable
	}
	verified, err := verifier.Verify(ctx, token)
	if err != nil {
		reason := a.why(signed.UnsafePayloadWithoutVerification())
		// Without the keys a token is not known to be forged, and 401 makes a client drop it.
		if reason == badSignature && a.fetch.failed.Load() {
			reason = unavailable
		}
		return Login{}, reason
	}
	var claims struct {
		NotBefore *float64 `json:"nbf"`
		Subject   string   `json:"sub"`
		Client    string   `json:"azp"`
	}
	if verified.Claims(&claims) != nil || verified.Expiry.IsZero() {
		return Login{}, malformed
	}
	now := a.now()
	if now.After(verified.Expiry.Add(skew)) {
		return Login{}, "expired"
	}
	if claims.NotBefore != nil && float64(now.Add(skew).Unix()) < *claims.NotBefore {
		return Login{}, "not yet valid"
	}
	return Login{Kind: "oidc", Subject: cut(claims.Subject, maxClaim), Client: cut(claims.Client, maxClaim)}, ""
}

// why names the refusal of a token; go-oidc has no typed errors.
func (a *Auth) why(payload []byte) string {
	var claims struct {
		Issuer   string       `json:"iss"`
		Audience jwt.Audience `json:"aud"`
	}
	switch {
	case json.Unmarshal(payload, &claims) != nil:
		return malformed
	case claims.Issuer != a.config.Issuer:
		return "wrong issuer"
	case !slices.Contains(claims.Audience, a.config.Audience):
		return "wrong audience"
	}
	return badSignature
}

// cut keeps at most n bytes of s, at a character boundary.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

// capped bounds the answers of the login server in time and size. Redirects are followed by its
// client.
type capped struct{ client *http.Client }

func (c capped) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := c.client.Do(r.Clone(r.Context()))
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswer))
	if err != nil {
		return nil, err
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	return response, nil
}

// paused answers from the last good key set while the last fetch is younger than keyPause, so
// that forged key ids cannot flood the login server. failed says that the last fetch gave no
// keys; each such fetch is logged once.
type paused struct {
	next http.RoundTripper
	now  func() time.Time

	failed atomic.Bool

	mu      sync.Mutex
	fetched time.Time
	good    []byte
}

func (p *paused) RoundTrip(r *http.Request) (*http.Response, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now := p.now(); p.fetched.IsZero() || now.Sub(p.fetched) >= keyPause {
		p.fetched = now
		good, err := p.keys(r)
		p.failed.Store(err != nil)
		if err != nil {
			slog.Error("mcp login keys not fetched", "url", r.URL.Redacted(), "err", cut(err.Error(), 200))
			return nil, err
		}
		p.good = good
	}
	if p.good == nil {
		return nil, errors.New("no keys from the login server yet")
	}
	return &http.Response{
		StatusCode: http.StatusOK, Header: http.Header{},
		Body: io.NopCloser(bytes.NewReader(p.good)), Request: r,
	}, nil
}

// keys fetches the key set; an answer without a key is a failure.
func (p *paused) keys(r *http.Request) ([]byte, error) {
	response, err := p.next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	// Key by key, as go-oidc does: one of an unsupported kind must not spoil the set.
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	usable := func(raw json.RawMessage) bool { return new(jose.JSONWebKey).UnmarshalJSON(raw) == nil }
	if err := json.Unmarshal(body, &set); err != nil || !slices.ContainsFunc(set.Keys, usable) {
		return nil, errors.New("no key set in the answer")
	}
	return body, nil
}
