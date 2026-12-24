// Package mcpauth is the login of the MCP server: a static token, an OIDC access token, or both.
package mcpauth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/oauthex"
)

const (
	path         = "/mcp"
	metadataPath = "/.well-known/oauth-protected-resource" + path
	minToken     = 32
	logPause     = 10 * time.Second
)

// Config names the logins that are open.
type Config struct{ TokenFile, Issuer, Audience, PublicURL string }

// Login is who a request comes from.
type Login struct {
	Kind            string // "token" or "oidc"
	Subject, Client string // sub and azp of an OIDC token
}

// Auth checks the login of each request.
type Auth struct {
	config Config
	now    func() time.Time

	// Set with an issuer only: how to reach the login server.
	discovery, keys context.Context
	fetch           *paused // of the keys

	mu       sync.Mutex
	verifier *oidc.IDTokenVerifier // nil until the discovery worked
	trying   bool
	tried    time.Time

	refused, unusable every
}

// New refuses a configuration without a login. It does not need the login server to be up.
// It does not wait for the discovery either. ctx is that of the process.
func New(ctx context.Context, c Config) (*Auth, error) {
	switch {
	case (c.Issuer == "") != (c.Audience == ""):
		return nil, errors.New("an OIDC issuer and an audience need each other")
	case c.TokenFile == "" && c.Issuer == "":
		return nil, errors.New("no login: neither a token file nor an OIDC issuer")
	}
	if c.PublicURL != "" {
		u, err := url.Parse(c.PublicURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
			strings.TrimSuffix(u.Path, "/") != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, errors.New("the public URL is https://host, without a path or query")
		}
		c.PublicURL = u.Scheme + "://" + u.Host
	}
	a := &Auth{config: c, now: time.Now}
	if c.TokenFile != "" {
		if _, err := a.token(); err != nil {
			return nil, err
		}
	}
	if c.Issuer != "" {
		a.startDiscovery(ctx)
	}
	return a, nil
}

type loginKey struct{}

// From is the login of a request that passed Handler.
func From(ctx context.Context) Login {
	l, _ := ctx.Value(loginKey{}).(Login)
	return l
}

// Handler serves next at /mcp for requests with a valid login, and the metadata document.
func (a *Auth) Handler(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	challenge := ""
	if a.config.Issuer != "" && a.config.PublicURL != "" {
		challenge = `resource_metadata="` + a.config.PublicURL + metadataPath + `"`
		mux.Handle(metadataPath, auth.ProtectedResourceMetadataHandler(&oauthex.ProtectedResourceMetadata{
			Resource:               a.config.PublicURL + path,
			AuthorizationServers:   []string{a.config.Issuer},
			BearerMethodsSupported: []string{"header"},
		}))
	}
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		login, reason := a.check(r)
		switch reason {
		case "":
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), loginKey{}, login)))
		case unavailable:
			http.Error(w, "the login server cannot be reached", http.StatusServiceUnavailable)
		default:
			var params []string
			if reason != missing {
				params = []string{`error="invalid_token"`, `error_description="` + reason + `"`}
				if a.refused.ok(a.now()) {
					slog.Warn("mcp login refused", "reason", reason)
				}
			}
			if challenge != "" {
				params = append(params, challenge)
			}
			w.Header().Set("WWW-Authenticate", strings.TrimSpace("Bearer "+strings.Join(params, ", ")))
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}
	})
	return mux
}

// Why a request does not pass, beside the reasons of a refused token.
const (
	missing     = "missing"
	unavailable = "unavailable"
	malformed   = "malformed"

	badSignature = "bad signature"
)

// check returns an empty reason for a request that passes.
func (a *Auth) check(r *http.Request) (Login, string) {
	headers := r.Header.Values("Authorization")
	if len(headers) == 0 {
		return Login{}, missing
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	if len(headers) > 1 || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return Login{}, missing
	}
	if a.config.TokenFile != "" {
		static, err := a.token()
		if err != nil && a.unusable.ok(a.now()) {
			slog.Error("the static mcp login is closed", "err", err)
		}
		x, y := sha256.Sum256([]byte(static)), sha256.Sum256([]byte(token))
		if err == nil && subtle.ConstantTimeCompare(x[:], y[:]) == 1 {
			return Login{Kind: "token"}, ""
		}
	}
	if a.config.Issuer == "" {
		return Login{}, malformed
	}
	return a.checkOIDC(r.Context(), token)
}

// token reads the static token anew, so that a changed Secret works without a restart.
func (a *Auth) token() (string, error) {
	raw, err := os.ReadFile(a.config.TokenFile)
	if err != nil {
		return "", fmt.Errorf("mcp token: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if len(token) < minToken {
		return "", fmt.Errorf("mcp token: fewer than %d characters in %s", minToken, a.config.TokenFile)
	}
	return token, nil
}

// every lets a log line through once in logPause.
type every struct {
	mu   sync.Mutex
	last time.Time
}

func (e *every) ok(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if now.Sub(e.last) < logPause {
		return false
	}
	e.last = now
	return true
}
