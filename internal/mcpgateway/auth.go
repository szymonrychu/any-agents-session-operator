package mcpgateway

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

const (
	// secretTTL is how long a Secret is used without reading it again.
	secretTTL = 30 * time.Second
	// errLogin is what the agent reads of a failed login.
	errLogin = "the gateway cannot log in to this MCP server"
)

// loginError is why there is no login. It never holds a secret, a token or an answer of a token
// endpoint.
type loginError struct{ err error }

func (e loginError) Error() string { return "no login: " + e.err.Error() }
func (e loginError) Unwrap() error { return e.err }

// logins holds the logins of the servers. Tokens live in memory, except those of the grant
// RefreshToken, which another copy or a restart must not lose.
type logins struct {
	kube       client.Client // without a cache
	http       *http.Client
	namespaces map[string]bool
	identity   string // of this copy, in the Leases
	closing    <-chan struct{}
	now        func() time.Time
	retryStore time.Duration // first pause before a new token is stored again

	mu      sync.Mutex
	servers map[types.UID]*serverLogin
}

// serverLogin is the state of one server; lock guards it and allows one renewal at a time.
type serverLogin struct {
	lock    chan struct{}
	secrets map[string]cachedSecret
	token   *token
	pending *pending
	failed  failure
	gone    bool // the server is deleted
}

type cachedSecret struct {
	data map[string][]byte
	at   time.Time
}

func newLogins(kube client.Client, transport http.RoundTripper, namespaces map[string]bool, closing <-chan struct{}) *logins {
	return &logins{
		kube: kube, namespaces: namespaces, closing: closing, identity: uuid.NewString(),
		now: time.Now, retryStore: time.Second, servers: map[types.UID]*serverLogin{},
		http: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (l *logins) server(uid types.UID) *serverLogin {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.servers[uid]
	if s == nil {
		s = &serverLogin{lock: make(chan struct{}, 1), secrets: map[string]cachedSecret{}}
		l.servers[uid] = s
	}
	return s
}

// forget drops the state of a deleted server, but never a token that is not stored yet: that
// goes once it is.
func (l *logins) forget(uid types.UID) {
	l.mu.Lock()
	s := l.servers[uid]
	l.mu.Unlock()
	if s == nil {
		return
	}
	s.lock <- struct{}{}
	defer func() { <-s.lock }()
	s.gone = true
	if s.pending == nil {
		l.drop(uid)
	}
}

func (l *logins) drop(uid types.UID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.servers, uid)
}

// headers are the login headers of a server. rejected are those it just answered 401 to: its
// Secrets are read again, and a token it rejected is renewed.
func (l *logins) headers(ctx context.Context, server *v1alpha1.AgentMcpServer, rejected http.Header) (http.Header, error) {
	if !hasCredential(server) {
		return http.Header{}, nil
	}
	s := l.server(server.UID)
	select {
	case s.lock <- struct{}{}:
	case <-ctx.Done():
		return nil, loginError{ctx.Err()}
	}
	defer func() { <-s.lock }()
	read := func(ref v1alpha1.SecretKeyRef) (string, error) {
		return l.secretValue(ctx, s, server.Namespace, ref, rejected != nil)
	}
	out := http.Header{}
	for _, h := range server.Spec.Headers {
		if h.SecretRef == nil {
			continue
		}
		v, err := read(*h.SecretRef)
		if err != nil {
			return nil, loginError{err}
		}
		out.Set(h.Name, v)
	}
	auth := server.Spec.Auth
	var err error
	switch {
	case auth == nil:
	case auth.Token != nil:
		var v string
		if v, err = read(auth.Token.SecretRef); err == nil {
			out.Set("Authorization", "Bearer "+v)
		}
	case auth.UserPassword != nil:
		var user, password string
		if user, err = read(auth.UserPassword.UsernameRef); err == nil {
			password, err = read(auth.UserPassword.PasswordRef)
		}
		if err == nil {
			out.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user+":"+password)))
		}
	case auth.Oidc != nil:
		bad, _ := strings.CutPrefix(rejected.Get("Authorization"), "Bearer ")
		var access string
		if access, err = l.accessToken(ctx, s, server, bad, read); err == nil {
			out.Set("Authorization", "Bearer "+access)
		}
	default:
		err = errors.New("spec.auth has no kind of login")
	}
	if err != nil {
		return nil, loginError{err}
	}
	return out, nil
}

// secretValue of a key, without the line break a file may have left at its end.
func (l *logins) secretValue(ctx context.Context, s *serverLogin, namespace string, ref v1alpha1.SecretKeyRef, fresh bool) (string, error) {
	cached, ok := s.secrets[ref.Name]
	if !ok || fresh || l.now().Sub(cached.at) >= secretTTL {
		var secret corev1.Secret
		if err := l.kube.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &secret); err != nil {
			return "", fmt.Errorf("reading the Secret %s: %w", ref.Name, err)
		}
		cached = cachedSecret{data: secret.Data, at: l.now()}
		s.secrets[ref.Name] = cached
	}
	v := strings.TrimRight(string(cached.data[ref.Key]), "\r\n")
	if v == "" || strings.ContainsAny(v, "\r\n\x00") {
		slog.Debug("unusable Secret key", "secret", ref.Name, "key", ref.Key)
		return "", fmt.Errorf("the Secret %s has no usable key %s", ref.Name, ref.Key)
	}
	return v, nil
}
