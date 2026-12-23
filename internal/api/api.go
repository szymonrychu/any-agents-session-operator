// Package api is the HTTP API of the operator, the only way clients reach sessions.
// It keeps no state, so replicas need no leader.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	maxText = 256 << 10
	// maxBody leaves room for the JSON escaping of maxText.
	maxBody = 2 << 20
	// secretTTL bounds how long a rotated pool token keeps working.
	secretTTL = 30 * time.Second
	// Each open event stream may hold a chunk of the archive.
	maxStreams     = 32
	maxPoolStreams = 16
)

// Wrapper is the API of the session pods; *wrapperclient.Client implements it.
type Wrapper interface {
	State(ctx context.Context, to wrapperclient.Target) (wrapperclient.State, error)
	Events(ctx context.Context, to wrapperclient.Target, lastEventID uint64, handle func(wrapperclient.Event) error) error
	Interrupt(ctx context.Context, to wrapperclient.Target) error
}

// Server serves the API. Zero durations take the defaults.
type Server struct {
	// Client reads Sessions and SessionPools, usually from a cache.
	Client client.Client
	// Secrets reads the pool tokens past any cache.
	Secrets        client.Reader
	Queue          queue.Queue
	Archive        archive.Archive
	Wrapper        Wrapper
	AdminTokenFile string
	// Namespaces limits what is served; empty serves all.
	Namespaces []string

	Poll      time.Duration // session status and archive polling of streams (1s)
	Heartbeat time.Duration // 15s
	GapWait   time.Duration // wait for the archive to fill what a pod dropped (30s)
	RunWait   time.Duration // wait for a run to be marked complete before it is given up (2m)
	Now       func() time.Time

	mu      sync.Mutex
	secrets map[string]cached
	// streams counts the open event streams, poolStreams those opened with a pool's token.
	streams     int
	poolStreams map[queue.PoolRef]int
}

type cached struct {
	token string
	at    time.Time
}

func or(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// Handler of the API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	v1 := func(pattern string, h func(http.ResponseWriter, *http.Request, string) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || token == "" {
				fail(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			if err := h(w, r, token); err != nil {
				failWith(w, r, err)
			}
		})
	}
	v1("POST /v1/messages", s.postMessage)
	v1("GET /v1/events", s.getEvents)
	v1("GET /v1/pools/{ns}/{pool}/queue", s.getQueue)
	v1("GET /v1/queue/{item}", s.getItem)
	v1("PATCH /v1/queue/{item}", s.patchItem)
	v1("DELETE /v1/queue/{item}", s.deleteItem)
	v1("GET /v1/sessions", s.listSessions)
	v1("GET /v1/sessions/{ns}/{name}", s.getSession)
	v1("DELETE /v1/sessions/{ns}/{name}", s.deleteSession)
	v1("GET /v1/sessions/{ns}/{name}/messages", s.getMessages)
	v1("GET /v1/sessions/{ns}/{name}/transcript", s.getTranscript)
	v1("POST /v1/sessions/{ns}/{name}/interrupt", s.interrupt)
	v1("POST /v1/sessions/{ns}/{name}/stop", s.stop)
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		// The cheapest call that needs the database.
		if _, _, err := s.Queue.Counts(ctx, queue.PoolRef{}); err != nil {
			slog.Warn("database not reachable", "err", err)
			fail(w, http.StatusServiceUnavailable, "database")
		}
	})
	return mux
}

func reply(w http.ResponseWriter, code int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
	return nil
}

func fail(w http.ResponseWriter, code int, reason string) {
	_ = reply(w, code, map[string]string{"error": reason})
}

// apiError is a refusal with its status.
type apiError struct {
	code   int
	reason string
}

func (e apiError) Error() string { return e.reason }

var (
	errNotFound   = apiError{http.StatusNotFound, "not_found"}
	errBadRequest = apiError{http.StatusBadRequest, "bad_request"}
	errTooLarge   = apiError{http.StatusRequestEntityTooLarge, "too_large"}
	errBlocked    = apiError{http.StatusUnprocessableEntity, "blocked_command"}
)

func failWith(w http.ResponseWriter, r *http.Request, err error) {
	var e apiError
	switch {
	case errors.As(err, &e):
	case errors.Is(err, queue.ErrNotFound), errors.Is(err, archive.ErrNotFound), apierrors.IsNotFound(err):
		e = errNotFound
	case errors.Is(err, queue.ErrNotQueued):
		e = apiError{http.StatusConflict, "not_queued"}
	case errors.Is(err, queue.ErrBadMove):
		e = apiError{http.StatusBadRequest, "bad_move"}
	case errors.Is(err, queue.ErrTooLarge):
		e = errTooLarge
	case apierrors.IsConflict(err):
		e = apiError{http.StatusConflict, "conflict"}
	default:
		slog.Error("request failed", "method", r.Method, "route", r.Pattern, "err", err)
		e = apiError{http.StatusInternalServerError, "internal"}
	}
	fail(w, e.code, e.reason)
}

// decode reads one JSON object with no unknown fields.
func decode(w http.ResponseWriter, r *http.Request, into any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	d.DisallowUnknownFields()
	err := d.Decode(into)
	if err == nil {
		if _, more := d.Token(); !errors.Is(more, io.EOF) {
			err = errBadRequest
		}
	}
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		return errTooLarge
	case err != nil:
		return errBadRequest
	}
	return nil
}

func equal(a, b string) bool {
	x, y := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(x[:], y[:]) == 1 && a != ""
}

func (s *Server) admin(token string) bool {
	raw, err := os.ReadFile(s.AdminTokenFile)
	if err != nil {
		slog.Error("admin token not readable", "err", err)
		return false
	}
	return equal(strings.TrimSpace(string(raw)), token)
}

func (s *Server) served(namespace string) bool {
	return len(s.Namespaces) == 0 || slices.Contains(s.Namespaces, namespace)
}

func (s *Server) poolToken(ctx context.Context, p *v1alpha1.SessionPool) (string, error) {
	ref := p.Spec.AccessTokenSecretRef
	id := p.Namespace + "/" + ref.Name + "/" + ref.Key
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	s.mu.Lock()
	c, ok := s.secrets[id]
	s.mu.Unlock()
	if ok && now().Sub(c.at) < secretTTL {
		return c.token, nil
	}
	secret := &corev1.Secret{}
	err := s.Secrets.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: ref.Name}, secret)
	if client.IgnoreNotFound(err) != nil {
		return "", err
	}
	c = cached{token: strings.TrimSpace(string(secret.Data[ref.Key])), at: now()}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.secrets == nil {
		s.secrets = map[string]cached{}
	}
	s.secrets[id] = c
	return c.token, nil
}

func unreadable(p *v1alpha1.SessionPool, err error) {
	slog.Error("pool token not readable", "namespace", p.Namespace, "pool", p.Name, "err", err)
}

// pool returns a served SessionPool.
func (s *Server) pool(ctx context.Context, namespace, name string) (*v1alpha1.SessionPool, error) {
	if !s.served(namespace) || name == "" {
		return nil, errNotFound
	}
	p := &v1alpha1.SessionPool{}
	return p, s.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, p)
}

// allow answers errNotFound unless the token is the admin's or the pool's.
func (s *Server) allow(ctx context.Context, token, namespace, pool string) error {
	if !s.served(namespace) {
		return errNotFound
	}
	if s.admin(token) {
		return nil
	}
	p, err := s.pool(ctx, namespace, pool)
	if err != nil {
		return err
	}
	want, err := s.poolToken(ctx, p)
	if err != nil {
		unreadable(p, err)
		return errNotFound // as a pool that is not there
	}
	if !equal(want, token) {
		return errNotFound
	}
	return nil
}
