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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// maxBody leaves room for the JSON escaping of session.MaxText.
	maxBody = 2 << 20
	// maxBodies bounds what the requests in work may declare together: a body is held in memory,
	// several times its size while it is decoded.
	maxBodies = 8 * maxBody
	// maxPoolBodies is the share of one pool's token, so that it cannot stop all others.
	maxPoolBodies = maxBodies / 2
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
	// Reader reads from the API server, for the admission webhook.
	Reader         client.Reader
	Queue          queue.Queue
	Archive        archive.Archive
	Wrapper        Wrapper
	AdminTokenFile string
	// Namespaces limits what is served; empty serves all.
	Namespaces []string
	// DefaultHistoryHours is how long the trigger log keeps a message for a Session without a
	// pool, 0 not at all.
	DefaultHistoryHours int32

	Poll      time.Duration // session status and archive polling of streams (1s)
	Heartbeat time.Duration // 15s
	WriteWait time.Duration // a stream ends when a write is not taken in time (10s)
	GapWait   time.Duration // wait for the archive to fill what a pod dropped (30s)
	RunWait   time.Duration // wait for a run to be marked complete before it is given up (2m)

	mu sync.Mutex
	// streams counts the open event streams, poolStreams those opened with a pool's token.
	streams     int
	poolStreams map[queue.PoolRef]int
}

func or(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// Caller is who asks: the bearer token of a request, or a login that was checked before.
type Caller struct {
	token   string
	trusted bool
}

// Trusted may do everything. Only a door that has checked the login itself may use it.
var Trusted = Caller{trusted: true}

// Handler of the API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	v1 := func(pattern string, h func(http.ResponseWriter, *http.Request, Caller) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || token == "" {
				fail(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			if err := h(w, r, Caller{token: token}); err != nil {
				failWith(w, r, err)
			}
		})
	}
	bodies := newBudget[queue.PoolRef](maxBodies, maxPoolBodies)
	// withBody is v1 for a request with a body. The login comes before the body, and a request
	// takes its share by the size it declares, so small ones pass beside large ones.
	withBody := func(pattern string, h func(http.ResponseWriter, *http.Request, Caller) error) {
		v1(pattern, func(w http.ResponseWriter, r *http.Request, c Caller) error {
			pool, err := s.known(r.Context(), c)
			if err != nil {
				return err
			}
			release, ok := bodies.take(pool, declared(r))
			if !ok {
				return errBusy
			}
			defer release()
			return h(w, r, c)
		})
	}
	places := make(chan struct{}, maxHistory)
	// open serves without a token and reads none: for the reads of the history only.
	open := func(pattern string, h func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			// A read has no body. One that says it has must not hold a place while its body is
			// waited for; a body on the way still has a moment to arrive and be read.
			if r.ContentLength != 0 {
				_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(time.Second))
				fail(w, http.StatusBadRequest, "bad_request")
				return
			}
			select {
			case places <- struct{}{}:
				defer func() { <-places }()
			default:
				fail(w, http.StatusServiceUnavailable, "too_many_requests")
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), historyTime)
			defer cancel()
			// A client that reads slowly gives its place back too; the answer to a timeout still fits.
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(historyTime + 5*time.Second))
			if err := h(w, r.WithContext(ctx)); err != nil {
				failWith(w, r, err)
			}
		})
	}
	open("GET /v1/history", s.listRuns)
	open("GET /v1/history/{uid}/{run}", s.getRun)
	open("GET /v1/history/{uid}/{run}/{seq}", s.getRunEvent)
	v1("DELETE /v1/history/{uid}/{run}", s.deleteRun)
	withBody("POST /v1/messages", s.postMessage)
	v1("GET /v1/events", s.getEvents)
	v1("GET /v1/pools/{ns}/{pool}/queue", s.getQueue)
	v1("GET /v1/queue/{item}", s.getItem)
	withBody("PATCH /v1/queue/{item}", s.patchItem)
	v1("DELETE /v1/queue/{item}", s.deleteItem)
	v1("GET /v1/sessions", s.listSessions)
	v1("GET /v1/sessions/{ns}/{name}", s.getSession)
	v1("DELETE /v1/sessions/{ns}/{name}", s.deleteSession)
	v1("GET /v1/sessions/{ns}/{name}/messages", s.getMessages)
	v1("GET /v1/sessions/{ns}/{name}/transcript", s.getTranscript)
	v1("POST /v1/sessions/{ns}/{name}/interrupt", s.interrupt)
	v1("POST /v1/sessions/{ns}/{name}/stop", s.stop)
	v1("GET /v1/triggers", s.listTriggers)
	v1("GET /v1/triggers/{id}", s.getTrigger)
	v1("GET /v1/usage", s.getUsage)
	v1("GET /v1/usage/tokens", s.getTokens)
	v1("GET /v1/pools", s.listPools)
	v1("GET /v1/chats", s.listChats)
	v1("GET /v1/chats/{ns}/{chat}/messages", s.listChatMessages)
	v1("GET /v1/chats/{ns}/{chat}/messages/{id}", s.getChatMessage)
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

// budget bounds what the requests in work take together, and the share of one holder.
type budget[K comparable] struct {
	total, share int64

	mu   sync.Mutex
	used int64
	held map[K]int64
}

func newBudget[K comparable](total, share int64) *budget[K] {
	return &budget[K]{total: total, share: share, held: map[K]int64{}}
}

// take reserves n for holder until release is called; the zero holder has no share of its own.
func (b *budget[K]) take(holder K, n int64) (release func(), ok bool) {
	var none K
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used+n > b.total || holder != none && b.held[holder]+n > b.share {
		return nil, false
	}
	b.used += n
	b.held[holder] += n
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.used -= n
		if b.held[holder] -= n; b.held[holder] == 0 {
			delete(b.held, holder)
		}
	}, true
}

// declared is the size a request says its body has, maxBody if it says none or more.
func declared(r *http.Request) int64 {
	if n := r.ContentLength; n >= 0 && n <= maxBody {
		return n
	}
	return maxBody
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
	errBusy       = apiError{http.StatusServiceUnavailable, "too_many_requests"}
)

// Reason is the status and the code of a refusal, wrapped ones too; false for an error that is
// none. failWith answers with it; 504 "timeout" is among them.
func Reason(err error) (status int, code string, known bool) {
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
	case errors.Is(err, context.DeadlineExceeded):
		e = apiError{http.StatusGatewayTimeout, "timeout"}
	default:
		return 0, "", false
	}
	return e.code, e.reason, true
}

func failWith(w http.ResponseWriter, r *http.Request, err error) {
	status, code, known := Reason(err)
	if !known {
		// A client that hung up is no fault of the server, and anyone can do it.
		if !errors.Is(err, context.Canceled) {
			slog.Error("request failed", "method", r.Method, "route", r.Pattern, "err", err)
		}
		status, code = http.StatusInternalServerError, "internal"
	}
	fail(w, status, code)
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

// opens tells whether token is the pool's; a pool without a hash is closed.
func opens(p *v1alpha1.SessionPool, token string) bool {
	hash := p.Status.TokenHash
	return hash != "" && subtle.ConstantTimeCompare([]byte(hash), []byte(v1alpha1.HashToken(token))) == 1
}

func (s *Server) admin(c Caller) bool {
	if c.trusted {
		return true
	}
	raw, err := os.ReadFile(s.AdminTokenFile)
	if err != nil {
		slog.Error("admin token not readable", "err", err)
		return false
	}
	return equal(strings.TrimSpace(string(raw)), c.token)
}

func (s *Server) served(namespace string) bool {
	return len(s.Namespaces) == 0 || slices.Contains(s.Namespaces, namespace)
}

// pool returns a served SessionPool.
func (s *Server) pool(ctx context.Context, namespace, name string) (*v1alpha1.SessionPool, error) {
	if !s.served(namespace) || name == "" {
		return nil, errNotFound
	}
	p := &v1alpha1.SessionPool{}
	return p, s.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, p)
}

// known is the pool a token opens, none for the admin's, and errNotFound for one that opens
// nothing.
func (s *Server) known(ctx context.Context, c Caller) (queue.PoolRef, error) {
	if s.admin(c) {
		return queue.PoolRef{}, nil
	}
	var pools v1alpha1.SessionPoolList
	if err := s.Client.List(ctx, &pools); err != nil {
		return queue.PoolRef{}, err
	}
	for i := range pools.Items {
		if p := &pools.Items[i]; s.served(p.Namespace) && opens(p, c.token) {
			return queue.PoolRef{Namespace: p.Namespace, Name: p.Name}, nil
		}
	}
	return queue.PoolRef{}, errNotFound
}

// allow answers errNotFound unless the caller is the admin or holds the pool's token.
func (s *Server) allow(ctx context.Context, c Caller, namespace, pool string) error {
	if !s.served(namespace) {
		return errNotFound
	}
	if s.admin(c) {
		return nil
	}
	p, err := s.pool(ctx, namespace, pool)
	if err != nil {
		return err
	}
	if !opens(p, c.token) {
		return errNotFound
	}
	return nil
}
