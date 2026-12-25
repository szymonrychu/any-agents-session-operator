// Package hooks is the loopback HTTP server that Claude Code's hooks call. Claude POSTs the hook
// JSON; observers see every event, and one of UserPromptSubmit may block the prompt.
package hooks

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Hook events the server serves.
const (
	SessionStart       = "SessionStart"
	UserPromptSubmit   = "UserPromptSubmit"
	PostToolUse        = "PostToolUse"
	PostToolUseFailure = "PostToolUseFailure"
	Stop               = "Stop"
	StopFailure        = "StopFailure" // instead of Stop when an API error ends the turn
	SubagentStop       = "SubagentStop"
	Interrupt          = "Interrupt"
	// StatusLine is served for the statusLine command, which is no hook.
	StatusLine = "StatusLine"
)

// Events lists every served hook event.
var Events = []string{SessionStart, UserPromptSubmit, PostToolUse, PostToolUseFailure, Stop, StopFailure, SubagentStop, Interrupt}

// MaxBodyBytes caps a hook request body.
const MaxBodyBytes = 4 << 20

// Payload is the part of the hook JSON the session reads; Raw keeps the whole document.
type Payload struct {
	Event                string          `json:"hook_event_name"`
	SessionID            string          `json:"session_id"`
	TranscriptPath       string          `json:"transcript_path"`
	Cwd                  string          `json:"cwd"`
	Prompt               string          `json:"prompt"`
	ToolName             string          `json:"tool_name"`
	ToolInput            json.RawMessage `json:"tool_input"`
	ToolUseID            string          `json:"tool_use_id"`
	ToolResponse         json.RawMessage `json:"tool_response"`
	LastAssistantMessage string          `json:"last_assistant_message"`
	StopHookActive       bool            `json:"stop_hook_active"`
	Source               string          `json:"source"`
	Error                string          `json:"error"`
	ErrorDetails         string          `json:"error_details"`
	BackgroundTasks      []Task          `json:"background_tasks"` // Stop: unfinished; nil when unknown
	SessionCrons         []Task          `json:"session_crons"`    // Stop: scheduled wakeups
	AgentID              string          `json:"agent_id"`         // empty for the main agent
	AgentType            string          `json:"agent_type"`       // empty for Claude's internal agents
	// ContextWindow is not typed: the status line shares this struct, and a shape it does not
	// fit must not refuse the hook.
	ContextWindow json.RawMessage `json:"context_window"`
	Raw           json.RawMessage `json:"-"`
}

// WindowSize is the context window of the agent's model, 0 if the payload names none.
func (p Payload) WindowSize() int {
	var w struct {
		Size int `json:"context_window_size"`
	}
	_ = json.Unmarshal(p.ContextWindow, &w)
	return max(w.Size, 0)
}

// Task is one entry of the Stop hook's background work.
type Task struct {
	ID string `json:"id"`
}

// ErrBlock returned by a UserPromptSubmit handler stops the prompt from reaching the model.
var ErrBlock = errors.New("hooks: block the prompt")

// Handler observes one event; any other error than ErrBlock is only logged.
type Handler func(ctx context.Context, p Payload) error

// Server serves hook requests on 127.0.0.1.
type Server struct {
	token    string
	listener net.Listener
	srv      *http.Server
	ctx      context.Context
	cancel   context.CancelFunc

	mu       sync.RWMutex
	handlers map[string][]Handler
	maxBody  int64
}

// GenerateToken returns a random bearer token.
func GenerateToken() string {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// NewServer starts a server on a free loopback port. Requests need "Authorization: Bearer token".
func NewServer(token string) (*Server, error) {
	if token == "" {
		return nil, errors.New("hooks: empty token")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{token: token, listener: l, ctx: ctx, cancel: cancel, handlers: map[string][]Handler{}, maxBody: MaxBodyBytes}
	s.srv = &http.Server{
		Handler:           http.HandlerFunc(s.serve),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() { _ = s.srv.Serve(l) }()
	return s, nil
}

// Token is the bearer token Claude must present.
func (s *Server) Token() string { return s.token }

// URL is the address of event's hook endpoint.
func (s *Server) URL(event string) string {
	return fmt.Sprintf("http://%s/hooks/%s", s.listener.Addr(), event)
}

// Handle registers an observer for event; observers run in registration order.
func (s *Server) Handle(event string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[event] = append(s.handlers[event], h)
}

// Close stops the server, cancelling blocked requests.
func (s *Server) Close() {
	s.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.srv.Shutdown(ctx); err != nil {
		_ = s.srv.Close()
	}
}

func (s *Server) authorized(r *http.Request) bool {
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	event, ok := strings.CutPrefix(r.URL.Path, "/hooks/")
	if !ok || !knownEvent(event) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.mu.RLock()
	limit := s.maxBody
	s.mu.RUnlock()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "bad request", http.StatusBadRequest)
		}
		return
	}
	var p Payload
	if err := json.Unmarshal(body, &p); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	p.Raw = body
	p.Event = event
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	answer := "{}"
	if s.dispatch(ctx, p) && event == UserPromptSubmit {
		answer = `{"decision":"block","reason":"the input box held stale text"}`
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(answer))
}

func knownEvent(event string) bool {
	return event == StatusLine || slices.Contains(Events, event)
}

func (s *Server) dispatch(ctx context.Context, p Payload) (block bool) {
	s.mu.RLock()
	handlers := append([]Handler(nil), s.handlers[p.Event]...)
	s.mu.RUnlock()
	for _, h := range handlers {
		switch err := safely(func() error { return h(ctx, p) }); {
		case errors.Is(err, ErrBlock):
			block = true
		case err != nil:
			slog.Warn("hook handler failed", "event", p.Event, "err", err)
		}
	}
	return block
}

// safely runs fn, turning a panic into an error.
func safely(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return fn()
}

// SetMaxBody sets the request body limit (default MaxBodyBytes).
func (s *Server) SetMaxBody(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxBody = n
}
