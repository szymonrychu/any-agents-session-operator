// Package mcpserver serves the sessions, their history, messages, the queue and the trigger log
// as MCP tools.
// Every tool calls the method of api.Server that the HTTP API calls too.
package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/chat"
	"github.com/szymonrychu/any-agents-session-operator/internal/history"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpauth"
)

const (
	// maxCalls bounds the calls at once, for all tools together.
	maxCalls  = 8
	placeWait = 10 * time.Second
	toolTime  = 30 * time.Second
	maxBody   = 2 << 20
	maxTarget = 300
)

type server struct {
	api      *api.Server
	mcp      *mcp.Server
	wait     time.Duration // for a place
	toolTime time.Duration
	commands Commands
}

// Commands are the kinds of text that message_send and a session_start without replyChat let
// through although the receiving session runs them as a command.
type Commands struct{ Slash, At, Excl bool }

// check refuses the text of field, without quoting it.
func (c Commands) check(field, text string) error {
	err := chat.Check(text, c.Slash, c.At, c.Excl)
	var refused chat.Error
	if errors.As(err, &refused) {
		return refusal{Code: refused.Code, Field: field}
	}
	return err
}

// Handler serves the tools. Every request must have passed mcpauth.
func Handler(a *api.Server, commands Commands) http.Handler { return newServer(a, commands).handler() }

func newServer(a *api.Server, commands Commands) *server {
	s := &server{
		api: a, commands: commands,
		// No list is announced as changing: a client could hold a stream open for that for ever.
		mcp: mcp.NewServer(&mcp.Implementation{Name: "any-agents-session-operator", Version: "1"},
			&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}}),
		wait: placeWait, toolTime: toolTime,
	}
	s.tools()
	return s
}

func (s *server) handler() http.Handler {
	calls := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp }, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, MaxRequestBodyBytes: maxBody,
	})
	places := make(chan struct{}, maxCalls)
	// The place is taken before the body is read.
	bounded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The SDK ends a call with its request for the newest protocol only; add does it for all.
		r = r.WithContext(context.WithValue(r.Context(), requestKey{}, r))
		wait := time.NewTimer(s.wait)
		defer wait.Stop()
		select {
		case places <- struct{}{}:
			defer func() { <-places }()
			if batch(w, r) {
				refuse(w, http.StatusBadRequest, "bad_request")
				return
			}
			calls.ServeHTTP(w, r)
		case <-wait.C:
			refuse(w, http.StatusServiceUnavailable, "too_many_requests")
		case <-r.Context().Done():
		}
	})
	return http.NewCrossOriginProtection().Handler(bounded)
}

// batch reports whether the body is a JSON-RPC batch. The SDK runs all calls of one at once,
// which would pass the places and the size of an answer.
func batch(w http.ResponseWriter, r *http.Request) bool {
	body := bufio.NewReader(http.MaxBytesReader(w, r.Body, maxBody))
	r.Body = io.NopCloser(body)
	for {
		b, err := body.ReadByte()
		switch {
		case err != nil:
			return false // the SDK reads into the same error
		case b != ' ' && b != '\t' && b != '\r' && b != '\n':
			_ = body.UnreadByte()
			return b == '['
		}
	}
}

func refuse(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"error":%q}`, code)
}

// requestKey holds the HTTP request of a call.
type requestKey struct{}

// refusal is an error of a tool that the API does not have.
type refusal struct{ Code, Field string }

func (e refusal) Error() string { return e.Code }

// blocks is an answer that is not one JSON value.
type blocks []string

// add registers a tool. The arguments are decoded here and not by the SDK, whose errors can
// quote them; target names what a tool that changes something works on, for the log.
func add[In any](s *server, name, about string, changes bool, target func(In) string, do func(context.Context, In) (any, error)) {
	in, err := jsonschema.For[In](nil)
	if err != nil {
		panic(fmt.Sprintf("tool %s: %v", name, err))
	}
	tool := &mcp.Tool{Name: name, Description: about, InputSchema: in}
	if !changes {
		tool.Annotations = &mcp.ToolAnnotations{ReadOnlyHint: true}
	}
	s.mcp.AddTool(tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ctx, cancel := context.WithTimeout(ctx, s.toolTime)
		defer cancel()
		// A client that left gets no answer, so its place is given back at once.
		if request, ok := ctx.Value(requestKey{}).(*http.Request); ok {
			defer context.AfterFunc(request.Context(), cancel)()
		}
		var args In
		var aimed string
		texts, err := run(ctx, name, func(ctx context.Context) (any, error) {
			if err := decode(req.Params.Arguments, &args); err != nil {
				return nil, err
			}
			if target != nil {
				aimed, _ = history.Preview(target(args), maxTarget)
			}
			return do(ctx, args)
		})
		result, failed := "done", err != nil
		if failed {
			var answer []byte
			var unknown string
			answer, result, unknown = refused(err)
			texts = blocks{string(answer)}
			if unknown != "" {
				result = unknown
				// The error itself may quote a message: an admission webhook can.
				// A client that hung up is no fault of the server.
				if !changes && !errors.Is(err, context.Canceled) {
					slog.Error("mcp tool failed", "tool", name, "kind", unknown)
				}
			}
		}
		if changes {
			login := mcpauth.From(ctx)
			slog.Info("mcp call", "login", login.Kind, "subject", login.Subject, "client", login.Client,
				"tool", name, "target", aimed, "result", result)
		}
		out := &mcp.CallToolResult{IsError: failed}
		for _, text := range texts {
			out.Content = append(out.Content, &mcp.TextContent{Text: text})
		}
		return out, nil
	})
}

var errPanic = errors.New("panic")

// run calls a tool and encodes its answer. The SDK recovers no panic, and one would end the
// process with every stream of the API.
func run(ctx context.Context, name string, call func(context.Context) (any, error)) (texts blocks, err error) {
	defer func() {
		if recover() != nil {
			// Without the value, which may quote an argument.
			slog.Error("mcp tool panicked", "tool", name, "stack", string(debug.Stack()))
			texts, err = nil, errPanic
		}
	}()
	answer, err := call(ctx)
	if err != nil {
		return nil, err
	}
	if many, ok := answer.(blocks); ok {
		return many, nil
	}
	out, err := history.Encode(answer)
	return blocks{string(out)}, err
}

// decode reads the arguments of a call into the struct of a tool.
func decode(raw json.RawMessage, into any) error {
	if len(raw) == 0 {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	err := d.Decode(into)
	if err == nil {
		return nil
	}
	out := refusal{Code: "bad_request"}
	var kind *json.UnmarshalTypeError
	if errors.As(err, &kind) {
		out.Field = kind.Field
	} else if field, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		out.Field, _ = history.Preview(strings.Trim(field, `"`), cutChars)
	}
	return out
}

// refused is the answer to a failed call and its code; kind is set for an error that is none of
// the known ones.
func refused(err error) (answer []byte, code, kind string) {
	out := map[string]string{}
	var own refusal
	var room chat.Error
	if errors.As(err, &own) {
		code = own.Code
		if own.Field != "" {
			out["field"] = own.Field
		}
	} else if errors.As(err, &room) {
		// Without its text, which may quote the message.
		code = room.Code
	} else if _, known, ok := api.Reason(err); ok {
		code = known
	} else {
		code, kind = "internal", kindOf(err)
	}
	out["error"] = code
	answer, _ = history.Encode(out)
	return answer, code, kind
}

// kindOf names an error without its text.
func kindOf(err error) string {
	var db *pgconn.PgError
	if errors.As(err, &db) {
		return "SQLSTATE " + db.Code
	}
	if reason := apierrors.ReasonForError(err); reason != metav1.StatusReasonUnknown {
		return string(reason)
	}
	for errors.Unwrap(err) != nil {
		err = errors.Unwrap(err)
	}
	return fmt.Sprintf("%T", err)
}
