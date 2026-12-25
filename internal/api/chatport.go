package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/chat"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const (
	// The bodies of the chat calls have a budget of their own, shared out per Session. A call
	// counts as at least minChatBody.
	maxChatBodies    = 8 * maxBody
	maxSessionBodies = maxChatBodies / 2
	minChatBody      = 256 << 10
)

var chatStatus = map[string]int{
	"unauthorized":               http.StatusUnauthorized,
	"run_over":                   http.StatusForbidden,
	"room_messages_not_allowed":  http.StatusForbidden,
	"slash_commands_not_allowed": http.StatusForbidden,
	"excl_commands_not_allowed":  http.StatusForbidden,
	"at_commands_not_allowed":    http.StatusForbidden,
	"not_found":                  http.StatusNotFound,
	"own_session":                http.StatusConflict,
	"bad_request":                http.StatusBadRequest,
	"template":                   http.StatusUnprocessableEntity,
	"too_large":                  http.StatusUnprocessableEntity,
	"bad_text":                   http.StatusUnprocessableEntity,
	"blocked_command":            http.StatusUnprocessableEntity,
	"too_many_requests":          http.StatusServiceUnavailable,
}

var (
	errNoKey   = chat.Error{Code: "unauthorized", Text: "missing or wrong key"}
	errRunOver = chat.Error{Code: "run_over", Text: "this run of the session is over"}
	errNoPlace = chat.Error{Code: "too_many_requests", Text: "try again"}
	errBadBody = chat.Error{Code: "bad_request", Text: "the body is not what this call takes"}
)

// ChatHandler is the chat port of the session pods, and nothing but it. The sender of a call is
// the Session of its key, signed with key.
func (s *Server) ChatHandler(key []byte) http.Handler {
	rooms := &chat.Rooms{Client: s.Client, Queue: s.Queue}
	bodies := newBudget[string](maxChatBodies, maxSessionBodies)
	mux := http.NewServeMux()
	call := func(name string, h func(http.ResponseWriter, *http.Request, *v1alpha1.Session) (any, error)) {
		mux.HandleFunc("POST /v1/chat/"+name, func(w http.ResponseWriter, r *http.Request) {
			err := func() error {
				sender, err := s.sender(r, key)
				if err != nil {
					return err
				}
				release, ok := bodies.take(string(sender.UID), max(declared(r), minChatBody))
				if !ok {
					return errNoPlace
				}
				// Not before the answer is written: one that is not read takes memory too. The write
				// timeout of the server ends it.
				defer release()
				out, err := h(w, r, sender)
				if err != nil {
					return err
				}
				return replyAsIs(w, out)
			}()
			if err != nil {
				chatFail(w, r, err)
			}
		})
	}
	call("members", func(w http.ResponseWriter, r *http.Request, sender *v1alpha1.Session) (any, error) {
		var body struct {
			Chat string `json:"chat"`
		}
		if err := chatBody(w, r, &body); err != nil {
			return nil, err
		}
		return rooms.Members(r.Context(), sender, body.Chat)
	})
	call("send", func(w http.ResponseWriter, r *http.Request, sender *v1alpha1.Session) (any, error) {
		var body chat.SendRequest
		if err := chatBody(w, r, &body); err != nil {
			return nil, err
		}
		return rooms.Send(r.Context(), sender, body)
	})
	call("history", func(w http.ResponseWriter, r *http.Request, sender *v1alpha1.Session) (any, error) {
		var body struct {
			Chat  string `json:"chat"`
			Limit *int   `json:"limit"`
			After string `json:"after"`
		}
		if err := chatBody(w, r, &body); err != nil {
			return nil, err
		}
		return chatHistory(r.Context(), rooms, sender, body.Chat, body.Limit, body.After)
	})
	return mux
}

type chatPage struct {
	Messages []chat.Message `json:"messages"`
	Next     string         `json:"next,omitempty"`
}

// chatHistory reads limit and after as the trigger log does.
func chatHistory(ctx context.Context, rooms *chat.Rooms, sender *v1alpha1.Session, name string, limit *int,
	after string,
) (chatPage, error) {
	f := queue.ChatFilter{Limit: runsPage}
	if limit != nil {
		if *limit < 1 || *limit > maxRuns {
			return chatPage{}, chat.Error{Code: "bad_request", Text: "limit is 1 to " + strconv.Itoa(maxRuns)}
		}
		f.Limit = *limit
	}
	if after != "" {
		var err error
		if f.After, err = triggerCursor(after); err != nil {
			return chatPage{}, chat.Error{Code: "bad_request", Text: "after is not the next of a page"}
		}
	}
	messages, more, err := rooms.History(ctx, sender, name, f)
	out := chatPage{Messages: messages}
	if err == nil && more {
		last := messages[len(messages)-1]
		out.Next = strconv.FormatInt(last.At.UnixMicro(), 10) + "." + last.ID.String()
	}
	return out, err
}

// CallingSession is the Session that the MCP gateway names with its session headers. False: no such Session
// is in a run.
func (s *Server) CallingSession(ctx context.Context, namespace, name, uid string) (*v1alpha1.Session, bool, error) {
	if !s.served(namespace) || name == "" || uid == "" {
		return nil, false, nil
	}
	session := &v1alpha1.Session{}
	err := s.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, session)
	switch {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	}
	ok := string(session.UID) == uid && session.DeletionTimestamp == nil && !session.Spec.Stop && mcpkey.InRun(session)
	return session, ok, nil
}

// sender is the Session whose current run signed in.
func (s *Server) sender(r *http.Request, key []byte) (*v1alpha1.Session, error) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	claims, err := mcpkey.Verify(key, token)
	if !ok || err != nil {
		return nil, errNoKey
	}
	if !s.served(claims.Namespace) {
		return nil, errRunOver
	}
	session := &v1alpha1.Session{}
	err = s.Client.Get(r.Context(), types.NamespacedName{Namespace: claims.Namespace, Name: claims.Session}, session)
	switch {
	case apierrors.IsNotFound(err):
		return nil, errRunOver
	case err != nil:
		return nil, err
	case !claims.Live(session):
		return nil, errRunOver
	}
	return session, nil
}

func chatBody(w http.ResponseWriter, r *http.Request, into any) error {
	err := decode(w, r, into)
	switch {
	case errors.Is(err, errTooLarge):
		return chat.Error{Code: "too_large", Text: "the body is too large"}
	case err != nil:
		return errBadBody
	}
	return nil
}

func chatFail(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusInternalServerError
	var refused chat.Error
	if errors.As(err, &refused) {
		status = chatStatus[refused.Code]
	} else {
		// A client that hung up is no fault of the server. No error here quotes a text.
		if !errors.Is(err, context.Canceled) {
			slog.Error("chat call failed", "route", r.Pattern, "err", err)
		}
		refused = chat.Error{Code: "internal", Text: "try again"}
	}
	_ = reply(w, status, map[string]string{"error": refused.Code, "message": refused.Text})
}
