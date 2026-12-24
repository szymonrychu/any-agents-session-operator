package api

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

// ChatQuery: zero fields do not filter.
type ChatQuery struct {
	Namespace string `json:"namespace,omitempty"`
	After     string `json:"after,omitempty" jsonschema:"next of the page before"`
}

type ChatView struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type ChatList struct {
	Chats []ChatView `json:"chats"` // never null
}

type ChatMessageQuery struct {
	Namespace  string `json:"namespace"`
	Chat       string `json:"chat"`
	SessionUID string `json:"sessionUid,omitempty" jsonschema:"only what it sent or got"`
	Since      string `json:"since,omitempty" jsonschema:"RFC 3339, sent then or later"`
	Until      string `json:"until,omitempty" jsonschema:"RFC 3339, sent before"`
	Limit      *int   `json:"limit,omitempty" jsonschema:"1 to 200, default 50"`
	After      string `json:"after,omitempty" jsonschema:"next of the page before"`
}

type ChatMessageView struct {
	ID   string           `json:"id"`
	At   time.Time        `json:"at"`
	From queue.ChatSide   `json:"from"`
	To   []queue.ChatSide `json:"to"` // never null
	Text string           `json:"text"`
}

// Cursor names v as After of the following page.
func (v ChatMessageView) Cursor() string {
	return strconv.FormatInt(v.At.UnixMicro(), 10) + "." + v.ID
}

type ChatMessageList struct {
	Messages []ChatMessageView `json:"messages"` // never null
	Next     string            `json:"next,omitempty"`
}

func chatMessageView(m queue.ChatMessage) ChatMessageView {
	return ChatMessageView{
		ID: m.ID.String(), At: m.At.UTC(), From: m.From, To: append([]queue.ChatSide{}, m.To...), Text: m.Text,
	}
}

// chatReader refuses all but the admin: a room can span pools, so no pool's token is enough.
func (s *Server) chatReader(c Caller) error {
	if !s.admin(c) {
		return apiError{http.StatusForbidden, "admin_only"}
	}
	return nil
}

// Chats lists the rooms, ordered by "<namespace>/<name>".
func (s *Server) Chats(ctx context.Context, c Caller, q ChatQuery) (ChatList, error) {
	out := ChatList{Chats: []ChatView{}}
	if err := s.chatReader(c); err != nil {
		return out, err
	}
	// The cache answers a namespace it does not watch with an error.
	if q.Namespace != "" && !s.served(q.Namespace) {
		return out, nil
	}
	list := &v1alpha1.AgentsChatList{}
	if err := s.Client.List(ctx, list, client.InNamespace(q.Namespace)); err != nil {
		return out, err
	}
	for i := range list.Items {
		v := ChatView{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name}
		if s.served(v.Namespace) && (q.After == "" || v.Namespace+"/"+v.Name > q.After) {
			out.Chats = append(out.Chats, v)
		}
	}
	slices.SortFunc(out.Chats, func(a, b ChatView) int {
		return cmp.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	return out, nil
}

// room checks who asks and for what; the room needs no object, its messages outlive it.
func (s *Server) room(c Caller, namespace, chat string) error {
	if err := s.chatReader(c); err != nil {
		return err
	}
	if !s.served(namespace) || namespace == "" || chat == "" {
		return errNotFound
	}
	if !isText(namespace) || !isText(chat) {
		return errBadRequest
	}
	return nil
}

// ChatMessages lists the messages of a room, newest first.
func (s *Server) ChatMessages(ctx context.Context, c Caller, q ChatMessageQuery) (ChatMessageList, error) {
	out := ChatMessageList{Messages: []ChatMessageView{}}
	if err := s.room(c, q.Namespace, q.Chat); err != nil {
		return out, err
	}
	f := queue.ChatFilter{Namespace: q.Namespace, Chat: q.Chat, SessionUID: q.SessionUID, Limit: runsPage, Bytes: shortPage}
	if !isText(q.SessionUID) {
		return out, errBadRequest
	}
	var err error
	if f.Since, f.Until, err = span(q.Since, q.Until); err != nil {
		return out, err
	}
	if q.Limit != nil {
		if *q.Limit < 1 || *q.Limit > maxRuns {
			return out, errBadRequest
		}
		f.Limit = *q.Limit
	}
	if q.After != "" {
		if f.After, err = triggerCursor(q.After); err != nil {
			return out, err
		}
	}
	messages, more, err := s.Queue.ListChat(ctx, f)
	if err != nil {
		return out, err
	}
	for _, m := range messages {
		out.Messages = append(out.Messages, chatMessageView(m))
	}
	if more {
		out.Next = out.Messages[len(out.Messages)-1].Cursor()
	}
	return out, nil
}

// ChatMessage returns one message of a room.
func (s *Server) ChatMessage(ctx context.Context, c Caller, namespace, chat, id string) (ChatMessageView, error) {
	if err := s.room(c, namespace, chat); err != nil {
		return ChatMessageView{}, err
	}
	parsed, err := uuid.Parse(id)
	if err != nil {
		return ChatMessageView{}, errNotFound
	}
	m, err := s.Queue.GetChat(ctx, namespace, chat, parsed)
	if err != nil {
		return ChatMessageView{}, err
	}
	return chatMessageView(m), nil
}

func (s *Server) listChats(w http.ResponseWriter, r *http.Request, c Caller) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	out, err := s.Chats(r.Context(), c, ChatQuery{Namespace: params.Get("namespace"), After: params.Get("after")})
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}

func (s *Server) listChatMessages(w http.ResponseWriter, r *http.Request, c Caller) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	q := ChatMessageQuery{
		Namespace: r.PathValue("ns"), Chat: r.PathValue("chat"), SessionUID: params.Get("sessionUid"),
		Since: params.Get("since"), Until: params.Get("until"), After: params.Get("after"),
	}
	if text := params.Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil {
			return errBadRequest
		}
		q.Limit = &n
	}
	out, err := s.ChatMessages(r.Context(), c, q)
	if err != nil {
		return err
	}
	return replyAsIs(w, out)
}

func (s *Server) getChatMessage(w http.ResponseWriter, r *http.Request, c Caller) error {
	v, err := s.ChatMessage(r.Context(), c, r.PathValue("ns"), r.PathValue("chat"), r.PathValue("id"))
	if err != nil {
		return err
	}
	return replyAsIs(w, v)
}
