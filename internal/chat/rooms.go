package chat

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/prompt"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const (
	// defaultHours is the default of AgentsChat.spec.historyHours.
	defaultHours = 72
	// pageBytes ends a page of the history, after at least one message.
	pageBytes = 256 << 10
)

// Error is a refusal: a code and the text the agent reads.
type Error struct{ Code, Text string }

func (e Error) Error() string { return e.Code + ": " + e.Text }

var (
	errNoChat    = Error{"not_found", "no such chat"}
	errNoPool    = Error{"not_found", "no such pool in this chat"}
	errNoSession = Error{"not_found", "no such session in this chat, it may have ended"}
)

// Store is what the rooms need of queue.Queue.
type Store interface {
	Living(ctx context.Context, namespace string) ([]queue.Living, error)
	SendChat(ctx context.Context, s queue.ChatSend) ([]queue.SessionRef, error)
	ListChat(ctx context.Context, f queue.ChatFilter) ([]queue.ChatMessage, bool, error)
}

// Rooms serves the calls of the sessions. The sender of each is its Session object, which the
// caller has authenticated; nothing about it comes from the request.
type Rooms struct {
	// Client reads AgentsChats, Sessions and SessionPools, usually from a cache.
	Client client.Client
	Queue  Store
}

type Member struct {
	Name        string `json:"name"`
	Pool        string `json:"pool"`
	Agent       string `json:"agent"`
	State       string `json:"state"`
	Description string `json:"description"`
	You         bool   `json:"you"`
}

type MemberPool struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type Room struct {
	Name     string       `json:"name"`
	Sessions []Member     `json:"sessions"`
	Pools    []MemberPool `json:"pools"`
}

type MembersAnswer struct {
	Chats []Room `json:"chats"`
}

type SendRequest struct {
	Chat    string `json:"chat"`
	Text    string `json:"text"`
	Session string `json:"session"`
	Pool    string `json:"pool"`
	Room    bool   `json:"room"`
}

type SendAnswer struct {
	ID       string   `json:"id"`
	Sessions []string `json:"sessions"`
}

type Message struct {
	ID   uuid.UUID        `json:"id"`
	At   time.Time        `json:"at"`
	From queue.ChatSide   `json:"from"`
	To   []queue.ChatSide `json:"to"`
	Text string           `json:"text"`
}

// room is the AgentsChat name, if the sender is in it and it exists, and the sender's ref to it.
func (r *Rooms) room(ctx context.Context, sender *v1alpha1.Session, name string) (*v1alpha1.AgentsChat, v1alpha1.ChatRef, error) {
	i := refTo(sender.Spec.ChatRefs, name)
	if i < 0 {
		return nil, v1alpha1.ChatRef{}, errNoChat
	}
	room := &v1alpha1.AgentsChat{}
	err := r.Client.Get(ctx, types.NamespacedName{Namespace: sender.Namespace, Name: name}, room)
	if apierrors.IsNotFound(err) {
		err = errNoChat
	}
	return room, sender.Spec.ChatRefs[i], err
}

func refTo(refs []v1alpha1.ChatRef, name string) int {
	return slices.IndexFunc(refs, func(c v1alpha1.ChatRef) bool { return string(c.Name) == name })
}

// pools are those of the namespace that are not being deleted, by name.
func (r *Rooms) pools(ctx context.Context, namespace string) ([]v1alpha1.SessionPool, error) {
	var list v1alpha1.SessionPoolList
	if err := r.Client.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("listing the pools: %w", err)
	}
	out := slices.DeleteFunc(list.Items, func(p v1alpha1.SessionPool) bool { return p.DeletionTimestamp != nil })
	slices.SortFunc(out, func(a, b v1alpha1.SessionPool) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

type living struct {
	Member
	uid     string // of the object; empty while there is none
	running bool
	rooms   []v1alpha1.ChatRef
}

// living joins the Sessions that did not end with their objects. One that waits for a slot has
// no object yet and is what its pool will make of it.
func (r *Rooms) living(ctx context.Context, namespace string, pools []v1alpha1.SessionPool) ([]living, error) {
	rows, err := r.Queue.Living(ctx, namespace)
	if err != nil {
		return nil, err
	}
	var out []living
	for _, row := range rows {
		l := living{Member: Member{Name: row.Ref.Name, Pool: row.Pool, State: "waiting"}}
		var s v1alpha1.Session
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: row.Ref.Name}, &s)
		switch {
		case apierrors.IsNotFound(err):
			i := slices.IndexFunc(pools, func(p v1alpha1.SessionPool) bool { return p.Name == row.Pool })
			if row.UID != "" || i < 0 { // the object is gone
				continue
			}
			p := pools[i].Spec
			l.Agent, l.Description, l.rooms = string(p.AgentRef), p.Description, p.ChatRefs
		case err != nil:
			return nil, fmt.Errorf("reading a session: %w", err)
		case row.UID != "" && row.UID != string(s.UID), s.Spec.Stop, s.DeletionTimestamp != nil:
			continue
		default:
			l.uid, l.rooms = string(s.UID), s.Spec.ChatRefs
			l.Agent, l.Description = string(s.Spec.AgentRef), s.Spec.Description
			switch s.Status.Phase {
			case v1alpha1.PhaseStarting:
				l.State = "starting"
			case v1alpha1.PhaseRunning:
				l.running, l.State = true, "idle"
				if row.Working {
					l.State = "working"
				}
			}
		}
		out = append(out, l)
	}
	return out, nil
}

// Members lists who is in the room name, or in every room of the sender if it is empty.
func (r *Rooms) Members(ctx context.Context, sender *v1alpha1.Session, name string) (MembersAnswer, error) {
	out := MembersAnswer{Chats: []Room{}}
	var names []string
	if name != "" {
		if _, _, err := r.room(ctx, sender, name); err != nil {
			return out, err
		}
		names = []string{name}
	} else {
		for _, ref := range sender.Spec.ChatRefs {
			_, _, err := r.room(ctx, sender, string(ref.Name))
			if errors.Is(err, errNoChat) {
				continue
			}
			if err != nil {
				return out, err
			}
			names = append(names, string(ref.Name))
		}
	}
	pools, err := r.pools(ctx, sender.Namespace)
	if err != nil {
		return out, err
	}
	all, err := r.living(ctx, sender.Namespace, pools)
	if err != nil {
		return out, err
	}
	for _, name := range names {
		room := Room{Name: name, Sessions: []Member{}, Pools: []MemberPool{}}
		for _, l := range all {
			if refTo(l.rooms, name) >= 0 {
				l.You = l.Name == sender.Name
				room.Sessions = append(room.Sessions, l.Member)
			}
		}
		for _, p := range pools {
			if refTo(p.Spec.ChatRefs, name) >= 0 {
				room.Pools = append(room.Pools, MemberPool{Name: p.Name, Description: p.Spec.Description})
			}
		}
		out.Chats = append(out.Chats, room)
	}
	return out, nil
}

// Send stores a message and its deliveries; it does not wait for an answer.
func (r *Rooms) Send(ctx context.Context, sender *v1alpha1.Session, req SendRequest) (SendAnswer, error) {
	targets := 0
	for _, given := range []bool{req.Session != "", req.Pool != "", req.Room} {
		if given {
			targets++
		}
	}
	if targets != 1 {
		return SendAnswer{}, Error{"bad_request", "give exactly one of session, pool and room"}
	}
	room, ref, err := r.room(ctx, sender, req.Chat)
	if err != nil {
		return SendAnswer{}, err
	}
	if req.Text == "" || strings.ContainsRune(req.Text, 0) {
		return SendAnswer{}, Error{"bad_text", "the text is empty or holds a NUL byte"}
	}
	// The prompt may leave the text out, and the log stores it all the same.
	if len(req.Text) > session.MaxText {
		return SendAnswer{}, Error{"too_large", "the text is over 256 KiB"}
	}
	send := queue.ChatSend{
		Message: queue.ChatMessage{
			ID: uuid.New(), Namespace: sender.Namespace, Chat: req.Chat, Text: req.Text,
			From: queue.ChatSide{
				Session: sender.Name, SessionUID: string(sender.UID), Run: sender.Status.Run, Pool: string(sender.Spec.PoolRef),
			},
		},
		Hours: ptr.Deref(room.Spec.HistoryHours, defaultHours), Room: req.Room, Pool: req.Pool,
	}
	if err := r.receivers(ctx, sender, ref, req, &send); err != nil {
		return SendAnswer{}, err
	}
	if send.Prompt, err = fill(room.Spec, sender, req, send.Message.ID); err != nil {
		return SendAnswer{}, err
	}
	sent, err := r.Queue.SendChat(ctx, send)
	if errors.Is(err, queue.ErrNotFound) {
		err = errNoSession // it ended since it was looked up
	}
	if err != nil {
		return SendAnswer{}, err
	}
	out := SendAnswer{ID: send.Message.ID.String(), Sessions: []string{}}
	for _, s := range sent {
		out.Sessions = append(out.Sessions, s.Name)
	}
	return out, nil
}

// receivers checks the target and fills To, unless it is a pool.
func (r *Rooms) receivers(ctx context.Context, sender *v1alpha1.Session, ref v1alpha1.ChatRef, req SendRequest,
	send *queue.ChatSend,
) error {
	switch {
	case req.Session == sender.Name:
		return Error{"own_session", "this is your own session"}
	case req.Pool != "" && !ref.AllowNewSessions:
		return Error{"new_sessions_not_allowed", "your session may not start sessions in this chat"}
	case req.Room && !ref.AllowRoomMessages:
		return Error{"room_messages_not_allowed", "your session may not message the whole chat"}
	}
	pools, err := r.pools(ctx, sender.Namespace)
	if err != nil {
		return err
	}
	if req.Pool != "" {
		i := slices.IndexFunc(pools, func(p v1alpha1.SessionPool) bool {
			return p.Name == req.Pool && refTo(p.Spec.ChatRefs, req.Chat) >= 0
		})
		if i < 0 {
			return errNoPool
		}
		send.PoolGeneration = pools[i].Generation
		return nil
	}
	all, err := r.living(ctx, sender.Namespace, pools)
	if err != nil {
		return err
	}
	for _, l := range all {
		if refTo(l.rooms, req.Chat) < 0 || l.Name == sender.Name {
			continue
		}
		// The whole room is who runs; a single one may also start or wait.
		if req.Room && l.running || l.Name == req.Session {
			send.To = append(send.To, queue.Session{Ref: queue.SessionRef{Namespace: sender.Namespace, Name: l.Name}, UID: l.uid})
		}
	}
	if !req.Room && len(send.To) == 0 {
		return errNoSession
	}
	return nil
}

var unfit = map[string]string{
	"template":        "the prompt template of this chat cannot be used",
	"too_large":       "the prompt of this chat would be over 256 KiB",
	"bad_text":        "the prompt of this chat would be empty or hold a NUL byte",
	"blocked_command": "the prompt of this chat would be a blocked command",
}

// fill is the text the receivers get: a command the room allows as it came, to a living session,
// else the start prompt for a new session or the followup one.
func fill(spec v1alpha1.AgentsChatSpec, sender *v1alpha1.Session, req SendRequest, id uuid.UUID) (string, error) {
	var text, own, reason string
	if req.Pool == "" {
		text = rawCommand(spec, req.Text)
	}
	if text != "" {
		reason = prompt.Unfit(text, nil)
	} else if prompts, err := Compile(spec); err != nil {
		reason = "template"
	} else {
		t := prompts.Followup
		if req.Pool != "" {
			t = prompts.Start
		}
		render := func(words string) (string, error) {
			return prompt.Fill(t, map[string]any{
				"chat": req.Chat, "id": id.String(), "text": words, "toRoom": req.Room,
				"from": map[string]any{
					"session": sender.Name, "pool": string(sender.Spec.PoolRef), "agent": string(sender.Spec.AgentRef),
				},
			})
		}
		text, err = render(req.Text)
		reason = prompt.Unfit(text, err)
		// A stand-in no sender can guess. A template that cannot take it has nothing of its own.
		if own, err = render("x" + uuid.NewString()); err != nil {
			own = ""
		}
	}
	if reason != "" {
		return "", Error{reason, unfit[reason]}
	}
	return text, forbidden(spec, text, own)
}

// History is a page of the messages of the room, the newest first, and whether there are more.
// Of f it takes Limit and After.
func (r *Rooms) History(ctx context.Context, sender *v1alpha1.Session, name string, f queue.ChatFilter) ([]Message, bool, error) {
	if _, _, err := r.room(ctx, sender, name); err != nil {
		return nil, false, err
	}
	messages, more, err := r.Queue.ListChat(ctx, queue.ChatFilter{
		Namespace: sender.Namespace, Chat: name, Limit: f.Limit, After: f.After, Bytes: pageBytes,
	})
	if err != nil {
		return nil, false, err
	}
	out := []Message{}
	for _, m := range messages {
		to := m.To
		if to == nil {
			to = []queue.ChatSide{}
		}
		out = append(out, Message{ID: m.ID, At: m.At.UTC(), From: m.From, To: to, Text: m.Text})
	}
	return out, more, nil
}
