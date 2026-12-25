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
	errNoChat     = Error{"not_found", "no such chat"}
	errNoPool     = Error{"not_found", "no such pool in this chat"}
	errNoSession  = Error{"not_found", "no such session in this chat, it may have ended"}
	errOwnSession = Error{"own_session", "this is your own session"}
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

type Room struct {
	Name     string   `json:"name"`
	Sessions []Member `json:"sessions"`
}

type MembersAnswer struct {
	Chats []Room `json:"chats"`
}

type SendRequest struct {
	Chat    string `json:"chat"`
	Text    string `json:"text"`
	Session string `json:"session"`
	Room    bool   `json:"room"`
}

type SendAnswer struct {
	ID       string   `json:"id"`
	Sessions []string `json:"sessions"`
	State    string   `json:"state,omitempty"` // of a Start with a key, as POST /v1/messages says it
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
	key     string
	running bool
	rooms   []v1alpha1.ChatRef
}

// living joins the Sessions that did not end with their objects. One that waits for a slot has
// no object yet and is in the rooms of its pool.
func (r *Rooms) living(ctx context.Context, namespace string, pools []v1alpha1.SessionPool) ([]living, error) {
	rows, err := r.Queue.Living(ctx, namespace)
	if err != nil {
		return nil, err
	}
	var out []living
	for _, row := range rows {
		l := living{Member: Member{Name: row.Ref.Name, Pool: row.Pool, State: "waiting"}, key: row.Key}
		var s v1alpha1.Session
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: row.Ref.Name}, &s)
		switch {
		case apierrors.IsNotFound(err):
			i := slices.IndexFunc(pools, func(p v1alpha1.SessionPool) bool { return p.Name == row.Pool })
			if row.UID != "" || i < 0 { // the object is gone
				continue
			}
			l.rooms = pools[i].Spec.ChatRefs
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

// Members lists the sessions that work, idle or start in the room name, or in every room of the
// sender if it is empty.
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
		room := Room{Name: name, Sessions: []Member{}}
		for _, l := range all {
			if l.State != "waiting" && refTo(l.rooms, name) >= 0 {
				l.You = l.Name == sender.Name
				room.Sessions = append(room.Sessions, l.Member)
			}
		}
		out.Chats = append(out.Chats, room)
	}
	return out, nil
}

// Send stores a message and its deliveries; it does not wait for an answer.
func (r *Rooms) Send(ctx context.Context, sender *v1alpha1.Session, req SendRequest) (SendAnswer, error) {
	if (req.Session != "") == req.Room {
		return SendAnswer{}, Error{"bad_request", "give exactly one of session and room"}
	}
	room, ref, send, err := r.message(ctx, sender, req.Chat, req.Text)
	if err != nil {
		return SendAnswer{}, err
	}
	send.Room = req.Room
	if err := r.receivers(ctx, sender, ref, req, &send); err != nil {
		return SendAnswer{}, err
	}
	return r.store(ctx, room.Spec, sender, send)
}

// Start is a message that starts a new session in a pool of the room. It goes into the start
// prompt of the room, which says who sent it and how to answer. With a key the living session of
// pool and key gets it instead, in the followup prompt.
func (r *Rooms) Start(ctx context.Context, sender *v1alpha1.Session, name, pool, key, text string) (SendAnswer, error) {
	room, _, send, err := r.message(ctx, sender, name, text)
	if err != nil {
		return SendAnswer{}, err
	}
	pools, err := r.pools(ctx, sender.Namespace)
	if err != nil {
		return SendAnswer{}, err
	}
	i := slices.IndexFunc(pools, func(p v1alpha1.SessionPool) bool {
		return p.Name == pool && refTo(p.Spec.ChatRefs, name) >= 0
	})
	if i < 0 {
		return SendAnswer{}, errNoPool
	}
	send.Pool, send.PoolGeneration, send.Key = pool, pools[i].Generation, key
	if key == "" {
		return r.store(ctx, room.Spec, sender, send)
	}
	all, err := r.living(ctx, sender.Namespace, pools)
	if err != nil {
		return SendAnswer{}, err
	}
	if slices.ContainsFunc(all, func(l living) bool { return l.Pool == pool && l.key == key && l.Name == sender.Name }) {
		return SendAnswer{}, errOwnSession
	}
	// A Session keeps the rooms it started with: its pool may have joined this one since.
	if slices.ContainsFunc(all, func(l living) bool {
		return l.Pool == pool && l.key == key && refTo(l.rooms, name) < 0
	}) {
		return SendAnswer{}, Error{"session_not_in_chat", "the session of this key is not in this chat, it could not answer there"}
	}
	return r.store(ctx, room.Spec, sender, send)
}

// message checks that the sender is in the room and that the text can be kept, and is the
// message without its receivers.
func (r *Rooms) message(ctx context.Context, sender *v1alpha1.Session, name, text string) (
	*v1alpha1.AgentsChat, v1alpha1.ChatRef, queue.ChatSend, error,
) {
	room, ref, err := r.room(ctx, sender, name)
	if err != nil {
		return nil, ref, queue.ChatSend{}, err
	}
	if text == "" || strings.ContainsRune(text, 0) {
		return nil, ref, queue.ChatSend{}, Error{"bad_text", "the text is empty or holds a NUL byte"}
	}
	// The prompt may leave the text out, and the log stores it all the same.
	if len(text) > session.MaxText {
		return nil, ref, queue.ChatSend{}, Error{"too_large", "the text is over 256 KiB"}
	}
	return room, ref, queue.ChatSend{
		Message: queue.ChatMessage{
			ID: uuid.New(), Namespace: sender.Namespace, Chat: name, Text: text,
			From: queue.ChatSide{
				Session: sender.Name, SessionUID: string(sender.UID), Run: sender.Status.Run, Pool: string(sender.Spec.PoolRef),
			},
		},
		Hours: ptr.Deref(room.Spec.HistoryHours, defaultHours),
	}, nil
}

// store fills the prompt of the room and keeps the message.
func (r *Rooms) store(ctx context.Context, spec v1alpha1.AgentsChatSpec, sender *v1alpha1.Session,
	send queue.ChatSend,
) (SendAnswer, error) {
	var err error
	if send.Prompt, err = fill(spec, sender, send); err != nil {
		return SendAnswer{}, err
	}
	var stored queue.Stored
	if send.Key != "" {
		// Whether a Session of the key lives is decided as the message is stored: both prompts.
		followup := send
		followup.Pool = ""
		if send.Followup, err = fill(spec, sender, followup); err != nil {
			return SendAnswer{}, err
		}
		send.Stored = &stored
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
	if send.Key != "" {
		out.State = string(stored.Item.State)
		if stored.Outcome == queue.OutcomeSent {
			out.State = string(stored.Message.State)
		}
	}
	return out, nil
}

// receivers checks the target and fills To.
func (r *Rooms) receivers(ctx context.Context, sender *v1alpha1.Session, ref v1alpha1.ChatRef, req SendRequest,
	send *queue.ChatSend,
) error {
	switch {
	case req.Session == sender.Name:
		return errOwnSession
	case req.Room && !ref.AllowRoomMessages:
		return Error{"room_messages_not_allowed", "your session may not message the whole chat"}
	}
	pools, err := r.pools(ctx, sender.Namespace)
	if err != nil {
		return err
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
func fill(spec v1alpha1.AgentsChatSpec, sender *v1alpha1.Session, send queue.ChatSend) (string, error) {
	var text, own, reason string
	m := send.Message
	if send.Pool == "" {
		text = rawCommand(spec, m.Text)
	}
	if text != "" {
		reason = prompt.Unfit(text, nil)
	} else if prompts, err := Compile(spec); err != nil {
		reason = "template"
	} else {
		t := prompts.Followup
		if send.Pool != "" {
			t = prompts.Start
		}
		render := func(words string) (string, error) {
			return prompt.Fill(t, map[string]any{
				"chat": m.Chat, "id": m.ID.String(), "text": words, "toRoom": send.Room,
				"from": map[string]any{
					"session": sender.Name, "pool": string(sender.Spec.PoolRef), "agent": string(sender.Spec.AgentRef),
				},
			})
		}
		text, err = render(m.Text)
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
