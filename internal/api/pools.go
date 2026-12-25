package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const (
	maxLabels     = 32
	maxLabelBytes = 256
	promptPreview = 200
)

// checkText refuses what must never reach claude or cannot be stored.
func checkText(id, text string) error {
	// The id marks the text in the transcript; aaso: ids are the operator's own.
	if !session.ValidRef(id) || strings.HasPrefix(id, "aaso:") {
		return errBadRequest
	}
	switch session.CheckText(text) {
	case "bad_text":
		return errBadRequest
	case "too_large":
		return errTooLarge
	case "blocked_command":
		return errBlocked
	}
	return nil
}

// MessageRequest is a message for a pool, where it starts a Session, or for a Session.
type MessageRequest struct {
	ID        string            `json:"id"`
	Namespace string            `json:"namespace"`
	Pool      string            `json:"pool,omitempty"`
	Session   string            `json:"session,omitempty"`
	Text      string            `json:"text"`
	Priority  *int32            `json:"priority,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
	Lane      queue.Lane        `json:"lane,omitempty"`
	// For a pool only.
	Key          string          `json:"key,omitempty" jsonschema:"messages with the same pool and key go to the same living Session"`
	FollowupText string          `json:"followupText,omitempty" jsonschema:"sent in place of text to the living Session of key"`
	Trigger      *MessageTrigger `json:"trigger,omitempty"`
}

// MessageTrigger is what a caller says caused a message.
type MessageTrigger struct {
	Kind string `json:"kind" jsonschema:"matrix"`
	Name string `json:"name,omitempty"`
	ID   string `json:"id,omitempty"`
	From string `json:"from,omitempty"`
}

// The longest key and field of a trigger, in characters.
const maxRef = 256

type MessageAnswer struct {
	ID        string    `json:"id"` // the caller's
	Duplicate bool      `json:"duplicate"`
	State     string    `json:"state"`
	Position  int       `json:"position"`
	Session   string    `json:"session"`
	Item      uuid.UUID `json:"item,omitzero"` // pool target only: what /v1/queue takes
	Reason    string    `json:"reason,omitempty"`
	Trigger   string    `json:"trigger,omitempty"` // the entry in the trigger log
}

func entryID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

// ValidKey says whether a caller may give key; "" is none.
func ValidKey(key string) bool {
	return utf8.ValidString(key) && utf8.RuneCountInString(key) <= maxRef &&
		!strings.ContainsFunc(key, func(r rune) bool { return !unicode.IsPrint(r) }) &&
		!strings.HasPrefix(key, "webhook/") && !strings.HasPrefix(key, "schedule/")
}

// check refuses a request by its own content: nothing it says depends on what exists.
func (m MessageRequest) check() error {
	name := m.Pool + m.Session
	// A cache would read a "/" in a name as the namespace.
	if (m.Pool == "") == (m.Session == "") || len(validation.IsDNS1123Subdomain(m.Namespace)) > 0 ||
		len(validation.IsDNS1123Subdomain(name)) > 0 {
		return errBadRequest
	}
	if m.Pool != "" && m.Lane != "" || m.Session != "" && (m.Priority != nil || m.Labels != nil) {
		return errBadRequest
	}
	if m.Lane != "" && m.Lane != queue.LaneRegular && m.Lane != queue.LaneInterrupt {
		return errBadRequest
	}
	// A Session holds 64 labels, those of its pool too: a message may bring half of them.
	if len(m.Labels) > maxLabels {
		return errBadRequest
	}
	for k, v := range m.Labels {
		if len(k) > maxLabelBytes || len(v) > maxLabelBytes || strings.ContainsRune(k+v, 0) {
			return errBadRequest
		}
	}
	if m.Pool == "" && (m.Key != "" || m.FollowupText != "" || m.Trigger != nil) ||
		m.Key == "" && m.FollowupText != "" || !ValidKey(m.Key) {
		return errBadRequest
	}
	if t := m.Trigger; t != nil {
		if t.Kind != "matrix" {
			return errBadRequest
		}
		for _, v := range []string{t.Name, t.ID, t.From} {
			if !isText(v) || utf8.RuneCountInString(v) > maxRef {
				return errBadRequest
			}
		}
	}
	if m.FollowupText != "" {
		if err := checkText(m.ID, m.FollowupText); err != nil {
			return err
		}
	}
	return checkText(m.ID, m.Text)
}

// historyHours is how long the trigger log keeps an event for pool.
func (s *Server) historyHours(ctx context.Context, namespace, pool string) (int32, error) {
	if pool == "" {
		return s.DefaultHistoryHours, nil
	}
	p, err := s.pool(ctx, namespace, pool)
	switch {
	// Its 0 may have been what keeps the events from readers: deleting it must not undo that.
	case apierrors.IsNotFound(err):
		return 0, nil
	case err != nil:
		return 0, err
	}
	return ptr.Deref(p.Spec.HistoryHours, 0), nil
}

// position is where the Session waits in the queue of its pool, 0 if it does not.
func (s *Server) position(ctx context.Context, sess *v1alpha1.Session, name string) (int, error) {
	if sess != nil {
		return int(sess.Status.QueuePosition), nil
	}
	// A Session that waits for a slot has no object; its name holds the id of its item.
	id, err := uuid.Parse(strings.TrimPrefix(name, "session-"))
	if err != nil {
		return 0, nil
	}
	item, err := s.Queue.Get(ctx, id)
	if errors.Is(err, queue.ErrNotFound) {
		return 0, nil
	}
	return item.Position, err
}

// object is the Session object from the cache, nil if there is none.
func (s *Server) object(ctx context.Context, ref queue.SessionRef) (*v1alpha1.Session, error) {
	sess := &v1alpha1.Session{}
	err := s.Client.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, sess)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return sess, err
}

// Send queues a message for a pool or a Session.
func (s *Server) Send(ctx context.Context, c Caller, m MessageRequest) (MessageAnswer, error) {
	if err := m.check(); err != nil {
		return MessageAnswer{}, err
	}
	send := s.toSession
	if m.Pool != "" {
		send = s.toPool
	}
	return send(ctx, c, m)
}

func (s *Server) postMessage(w http.ResponseWriter, r *http.Request, c Caller) error {
	var body MessageRequest
	if err := decode(w, r, &body); err != nil {
		return err
	}
	out, err := s.Send(r.Context(), c, body)
	if err != nil {
		return err
	}
	return reply(w, http.StatusAccepted, out)
}

func (s *Server) toPool(ctx context.Context, c Caller, m MessageRequest) (MessageAnswer, error) {
	if err := s.allow(ctx, c, m.Namespace, m.Pool); err != nil {
		return MessageAnswer{}, err
	}
	p, err := s.pool(ctx, m.Namespace, m.Pool)
	if err != nil {
		return MessageAnswer{}, err
	}
	var priority int32
	if m.Priority != nil {
		priority = *m.Priority
	}
	trigger := queue.Trigger{Kind: "api", ID: m.ID}
	if t := m.Trigger; t != nil {
		trigger = queue.Trigger{Kind: t.Kind, Name: t.Name, ID: t.ID, From: t.From}
	}
	out, err := s.Queue.Store(ctx, queue.Event{
		Pool: queue.PoolRef{Namespace: m.Namespace, Name: m.Pool}, DedupID: m.ID, Key: m.Key, Prompt: m.Text,
		Followup: m.FollowupText, Priority: int(priority), Labels: m.Labels, Trigger: trigger,
		Log: queue.Log{Hours: ptr.Deref(p.Spec.HistoryHours, 0)}, PoolGeneration: p.Generation,
	})
	if err != nil {
		return MessageAnswer{}, err
	}
	// It joined a living Session.
	if out.Outcome == queue.OutcomeSent {
		return s.messageAnswer(ctx, m.ID, out)
	}
	item := out.Item
	return MessageAnswer{ID: m.ID, Duplicate: out.Duplicate, State: string(item.State), Position: item.Position,
		Session: item.Session.Name, Item: item.ID, Reason: item.Reason, Trigger: entryID(out.Log)}, nil
}

// messageAnswer answers for a message of a Session.
func (s *Server) messageAnswer(ctx context.Context, id string, out queue.Stored) (MessageAnswer, error) {
	answer := MessageAnswer{ID: id, Duplicate: out.Duplicate, State: string(out.Message.State),
		Session: out.Session.Name, Reason: out.Message.Reason, Trigger: entryID(out.Log)}
	// A Session that is forgotten has no name any more.
	if answer.Session == "" {
		return answer, nil
	}
	sess, err := s.object(ctx, out.Session)
	if err != nil {
		return MessageAnswer{}, err
	}
	answer.Position, err = s.position(ctx, sess, answer.Session)
	return answer, err
}

// toSession asks the database, not the cache, whether the Session takes the message.
func (s *Server) toSession(ctx context.Context, c Caller, m MessageRequest) (MessageAnswer, error) {
	if !s.served(m.Namespace) {
		return MessageAnswer{}, errNotFound
	}
	to := queue.SessionRef{Namespace: m.Namespace, Name: m.Session}
	row, err := s.Queue.Session(ctx, to)
	if err != nil {
		return MessageAnswer{}, err
	}
	if err := s.allow(ctx, c, m.Namespace, row.Pool); err != nil {
		return MessageAnswer{}, err
	}
	if !row.Ended {
		sess, err := s.object(ctx, to)
		if err != nil {
			return MessageAnswer{}, err
		}
		// Stopped or deleted past this API: the row only says so once the controller saw it.
		switch {
		case sess == nil:
		case !sess.DeletionTimestamp.IsZero():
			err = s.Queue.End(ctx, to, string(sess.UID), "removed")
		case sess.Spec.Stop:
			err = s.Queue.End(ctx, to, string(sess.UID), "stopped")
		}
		if err != nil {
			return MessageAnswer{}, err
		}
	}
	hours, err := s.historyHours(ctx, m.Namespace, row.Pool)
	if err != nil {
		return MessageAnswer{}, err
	}
	lane := m.Lane
	if lane == "" {
		lane = queue.LaneRegular
	}
	out, err := s.Queue.AddMessage(ctx, to, m.ID, m.Text, lane, queue.Trigger{Kind: "api", ID: m.ID}, queue.Log{Hours: hours})
	if err != nil {
		return MessageAnswer{}, err
	}
	return s.messageAnswer(ctx, m.ID, out)
}

type ItemView struct {
	Item      uuid.UUID         `json:"item"`
	Kind      queue.Kind        `json:"kind"`
	Position  int               `json:"position,omitempty"`
	Session   string            `json:"session,omitempty"`
	Prompt    string            `json:"prompt,omitempty"`
	Priority  int               `json:"priority"`
	Labels    map[string]string `json:"labels,omitempty"`
	CreatedAt time.Time         `json:"createdAt"`
	State     queue.State       `json:"state"`
	Reason    string            `json:"reason,omitempty"`
}

func view(i queue.Item) ItemView {
	return ItemView{Item: i.ID, Kind: i.Kind, Position: i.Position, Session: i.Session.Name, State: i.State,
		Reason: i.Reason, Prompt: preview(i.Prompt), Priority: i.Priority, Labels: i.Labels, CreatedAt: i.CreatedAt}
}

// Item returns one item of a queue.
func (s *Server) Item(ctx context.Context, c Caller, id string) (ItemView, error) {
	item, err := s.item(ctx, c, id)
	if err != nil {
		return ItemView{}, err
	}
	return view(item), nil
}

func (s *Server) getItem(w http.ResponseWriter, r *http.Request, c Caller) error {
	v, err := s.Item(r.Context(), c, r.PathValue("item"))
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, v)
}

func preview(text string) string {
	n := 0
	for i := range text {
		if n == promptPreview {
			return text[:i] + "..."
		}
		n++
	}
	return text
}

// QueueView is the queue of a pool.
type QueueView struct {
	Waiting     []ItemView     `json:"waiting"`
	Running     []ItemView     `json:"running"`
	MaxSessions int32          `json:"maxSessions"` // the type of the pool's field
	Counts      map[string]int `json:"counts"`
}

// PoolQueue returns what waits and what runs in a pool.
func (s *Server) PoolQueue(ctx context.Context, c Caller, namespace, pool string) (QueueView, error) {
	if err := s.allow(ctx, c, namespace, pool); err != nil {
		return QueueView{}, err
	}
	p, err := s.pool(ctx, namespace, pool)
	if err != nil {
		return QueueView{}, err
	}
	items, err := s.Queue.List(ctx, queue.PoolRef{Namespace: namespace, Name: pool})
	if err != nil {
		return QueueView{}, err
	}
	waiting, running := []ItemView{}, []ItemView{}
	warm := 0
	for _, i := range items {
		// An empty Session is nobody yet: it is a number only.
		if i.Kind == queue.KindWarm {
			warm++
			continue
		}
		v := view(i)
		if i.State == queue.StateQueued {
			waiting = append(waiting, v)
		} else {
			running = append(running, v)
		}
	}
	return QueueView{Waiting: waiting, Running: running, MaxSessions: p.Spec.MaxSessions,
		Counts: map[string]int{"queued": len(waiting), "running": len(running), "warm": warm}}, nil
}

func (s *Server) getQueue(w http.ResponseWriter, r *http.Request, c Caller) error {
	out, err := s.PoolQueue(r.Context(), c, r.PathValue("ns"), r.PathValue("pool"))
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}

// item returns an item the caller may see; one without a pool is the admin's only.
func (s *Server) item(ctx context.Context, c Caller, id string) (queue.Item, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return queue.Item{}, errNotFound
	}
	item, err := s.Queue.Get(ctx, parsed)
	if err != nil {
		return queue.Item{}, err
	}
	ns := item.Pool.Namespace
	if item.Pool.Name == "" {
		ns = item.Session.Namespace
	}
	return item, s.allow(ctx, c, ns, item.Pool.Name)
}

// Move puts a queued item first or before another one, and returns its position.
func (s *Server) Move(ctx context.Context, c Caller, id, before string, first bool) (position int, err error) {
	item, err := s.item(ctx, c, id)
	if err != nil {
		return 0, err
	}
	if first == (before != "") {
		return 0, errBadRequest
	}
	if first {
		err = s.Queue.MoveFirst(ctx, item.ID)
	} else {
		var other queue.Item
		if other, err = s.item(ctx, c, before); err == nil {
			err = s.Queue.MoveBefore(ctx, item.ID, other.ID)
		}
	}
	if err != nil {
		return 0, err
	}
	item, err = s.Queue.Get(ctx, item.ID)
	return item.Position, err
}

func (s *Server) patchItem(w http.ResponseWriter, r *http.Request, c Caller) error {
	// Looked up before the body is read: a foreign item is not_found whatever the body says.
	item, err := s.item(r.Context(), c, r.PathValue("item"))
	if err != nil {
		return err
	}
	var body struct {
		Before string `json:"before"`
		First  bool   `json:"first"`
	}
	if err := decode(w, r, &body); err != nil {
		return err
	}
	position, err := s.Move(r.Context(), c, item.ID.String(), body.Before, body.First)
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, map[string]any{"item": item.ID, "position": position})
}

// Remove takes a queued item out.
func (s *Server) Remove(ctx context.Context, c Caller, id string) error {
	item, err := s.item(ctx, c, id)
	if err != nil {
		return err
	}
	return s.Queue.Remove(ctx, item.ID)
}

func (s *Server) deleteItem(w http.ResponseWriter, r *http.Request, c Caller) error {
	if err := s.Remove(r.Context(), c, r.PathValue("item")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
