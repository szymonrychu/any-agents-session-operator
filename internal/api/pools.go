package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/util/validation"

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
}

type MessageAnswer struct {
	ID        string    `json:"id"` // the caller's
	Duplicate bool      `json:"duplicate"`
	State     string    `json:"state"`
	Position  int       `json:"position"`
	Session   string    `json:"session"`
	Item      uuid.UUID `json:"item,omitzero"` // pool target only: what /v1/queue takes
	Reason    string    `json:"reason,omitempty"`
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
	return checkText(m.ID, m.Text)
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
	if _, err := s.pool(ctx, m.Namespace, m.Pool); err != nil {
		return MessageAnswer{}, err
	}
	var priority int32
	if m.Priority != nil {
		priority = *m.Priority
	}
	out, err := s.Queue.Store(ctx, queue.Event{
		Pool: queue.PoolRef{Namespace: m.Namespace, Name: m.Pool}, DedupID: m.ID, Prompt: m.Text,
		Priority: int(priority), Labels: m.Labels, Trigger: queue.Trigger{Kind: "api", ID: m.ID},
	})
	item := out.Item
	return MessageAnswer{ID: m.ID, Duplicate: out.Duplicate, State: string(item.State), Position: item.Position,
		Session: item.Session.Name, Item: item.ID, Reason: item.Reason}, err
}

func (s *Server) toSession(ctx context.Context, c Caller, m MessageRequest) (MessageAnswer, error) {
	sess, err := s.sessionOf(ctx, c, m.Namespace, m.Session)
	if err != nil {
		return MessageAnswer{}, err
	}
	lane := m.Lane
	if lane == "" {
		lane = queue.LaneRegular
	}
	out, err := s.Queue.AddMessage(ctx, ref(sess), m.ID, m.Text, lane, queue.Trigger{Kind: "api", ID: m.ID}, queue.Log{})
	msg := out.Message
	return MessageAnswer{ID: m.ID, Duplicate: out.Duplicate, State: string(msg.State),
		Position: int(sess.Status.QueuePosition), Session: sess.Name, Reason: msg.Reason}, err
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
	for _, i := range items {
		v := view(i)
		if i.State == queue.StateQueued {
			waiting = append(waiting, v)
		} else {
			running = append(running, v)
		}
	}
	return QueueView{Waiting: waiting, Running: running, MaxSessions: p.Spec.MaxSessions,
		Counts: map[string]int{"queued": len(waiting), "running": len(running)}}, nil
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
