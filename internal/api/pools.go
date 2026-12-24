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
	switch {
	// The id marks the text in the transcript; aaso: ids are the operator's own.
	case !session.ValidRef(id) || strings.HasPrefix(id, "aaso:") || text == "" || strings.ContainsRune(text, 0):
		return errBadRequest
	case len(text) > maxText:
		return errTooLarge
	case session.Blocked(text):
		return errBlocked
	}
	return nil
}

// messageRequest is a message for a pool, where it starts a Session, or for a Session.
type messageRequest struct {
	ID        string            `json:"id"`
	Namespace string            `json:"namespace"`
	Pool      string            `json:"pool"`
	Session   string            `json:"session"`
	Text      string            `json:"text"`
	Priority  *int32            `json:"priority"`
	Labels    map[string]string `json:"labels"`
	Lane      queue.Lane        `json:"lane"`
}

type messageAnswer struct {
	ID        string    `json:"id"` // the caller's
	Duplicate bool      `json:"duplicate"`
	State     string    `json:"state"`
	Position  int       `json:"position"`
	Session   string    `json:"session"`
	Item      uuid.UUID `json:"item,omitzero"` // pool target only: what /v1/queue takes
	Reason    string    `json:"reason,omitempty"`
}

// check refuses a request by its own content: nothing it says depends on what exists.
func (m messageRequest) check() error {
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

func (s *Server) postMessage(w http.ResponseWriter, r *http.Request, token string) error {
	var body messageRequest
	if err := decode(w, r, &body); err != nil {
		return err
	}
	if err := body.check(); err != nil {
		return err
	}
	send := s.toSession
	if body.Pool != "" {
		send = s.toPool
	}
	out, err := send(r.Context(), token, body)
	if err != nil {
		return err
	}
	return reply(w, http.StatusAccepted, out)
}

func (s *Server) toPool(ctx context.Context, token string, m messageRequest) (messageAnswer, error) {
	if err := s.allow(ctx, token, m.Namespace, m.Pool); err != nil {
		return messageAnswer{}, err
	}
	if _, err := s.pool(ctx, m.Namespace, m.Pool); err != nil {
		return messageAnswer{}, err
	}
	var priority int32
	if m.Priority != nil {
		priority = *m.Priority
	}
	item, created, err := s.Queue.Enqueue(ctx, queue.Event{
		Pool: queue.PoolRef{Namespace: m.Namespace, Name: m.Pool}, DedupID: m.ID, Prompt: m.Text,
		Priority: int(priority), Labels: m.Labels,
	})
	return messageAnswer{ID: m.ID, Duplicate: !created, State: string(item.State), Position: item.Position,
		Session: item.Session.Name, Item: item.ID, Reason: item.Reason}, err
}

func (s *Server) toSession(ctx context.Context, token string, m messageRequest) (messageAnswer, error) {
	sess, err := s.sessionOf(ctx, token, m.Namespace, m.Session)
	if err != nil {
		return messageAnswer{}, err
	}
	lane := m.Lane
	if lane == "" {
		lane = queue.LaneRegular
	}
	msg, created, err := s.Queue.AddMessage(ctx, ref(sess), m.ID, m.Text, lane)
	return messageAnswer{ID: m.ID, Duplicate: !created, State: string(msg.State),
		Position: int(sess.Status.QueuePosition), Session: sess.Name, Reason: msg.Reason}, err
}

type itemView struct {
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

func view(i queue.Item) itemView {
	return itemView{Item: i.ID, Kind: i.Kind, Position: i.Position, Session: i.Session.Name, State: i.State,
		Reason: i.Reason, Prompt: preview(i.Prompt), Priority: i.Priority, Labels: i.Labels, CreatedAt: i.CreatedAt}
}

func (s *Server) getItem(w http.ResponseWriter, r *http.Request, token string) error {
	item, err := s.item(r, token, r.PathValue("item"))
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, view(item))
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

func (s *Server) getQueue(w http.ResponseWriter, r *http.Request, token string) error {
	ctx, ns, name := r.Context(), r.PathValue("ns"), r.PathValue("pool")
	if err := s.allow(ctx, token, ns, name); err != nil {
		return err
	}
	pool, err := s.pool(ctx, ns, name)
	if err != nil {
		return err
	}
	items, err := s.Queue.List(ctx, queue.PoolRef{Namespace: ns, Name: name})
	if err != nil {
		return err
	}
	waiting, running := []itemView{}, []itemView{}
	for _, i := range items {
		v := view(i)
		if i.State == queue.StateQueued {
			waiting = append(waiting, v)
		} else {
			running = append(running, v)
		}
	}
	return reply(w, http.StatusOK, map[string]any{
		"waiting": waiting, "running": running, "maxSessions": pool.Spec.MaxSessions,
		"counts": map[string]int{"queued": len(waiting), "running": len(running)},
	})
}

// item returns an item the token may see; one without a pool is the admin's only.
func (s *Server) item(r *http.Request, token, id string) (queue.Item, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return queue.Item{}, errNotFound
	}
	item, err := s.Queue.Get(r.Context(), parsed)
	if err != nil {
		return queue.Item{}, err
	}
	ns := item.Pool.Namespace
	if item.Pool.Name == "" {
		ns = item.Session.Namespace
	}
	return item, s.allow(r.Context(), token, ns, item.Pool.Name)
}

func (s *Server) patchItem(w http.ResponseWriter, r *http.Request, token string) error {
	item, err := s.item(r, token, r.PathValue("item"))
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
	if body.First == (body.Before != "") {
		return errBadRequest
	}
	if body.First {
		err = s.Queue.MoveFirst(r.Context(), item.ID)
	} else {
		var before queue.Item
		if before, err = s.item(r, token, body.Before); err == nil {
			err = s.Queue.MoveBefore(r.Context(), item.ID, before.ID)
		}
	}
	if err != nil {
		return err
	}
	if item, err = s.Queue.Get(r.Context(), item.ID); err != nil {
		return err
	}
	return reply(w, http.StatusOK, map[string]any{"item": item.ID, "position": item.Position})
}

func (s *Server) deleteItem(w http.ResponseWriter, r *http.Request, token string) error {
	item, err := s.item(r, token, r.PathValue("item"))
	if err != nil {
		return err
	}
	if err := s.Queue.Remove(r.Context(), item.ID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
