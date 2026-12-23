package api

import (
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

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

func (s *Server) postEvent(w http.ResponseWriter, r *http.Request, token string) error {
	ctx, ns, pool := r.Context(), r.PathValue("ns"), r.PathValue("pool")
	if err := s.allow(ctx, token, ns, pool); err != nil {
		return err
	}
	if _, err := s.pool(ctx, ns, pool); err != nil {
		return err
	}
	var body struct {
		ID       string            `json:"id"`
		Prompt   string            `json:"prompt"`
		Priority int32             `json:"priority"`
		Labels   map[string]string `json:"labels"`
	}
	if err := decode(w, r, &body); err != nil {
		return err
	}
	if err := checkText(body.ID, body.Prompt); err != nil {
		return err
	}
	// The limits of the Session the labels end up in.
	if len(body.Labels) > maxLabels {
		return errBadRequest
	}
	for k, v := range body.Labels {
		if len(k) > maxLabelBytes || len(v) > maxLabelBytes || strings.ContainsRune(k+v, 0) {
			return errBadRequest
		}
	}
	item, created, err := s.Queue.Enqueue(ctx, queue.Event{
		Pool: queue.PoolRef{Namespace: ns, Name: pool}, DedupID: body.ID, Prompt: body.Prompt,
		Priority: int(body.Priority), Labels: body.Labels,
	})
	if err != nil {
		return err
	}
	out := map[string]any{
		"item": item.ID, "position": item.Position, "session": item.Session.Name, "duplicate": !created,
		"state": item.State,
	}
	if item.Reason != "" {
		out["reason"] = item.Reason
	}
	return reply(w, http.StatusAccepted, out)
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
