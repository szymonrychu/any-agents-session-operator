package api

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

type sessionView struct {
	Namespace    string                `json:"namespace"`
	Name         string                `json:"name"`
	Pool         string                `json:"pool,omitempty"`
	Phase        v1alpha1.SessionPhase `json:"phase"`
	Run          int32                 `json:"run"`
	Position     int32                 `json:"position,omitempty"`
	Unread       int                   `json:"unread"`
	LastActivity *metav1.Time          `json:"lastActivity,omitempty"`
	Message      string                `json:"message,omitempty"`
}

func ref(s *v1alpha1.Session) queue.SessionRef {
	return queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
}

func key(s *v1alpha1.Session) archive.SessionKey {
	return archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
}

func (s *Server) view(r *http.Request, sess *v1alpha1.Session) (sessionView, error) {
	unread, err := s.Queue.Unread(r.Context(), ref(sess))
	st := sess.Status
	phase := st.Phase
	if phase == "" {
		phase = v1alpha1.PhaseQueued
	}
	return sessionView{Namespace: sess.Namespace, Name: sess.Name, Pool: string(sess.Spec.PoolRef), Phase: phase,
		Run: st.Run, Position: st.QueuePosition, Unread: unread, LastActivity: st.LastActivity, Message: st.Message}, err
}

func target(s *v1alpha1.Session) wrapperclient.Target {
	return wrapperclient.Target{IP: s.Status.PodIP, RunID: wrapperclient.RunID(string(s.UID), s.Status.Run)}
}

// session returns the Session of the path if the token may see it and it is not being deleted.
func (s *Server) session(r *http.Request, token string) (*v1alpha1.Session, error) {
	ns := r.PathValue("ns")
	if !s.served(ns) {
		return nil, errNotFound
	}
	sess := &v1alpha1.Session{}
	if err := s.Client.Get(r.Context(), types.NamespacedName{Namespace: ns, Name: r.PathValue("name")}, sess); err != nil {
		return nil, err
	}
	if !sess.DeletionTimestamp.IsZero() {
		return nil, errNotFound
	}
	return sess, s.allow(r.Context(), token, ns, string(sess.Spec.PoolRef))
}

// tokenPools returns the pools the token opens; all is true for the admin.
func (s *Server) tokenPools(r *http.Request, token string) (pools []queue.PoolRef, all bool, err error) {
	if s.admin(token) {
		return nil, true, nil
	}
	list := &v1alpha1.SessionPoolList{}
	if err := s.Client.List(r.Context(), list); err != nil {
		return nil, false, err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if !s.served(p.Namespace) {
			continue
		}
		want, err := s.poolToken(r.Context(), p)
		if err != nil {
			return nil, false, err
		}
		if equal(want, token) {
			pools = append(pools, queue.PoolRef{Namespace: p.Namespace, Name: p.Name})
		}
	}
	if len(pools) == 0 {
		return nil, false, apiError{http.StatusUnauthorized, "unauthorized"}
	}
	return pools, false, nil
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request, token string) error {
	pools, all, err := s.tokenPools(r, token)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	list := &v1alpha1.SessionList{}
	if err := s.Client.List(r.Context(), list, client.InNamespace(q.Get("ns"))); err != nil {
		return err
	}
	out := []sessionView{}
	for i := range list.Items {
		sess := &list.Items[i]
		pool := string(sess.Spec.PoolRef)
		if !s.served(sess.Namespace) || !sess.DeletionTimestamp.IsZero() ||
			(!all && !slices.Contains(pools, queue.PoolRef{Namespace: sess.Namespace, Name: pool})) ||
			(q.Has("pool") && q.Get("pool") != pool) {
			continue
		}
		v, err := s.view(r, sess)
		if err != nil {
			return err
		}
		if !q.Has("phase") || q.Get("phase") == string(v.Phase) {
			out = append(out, v)
		}
	}
	return reply(w, http.StatusOK, map[string]any{"sessions": out})
}

func (s *Server) getSession(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	v, err := s.view(r, sess)
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, v)
}

func (s *Server) deleteSession(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	// The UID keeps a recreated Session alive.
	if err := s.Client.Delete(r.Context(), sess, client.Preconditions{UID: &sess.UID}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}

type messageView struct {
	ID     uuid.UUID          `json:"id"`
	Sender string             `json:"senderId"`
	Lane   queue.Lane         `json:"lane"`
	State  queue.MessageState `json:"state"`
	TurnID string             `json:"turnId,omitempty"`
	Reason string             `json:"reason,omitempty"`
}

func (s *Server) postMessage(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	var body struct {
		ID   string     `json:"id"`
		Text string     `json:"text"`
		Lane queue.Lane `json:"lane"`
	}
	if err := decode(w, r, &body); err != nil {
		return err
	}
	if body.Lane == "" {
		body.Lane = queue.LaneRegular
	}
	if body.Lane != queue.LaneRegular && body.Lane != queue.LaneInterrupt {
		return errBadRequest
	}
	if err := checkText(body.ID, body.Text); err != nil {
		return err
	}
	m, created, err := s.Queue.AddMessage(r.Context(), ref(sess), body.ID, body.Text, body.Lane)
	if err != nil {
		return err
	}
	return reply(w, http.StatusAccepted, map[string]any{"id": m.ID, "duplicate": !created, "state": m.State})
}

func (s *Server) getMessages(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	messages, err := s.Queue.Messages(r.Context(), ref(sess))
	if err != nil {
		return err
	}
	out := []messageView{}
	for _, m := range messages {
		out = append(out, messageView{ID: m.ID, Sender: m.DedupID, Lane: m.Lane, State: m.State, TurnID: m.TurnID, Reason: m.Reason})
	}
	return reply(w, http.StatusOK, map[string]any{"messages": out})
}

func (s *Server) getTranscript(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	body, id, err := s.Archive.Transcript(r.Context(), key(sess))
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	// Hundreds of megabytes outlast the write timeout of the server.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(10 * time.Minute))
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Claude-Session-Id", id)
	if _, err := io.Copy(w, body); err != nil {
		// The status is out: break the connection so the cut is visible.
		panic(http.ErrAbortHandler)
	}
	return nil
}

func (s *Server) interrupt(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	noTurn := apiError{http.StatusConflict, "no_turn"}
	if sess.Status.Phase != v1alpha1.PhaseRunning || sess.Status.PodIP == "" {
		return noTurn
	}
	err = s.Wrapper.Interrupt(r.Context(), target(sess))
	var refusal *wrapperclient.Error
	switch {
	case errors.As(err, &refusal) && refusal.Status == http.StatusConflict:
		return noTurn
	case err != nil:
		return apiError{http.StatusBadGateway, "pod_unreachable"}
	}
	return reply(w, http.StatusOK, map[string]any{})
}

func (s *Server) stop(w http.ResponseWriter, r *http.Request, token string) error {
	sess, err := s.session(r, token)
	if err != nil {
		return err
	}
	patch := client.MergeFrom(sess.DeepCopy())
	sess.Spec.Stop = true
	if err := s.Client.Patch(r.Context(), sess, patch); err != nil {
		return err
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}
