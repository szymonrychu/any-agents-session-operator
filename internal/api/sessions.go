package api

import (
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

type SessionView struct {
	Namespace    string                `json:"namespace"`
	Name         string                `json:"name"`
	UID          types.UID             `json:"uid"`
	Agent        string                `json:"agent"`
	Labels       map[string]string     `json:"labels,omitempty"`
	Pool         string                `json:"pool,omitempty"`
	Phase        v1alpha1.SessionPhase `json:"phase"`
	Run          int32                 `json:"run"`
	Position     int32                 `json:"position,omitempty"`
	Unread       int                   `json:"unread"`
	Key          string                `json:"key,omitempty"`
	LastActivity *metav1.Time          `json:"lastActivity,omitempty"`
	Message      string                `json:"message,omitempty"`
	// Context is that of the current run, else of the last one that said it.
	Context *metrics.Context `json:"context,omitempty"`
}

// SessionFilter: zero fields do not filter.
type SessionFilter struct {
	Namespace string   `json:"namespace,omitempty"`
	Pool      *string  `json:"pool,omitempty" jsonschema:"empty text: sessions without a pool"`
	Agent     string   `json:"agent,omitempty"`
	Phase     *string  `json:"phase,omitempty" jsonschema:"Queued, Warm, Starting, Running, Finished or Failed"`
	Labels    []string `json:"labels,omitempty" jsonschema:"each as key=value; all must match"`
	After     string   `json:"after,omitempty" jsonschema:"next of the page before"` // "<namespace>/<name>"
}

func ref(s *v1alpha1.Session) queue.SessionRef {
	return queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
}

func key(s *v1alpha1.Session) archive.SessionKey {
	return archive.SessionKey{Namespace: s.Namespace, Name: s.Name, UID: string(s.UID)}
}

func phaseOf(s *v1alpha1.Session) v1alpha1.SessionPhase {
	if s.Status.Phase == "" {
		return v1alpha1.PhaseQueued
	}
	return s.Status.Phase
}

func (s *Server) view(ctx context.Context, sess *v1alpha1.Session) (SessionView, error) {
	row, err := s.Queue.Session(ctx, ref(sess))
	if errors.Is(err, queue.ErrNotFound) {
		err = nil // made with kubectl just now
	}
	st := sess.Status
	var usage *metrics.Context
	if err == nil {
		usage, err = s.Queue.RunContext(ctx, string(sess.UID), st.Run)
	}
	var labels map[string]string
	if len(sess.Spec.Labels) > 0 {
		labels = map[string]string{}
		for k, v := range sess.Spec.Labels {
			labels[k] = string(v)
		}
	}
	return SessionView{Namespace: sess.Namespace, Name: sess.Name, UID: sess.UID,
		Agent: string(sess.Spec.AgentRef), Labels: labels,
		Pool: string(sess.Spec.PoolRef), Phase: phaseOf(sess), Run: st.Run, Position: st.QueuePosition, Unread: row.Unread,
		Key:          row.Key,
		LastActivity: st.LastActivity, Message: st.Message, Context: usage}, err
}

func target(s *v1alpha1.Session) wrapperclient.Target {
	return wrapperclient.Target{IP: s.Status.PodIP, RunID: wrapperclient.RunID(string(s.UID), s.Status.Run)}
}

// sessionOf returns a Session if the caller may see it and it is not being deleted.
func (s *Server) sessionOf(ctx context.Context, c Caller, namespace, name string) (*v1alpha1.Session, error) {
	if !s.served(namespace) {
		return nil, errNotFound
	}
	sess := &v1alpha1.Session{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, sess); err != nil {
		return nil, err
	}
	if !sess.DeletionTimestamp.IsZero() {
		return nil, errNotFound
	}
	return sess, s.allow(ctx, c, namespace, string(sess.Spec.PoolRef))
}

// tokenPools returns the pools the token opens; all is true for the admin.
func (s *Server) tokenPools(ctx context.Context, c Caller) (pools []queue.PoolRef, all bool, err error) {
	if s.admin(c) {
		return nil, true, nil
	}
	list := &v1alpha1.SessionPoolList{}
	if err := s.Client.List(ctx, list); err != nil {
		return nil, false, err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if !s.served(p.Namespace) {
			continue
		}
		if opens(p, c.token) {
			pools = append(pools, queue.PoolRef{Namespace: p.Namespace, Name: p.Name})
		}
	}
	if len(pools) == 0 {
		return nil, false, apiError{http.StatusUnauthorized, "unauthorized"}
	}
	return pools, false, nil
}

// Sessions yields those the caller may see, ordered by "<namespace>/<name>".
func (s *Server) Sessions(ctx context.Context, c Caller, f SessionFilter) iter.Seq2[SessionView, error] {
	return func(yield func(SessionView, error) bool) {
		if err := s.sessions(ctx, c, f, yield); err != nil {
			yield(SessionView{}, err)
		}
	}
}

func (s *Server) sessions(ctx context.Context, c Caller, f SessionFilter, yield func(SessionView, error) bool) error {
	labels, err := labelFilter(f.Labels)
	if err != nil {
		return err
	}
	pools, all, err := s.tokenPools(ctx, c)
	if err != nil {
		return err
	}
	// The cache answers a namespace it does not watch with an error.
	if f.Namespace != "" && !s.served(f.Namespace) {
		return nil
	}
	list := &v1alpha1.SessionList{}
	if err := s.Client.List(ctx, list, client.InNamespace(f.Namespace)); err != nil {
		return err
	}
	text := func(sess v1alpha1.Session) string { return sess.Namespace + "/" + sess.Name }
	slices.SortFunc(list.Items, func(a, b v1alpha1.Session) int { return strings.Compare(text(a), text(b)) })
next:
	for i := range list.Items {
		sess := &list.Items[i]
		pool := string(sess.Spec.PoolRef)
		if f.After != "" && text(*sess) <= f.After ||
			!s.served(sess.Namespace) || !sess.DeletionTimestamp.IsZero() ||
			(!all && !slices.Contains(pools, queue.PoolRef{Namespace: sess.Namespace, Name: pool})) ||
			(f.Pool != nil && *f.Pool != pool) ||
			(f.Agent != "" && f.Agent != string(sess.Spec.AgentRef)) ||
			(f.Phase != nil && *f.Phase != string(phaseOf(sess))) {
			continue
		}
		for k, v := range labels {
			if got, ok := sess.Spec.Labels[k]; !ok || string(got) != v {
				continue next
			}
		}
		v, err := s.view(ctx, sess)
		if err != nil {
			return err
		}
		v.Context = v.Context.Brief()
		if !yield(v, nil) {
			break
		}
	}
	return nil
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request, c Caller) error {
	q, err := queryOf(r)
	if err != nil {
		return err
	}
	// The old name of namespace would list unfiltered.
	if q.Has("ns") {
		return errBadRequest
	}
	f := SessionFilter{Namespace: q.Get("namespace"), Agent: q.Get("agent"), Labels: q["label"]}
	if q.Has("pool") {
		f.Pool = new(q.Get("pool"))
	}
	if q.Has("phase") {
		f.Phase = new(q.Get("phase"))
	}
	out := []SessionView{}
	for v, err := range s.Sessions(r.Context(), c, f) {
		if err != nil {
			return err
		}
		out = append(out, v)
	}
	return reply(w, http.StatusOK, map[string]any{"sessions": out})
}

// Session returns one Session.
func (s *Server) Session(ctx context.Context, c Caller, namespace, name string) (SessionView, error) {
	sess, err := s.sessionOf(ctx, c, namespace, name)
	if err != nil {
		return SessionView{}, err
	}
	v, err := s.view(ctx, sess)
	v.Context = v.Context.Fit()
	return v, err
}

func (s *Server) getSession(w http.ResponseWriter, r *http.Request, c Caller) error {
	v, err := s.Session(r.Context(), c, r.PathValue("ns"), r.PathValue("name"))
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, v)
}

// DeleteSession deletes a Session, which erases its history too.
func (s *Server) DeleteSession(ctx context.Context, c Caller, namespace, name string) error {
	sess, err := s.sessionOf(ctx, c, namespace, name)
	if err != nil {
		return err
	}
	// The UID keeps a recreated Session alive.
	if err := s.Client.Delete(ctx, sess, client.Preconditions{UID: &sess.UID}); err != nil {
		return err
	}
	return s.Queue.End(ctx, ref(sess), string(sess.UID), "removed")
}

func (s *Server) deleteSession(w http.ResponseWriter, r *http.Request, c Caller) error {
	if err := s.DeleteSession(r.Context(), c, r.PathValue("ns"), r.PathValue("name")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}

type MessageView struct {
	ID     uuid.UUID          `json:"id"`
	Sender string             `json:"senderId"`
	Lane   queue.Lane         `json:"lane"`
	State  queue.MessageState `json:"state"`
	TurnID string             `json:"turnId,omitempty"`
	Reason string             `json:"reason,omitempty"`
	// Trigger is absent for one stored before the triggers were.
	Trigger *queue.Trigger `json:"trigger,omitempty"`
}

func utc(t *queue.Trigger) *queue.Trigger {
	if t == nil {
		return nil
	}
	out := *t
	out.At = out.At.UTC()
	return &out
}

// Messages returns those of a Session, in order of arrival.
func (s *Server) Messages(ctx context.Context, c Caller, namespace, name string) ([]MessageView, error) {
	sess, err := s.sessionOf(ctx, c, namespace, name)
	if err != nil {
		return nil, err
	}
	messages, err := s.Queue.Messages(ctx, ref(sess))
	if err != nil {
		return nil, err
	}
	out := []MessageView{}
	for _, m := range messages {
		out = append(out, MessageView{ID: m.ID, Sender: m.DedupID, Lane: m.Lane, State: m.State, TurnID: m.TurnID, Reason: m.Reason,
			Trigger: utc(m.Trigger)})
	}
	return out, nil
}

func (s *Server) getMessages(w http.ResponseWriter, r *http.Request, c Caller) error {
	out, err := s.Messages(r.Context(), c, r.PathValue("ns"), r.PathValue("name"))
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, map[string]any{"messages": out})
}

func (s *Server) getTranscript(w http.ResponseWriter, r *http.Request, c Caller) error {
	sess, err := s.sessionOf(r.Context(), c, r.PathValue("ns"), r.PathValue("name"))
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

// Interrupt ends the running turn of a Session.
func (s *Server) Interrupt(ctx context.Context, c Caller, namespace, name string) error {
	sess, err := s.sessionOf(ctx, c, namespace, name)
	if err != nil {
		return err
	}
	noTurn := apiError{http.StatusConflict, "no_turn"}
	if sess.Status.Phase != v1alpha1.PhaseRunning || sess.Status.PodIP == "" {
		return noTurn
	}
	err = s.Wrapper.Interrupt(ctx, target(sess))
	var refusal *wrapperclient.Error
	switch {
	case errors.As(err, &refusal) && refusal.Status == http.StatusConflict:
		return noTurn
	case err != nil:
		return apiError{http.StatusBadGateway, "pod_unreachable"}
	}
	return nil
}

func (s *Server) interrupt(w http.ResponseWriter, r *http.Request, c Caller) error {
	if err := s.Interrupt(r.Context(), c, r.PathValue("ns"), r.PathValue("name")); err != nil {
		return err
	}
	return reply(w, http.StatusOK, map[string]any{})
}

// Stop asks a Session to end.
func (s *Server) Stop(ctx context.Context, c Caller, namespace, name string) error {
	sess, err := s.sessionOf(ctx, c, namespace, name)
	if err != nil {
		return err
	}
	patch := client.MergeFrom(sess.DeepCopy())
	sess.Spec.Stop = true
	if err := s.Client.Patch(ctx, sess, patch); err != nil {
		return err
	}
	return s.Queue.End(ctx, ref(sess), string(sess.UID), "stopped")
}

func (s *Server) stop(w http.ResponseWriter, r *http.Request, c Caller) error {
	if err := s.Stop(r.Context(), c, r.PathValue("ns"), r.PathValue("name")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}
