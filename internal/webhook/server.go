package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const (
	// maxBody is GitHub's own limit.
	maxBody = 25 << 20
	// bodyBudget is what the bodies in work of one copy may declare together.
	bodyBudget = 32 << 20
	bodyWait   = 5 * time.Second
	// storeTimeout answers a sender before it gives up.
	storeTimeout = 10 * time.Second
	// refusedEvery spaces the log lines of wrong logins of one Webhook.
	refusedEvery = 10 * time.Second
	defaultHours = 72
)

// Handler serves POST /hooks/{path}. No answer and no log line quotes the event, a header or a
// secret.
func (h *Hooks) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hooks/{path}", h.receive)
	return mux
}

func (h *Hooks) receive(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	hook, err := h.owner(ctx, r.PathValue("path"))
	if err != nil {
		unavailable(w, "a Webhook cannot be read", "err", err)
		return
	}
	if hook == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	about := []any{"namespace", hook.Namespace, "webhook", hook.Name}
	rules, err := h.check(ctx, hook)
	var secret string
	if err == nil && hook.Spec.Auth != nil {
		secret, err = h.secret(ctx, hook)
	}
	if err != nil {
		var no *refusal
		if errors.As(err, &no) {
			http.Error(w, "the Webhook is not accepted", http.StatusServiceUnavailable)
			return
		}
		unavailable(w, "a Webhook cannot be checked", append(about, "err", err)...)
		return
	}
	// A token is checked before the body is read, a signature needs it.
	signed := hook.Spec.Auth != nil && hook.Spec.Auth.HMAC != nil
	if !signed && !Authorized(hook.Spec.Auth, secret, r.Header, nil) {
		h.unauthorized(w, hook)
		return
	}
	if r.ContentLength > maxBody {
		http.Error(w, "the body is over 25 MB", http.StatusRequestEntityTooLarge)
		return
	}
	declared := r.ContentLength
	if declared < 0 {
		declared = maxBody
	}
	waiting, cancel := context.WithTimeout(ctx, h.bodyWait)
	defer cancel()
	if h.bodies.Acquire(waiting, declared) != nil {
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	defer h.bodies.Release(declared)
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			http.Error(w, "the body is over 25 MB", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "the body cannot be read", http.StatusBadRequest)
		return
	}
	if signed && !Authorized(hook.Spec.Auth, secret, r.Header, raw) {
		h.unauthorized(w, hook)
		return
	}
	body, err := ParseBody(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	trigger, err := h.take(ctx, hook, rules, headers(r.Header, hook.Spec.Auth), body, raw)
	if err != nil {
		// The database's message may quote the event; its code does not.
		var refused *pgconn.PgError
		if errors.As(err, &refused) {
			about = append(about, "sqlstate", refused.Code)
		}
		unavailable(w, "an event cannot be stored", about...)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"trigger": trigger})
}

// take filters the event, makes its prompts and stores it. It returns the id of the log entry,
// empty when none is kept.
func (h *Hooks) take(ctx context.Context, hook *v1alpha1.Webhook, rules *Rules, header map[string]string, body any, raw []byte) (string, error) {
	id := uuid.New()
	trigger := queue.Trigger{Kind: "webhook", Name: hook.Name, ID: id.String(), At: h.now()}
	entry := queue.Log{ID: id, Hours: ptr.Deref(hook.Spec.HistoryHours, defaultHours), Headers: header, Body: raw}
	pool := queue.PoolRef{Namespace: hook.Namespace, Name: string(hook.Spec.PoolRef)}

	outcome, reason := queue.OutcomeFiltered, ""
	var start, followup string
	ok, why := rules.Match(ctx, body, header)
	if ok {
		var err error
		start, followup, err = rules.Prompts(body, header)
		outcome = queue.OutcomeFailed
		switch {
		case errors.Is(err, ErrTooLarge):
			reason = "too_large"
		case err != nil:
			reason = "template"
		default:
			reason = cmp.Or(session.CheckText(start), session.CheckText(followup))
		}
	} else {
		reason = why
	}

	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if !ok || reason != "" {
		err := h.Queue.LogTrigger(ctx, queue.TriggerEntry{
			Trigger: trigger, Namespace: pool.Namespace, Pool: pool.Name, Outcome: outcome, Reason: reason,
		}, entry)
		if entry.Hours <= 0 {
			return "", err
		}
		return id.String(), err
	}
	event := queue.Event{Pool: pool, Prompt: start, Followup: followup, Trigger: trigger, Log: entry}
	if hook.Spec.Reuse {
		event.Key = "webhook/" + hook.Name
	}
	stored, err := h.Queue.Store(ctx, event)
	if stored.Log == uuid.Nil {
		return "", err
	}
	return stored.Log.String(), err
}

// headers is what the filter, the prompts and the log see: names in lower case, several values
// joined, without the header that carries the login.
func headers(h http.Header, auth *v1alpha1.WebhookAuth) map[string]string {
	out := make(map[string]string, len(h))
	for name, values := range h {
		// A header may hold bytes that the database takes in no text.
		out[strings.ToLower(name)] = strings.ToValidUTF8(strings.Join(values, ", "), "\uFFFD")
	}
	if l := login(auth); l != nil {
		fallback := "Authorization"
		if auth.HMAC != nil {
			fallback = "X-Hub-Signature-256"
		}
		delete(out, strings.ToLower(headerName(l, fallback)))
	}
	return out
}

func (h *Hooks) unauthorized(w http.ResponseWriter, hook *v1alpha1.Webhook) {
	h.mu.Lock()
	say := h.now().Sub(h.refused[hook.UID]) >= refusedEvery
	if say {
		h.refused[hook.UID] = h.now()
	}
	h.mu.Unlock()
	if say {
		slog.Warn("webhook: wrong or missing login", "namespace", hook.Namespace, "webhook", hook.Name)
	}
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

func unavailable(w http.ResponseWriter, what string, about ...any) {
	slog.Error("webhook: "+what, about...)
	http.Error(w, "unavailable", http.StatusServiceUnavailable)
}
