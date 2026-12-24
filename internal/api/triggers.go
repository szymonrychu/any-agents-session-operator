package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

// TriggerView is an entry of the trigger log.
type TriggerView struct {
	ID         string        `json:"id"`
	Trigger    queue.Trigger `json:"trigger"`
	Namespace  string        `json:"namespace"`
	Outcome    queue.Outcome `json:"outcome"`
	Reason     string        `json:"reason"`
	Pool       string        `json:"pool"`
	Session    string        `json:"session"`
	SessionUID string        `json:"sessionUid"`
	Run        int32         `json:"run"`
	EraseAt    time.Time     `json:"eraseAt"`
	// Event is what a Webhook got, in the single answer only.
	Event *TriggerEvent `json:"event,omitempty"`
}

type TriggerEvent struct {
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
}

// Cursor names v as After of the following page.
func (v TriggerView) Cursor() string {
	return strconv.FormatInt(v.Trigger.At.UnixMicro(), 10) + "." + v.ID
}

// TriggerQuery: zero fields do not filter.
type TriggerQuery struct {
	Namespace  string `json:"namespace,omitempty"`
	Kind       string `json:"kind,omitempty" jsonschema:"webhook, schedule, matrix, api, resource or chat"`
	Name       string `json:"name,omitempty"`
	Pool       string `json:"pool,omitempty"`
	SessionUID string `json:"sessionUid,omitempty"`
	Run        int32  `json:"run,omitempty"`
	Outcome    string `json:"outcome,omitempty" jsonschema:"started, sent, filtered, missed or failed"`
	Since      string `json:"since,omitempty" jsonschema:"RFC 3339, triggered then or later"`
	Until      string `json:"until,omitempty" jsonschema:"RFC 3339, triggered before"`
	Limit      *int   `json:"limit,omitempty" jsonschema:"1 to 200, default 50"`
	After      string `json:"after,omitempty" jsonschema:"next of the page before"`
}

// TriggerList is a page of the trigger log.
type TriggerList struct {
	Triggers []TriggerView `json:"triggers"` // never null
	Next     string        `json:"next,omitempty"`
}

// triggerCursor reads "<time in microseconds>.<id>".
func triggerCursor(text string) (queue.TriggerCursor, error) {
	at, id, _ := strings.Cut(text, ".")
	micros, err := strconv.ParseInt(at, 10, 64)
	parsed, err2 := uuid.Parse(id)
	if err != nil || err2 != nil || parsed == uuid.Nil || micros < 0 || micros > maxMicros {
		return queue.TriggerCursor{}, errBadRequest
	}
	return queue.TriggerCursor{At: time.UnixMicro(micros), ID: parsed}, nil
}

// span reads the times of a query; an empty one is zero.
func span(since, until string) (from, to time.Time, err error) {
	for text, into := range map[*string]*time.Time{&since: &from, &until: &to} {
		if *text != "" {
			if *into, err = time.Parse(time.RFC3339, *text); err != nil {
				return from, to, errBadRequest
			}
		}
	}
	return from, to, nil
}

func (s *Server) triggerFilter(q TriggerQuery) (queue.TriggerFilter, error) {
	f := queue.TriggerFilter{
		Namespaces: s.Namespaces, Namespace: q.Namespace, Kind: q.Kind, Name: q.Name, Pool: q.Pool,
		SessionUID: q.SessionUID, Run: q.Run, Outcome: queue.Outcome(q.Outcome), Limit: runsPage,
	}
	for _, text := range []string{q.Namespace, q.Kind, q.Name, q.Pool, q.SessionUID, q.Outcome} {
		if !isText(text) {
			return f, errBadRequest
		}
	}
	if q.Run < 0 {
		return f, errBadRequest
	}
	var err error
	if f.Since, f.Until, err = span(q.Since, q.Until); err != nil {
		return f, err
	}
	if q.Limit != nil {
		if *q.Limit < 1 || *q.Limit > maxRuns {
			return f, errBadRequest
		}
		f.Limit = *q.Limit
	}
	if q.After != "" {
		if f.After, err = triggerCursor(q.After); err != nil {
			return f, err
		}
	}
	return f, nil
}

func triggerView(e queue.TriggerEntry) TriggerView {
	v := TriggerView{
		ID: e.ID.String(), Trigger: e.Trigger, Namespace: e.Namespace, Outcome: e.Outcome, Reason: e.Reason,
		Pool: e.Pool, Session: e.Session, SessionUID: e.SessionUID, Run: e.Run, EraseAt: e.EraseAt.UTC(),
	}
	v.Trigger.At = v.Trigger.At.UTC()
	return v
}

// Triggers lists the trigger log, newest first.
func (s *Server) Triggers(ctx context.Context, c Caller, q TriggerQuery) (TriggerList, error) {
	pools, all, err := s.tokenPools(ctx, c)
	if err != nil {
		return TriggerList{}, err
	}
	f, err := s.triggerFilter(q)
	if err != nil {
		return TriggerList{}, err
	}
	if !all {
		f.Pools = pools
	}
	page := f.Limit
	f.Limit++ // the one more tells whether a page follows
	entries, err := s.Queue.ListTriggers(ctx, f)
	if err != nil {
		return TriggerList{}, err
	}
	more := len(entries) > page
	if more {
		entries = entries[:page]
	}
	out := TriggerList{Triggers: []TriggerView{}}
	for _, e := range entries {
		out.Triggers = append(out.Triggers, triggerView(e))
	}
	if more {
		out.Next = out.Triggers[page-1].Cursor()
	}
	return out, nil
}

// TriggerByID returns one entry with the event it holds.
func (s *Server) TriggerByID(ctx context.Context, c Caller, id string) (TriggerView, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return TriggerView{}, errNotFound
	}
	e, err := s.Queue.GetTrigger(ctx, parsed)
	if err != nil {
		return TriggerView{}, err
	}
	if err := s.allow(ctx, c, e.Namespace, e.Pool); err != nil {
		return TriggerView{}, err
	}
	v := triggerView(e)
	if e.Headers != nil || e.Body != nil {
		// The bytes are the sender's: JSON can carry neither what is no UTF-8 nor what is no JSON.
		body := bytes.ToValidUTF8(e.Body, []byte("\uFFFD"))
		if len(body) > 0 && !json.Valid(body) {
			body, _ = json.Marshal(string(body))
		}
		v.Event = &TriggerEvent{Headers: e.Headers, Body: body}
	}
	return v, nil
}

func (s *Server) listTriggers(w http.ResponseWriter, r *http.Request, c Caller) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	q := TriggerQuery{
		Namespace: params.Get("namespace"), Kind: params.Get("kind"), Name: params.Get("name"), Pool: params.Get("pool"),
		SessionUID: params.Get("sessionUid"), Outcome: params.Get("outcome"),
		Since: params.Get("since"), Until: params.Get("until"), After: params.Get("after"),
	}
	if text := params.Get("run"); text != "" {
		n, err := strconv.ParseInt(text, 10, 32)
		if err != nil {
			return errBadRequest
		}
		q.Run = int32(n)
	}
	if text := params.Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil {
			return errBadRequest
		}
		q.Limit = &n
	}
	out, err := s.Triggers(r.Context(), c, q)
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}

func (s *Server) getTrigger(w http.ResponseWriter, r *http.Request, c Caller) error {
	v, err := s.TriggerByID(r.Context(), c, r.PathValue("id"))
	if err != nil {
		return err
	}
	return replyAsIs(w, v)
}
