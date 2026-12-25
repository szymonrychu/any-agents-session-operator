package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/history"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
)

const (
	// maxHistory bounds the reads of the history at once: anyone who reaches the port may ask.
	maxHistory  = 8
	historyTime = 30 * time.Second

	runsPage = 50
	maxRuns  = 200
	// Of one page of events, and how much of the log is read for it.
	shortPage = 256 << 10
	fullPage  = 4 << 20
	pageRead  = 32 << 20

	// maxMicros is the end of the year 9999; PostgreSQL refuses times far past it.
	maxMicros = 253402300799999999
)

type RunView struct {
	UID       string            `json:"uid"`
	Namespace string            `json:"namespace"`
	Session   string            `json:"session"`
	Run       int32             `json:"run"`
	Agent     string            `json:"agent"`
	Pool      string            `json:"pool"`
	Labels    map[string]string `json:"labels"`
	Prompt    string            `json:"prompt"`
	Reason    string            `json:"reason"`
	StartedAt time.Time         `json:"startedAt"`
	EndedAt   time.Time         `json:"endedAt"`
	EraseAt   time.Time         `json:"eraseAt"`
	Trigger   *queue.Trigger    `json:"trigger,omitempty"` // of the Session
	Message   string            `json:"message,omitempty"` // of the end
	Context   *metrics.Context  `json:"context,omitempty"`
}

// Cursor names v as After of the following page.
func (v RunView) Cursor() string {
	return strconv.FormatInt(v.EndedAt.UnixMicro(), 10) + "." + v.UID + "." + strconv.Itoa(int(v.Run))
}

// RunQuery: zero fields do not filter.
type RunQuery struct {
	Namespace string   `json:"namespace,omitempty"`
	Agent     string   `json:"agent,omitempty"`
	Pool      string   `json:"pool,omitempty"`
	Labels    []string `json:"labels,omitempty" jsonschema:"each as key=value; all must match"`
	Since     string   `json:"since,omitempty" jsonschema:"RFC 3339, runs that ended then or later"`
	Until     string   `json:"until,omitempty" jsonschema:"RFC 3339, runs that ended before"`
	Limit     *int     `json:"limit,omitempty" jsonschema:"1 to 200, default 50"`
	After     string   `json:"after,omitempty" jsonschema:"next of the page before"`
}

// RunList is a page of runs.
type RunList struct {
	Runs []RunView `json:"runs"` // never null
	Next string    `json:"next,omitempty"`
}

// replyAsIs is reply without HTML escaping: events are sent as the event stream sends them, and
// the limit of a page counts what is sent.
func replyAsIs(w http.ResponseWriter, v any) error {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return nil
}

// isText tells whether PostgreSQL takes s.
func isText(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}

// runCursor reads "<end in microseconds>.<uid>.<run>".
func runCursor(text string) (queue.RunCursor, error) {
	parts := strings.Split(text, ".")
	if len(parts) != 3 || parts[1] == "" || !isText(parts[1]) {
		return queue.RunCursor{}, errBadRequest
	}
	micros, err := strconv.ParseInt(parts[0], 10, 64)
	run, err2 := strconv.ParseInt(parts[2], 10, 32)
	if err != nil || err2 != nil || micros < 0 || micros > maxMicros {
		return queue.RunCursor{}, errBadRequest
	}
	return queue.RunCursor{EndedAt: time.UnixMicro(micros), UID: parts[1], Run: int32(run)}, nil
}

// queryOf reads the query and refuses what r.URL.Query would drop without a word: a filter
// dropped that way lists unfiltered.
func queryOf(r *http.Request) (url.Values, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, errBadRequest
	}
	return q, nil
}

// labelFilter reads "key=value" filters; one key with two values would match nothing.
func labelFilter(given []string) (map[string]string, error) {
	labels := map[string]string{}
	for _, label := range given {
		k, v, ok := strings.Cut(label, "=")
		if before, twice := labels[k]; !ok || !isText(label) || twice && before != v {
			return nil, errBadRequest
		}
		labels[k] = v
	}
	return labels, nil
}

func (s *Server) runFilter(q RunQuery) (queue.RunFilter, error) {
	f := queue.RunFilter{
		Namespaces: s.Namespaces, Namespace: q.Namespace, Agent: q.Agent, Pool: q.Pool, Limit: runsPage,
	}
	if !isText(f.Namespace) || !isText(f.Agent) || !isText(f.Pool) {
		return f, errBadRequest
	}
	var err error
	if f.Labels, err = labelFilter(q.Labels); err != nil {
		return f, err
	}
	for text, into := range map[*string]*time.Time{&q.Since: &f.Since, &q.Until: &f.Until} {
		if *text != "" {
			t, err := time.Parse(time.RFC3339, *text)
			if err != nil {
				return f, errBadRequest
			}
			*into = t
		}
	}
	if q.Limit != nil {
		if *q.Limit < 1 || *q.Limit > maxRuns {
			return f, errBadRequest
		}
		f.Limit = *q.Limit
	}
	if q.After != "" {
		if f.After, err = runCursor(q.After); err != nil {
			return f, err
		}
	}
	return f, nil
}

// Runs lists the history, newest first.
func (s *Server) Runs(ctx context.Context, q RunQuery) (RunList, error) {
	f, err := s.runFilter(q)
	if err != nil {
		return RunList{}, err
	}
	page := f.Limit
	f.Limit++ // the one more tells whether a page follows
	runs, err := s.Queue.ListRuns(ctx, f)
	if err != nil {
		return RunList{}, err
	}
	more := len(runs) > page
	if more {
		runs = runs[:page]
	}
	out := RunList{Runs: []RunView{}}
	for _, run := range runs {
		out.Runs = append(out.Runs, RunView{
			UID: run.UID, Namespace: run.Namespace, Session: run.Session, Run: run.Run, Agent: run.Agent, Pool: run.Pool,
			Labels: run.Labels, Prompt: run.Prompt, Reason: run.Reason,
			StartedAt: run.StartedAt.UTC(), EndedAt: run.EndedAt.UTC(), EraseAt: run.EraseAt.UTC(),
			Trigger: utc(run.Trigger), Message: run.Message, Context: run.Context.Brief(),
		})
	}
	if more {
		out.Next = out.Runs[page-1].Cursor()
	}
	return out, nil
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	q := RunQuery{
		Namespace: params.Get("namespace"), Agent: params.Get("agent"), Pool: params.Get("pool"), Labels: params["label"],
		Since: params.Get("since"), Until: params.Get("until"), After: params.Get("after"),
	}
	if text := params.Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil {
			return errBadRequest
		}
		q.Limit = &n
	}
	out, err := s.Runs(r.Context(), q)
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}

// run returns the row, if its namespace is served.
func (s *Server) run(ctx context.Context, uid string, n int32) (queue.Run, error) {
	if n < 0 || !isText(uid) {
		return queue.Run{}, errNotFound
	}
	run, err := s.Queue.GetRun(ctx, uid, n)
	if err == nil && !s.served(run.Namespace) {
		err = errNotFound
	}
	return run, err
}

// pathRun is the run in the path, -1, which no row has, for one that is no int32.
func pathRun(r *http.Request) int32 {
	n, err := strconv.ParseInt(r.PathValue("run"), 10, 32)
	if err != nil {
		return -1
	}
	return int32(n)
}

func runKey(r queue.Run) archive.SessionKey {
	return archive.SessionKey{Namespace: r.Namespace, Name: r.Session, UID: r.UID}
}

// RunEvents returns one page of the events of a run.
func (s *Server) RunEvents(ctx context.Context, uid string, run int32, q history.Query) (history.Page, error) {
	switch q.View {
	case "":
		q.View = history.Short
	case history.Short, history.Full:
	default:
		return history.Page{}, errBadRequest
	}
	row, err := s.run(ctx, uid, run)
	if err != nil {
		return history.Page{}, err
	}
	var context *metrics.Context
	if q.After < 0 {
		context = row.Context.Fit()
	}
	if context != nil && q.EventBytes > 0 {
		// The page is a whole answer: the events give the context its place.
		out, err := history.Encode(context)
		if err != nil {
			return history.Page{}, err
		}
		q.PageBytes, q.EventBytes = q.PageBytes-len(out), q.EventBytes-len(out)
	}
	page, err := history.Read(ctx, s.Archive, runKey(row), int(row.Run), q)
	page.Context = context
	return page, err
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	q := history.Query{View: history.View(params.Get("view")), Types: params["type"], After: -1, PageBytes: shortPage, ReadBytes: pageRead}
	if q.View == history.Full {
		q.PageBytes = fullPage
	}
	if text := params.Get("after"); text != "" {
		seq, err := strconv.ParseInt(text, 10, 64)
		if err != nil || seq < 0 {
			return errBadRequest
		}
		q.After = seq
	}
	page, err := s.RunEvents(r.Context(), r.PathValue("uid"), pathRun(r), q)
	if err != nil {
		return err
	}
	return replyAsIs(w, page)
}

// RunEvent returns one event of a run in full.
func (s *Server) RunEvent(ctx context.Context, uid string, run int32, seq int64) (json.RawMessage, error) {
	if seq < 0 {
		return nil, errNotFound
	}
	row, err := s.run(ctx, uid, run)
	if err != nil {
		return nil, err
	}
	return history.Event(ctx, s.Archive, runKey(row), int(row.Run), seq)
}

func (s *Server) getRunEvent(w http.ResponseWriter, r *http.Request) error {
	seq, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil {
		seq = -1
	}
	event, err := s.RunEvent(r.Context(), r.PathValue("uid"), pathRun(r), seq)
	if err != nil {
		return err
	}
	return replyAsIs(w, event)
}

// DeleteRun erases one run of a Session that is gone; the runs of one that exists go with it.
func (s *Server) DeleteRun(ctx context.Context, c Caller, uid string, run int32) error {
	// Before anything is looked up: another token learns nothing.
	if !s.admin(c) {
		return apiError{http.StatusForbidden, "admin_only"}
	}
	row, err := s.run(ctx, uid, run)
	if err != nil {
		return err
	}
	sess := &v1alpha1.Session{}
	err = s.Client.Get(ctx, types.NamespacedName{Namespace: row.Namespace, Name: row.Session}, sess)
	switch {
	case err == nil && string(sess.UID) == row.UID:
		return apiError{http.StatusConflict, "session_exists"}
	case err != nil && !apierrors.IsNotFound(err):
		return err
	}
	if err := s.Archive.DeleteRun(ctx, runKey(row), int(row.Run)); err != nil {
		return err
	}
	return s.Queue.EraseRun(ctx, row.UID, row.Run)
}

func (s *Server) deleteRun(w http.ResponseWriter, r *http.Request, c Caller) error {
	if err := s.DeleteRun(r.Context(), c, r.PathValue("uid"), pathRun(r)); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
