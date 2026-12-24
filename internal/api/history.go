package api

import (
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

type runView struct {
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

func (s *Server) runFilter(r *http.Request) (queue.RunFilter, error) {
	q, err := queryOf(r)
	if err != nil {
		return queue.RunFilter{}, err
	}
	f := queue.RunFilter{
		Namespaces: s.Namespaces, Namespace: q.Get("namespace"), Agent: q.Get("agent"), Pool: q.Get("pool"),
		Labels: map[string]string{}, Limit: runsPage,
	}
	if !isText(f.Namespace) || !isText(f.Agent) || !isText(f.Pool) {
		return f, errBadRequest
	}
	for _, label := range q["label"] {
		k, v, ok := strings.Cut(label, "=")
		if before, twice := f.Labels[k]; !ok || !isText(label) || twice && before != v {
			return f, errBadRequest
		}
		f.Labels[k] = v
	}
	for name, into := range map[string]*time.Time{"since": &f.Since, "until": &f.Until} {
		if text := q.Get(name); text != "" {
			t, err := time.Parse(time.RFC3339, text)
			if err != nil {
				return f, errBadRequest
			}
			*into = t
		}
	}
	if text := q.Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 || n > maxRuns {
			return f, errBadRequest
		}
		f.Limit = n
	}
	if text := q.Get("after"); text != "" {
		var err error
		if f.After, err = runCursor(text); err != nil {
			return f, err
		}
	}
	return f, nil
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) error {
	f, err := s.runFilter(r)
	if err != nil {
		return err
	}
	page := f.Limit
	f.Limit++ // the one more tells whether a page follows
	runs, err := s.Queue.ListRuns(r.Context(), f)
	if err != nil {
		return err
	}
	out := struct {
		Runs []runView `json:"runs"`
		Next string    `json:"next,omitempty"`
	}{Runs: []runView{}}
	if len(runs) > page {
		runs = runs[:page]
		last := runs[page-1]
		out.Next = strconv.FormatInt(last.EndedAt.UnixMicro(), 10) + "." + last.UID + "." + strconv.Itoa(int(last.Run))
	}
	for _, run := range runs {
		out.Runs = append(out.Runs, runView{
			UID: run.UID, Namespace: run.Namespace, Session: run.Session, Run: run.Run, Agent: run.Agent, Pool: run.Pool,
			Labels: run.Labels, Prompt: run.Prompt, Reason: run.Reason,
			StartedAt: run.StartedAt.UTC(), EndedAt: run.EndedAt.UTC(), EraseAt: run.EraseAt.UTC(),
		})
	}
	return reply(w, http.StatusOK, out)
}

// run returns the row the path names, if its namespace is served.
func (s *Server) run(r *http.Request) (queue.Run, error) {
	uid := r.PathValue("uid")
	n, err := strconv.ParseInt(r.PathValue("run"), 10, 32)
	if err != nil || !isText(uid) {
		return queue.Run{}, errNotFound
	}
	run, err := s.Queue.GetRun(r.Context(), uid, int32(n))
	if err == nil && !s.served(run.Namespace) {
		err = errNotFound
	}
	return run, err
}

func runKey(r queue.Run) archive.SessionKey {
	return archive.SessionKey{Namespace: r.Namespace, Name: r.Session, UID: r.UID}
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	q := history.Query{View: history.Short, Types: params["type"], After: -1, PageBytes: shortPage, ReadBytes: pageRead}
	switch view := history.View(params.Get("view")); view {
	case "", history.Short:
	case history.Full:
		q.View, q.PageBytes = view, fullPage
	default:
		return errBadRequest
	}
	if text := params.Get("after"); text != "" {
		seq, err := strconv.ParseInt(text, 10, 64)
		if err != nil || seq < 0 {
			return errBadRequest
		}
		q.After = seq
	}
	run, err := s.run(r)
	if err != nil {
		return err
	}
	page, err := history.Read(r.Context(), s.Archive, runKey(run), int(run.Run), q)
	if err != nil {
		return err
	}
	return replyAsIs(w, page)
}

func (s *Server) getRunEvent(w http.ResponseWriter, r *http.Request) error {
	seq, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil || seq < 0 {
		return errNotFound
	}
	run, err := s.run(r)
	if err != nil {
		return err
	}
	event, err := history.Event(r.Context(), s.Archive, runKey(run), int(run.Run), seq)
	if err != nil {
		return err
	}
	return replyAsIs(w, event)
}

// deleteRun erases one run of a Session that is gone; the runs of one that exists go with it.
func (s *Server) deleteRun(w http.ResponseWriter, r *http.Request, token string) error {
	// Before anything is looked up: another token learns nothing.
	if !s.admin(token) {
		return apiError{http.StatusForbidden, "admin_only"}
	}
	run, err := s.run(r)
	if err != nil {
		return err
	}
	sess := &v1alpha1.Session{}
	err = s.Client.Get(r.Context(), types.NamespacedName{Namespace: run.Namespace, Name: run.Session}, sess)
	switch {
	case err == nil && string(sess.UID) == run.UID:
		return apiError{http.StatusConflict, "session_exists"}
	case err != nil && !apierrors.IsNotFound(err):
		return err
	}
	if err := s.Archive.DeleteRun(r.Context(), runKey(run), int(run.Run)); err != nil {
		return err
	}
	if err := s.Queue.EraseRun(r.Context(), run.UID, run.Run); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
