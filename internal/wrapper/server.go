package wrapper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	maxBody       = 1 << 20
	maxTranscript = 256 << 20
	heartbeat     = 15 * time.Second
	writeTimeout  = 10 * time.Second
	sessionHeader = "X-Claude-Session-Id"
	runHeader     = "X-Aaso-Run"

	protocolHeader = "X-Aaso-Protocol"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Handler serves the HTTP API.
func (r *Runtime) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/transcript", r.putTranscript)
	mux.HandleFunc("GET /v1/transcript", r.getTranscript)
	mux.HandleFunc("POST /v1/start", r.postStart)
	mux.HandleFunc("POST /v1/messages", r.postMessage)
	mux.HandleFunc("GET /v1/messages/{id}", func(w http.ResponseWriter, req *http.Request) {
		reply(w, http.StatusOK, r.message(req.PathValue("id")))
	})
	mux.HandleFunc("POST /v1/interrupt", r.postInterrupt)
	mux.HandleFunc("POST /v1/saved", r.postSaved)
	mux.HandleFunc("POST /v1/close", func(w http.ResponseWriter, _ *http.Request) {
		if err := r.closeIdle(); err != nil {
			failSession(w, err)
			return
		}
		reply(w, http.StatusAccepted, map[string]string{})
	})
	mux.HandleFunc("GET /v1/events", r.getEvents)
	mux.HandleFunc("GET /v1/subagents", r.getSubagents)
	mux.HandleFunc("GET /v1/state", func(w http.ResponseWriter, _ *http.Request) {
		s := r.status()
		if f, size, err := r.openTranscript(s.ClaudeSessionID); err == nil {
			_ = f.Close()
			s.TranscriptBytes = size
		}
		reply(w, http.StatusOK, s)
	})
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if r.status().State == "exiting" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return r.identified(mux)
}

// identified names the run on every answer and refuses callers that expect another one: pod
// addresses are reused. Without the header anyone is served, for manual use.
func (r *Runtime) identified(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(protocolHeader, wrapperclient.Protocol)
		if r.cfg.RunID != "" {
			w.Header().Set(runHeader, r.cfg.RunID)
		}
		if want := req.Header.Get(runHeader); want != "" && want != r.cfg.RunID {
			fail(w, http.StatusMisdirectedRequest, "wrong_run")
			return
		}
		next.ServeHTTP(w, req)
	})
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, reason string) {
	reply(w, code, map[string]string{"error": reason})
}

// failSession maps an error of the runtime or the session to its status.
func failSession(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errExiting), errors.Is(err, errNotReady), errors.Is(err, errNotStarted), errors.Is(err, errStarted), errors.Is(err, errBusy):
		fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, session.ErrSelfCommand):
		fail(w, http.StatusConflict, errBusy.Error())
	case errors.Is(err, session.ErrNoTurn):
		fail(w, http.StatusConflict, "no_turn")
	case errors.Is(err, session.ErrDialogOpen):
		fail(w, http.StatusConflict, "dialog_open")
	case errors.Is(err, session.ErrSlashCommand):
		fail(w, http.StatusUnprocessableEntity, "blocked_command")
	default:
		fail(w, http.StatusServiceUnavailable, err.Error())
	}
}

func decode(w http.ResponseWriter, req *http.Request, into any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxBody)).Decode(into)
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		fail(w, http.StatusRequestEntityTooLarge, "body_too_large")
	case err != nil:
		fail(w, http.StatusBadRequest, "bad_json")
	}
	return err == nil
}

func (r *Runtime) postStart(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Resume string `json:"resume"`
	}
	if !decode(w, req, &body) {
		return
	}
	if body.Resume != "" && !uuidPattern.MatchString(body.Resume) {
		fail(w, http.StatusBadRequest, "bad_session_id")
		return
	}
	id, err := r.start(body.Resume)
	if err != nil {
		failSession(w, err)
		return
	}
	reply(w, http.StatusAccepted, map[string]string{"claude_session_id": id})
}

func (r *Runtime) postMessage(w http.ResponseWriter, req *http.Request) {
	var body struct {
		ID   string       `json:"id"`
		Text string       `json:"text"`
		Lane session.Lane `json:"lane"`
	}
	if !decode(w, req, &body) {
		return
	}
	if body.Lane == "" {
		body.Lane = session.LaneRegular
	}
	switch {
	case !session.ValidRef(body.ID) || body.Text == "" || (body.Lane != session.LaneRegular && body.Lane != session.LaneInterrupt):
		fail(w, http.StatusBadRequest, "bad_message")
	case session.Blocked(body.Text):
		failSession(w, session.ErrSlashCommand)
	default:
		d, err := r.send(req.Context(), body.ID, body.Text, body.Lane)
		if err != nil {
			failSession(w, err)
			return
		}
		reply(w, http.StatusAccepted, d)
	}
}

func (r *Runtime) postInterrupt(w http.ResponseWriter, req *http.Request) {
	if err := r.interrupt(context.WithoutCancel(req.Context())); err != nil {
		failSession(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]string{})
}

// uploadable reports why a transcript may not be uploaded. r.mu is held.
func (r *Runtime) uploadable() error {
	switch {
	case r.exiting:
		return errExiting
	case r.sess != nil:
		return errStarted
	}
	return nil
}

func (r *Runtime) putTranscript(w http.ResponseWriter, req *http.Request) {
	id := req.URL.Query().Get("claude_session_id")
	if !uuidPattern.MatchString(id) {
		fail(w, http.StatusBadRequest, "bad_session_id")
		return
	}
	r.mu.Lock()
	err := r.uploadable()
	r.mu.Unlock()
	if err != nil {
		failSession(w, err)
		return
	}
	dir := filepath.Join(r.cfg.ConfigDir, "projects", projectDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		failSession(w, err)
		return
	}
	tmp, err := os.CreateTemp(dir, ".upload-")
	if err != nil {
		failSession(w, err)
		return
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = io.Copy(tmp, http.MaxBytesReader(w, req.Body, maxTranscript))
	if err = errors.Join(err, tmp.Close()); err != nil {
		fail(w, http.StatusBadRequest, "upload_failed")
		return
	}
	reason, cut, err := trimTranscript(tmp.Name())
	if err != nil {
		failSession(w, err)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	path := filepath.Join(dir, id+".jsonl")
	if err = r.uploadable(); err == nil {
		if reason == reasonNoConversation {
			if err = os.Remove(path); errors.Is(err, os.ErrNotExist) {
				err = nil
			}
		} else {
			err = os.Rename(tmp.Name(), path)
		}
	}
	if err != nil {
		failSession(w, err)
		return
	}
	if r.empty = ""; reason == reasonNoConversation {
		r.empty = id
	}
	if cut > 0 {
		r.broker.publish(events.Event{Type: events.SessionTrimmed, Reason: reason, Bytes: cut, ClaudeSessionID: id})
	}
	r.uploaded, r.activity = id, time.Now()
	reply(w, http.StatusOK, map[string]string{"claude_session_id": id})
}

// openTranscript opens the transcript of the conversation id and says how much of it is whole
// lines: claude may be writing the last one.
func (r *Runtime) openTranscript(id string) (*os.File, int64, error) {
	path := ""
	if id != "" {
		path = transcript.Locate(r.cfg.ConfigDir, id, projectDir)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	size, err := wholeLines(f)
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, size, nil
}

func (r *Runtime) getTranscript(w http.ResponseWriter, _ *http.Request) {
	id := r.status().ClaudeSessionID
	f, size, err := r.openTranscript(id)
	if err != nil {
		fail(w, http.StatusNotFound, "no_transcript")
		return
	}
	defer func() { _ = f.Close() }()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set(sessionHeader, id)
	_, _ = io.CopyN(w, f, size)
}

// getEvents streams the events after Last-Event-ID. A client that falls behind the ring or does
// not read is disconnected.
func (r *Runtime) getEvents(w http.ResponseWriter, req *http.Request) {
	last, _ := strconv.ParseUint(req.Header.Get("Last-Event-ID"), 10, 64)
	out := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	beat := false
	for first := true; ; first = false {
		items, gap, changed, done := r.broker.after(last)
		if gap && !first {
			return
		}
		_ = out.SetWriteDeadline(time.Now().Add(writeTimeout))
		var err error
		if gap {
			last = 0
			if len(items) > 0 {
				last = items[0].id - 1
			}
			_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: {\"type\":%q,\"seq\":%d,\"time\":%q}\n\n",
				last, events.Gap, events.Gap, last, time.Now().UTC().Format(timeFormat))
		}
		if beat && err == nil {
			_, err = io.WriteString(w, ": heartbeat\n\n")
		}
		for _, it := range items {
			if err != nil {
				break
			}
			_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", it.id, it.kind, it.data)
			last = it.id
		}
		if err != nil || out.Flush() != nil || done {
			return
		}
		beat = false
		select {
		case <-changed:
		case <-ticker.C:
			beat = true
		case <-req.Context().Done():
			return
		}
	}
}
