package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// clientTimeout drops a client that does not read.
	clientTimeout = 10 * time.Second
	// catchUpMax bounds follow=false against a pod that never falls silent.
	catchUpMax = 10 * time.Second
	// drainEvery polls between two looks at the archive that nothing else asked for.
	drainEvery = 10
)

var (
	errCaughtUp = errors.New("caught up")
	eventName   = regexp.MustCompile(`^[a-z_.]{1,40}$`)
)

// gapError: the pod dropped events up to seq that the client has not seen.
type gapError struct{ seq int64 }

func (e gapError) Error() string { return "events missing up to " + strconv.FormatInt(e.seq, 10) }

// writer serializes the events and heartbeats of one response.
type writer struct {
	mu     sync.Mutex
	w      io.Writer
	out    *http.ResponseController
	cancel context.CancelFunc
	wait   time.Duration
}

func (w *writer) write(text string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.out.SetWriteDeadline(time.Now().Add(w.wait))
	if err == nil {
		_, err = io.WriteString(w.w, text)
	}
	if err == nil {
		err = w.out.Flush()
	}
	if err != nil {
		w.cancel()
	}
	return err
}

type stream struct {
	s      *Server
	out    *writer
	name   types.NamespacedName
	key    archive.SessionKey
	follow bool
	// mainOnly leaves the events of subagents out.
	mainOnly bool
	// cursor is the last event sent or skipped.
	cursor archive.Cursor
	// missing is the last event a pod dropped that the client still waits for.
	missing archive.Cursor
	// violated is a run whose pod broke the protocol: it is not asked again.
	violated int
	// takeGap accepts the next gap of the pod instead of waiting for the archive.
	takeGap bool
}

func parseCursor(r *http.Request) (archive.Cursor, error) {
	text := r.Header.Get("Last-Event-ID")
	if text == "" {
		text = r.URL.Query().Get("after")
	}
	var c archive.Cursor
	if text == "" {
		return c, nil
	}
	run, seq, ok := strings.Cut(text, ".")
	var err, err2 error
	c.Run, err = strconv.Atoi(run)
	c.Seq, err2 = strconv.ParseInt(seq, 10, 64)
	if !ok || err != nil || err2 != nil || c.Run < 0 || c.Seq < 0 {
		return c, errBadRequest
	}
	return c, nil
}

// openStream takes a slot for an event stream and returns what frees it. A zero pool is the
// admin's, who counts for the total only.
func (s *Server) openStream(pool queue.PoolRef) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	admin := pool == queue.PoolRef{}
	if s.streams >= maxStreams || !admin && s.poolStreams[pool] >= maxPoolStreams {
		return nil, apiError{http.StatusServiceUnavailable, "too_many_streams"}
	}
	if s.poolStreams == nil {
		s.poolStreams = map[queue.PoolRef]int{}
	}
	s.streams++
	if !admin {
		s.poolStreams[pool]++
	}
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.streams--
		if !admin {
			s.poolStreams[pool]--
		}
	}, nil
}

// getEvents streams the history from the archive, then live from the pod of each run.
func (s *Server) getEvents(w http.ResponseWriter, r *http.Request, c Caller) error {
	q := r.URL.Query()
	namespace, name := q.Get("namespace"), q.Get("session")
	// A cache would read a "/" in a name as the namespace.
	if len(validation.IsDNS1123Subdomain(namespace)) > 0 || len(validation.IsDNS1123Subdomain(name)) > 0 ||
		q.Has("agent") && q.Get("agent") != "main" {
		return errBadRequest
	}
	cursor, err := parseCursor(r)
	if err != nil {
		return err
	}
	sess, err := s.sessionOf(r.Context(), c, namespace, name)
	if err != nil {
		return err
	}
	var pool queue.PoolRef
	if !s.admin(c) {
		pool = queue.PoolRef{Namespace: sess.Namespace, Name: string(sess.Spec.PoolRef)}
	}
	free, err := s.openStream(pool)
	if err != nil {
		return err
	}
	defer free()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	out := &writer{w: w, out: rc, cancel: cancel, wait: or(s.WriteWait, clientTimeout)}
	if out.write(": stream\n\n") != nil {
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		tick := time.NewTicker(or(s.Heartbeat, 15*time.Second))
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				_ = out.write(": heartbeat\n\n")
			}
		}
	})
	// The end of the response is written after this returns, under a deadline of its own.
	defer func() { _ = rc.SetWriteDeadline(time.Now().Add(out.wait)) }()
	// The response must outlive the heartbeat goroutine.
	defer wg.Wait()
	defer cancel()
	st := &stream{
		s: s, out: out, cursor: cursor, key: key(sess), follow: q.Get("follow") != "false", mainOnly: q.Has("agent"),
		name: types.NamespacedName{Namespace: sess.Namespace, Name: sess.Name},
	}
	if err := st.run(ctx); err != nil && ctx.Err() == nil {
		// The client reconnects with its last id.
		slog.Warn("event stream ended", "namespace", st.name.Namespace, "session", st.name.Name, "err", err)
	}
	return nil
}

// current returns the Session of the stream, nil once it is deleted.
func (st *stream) current(ctx context.Context) (*v1alpha1.Session, error) {
	sess := &v1alpha1.Session{}
	err := st.s.Client.Get(ctx, st.name, sess)
	if apierrors.IsNotFound(err) || err == nil && (string(sess.UID) != st.key.UID || !sess.DeletionTimestamp.IsZero()) {
		return nil, nil
	}
	return sess, err
}

func live(sess *v1alpha1.Session) bool {
	p := sess.Status.Phase
	return (p == v1alpha1.PhaseStarting || p == v1alpha1.PhaseRunning) && sess.Status.PodIP != ""
}

// next is the run whose events come now; a later one waits for its end.
func (st *stream) next() int {
	switch {
	case st.cursor.Run == 0:
		return 1
	case st.cursor.Seq == archive.RunCompleteSeq:
		return st.cursor.Run + 1
	}
	return st.cursor.Run
}

func (st *stream) run(ctx context.Context) error {
	poll := or(st.s.Poll, time.Second)
	var (
		run              int32
		phase            v1alpha1.SessionPhase
		drain            = true
		gapSince, heldAt time.Time
	)
	for n := 1; ctx.Err() == nil; n++ {
		sess, err := st.current(ctx)
		switch {
		case err != nil:
			return err
		case sess == nil:
			return st.drain(ctx) // what was saved before the Session went
		}
		behind := int(sess.Status.Run) > st.next()
		if drain || behind || n%drainEvery == 0 || sess.Status.Run != run || sess.Status.Phase != phase {
			if err := st.drain(ctx); err != nil {
				return err
			}
		}
		// A gap is waited for on the pod that reported it.
		if sess.Status.Run != run || !live(sess) {
			gapSince, st.takeGap = time.Time{}, false
		}
		run, phase, drain = sess.Status.Run, sess.Status.Phase, false
		if next := st.next(); int(run) > next {
			// The Session is past a run whose end is not saved.
			switch {
			case !st.follow:
				return nil
			case heldAt.IsZero():
				heldAt = time.Now()
			case time.Since(heldAt) >= or(st.s.RunWait, 2*time.Minute):
				if err := st.gap(next, archive.RunCompleteSeq); err != nil {
					return err
				}
				heldAt, drain = time.Time{}, true
				continue
			}
		} else {
			heldAt = time.Time{}
		}
		if live(sess) && int(run) == st.next() && int(run) != st.violated {
			err := st.pod(ctx, int(run), target(sess))
			drain = true // the stream ended: what it missed may be archived by now
			if errors.Is(err, wrapperclient.ErrViolation) {
				slog.Warn("pod not asked again", "namespace", st.name.Namespace, "session", st.name.Name, "run", run, "err", err)
				st.violated = int(run)
			}
			var gap gapError
			if errors.As(err, &gap) {
				if gapSince.IsZero() {
					gapSince = time.Now()
				}
				st.missing = archive.Cursor{Run: int(run), Seq: gap.seq}
				// The archive fills the gap, or shows that it never will.
				if err := st.drain(ctx); err != nil {
					return err
				}
				if st.next() != int(run) || st.seen(int(run)) >= gap.seq {
					gapSince = time.Time{}
					continue
				}
				if !st.follow || time.Since(gapSince) >= or(st.s.GapWait, 30*time.Second) {
					st.takeGap = true
					continue
				}
			} else {
				gapSince = time.Time{}
			}
		}
		if !st.follow && gapSince.IsZero() {
			return st.drain(ctx)
		}
		select {
		case <-ctx.Done():
		case <-time.After(poll):
		}
	}
	return nil
}

// drain sends what the archive holds past the cursor, up to the end of an unfinished run.
func (st *stream) drain(ctx context.Context) error {
	for e, err := range st.s.Archive.Events(ctx, st.key, st.cursor) {
		if err != nil {
			return err
		}
		if e.Run > st.next() {
			return nil
		}
		switch {
		case e.Seq == archive.RunCompleteSeq:
			if st.missing.Run == e.Run && st.missing.Seq > st.seen(e.Run) {
				if err := st.gap(e.Run, st.missing.Seq); err != nil {
					return err
				}
			}
		case e.Seq > st.seen(e.Run)+1:
			if err := st.gap(e.Run, e.Seq-1); err != nil {
				return err
			}
		}
		if err := st.send(e.Run, e.Seq, e.Data); err != nil {
			return err
		}
	}
	return nil
}

// seen is the last event of the run the client has.
func (st *stream) seen(run int) int64 {
	if st.cursor.Run == run {
		return st.cursor.Seq
	}
	return 0
}

// pod follows the pod of a run until its stream ends or the Session leaves it.
func (st *stream) pod(ctx context.Context, run int, to wrapperclient.Target) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	// A pod that hangs never ends its stream.
	wg.Go(func() {
		tick := time.NewTicker(or(st.s.Poll, time.Second))
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				sess, err := st.current(ctx)
				if err == nil && (sess == nil || int(sess.Status.Run) != run || !live(sess) || sess.Status.PodIP != to.IP) {
					cancel()
				}
			}
		}
	})
	// Without follow the stream ends at what the pod holds now.
	until := int64(math.MaxInt64)
	if !st.follow {
		defer time.AfterFunc(catchUpMax, cancel).Stop()
		state, err := st.s.Wrapper.State(ctx, to)
		if err != nil {
			return err
		}
		if until = int64(state.LastSeq); until <= st.seen(run) {
			return nil
		}
	}
	err := st.s.Wrapper.Events(ctx, to, uint64(st.seen(run)), func(e wrapperclient.Event) error {
		seq := int64(e.ID)
		if e.Type == string(events.Gap) {
			var data struct {
				Seq int64 `json:"seq"`
			}
			if err := json.Unmarshal(e.Data, &data); err != nil || data.Seq <= st.seen(run) {
				return nil
			}
			if !st.takeGap {
				return gapError{data.Seq}
			}
			st.takeGap, seq = false, data.Seq
			if err := st.gap(run, seq); err != nil {
				return err
			}
		} else if seq > st.seen(run) && seq < archive.RunCompleteSeq {
			if err := st.send(run, seq, e.Data); err != nil {
				return err
			}
		}
		if seq >= until {
			return errCaughtUp
		}
		return nil
	})
	if errors.Is(err, errCaughtUp) {
		return nil
	}
	return err
}

// gap tells the client that the events up to seq are lost to it.
func (st *stream) gap(run int, seq int64) error {
	st.cursor = archive.Cursor{Run: run, Seq: seq}
	return st.out.write(fmt.Sprintf("id: %d.%d\nevent: %s\ndata: {\"type\":%q,\"id\":\"%d.%d\",\"run\":%d,\"seq\":%d}\n\n",
		run, seq, events.Gap, events.Gap, run, seq, run, seq))
}

// send writes one event under the id and run of the cursor, or only moves the cursor past one
// that is left out. The data comes from a pod, so nothing of it may break the framing.
func (st *stream) send(run int, seq int64, data json.RawMessage) error {
	st.cursor = archive.Cursor{Run: run, Seq: seq}
	var event map[string]json.RawMessage
	if json.Unmarshal(data, &event) != nil || event == nil {
		return nil
	}
	var agent, kind string
	_ = json.Unmarshal(event["agent_id"], &agent)
	if st.mainOnly && agent != "" {
		return nil
	}
	if _ = json.Unmarshal(event["type"], &kind); !eventName.MatchString(kind) {
		kind = "message"
	}
	event["id"] = json.RawMessage(fmt.Sprintf(`"%d.%d"`, run, seq))
	event["run"] = json.RawMessage(strconv.Itoa(run))
	var line bytes.Buffer
	enc := json.NewEncoder(&line)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(event); err != nil {
		return nil
	}
	// Encode ends the line.
	return st.out.write(fmt.Sprintf("id: %d.%d\nevent: %s\ndata: %s\n", run, seq, kind, line.Bytes()))
}
