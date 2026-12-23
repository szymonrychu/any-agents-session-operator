package wrapper

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// killGrace is how long claude has to end after SIGTERM, less with a short grace period.
	killGrace = 5 * time.Second
)

// budget are the moments by which the parts of the closing are over.
type budget struct{ message, hooks, log time.Time }

// budget splits the grace period, counted from from. Without a message the hooks start at once.
func (c Config) budget(from time.Time, message bool) budget {
	g := cmp.Or(c.StopGrace, defaultStopGrace)
	if !message {
		return budget{from, from.Add(g * 2 / 9), from.Add(g / 3)}
	}
	return budget{from.Add(g * 2 / 3), from.Add(g * 8 / 9), from.Add(g - min(2*time.Second, g/15))}
}

// handover types the stop message into the conversation, on the interrupt lane and without an
// Escape, which before the first output of a turn would take the task out of the conversation.
// It returns once claude has the message and is ready again, or why it gave up.
func (r *Runtime) handover(ctx context.Context, sess *session.Session) (string, error) {
	id := events.StopMessageID + newUUID() // new every time: a resumed conversation knows the old ones
	m := &message{done: make(chan struct{}), settled: make(chan struct{}), state: wrapperclient.MessageUnknown}
	r.mu.Lock()
	r.messages[id] = m
	r.mu.Unlock()
	// Apart from the wait: a terminal that nobody reads blocks the typing.
	typed := make(chan error, 1)
	go func() { typed <- r.typeStopMessage(ctx, sess, id, m) }()
	tick := time.NewTicker(deliverRetry)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return id, ctx.Err()
		case <-sess.Done():
			return id, session.ErrDead
		case err := <-typed:
			if err != nil {
				return id, err
			}
		case <-tick.C:
		}
		if sess.DialogOpen() {
			return id, session.ErrDialogOpen
		}
		if r.message(id).State == wrapperclient.MessageConfirmed && sess.State() == session.StateReady {
			return id, nil
		}
	}
}

func (r *Runtime) typeStopMessage(ctx context.Context, sess *session.Session, id string, m *message) error {
	defer close(m.done)
	for {
		d, err := r.deliver(sess, id, r.cfg.StopMessage, session.LaneInterrupt)
		if (errors.Is(err, session.ErrBusy) || errors.Is(err, session.ErrNotReady)) && ctx.Err() == nil {
			continue
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if m.turnID, m.err = d.TurnID, err; err == nil && m.state == wrapperclient.MessageUnknown {
			m.state = wrapperclient.MessageTyped
		}
		return err
	}
}

// stopClaude ends the running turn and claude with its background work, waiting at most limit.
func stopClaude(sess *session.Session, booted <-chan struct{}, limit time.Duration) {
	done := make(chan struct{})
	go func() {
		sess.Stop()
		<-booted
		<-sess.Drained()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
		slog.Warn("claude has not ended yet, going on")
	}
}

// postSaved lets the process end: the caller has every event up to seq.
func (r *Runtime) postSaved(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Seq uint64 `json:"seq"`
	}
	if !decode(w, req, &body) {
		return
	}
	if end := r.broker.endSeq(); end == 0 || body.Seq < end {
		fail(w, http.StatusConflict, "not_ended")
		return
	}
	r.savedOnce.Do(func() { close(r.saved) })
	reply(w, http.StatusOK, map[string]string{})
}
