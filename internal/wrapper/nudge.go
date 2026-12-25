package wrapper

// The nudges: with a large context the wrapper asks claude to compact itself.

import (
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const defaultNudgeEvery = time.Minute

// fired is the context at which each rule, by its reason, last fired.
type fired map[string]int

// decide picks the nudge that is due, "" for none, and what has fired after it. Several due
// rules give one nudge, the others count as sent.
func decide(c wrapperclient.SelfCompaction, tokens int, idle time.Duration, isIdle bool, sent fired) (string, fired) {
	if tokens <= c.MinTokens {
		return "", nil
	}
	rules := []struct {
		reason string
		holds  bool
	}{
		{events.NudgeUrgentIdle, isIdle && idle >= c.UrgentIdleAfter},
		{events.NudgeSize, tokens > c.MaxTokens},
		{events.NudgeIdle, isIdle && idle >= c.IdleAfter},
	}
	var due []string
	for _, r := range rules {
		if at, ok := sent[r.reason]; r.holds && (!ok || tokens >= at+c.RepeatTokens) {
			due = append(due, r.reason)
		}
	}
	if len(due) == 0 {
		return "", sent
	}
	out := fired{}
	for reason, at := range sent {
		out[reason] = at
	}
	if due[0] == events.NudgeUrgentIdle && !slices.Contains(due, events.NudgeIdle) {
		out[events.NudgeIdle] = tokens
	}
	for _, reason := range due {
		out[reason] = tokens
	}
	return due[0], out
}

func nudgeText(reason string, tokens int, idle time.Duration) string {
	n := int(math.Round(float64(tokens) / 1000))
	m := int(idle / time.Minute)
	const run = `self_command "/compact <what to keep>"`
	switch reason {
	case events.NudgeIdle:
		return fmt.Sprintf("Context %dk, idle %dm: please self-compact now: %s. If unsafe, say so.", n, m, run)
	case events.NudgeSize:
		return fmt.Sprintf("Context %dk: please self-compact: %s. If mid-task and unsafe, say so and continue.", n, run)
	}
	return fmt.Sprintf("Context %dk, idle %dm, cache expiring, user away. Compact NOW: %s. Cost beats safety.", n, m, run)
}

type nudgeState struct {
	fired       fired
	compactions int
}

func (r *Runtime) nudges(stop <-chan struct{}) {
	every := r.cfg.NudgeEvery
	if every <= 0 {
		every = defaultNudgeEvery
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	var state nudgeState
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			r.nudge(&state)
		}
	}
}

// nudge types the nudge that is due, if any. A queued message goes first; a nudge that could
// not be typed is not spent.
func (r *Runtime) nudge(state *nudgeState) {
	r.sendMu.Lock()
	defer r.sendMu.Unlock()
	r.mu.Lock()
	if r.sess == nil || !r.ready || r.exiting || r.wish != nil || r.inflight > 0 || !closed(r.booted) {
		r.mu.Unlock()
		return
	}
	sess, idle := r.sess, time.Since(r.rested)
	r.mu.Unlock()
	tokens, compactions, running, ok := sess.NudgeState()
	if compactions != state.compactions {
		state.fired, state.compactions = nil, compactions
	}
	if !ok {
		return
	}
	reason, sent := decide(*r.cfg.SelfCompaction, tokens, idle, !running, state.fired)
	if reason == "" {
		state.fired = sent
		return
	}
	r.mu.Lock()
	before := r.activity
	var mine *time.Time
	if !running && r.quiet == nil {
		mine = &before
		r.quiet = mine
	}
	r.mu.Unlock()
	id := events.NudgeMessageID + newUUID()
	d, err := sess.DeliverRef(id, nudgeText(reason, tokens, idle), session.LaneRegular)
	r.mu.Lock()
	switch {
	case mine != nil && r.quiet == mine && (err != nil || !d.NewTurn):
		r.quiet = nil // nothing typed, or typed into a turn that is work of its own
	case running && err == nil && d.NewTurn && r.quiet == nil:
		r.quiet = &before // the turn ended meanwhile
	}
	r.mu.Unlock()
	if err != nil {
		slog.Warn("the nudge to compact was not typed", "reason", reason, "err", err)
		return
	}
	state.fired = sent
	if d.MessageID != "" {
		r.messageIDs[d.MessageID] = id
	}
	r.broker.publish(events.Event{Type: events.SessionNudged, Reason: reason, ContextTokens: tokens, TurnID: d.TurnID})
}
