package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// idleLook is the longest wait before the pod is asked again, idleSoon the shortest.
	idleLook = 30 * time.Second
	idleSoon = time.Second
)

// watchIdle ends the run of a pod whose claude was idle for the idleTimeout of its Agent, or
// asked for the end and finished its reply: it marks the Session ended, unless a message waits,
// and then asks the pod to close. A pod that refuses takes the mark back. asked ends a wait.
func (f *follower) watchIdle(ctx context.Context, ref controller.SessionRef, to wrapperclient.Target, asked <-chan struct{}) {
	s := queueRef(ref)
	// What an Agent has by default, for one that is gone before it was read.
	timeout := time.Hour
	// An operator that stopped after the mark is made good here.
	by, _, ended, err := slots{queue: f.Queue}.Ended(ctx, ref)
	marked := err == nil && ended && (by == queue.ReasonIdle || by == queue.ReasonSelfClosed)
	var wait time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-asked:
		case <-time.After(wait):
		}
		wait = idleSoon
		if !marked {
			timeout = f.idleTimeout(ctx, ref, timeout)
			state, err := f.Wrapper.State(ctx, to)
			if err != nil {
				continue
			}
			reason, message := queue.ReasonIdle, ""
			switch left := timeout - time.Duration(state.IdleMS)*time.Millisecond; {
			case state.SelfClose != nil:
				if state.IdleMS == 0 {
					continue // the reply goes on
				}
				reason, message = queue.ReasonSelfClosed, state.SelfClose.Explanation
			case timeout <= 0:
				wait = idleLook
				continue
			case left > 0:
				wait = min(max(left, idleSoon), idleLook)
				continue
			}
			if marked, err = f.Queue.EndIdle(ctx, s, string(ref.UID), reason, message); err != nil {
				slog.Warn("ending a session failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
			}
			if !marked {
				continue // a message waits
			}
		}
		err := f.Wrapper.Close(ctx, to)
		var refused *wrapperclient.Error
		switch {
		case err == nil:
			return // the events tell the rest
		case errors.As(err, &refused) && refused.Status == http.StatusConflict:
			// Also when the run is given up meanwhile: a mark that stays ends the Session.
			revive, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
			err := f.Queue.Revive(revive, s, string(ref.UID))
			cancel()
			if err != nil {
				slog.Warn("taking back the agreed end failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
				continue
			}
			marked = false
		}
	}
}

// idleTimeout is that of the Agent now, last while the Agent cannot be read. 0 never ends an
// idle run.
func (f *follower) idleTimeout(ctx context.Context, ref controller.SessionRef, last time.Duration) time.Duration {
	var s v1alpha1.Session
	if err := f.client.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &s); err != nil {
		return last
	}
	var agent v1alpha1.Agent
	if err := f.client.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: string(s.Spec.AgentRef)}, &agent); err != nil {
		return last
	}
	return agent.Spec.IdleTimeout.Duration
}
