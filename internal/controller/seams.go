// Package controller reconciles the any-agents.io kinds.
package controller

import (
	"context"
	"errors"
	"io"

	"k8s.io/apimachinery/pkg/types"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// SessionRef names one run of a Session.
type SessionRef struct {
	Namespace string
	Name      string
	UID       types.UID
	Run       int32
}

// Dispatcher owns the slots.
type Dispatcher interface {
	// Enqueue queues a Session that has not run yet. It may be repeated.
	Enqueue(ctx context.Context, s *v1alpha1.Session) error
	// Ended tells whether the Session takes nothing more, why, and what the agent said of it.
	Ended(ctx context.Context, ref SessionRef) (reason, message string, ended bool, err error)
	// End marks the Session ended for good. It may be repeated; the first reason stays.
	End(ctx context.Context, ref SessionRef, reason string) error
	// Assigned reports whether run ref.Run may start. It is asked for the run after the last
	// one, also for a Failed session that is to be continued.
	Assigned(ctx context.Context, ref SessionRef) (bool, error)
	// Released frees the slot of run ref.Run. It may be repeated and must then do nothing.
	Released(ctx context.Context, ref SessionRef) error
	// Continue prepares run ref.Run as the continuation of one that was cut: it tells claude so,
	// ahead of the waiting messages, and records a run.continued event. quiet is for a run cut
	// while claude was idle: then nothing is typed. It may be repeated.
	Continue(ctx context.Context, s *v1alpha1.Session, ref SessionRef, restarts int32, reason string, quiet bool) error
	// Cancel drops all a stopped or deleted Session waits for.
	Cancel(ctx context.Context, ref SessionRef) error
	// Event reports that no event took the Session yet. Of one that did, it puts prompt, labels
	// and priority into s.Spec if the prompt is not there.
	Event(ctx context.Context, s *v1alpha1.Session) (empty bool, err error)
	// Unused ends the Session unless an event took it, and reports whether it is over unused. It
	// may be repeated; the first reason stays.
	Unused(ctx context.Context, ref SessionRef, reason string) (bool, error)
}

// RunReport is the end of a run as its events tell it.
type RunReport struct {
	// Seen tells that the pod said anything, Completed that a turn ended well, Open that the
	// last one did not end.
	Seen, Completed, Open bool
	// Code is the exit code of the wrapper, -1 when it was not said.
	Code int
}

// Follower collects what a running pod reports.
type Follower interface {
	// Follow starts collecting from the pod of a run; repeated calls do nothing.
	Follow(ref SessionRef, podIP string)
	// Drain reports whether everything of the run is saved; its pod has ended or is ending.
	Drain(ref SessionRef) bool
	// Complete marks the event log of a run as whole, after its last save. It may be repeated.
	Complete(ctx context.Context, ref SessionRef) error
	// Report is what the events of a run say.
	Report(ctx context.Context, ref SessionRef) (RunReport, error)
	// Ended counts the end of a run for the metrics, once. It may be repeated.
	Ended(ctx context.Context, ref SessionRef, reason string) error
	// Record puts a run that ended into the history, once. It may be repeated.
	Record(ctx context.Context, s *v1alpha1.Session, reason string) error
	// Recover settles what went to a run that ended: what the saved transcript holds counts as
	// delivered. Of a run that died the rest is made pending again, and lost says there was one.
	Recover(ctx context.Context, ref SessionRef, died bool) (lost bool, err error)
}

// ErrNoTranscript means nothing was saved for a Session.
var ErrNoTranscript = errors.New("no saved transcript")

// Transcripts holds the history of Sessions.
type Transcripts interface {
	// Get returns the latest transcript and its Claude session id, or ErrNoTranscript.
	Get(ctx context.Context, ref SessionRef) (io.ReadCloser, string, error)
}

// Wrapper is the API of the session pods; *wrapperclient.Client implements it.
type Wrapper interface {
	Ready(ctx context.Context, to wrapperclient.Target) error
	PutTranscript(ctx context.Context, to wrapperclient.Target, claudeSessionID string, transcript io.Reader) error
	Start(ctx context.Context, to wrapperclient.Target, resume string) (string, error)
	State(ctx context.Context, to wrapperclient.Target) (wrapperclient.State, error)
}

var _ Wrapper = (*wrapperclient.Client)(nil)
