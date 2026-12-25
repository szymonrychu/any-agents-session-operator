// Package worker is what the controller does beside its reconcilers: it starts Sessions from the
// queue, delivers messages, collects what running pods report, ends idle runs and deletes what
// ended Sessions leave.
package worker

import (
	"context"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/schedule"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// Queue is the part of the queue the controller drives; *queue.Postgres is one.
type Queue interface {
	queue.Queue
	Active(ctx context.Context) ([]queue.Item, error)
	Bind(ctx context.Context, s queue.SessionRef, run int32) (bool, error)
	ReleaseRun(ctx context.Context, s queue.SessionRef, run int32) error
	Cancel(ctx context.Context, s queue.SessionRef) error
	PendingSessions(ctx context.Context) ([]queue.SessionRef, error)
	Reject(ctx context.Context, messageID uuid.UUID, reason string) error
	Requeue(ctx context.Context, messageID uuid.UUID, attempt int) error
	Redeliver(ctx context.Context, messageID uuid.UUID, attempt int) error
	Purge(ctx context.Context, keep time.Duration) error
	Drop(ctx context.Context, itemID uuid.UUID, reason string) error
	Warm(ctx context.Context, pools []queue.WarmPool) ([]queue.Item, error)
	Unused(ctx context.Context, s queue.SessionRef, uid, reason string) (bool, error)
	Sending(ctx context.Context, messageID uuid.UUID, run int32) error
	Unconfirmed(ctx context.Context, messageID uuid.UUID) error
	RecordRun(ctx context.Context, r queue.Run, hours int32) error
	KeptRuns(ctx context.Context, uid string) ([]int, error)
	DueRuns(ctx context.Context) ([]queue.Run, error)
	EraseRuns(ctx context.Context, uid string) error
}

// Options of the controller.
type Options struct {
	Queue   Queue
	Archive Archive
	Wrapper *wrapperclient.Client

	OperatorNamespace string
	OperatorLabels    map[string]string
	ProxyImage        string
	GVisorImage       string
	SessionPullSecret string
	Gateway           render.Gateway
	// Chat is the chat port of the API; empty: the chat is off.
	Chat render.Gateway

	// Namespaces the manager is limited to; empty means all.
	Namespaces   []string
	StartTimeout time.Duration
	Workers      int
	// SessionWorkers is how many Sessions are reconciled at once.
	SessionWorkers int
	// A run that ends before claude is ready is tried again after Backoff, doubled each time
	// up to BackoffMax, until StartRetries runs failed.
	Backoff      time.Duration
	BackoffMax   time.Duration
	StartRetries int32
	// SaveInterval is how often the transcript of a running turn is saved.
	SaveInterval time.Duration
	// SubagentTimeout bounds saving the subagent files of an ended run, whose pod waits
	// meanwhile.
	SubagentTimeout time.Duration
	// ContinueBackoff is the pause before a cut run is continued the first time.
	ContinueBackoff time.Duration
	// DefaultHistoryHours is how long a finished run of a Session without a pool stays
	// readable, 0 keeps none.
	DefaultHistoryHours int32
	// HistorySweep is how often runs whose time is over are erased.
	HistorySweep   time.Duration
	DedupRetention time.Duration
	// Registry gets the business metrics; without one they are not served.
	Registry prometheus.Registerer
	// ContextGauges serves the context of each running session and subagent: a series each.
	ContextGauges bool
	// Poll is how often the queue is looked at without a notification.
	Poll time.Duration
}

func (o Options) watches(namespace string) bool {
	return len(o.Namespaces) == 0 || slices.Contains(o.Namespaces, namespace)
}

// Setup registers the reconcilers and workers; they all run on the leader only.
func Setup(mgr ctrl.Manager, o Options) error {
	if o.Poll <= 0 {
		o.Poll = 2 * time.Second
	}
	if o.Backoff <= 0 {
		o.Backoff = 30 * time.Second
	}
	if o.BackoffMax <= 0 {
		o.BackoffMax = 30 * time.Minute
	}
	if o.StartRetries <= 0 {
		o.StartRetries = 8
	}
	if o.SaveInterval <= 0 {
		o.SaveInterval = 30 * time.Second
	}
	if o.ContinueBackoff <= 0 {
		o.ContinueBackoff = 30 * time.Second
	}
	if o.SubagentTimeout <= 0 {
		// Less than a pod of the default grace period still waits after its stop hooks.
		o.SubagentTimeout = 15 * time.Second
	}
	if o.HistorySweep <= 0 {
		o.HistorySweep = time.Hour
	}
	if o.SessionWorkers <= 0 {
		o.SessionWorkers = 4
	}
	wake := make(chan event.GenericEvent, 1024)
	d := &dispatcher{Options: o, client: mgr.GetClient(), reader: mgr.GetAPIReader(), wake: wake,
		kick: make(chan struct{}, 1), delivering: map[queue.SessionRef]bool{}}
	f := newFollower(o, mgr.GetClient(), mgr.GetAPIReader(), d.poke)
	d.save = f.Save
	sessions := &controller.SessionReconciler{
		Client:            mgr.GetClient(),
		Reader:            mgr.GetAPIReader(),
		Dispatcher:        slots{o.Queue, o.Archive, mgr.GetClient(), mgr.GetAPIReader(), o.DefaultHistoryHours},
		Transcripts:       transcripts{o.Archive},
		Wrapper:           o.Wrapper,
		Follower:          f,
		OperatorNamespace: o.OperatorNamespace,
		OperatorLabels:    o.OperatorLabels,
		ProxyImage:        o.ProxyImage,
		GVisorImage:       o.GVisorImage,
		SessionPullSecret: o.SessionPullSecret,
		Gateway:           o.Gateway,
		Chat:              o.Chat,
		StartTimeout:      o.StartTimeout,
		StartRetries:      o.StartRetries,
		Workers:           o.SessionWorkers,
		Finalizers:        []string{cleanupFinalizer},
		Wake:              wake,
	}
	var registered error
	if o.Registry != nil {
		registered = o.Registry.Register(newCollector(o.Queue, mgr.GetClient(), mgr.Elected(), o.ContextGauges))
	}
	return errors.Join(
		registered,
		sessions.SetupWithManager(mgr),
		controller.SetupConditions(mgr, o.OperatorLabels, o.Chat.Service != ""),
		(&controller.PoolTokens{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()}).SetupWithManager(mgr),
		setupCleanup(mgr, o),
		schedule.Setup(mgr, o.Queue),
		mgr.Add(manager.RunnableFunc(d.run)),
		mgr.Add(manager.RunnableFunc(f.run)),
	)
}

// Archive is what the operator needs of the archive beyond what the API reads.
type Archive interface {
	archive.Archive
	// LastSeq is the seq of the last archived event of a run and the bytes its events take.
	LastSeq(ctx context.Context, k archive.SessionKey, run int) (seq, size int64, err error)
	// PutSubagents replaces the subagent files of a run.
	PutSubagents(ctx context.Context, k archive.SessionKey, run int, r io.Reader) error
}

type transcripts struct{ archive archive.Archive }

func key(ref controller.SessionRef) archive.SessionKey {
	return archive.SessionKey{Namespace: ref.Namespace, Name: ref.Name, UID: string(ref.UID)}
}

func (t transcripts) Get(ctx context.Context, ref controller.SessionRef) (io.ReadCloser, string, error) {
	body, id, err := t.archive.Transcript(ctx, key(ref))
	if errors.Is(err, archive.ErrNotFound) {
		err = controller.ErrNoTranscript
	}
	return body, id, err
}
