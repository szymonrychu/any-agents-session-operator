package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// +kubebuilder:rbac:groups=any-agents.io,resources=sessions,verbs=create;delete
// +kubebuilder:rbac:groups=any-agents.io,resources=sessions/status,verbs=patch

const (
	purgeEvery = time.Minute
	// The wrapper waits up to 30s for claude to confirm a text.
	messageTimeout = 45 * time.Second
)

const (
	promptID = "aaso:prompt"
	noteID   = "aaso:continued:"
	// note tells claude of a continued run what it cannot know.
	note = "The previous run was interrupted: %s. The outcome of a command that was running then is unknown, " +
		"so check it before you repeat it. Go on with the task."
)

// slots is the queue as the Session reconciler sees it.
type slots struct {
	queue   Queue
	archive archive.Archive
	client  client.Client
	reader  client.Reader
	// hours is the history of a Session without a pool.
	hours int32
}

func queueRef(ref controller.SessionRef) queue.SessionRef {
	return queue.SessionRef{Namespace: ref.Namespace, Name: ref.Name}
}

func poolOf(s *v1alpha1.Session) queue.PoolRef {
	if s.Spec.PoolRef == "" {
		return queue.PoolRef{}
	}
	return queue.PoolRef{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}
}

func (d slots) Enqueue(ctx context.Context, s *v1alpha1.Session) error {
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	hours, err := historyHours(ctx, d.reader, d.hours, s)
	if err != nil {
		return err
	}
	// For an event of a pool the row is there already and keeps its own trigger; this one is of
	// a Session made with kubectl.
	item, err := d.queue.EnqueueSession(ctx, ref, string(s.UID), poolOf(s), int(s.Spec.Priority),
		queue.Trigger{Kind: "resource", At: s.CreationTimestamp.Time}, queue.Log{Hours: hours})
	// A warm one gets its prompt from the event that takes it, under the same id as this one.
	if err != nil || s.Spec.Prompt == "" || item.Kind == queue.KindWarm {
		return err
	}
	// The starting prompt is the first message.
	return d.queue.AddFirst(ctx, ref, promptID, s.Spec.Prompt)
}

func (d slots) Ended(ctx context.Context, ref controller.SessionRef) (string, string, bool, error) {
	row, err := d.queue.Session(ctx, queueRef(ref))
	switch {
	case errors.Is(err, queue.ErrNotFound):
		return "", "", false, nil
	// The row of an object of the same name that is gone.
	case err != nil || row.UID != "" && row.UID != string(ref.UID):
		return "", "", false, err
	}
	return row.Reason, row.Message, row.Ended, nil
}

func (d slots) End(ctx context.Context, ref controller.SessionRef, reason string) error {
	return d.queue.End(ctx, queueRef(ref), string(ref.UID), reason)
}

func (d slots) Assigned(ctx context.Context, ref controller.SessionRef) (bool, error) {
	return d.queue.Bind(ctx, queueRef(ref), ref.Run)
}

func (d slots) Released(ctx context.Context, ref controller.SessionRef) error {
	return d.queue.ReleaseRun(ctx, queueRef(ref), ref.Run)
}

func (d slots) Continue(ctx context.Context, s *v1alpha1.Session, ref controller.SessionRef, restarts int32, reason string, quiet bool) error {
	messages, err := d.queue.Messages(ctx, queueRef(ref))
	if err != nil {
		return err
	}
	// A prompt that never arrived speaks for itself, and one note waiting is enough.
	said := slices.ContainsFunc(messages, func(m queue.Message) bool {
		return m.State == queue.MessagePending && (m.DedupID == promptID || strings.HasPrefix(m.DedupID, noteID))
	})
	if !said && !quiet {
		if err := d.queue.AddFirst(ctx, queueRef(ref), noteID+strconv.Itoa(int(ref.Run)), fmt.Sprintf(note, reason)); err != nil {
			return err
		}
	}
	limit, _, err := controller.CrashLimit(ctx, d.client, s)
	if err != nil {
		return err
	}
	data, err := json.Marshal(map[string]any{
		"type": events.RunContinued, "run": ref.Run, "restarts": restarts, "limit": limit, "reason": reason,
		"time": time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	return d.archive.AppendEvents(ctx, key(ref), int(ref.Run), []archive.Event{{Seq: archive.OperatorSeq, Data: data}})
}

func (d slots) Cancel(ctx context.Context, ref controller.SessionRef) error {
	return d.queue.Cancel(ctx, queueRef(ref))
}

func (d slots) Event(ctx context.Context, s *v1alpha1.Session) (bool, error) {
	item, err := d.queue.Assigned(ctx, queue.SessionRef{Namespace: s.Namespace, Name: s.Name})
	if err != nil || item == nil || item.Kind == queue.KindWarm {
		return err == nil, err
	}
	if s.Spec.Prompt != "" || item.Prompt == "" {
		return false, nil
	}
	var pool v1alpha1.SessionPool
	err = d.client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.PoolRef)}, &pool)
	if client.IgnoreNotFound(err) != nil {
		return false, err
	}
	s.Spec.Prompt, s.Spec.Priority = item.Prompt, int32(item.Priority)
	s.Spec.Labels = poolLabels(item.Labels, pool.Labels)
	return false, nil
}

func (d slots) Unused(ctx context.Context, ref controller.SessionRef, reason string) (bool, error) {
	return d.queue.Unused(ctx, queueRef(ref), string(ref.UID), reason)
}

// dispatcher makes the cluster follow the queue.
type dispatcher struct {
	Options
	client client.Client
	reader client.Reader
	wake   chan<- event.GenericEvent
	kick   chan struct{}
	// save asks for the transcript of a run.
	save func(types.UID, int32)

	purged     time.Time
	mu         sync.Mutex
	delivering map[queue.SessionRef]bool
	wg         sync.WaitGroup
}

// poke asks for a pass now.
func (d *dispatcher) poke() {
	select {
	case d.kick <- struct{}{}:
	default:
	}
}

func (d *dispatcher) run(ctx context.Context) error {
	notified := d.Queue.Wait(ctx)
	tick := time.NewTicker(d.Poll)
	defer tick.Stop()
	defer d.wg.Wait()
	for {
		if err := d.pass(ctx); err != nil && ctx.Err() == nil {
			slog.Error("dispatch failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-notified:
		case <-d.kick:
		case <-tick.C:
		}
	}
}

func (d *dispatcher) pass(ctx context.Context) error {
	var pools v1alpha1.SessionPoolList
	if err := d.client.List(ctx, &pools); err != nil {
		return err
	}
	limits, conditions, err := d.limits(ctx, pools.Items)
	if err != nil {
		return err
	}
	for {
		item, err := d.Queue.Claim(ctx, limits)
		if err != nil {
			return err
		}
		if item == nil {
			break
		}
	}
	// After the claims: what waits has the slots first.
	ending, err := d.Queue.Warm(ctx, warmPools(pools.Items, limits))
	if err != nil {
		return err
	}
	var errs []error
	ended := map[uuid.UUID]bool{}
	for _, item := range ending {
		ended[item.ID] = true
		errs = append(errs, d.retire(ctx, item))
	}
	items, err := d.Queue.Active(ctx)
	if err != nil {
		return err
	}
	position := map[queue.SessionRef]int{}
	for _, item := range items {
		if item.State == queue.StateClaimed {
			// One that has to go is not made again.
			if !ended[item.ID] {
				errs = append(errs, d.claimed(ctx, item))
			}
		} else if item.Session.Name != "" {
			position[item.Session] = item.Position
		}
	}
	errs = append(errs, d.deliver(ctx), d.statuses(ctx, position, pools.Items, conditions))
	if time.Since(d.purged) > purgeEvery {
		d.purged = time.Now()
		errs = append(errs, d.Queue.Purge(ctx, d.DedupRetention))
	}
	return errors.Join(errs...)
}

// warmPools is what each pool wants of empty Sessions.
func warmPools(pools []v1alpha1.SessionPool, limits queue.Limits) []queue.WarmPool {
	out := make([]queue.WarmPool, len(pools))
	for i, p := range pools {
		ref := queue.PoolRef{Namespace: p.Namespace, Name: p.Name}
		out[i] = queue.WarmPool{Pool: ref, Generation: p.Generation, Want: int(p.Spec.WarmSessions),
			Slots: limits.Pools[ref], Held: limits.Held[ref]}
	}
	return out
}

// retire deletes the Session of an empty one that has to go. Its reconciler ends the pod and
// frees the slot; without an object the item is dropped here.
func (d *dispatcher) retire(ctx context.Context, item queue.Item) error {
	ref := item.Session
	if !d.watches(ref.Namespace) {
		return d.drop(ctx, item, "namespace_not_watched")
	}
	err := d.client.Delete(ctx, &v1alpha1.Session{ObjectMeta: metav1.ObjectMeta{Namespace: ref.Namespace, Name: ref.Name}})
	if !apierrors.IsNotFound(err) {
		return err
	}
	alive, err := controller.PodsAlive(ctx, d.reader, ref.Namespace, client.MatchingLabels{render.LabelSession: ref.Name})
	if err != nil || alive {
		return err
	}
	return d.Queue.Drop(ctx, item.ID, "replaced")
}

// limits are the sizes of the pools whose items may be claimed: a pool that is refused or not
// seen holds its own items back, nobody else's, and one at its usage limit its new ones. Events
// of a pool that is gone are removed. The conditions are those of the usage limits.
func (d *dispatcher) limits(ctx context.Context, pools []v1alpha1.SessionPool) (queue.Limits,
	map[queue.PoolRef]*metav1.Condition, error) {
	out := queue.Limits{Pools: map[queue.PoolRef]int{}, Held: map[queue.PoolRef]bool{}}
	conditions := map[queue.PoolRef]*metav1.Condition{}
	usage := sync.OnceValues(func() (metrics.Usage, error) { return d.Queue.Usage(ctx) })
	size := func(p *v1alpha1.SessionPool) error {
		n := int(p.Spec.MaxSessions)
		if refusedPool(p) != "" {
			n = 0
		}
		ref := queue.PoolRef{Namespace: p.Namespace, Name: p.Name}
		out.Pools[ref] = n
		var err error
		conditions[ref], out.Held[ref], err = d.limit(ctx, p, usage)
		return err
	}
	for i := range pools {
		if err := size(&pools[i]); err != nil {
			return out, nil, err
		}
	}
	items, err := d.Queue.Active(ctx)
	if err != nil {
		return out, nil, err
	}
	gone := map[queue.PoolRef]bool{}
	for _, item := range items {
		ref := item.Pool
		if _, known := out.Pools[ref]; known || item.State != queue.StateQueued || ref.Name == "" {
			continue
		}
		if !d.watches(ref.Namespace) {
			out.Pools[ref] = math.MaxInt32 // claimed to be dropped
			continue
		}
		if !gone[ref] {
			var p v1alpha1.SessionPool
			err := d.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &p)
			switch {
			case apierrors.IsNotFound(err):
				gone[ref] = true
			case err != nil:
				return out, nil, err
			default:
				if err := size(&p); err != nil {
					return out, nil, err
				}
				continue
			}
		}
		if item.Session.Name != "" {
			out.Pools[ref] = math.MaxInt32 // its Session outlives the pool
			continue
		}
		if err := d.drop(ctx, item, "pool_deleted"); err != nil {
			return out, nil, err
		}
	}
	return out, conditions, nil
}

// refusedPool is why the current spec of a pool cannot be used.
func refusedPool(p *v1alpha1.SessionPool) string {
	c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionAccepted)
	if c != nil && c.Status == metav1.ConditionFalse && c.ObservedGeneration == p.Generation {
		return c.Message
	}
	return ""
}

func (d *dispatcher) drop(ctx context.Context, item queue.Item, reason string) error {
	slog.Warn("removing an item", "namespace", item.Session.Namespace, "session", item.Session.Name,
		"pool", item.Pool.Name, "item", item.ID, "reason", reason)
	return d.Queue.Drop(ctx, item.ID, reason)
}

// claimed brings the Session of a claimed item in line with it: after a restart too, so no slot
// leaks and none is freed while its pod lives.
func (d *dispatcher) claimed(ctx context.Context, item queue.Item) error {
	ref := item.Session
	if !d.watches(ref.Namespace) {
		return d.drop(ctx, item, "namespace_not_watched")
	}
	name := types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}
	var s v1alpha1.Session
	err := d.client.Get(ctx, name, &s)
	if apierrors.IsNotFound(err) {
		err = d.reader.Get(ctx, name, &s)
	}
	switch {
	case apierrors.IsNotFound(err):
		if (item.Kind == queue.KindNew || item.Kind == queue.KindWarm) && item.Run == 0 {
			return d.create(ctx, item)
		}
		alive, err := controller.PodsAlive(ctx, d.reader, ref.Namespace, client.MatchingLabels{render.LabelSession: ref.Name})
		if err != nil || alive {
			return err
		}
		// An empty one that lost its object ends, so that another is made.
		if item.Kind == queue.KindWarm {
			if unused, err := d.Queue.Unused(ctx, ref, "", "removed"); err != nil || unused {
				return err
			}
		}
		return d.Queue.Release(ctx, item.ID, true)
	case err != nil:
		return err
	}
	if item.Run != 0 && (s.Status.Run > item.Run || s.Status.Run == item.Run && !controller.Active(s.Status.Phase)) {
		return d.Queue.ReleaseRun(ctx, ref, item.Run)
	}
	// A warm one an event took waits for its reconciler.
	taken := s.Status.Phase == v1alpha1.PhaseWarm && item.Kind == queue.KindNew
	if item.Run == 0 || s.Status.Run < item.Run || taken {
		select {
		case d.wake <- event.GenericEvent{Object: &s}:
		default: // the reconciler asks again by itself
		}
	}
	return nil
}

// maxLabels is the MaxProperties of SessionSpec.labels.
const maxLabels = 64

// toolLabel reports a label a deploy tool put on the pool, which says nothing of its Sessions.
func toolLabel(key string) bool {
	return strings.HasPrefix(key, "helm.sh/") || strings.HasPrefix(key, "app.kubernetes.io/")
}

// poolLabels are the labels of a Session: those of its message, then those of the pool over
// them. A new key of the pool is added, in order of the keys, only while there is room.
func poolLabels(message, pool map[string]string) map[string]v1alpha1.LabelValue {
	out := map[string]v1alpha1.LabelValue{}
	for k, v := range message {
		out[k] = v1alpha1.LabelValue(v)
	}
	for _, k := range slices.Sorted(maps.Keys(pool)) {
		if _, has := out[k]; !toolLabel(k) && (has || len(out) < maxLabels) {
			out[k] = v1alpha1.LabelValue(pool[k])
		}
	}
	return out
}

// create makes the Session of an event from its pool. Its name comes from the item, so a repeat
// after a crash finds it.
func (d *dispatcher) create(ctx context.Context, item queue.Item) error {
	name := types.NamespacedName{Namespace: item.Pool.Namespace, Name: item.Pool.Name}
	var pool v1alpha1.SessionPool
	err := d.client.Get(ctx, name, &pool)
	if apierrors.IsNotFound(err) {
		err = d.reader.Get(ctx, name, &pool)
	}
	// An empty one does not go into the queue: the next pass decides about it.
	release := func() error {
		if item.Kind == queue.KindWarm {
			return nil
		}
		return d.Queue.Release(ctx, item.ID, false)
	}
	switch {
	case apierrors.IsNotFound(err):
		return d.drop(ctx, item, "pool_deleted")
	case err != nil:
		return err
	case refusedPool(&pool) != "":
		return release()
	}
	labels := poolLabels(item.Labels, pool.Labels)
	var left []string
	for k := range pool.Labels {
		if _, ok := labels[k]; !ok && !toolLabel(k) {
			left = append(left, k)
		}
	}
	if slices.Sort(left); len(left) > 0 {
		slog.Warn("labels of the pool left out of a Session", "namespace", item.Session.Namespace,
			"session", item.Session.Name, "pool", pool.Name, "labels", left)
	}
	s := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name: item.Session.Name, Namespace: item.Session.Namespace,
			Finalizers: []string{controller.SlotFinalizer, cleanupFinalizer},
		},
		Spec: v1alpha1.SessionSpec{
			AgentRef: pool.Spec.AgentRef, VolumeClaimTemplates: pool.Spec.VolumeClaimTemplates,
			VolumeMounts: pool.Spec.VolumeMounts, PoolRef: v1alpha1.ObjectName(pool.Name), Priority: int32(item.Priority),
			Labels: labels, Prompt: item.Prompt, ChatRefs: pool.Spec.ChatRefs, Description: pool.Spec.Description,
		},
	}
	// The pool may not yet say that something went, and the webhook lets the operator's own
	// Sessions pass.
	missing, err := controller.Missing(ctx, d.reader, s.Namespace, s.Spec)
	if err != nil {
		return err
	}
	if missing != "" {
		return release()
	}
	err = d.client.Create(ctx, s)
	switch {
	case apierrors.IsAlreadyExists(err):
		return nil
	case apierrors.IsInvalid(err):
		slog.Warn("the Session of an item is invalid", "namespace", item.Session.Namespace, "session", item.Session.Name,
			"item", item.ID, "err", err)
		// As a failed one, so that the pool pauses before it makes the next.
		if item.Kind == queue.KindWarm {
			_, err = d.Queue.Unused(ctx, item.Session, "", "failed")
			return err
		}
		return d.drop(ctx, item, "invalid_session")
	}
	return err
}

// deliver hands the pending messages to the running pods of living Sessions.
func (d *dispatcher) deliver(ctx context.Context) error {
	refs, err := d.Queue.PendingSessions(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, ref := range refs {
		if !d.watches(ref.Namespace) {
			continue
		}
		var s v1alpha1.Session
		if err := d.client.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &s); err != nil {
			errs = append(errs, client.IgnoreNotFound(err))
			continue
		}
		if s.Spec.Stop || !s.DeletionTimestamp.IsZero() || s.Status.Phase != v1alpha1.PhaseRunning {
			continue
		}
		row, err := d.Queue.Session(ctx, ref)
		if err != nil || row.Ended {
			if !errors.Is(err, queue.ErrNotFound) {
				errs = append(errs, err)
			}
			continue
		}
		d.send(ctx, ref, s.UID, s.Status.Run, wrapperclient.Target{IP: s.Status.PodIP, RunID: wrapperclient.RunID(string(s.UID), s.Status.Run)})
	}
	return errors.Join(errs...)
}

// waiting looks after a Session that waits without a place in the queue: it queues the next
// run when that is due, and wakes one whose wait was removed.
func (d *dispatcher) waiting(ctx context.Context, s *v1alpha1.Session) error {
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	// Read first: an item that ends from here on voids the decision, the next pass takes it anew.
	finished, err := d.Queue.Finished(ctx, ref)
	if err != nil {
		return err
	}
	_, _, ended, err := slots{queue: d.Queue}.Ended(ctx, controller.SessionRef{Namespace: s.Namespace, Name: s.Name, UID: s.UID})
	switch {
	case err != nil:
		return err
	case ended:
		select {
		case d.wake <- event.GenericEvent{Object: s}:
		default: // the reconciler asks again by itself
		}
		return nil
	case !d.resumes(s):
		return nil
	}
	_, err = d.Queue.EnqueueResume(ctx, ref, poolOf(s), finished)
	return err
}

// resumes reports whether a Session is to run again now: a cut run, or one whose claude never
// got ready, whose pause is over.
func (o Options) resumes(s *v1alpha1.Session) bool {
	if s.Status.Phase != v1alpha1.PhaseFinished && s.Status.Phase != v1alpha1.PhaseFailed {
		return false
	}
	var wait time.Duration
	switch {
	case meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionStartFailed):
		wait = o.Backoff
		for i := int32(1); i < s.Status.StartFailures && wait < o.BackoffMax; i++ {
			wait *= 2
		}
		wait = min(wait, o.BackoffMax)
	case meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionInterrupted):
		// 30s, 2m, then 8m each time.
		wait = o.ContinueBackoff << (2 * min(max(s.Status.Restarts-1, 0), 2))
	default:
		return false
	}
	return s.Status.LastActivity == nil || time.Since(s.Status.LastActivity.Time) >= wait
}

// send delivers in order, one sender per Session. A message is delivered once claude has
// recorded it; until then it stays pending and is looked up again.
func (d *dispatcher) send(ctx context.Context, ref queue.SessionRef, uid types.UID, run int32, to wrapperclient.Target) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if to.IP == "" || d.delivering[ref] {
		return
	}
	d.delivering[ref] = true
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer func() {
			d.mu.Lock()
			delete(d.delivering, ref)
			d.mu.Unlock()
		}()
		messages, err := d.Queue.Pending(ctx, ref)
		if err != nil {
			slog.Error("reading messages failed", "namespace", ref.Namespace, "session", ref.Name, "run", run, "err", err)
			return
		}
		// A message claude has not recorded yet: a later one must not overtake it.
		waiting := false
		for _, m := range messages {
			if waiting && m.Lane != queue.LaneInterrupt && m.SentRun != run {
				continue
			}
			// A command has no marker, so it is recorded before it goes: the same pod knows it
			// by its id, another one must not get it.
			marked := session.Command(m.Text) // the transcript would hold no marker of it
			if marked && m.SentRun != 0 && m.SentRun != run {
				if err := d.Queue.Unconfirmed(ctx, m.ID); err != nil {
					slog.Error("closing a command failed", "namespace", ref.Namespace, "session", ref.Name, "run", run, "err", err)
					return
				}
				continue
			}
			delivery, err := d.deliverOne(ctx, m, marked, run, to)
			var refused *wrapperclient.Error
			switch {
			case errors.As(err, &refused) && refused.Permanent() && refused.Status != http.StatusNotFound:
				slog.Warn("message refused", "namespace", ref.Namespace, "session", ref.Name, "run", run, "message", m.ID, "reason", refused.Code)
				err = d.Queue.Reject(ctx, m.ID, refused.Code)
			case err != nil:
				// Only the first try can show that the command did not arrive.
				if marked && m.SentRun == 0 && notTaken(err) {
					if err := d.Queue.Sending(context.WithoutCancel(ctx), m.ID, 0); err != nil {
						slog.Error("recording a command failed", "namespace", ref.Namespace, "session", ref.Name, "run", run, "err", err)
					}
				}
				return
			case delivery.Confirmed:
				// Recorded even while shutting down, or it would run twice.
				err = d.Queue.MarkDelivered(context.WithoutCancel(ctx), m.ID, delivery.TurnID)
				d.save(uid, run)
			case marked:
				// Claude records only some commands: the others may or may not have run.
				err = d.Queue.Unconfirmed(context.WithoutCancel(ctx), m.ID)
			default:
				// Typed, or dropped: the events say whether it goes again.
				waiting = true
			}
			if err != nil {
				slog.Error("recording a delivery failed", "namespace", ref.Namespace, "session", ref.Name, "run", run, "err", err)
				return
			}
		}
	}()
}

// deliverOne sends a message, or asks what became of one this pod may have already.
func (d *dispatcher) deliverOne(ctx context.Context, m queue.Message, marked bool, run int32, to wrapperclient.Target) (wrapperclient.Delivery, error) {
	call, cancel := context.WithTimeout(ctx, messageTimeout)
	defer cancel()
	if m.SentRun == run && !marked {
		status, err := d.Wrapper.Message(call, to, m.WireID())
		if err != nil || status.State != wrapperclient.MessageUnknown {
			return wrapperclient.Delivery{
				State: status.State, TurnID: status.TurnID, Confirmed: status.State == wrapperclient.MessageConfirmed,
			}, err
		}
	}
	if err := d.Queue.Sending(ctx, m.ID, run); err != nil {
		return wrapperclient.Delivery{}, err
	}
	return d.Wrapper.Messages(call, to, wrapperclient.Message{ID: m.WireID(), Text: m.Text, Lane: string(m.Lane)})
}

// notTaken reports that the pod certainly did not take the request.
func notTaken(err error) bool {
	var refused *wrapperclient.Error
	var network *net.OpError
	return errors.As(err, &refused) || errors.Is(err, wrapperclient.ErrWrongRun) ||
		errors.As(err, &network) && network.Op == "dial"
}

// statuses writes the queue's view to the Sessions and pools.
func (d *dispatcher) statuses(ctx context.Context, position map[queue.SessionRef]int, pools []v1alpha1.SessionPool,
	conditions map[queue.PoolRef]*metav1.Condition) error {
	var sessions v1alpha1.SessionList
	if err := d.client.List(ctx, &sessions); err != nil {
		return err
	}
	refs, err := d.Queue.PendingSessions(ctx)
	if err != nil {
		return err
	}
	var errs []error
	warm := map[queue.PoolRef]int32{}
	for _, s := range sessions.Items {
		if s.Status.Phase == v1alpha1.PhaseWarm && s.Status.PodIP != "" {
			warm[poolOf(&s)]++
		}
		ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
		// Nothing but time and the queue change these.
		if position[ref] == 0 && s.DeletionTimestamp.IsZero() && !s.Spec.Stop && d.watches(s.Namespace) &&
			!controller.Active(s.Status.Phase) && !controller.Over(&s, d.StartRetries) {
			errs = append(errs, d.waiting(ctx, &s))
		}
		unread := 0
		if slices.Contains(refs, ref) {
			if unread, err = d.Queue.Unread(ctx, ref); err != nil {
				return err
			}
		}
		queued := int32(position[ref])
		if s.Status.Phase != "" && s.Status.Phase != v1alpha1.PhaseQueued {
			queued = 0
		}
		if s.Status.Unread == int32(unread) && s.Status.QueuePosition == queued {
			continue
		}
		before := s.DeepCopy()
		s.Status.Unread, s.Status.QueuePosition = int32(unread), queued
		errs = append(errs, client.IgnoreNotFound(d.client.Status().Patch(ctx, &s, client.MergeFrom(before))))
	}
	for _, p := range pools {
		ref := queue.PoolRef{Namespace: p.Namespace, Name: p.Name}
		queued, running, err := d.Queue.Counts(ctx, ref)
		if err != nil {
			return err
		}
		var changed bool
		if c := conditions[ref]; c != nil {
			changed = meta.SetStatusCondition(&p.Status.Conditions, *c)
		} else {
			changed = meta.RemoveStatusCondition(&p.Status.Conditions, v1alpha1.ConditionWithinUsageLimit)
		}
		if !changed && p.Status.Queued == int32(queued) && p.Status.Running == int32(running) && p.Status.Warm == warm[ref] {
			continue
		}
		p.Status.Queued, p.Status.Running, p.Status.Warm = int32(queued), int32(running), warm[ref]
		// Both counts are required, which a patch of a new status would not send.
		if err := d.client.Status().Update(ctx, &p); !apierrors.IsConflict(err) { // next pass
			errs = append(errs, client.IgnoreNotFound(err))
		}
	}
	return errors.Join(errs...)
}
