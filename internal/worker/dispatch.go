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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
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

func (d slots) Enqueue(ctx context.Context, s *v1alpha1.Session) (bool, error) {
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	// For an event of a pool the row is there already and keeps its own trigger.
	item, err := d.queue.EnqueueSession(ctx, ref, string(s.UID), poolOf(s), int(s.Spec.Priority),
		queue.Trigger{Kind: "resource", Name: s.Name, ID: string(s.UID), At: s.CreationTimestamp.Time}, queue.Log{})
	if err != nil {
		return false, err
	}
	// The starting prompt is the first message.
	if s.Spec.Prompt != "" {
		if err := d.queue.AddFirst(ctx, ref, promptID, s.Spec.Prompt); err != nil {
			return false, err
		}
	}
	return item.State == queue.StateRemoved, nil
}

func (d slots) Assigned(ctx context.Context, ref controller.SessionRef) (bool, error) {
	return d.queue.Bind(ctx, queueRef(ref), ref.Run)
}

func (d slots) Released(ctx context.Context, ref controller.SessionRef) error {
	return d.queue.ReleaseRun(ctx, queueRef(ref), ref.Run)
}

func (d slots) Continue(ctx context.Context, s *v1alpha1.Session, ref controller.SessionRef, restarts int32, reason string) error {
	messages, err := d.queue.Messages(ctx, queueRef(ref))
	if err != nil {
		return err
	}
	// A prompt that never arrived speaks for itself, and one note waiting is enough.
	said := slices.ContainsFunc(messages, func(m queue.Message) bool {
		return m.State == queue.MessagePending && (m.DedupID == promptID || strings.HasPrefix(m.DedupID, noteID))
	})
	if !said {
		if err := d.queue.AddFirst(ctx, queueRef(ref), noteID+strconv.Itoa(int(ref.Run)), fmt.Sprintf(note, reason)); err != nil {
			return err
		}
	}
	limit, _, err := crashLimit(ctx, d.client, s)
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

// crashLimit is how often in a row the Agent lets a Session be continued.
func crashLimit(ctx context.Context, c client.Client, s *v1alpha1.Session) (limit int32, found bool, err error) {
	var agent v1alpha1.Agent
	err = c.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.AgentRef)}, &agent)
	if err != nil {
		return 0, false, client.IgnoreNotFound(err)
	}
	return ptr.Deref(agent.Spec.MaxCrashRestarts, 3), true, nil
}

// giveUp ends the waiting of a cut run that is not to be continued.
func (d *dispatcher) giveUp(ctx context.Context, s *v1alpha1.Session) error {
	c := meta.FindStatusCondition(s.Status.Conditions, controller.ConditionInterrupted)
	if c == nil || c.Status != metav1.ConditionTrue {
		return nil
	}
	limit, found, err := crashLimit(ctx, d.client, s)
	if err != nil || found && s.Status.Restarts < limit {
		return err
	}
	message := fmt.Sprintf("interrupted: %s; not continued after %d restarts in a row, the limit of Agent spec.maxCrashRestarts is %d: send a message to go on",
		c.Message, s.Status.Restarts, limit)
	if !found {
		message = fmt.Sprintf("interrupted: %s; not continued, Agent %s is gone", c.Message, s.Spec.AgentRef)
	}
	before := s.DeepCopy()
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: controller.ConditionInterrupted, Status: metav1.ConditionFalse, Reason: "GivenUp", Message: message,
	})
	s.Status.Message = message
	return client.IgnoreNotFound(d.client.Status().Patch(ctx, s, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})))
}

func (d slots) Cancel(ctx context.Context, ref controller.SessionRef) error {
	return d.queue.Cancel(ctx, queueRef(ref))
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
	limits, err := d.limits(ctx, pools.Items)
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
	items, err := d.Queue.Active(ctx)
	if err != nil {
		return err
	}
	var errs []error
	position := map[queue.SessionRef]int{}
	for _, item := range items {
		if item.State == queue.StateClaimed {
			errs = append(errs, d.claimed(ctx, item))
		} else if item.Session.Name != "" {
			position[item.Session] = item.Position
		}
	}
	errs = append(errs, d.deliver(ctx), d.statuses(ctx, position, pools.Items))
	if time.Since(d.purged) > purgeEvery {
		d.purged = time.Now()
		errs = append(errs, d.Queue.Purge(ctx, d.DedupRetention))
	}
	return errors.Join(errs...)
}

// limits are the sizes of the pools whose items may be claimed: a pool that is refused or not
// seen holds its own items back, nobody else's. Events of a pool that is gone are removed.
func (d *dispatcher) limits(ctx context.Context, pools []v1alpha1.SessionPool) (queue.Limits, error) {
	out := queue.Limits{Pools: map[queue.PoolRef]int{}}
	size := func(p *v1alpha1.SessionPool) {
		n := int(p.Spec.MaxSessions)
		if refusedPool(p) != "" {
			n = 0
		}
		out.Pools[queue.PoolRef{Namespace: p.Namespace, Name: p.Name}] = n
	}
	for i := range pools {
		size(&pools[i])
	}
	items, err := d.Queue.Active(ctx)
	if err != nil {
		return out, err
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
				return out, err
			default:
				size(&p)
				continue
			}
		}
		if item.Session.Name != "" {
			out.Pools[ref] = math.MaxInt32 // its Session outlives the pool
			continue
		}
		if err := d.drop(ctx, item, "pool_deleted"); err != nil {
			return out, err
		}
	}
	return out, nil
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
		if item.Kind == queue.KindNew && item.Run == 0 {
			return d.create(ctx, item)
		}
		alive, err := controller.PodsAlive(ctx, d.reader, ref.Namespace, client.MatchingLabels{render.LabelSession: ref.Name})
		if err != nil || alive {
			return err
		}
		return d.Queue.Release(ctx, item.ID, true)
	case err != nil:
		return err
	}
	running := s.Status.Phase == v1alpha1.PhaseStarting || s.Status.Phase == v1alpha1.PhaseRunning
	if item.Run != 0 && (s.Status.Run > item.Run || s.Status.Run == item.Run && !running) {
		return d.Queue.ReleaseRun(ctx, ref, item.Run)
	}
	if item.Run == 0 || s.Status.Run < item.Run {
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
	switch {
	case apierrors.IsNotFound(err):
		return d.drop(ctx, item, "pool_deleted")
	case err != nil:
		return err
	case refusedPool(&pool) != "":
		return d.Queue.Release(ctx, item.ID, false)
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
			AgentRef: pool.Spec.AgentRef, Mounts: pool.Spec.Mounts, PoolRef: v1alpha1.ObjectName(pool.Name), Priority: int32(item.Priority),
			Labels: labels, Prompt: item.Prompt,
		},
	}
	err = d.client.Create(ctx, s)
	switch {
	case apierrors.IsAlreadyExists(err):
		return nil
	case apierrors.IsInvalid(err):
		slog.Warn("the Session of an item is invalid", "namespace", item.Session.Namespace, "session", item.Session.Name,
			"item", item.ID, "err", err)
		return d.drop(ctx, item, "invalid_session")
	}
	return err
}

// deliver hands the pending messages to running pods and queues a new run for ended Sessions.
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
		if s.Spec.Stop || !s.DeletionTimestamp.IsZero() {
			continue
		}
		switch s.Status.Phase {
		case v1alpha1.PhaseRunning:
			d.send(ctx, ref, s.UID, s.Status.Run, wrapperclient.Target{IP: s.Status.PodIP, RunID: wrapperclient.RunID(string(s.UID), s.Status.Run)})
		case v1alpha1.PhaseFinished, v1alpha1.PhaseFailed:
			if err := d.unconfirm(ctx, ref); err != nil {
				errs = append(errs, err)
				continue
			}
			errs = append(errs, d.resume(ctx, &s))
		}
	}
	return errors.Join(errs...)
}

// command reports a text the transcript would hold no marker of.
func command(text string) bool {
	_, _, ok := session.SlashCommand(text)
	return ok
}

// unconfirm closes the commands an ended run left unanswered. A sender still at work decides
// about its own.
func (d *dispatcher) unconfirm(ctx context.Context, ref queue.SessionRef) error {
	d.mu.Lock()
	busy := d.delivering[ref]
	d.mu.Unlock()
	if busy {
		return nil
	}
	messages, err := d.Queue.Pending(ctx, ref)
	for _, m := range messages {
		if m.SentRun != 0 && command(m.Text) {
			err = errors.Join(err, d.Queue.Unconfirmed(ctx, m.ID))
		}
	}
	return err
}

// resume queues a new run of an ended Session if it is due.
func (d *dispatcher) resume(ctx context.Context, s *v1alpha1.Session) error {
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	// Read first: an item that ends from here on voids the decision, the next pass takes it anew.
	finished, err := d.Queue.Finished(ctx, ref)
	if err != nil {
		return err
	}
	due, err := d.resumes(ctx, d.client, s)
	if err != nil || !due {
		return err
	}
	_, err = d.Queue.EnqueueResume(ctx, ref, poolOf(s), finished)
	return err
}

// resumes reports whether an ended Session is to run again: for pending messages, and after
// runs whose claude never got ready by itself once the backoff passed, a few times. From then
// on only a newer message or a changed Agent does it. A resume removed from the queue stays
// removed until a newer message.
func (o Options) resumes(ctx context.Context, c client.Client, s *v1alpha1.Session) (bool, error) {
	if s.Spec.Stop {
		return false, nil
	}
	ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
	if !meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionStartFailed) {
		// A run given up on for its pod waits for a newer message: what waited must not loop.
		if meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionAborted) {
			return o.Queue.Resumes(ctx, ref, true)
		}
		switch cut := meta.FindStatusCondition(s.Status.Conditions, controller.ConditionInterrupted); {
		case cut == nil:
			return o.Queue.Resumes(ctx, ref, false)
		case cut.Status != metav1.ConditionTrue:
			return o.Queue.Resumes(ctx, ref, true)
		}
		limit, found, err := crashLimit(ctx, c, s)
		if err != nil || !found || s.Status.Restarts >= limit {
			return false, err
		}
		// 30s, 2m, then 8m each time.
		wait := o.ContinueBackoff << (2 * min(s.Status.Restarts, 2))
		if s.Status.LastActivity != nil && time.Since(s.Status.LastActivity.Time) < wait {
			return false, nil
		}
		removed, err := o.Queue.Removed(ctx, ref)
		return !removed, err
	}
	exhausted := s.Status.StartFailures >= o.StartRetries
	if !exhausted {
		wait := o.Backoff
		for i := int32(1); i < s.Status.StartFailures && wait < o.BackoffMax; i++ {
			wait *= 2
		}
		if s.Status.LastActivity != nil && time.Since(s.Status.LastActivity.Time) < min(wait, o.BackoffMax) {
			return false, nil
		}
	}
	newer, err := o.Queue.Resumes(ctx, ref, true)
	if err != nil || newer && exhausted {
		return newer, err
	}
	if exhausted {
		var agent v1alpha1.Agent
		err := c.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.AgentRef)}, &agent)
		if client.IgnoreNotFound(err) != nil || agent.Generation == s.Status.FailedAgentGeneration {
			return false, client.IgnoreNotFound(err)
		}
	}
	removed, err := o.Queue.Removed(ctx, ref)
	if err != nil || removed {
		return newer, err
	}
	unread, err := o.Queue.Unread(ctx, ref)
	return unread > 0, err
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
			marked := command(m.Text)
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
func (d *dispatcher) statuses(ctx context.Context, position map[queue.SessionRef]int, pools []v1alpha1.SessionPool) error {
	var sessions v1alpha1.SessionList
	if err := d.client.List(ctx, &sessions); err != nil {
		return err
	}
	refs, err := d.Queue.PendingSessions(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, s := range sessions.Items {
		if s.Status.Phase == v1alpha1.PhaseFailed && s.DeletionTimestamp.IsZero() && d.watches(s.Namespace) {
			if !s.Spec.Stop {
				errs = append(errs, d.giveUp(ctx, &s))
			}
			// Nothing but time passes for these two.
			if meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionStartFailed) ||
				meta.IsStatusConditionTrue(s.Status.Conditions, controller.ConditionInterrupted) {
				errs = append(errs, d.resume(ctx, &s))
			}
		}
		ref := queue.SessionRef{Namespace: s.Namespace, Name: s.Name}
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
		queued, running, err := d.Queue.Counts(ctx, queue.PoolRef{Namespace: p.Namespace, Name: p.Name})
		if err != nil {
			return err
		}
		if p.Status.Queued == int32(queued) && p.Status.Running == int32(running) {
			continue
		}
		p.Status.Queued, p.Status.Running = int32(queued), int32(running)
		// Both counts are required, which a patch of a new status would not send.
		if err := d.client.Status().Update(ctx, &p); !apierrors.IsConflict(err) { // next pass
			errs = append(errs, client.IgnoreNotFound(err))
		}
	}
	return errors.Join(errs...)
}
