package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// chunkBytes closes a chunk early: full events would not fit the operator's memory.
	chunkBytes = 4 << 20
	chunkAge   = 5 * time.Second
	// maxRunBytes of events a run archives before what an agent writes without end is dropped.
	maxRunBytes = 2 << 30
	// drainAfter is how long the stream of an ended pod may still take.
	drainAfter  = 5 * time.Second
	reconnect   = 500 * time.Millisecond
	saveTimeout = time.Minute
)

type runKey struct {
	uid types.UID
	run int32
}

type following struct {
	cancel   context.CancelFunc // ends the stream
	save     chan struct{}      // asks for the transcript now
	done     chan struct{}
	draining bool
}

// follower collects the events and transcript of every running pod, one goroutine per run.
type follower struct {
	Options
	client client.Client
	reader client.Reader
	poke   func()

	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup
	mu   sync.Mutex
	runs map[runKey]*following
}

func newFollower(o Options, c client.Client, r client.Reader, poke func()) *follower {
	f := &follower{Options: o, client: c, reader: r, poke: poke, runs: map[runKey]*following{}}
	f.ctx, f.stop = context.WithCancel(context.Background())
	return f
}

// run ends the followers on shutdown; what they had not saved is read again from the pods.
func (f *follower) run(ctx context.Context) error {
	<-ctx.Done()
	f.mu.Lock()
	f.stop()
	f.mu.Unlock()
	f.wg.Wait()
	return nil
}

func (f *follower) Follow(ref controller.SessionRef, ip string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := runKey{ref.UID, ref.Run}
	if f.runs[k] != nil || f.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithCancel(f.ctx)
	run := &following{cancel: cancel, save: make(chan struct{}, 1), done: make(chan struct{})}
	f.runs[k] = run
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		defer close(run.done)
		defer cancel()
		f.collect(ctx, ref, ip, run.save)
	}()
	f.poke() // messages may be waiting for this pod
}

// Save has the transcript of a run fetched now: claude just wrote a message into it.
func (f *follower) Save(uid types.UID, run int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.runs[runKey{uid, run}]; r != nil {
		select {
		case r.save <- struct{}{}:
		default:
		}
	}
}

func (f *follower) Drain(ref controller.SessionRef) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := runKey{ref.UID, ref.Run}
	run := f.runs[k]
	if run == nil {
		return true
	}
	select {
	case <-run.done:
		delete(f.runs, k)
		return true
	default:
	}
	if !run.draining {
		run.draining = true
		time.AfterFunc(drainAfter, run.cancel)
	}
	return false
}

func (f *follower) draining(ref controller.SessionRef) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	run := f.runs[runKey{ref.UID, ref.Run}]
	return run != nil && run.draining
}

// chunk is the events of one run that are not archived or not counted yet.
type chunk struct {
	f      *follower
	ref    controller.SessionRef
	mu     sync.Mutex
	events []archive.Event
	// size is the bytes of events, total those of the whole run.
	size   int
	total  int64
	claude string
	timer  *time.Timer
	// next found no room before the stream ended.
	next     *archive.Event
	nextKind events.Type
	tally    *tally
}

// flush archives the events in order and then counts them; on failure what is left stays for
// the next try.
func (c *chunk) flush() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	ctx, cancel := context.WithTimeout(c.f.ctx, saveTimeout)
	defer cancel()
	if len(c.events) > 0 {
		if err := c.f.Archive.AppendEvents(ctx, key(c.ref), int(c.ref.Run), c.events); err != nil {
			slog.Error("archiving events failed", "namespace", c.ref.Namespace, "session", c.ref.Name, "run", c.ref.Run, "err", err)
			c.retry()
			return false
		}
		stored := c.events[len(c.events)-1].Seq
		c.events, c.size = nil, 0
		if c.tally.lost {
			if t, err := c.f.tallyOf(ctx, c.ref, stored, true); err == nil {
				c.tally = t
			}
		}
		if err := c.f.touch(ctx, c.ref, c.claude); err != nil {
			slog.Warn("updating the Session failed", "namespace", c.ref.Namespace, "session", c.ref.Name, "run", c.ref.Run, "err", err)
		}
	}
	if err := c.tally.count(ctx, c.f.Queue); err != nil {
		slog.Error("counting events failed", "namespace", c.ref.Namespace, "session", c.ref.Name, "run", c.ref.Run, "err", err)
		c.retry()
		return false
	}
	return true
}

// retry flushes again after a while; c.mu is held.
func (c *chunk) retry() {
	if c.timer == nil {
		c.timer = time.AfterFunc(chunkAge, func() { c.flush() })
	}
}

func (c *chunk) full() bool {
	return len(c.events) >= archive.MaxChunkEvents || c.size >= chunkBytes
}

// takes tells whether e may join the chunk.
func (c *chunk) takes(e archive.Event) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.events)
	if n == 0 {
		return !c.tally.dropped
	}
	return !c.full() && e.Seq == c.events[n-1].Seq+1
}

// add puts e in the chunk. While a chunk that takes no more cannot be stored it waits, so the
// stream of this pod stops and its ring fills. When ctx ends first, e is kept as next.
func (c *chunk) add(ctx context.Context, kind events.Type, e archive.Event) bool {
	for !c.takes(e) && !c.flush() {
		select {
		case <-ctx.Done():
			c.next, c.nextKind = &e, kind
			return false
		case <-time.After(reconnect):
		}
	}
	c.mu.Lock()
	c.events = append(c.events, e)
	c.size += len(e.Data)
	c.total += int64(len(e.Data))
	c.tally.fold(e.Seq, kind, e.Data)
	full := c.full()
	c.retry()
	c.mu.Unlock()
	if full {
		c.flush()
	}
	return true
}

// drops tells whether an event of this type is left out: the run is past its limit and the agent
// could write such events without end. Its seq is then missing, a gap to whoever reads.
func (c *chunk) drops(kind string) bool {
	return c.total >= maxRunBytes && (strings.HasPrefix(kind, "agent.") ||
		strings.HasPrefix(kind, "user.") || strings.HasPrefix(kind, "subagent.") ||
		strings.HasPrefix(kind, "usage."))
}

// drop counts an event that is left out of the archive.
func (c *chunk) drop(seq int64, kind events.Type, data json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.tally.samples)
	c.tally.fold(seq, kind, data)
	// Windows are kept in the state, not as samples.
	if len(c.tally.samples) > n || kind == events.UsageReported {
		c.tally.dropped = true
		c.retry()
	}
}

// lastSeq is the last archived event of the run, following goes on after it, the bytes of the
// run's events, and whether that last one ended the run.
func (f *follower) lastSeq(ctx context.Context, ref controller.SessionRef) (uint64, int64, bool, error) {
	seq, size, err := f.Archive.LastSeq(ctx, key(ref), int(ref.Run))
	if err != nil || seq == 0 {
		return 0, size, false, err
	}
	// The first event past the one before it is the last: only its chunk is read.
	for e, err := range f.Archive.Events(ctx, key(ref), archive.Cursor{Run: int(ref.Run), Seq: seq - 1}) {
		if err != nil {
			return 0, 0, false, err
		}
		var data struct{ Type events.Type }
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return 0, 0, false, err
		}
		return uint64(seq), size, data.Type == events.RunEnded, nil
	}
	return uint64(seq), size, false, nil
}

// saveSubagents stores the files of the subagents of a run that ended, while its pod still waits
// to be told that it is saved. The events hold their content, so a failure holds nothing up.
func (f *follower) saveSubagents(ctx context.Context, ref controller.SessionRef, to wrapperclient.Target) {
	ctx, cancel := context.WithTimeout(ctx, f.SubagentTimeout)
	defer cancel()
	body, err := f.Wrapper.Subagents(ctx, to)
	if errors.Is(err, wrapperclient.ErrNoSubagents) {
		return
	}
	if err == nil {
		defer func() { _ = body.Close() }()
		err = f.Archive.PutSubagents(ctx, key(ref), int(ref.Run), body)
	}
	if err != nil {
		slog.Warn("saving the subagent files failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
	}
}

func (f *follower) collect(ctx context.Context, ref controller.SessionRef, ip string, now <-chan struct{}) {
	to := wrapperclient.Target{IP: ip, RunID: wrapperclient.RunID(string(ref.UID), ref.Run)}
	wait := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(reconnect):
			return true
		}
	}
	var (
		last  uint64
		size  int64
		ended bool
		t     *tally
	)
	for {
		var err error
		if last, size, ended, err = f.lastSeq(ctx, ref); err == nil {
			t, err = f.tallyOf(ctx, ref, int64(last), true)
		}
		if err == nil {
			break
		}
		if errors.Is(err, errNoCounts) {
			// The pod may be gone before the database is back: its events come first. A later
			// flush, or Ended, counts them from the archive.
			slog.Warn("following without counting", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
			t = &tally{lost: true}
			break
		}
		slog.Error("reading the event log failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
		if !wait() {
			return
		}
	}
	c := &chunk{f: f, ref: ref, total: size, tally: t}
	c.flush() // what a crash left uncounted
	history := &history{f: f, ref: ref, to: to, stale: last > 0}
	defer history.drop()
	// Waited for before the run counts as drained: nothing marks or revives the Session then.
	var watch sync.WaitGroup
	watching, stopWatching := context.WithCancel(ctx)
	defer watch.Wait()
	defer stopWatching()
	asked := make(chan struct{}, 1) // claude asked for the end
	if !ended {
		watch.Go(func() { f.watchIdle(watching, ref, to, asked) })
	}
	saving, stopSaving := context.WithCancel(ctx)
	saved := make(chan struct{})
	go func() {
		defer close(saved)
		history.keep(saving, now)
	}()
	// settle brings what the pod has into the archive, the event e with it, and says whether all
	// of it got there.
	settle := func(kind events.Type, e *archive.Event) bool {
		// Fetched before anything waits on the archive: the pod may soon be gone.
		history.mu.Lock()
		fetched := history.fetch(ctx)
		history.note(fetched)
		history.mu.Unlock()
		added := e == nil || c.add(ctx, kind, *e)
		flushed := c.flush()
		history.mu.Lock()
		defer history.mu.Unlock()
		stored := history.store(ctx)
		history.note(stored)
		return fetched == nil && added && flushed && stored == nil
	}
	// release lets an ended pod go.
	release := func(seq uint64, saved bool) {
		// The last moment the pod is sure to be there.
		f.saveSubagents(ctx, ref, to)
		if !saved {
			return
		}
		if err := f.Wrapper.Saved(ctx, to, seq); err != nil {
			slog.Warn("telling the pod that it is saved failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
		}
	}
	// An operator that restarted may have archived the end without telling the pod.
	if ended {
		history.changed()
		release(last, settle("", nil))
	}
	handle := func(e wrapperclient.Event) error {
		var data struct {
			Seq             uint64 `json:"seq"`
			MessageID       string `json:"message_id"`
			ClaudeSessionID string `json:"claude_session_id"`
			TurnID          string `json:"turn_id"`
			Reason          string `json:"reason"`
		}
		if err := json.Unmarshal(e.Data, &data); err != nil {
			return err
		}
		seq := max(e.ID, data.Seq)
		if seq <= last {
			return nil
		}
		// Before the event counts as handled: after a failure it comes again.
		var err error
		switch events.Type(e.Type) {
		case events.MessageDropped:
			// What a cut run took with it is not claude giving a message up: Recover settles it.
			if data.Reason != "claude_exited" && data.Reason != "session_stopped" {
				err = f.requeue(ctx, data.MessageID)
			}
		case events.TurnInterrupted:
			err = f.interrupted(ctx, ref, to, data.TurnID)
		case events.SessionCloseRequested:
			select {
			case asked <- struct{}{}:
			default:
			}
		}
		if err != nil {
			slog.Warn("handling an event failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "type", e.Type, "err", err)
			return err
		}
		last = seq
		if data.ClaudeSessionID != "" {
			c.mu.Lock()
			c.claude = data.ClaudeSessionID
			c.mu.Unlock()
		}
		if c.drops(e.Type) {
			c.drop(int64(seq), events.Type(e.Type), e.Data)
			return nil
		}
		event := archive.Event{Run: int(ref.Run), Seq: int64(seq), Data: e.Data}
		switch events.Type(e.Type) {
		case events.TurnStarted:
			history.changed()
			c.add(ctx, events.TurnStarted, event)
		case events.RunEnded:
			// Claude may have written on while it ended, turn or none.
			history.changed()
			ended = true
			release(seq, settle(events.RunEnded, &event))
		case events.RunClosing, events.TurnCompleted, events.TurnFailed, events.TurnInterrupted:
			settle(events.Type(e.Type), &event)
		default:
			c.add(ctx, events.Type(e.Type), event)
		}
		if c.next != nil {
			return ctx.Err() // no more: saveEnd stores what is in hand
		}
		return nil
	}
	for {
		err := f.Wrapper.Events(ctx, to, last, handle)
		c.flush()
		if errors.Is(err, wrapperclient.ErrViolation) {
			stopSaving()
			<-saved
			f.saveEnd(c)
			f.abort(ref, err)
			return
		}
		if ended && err == nil || f.draining(ref) || ctx.Err() != nil || !wait() {
			break
		}
	}
	stopSaving()
	<-saved
	f.saveEnd(c)
	history.saveEnd()
}

// saveEnd is the last save of a run. The pod may be gone by now; the events in hand must not be.
func (f *follower) saveEnd(c *chunk) {
	for {
		if c.flush() {
			next := c.next
			if next == nil {
				return
			}
			c.next = nil
			c.add(f.ctx, c.nextKind, *next)
		} else if f.ctx.Err() != nil {
			return
		} else {
			time.Sleep(reconnect)
		}
	}
}

func (f *follower) Complete(ctx context.Context, ref controller.SessionRef) error {
	return f.Archive.AppendEvents(ctx, key(ref), int(ref.Run), []archive.Event{archive.RunComplete()})
}

// requeue returns a message claude dropped to the queue. Repeated it does nothing.
func (f *follower) requeue(ctx context.Context, wireID string) error {
	id, rest, _ := strings.Cut(wireID, ".")
	message, err := uuid.Parse(id)
	if err != nil {
		return nil // not one of the queue's
	}
	attempt, _ := strconv.Atoi(rest)
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	return f.Queue.Requeue(ctx, message, attempt)
}

// interrupted closes the messages an interrupt took before claude recorded them: they are not
// announced as dropped, and sending them again would undo it.
func (f *follower) interrupted(ctx context.Context, ref controller.SessionRef, to wrapperclient.Target, turnID string) error {
	messages, err := f.Queue.Pending(ctx, queueRef(ref))
	for _, m := range messages {
		if m.SentRun != ref.Run {
			continue
		}
		status, statusErr := f.Wrapper.Message(ctx, to, m.WireID())
		if statusErr == nil && status.State == wrapperclient.MessageDropped && status.TurnID == turnID {
			statusErr = f.Queue.Reject(ctx, m.ID, "interrupted")
		}
		err = errors.Join(err, statusErr)
	}
	return err
}

// history is the transcript of one run on its way to the archive: a fetched copy that the
// archive did not take is kept, so that it can be stored after the pod is gone.
type history struct {
	// mu keeps fetch and store of one copy together: an older one must not overwrite.
	mu     sync.Mutex
	f      *follower
	ref    controller.SessionRef
	to     wrapperclient.Target
	copy   *os.File
	size   int64 // of copy
	claude string
	// stale says the pod has more than what was fetched.
	stale bool
}

func (h *history) changed() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stale = true
}

// keep saves the transcript while the run goes on: every SaveInterval and when asked, if it
// grew since. A crash then loses no more than that.
func (h *history) keep(ctx context.Context, now <-chan struct{}) {
	tick := time.NewTicker(h.f.SaveInterval)
	defer tick.Stop()
	var saved wrapperclient.State
	for {
		select {
		case <-ctx.Done():
			return
		case <-now:
		case <-tick.C:
		}
		state, err := h.f.Wrapper.State(ctx, h.to)
		if err != nil || state.TranscriptBytes == saved.TranscriptBytes && state.ClaudeSessionID == saved.ClaudeSessionID {
			continue
		}
		h.mu.Lock()
		// Only the end of a turn says that nothing more comes.
		stale := h.stale
		err = h.fetch(ctx)
		if err == nil {
			h.stale = stale
			err = h.store(ctx)
		}
		h.mu.Unlock()
		if err == nil {
			saved = state
		} else if ctx.Err() == nil {
			h.note(err)
		}
	}
}

func (h *history) drop() {
	if h.copy != nil {
		_ = h.copy.Close()
		_ = os.Remove(h.copy.Name())
		h.copy = nil
	}
}

func (h *history) fetch(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	body, claude, err := h.f.Wrapper.Transcript(ctx, h.to)
	if errors.Is(err, wrapperclient.ErrNoTranscript) {
		h.stale = false
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	var size int64
	file, err := os.CreateTemp("", "aaso-transcript-*")
	if err == nil {
		if size, err = io.Copy(file, body); err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}
	if err != nil {
		return err
	}
	h.drop()
	h.copy, h.size, h.claude, h.stale = file, size, claude, false
	return nil
}

func (h *history) store(ctx context.Context) error {
	if h.copy == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	err := h.f.Archive.PutTranscript(ctx, key(h.ref), int(h.ref.Run), h.claude, h.copy, h.size)
	if err == nil {
		h.drop()
	}
	return err
}

// note logs a try that failed; the next turn or the end of the run makes up for it.
func (h *history) note(err error) {
	if err != nil {
		slog.Warn("saving the transcript failed", "namespace", h.ref.Namespace, "session", h.ref.Name, "run", h.ref.Run, "err", err)
	}
}

// saveEnd does not give the last history up: it asks the pod while it answers and then stores
// the copy for as long as it takes. The Session says meanwhile that it is not saved.
func (h *history) saveEnd() {
	ctx := h.f.ctx
	pause := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(reconnect):
			return true
		}
	}
	silent := 0
	for end := time.Now().Add(saveTimeout); h.stale && silent < 3 && time.Now().Before(end) && pause(); {
		var answer *wrapperclient.Error
		if err := h.fetch(ctx); errors.Is(err, wrapperclient.ErrWrongRun) {
			break
		} else if err != nil && !errors.As(err, &answer) {
			silent++
		} else {
			silent = 0
		}
	}
	err := h.store(ctx)
	for err != nil {
		slog.Error("saving the transcript failed", "namespace", h.ref.Namespace, "session", h.ref.Name, "run", h.ref.Run, "err", err)
		h.mark(ctx, false)
		if !pause() {
			return
		}
		err = h.store(ctx)
	}
	h.mark(ctx, !h.stale)
}

// mark keeps the TranscriptSaved condition of the Session: present only while history is
// missing.
func (h *history) mark(ctx context.Context, saved bool) {
	err := h.f.condition(ctx, h.ref, func(s *v1alpha1.Session) bool {
		if saved {
			return meta.RemoveStatusCondition(&s.Status.Conditions, controller.ConditionTranscript)
		}
		return meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: controller.ConditionTranscript, Status: metav1.ConditionFalse, Reason: "SaveFailed",
		})
	})
	if err != nil {
		slog.Warn("updating the Session failed", "namespace", h.ref.Namespace, "session", h.ref.Name, "run", h.ref.Run, "err", err)
	}
}

// abort ends a run whose pod answers as no wrapper does: asking again is pointless.
func (f *follower) abort(ref controller.SessionRef, why error) {
	slog.Error("giving the run up", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", why)
	ctx, cancel := context.WithTimeout(f.ctx, saveTimeout)
	defer cancel()
	err := f.condition(ctx, ref, func(s *v1alpha1.Session) bool {
		return meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: controller.ConditionAborted, Status: metav1.ConditionTrue, Reason: "Violation", Message: why.Error(),
		})
	})
	if err != nil {
		slog.Warn("updating the Session failed", "namespace", ref.Namespace, "session", ref.Name, "run", ref.Run, "err", err)
	}
}

// condition changes the conditions of the Session while ref is its run.
func (f *follower) condition(ctx context.Context, ref controller.SessionRef, change func(*v1alpha1.Session) bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var s v1alpha1.Session
		if err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &s); err != nil {
			return client.IgnoreNotFound(err)
		}
		before := s.DeepCopy()
		if s.UID != ref.UID || s.Status.Run != ref.Run || !change(&s) {
			return nil
		}
		return f.client.Status().Patch(ctx, &s, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	})
}

// Recover settles the messages that went to a run which ended: those the saved transcript
// holds are delivered, and of a run that died the rest is made pending again. A slash or shell
// command leaves no trace and stays as it is, and what was typed before a /clear is not looked for.
func (f *follower) Recover(ctx context.Context, ref controller.SessionRef, died bool) (bool, error) {
	messages, err := f.Queue.Messages(ctx, queueRef(ref))
	if err != nil {
		return false, err
	}
	var typed []queue.Message
	for _, m := range messages {
		if m.Reason != "" || m.SentRun != ref.Run || m.State == queue.MessageUnconfirmed {
			continue
		}
		if !session.Command(m.Text) {
			typed = append(typed, m)
		} else if name, _, _ := session.SlashCommand(m.Text); strings.TrimPrefix(name, "/") == "clear" {
			typed = nil
		}
	}
	if len(typed) == 0 {
		return false, nil
	}
	recorded, err := f.recorded(ctx, ref, typed)
	if err != nil {
		return false, err
	}
	lost := false
	for _, m := range typed {
		switch {
		case recorded[m.ID.String()]:
			if m.State == queue.MessagePending {
				err = f.Queue.MarkDelivered(ctx, m.ID, m.TurnID)
			}
		case !died:
		case strings.HasPrefix(m.DedupID, noteID):
			lost = true // the next continuation says it anew
		case m.State == queue.MessageDelivered:
			lost, err = true, f.Queue.Redeliver(ctx, m.ID, m.Attempts)
		default:
			lost = true
		}
		if err != nil {
			return false, err
		}
	}
	return lost, nil
}

// recorded says which of the messages the saved transcript of a session holds. Only their ids
// are kept: the agent can write any number of others.
func (f *follower) recorded(ctx context.Context, ref controller.SessionRef, typed []queue.Message) (map[string]bool, error) {
	out := map[string]bool{}
	for _, m := range typed {
		out[m.ID.String()] = false
	}
	body, _, err := f.Archive.Transcript(ctx, key(ref))
	if errors.Is(err, archive.ErrNotFound) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	err = transcript.ReadMarkers(body, func(id string) {
		id, _, _ = strings.Cut(id, ".")
		if _, ok := out[id]; ok {
			out[id] = true
		}
	})
	return out, err
}

// touch records that the run of the Session is alive.
func (f *follower) touch(ctx context.Context, ref controller.SessionRef, claude string) error {
	var s v1alpha1.Session
	if err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &s); err != nil {
		return client.IgnoreNotFound(err)
	}
	if s.UID != ref.UID || s.Status.Run != ref.Run || s.Status.Phase != v1alpha1.PhaseRunning {
		return nil
	}
	before := s.DeepCopy()
	if claude != "" {
		s.Status.ClaudeSessionID = claude
	}
	s.Status.LastActivity = &metav1.Time{Time: time.Now()}
	return client.IgnoreNotFound(f.client.Status().Patch(ctx, &s, client.MergeFrom(before)))
}
