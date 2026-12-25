package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// tally is what one run adds to the counters. Its owner keeps the calls apart.
type tally struct {
	run     metrics.Run
	servers []string
	models  []string // own ones of the login
	// known says run, servers and models are there: without them nothing is folded.
	known bool
	// lost says the counts could not be read as following started: they are asked for again.
	lost    bool
	state   metrics.RunState
	samples []metrics.Sample
	// counted is the seq the database has, upTo the last one folded.
	counted, upTo int64
	// dropped says that samples wait of an event the archive does not get: they are counted
	// before the next event is stored, as nothing would bring them back after a crash.
	dropped bool
}

// describe sets the labels of the metrics of a run. A Session that is gone has none.
func (f *follower) describe(ctx context.Context, ref controller.SessionRef, t *tally) error {
	var s v1alpha1.Session
	if err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &s); err != nil {
		return client.IgnoreNotFound(err)
	}
	if s.UID != ref.UID {
		return nil
	}
	var agent v1alpha1.Agent
	err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: string(s.Spec.AgentRef)}, &agent)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	t.servers = nil
	for _, server := range agent.Spec.McpServerRefs {
		t.servers = append(t.servers, string(server.Name))
	}
	t.models = nil
	if agent.Spec.AuthRef != "" {
		var auth v1alpha1.AgentAuth
		err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: string(agent.Spec.AuthRef)}, &auth)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		t.models = auth.ModelNames()
	}
	login, err := f.loginOf(ctx, ref)
	if err != nil {
		return err
	}
	pool := "none"
	if s.Spec.PoolRef != "" {
		pool = ref.Namespace + "/" + string(s.Spec.PoolRef)
	}
	t.run = metrics.Run{UID: string(ref.UID), Run: ref.Run, Namespace: ref.Namespace, Session: ref.Name,
		Pool: pool, Agent: ref.Namespace + "/" + string(s.Spec.AgentRef), Login: login}
	t.known = true
	return nil
}

// loginOf reads the monitored login of a run from its Job, which keeps what the run was made
// with. A Job that is gone, or one without it, has none.
func (f *follower) loginOf(ctx context.Context, ref controller.SessionRef) (*metrics.Login, error) {
	var job batchv1.Job
	name := render.RunName(ref.Name, ref.UID, ref.Run)
	if err := f.reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: name}, &job); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	// The operator wrote it; one that is missing or unreadable is no login.
	var login metrics.Login
	if json.Unmarshal([]byte(job.Annotations[render.AnnotationUsage]), &login) != nil {
		return nil, nil
	}
	return &login, nil
}

// errNoCounts is a database that does not say what was counted of a run.
var errNoCounts = errors.New("reading the counts")

// countsTimeout stays below drainAfter: a database that answers nothing must not use up the time
// the stream of an ended pod has.
const countsTimeout = 2 * time.Second

// countBatch is how many samples of the archive are folded before they are written: a run that
// was not counted while it went on would not fit the memory.
const countBatch = 10_000

// tallyOf reads what was counted of a run and folds what the archive holds beyond that, up to
// seq last: a crash between the two writes left it uncounted. live asks for the labels even if
// there is nothing to fold yet.
func (f *follower) tallyOf(ctx context.Context, ref controller.SessionRef, last int64, live bool) (*tally, error) {
	read, cancel := context.WithTimeout(ctx, countsTimeout)
	defer cancel()
	state, counted, err := f.Queue.RunState(read, string(ref.UID), ref.Run)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNoCounts, err)
	}
	t := &tally{state: state, counted: counted, upTo: counted}
	if live || last > counted {
		if err := f.describe(ctx, ref, t); err != nil {
			return nil, err
		}
	}
	if last <= counted {
		return t, nil
	}
	for e, err := range f.Archive.Events(ctx, key(ref), archive.Cursor{Run: int(ref.Run), Seq: counted}) {
		if err != nil {
			return nil, err
		}
		if e.Run != int(ref.Run) {
			break
		}
		if e.Seq != archive.OperatorSeq && e.Seq != archive.RunCompleteSeq {
			var data struct{ Type events.Type }
			_ = json.Unmarshal(e.Data, &data)
			t.fold(e.Seq, data.Type, e.Data)
		}
		if len(t.samples) >= countBatch {
			if err := t.count(ctx, f.Queue); ctx.Err() != nil {
				return nil, ctx.Err()
			} else if err != nil {
				return nil, fmt.Errorf("%w: %w", errNoCounts, err)
			}
		}
	}
	return t, nil
}

// fold adds the event stored under seq, once.
func (t *tally) fold(seq int64, kind events.Type, data json.RawMessage) {
	if !t.known || seq <= t.counted {
		return
	}
	e := events.Event{Type: kind}
	switch kind {
	case events.TurnStarted, events.TurnCompleted, events.TurnFailed, events.TurnInterrupted,
		events.RunClosing, events.RunEnded, events.AgentUsage, events.AgentToolResult, events.UsageReported,
		events.SessionNudged, events.SubagentStarted, events.SessionCompacted:
		// The pod wrote it: what does not fit its field is left out, the rest counts.
		_ = json.Unmarshal(data, &e)
	}
	// Only these are read: parsing every large text twice would slow the follower down.
	e.Type, e.Seq = kind, uint64(seq)
	t.samples = append(t.samples, metrics.Fold(&t.state, t.run, t.servers, t.models, e)...)
	t.upTo = seq
}

// count writes what was folded to the database; on failure it stays for the next try.
func (t *tally) count(ctx context.Context, q Queue) error {
	if t.upTo > t.counted {
		if err := q.CountEvents(ctx, t.run, t.upTo, t.state, t.samples); err != nil {
			return err
		}
		t.counted, t.samples = t.upTo, nil
	}
	t.dropped = false
	return nil
}

// Ended counts what is left of a run and its end.
func (f *follower) Ended(ctx context.Context, ref controller.SessionRef, reason string) error {
	last, _, err := f.Archive.LastSeq(ctx, key(ref), int(ref.Run))
	if err != nil {
		return err
	}
	t, err := f.tallyOf(ctx, ref, last, true)
	if err != nil || !t.known {
		return err
	}
	if err := t.count(ctx, f.Queue); err != nil {
		return err
	}
	return f.Queue.EndRun(ctx, t.run, reason)
}

// Report is what the counted events of a run say.
func (f *follower) Report(ctx context.Context, ref controller.SessionRef) (controller.RunReport, error) {
	out := controller.RunReport{Code: -1}
	last, _, err := f.Archive.LastSeq(ctx, key(ref), int(ref.Run))
	if err != nil {
		return out, err
	}
	t, err := f.tallyOf(ctx, ref, last, false)
	if err != nil {
		return out, err
	}
	if err := t.count(ctx, f.Queue); err != nil {
		return out, err
	}
	out.Seen, out.Completed, out.Open = t.state.Seen, t.state.Completed, t.state.Open
	if t.state.ExitCode != nil {
		out.Code = *t.state.ExitCode
	}
	// Nothing of a turn was heard, though the pod was given something to do.
	if !t.state.Turns {
		messages, err := f.Queue.Messages(ctx, queueRef(ref))
		if err != nil {
			return out, err
		}
		out.Open = slices.ContainsFunc(messages, func(m queue.Message) bool { return m.SentRun == ref.Run && m.Reason == "" })
	}
	return out, nil
}
