package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

// +kubebuilder:rbac:groups=any-agents.io,resources=sessions,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=any-agents.io,resources=sessions/status,verbs=update
// +kubebuilder:rbac:groups=any-agents.io,resources=sessions/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=pods;events,verbs=list
// +kubebuilder:rbac:groups="",resources=services,verbs=get
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;create;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=create;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;create
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;create;delete

const (
	// SlotFinalizer holds a deleted Session until its pod is gone and its slot is free.
	SlotFinalizer = "any-agents.io/slot"

	// ConditionAborted ends the current run; conditionStartFailed says it never ran.
	ConditionAborted     = "Aborted"
	ConditionStartFailed = "StartFailed"
	// ConditionInterrupted is True while a cut run waits to be continued, False once the
	// operator gave that up.
	ConditionInterrupted = "Interrupted"
	// reasonRunCut and reasonIdleCut say whether claude was at work when the run was cut.
	reasonRunCut  = "RunCut"
	reasonIdleCut = "IdleCut"

	// ConditionTranscript is False while the last history of a run is not in the archive.
	ConditionTranscript = "TranscriptSaved"
	notSaved            = "the last history was not saved: the next run resumes from older history"
	neverReady          = "the run ended before claude was ready"

	// exitNoSandbox is the code of the launcher and of the runtime for gVisor that did not start.
	exitNoSandbox = 128

	queuedRequeue = 10 * time.Second
	// bootRequeue looks again while claude boots: it may not wait long for its first message.
	bootRequeue     = 300 * time.Millisecond
	startingRequeue = 3 * time.Second
	callTimeout     = 30 * time.Second
	probeTimeout    = 5 * time.Second
	uploadTimeout   = 5 * time.Minute
	drainRequeue    = 200 * time.Millisecond
)

// SessionReconciler runs each Session as a series of Jobs.
type SessionReconciler struct {
	Client client.Client
	// Reader reads past the cache: a stale read would repeat a step.
	Reader      client.Reader
	Dispatcher  Dispatcher
	Transcripts Transcripts
	Wrapper     Wrapper
	// Follower, when set, collects the events and transcript of running pods.
	Follower Follower

	// StartTimeout fails a run that is not Running by then; 0 never does.
	StartTimeout time.Duration
	// StartRetries is how many runs in a row may end before claude is ready; 0 means 8.
	StartRetries int32
	// Workers is how many Sessions reconcile at once.
	Workers int
	// Finalizers are added to every Session next to the slot one.
	Finalizers []string

	OperatorNamespace string
	OperatorLabels    map[string]string
	ProxyImage        string
	// GVisorImage is mounted into the agent container of Agents with gVisor.
	GVisorImage string
	// SessionPullSecret is an image pull secret every session pod gets.
	SessionPullSecret string
	// Gateway serves the MCP servers of the Agents.
	Gateway render.Gateway
	// Chat is the chat port of the API; empty: the chat is off.
	Chat render.Gateway
	// Wake, when set, reconciles the Session of each event; a Dispatcher uses it after it
	// assigned a slot to a waiting one or saw that its Session ended.
	Wake <-chan event.GenericEvent
}

// SetupWithManager registers the controller.
func (r *SessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).Named("session").For(&v1alpha1.Session{}).Owns(&batchv1.Job{}).
		WithOptions(crcontroller.Options{MaxConcurrentReconciles: max(r.Workers, 1)})
	if r.Wake != nil {
		b = b.WatchesRawSource(source.Channel(r.Wake, &handler.EnqueueRequestForObject{}))
	}
	return b.Complete(r)
}

func ref(s *v1alpha1.Session, run int32) SessionRef {
	return SessionRef{Namespace: s.Namespace, Name: s.Name, UID: s.UID, Run: run}
}

// Active reports a phase in which the Session has a run with a pod.
func Active(p v1alpha1.SessionPhase) bool {
	return p == v1alpha1.PhaseStarting || p == v1alpha1.PhaseRunning || p == v1alpha1.PhaseWarm
}

// Over tells from the status alone that a Session is not to run again.
func Over(s *v1alpha1.Session, startRetries int32) bool {
	if s.Status.Phase != v1alpha1.PhaseFinished && s.Status.Phase != v1alpha1.PhaseFailed {
		return false
	}
	if s.Spec.Stop {
		return true
	}
	if meta.IsStatusConditionTrue(s.Status.Conditions, ConditionStartFailed) {
		return s.Status.StartFailures >= startRetries
	}
	return !meta.IsStatusConditionTrue(s.Status.Conditions, ConditionInterrupted)
}

// CrashLimit is how often in a row the Agent lets a Session be continued; found is false for
// an Agent that is gone.
func CrashLimit(ctx context.Context, c client.Client, s *v1alpha1.Session) (limit int32, found bool, err error) {
	var agent v1alpha1.Agent
	err = c.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(s.Spec.AgentRef)}, &agent)
	if err != nil {
		return 0, false, client.IgnoreNotFound(err)
	}
	return ptr.Deref(agent.Spec.MaxCrashRestarts, 3), true, nil
}

func (r *SessionReconciler) startRetries() int32 { return cmp.Or(r.StartRetries, 8) }

// Reconcile moves one Session one step; every step can be repeated.
func (r *SessionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	if err != nil {
		return ctrl.Result{}, err // the error alone schedules the retry
	}
	return result, nil
}

func (r *SessionReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	s := &v1alpha1.Session{}
	if err := r.Reader.Get(ctx, req.NamespacedName, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !s.DeletionTimestamp.IsZero() {
		return r.deleted(ctx, s)
	}
	before := s.DeepCopy()
	added := controllerutil.AddFinalizer(s, SlotFinalizer)
	for _, f := range r.Finalizers {
		added = controllerutil.AddFinalizer(s, f) || added
	}
	if added {
		return ctrl.Result{RequeueAfter: time.Millisecond}, PatchSession(ctx, r.Client, s, before)
	}
	switch {
	case s.Spec.Stop:
		return r.stop(ctx, s)
	case Active(s.Status.Phase) && meta.IsStatusConditionTrue(s.Status.Conditions, ConditionAborted):
		return r.abort(ctx, s)
	case s.Status.Phase == v1alpha1.PhaseStarting:
		return r.starting(ctx, s)
	case s.Status.Phase == v1alpha1.PhaseRunning:
		return r.running(ctx, s)
	case s.Status.Phase == v1alpha1.PhaseWarm:
		return r.warm(ctx, s)
	}
	return r.queued(ctx, s)
}

// deleted ends the pod, then frees whatever the Session holds or waits for. Its objects go
// with their owner.
func (r *SessionReconciler) deleted(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(s, SlotFinalizer) {
		return ctrl.Result{}, nil
	}
	// A message must not be taken while the pod closes.
	unused, err := r.end(ctx, ref(s, s.Status.Run), "removed")
	if err != nil {
		return ctrl.Result{}, err
	}
	if Active(s.Status.Phase) {
		wait, err := r.teardown(ctx, s)
		if wait > 0 || err != nil {
			return ctrl.Result{RequeueAfter: wait}, err
		}
		if err := r.Dispatcher.Released(ctx, ref(s, s.Status.Run)); err != nil {
			return ctrl.Result{}, err
		}
		// Before the cleanup forgets the run.
		if r.Follower != nil && !unused {
			if err := r.Follower.Ended(ctx, ref(s, s.Status.Run), "stopped"); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	if err := r.Dispatcher.Cancel(ctx, ref(s, s.Status.Run)); err != nil {
		return ctrl.Result{}, err
	}
	before := s.DeepCopy()
	controllerutil.RemoveFinalizer(s, SlotFinalizer)
	return ctrl.Result{}, PatchSession(ctx, r.Client, s, before)
}

// end marks the Session ended for good. unused reports that no event had taken it: there is no
// run to count or keep.
func (r *SessionReconciler) end(ctx context.Context, run SessionRef, reason string) (unused bool, err error) {
	unused, err = r.Dispatcher.Unused(ctx, run, reason)
	if err != nil || unused {
		return unused, err
	}
	return false, r.Dispatcher.End(ctx, run, reason)
}

// PatchSession writes what changed of s since before, unless it changed in the cluster too. An
// update would write the whole spec back in other words, 1024Mi as 1Gi, and the spec is immutable.
func PatchSession(ctx context.Context, c client.Client, s, before *v1alpha1.Session) error {
	return c.Patch(ctx, s, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// teardown deletes the Job of the current run with its pod and saves what is left to save. It
// returns how long to wait, 0 once everything of the run is gone.
func (r *SessionReconciler) teardown(ctx context.Context, s *v1alpha1.Session) (time.Duration, error) {
	alive, err := PodsAlive(ctx, r.Reader, s.Namespace, client.MatchingLabels{
		render.LabelSession: s.Name, render.LabelRun: strconv.Itoa(int(s.Status.Run)),
	})
	if err != nil {
		return 0, err
	}
	// A closing pod waits for what it says to be saved, also from an operator that just started.
	if alive && s.Status.Phase == v1alpha1.PhaseRunning {
		r.follow(s)
	}
	job, _, err := r.job(ctx, s)
	if err != nil {
		return 0, err
	}
	if job != nil {
		if job.DeletionTimestamp.IsZero() {
			foreground := client.PropagationPolicy(metav1.DeletePropagationForeground)
			if err := r.Client.Delete(ctx, job, foreground, client.Preconditions{UID: &job.UID}); client.IgnoreNotFound(err) != nil {
				return 0, err
			}
		}
		return startingRequeue, nil
	}
	switch {
	case alive:
		return startingRequeue, nil
	case !r.drained(s):
		return drainRequeue, nil
	}
	_, err = r.cleanup(ctx, s, s.Status.Run)
	return 0, err
}

// PodsAlive reports whether a pod with the labels may still run.
func PodsAlive(ctx context.Context, reader client.Reader, namespace string, labels client.MatchingLabels) (bool, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(namespace), labels); err != nil {
		return false, err
	}
	for _, p := range pods.Items {
		if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
			return true, nil
		}
	}
	return false, nil
}

func (r *SessionReconciler) drained(s *v1alpha1.Session) bool {
	return r.Follower == nil || r.Follower.Drain(ref(s, s.Status.Run))
}

func (r *SessionReconciler) follow(s *v1alpha1.Session) {
	if r.Follower != nil {
		r.Follower.Follow(ref(s, s.Status.Run), s.Status.PodIP)
	}
}

// abort ends the run the Aborted condition names.
func (r *SessionReconciler) abort(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	wait, err := r.teardown(ctx, s)
	if wait > 0 || err != nil {
		return ctrl.Result{RequeueAfter: wait}, err
	}
	message := meta.FindStatusCondition(s.Status.Conditions, ConditionAborted).Message
	return ctrl.Result{}, r.finish(ctx, s, v1alpha1.PhaseFailed, message)
}

// setAbort records why the run has to end; the next reconcile ends it.
func (r *SessionReconciler) setAbort(ctx context.Context, s *v1alpha1.Session, reason, message string) (ctrl.Result, error) {
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: ConditionAborted, Status: metav1.ConditionTrue, Reason: reason, Message: message,
	})
	s.Status.Message = message
	return ctrl.Result{RequeueAfter: time.Millisecond}, r.save(ctx, s)
}

func (r *SessionReconciler) save(ctx context.Context, s *v1alpha1.Session) error {
	s.Status.ObservedGeneration = s.Generation
	return r.Client.Status().Update(ctx, s)
}

func (r *SessionReconciler) queued(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	if Over(s, r.startRetries()) {
		return ctrl.Result{}, nil // the cleanup deletes it
	}
	// Only a Session that never ran: a later run has its own item.
	if s.Status.Run == 0 && (s.Status.Phase == "" || s.Status.Phase == v1alpha1.PhaseQueued) {
		if err := r.Dispatcher.Enqueue(ctx, s); err != nil {
			return ctrl.Result{}, err
		}
	}
	// What a waiting Session waited for may have been removed from the queue.
	_, _, ended, err := r.Dispatcher.Ended(ctx, ref(s, s.Status.Run))
	if err != nil {
		return ctrl.Result{}, err
	}
	if ended {
		if err := r.Dispatcher.Cancel(ctx, ref(s, s.Status.Run+1)); err != nil {
			return ctrl.Result{}, err
		}
		meta.RemoveStatusCondition(&s.Status.Conditions, ConditionInterrupted)
		meta.RemoveStatusCondition(&s.Status.Conditions, ConditionStartFailed)
		s.Status.Phase, s.Status.Message, s.Status.QueuePosition = v1alpha1.PhaseFinished, "removed from the queue", 0
		s.Status.LastActivity = &metav1.Time{Time: time.Now()}
		return ctrl.Result{}, r.save(ctx, s)
	}
	ok, err := r.Dispatcher.Assigned(ctx, ref(s, s.Status.Run+1))
	if err != nil {
		return ctrl.Result{}, err
	}
	if ok {
		// Before the status changes: the patch of the spec reads it anew.
		empty, err := r.take(ctx, s)
		if err != nil {
			return ctrl.Result{}, err
		}
		if c := meta.FindStatusCondition(s.Status.Conditions, ConditionInterrupted); c != nil && c.Status == metav1.ConditionTrue {
			err := r.Dispatcher.Continue(ctx, s, ref(s, s.Status.Run+1), s.Status.Restarts, c.Message, c.Reason == reasonIdleCut)
			if err != nil {
				return ctrl.Result{}, err
			}
		}
		meta.RemoveStatusCondition(&s.Status.Conditions, ConditionInterrupted)
		s.Status.Run++
		s.Status.Phase = v1alpha1.PhaseStarting
		if empty {
			s.Status.Phase = v1alpha1.PhaseWarm
		}
		s.Status.JobName = render.RunName(s.Name, s.UID, s.Status.Run)
		s.Status.PodIP, s.Status.Message, s.Status.QueuePosition = "", "", 0
		// The start timeout counts from here.
		s.Status.LastActivity = &metav1.Time{Time: time.Now()}
		meta.RemoveStatusCondition(&s.Status.Conditions, ConditionAborted)
		meta.RemoveStatusCondition(&s.Status.Conditions, ConditionStartFailed)
		return ctrl.Result{RequeueAfter: time.Millisecond}, r.save(ctx, s)
	}
	switch s.Status.Phase {
	case "":
		s.Status.Phase = v1alpha1.PhaseQueued
		return ctrl.Result{RequeueAfter: queuedRequeue}, r.save(ctx, s)
	case v1alpha1.PhaseQueued:
		return ctrl.Result{RequeueAfter: queuedRequeue}, nil
	}
	return ctrl.Result{}, nil
}

// job returns the Job of the current run, nil when there is none. foreign is set for a Job of
// that name which the Session does not own: it is left alone.
func (r *SessionReconciler) job(ctx context.Context, s *v1alpha1.Session) (job *batchv1.Job, foreign bool, err error) {
	job = &batchv1.Job{}
	err = r.Reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: s.Status.JobName}, job)
	switch {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case !metav1.IsControlledBy(job, s):
		return nil, true, nil
	}
	return job, false, nil
}

func jobEnd(job *batchv1.Job) (v1alpha1.SessionPhase, string) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return v1alpha1.PhaseFinished, ""
		case batchv1.JobFailed:
			return v1alpha1.PhaseFailed, c.Message
		}
	}
	return "", ""
}

// finish records the end of the run, decides what becomes of the Session and frees the slot.
// Every step can be repeated, and the Session may be marked as ended already.
func (r *SessionReconciler) finish(ctx context.Context, s *v1alpha1.Session, phase v1alpha1.SessionPhase, message string) error {
	run := ref(s, s.Status.Run)
	if s.Status.Phase == v1alpha1.PhaseWarm {
		// An unused one is not repaired: the dispatcher deletes it.
		unused, err := r.Dispatcher.Unused(ctx, run, "failed")
		if err != nil || unused {
			return err
		}
		// An event took it just now: the history has to show what it brought.
		if _, err := r.take(ctx, s); err != nil {
			return err
		}
	}
	report := RunReport{Code: -1}
	if r.Follower != nil {
		// Before the phase says so: the next run may only start after it.
		if err := r.Follower.Complete(ctx, run); err != nil {
			return err
		}
		var err error
		if report, err = r.Follower.Report(ctx, run); err != nil {
			return err
		}
	}
	// why is what gVisor said when it did not start.
	var why string
	if report.Code < 0 {
		var err error
		if report.Code, why, err = r.agentEnd(ctx, s); err != nil {
			return err
		}
	}
	// A run is Running once claude was ready; the wrapper may still say that it never was.
	neverRan := report.Code == wrapperclient.ExitBootFailed || report.Code == wrapperclient.ExitNeverStarted
	ready := s.Status.Phase == v1alpha1.PhaseRunning && !neverRan
	endedBy, said, ended, err := r.Dispatcher.Ended(ctx, run)
	if err != nil {
		return err
	}
	// Only the mark says that a run ended as agreed: without it the run was cut, whatever its code.
	mark := ""
	if ended && (endedBy == queue.ReasonIdle || endedBy == queue.ReasonSelfClosed) {
		mark = endedBy
	}
	marked := mark != ""
	// Before the switch: it turns a run that never was ready into a failed one.
	reason := endReason(s, report.Code, ready, mark)
	if reason == queue.ReasonSelfClosed {
		message = said
	}
	lost := false
	if ready {
		s.Status.StartFailures = 0
		if report.Completed {
			s.Status.Restarts = 0
		}
		// Also for a run that was meant to end: what claude recorded does not count as lost.
		if r.Follower != nil {
			if lost, err = r.Follower.Recover(ctx, run, !marked && !s.Spec.Stop); err != nil {
				return err
			}
		}
	}
	over := ended
	switch {
	case s.Spec.Stop || marked:
		over, phase = true, v1alpha1.PhaseFinished
	case !ready:
		failedStart(s)
		over = over || s.Status.StartFailures >= r.startRetries()
		phase = v1alpha1.PhaseFailed
		message = cmp.Or(why, message, neverReady)
	case meta.IsStatusConditionTrue(s.Status.Conditions, ConditionAborted):
		over = true
	default:
		quiet := !report.Open && !lost && report.Code != wrapperclient.ExitInterrupted
		if message, over, err = r.cut(ctx, s, report.Code, quiet, over, endedBy); err != nil {
			return err
		}
	}
	if message == "" {
		message = note(s)
	}
	s.Status.Phase, s.Status.Message, s.Status.PodIP = phase, message, ""
	s.Status.LastActivity = &metav1.Time{Time: time.Now()}
	if r.Follower != nil {
		if err := r.Follower.Ended(ctx, run, reason); err != nil {
			return err
		}
		if err := r.Follower.Record(ctx, s, reason); err != nil {
			return err
		}
	}
	if over {
		end := "failed"
		if s.Spec.Stop {
			end = "stopped"
		}
		if err := r.Dispatcher.End(ctx, run, end); err != nil {
			return err
		}
	}
	// The slot is free once the history has the run.
	if err := r.Dispatcher.Released(ctx, run); err != nil {
		return err
	}
	return r.save(ctx, s)
}

// cut decides about a run the operator did not end: it is continued up to the limit of the
// Agent, else the Session is over. It returns the message of the status.
func (r *SessionReconciler) cut(ctx context.Context, s *v1alpha1.Session, code int, quiet, over bool, endedBy string) (string, bool, error) {
	limit, found, err := CrashLimit(ctx, r.Client, s)
	if err != nil {
		return "", false, err
	}
	why := interruption(code)
	// Nothing crashed where an idle pod was stopped.
	counts := !quiet || code != 0
	condition := metav1.Condition{Type: ConditionInterrupted, Status: metav1.ConditionFalse, Reason: "GivenUp"}
	message := "interrupted: " + why
	switch {
	case !found:
		message += fmt.Sprintf("; not continued, Agent %s is gone", s.Spec.AgentRef)
		over = true
	// Before over: a repeat of the step finds the Session ended by the limit itself.
	case counts && s.Status.Restarts >= limit:
		message += fmt.Sprintf("; not continued after %d restarts in a row, the limit of Agent spec.maxCrashRestarts is %d",
			s.Status.Restarts, limit)
		over = true
	case over:
		message += "; not continued, the Session had already ended: " + endedBy
	default:
		if counts {
			s.Status.Restarts++
		}
		condition.Status, condition.Reason = metav1.ConditionTrue, reasonRunCut
		if quiet {
			condition.Reason = reasonIdleCut
		}
	}
	condition.Message = message
	if condition.Status == metav1.ConditionTrue {
		condition.Message = why
	}
	meta.SetStatusCondition(&s.Status.Conditions, condition)
	return message, over, nil
}

// endReason is why a run ended, as the metrics count it; mark is that of an agreed end.
func endReason(s *v1alpha1.Session, code int, ready bool, mark string) string {
	switch {
	case s.Spec.Stop:
		return "stopped"
	case timedOut(s):
		return "never_started"
	case meta.IsStatusConditionTrue(s.Status.Conditions, ConditionAborted):
		return "aborted"
	case code == wrapperclient.ExitBootFailed:
		return "boot_failed"
	case !ready:
		return "never_started"
	case mark != "":
		return mark
	case code == wrapperclient.ExitClaudeDied:
		return "claude_died"
	case code == wrapperclient.ExitInterrupted:
		return "interrupted"
	}
	return "lost"
}

// timedOut reports a run given up because it was not Running in time.
func timedOut(s *v1alpha1.Session) bool {
	c := meta.FindStatusCondition(s.Status.Conditions, ConditionAborted)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == "StartTimeout"
}

// agentEnd is the exit code of the agent container as the pod of the current run shows it, -1
// when it does not. why is its termination message with exitNoSandbox.
func (r *SessionReconciler) agentEnd(ctx context.Context, s *v1alpha1.Session) (code int, why string, err error) {
	var pods corev1.PodList
	if err := r.Reader.List(ctx, &pods, client.InNamespace(s.Namespace), client.MatchingLabels{"job-name": s.Status.JobName}); err != nil {
		return -1, "", err
	}
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			if t := c.State.Terminated; t != nil && c.Name == "agent" {
				if t.ExitCode == exitNoSandbox {
					// Without gVisor the agent can write it: cut, and only shown.
					why = strings.ToValidUTF8(t.Message[:min(len(t.Message), 1024)], "")
				}
				return int(t.ExitCode), why, nil
			}
		}
	}
	return -1, "", nil
}

// interruption says why a run was cut.
func interruption(code int) string {
	switch code {
	case wrapperclient.ExitClaudeDied:
		return "claude died"
	case wrapperclient.ExitInterrupted:
		return "the pod was stopped during a turn"
	case 0:
		return "the pod was stopped"
	}
	return "the pod was lost"
}

// failedStart counts a run that ended before claude was ready.
func failedStart(s *v1alpha1.Session) {
	s.Status.StartFailures++
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: ConditionStartFailed, Status: metav1.ConditionTrue, Reason: "NeverReady",
	})
}

func (r *SessionReconciler) running(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	job, _, err := r.job(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}
	phase, message := v1alpha1.PhaseFailed, "the Job was deleted"
	if job != nil {
		if phase, message = jobEnd(job); phase == "" {
			r.follow(s)
			return ctrl.Result{}, nil
		}
	} else {
		alive, err := PodsAlive(ctx, r.Reader, s.Namespace, client.MatchingLabels{
			render.LabelSession: s.Name, render.LabelRun: strconv.Itoa(int(s.Status.Run)),
		})
		if err != nil || alive {
			return ctrl.Result{RequeueAfter: startingRequeue}, err
		}
	}
	// The next run resumes from what is saved now.
	if !r.drained(s) {
		return ctrl.Result{RequeueAfter: drainRequeue}, nil
	}
	return ctrl.Result{}, r.finish(ctx, s, phase, message)
}

// overdue reports that the run had its time to start.
func (r *SessionReconciler) overdue(s *v1alpha1.Session) bool {
	return r.StartTimeout > 0 && s.Status.LastActivity != nil && time.Since(s.Status.LastActivity.Time) > r.StartTimeout
}

func (r *SessionReconciler) timeout(ctx context.Context, s *v1alpha1.Session, why string) (ctrl.Result, error) {
	message := fmt.Sprintf("not running after %s", r.StartTimeout)
	if why != "" {
		message += ": " + why
	}
	return r.setAbort(ctx, s, "StartTimeout", message)
}

func (r *SessionReconciler) starting(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	job, foreign, err := r.job(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}
	if foreign {
		return ctrl.Result{}, r.finish(ctx, s, v1alpha1.PhaseFailed, notOurs("Job", s.Status.JobName).Error())
	}
	again := ctrl.Result{RequeueAfter: startingRequeue}
	if r.StartTimeout > 0 {
		again.RequeueAfter = min(startingRequeue, r.StartTimeout/4)
	}
	if job == nil {
		if r.overdue(s) {
			return r.timeout(ctx, s, s.Status.Message)
		}
		err := r.createRun(ctx, s)
		var refused refusal
		if errors.As(err, &refused) {
			return ctrl.Result{}, r.finish(ctx, s, v1alpha1.PhaseFailed, refused.Error())
		}
		return again, err
	}
	if phase, message := jobEnd(job); phase != "" {
		return ctrl.Result{}, r.finish(ctx, s, phase, message)
	}

	var pods corev1.PodList
	if err := r.Reader.List(ctx, &pods, client.InNamespace(s.Namespace), client.MatchingLabels{"job-name": job.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if len(pods.Items) == 0 {
		if r.overdue(s) {
			return r.timeout(ctx, s, "no pod was created")
		}
		return again, nil
	}
	pod := &pods.Items[0]
	ip := pod.Status.PodIP
	call, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	to := wrapperclient.Target{IP: ip, RunID: wrapperclient.RunID(string(s.UID), s.Status.Run)}
	var notReady error
	if ip != "" {
		notReady = r.Wrapper.Ready(call, to)
	}
	// An image that speaks another protocol never gets better.
	if errors.Is(notReady, wrapperclient.ErrViolation) {
		return r.setAbort(ctx, s, "Protocol", notReady.Error())
	}
	if ip == "" || notReady != nil {
		message, err := r.podProblem(ctx, pod)
		if err == nil && r.overdue(s) {
			return r.timeout(ctx, s, message)
		}
		if err != nil || message == s.Status.Message {
			return again, err
		}
		s.Status.Message = message
		return again, r.save(ctx, s)
	}
	if s.Status.Phase == v1alpha1.PhaseWarm {
		s.Status.PodIP, s.Status.Message = ip, ""
		return ctrl.Result{RequeueAfter: warmRequeue}, r.save(ctx, s)
	}
	id, err := r.startClaude(ctx, s, to)
	var refused *wrapperclient.Error
	if errors.As(err, &refused) && refused.Permanent() {
		return r.setAbort(ctx, s, "Refused", refused.Error())
	}
	if (err != nil || id == "") && r.overdue(s) {
		why := "the wrapper did not start claude"
		if err != nil {
			why = err.Error()
		}
		return r.timeout(ctx, s, why)
	}
	if err != nil {
		return again, err
	}
	if id == "" {
		return ctrl.Result{RequeueAfter: bootRequeue}, nil
	}
	s.Status.Phase, s.Status.PodIP, s.Status.ClaudeSessionID, s.Status.Message = v1alpha1.PhaseRunning, ip, id, note(s)
	s.Status.LastActivity = &metav1.Time{Time: time.Now()}
	if err := r.save(ctx, s); err != nil {
		return ctrl.Result{}, err
	}
	r.follow(s)
	return ctrl.Result{}, nil
}

// startClaude boots claude once, resuming the saved conversation, and returns its id once it
// is ready for messages; "" means not yet.
func (r *SessionReconciler) startClaude(ctx context.Context, s *v1alpha1.Session, to wrapperclient.Target) (string, error) {
	call, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	state, err := r.Wrapper.State(call, to)
	switch {
	case err != nil, state.State == "exiting":
		return "", err
	case state.ReadyOnce:
		return state.ClaudeSessionID, nil
	case state.State != "waiting":
		return "", nil
	}
	resume := ""
	if s.Status.Run > 1 {
		upload, cancel := context.WithTimeout(ctx, uploadTimeout)
		defer cancel()
		transcript, id, err := r.Transcripts.Get(upload, ref(s, s.Status.Run))
		switch {
		case err == nil:
			defer func() { _ = transcript.Close() }()
			if err := r.Wrapper.PutTranscript(upload, to, id, transcript); err != nil {
				return "", err
			}
			resume = id
		case !errors.Is(err, ErrNoTranscript):
			return "", err
		}
	}
	_, err = r.Wrapper.Start(call, to, resume)
	return "", err
}

// note is what the status keeps saying of a Session.
func note(s *v1alpha1.Session) string {
	if meta.IsStatusConditionFalse(s.Status.Conditions, ConditionTranscript) {
		return notSaved
	}
	return ""
}

// podProblem is why a pod is not up: what the scheduler or its containers say and its last
// warning.
func (r *SessionReconciler) podProblem(ctx context.Context, pod *corev1.Pod) (string, error) {
	message := ""
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Message != "" {
			message = c.Reason + ": " + c.Message
		}
	}
	for _, c := range append(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses...) {
		if w := c.State.Waiting; w != nil && w.Message != "" {
			message = c.Name + ": " + w.Reason + ": " + w.Message
		}
	}
	var events corev1.EventList
	if err := r.Reader.List(ctx, &events, client.InNamespace(pod.Namespace),
		client.MatchingFields{"involvedObject.name": pod.Name}); err != nil {
		return "", err
	}
	var last time.Time
	for _, e := range events.Items {
		// These name nothing and would hide the warning that names the image.
		if e.Message == "Error: ErrImagePull" || e.Message == "Error: ImagePullBackOff" {
			continue
		}
		if at := e.LastTimestamp.Time; e.Type == corev1.EventTypeWarning && !at.Before(last) {
			last, message = at, e.Reason+": "+e.Message
		}
	}
	return message, nil
}

// refusal is an error that repeating does not fix.
type refusal struct{ error }

// createRun removes what the last run left and creates the objects of this one, the Job last.
// Without a Job no pod exists, so the objects, the CA with them, can be made anew.
func (r *SessionReconciler) createRun(ctx context.Context, s *v1alpha1.Session) error {
	// A foreign object among those of the last run is none of this run's business.
	var other refusal
	if _, err := r.cleanup(ctx, s, s.Status.Run-1); err != nil {
		return err
	}
	foreign, err := r.cleanup(ctx, s, s.Status.Run)
	if err != nil {
		return err
	}
	if errors.As(foreign, &other) {
		return other
	}
	in, err := r.input(ctx, s)
	if err != nil {
		return err
	}
	out, err := render.Run(in)
	if err != nil {
		return refusal{err}
	}
	if s.Status.Phase == v1alpha1.PhaseWarm {
		metav1.SetMetaDataAnnotation(&out.Job.ObjectMeta, render.AnnotationRevision, out.Revision())
	}
	var objects []client.Object
	for _, pvc := range out.PVCs {
		objects = append(objects, pvc)
	}
	objects = append(objects, out.CASecret)
	if out.KeySecret != nil {
		objects = append(objects, out.KeySecret)
	}
	objects = append(objects, out.CACert, out.ProxyConfig, out.AgentConfig, out.Policy, out.Job)
	for _, o := range objects {
		err := r.Client.Create(ctx, o)
		// A Secret is not ours to read: the error sends the next pass to delete and make it anew.
		if _, secret := o.(*corev1.Secret); !secret && apierrors.IsAlreadyExists(err) {
			err = r.adopt(ctx, s, o)
		}
		if err != nil {
			return refused(err)
		}
	}
	return nil
}

// adopt takes an object that is already there as made, if it is the Session's.
func (r *SessionReconciler) adopt(ctx context.Context, s *v1alpha1.Session, o client.Object) error {
	have := o.DeepCopyObject().(client.Object)
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(o), have); err != nil {
		return err
	}
	if !metav1.IsControlledBy(have, s) {
		return notOurs(kind(o), o.GetName())
	}
	return nil
}

func kind(o client.Object) string {
	if u, ok := o.(*unstructured.Unstructured); ok {
		return u.GetKind()
	}
	_, name, _ := strings.Cut(fmt.Sprintf("%T", o), ".")
	return name
}

func notOurs(kind, name string) error {
	return refusal{fmt.Errorf("%s %s exists and is not of this Session", kind, name)}
}

func refused(err error) error {
	if apierrors.IsInvalid(err) {
		return refusal{err}
	}
	return err
}

// cleanup deletes the objects of a run that the Session owns; PVCs stay. foreign names one of
// them that it does not own. The CA and key Secrets are deleted by name, unread: their names
// carry the Session UID, so they are this Session's.
func (r *SessionReconciler) cleanup(ctx context.Context, s *v1alpha1.Session, run int32) (foreign, err error) {
	if run < 1 {
		return nil, nil
	}
	name := render.RunName(s.Name, s.UID, run)
	meta := func(suffix string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name + suffix, Namespace: s.Namespace}
	}
	policy := &unstructured.Unstructured{}
	policy.SetGroupVersionKind(render.PolicyGVK)
	policy.SetNamespace(s.Namespace)
	policy.SetName(name)
	for _, o := range []client.Object{
		&batchv1.Job{ObjectMeta: meta("")},
		policy,
		&corev1.ConfigMap{ObjectMeta: meta(render.SuffixProxyConfig)},
		&corev1.ConfigMap{ObjectMeta: meta(render.SuffixAgentConfig)},
		&corev1.ConfigMap{ObjectMeta: meta(render.SuffixCACert)},
	} {
		if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return foreign, err
		}
		if !metav1.IsControlledBy(o, s) {
			foreign = notOurs(kind(o), o.GetName())
			continue
		}
		uid := o.GetUID()
		err := r.Client.Delete(ctx, o, client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &uid})
		if client.IgnoreNotFound(err) != nil {
			return foreign, err
		}
	}
	for _, suffix := range []string{render.SuffixCASecret, render.SuffixMCPKey} {
		if err := r.Client.Delete(ctx, &corev1.Secret{ObjectMeta: meta(suffix)}); client.IgnoreNotFound(err) != nil {
			return foreign, err
		}
	}
	return foreign, nil
}

// input reads what render needs.
func (r *SessionReconciler) input(ctx context.Context, s *v1alpha1.Session) (render.Input, error) {
	in := render.Input{
		Session: s, Agent: &v1alpha1.Agent{}, Run: s.Status.Run, Services: map[string]render.Service{},
		OperatorNamespace: r.OperatorNamespace, OperatorLabels: r.OperatorLabels, ProxyImage: r.ProxyImage, PullSecret: r.SessionPullSecret,
		GVisorImage: r.GVisorImage,
		Gateway:     r.Gateway,
		Chat:        r.Chat,
	}
	get := func(name v1alpha1.ObjectName, o client.Object) error {
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: string(name)}, o)
		if apierrors.IsNotFound(err) {
			return refusal{err}
		}
		return err
	}
	if err := get(s.Spec.AgentRef, in.Agent); err != nil {
		return in, err
	}
	// Without a reference render.Run says that one is required.
	if ref := in.Agent.Spec.AuthRef; ref != "" {
		in.Auth = &v1alpha1.AgentAuth{}
		if err := get(ref, in.Auth); err != nil {
			return in, err
		}
	}
	for _, ref := range in.Agent.Spec.McpServerRefs {
		o := &v1alpha1.AgentMcpServer{}
		if err := get(ref.Name, o); err != nil {
			return in, err
		}
		in.MCPServers = append(in.MCPServers, o)
	}
	// Only that they are there: the chat port reads them itself.
	for _, ref := range s.Spec.ChatRefs {
		if err := get(ref.Name, &v1alpha1.AgentsChat{}); err != nil {
			return in, err
		}
	}
	for _, name := range in.Agent.Spec.EgressRefs {
		o := &v1alpha1.AgentHttpEgress{}
		if err := get(name, o); err != nil {
			return in, err
		}
		in.Egresses = append(in.Egresses, o)
	}
	hosts, err := render.ClusterHosts(in.Auth, in.Egresses)
	if err != nil {
		return in, refusal{err}
	}
	for _, h := range hosts {
		svc, err := r.service(ctx, h)
		if apierrors.IsNotFound(err) {
			return in, refusal{err}
		}
		if err != nil {
			return in, err
		}
		in.Services[h.Key()] = svc
	}
	return in, nil
}

func (r *SessionReconciler) service(ctx context.Context, h render.ClusterHost) (render.Service, error) {
	svc := &corev1.Service{}
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: h.Namespace, Name: h.Name}, svc); err != nil {
		return render.Service{}, err
	}
	for _, p := range svc.Spec.Ports {
		if p.Port != h.Port {
			continue
		}
		target := p.TargetPort
		if target == (intstr.IntOrString{}) {
			target = intstr.FromInt32(p.Port)
		}
		return render.Service{Namespace: h.Namespace, Selector: svc.Spec.Selector, TargetPort: target}, nil
	}
	return render.Service{}, refusal{fmt.Errorf("service %s/%s has no port %d", h.Namespace, h.Name, h.Port)}
}

// stop ends the run with its pod, then releases the slot.
func (r *SessionReconciler) stop(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	// At once: a message must not be taken while the pod closes.
	if _, err := r.end(ctx, ref(s, s.Status.Run), "stopped"); err != nil {
		return ctrl.Result{}, err
	}
	if !Active(s.Status.Phase) {
		if err := r.Dispatcher.Cancel(ctx, ref(s, s.Status.Run+1)); err != nil {
			return ctrl.Result{}, err
		}
		if s.Status.Phase != "" && s.Status.Phase != v1alpha1.PhaseQueued {
			return ctrl.Result{}, nil
		}
		s.Status.Phase, s.Status.Message, s.Status.QueuePosition = v1alpha1.PhaseFinished, "stopped", 0
		s.Status.LastActivity = &metav1.Time{Time: time.Now()}
		return ctrl.Result{}, r.save(ctx, s)
	}
	wait, err := r.teardown(ctx, s)
	if wait > 0 || err != nil {
		return ctrl.Result{RequeueAfter: wait}, err
	}
	return ctrl.Result{}, r.finish(ctx, s, v1alpha1.PhaseFinished, "stopped")
}
