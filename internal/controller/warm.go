package controller

import (
	"context"
	"errors"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

const (
	warmRequeue = 10 * time.Second
	// warmAge is how long an empty Session is kept: the certificate of its pod is valid for 7
	// days, and the run of the event that takes it has to fit in.
	warmAge = 24 * time.Hour
)

// take asks whether an event took the Session and, of one that did, writes what the event
// brought into the spec.
func (r *SessionReconciler) take(ctx context.Context, s *v1alpha1.Session) (empty bool, err error) {
	before := s.DeepCopy()
	empty, err = r.Dispatcher.Event(ctx, s)
	// Labels and priority may only be written together with the prompt.
	if err != nil || s.Spec.Prompt == before.Spec.Prompt {
		return empty, err
	}
	return empty, PatchSession(ctx, r.Client, s, before)
}

// warm keeps the pod of an empty Session until an event takes it.
func (r *SessionReconciler) warm(ctx context.Context, s *v1alpha1.Session) (ctrl.Result, error) {
	empty, err := r.take(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}
	job, foreign, err := r.job(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}
	var phase v1alpha1.SessionPhase
	var message string
	if job != nil {
		phase, message = jobEnd(job)
	}
	// An empty one that failed ends as failed, whatever else changed meanwhile.
	if empty && phase != "" {
		return ctrl.Result{}, r.finish(ctx, s, phase, message)
	}
	// A Job that is going away is that of an outdated one taken by an event.
	leaving := job != nil && !job.DeletionTimestamp.IsZero()
	if empty && leaving {
		return ctrl.Result{RequeueAfter: startingRequeue}, nil
	}
	stale := leaving
	if !stale && !foreign {
		if stale, err = r.outdated(ctx, s, job); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !empty {
		if stale {
			// The phase stays until the old pod is gone, so it is never started.
			wait, err := r.teardown(ctx, s)
			if wait > 0 || err != nil {
				return ctrl.Result{RequeueAfter: wait}, err
			}
		}
		s.Status.Phase, s.Status.PodIP, s.Status.Message = v1alpha1.PhaseStarting, "", ""
		// The start timeout counts again from here.
		s.Status.LastActivity = &metav1.Time{Time: time.Now()}
		return ctrl.Result{RequeueAfter: time.Millisecond}, r.save(ctx, s)
	}
	if stale {
		unused, err := r.Dispatcher.Unused(ctx, ref(s, s.Status.Run), "replaced")
		if !unused {
			return ctrl.Result{RequeueAfter: time.Millisecond}, err
		}
		return ctrl.Result{RequeueAfter: warmRequeue}, err
	}
	if s.Status.PodIP == "" {
		return r.starting(ctx, s)
	}
	// The pod is not probed: one slow answer must not end it.
	if job == nil {
		alive, err := PodsAlive(ctx, r.Reader, s.Namespace, client.MatchingLabels{"job-name": s.Status.JobName})
		if err != nil || alive {
			return ctrl.Result{RequeueAfter: startingRequeue}, err
		}
		return ctrl.Result{}, r.finish(ctx, s, v1alpha1.PhaseFailed, "the Job was deleted")
	}
	return ctrl.Result{RequeueAfter: warmRequeue}, nil
}

// outdated reports that the Session is too old, or that the pod of job is not what would be
// made now.
func (r *SessionReconciler) outdated(ctx context.Context, s *v1alpha1.Session, job *batchv1.Job) (bool, error) {
	if at := s.Status.LastActivity; at != nil && time.Since(at.Time) > warmAge {
		return true, nil
	}
	// Without a Job, createRun says what is refused, and the pool pauses after that.
	if job == nil {
		return false, nil
	}
	in, err := r.input(ctx, s)
	var refused refusal
	switch {
	case errors.As(err, &refused):
		return true, nil
	case err != nil:
		return false, err
	}
	out, err := render.Run(in)
	if err != nil {
		return true, nil
	}
	return job.Annotations[render.AnnotationRevision] != out.Revision(), nil
}
