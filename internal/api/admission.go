package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

const (
	// maxReview is the largest request controller-runtime reads.
	maxReview = 7 << 20
	// maxReviews bounds what the reviews in work may declare together: the port is open to every pod.
	maxReviews = 32 << 20
	// maxLookups bounds the reviews that read from the API server at once: one deletion lists all
	// Sessions of a namespace, prompts included.
	maxLookups = 4
	// lookupWait is below the 10 s the API server waits, so that who waited too long reads why.
	lookupWait = 5 * time.Second
)

// AdmissionHandler answers the API server: a Session is not created while something it needs is
// missing, what a Session uses is not deleted, and monitoring that a pool relies on stays on.
func (s *Server) AdmissionHandler() http.Handler {
	lookups := make(chan struct{}, maxLookups)
	review := &admission.Webhook{Handler: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
		wait, cancel := context.WithTimeout(ctx, lookupWait)
		defer cancel()
		select {
		case lookups <- struct{}{}:
			defer func() { <-lookups }()
			return s.admit(ctx, req)
		case <-wait.Done():
			// An answer, not an error of the webhook: nothing passes that was not checked.
			return admission.Errored(http.StatusServiceUnavailable,
				errors.New("not checked: the session operator has too many requests to check, try again"))
		}
	})}
	bodies := newBudget[struct{}](maxReviews, 0)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := r.ContentLength
		if size < 0 || size > maxReview {
			size = maxReview
		}
		release, ok := bodies.take(struct{}{}, size)
		if !ok {
			failWith(w, r, errBusy)
			return
		}
		defer release()
		review.ServeHTTP(w, r)
	})
}

func (s *Server) admit(ctx context.Context, req admission.Request) admission.Response {
	var refusal string
	var err error
	switch req.Operation {
	case admissionv1.Create:
		var session v1alpha1.Session
		if err = json.Unmarshal(req.Object.Raw, &session); err == nil {
			refusal, err = controller.Missing(ctx, s.Reader, req.Namespace, session.Spec)
		}
	case admissionv1.Delete:
		// A deletecollection gives no name in the request.
		var old metav1.PartialObjectMetadata
		if err = json.Unmarshal(req.OldObject.Raw, &old); err == nil {
			refusal, err = controller.UsedBy(ctx, s.Reader, req.Kind.Kind, req.Namespace, old.Name)
		}
	case admissionv1.Update:
		// The only kind sent here on a change.
		if req.Kind.Kind == "AgentAuth" {
			var before, after v1alpha1.AgentAuth
			if err = errors.Join(json.Unmarshal(req.OldObject.Raw, &before), json.Unmarshal(req.Object.Raw, &after)); err == nil {
				refusal, err = controller.LimitsBroken(ctx, s.Reader, &before, &after)
			}
		}
	}
	switch {
	case err != nil:
		return admission.Errored(http.StatusInternalServerError, err)
	case refusal != "":
		return admission.Denied(refusal)
	}
	return admission.Allowed("")
}
