package api

import (
	"context"
	"encoding/json"
	"net/http"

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
)

// AdmissionHandler answers the API server: a Session is not created while something it needs is
// missing, and what a Session uses is not deleted.
func (s *Server) AdmissionHandler() http.Handler {
	review := &admission.Webhook{Handler: admission.HandlerFunc(s.admit)}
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
	}
	switch {
	case err != nil:
		return admission.Errored(http.StatusInternalServerError, err)
	case refusal != "":
		return admission.Denied(refusal)
	}
	return admission.Allowed("")
}
