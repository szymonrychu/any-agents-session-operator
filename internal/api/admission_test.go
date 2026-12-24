package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/internal/api"
)

// heldReader answers no lookup until it is let go.
type heldReader struct {
	client.Reader
	entered chan struct{}
	release chan struct{}
}

func (r heldReader) List(ctx context.Context, _ client.ObjectList, _ ...client.ListOption) error {
	r.entered <- struct{}{}
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestAFloodOfReviewsWaitsAndIsRefused(t *testing.T) {
	reader := heldReader{entered: make(chan struct{}, 8), release: make(chan struct{})}
	handler := (&api.Server{Reader: reader}).AdmissionHandler()
	ask := func(ctx context.Context) admissionv1.AdmissionReview {
		body := `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"u","operation":"DELETE",` +
			`"kind":{"kind":"Agent"},"namespace":"n","oldObject":{"metadata":{"name":"a"}}}}`
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		var review admissionv1.AdmissionReview
		if err := json.Unmarshal(w.Body.Bytes(), &review); err != nil || review.Response == nil {
			t.Errorf("%d %s", w.Code, w.Body)
			review.Response = &admissionv1.AdmissionResponse{}
		}
		return review
	}
	var held sync.WaitGroup
	for range 4 {
		held.Go(func() {
			if got := ask(t.Context()); !got.Response.Allowed {
				t.Errorf("%+v", got.Response.Result)
			}
		})
	}
	for range 4 {
		<-reader.entered
	}
	short, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	got := ask(short)
	if got.Response.Allowed || got.Response.Result == nil || !strings.Contains(got.Response.Result.Message, "not checked") {
		t.Errorf("a review that could not be checked: %+v", got.Response)
	}
	if len(reader.entered) != 0 {
		t.Error("a fifth lookup ran")
	}
	close(reader.release)
	held.Wait()
}
