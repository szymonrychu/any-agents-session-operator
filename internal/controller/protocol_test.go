package controller_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

func TestAnOldWrapperImageFailsTheRunWithAReason(t *testing.T) {
	// The wrapper of 0.2.0 names its run and no protocol.
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Aaso-Run", r.Header.Get("X-Aaso-Run"))
	}))
	t.Cleanup(old.Close)
	w := newWorld(t)
	w.rec.StartTimeout = time.Hour
	w.rec.Wrapper = &wrapperclient.Client{HTTP: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, old.Listener.Addr().String())
		},
	}}}
	w.newSession("s")
	w.slots.grant("s-1")
	w.reconcile("s")
	w.runPod("s-1")
	w.reconcile("s")

	// The parts of the garbage collector and the kubelet.
	job := &batchv1.Job{}
	must(t, w.get("s-1", job))
	job.Finalizers = nil
	must(t, k8s.Update(context.Background(), job))
	must(t, k8s.DeleteAllOf(context.Background(), &corev1.Pod{}, client.InNamespace(w.ns), client.GracePeriodSeconds(0)))
	w.reconcile("s")

	got := w.session("s").Status
	if got.Phase != v1alpha1.PhaseFailed || !strings.Contains(got.Message, "spec.harness.image") {
		t.Fatalf("%+v", got)
	}
}
