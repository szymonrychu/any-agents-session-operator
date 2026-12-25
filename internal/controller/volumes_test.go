package controller_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

func claimTemplate(name string) v1alpha1.VolumeClaimTemplate {
	return v1alpha1.VolumeClaimTemplate{
		Metadata: v1alpha1.VolumeClaimMetadata{Name: name},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}
}

func TestVolumesOfAPool(t *testing.T) {
	w := newWorld(t)
	pool := func(name string, template v1alpha1.VolumeClaimTemplate) *v1alpha1.SessionPool {
		return &v1alpha1.SessionPool{ObjectMeta: w.meta(name), Spec: v1alpha1.SessionPoolSpec{AgentRef: "a", MaxSessions: 1,
			VolumeClaimTemplates: []v1alpha1.VolumeClaimTemplate{template},
			VolumeMounts:         []corev1.VolumeMount{{Name: "work", MountPath: "/work"}}}}
	}
	noModes, noSize := claimTemplate("work"), claimTemplate("work")
	noModes.Spec.AccessModes, noSize.Spec.Resources = nil, corev1.VolumeResourceRequirements{}
	for message, template := range map[string]v1alpha1.VolumeClaimTemplate{
		"spec.accessModes is required":                noModes,
		"spec.resources.requests.storage is required": noSize,
	} {
		err := k8s.Create(context.Background(), pool("q", template), client.DryRunAll)
		if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), message) {
			t.Errorf("%s: %v", message, err)
		}
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{w.ns: {}}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	must(t, err)
	must(t, controller.SetupConditions(mgr, map[string]string{"app": "operator"}, false))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		must(t, <-done)
	}()

	w.create(pool("p", claimTemplate("other")))
	accepted := func(status metav1.ConditionStatus, message string) {
		t.Helper()
		eventually(t, "the pool "+string(status)+" "+message, func() bool {
			p := &v1alpha1.SessionPool{}
			if w.get("p", p) != nil {
				return false
			}
			c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionAccepted)
			return c != nil && c.Status == status && c.Message == message
		})
	}
	accepted(metav1.ConditionFalse, "volumeMounts[0].name: work is not in volumeClaimTemplates")

	p := &v1alpha1.SessionPool{}
	must(t, w.get("p", p))
	before := client.MergeFrom(p.DeepCopy())
	p.Spec.VolumeClaimTemplates = []v1alpha1.VolumeClaimTemplate{claimTemplate("work")}
	must(t, k8s.Patch(context.Background(), p, before))
	accepted(metav1.ConditionTrue, "")
}

// byHand is a Session in the words of its author: Go would write the size back as 1Gi and leave
// out readOnly, and the spec is immutable.
func byHand(ns string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.GroupVersion.String(), "kind": "Session",
		"metadata": map[string]any{"name": "s", "namespace": ns},
		"spec": map[string]any{
			"agentRef": "a",
			"volumeClaimTemplates": []any{map[string]any{
				"metadata": map[string]any{"name": "work"},
				"spec": map[string]any{
					"accessModes": []any{"ReadWriteOnce"},
					"resources":   map[string]any{"requests": map[string]any{"storage": "1024Mi"}},
				},
			}},
			"volumeMounts": []any{map[string]any{"name": "work", "mountPath": "/work", "readOnly": false}},
		},
	}}
}

func TestASessionAsWrittenByHand(t *testing.T) {
	w := newWorld(t)
	w.create(byHand(w.ns))
	w.slots.grant("s-1")
	w.reconcile("s")
	if got := w.session("s").Finalizers; !slices.Contains(got, controller.SlotFinalizer) {
		t.Errorf("finalizers %v", got)
	}
	if got := w.jobs(); !slices.Equal(got, []string{"s-1"}) {
		t.Fatalf("jobs %v", got)
	}

	// Holds the Session, so that it can be read after it lost the slot finalizer.
	s := w.session("s")
	before := client.MergeFrom(s.DeepCopy())
	s.Finalizers = append(s.Finalizers, "test/hold")
	must(t, k8s.Patch(context.Background(), s, before))
	must(t, k8s.Delete(context.Background(), s))
	w.reconcile("s")
	job := &batchv1.Job{}
	must(t, w.get("s-1", job))
	job.Finalizers = nil // the garbage collector's part
	must(t, k8s.Update(context.Background(), job))
	w.reconcile("s")
	if got := w.session("s").Finalizers; !slices.Equal(got, []string{"test/hold"}) {
		t.Errorf("finalizers %v", got)
	}
}
