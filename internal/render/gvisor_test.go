package render_test

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

func TestGVisorChangesOnlyTheAgentContainer(t *testing.T) {
	in := goldenInput()
	spec := &in.Agent.Spec
	spec.Volumes = []corev1.Volume{
		{Name: "files", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "files"}}}},
		{Name: "keys", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "keys"}}},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "tools", VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "tools:1"}}},
	}
	spec.VolumeMounts = []corev1.VolumeMount{
		{Name: "files", MountPath: "/usr/local/bin/tool", SubPath: "tool"},
		{Name: "keys", MountPath: "/keys", ReadOnly: true},
		{Name: "tmp", MountPath: "/tmp"},
		{Name: "tools", MountPath: "/tools", ReadOnly: true},
	}
	spec.Harness.SecurityContext = &corev1.SecurityContext{RunAsGroup: ptr.To[int64](1000)}
	in.Session.Spec.VolumeClaimTemplates = []v1alpha1.VolumeClaimTemplate{claimTemplate("data")}
	in.Session.Spec.VolumeMounts = []corev1.VolumeMount{{Name: "data", MountPath: "/data", SubPath: "s", ReadOnly: true}}
	in.GVisorImage = "gvisor:1"

	old := mustRender(t, in).Job.Spec.Template.Spec
	spec.GVisor.Enabled = true
	got := mustRender(t, in).Job.Spec.Template.Spec

	agent, was := &got.Containers[0], old.Containers[0]
	same(t, "mounts", agent.VolumeMounts, append(slices.Clone(was.VolumeMounts),
		corev1.VolumeMount{Name: "aaso-gvisor", MountPath: "/aaso/gvisor", ReadOnly: true},
		corev1.VolumeMount{Name: "aaso-gvisor-run", MountPath: "/aaso/run"}))
	same(t, "volumes", got.Volumes[len(old.Volumes):], []corev1.Volume{
		{Name: "aaso-gvisor", VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: "gvisor:1"}}},
		{Name: "aaso-gvisor-run", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium: corev1.StorageMediumMemory, SizeLimit: ptr.To(resource.MustParse("16Mi"))}}},
	})
	same(t, "command", agent.Command, []string{"/aaso/gvisor/launcher", "/usr/bin/tini", "--", "/usr/local/bin/wrapper"})
	sc := was.SecurityContext.DeepCopy()
	sc.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}
	sc.AppArmorProfile = &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined}
	sc.RunAsGroup = ptr.To[int64](65531)
	same(t, "securityContext", agent.SecurityContext, sc)

	agent.Command, agent.SecurityContext, agent.VolumeMounts = was.Command, was.SecurityContext, was.VolumeMounts
	got.Volumes = got.Volumes[:len(old.Volumes)]
	same(t, "the rest of the pod", got, old)

	spec.GVisor.Image = "own:1"
	volumes := mustRender(t, in).Job.Spec.Template.Spec.Volumes
	same(t, "own image", volumes[len(volumes)-2].Image.Reference, "own:1")
}
