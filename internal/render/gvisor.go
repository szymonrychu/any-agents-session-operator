package render

import (
	"cmp"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

const (
	// dirReserved of the agent container holds gVisor and its state.
	dirReserved  = "/aaso"
	dirGVisor    = dirReserved + "/gvisor"
	dirGVisorRun = dirReserved + "/run"

	volGVisor    = "aaso-gvisor"
	volGVisorRun = "aaso-gvisor-run"
)

// sandbox makes the agent container, the first one of pod, run its command inside gVisor.
func (in Input) sandbox(pod *corev1.PodSpec) {
	agent := &pod.Containers[0]
	// The entrypoint of the wrapper image: nothing tells what that of an image is.
	agent.Command = []string{dirGVisor + "/launcher", "/usr/bin/tini", "--", "/usr/local/bin/wrapper"}
	// gVisor makes its own user namespace, which the default profiles refuse.
	agent.SecurityContext.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}
	agent.SecurityContext.AppArmorProfile = &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined}
	// gVisor maps one group only: that of the volumes.
	agent.SecurityContext.RunAsGroup = ptr.To[int64](proxyUID)
	agent.VolumeMounts = append(agent.VolumeMounts,
		readOnly(volGVisor, dirGVisor), corev1.VolumeMount{Name: volGVisorRun, MountPath: dirGVisorRun})
	pod.Volumes = append(pod.Volumes,
		corev1.Volume{Name: volGVisor, VolumeSource: corev1.VolumeSource{
			Image: &corev1.ImageVolumeSource{Reference: cmp.Or(in.Agent.Spec.GVisor.Image, in.GVisorImage)},
		}},
		corev1.Volume{Name: volGVisorRun, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium: corev1.StorageMediumMemory, SizeLimit: ptr.To(resource.MustParse("16Mi")),
		}}})
}
