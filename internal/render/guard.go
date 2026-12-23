package render

import (
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// operatorPaths of the agent container hold what the sandbox relies on.
var operatorPaths = []string{dirManaged, dirAgent, dirCACert, "/usr/local/bin/wrapper"}

// annotationPrefixes are the pod annotations an Agent may set. Annotations select AppArmor and
// seccomp profiles, extra networks and injected sidecars, so only those known to change nothing
// about the isolation of the pod pass.
var annotationPrefixes = []string{"prometheus.io/", "checksum/", "cluster-autoscaler.kubernetes.io/", "karpenter.sh/"}

var operatorVolumes = []string{volProxyConfig, volCA, volCACert, volAgentConfig, volManaged, volWorkspace, volHome}

func reservedVolume(name string) bool {
	return slices.Contains(operatorVolumes, name) || strings.HasPrefix(name, volCred) || strings.HasPrefix(name, volMount)
}

func within(p, dir string) bool {
	return p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}

func checkMountPath(field, p string) error {
	if !path.IsAbs(p) || path.Clean(p) != p {
		return fmt.Errorf("%s: %q must be a clean absolute path", field, p)
	}
	for _, own := range operatorPaths {
		if within(p, own) || within(own, p) {
			return fmt.Errorf("%s: %q would shadow %s of the operator", field, p, own)
		}
	}
	return nil
}

// ValidateAgent refuses pod fields and environment that would weaken the sandbox.
func ValidateAgent(spec v1alpha1.AgentSpec, operatorLabels map[string]string) error {
	for i, e := range spec.Env {
		if reservedEnv(e.Name) {
			return fmt.Errorf("env[%d].name: %s is set by the operator", i, e.Name)
		}
	}
	if _, err := managedSettings(spec.ClaudeSettings); err != nil {
		return err
	}
	p := spec.Pod
	for field, set := range map[string]bool{
		"hostNetwork": p.HostNetwork, "hostPID": p.HostPID, "hostIPC": p.HostIPC,
		"shareProcessNamespace": p.ShareProcessNamespace,
	} {
		if set {
			return fmt.Errorf("pod.%s: not allowed", field)
		}
	}
	if err := checkSecurityContext(p.SecurityContext); err != nil {
		return err
	}
	if err := checkPodSecurityContext(p.PodSecurityContext); err != nil {
		return err
	}
	for k := range p.Annotations {
		if !slices.ContainsFunc(annotationPrefixes, func(prefix string) bool { return strings.HasPrefix(k, prefix) }) {
			return fmt.Errorf("pod.annotations: %s is not allowed, only %s", k, strings.Join(annotationPrefixes, " "))
		}
	}
	var volumes []string
	for i, v := range p.Volumes {
		if v.HostPath != nil {
			return fmt.Errorf("pod.volumes[%d].hostPath: not allowed", i)
		}
		if v.Projected != nil && slices.ContainsFunc(v.Projected.Sources, func(s corev1.VolumeProjection) bool { return s.ServiceAccountToken != nil }) {
			return fmt.Errorf("pod.volumes[%d].projected.serviceAccountToken: not allowed", i)
		}
		if reservedVolume(v.Name) {
			return fmt.Errorf("pod.volumes[%d].name: %s is a volume of the operator", i, v.Name)
		}
		volumes = append(volumes, v.Name)
	}
	for i, m := range p.VolumeMounts {
		if !slices.Contains(volumes, m.Name) {
			return fmt.Errorf("pod.volumeMounts[%d].name: %s is not in pod.volumes", i, m.Name)
		}
		if err := checkMountPath(fmt.Sprintf("pod.volumeMounts[%d].mountPath", i), m.MountPath); err != nil {
			return err
		}
	}
	// A pod with the operator's labels would pass the ingress rule of other sessions.
	matches := 0
	for k, v := range operatorLabels {
		if p.Labels[k] == v {
			matches++
		}
	}
	if matches > 0 && matches == len(operatorLabels) {
		return fmt.Errorf("pod.labels: these are the labels of the operator")
	}
	return nil
}

func ownID(id *int64) bool { return id != nil && (*id == 0 || *id == proxyUID) }

func checkSecurityContext(c *corev1.SecurityContext) error {
	if c == nil {
		return nil
	}
	field := ""
	switch {
	case ownID(c.RunAsUser):
		field = "runAsUser"
	case c.RunAsGroup != nil && *c.RunAsGroup == proxyUID:
		field = "runAsGroup"
	case c.RunAsNonRoot != nil && !*c.RunAsNonRoot:
		field = "runAsNonRoot"
	case c.Privileged != nil && *c.Privileged:
		field = "privileged"
	case c.Capabilities != nil && len(c.Capabilities.Add) > 0:
		field = "capabilities.add"
	case c.AllowPrivilegeEscalation != nil && *c.AllowPrivilegeEscalation:
		field = "allowPrivilegeEscalation"
	case c.ProcMount != nil && *c.ProcMount != corev1.DefaultProcMount:
		field = "procMount"
	case c.SeccompProfile != nil && c.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined:
		field = "seccompProfile"
	case c.AppArmorProfile != nil && c.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined:
		field = "appArmorProfile"
	default:
		return nil
	}
	return fmt.Errorf("pod.securityContext.%s: not allowed", field)
}

func checkPodSecurityContext(c *corev1.PodSecurityContext) error {
	if c == nil {
		return nil
	}
	field := ""
	switch {
	case ownID(c.RunAsUser):
		field = "runAsUser"
	case c.RunAsGroup != nil && *c.RunAsGroup == proxyUID:
		field = "runAsGroup"
	case c.RunAsNonRoot != nil && !*c.RunAsNonRoot:
		field = "runAsNonRoot"
	case c.FSGroup != nil && *c.FSGroup != proxyUID:
		field = "fsGroup"
	case slices.Contains(c.SupplementalGroups, 0):
		field = "supplementalGroups"
	case c.SeccompProfile != nil && c.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined:
		field = "seccompProfile"
	case c.AppArmorProfile != nil && c.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined:
		field = "appArmorProfile"
	default:
		return nil
	}
	return fmt.Errorf("pod.podSecurityContext.%s: not allowed", field)
}

func validateMounts(in Input) error {
	paths := map[string]bool{}
	for _, m := range in.Agent.Spec.Pod.VolumeMounts {
		paths[m.MountPath] = true
	}
	for i, m := range in.Session.Spec.Mounts {
		field := fmt.Sprintf("mounts[%d].mountPath", i)
		if err := checkMountPath(field, m.MountPath); err != nil {
			return err
		}
		if paths[m.MountPath] {
			return fmt.Errorf("%s: %q is mounted twice", field, m.MountPath)
		}
		paths[m.MountPath] = true
		if (m.ExistingClaim != "") == (m.Template != nil) {
			return fmt.Errorf("mounts[%d]: set exactly one of existingClaim and template", i)
		}
	}
	return nil
}
