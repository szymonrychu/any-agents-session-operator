package render

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

// operatorPaths of the agent container hold what the sandbox relies on.
var operatorPaths = []string{dirManaged, dirAgent, dirCACert, "/usr/local/bin/wrapper"}

// agentPaths are operatorPaths and, with gVisor, its own.
func agentPaths(spec v1alpha1.AgentSpec) []string {
	if spec.GVisor.Enabled {
		return append(slices.Clone(operatorPaths), dirReserved)
	}
	return operatorPaths
}

// annotationPrefixes are the pod annotations an Agent may set. Annotations select AppArmor and
// seccomp profiles, extra networks and injected sidecars, so only those known to change nothing
// about the isolation of the pod pass.
var annotationPrefixes = []string{"prometheus.io/", "checksum/", "cluster-autoscaler.kubernetes.io/", "karpenter.sh/"}

var operatorVolumes = []string{volProxyConfig, volCA, volCACert, volAgentConfig, volManaged, volWorkspace, volHome, volGVisor, volGVisorRun}

func reservedVolume(name string) bool {
	return slices.Contains(operatorVolumes, name) || strings.HasPrefix(name, volCred)
}

func within(p, dir string) bool {
	return p == dir || strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}

func checkMountPath(field, p string, reserved []string) error {
	if !path.IsAbs(p) || path.Clean(p) != p {
		return fmt.Errorf("%s: %q must be a clean absolute path", field, p)
	}
	for _, own := range reserved {
		if within(p, own) || within(own, p) {
			return fmt.Errorf("%s: %q would shadow %s of the operator", field, p, own)
		}
	}
	return nil
}

// proxyPaths of the proxy hold its configuration, its CA and the tokens.
var proxyPaths = []string{dirProxyConfig, caDir, dirCreds}

// Limits of one Agent: the shell texts of the hooks share one ConfigMap.
const (
	maxHooks       = 16
	maxShell       = 512 << 10
	maxStopMessage = 16 << 10
)

// ValidateAgent refuses pod fields and environment that would weaken the sandbox.
func ValidateAgent(spec v1alpha1.AgentSpec, operatorLabels map[string]string) error {
	if spec.Harness.Image == "" {
		return errors.New("harness.image: required")
	}
	// An Agent stored before authRef was required has none.
	if spec.AuthRef == "" {
		return errors.New("authRef: required")
	}
	for i, e := range spec.Envs {
		if reservedEnv(e.Name) {
			return fmt.Errorf("envs[%d].name: %s is set by the operator", i, e.Name)
		}
		if loginEnv(e.Name) {
			return fmt.Errorf("envs[%d].name: %s comes from the AgentAuth", i, e.Name)
		}
	}
	if _, err := managedSettings(spec.ClaudeSettings, nil); err != nil {
		return err
	}
	if err := checkSecurityContext(spec.Harness.SecurityContext); err != nil {
		return err
	}
	if err := checkPodSecurityContext(spec.SecurityContext); err != nil {
		return err
	}
	for k := range spec.Annotations {
		if !slices.ContainsFunc(annotationPrefixes, func(prefix string) bool { return strings.HasPrefix(k, prefix) }) {
			return fmt.Errorf("annotations: %s is not allowed, only %s", k, strings.Join(annotationPrefixes, " "))
		}
	}
	if spec.GVisor.Enabled && ptr.Deref(spec.RuntimeClassName, "") != "" {
		return errors.New("gVisor.enabled: not together with runtimeClassName")
	}
	if c := spec.SecurityContext; spec.GVisor.Enabled && c != nil && len(c.SupplementalGroups) > 0 {
		return errors.New("securityContext.supplementalGroups: not together with gVisor, only one group exists inside")
	}
	var volumes []string
	for i, v := range spec.Volumes {
		if v.HostPath != nil {
			return fmt.Errorf("volumes[%d].hostPath: not allowed", i)
		}
		if v.Projected != nil && slices.ContainsFunc(v.Projected.Sources, func(s corev1.VolumeProjection) bool { return s.ServiceAccountToken != nil }) {
			return fmt.Errorf("volumes[%d].projected.serviceAccountToken: not allowed", i)
		}
		if reservedVolume(v.Name) {
			return fmt.Errorf("volumes[%d].name: %s is a volume of the operator", i, v.Name)
		}
		volumes = append(volumes, v.Name)
	}
	if err := checkMounts("volumeMounts", spec.VolumeMounts, "volumes", volumes, agentPaths(spec)); err != nil {
		return err
	}
	if err := checkMounts("proxy.volumeMounts", spec.Proxy.VolumeMounts, "volumes", volumes, proxyPaths); err != nil {
		return err
	}
	// A pod with the operator's labels would pass the ingress rule of other sessions.
	matches := 0
	for k, v := range operatorLabels {
		if spec.Labels[k] == v {
			matches++
		}
	}
	if matches > 0 && matches == len(operatorLabels) {
		return errors.New("labels: these are the labels of the operator")
	}
	if s := spec.SelfCommand; s != nil && s.Enabled && linksSessionServer(spec) {
		return errors.New("mcpServerRefs: session is the name of the wrapper's own MCP server, which selfCommand turns on")
	}
	return checkHooks(spec)
}

// linksSessionServer: an MCP server of the Agent has the name of the wrapper's own.
func linksSessionServer(spec v1alpha1.AgentSpec) bool {
	return slices.ContainsFunc(spec.McpServerRefs, func(r v1alpha1.McpServerRef) bool { return r.Name == "session" })
}

// checkMounts: every mount names one of the volumes of list.
func checkMounts(field string, mounts []corev1.VolumeMount, list string, volumes, reserved []string) error {
	for i, m := range mounts {
		if !slices.Contains(volumes, m.Name) {
			return fmt.Errorf("%s[%d].name: %s is not in %s", field, i, m.Name, list)
		}
		if err := checkMountPath(fmt.Sprintf("%s[%d].mountPath", field, i), m.MountPath, reserved); err != nil {
			return err
		}
	}
	return nil
}

func checkHooks(spec v1alpha1.AgentSpec) error {
	shell := 0
	for _, l := range hookLists(spec) {
		if len(l.hooks) > maxHooks {
			return fmt.Errorf("%s: more than %d hooks", l.field, maxHooks)
		}
		for i, h := range l.hooks {
			if shell += len(h.Shell); shell > maxShell {
				return fmt.Errorf("%s[%d].shell: the hooks hold more than %d bytes of shell", l.field, i, maxShell)
			}
		}
	}
	if len(spec.StopMessage) > maxStopMessage {
		return fmt.Errorf("stopMessage: more than %d bytes", maxStopMessage)
	}
	if session.Command(spec.StopMessage) {
		return errors.New("stopMessage: must not be a slash or shell command")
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
	return fmt.Errorf("harness.securityContext.%s: not allowed", field)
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
	return fmt.Errorf("securityContext.%s: not allowed", field)
}

// CheckVolumes returns why the volume claim templates and volume mounts of a Session or a pool
// cannot be used with the Agent. Only its own templates are mounted: the volumes of the Agent
// may be there for the proxy or a sidecar alone.
func CheckVolumes(templates []v1alpha1.VolumeClaimTemplate, mounts []corev1.VolumeMount, agent v1alpha1.AgentSpec) error {
	var names []string
	for i, t := range templates {
		name := t.Metadata.Name
		field := fmt.Sprintf("volumeClaimTemplates[%d].metadata.name", i)
		if reservedVolume(name) {
			return fmt.Errorf("%s: %s is a volume of the operator", field, name)
		}
		if slices.ContainsFunc(agent.Volumes, func(v corev1.Volume) bool { return v.Name == name }) {
			return fmt.Errorf("%s: %s is a volume of the Agent", field, name)
		}
		if slices.Contains(names, name) {
			return fmt.Errorf("%s: %s is there twice", field, name)
		}
		names = append(names, name)
	}
	if err := checkMounts("volumeMounts", mounts, "volumeClaimTemplates", names, agentPaths(agent)); err != nil {
		return err
	}
	paths := map[string]bool{}
	for _, m := range agent.VolumeMounts {
		paths[m.MountPath] = true
	}
	for i, m := range mounts {
		if paths[m.MountPath] {
			return fmt.Errorf("volumeMounts[%d].mountPath: %q is mounted twice", i, m.MountPath)
		}
		paths[m.MountPath] = true
	}
	return nil
}
