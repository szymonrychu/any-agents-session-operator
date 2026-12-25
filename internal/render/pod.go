package render

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	// WrapperPort is where the agent container serves the wrapper API.
	WrapperPort = 8080

	agentUID   = 65532
	proxyUID   = 65531
	tunnelPort = 3128

	containerProxy = "proxy"
	containerAgent = "agent"

	volProxyConfig = "proxy-config"
	volCA          = "ca"
	volCACert      = "ca-cert"
	volAgentConfig = "agent-config"
	volManaged     = "managed-settings"
	volWorkspace   = "workspace"
	volHome        = "home"
	volCred        = "cred-"

	dirProxyConfig = "/etc/iron-proxy"
	caDir          = "/ca"
	dirCACert      = "/etc/aaso-ca"
	dirAgent       = "/etc/aaso"
	dirManaged     = "/etc/claude-code"
	dirWorkspace   = "/workspace"
	dirHome        = "/home/agent"
	dirCreds       = "/creds"

	defaultGrace = 180

	// secretMode lets root and the sidecar's group read the files.
	secretMode = 0o440
)

var (
	proxyEnv = []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"}
	noProxy  = []string{"NO_PROXY", "no_proxy"}
	caEnv    = []string{"NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "GIT_SSL_CAINFO", "CURL_CA_BUNDLE"}
	// otherEnv is not set by the operator but would override what is.
	otherEnv = []string{"ALL_PROXY", "all_proxy", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE"}
)

func reservedEnv(name string) bool {
	return strings.HasPrefix(name, "WRAPPER_") || slices.Contains(proxyEnv, name) ||
		slices.Contains(noProxy, name) || slices.Contains(caEnv, name) || slices.Contains(otherEnv, name)
}

// routeEnv leads the agent through the sidecar, with plain values.
func routeEnv() []corev1.EnvVar {
	var out []corev1.EnvVar
	add := func(value string, names []string) {
		for _, n := range names {
			out = append(out, corev1.EnvVar{Name: n, Value: value})
		}
	}
	add("http://127.0.0.1:"+strconv.Itoa(tunnelPort), proxyEnv)
	add("127.0.0.1,localhost", noProxy)
	// Whatever uses the proxy sees certificates of this CA only.
	add(dirCACert+"/ca.crt", caEnv)
	return out
}

func (in Input) env(login []corev1.EnvVar) []corev1.EnvVar {
	spec := in.Agent.Spec
	var out []corev1.EnvVar
	add := func(value string, names ...string) {
		for _, n := range names {
			out = append(out, corev1.EnvVar{Name: n, Value: value})
		}
	}
	for _, v := range routeEnv() {
		add(literal(v.Value), v.Name)
	}
	add(wrapperclient.Protocol, "WRAPPER_PROTOCOL")
	add(wrapperclient.RunID(string(in.Session.UID), in.Run), "WRAPPER_RUN_ID")
	// An empty one waits for its event as long as the operator keeps it.
	if in.Session.Status.Phase == v1alpha1.PhaseWarm {
		add("0", "WRAPPER_START_TIMEOUT")
	}
	add(spec.BackgroundMax.Duration.String(), "WRAPPER_BACKGROUND_MAX")
	add(spec.TurnMax.Duration.String(), "WRAPPER_TURN_MAX")
	add(dirAgent+"/"+fileMCP, "WRAPPER_MCP_CONFIG")
	if len(spec.StartHooks)+len(spec.ResumeHooks)+len(spec.StopHooks) > 0 {
		add(dirAgent+"/"+dirHooks, "WRAPPER_HOOK_DIR")
	}
	if spec.StopMessage != "" {
		add(literal(spec.StopMessage), "WRAPPER_STOP_MESSAGE")
	}
	add((time.Duration(in.grace()) * time.Second).String(), "WRAPPER_STOP_GRACE")
	if s := spec.SelfCommand; s != nil && s.Enabled {
		// A nil slice would be null; an empty list is [].
		list, _ := json.Marshal(append([]v1alpha1.AllowedCommand{}, s.AllowedCommands...))
		add(string(list), "WRAPPER_SELF_COMMAND")
	}
	if c := selfCompaction(spec); c != nil {
		b, _ := json.Marshal(c)
		add(string(b), "WRAPPER_SELF_COMPACTION")
	}
	if len(in.Session.Spec.ChatRefs) > 0 {
		add("http://"+in.serviceAddress(in.Chat)+chatPath, "WRAPPER_CHAT_URL")
	}
	for _, v := range login {
		add(literal(v.Value), v.Name)
	}
	if usage := UsageLogin(in.Auth); usage != nil {
		add(usage.Kind, "WRAPPER_USAGE")
	}
	return append(out, spec.Envs...)
}

// selfCompaction is what the wrapper gets of the block, nil when it is off. An Agent with an
// MCP server of its own named session and no selfCommand has none either: the wrapper's server
// takes that name.
func selfCompaction(spec v1alpha1.AgentSpec) *wrapperclient.SelfCompaction {
	c := ptr.Deref(spec.SelfCompaction, v1alpha1.SelfCompaction{})
	selfCommand := spec.SelfCommand != nil && spec.SelfCommand.Enabled
	if !ptr.Deref(c.Enabled, true) || !selfCommand && linksSessionServer(spec) {
		return nil
	}
	// The API server fills the defaults in; these are for a spec that did not pass it.
	return &wrapperclient.SelfCompaction{
		MinTokens:       cmp.Or(c.MinTokens, 200_000),
		IdleAfter:       cmp.Or(c.IdleAfter.Duration, 15*time.Minute),
		UrgentIdleAfter: cmp.Or(c.UrgentIdleAfter.Duration, 45*time.Minute),
		MaxTokens:       cmp.Or(c.MaxTokens, 400_000),
		RepeatTokens:    cmp.Or(c.RepeatTokens, 50_000),
	}
}

// AgentNote is what an accepted Agent says about itself, "" for nothing.
func AgentNote(spec v1alpha1.AgentSpec) string {
	enabled := spec.SelfCompaction == nil || ptr.Deref(spec.SelfCompaction.Enabled, true)
	if enabled && selfCompaction(spec) == nil {
		return "no nudges to compact: without selfCommand, the MCP server session takes the place of the wrapper's"
	}
	return ""
}

// literal keeps a value as written: the kubelet expands $(NAME) in values.
func literal(value string) string { return strings.ReplaceAll(value, "$", "$$") }

func (in Input) grace() int64 {
	return ptr.Deref(in.Agent.Spec.TerminationGracePeriodSeconds, defaultGrace)
}

func configMapVolume(volume, name string, files ...string) corev1.Volume {
	source := &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: name}}
	for _, f := range files {
		source.Items = append(source.Items, corev1.KeyToPath{Key: f, Path: f})
	}
	return corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{ConfigMap: source}}
}

func secretVolume(volume, name string, items ...corev1.KeyToPath) corev1.Volume {
	return corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: name, DefaultMode: ptr.To[int32](secretMode), Items: items},
	}}
}

func readOnly(volume, path string) corev1.VolumeMount {
	return corev1.VolumeMount{Name: volume, MountPath: path, ReadOnly: true}
}

func restricted(user int64) *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsUser:                ptr.To(user),
		RunAsGroup:               ptr.To(user),
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

func (in Input) agentSecurityContext() *corev1.SecurityContext {
	out := &corev1.SecurityContext{}
	if own := in.Agent.Spec.Harness.SecurityContext; own != nil {
		out = own.DeepCopy()
	}
	base := restricted(agentUID)
	if out.RunAsUser == nil {
		out.RunAsUser = base.RunAsUser
	}
	if out.RunAsGroup == nil {
		out.RunAsGroup = base.RunAsGroup
	}
	out.AllowPrivilegeEscalation, out.Capabilities = base.AllowPrivilegeEscalation, base.Capabilities
	return out
}

func (in Input) podSecurityContext() *corev1.PodSecurityContext {
	out := &corev1.PodSecurityContext{}
	if own := in.Agent.Spec.SecurityContext; own != nil {
		out = own.DeepCopy()
	}
	out.RunAsNonRoot = ptr.To(true)
	if out.SeccompProfile == nil {
		out.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	}
	// Secret files become root:65531 0440. The agent has the group too, and mounts none of them.
	out.FSGroup = ptr.To[int64](proxyUID)
	return out
}

func (in Input) proxySecurityContext() *corev1.SecurityContext {
	out := &corev1.SecurityContext{}
	if own := in.Agent.Spec.Proxy.SecurityContext; own != nil {
		out = own.DeepCopy()
	}
	base := restricted(proxyUID)
	out.RunAsUser, out.RunAsGroup = base.RunAsUser, base.RunAsGroup
	out.AllowPrivilegeEscalation, out.Capabilities = base.AllowPrivilegeEscalation, base.Capabilities
	if out.ReadOnlyRootFilesystem == nil {
		out.ReadOnlyRootFilesystem = ptr.To(true)
	}
	return out
}

// proxy is the first init container: it has to listen before anything else talks.
func (in Input) proxy(mounts []corev1.VolumeMount) corev1.Container {
	own := in.Agent.Spec.Proxy
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("96Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
	}
	if own.Resources != nil {
		resources = *own.Resources
	}
	return corev1.Container{
		Name:          containerProxy,
		Image:         cmp.Or(own.Image, in.ProxyImage, DefaultProxyImage),
		RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
		Args:          []string{"-config", dirProxyConfig + "/iron.yaml"},
		// exec: the listeners are on 127.0.0.1 and the kubelet probes the pod IP.
		StartupProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"nc", "-z", "127.0.0.1", strconv.Itoa(tunnelPort)}}},
			PeriodSeconds:    1,
			FailureThreshold: 60,
		},
		SecurityContext: in.proxySecurityContext(),
		Resources:       resources,
		Env:             own.Envs,
		VolumeMounts:    append(mounts, own.VolumeMounts...),
	}
}

// initContainers are the proxy, then the Agent's own init containers and sidecars.
func (in Input) initContainers(proxyMounts []corev1.VolumeMount) []corev1.Container {
	out := append([]corev1.Container{in.proxy(proxyMounts)}, in.Agent.Spec.InitContainers...)
	for _, c := range in.Agent.Spec.SidecarContainers {
		c.RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
		out = append(out, c)
	}
	return out
}

func (in Input) job(egress egressSet, loginVars []corev1.EnvVar) *batchv1.Job {
	own := in.Agent.Spec
	name := RunName(in.Session.Name, in.Session.UID, in.Run)

	volumes := []corev1.Volume{
		configMapVolume(volProxyConfig, name+SuffixProxyConfig),
		configMapVolume(volCACert, name+SuffixCACert),
		secretVolume(volCA, name+SuffixCASecret,
			corev1.KeyToPath{Key: "ca.crt", Path: "ca.crt"}, corev1.KeyToPath{Key: "ca.key", Path: "ca.key"}),
	}
	proxyMounts := []corev1.VolumeMount{readOnly(volProxyConfig, dirProxyConfig), readOnly(volCA, caDir)}
	for i, ref := range egress.creds {
		volume := volCred + strconv.Itoa(i)
		volumes = append(volumes, secretVolume(volume, ref.Name, corev1.KeyToPath{Key: ref.Key, Path: credFile}))
		proxyMounts = append(proxyMounts, readOnly(volume, credPath(i)))
	}

	// Two volumes of the run's ConfigMap: the settings directory holds nothing else.
	volumes = append(volumes, configVolume(own, name+SuffixAgentConfig),
		configMapVolume(volManaged, name+SuffixAgentConfig, fileSettings))
	agentMounts := []corev1.VolumeMount{
		readOnly(volCACert, dirCACert),
		readOnly(volAgentConfig, dirAgent),
		readOnly(volManaged, dirManaged),
	}

	taken := map[string]bool{}
	for _, m := range own.VolumeMounts {
		taken[m.MountPath] = true
	}
	for _, m := range in.Session.Spec.VolumeMounts {
		taken[m.MountPath] = true
	}
	for _, scratch := range []struct{ volume, dir string }{{volWorkspace, dirWorkspace}, {volHome, dirHome}} {
		if !taken[scratch.dir] {
			volumes = append(volumes, corev1.Volume{Name: scratch.volume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
			agentMounts = append(agentMounts, corev1.VolumeMount{Name: scratch.volume, MountPath: scratch.dir})
		}
	}
	for _, t := range in.Session.Spec.VolumeClaimTemplates {
		volumes = append(volumes, corev1.Volume{Name: t.Metadata.Name, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: PVCName(in.Session.Name, t.Metadata.Name)},
		}})
	}
	agentMounts = append(agentMounts, in.Session.Spec.VolumeMounts...)
	volumes = append(volumes, own.Volumes...)
	agentMounts = append(agentMounts, own.VolumeMounts...)

	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
	}
	if own.Harness.Resources != nil {
		resources = *own.Harness.Resources
	}

	labels := map[string]string{}
	maps.Copy(labels, own.Labels)
	maps.Copy(labels, in.labels())

	job := &batchv1.Job{
		ObjectMeta: in.meta(name),
		Spec: batchv1.JobSpec{
			BackoffLimit:         ptr.To[int32](0),
			PodReplacementPolicy: ptr.To(batchv1.Failed),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyNever,
					AutomountServiceAccountToken:  ptr.To(false),
					EnableServiceLinks:            ptr.To(false),
					ShareProcessNamespace:         ptr.To(false),
					TerminationGracePeriodSeconds: ptr.To(in.grace()),
					ImagePullSecrets:              in.pullSecrets(),
					NodeSelector:                  own.NodeSelector,
					Affinity:                      own.Affinity,
					Tolerations:                   own.Tolerations,
					PriorityClassName:             own.PriorityClassName,
					ServiceAccountName:            own.ServiceAccountName,
					SchedulerName:                 own.SchedulerName,
					RuntimeClassName:              own.RuntimeClassName,
					TopologySpreadConstraints:     own.TopologySpreadConstraints,
					// ndots 1: names are asked as written, so the DNS policy can stay exact.
					DNSConfig:       &corev1.PodDNSConfig{Options: []corev1.PodDNSConfigOption{{Name: "ndots", Value: ptr.To("1")}}},
					SecurityContext: in.podSecurityContext(),
					InitContainers:  in.initContainers(proxyMounts),
					Containers: []corev1.Container{{
						Name:  containerAgent,
						Image: own.Harness.Image,
						Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: WrapperPort}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString("http")}},
							PeriodSeconds: 5,
						},
						SecurityContext: in.agentSecurityContext(),
						Resources:       resources,
						Env:             in.env(loginVars),
						VolumeMounts:    agentMounts,
					}},
					Volumes: volumes,
				},
				ObjectMeta: podMeta(labels, own.Annotations),
			},
		},
	}
	if usage := UsageLogin(in.Auth); usage != nil {
		// Strings only, so it always marshals.
		raw, _ := json.Marshal(usage)
		job.Annotations = map[string]string{AnnotationUsage: string(raw)}
	}
	if own.GVisor.Enabled {
		in.sandbox(&job.Spec.Template.Spec)
	}
	return job
}

// pullSecrets are those of the Agent and then the operator's.
func (in Input) pullSecrets() []corev1.LocalObjectReference {
	own := in.Agent.Spec.ImagePullSecrets
	added := corev1.LocalObjectReference{Name: in.PullSecret}
	if in.PullSecret == "" || slices.Contains(own, added) {
		return own
	}
	return append(slices.Clone(own), added)
}

func podMeta(labels, annotations map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Labels: labels, Annotations: annotations}
}
