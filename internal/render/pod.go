package render

import (
	"maps"
	"slices"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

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
	volMount       = "mount-"

	dirProxyConfig = "/etc/iron-proxy"
	caDir          = "/ca"
	dirCACert      = "/etc/aaso-ca"
	dirAgent       = "/etc/aaso"
	dirManaged     = "/etc/claude-code"
	dirWorkspace   = "/workspace"
	dirHome        = "/home/agent"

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

func (in Input) env() []corev1.EnvVar {
	spec := in.Agent.Spec
	var out []corev1.EnvVar
	add := func(value string, names ...string) {
		for _, n := range names {
			out = append(out, corev1.EnvVar{Name: n, Value: value})
		}
	}
	add("http://127.0.0.1:"+strconv.Itoa(tunnelPort), proxyEnv...)
	add("127.0.0.1,localhost", noProxy...)
	// Whatever uses the proxy sees certificates of this CA only.
	add(dirCACert+"/ca.crt", caEnv...)
	add(wrapperclient.Protocol, "WRAPPER_PROTOCOL")
	add(wrapperclient.RunID(string(in.Session.UID), in.Run), "WRAPPER_RUN_ID")
	add(spec.IdleTimeout.Duration.String(), "WRAPPER_IDLE_TIMEOUT")
	add(spec.BackgroundMax.Duration.String(), "WRAPPER_BACKGROUND_MAX")
	add(spec.TurnMax.Duration.String(), "WRAPPER_TURN_MAX")
	add(dirAgent+"/"+fileMCP, "WRAPPER_MCP_CONFIG")
	for _, s := range []struct{ name, file, text string }{
		{"WRAPPER_SCRIPT_START", "start.sh", spec.Scripts.Start},
		{"WRAPPER_SCRIPT_RESUME", "resume.sh", spec.Scripts.Resume},
		{"WRAPPER_SCRIPT_STOP", "stop.sh", spec.Scripts.Stop},
	} {
		if s.text != "" {
			add(dirAgent+"/"+s.file, s.name)
		}
	}
	for _, e := range spec.Env {
		v := corev1.EnvVar{Name: e.Name, Value: e.Value}
		if ref := e.SecretKeyRef; ref != nil {
			v.ValueFrom = &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name}, Key: ref.Key,
			}}
		}
		out = append(out, v)
	}
	return out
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
	if own := in.Agent.Spec.Pod.SecurityContext; own != nil {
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
	if own := in.Agent.Spec.Pod.PodSecurityContext; own != nil {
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

func (in Input) job(egress egressSet) *batchv1.Job {
	own := in.Agent.Spec.Pod
	name := RunName(in.Session.Name, in.Session.UID, in.Run)
	image := in.ProxyImage
	if image == "" {
		image = DefaultProxyImage
	}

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

	// Two volumes of one ConfigMap: the settings directory holds nothing else.
	var agentFiles []string
	for f := range scriptFiles(in.Agent.Spec.Scripts) {
		agentFiles = append(agentFiles, f)
	}
	slices.Sort(agentFiles)
	config := configMapVolume(volAgentConfig, name+SuffixAgentConfig, append(agentFiles, fileMCP)...)
	// The wrapper executes the scripts.
	config.ConfigMap.DefaultMode = ptr.To[int32](0o555)
	volumes = append(volumes, config,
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
	for _, m := range in.Session.Spec.Mounts {
		taken[m.MountPath] = true
	}
	for _, scratch := range []struct{ volume, dir string }{{volWorkspace, dirWorkspace}, {volHome, dirHome}} {
		if !taken[scratch.dir] {
			volumes = append(volumes, corev1.Volume{Name: scratch.volume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
			agentMounts = append(agentMounts, corev1.VolumeMount{Name: scratch.volume, MountPath: scratch.dir})
		}
	}
	for _, m := range in.Session.Spec.Mounts {
		claim := m.ExistingClaim
		if m.Template != nil {
			claim = PVCName(in.Session.Name, m.Name)
		}
		volumes = append(volumes, corev1.Volume{Name: volMount + m.Name, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
		}})
		agentMounts = append(agentMounts, corev1.VolumeMount{Name: volMount + m.Name, MountPath: m.MountPath, SubPath: m.SubPath, ReadOnly: m.ReadOnly})
	}
	volumes = append(volumes, own.Volumes...)
	agentMounts = append(agentMounts, own.VolumeMounts...)

	proxySecurity := restricted(proxyUID)
	proxySecurity.ReadOnlyRootFilesystem = ptr.To(true)
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("1Gi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
	}
	if own.Resources != nil {
		resources = *own.Resources
	}

	labels := map[string]string{}
	maps.Copy(labels, own.Labels)
	maps.Copy(labels, in.labels())
	grace := own.TerminationGracePeriodSeconds
	if grace == nil {
		grace = ptr.To[int64](60)
	}

	return &batchv1.Job{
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
					TerminationGracePeriodSeconds: grace,
					ImagePullSecrets:              in.pullSecrets(),
					NodeSelector:                  own.NodeSelector,
					Affinity:                      own.Affinity,
					Tolerations:                   own.Tolerations,
					PriorityClassName:             own.PriorityClassName,
					ServiceAccountName:            own.ServiceAccountName,
					// ndots 1: names are asked as written, so the DNS policy can stay exact.
					DNSConfig:       &corev1.PodDNSConfig{Options: []corev1.PodDNSConfigOption{{Name: "ndots", Value: ptr.To("1")}}},
					SecurityContext: in.podSecurityContext(),
					InitContainers: []corev1.Container{{
						Name:          containerProxy,
						Image:         image,
						RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
						Args:          []string{"-config", dirProxyConfig + "/iron.yaml"},
						// exec: the listeners are on 127.0.0.1 and the kubelet probes the pod IP.
						StartupProbe: &corev1.Probe{
							ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"nc", "-z", "127.0.0.1", strconv.Itoa(tunnelPort)}}},
							PeriodSeconds:    1,
							FailureThreshold: 60,
						},
						SecurityContext: proxySecurity,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("96Mi")},
							Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")},
						},
						VolumeMounts: proxyMounts,
					}},
					Containers: []corev1.Container{{
						Name:  containerAgent,
						Image: in.Agent.Spec.Image,
						Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: WrapperPort}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString("http")}},
							PeriodSeconds: 5,
						},
						SecurityContext: in.agentSecurityContext(),
						Resources:       resources,
						Env:             in.env(),
						VolumeMounts:    agentMounts,
					}},
					Volumes: volumes,
				},
				ObjectMeta: podMeta(labels, own.Annotations),
			},
		},
	}
}

// pullSecrets are those of the Agent and then the operator's.
func (in Input) pullSecrets() []corev1.LocalObjectReference {
	own := in.Agent.Spec.Pod.ImagePullSecrets
	added := corev1.LocalObjectReference{Name: in.PullSecret}
	if in.PullSecret == "" || slices.Contains(own, added) {
		return own
	}
	return append(slices.Clone(own), added)
}

func podMeta(labels, annotations map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Labels: labels, Annotations: annotations}
}
