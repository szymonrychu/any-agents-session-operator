// Package render builds the objects of one Session run. It does not talk to the cluster.
package render

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// Labels on everything of a run.
const (
	LabelSession   = "any-agents.io/session"
	LabelRun       = "any-agents.io/run"
	LabelRole      = "any-agents.io/role"
	LabelCreatedBy = "any-agents.io/created-by-session"
	roleAgent      = "agent"
)

// AnnotationRevision on the Job of an empty Session is the Revision it was made from.
const AnnotationRevision = "any-agents.io/revision"

// DefaultProxyImage is the reviewed iron-proxy v0.65.0.
const DefaultProxyImage = "docker.io/ironsh/iron-proxy@sha256:f27364d022e255a3454f997679f1d8a0eb103eeac56bd58735e20a46ac9488fe"

// Service is what the policy needs of an in-cluster destination.
type Service struct {
	Namespace  string
	Selector   map[string]string
	TargetPort intstr.IntOrString
}

// Input of one run.
type Input struct {
	Session    *v1alpha1.Session
	Agent      *v1alpha1.Agent
	Auth       *v1alpha1.AgentAuth
	MCPServers []*v1alpha1.AgentMcpServer
	Egresses   []*v1alpha1.AgentHttpEgress
	Run        int32
	// Services resolves every destination ClusterHosts returns, keyed by ClusterHost.Key.
	Services          map[string]Service
	OperatorNamespace string
	OperatorLabels    map[string]string
	ProxyImage        string
	// GVisorImage holds gVisor and the launcher for Agents that name none.
	GVisorImage string
	// PullSecret, when set, is added to the image pull secrets of every session pod.
	PullSecret string
	// Gateway serves the MCP servers; a run without any needs none.
	Gateway Gateway
	// Chat is the chat port of the API; empty: the chat is off.
	Chat Gateway
}

// Objects of one run. PVCs outlive it.
type Objects struct {
	Job         *batchv1.Job
	ProxyConfig *corev1.ConfigMap
	AgentConfig *corev1.ConfigMap
	CACert      *corev1.ConfigMap
	CASecret    *corev1.Secret
	// KeySecret holds the key of the run; nil without MCP servers and rooms.
	KeySecret *corev1.Secret
	Policy    *unstructured.Unstructured
	PVCs      []*corev1.PersistentVolumeClaim
}

// Revision is the SHA-256 of all but CA, key and claims: equal for two renderings of the same
// input, whose CAs differ.
func (o Objects) Revision() string {
	// Kubernetes objects and strings only, so it always marshals.
	raw, _ := json.Marshal([]any{o.Job, o.ProxyConfig, o.AgentConfig, o.Policy})
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// RunName names the Job and the policy of a run and prefixes its other objects. The piece of
// the Session UID keeps them apart from objects named after the Session by someone else; the
// Session name is cut so that the whole fits a label value.
func RunName(session string, uid types.UID, run int32) string {
	id := strings.ReplaceAll(string(uid), "-", "")
	suffix := "-" + id[:min(8, len(id))] + "-" + strconv.Itoa(int(run))
	return strings.TrimRight(session[:min(len(session), 63-len(suffix))], ".-") + suffix
}

// Suffixes of the objects of a run.
const (
	SuffixProxyConfig = "-proxy"
	SuffixAgentConfig = "-agent"
	SuffixCACert      = "-ca-cert"
	SuffixCASecret    = "-ca"
	SuffixMCPKey      = "-mcp"
)

// Run renders the objects of run in.Run of in.Session. Errors name the field that is refused.
func Run(in Input) (Objects, error) {
	var out Objects
	if err := ValidateAgent(in.Agent.Spec, in.OperatorLabels); err != nil {
		return out, fmt.Errorf("agent %s: %w", in.Agent.Name, err)
	}
	if g := in.Agent.Spec.GVisor; g.Enabled && cmp.Or(g.Image, in.GVisorImage) == "" {
		return out, fmt.Errorf("agent %s: gVisor.image: required, the operator has no default", in.Agent.Name)
	}
	if err := CheckVolumes(in.Session.Spec.VolumeClaimTemplates, in.Session.Spec.VolumeMounts, in.Agent.Spec); err != nil {
		return out, fmt.Errorf("session %s: %w", in.Session.Name, err)
	}
	if _, err := AgentLogin(in.Agent.Spec, in.Auth, in.Egresses); err != nil {
		return out, fmt.Errorf("agent %s: %w", in.Agent.Name, err)
	}
	loginRule, loginVars, err := login(in.Auth)
	if err != nil {
		return out, err
	}
	keySecret, gateway, err := in.gateway()
	if err != nil {
		return out, err
	}
	out.KeySecret = keySecret
	egress, err := compileEgress(in.Egresses, append([]rule{loginRule}, gateway...)...)
	if err != nil {
		return out, err
	}
	settings, err := managedSettings(in.Agent.Spec.ClaudeSettings, loginVars)
	if err != nil {
		return out, fmt.Errorf("agent %s: %w", in.Agent.Name, err)
	}
	mcp, err := in.mcpConfig()
	if err != nil {
		return out, err
	}
	certPEM, keyPEM, err := newCA(in.Session.Name)
	if err != nil {
		return out, err
	}
	proxy, err := egress.proxyConfig()
	if err != nil {
		return out, err
	}
	if out.Policy, err = policy(in, egress); err != nil {
		return out, err
	}

	name := RunName(in.Session.Name, in.Session.UID, in.Run)
	out.ProxyConfig = &corev1.ConfigMap{ObjectMeta: in.meta(name + SuffixProxyConfig), Data: map[string]string{"iron.yaml": proxy}}
	files := map[string]string{fileSettings: settings, fileMCP: mcp}
	for _, l := range hookLists(in.Agent.Spec) {
		for i, h := range l.hooks {
			if h.ConfigMapRef == nil {
				files[hookFile(l.phase, i, h)] = h.Shell
			}
		}
	}
	out.AgentConfig = &corev1.ConfigMap{ObjectMeta: in.meta(name + SuffixAgentConfig), Data: files}
	out.CACert = &corev1.ConfigMap{ObjectMeta: in.meta(name + SuffixCACert), Data: map[string]string{"ca.crt": string(certPEM)}}
	out.CASecret = &corev1.Secret{
		ObjectMeta: in.meta(name + SuffixCASecret),
		Data:       map[string][]byte{"ca.crt": certPEM, "ca.key": keyPEM},
	}
	out.PVCs = in.pvcs()
	out.Job = in.job(egress, loginVars)
	return out, nil
}

func (in Input) owner() []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(), Kind: "Session", Name: in.Session.Name, UID: in.Session.UID,
		Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}}
}

func (in Input) labels() map[string]string {
	return map[string]string{LabelSession: in.Session.Name, LabelRun: strconv.Itoa(int(in.Run)), LabelRole: roleAgent}
}

func (in Input) meta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: in.Session.Namespace, Labels: in.labels(), OwnerReferences: in.owner()}
}

// PVCName of a volume claim template. The dot keeps two sessions from sharing a name.
func PVCName(session, template string) string { return session + "." + template }

func (in Input) pvcs() []*corev1.PersistentVolumeClaim {
	var out []*corev1.PersistentVolumeClaim
	for _, t := range in.Session.Spec.VolumeClaimTemplates {
		// Copies: the Session comes from the cache.
		labels := map[string]string{}
		maps.Copy(labels, t.Metadata.Labels)
		labels[LabelCreatedBy] = in.Session.Name
		out = append(out, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: PVCName(in.Session.Name, t.Metadata.Name), Namespace: in.Session.Namespace,
				Labels: labels, Annotations: maps.Clone(t.Metadata.Annotations), OwnerReferences: in.owner(),
			},
			Spec: *t.Spec.DeepCopy(),
		})
	}
	return out
}

func toJSON(v any) (string, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	return string(raw), err
}
