package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Harness is the agent container: the wrapper with Claude Code.
type Harness struct {
	// +kubebuilder:validation:MinLength=1
	Image           string                       `json:"image"`
	Resources       *corev1.ResourceRequirements `json:"resources,omitempty"`
	SecurityContext *corev1.SecurityContext      `json:"securityContext,omitempty"`
}

// Proxy is the sidecar that holds the tokens. Its user, group, capabilities and privilege
// escalation stay the operator's.
type Proxy struct {
	Image           string                       `json:"image,omitempty"`
	Resources       *corev1.ResourceRequirements `json:"resources,omitempty"`
	SecurityContext *corev1.SecurityContext      `json:"securityContext,omitempty"`
	Envs            []corev1.EnvVar              `json:"envs,omitempty"`
	VolumeMounts    []corev1.VolumeMount         `json:"volumeMounts,omitempty"`
}

// GVisor runs the agent container inside gVisor.
type GVisor struct {
	Enabled bool `json:"enabled,omitempty"`
	// Image holds gVisor and the launcher; empty is the operator's.
	Image string `json:"image,omitempty"`
}

// ConfigMapKeyRef names one key of a ConfigMap in the same namespace.
type ConfigMapKeyRef struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key"`
}

// Hook is a script the wrapper runs in the agent container.
// +kubebuilder:validation:XValidation:rule="has(self.shell) != has(self.configMapRef)",message="set exactly one of shell and configMapRef"
type Hook struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=40
	Name string `json:"name"`
	// Shell is the script; without a shebang it runs with /bin/sh.
	Shell        string           `json:"shell,omitempty"`
	ConfigMapRef *ConfigMapKeyRef `json:"configMapRef,omitempty"`
}

// ToolName is the name of a tool as its MCP server gives it.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=128
type ToolName string

// McpServerRef links an AgentMcpServer and limits its tools. A denied tool is never allowed.
type McpServerRef struct {
	Name ObjectName `json:"name"`
	// AllowedTools unset allows every tool, empty none.
	// +kubebuilder:validation:MaxItems=1000
	// +optional
	AllowedTools *[]ToolName `json:"allowedTools,omitempty"`
	// +kubebuilder:validation:MaxItems=1000
	DeniedTools []ToolName `json:"deniedTools,omitempty"`
}

// AllowedCommand is one entry of the list of selfCommand.
// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_][a-zA-Z0-9:_-]*( \*)?$`
type AllowedCommand string

// SelfCommand lets the agent run commands in its own session and end it.
type SelfCommand struct {
	Enabled bool `json:"enabled,omitempty"`
	// AllowedCommands: name allows the bare command, "name *" any text after it.
	// +kubebuilder:default={"compact *","reload-plugins","reload-skills","self-close"}
	// +optional
	AllowedCommands []AllowedCommand `json:"allowedCommands"`
}

// SelfCompaction nudges a session with a large context to compact itself. While it is enabled
// the agent may send itself /compact with a text, also without selfCommand.
// +kubebuilder:validation:XValidation:rule="!has(self.minTokens) || !has(self.maxTokens) || self.minTokens <= self.maxTokens",message="minTokens is above maxTokens"
type SelfCompaction struct {
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// MinTokens is the context up to which nothing is said.
	// +kubebuilder:default=200000
	// +kubebuilder:validation:Minimum=1
	MinTokens int `json:"minTokens,omitempty"`
	// IdleAfter is the idle time after which the agent is asked.
	// +kubebuilder:default="15m"
	IdleAfter metav1.Duration `json:"idleAfter,omitempty"`
	// UrgentIdleAfter is the idle time after which it is told.
	// +kubebuilder:default="45m"
	UrgentIdleAfter metav1.Duration `json:"urgentIdleAfter,omitempty"`
	// MaxTokens is the context above which it is asked also in a running turn.
	// +kubebuilder:default=400000
	// +kubebuilder:validation:Minimum=1
	MaxTokens int `json:"maxTokens,omitempty"`
	// RepeatTokens is how much more context makes the same nudge due again.
	// +kubebuilder:default=50000
	// +kubebuilder:validation:Minimum=1
	RepeatTokens int `json:"repeatTokens,omitempty"`
}

type AgentSpec struct {
	Harness Harness `json:"harness"`
	// AuthRef is the AgentAuth Claude logs in with.
	AuthRef ObjectName `json:"authRef"`
	// ClaudeSettings are merged under the managed settings of the operator.
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	ClaudeSettings *apiextensionsv1.JSON `json:"claudeSettings,omitempty"`
	// Envs are environment variables of the agent container.
	Envs         []corev1.EnvVar      `json:"envs,omitempty"`
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
	Proxy        Proxy                `json:"proxy,omitempty"`
	GVisor       GVisor               `json:"gVisor,omitempty"`
	// InitContainers and SidecarContainers are copied into the pod unchecked.
	InitContainers    []corev1.Container `json:"initContainers,omitempty"`
	SidecarContainers []corev1.Container `json:"sidecarContainers,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	StartHooks []Hook `json:"startHooks,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	ResumeHooks []Hook `json:"resumeHooks,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	StopHooks []Hook `json:"stopHooks,omitempty"`
	// StopMessage is typed to Claude when the pod is told to stop.
	// +kubebuilder:default="Stop now. Finish or park your work and write a short handover."
	StopMessage string `json:"stopMessage,omitempty"`
	// +kubebuilder:default=180
	// +kubebuilder:validation:Minimum=30
	TerminationGracePeriodSeconds *int64                            `json:"terminationGracePeriodSeconds,omitempty"`
	SecurityContext               *corev1.PodSecurityContext        `json:"securityContext,omitempty"`
	Volumes                       []corev1.Volume                   `json:"volumes,omitempty"`
	NodeSelector                  map[string]string                 `json:"nodeSelector,omitempty"`
	Tolerations                   []corev1.Toleration               `json:"tolerations,omitempty"`
	Affinity                      *corev1.Affinity                  `json:"affinity,omitempty"`
	TopologySpreadConstraints     []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	ImagePullSecrets              []corev1.LocalObjectReference     `json:"imagePullSecrets,omitempty"`
	PriorityClassName             string                            `json:"priorityClassName,omitempty"`
	ServiceAccountName            string                            `json:"serviceAccountName,omitempty"`
	SchedulerName                 string                            `json:"schedulerName,omitempty"`
	RuntimeClassName              *string                           `json:"runtimeClassName,omitempty"`
	Labels                        map[string]string                 `json:"labels,omitempty"`
	Annotations                   map[string]string                 `json:"annotations,omitempty"`
	// +kubebuilder:default="1h"
	IdleTimeout metav1.Duration `json:"idleTimeout,omitempty"`
	// +kubebuilder:default="4h"
	BackgroundMax metav1.Duration `json:"backgroundMax,omitempty"`
	// TurnMax limits one turn; 0 does not.
	// +kubebuilder:default="0s"
	TurnMax metav1.Duration `json:"turnMax,omitempty"`
	// MaxCrashRestarts is how many times in a row the operator continues a Session by itself
	// after a run that was cut before a turn completed; 0 never does. It waits 30s, then 2m,
	// then 8m each time. Past it the Session ends. An idle run whose pod was stopped does not
	// count.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxCrashRestarts *int32 `json:"maxCrashRestarts,omitempty"`
	// McpServerRefs are the MCP servers of the Sessions of this Agent.
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	McpServerRefs []McpServerRef `json:"mcpServerRefs,omitempty"`
	// McpToolOverrideRefs are the AgentMcpServerToolOverrides of this Agent.
	// +kubebuilder:validation:MaxItems=64
	// +listType=set
	McpToolOverrideRefs []ObjectName `json:"mcpToolOverrideRefs,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	EgressRefs []ObjectName `json:"egressRefs,omitempty"`
	// +optional
	SelfCommand *SelfCommand `json:"selfCommand,omitempty"`
	// +kubebuilder:default={}
	// +optional
	SelfCompaction *SelfCompaction `json:"selfCompaction,omitempty"`
}

// ConditionStatus is the status of the configuration kinds.
type ConditionStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type AgentStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	Login      *AgentLogin        `json:"login,omitempty"`
}

// AgentLogin is the egress rule the operator adds for the login. Header is empty when nothing is put in.
type AgentLogin struct {
	Host   string   `json:"host"`
	Port   int32    `json:"port"`
	Paths  []string `json:"paths"`
	Header string   `json:"header,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=aag,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentSpec   `json:"spec"`
	Status            AgentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Agent `json:"items"`
}
