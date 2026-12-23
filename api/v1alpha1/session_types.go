package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeTemplate is a PVC the operator creates for one Session.
type VolumeTemplate struct {
	StorageClassName *string           `json:"storageClassName,omitempty"`
	Size             resource.Quantity `json:"size"`
	// +kubebuilder:validation:MaxItems=4
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
}

// Mount is a volume of the agent container.
// +kubebuilder:validation:XValidation:rule="has(self.existingClaim) != has(self.template)",message="set exactly one of existingClaim and template"
type Mount struct {
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^/`
	MountPath string `json:"mountPath"`
	// +kubebuilder:validation:MaxLength=1024
	SubPath  string `json:"subPath,omitempty"`
	ReadOnly bool   `json:"readOnly,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	ExistingClaim string          `json:"existingClaim,omitempty"`
	Template      *VolumeTemplate `json:"template,omitempty"`
}

// ObjectName is the name of another object of the namespace.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
type ObjectName string

// SessionSpec is immutable except stop.
// +kubebuilder:validation:XValidation:rule="self.agentRef == oldSelf.agentRef",message="agentRef is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.prompt) == has(oldSelf.prompt) && (!has(self.prompt) || self.prompt == oldSelf.prompt)",message="prompt is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.mcpServerRefs) == has(oldSelf.mcpServerRefs) && (!has(self.mcpServerRefs) || self.mcpServerRefs == oldSelf.mcpServerRefs)",message="mcpServerRefs is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.egressRefs) == has(oldSelf.egressRefs) && (!has(self.egressRefs) || self.egressRefs == oldSelf.egressRefs)",message="egressRefs is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.mounts) == has(oldSelf.mounts) && (!has(self.mounts) || self.mounts == oldSelf.mounts)",message="mounts is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.priority) == has(oldSelf.priority) && (!has(self.priority) || self.priority == oldSelf.priority)",message="priority is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.labels) == has(oldSelf.labels) && (!has(self.labels) || self.labels == oldSelf.labels)",message="labels is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.poolRef) == has(oldSelf.poolRef) && (!has(self.poolRef) || self.poolRef == oldSelf.poolRef)",message="poolRef is immutable"
type SessionSpec struct {
	AgentRef ObjectName `json:"agentRef"`
	// +kubebuilder:validation:MaxLength=262144
	Prompt string `json:"prompt,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	McpServerRefs []ObjectName `json:"mcpServerRefs,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	EgressRefs []ObjectName `json:"egressRefs,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	Mounts   []Mount `json:"mounts,omitempty"`
	Priority int32   `json:"priority,omitempty"`
	// +kubebuilder:validation:MaxProperties=32
	Labels  map[string]LabelValue `json:"labels,omitempty"`
	PoolRef ObjectName            `json:"poolRef,omitempty"`
	Stop    bool                  `json:"stop,omitempty"`
}

// +kubebuilder:validation:MaxLength=256
type LabelValue string

// +kubebuilder:validation:Enum=Queued;Starting;Running;Finished;Failed
type SessionPhase string

const (
	PhaseQueued   SessionPhase = "Queued"
	PhaseStarting SessionPhase = "Starting"
	PhaseRunning  SessionPhase = "Running"
	PhaseFinished SessionPhase = "Finished"
	PhaseFailed   SessionPhase = "Failed"
)

type SessionStatus struct {
	Phase           SessionPhase `json:"phase,omitempty"`
	Run             int32        `json:"run,omitempty"`
	JobName         string       `json:"jobName,omitempty"`
	PodIP           string       `json:"podIP,omitempty"`
	ClaudeSessionID string       `json:"claudeSessionID,omitempty"`
	QueuePosition   int32        `json:"queuePosition,omitempty"`
	Unread          int32        `json:"unread,omitempty"`
	LastActivity    *metav1.Time `json:"lastActivity,omitempty"`
	Message         string       `json:"message,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	// StartFailures counts the runs in a row that ended before claude was ready.
	StartFailures int32 `json:"startFailures,omitempty"`
	// FailedAgentGeneration is the generation of the Agent the last of them used.
	FailedAgentGeneration int64 `json:"failedAgentGeneration,omitempty"`
	// Restarts counts the times in a row the operator continued the Session after a crash.
	Restarts int32 `json:"restarts,omitempty"`
}

// The name is at most 52 characters: it prefixes Job names, which end up in pod labels.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 52",message="name must be at most 52 characters"
// +kubebuilder:resource:shortName=ses,categories=any-agents
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Run",type=integer,JSONPath=`.status.run`
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Session struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SessionSpec   `json:"spec"`
	Status            SessionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SessionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Session `json:"items"`
}

type SessionPoolSpec struct {
	AgentRef      ObjectName   `json:"agentRef"`
	McpServerRefs []ObjectName `json:"mcpServerRefs,omitempty"`
	EgressRefs    []ObjectName `json:"egressRefs,omitempty"`
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Mounts []Mount `json:"mounts,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxSessions int32 `json:"maxSessions"`
	// +kubebuilder:default="168h"
	TTLAfterLastActivity metav1.Duration `json:"ttlAfterLastActivity,omitempty"`
	AccessTokenSecretRef SecretKeyRef    `json:"accessTokenSecretRef"`
}

type SessionPoolStatus struct {
	Queued  int32 `json:"queued"`
	Running int32 `json:"running"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=spool,categories=any-agents
// +kubebuilder:printcolumn:name="Queued",type=integer,JSONPath=`.status.queued`
// +kubebuilder:printcolumn:name="Running",type=integer,JSONPath=`.status.running`
// +kubebuilder:printcolumn:name="Max",type=integer,JSONPath=`.spec.maxSessions`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type SessionPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SessionPoolSpec   `json:"spec"`
	Status            SessionPoolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type SessionPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SessionPool `json:"items"`
}
