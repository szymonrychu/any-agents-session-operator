package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// VolumeClaimTemplate is a PersistentVolumeClaim the operator makes for one Session.
// +kubebuilder:validation:XValidation:rule="has(self.spec.accessModes) && size(self.spec.accessModes) > 0",message="spec.accessModes is required"
// +kubebuilder:validation:XValidation:rule="has(self.spec.resources) && has(self.spec.resources.requests) && 'storage' in self.spec.resources.requests",message="spec.resources.requests.storage is required"
type VolumeClaimTemplate struct {
	Metadata VolumeClaimMetadata              `json:"metadata"`
	Spec     corev1.PersistentVolumeClaimSpec `json:"spec"`
}

// VolumeClaimMetadata is what a VolumeClaimTemplate says about its claim.
type VolumeClaimMetadata struct {
	// Name is the name of the volume in the pod.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name        string            `json:"name"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// ObjectName is the name of another object of the namespace.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
type ObjectName string

// SessionSpec is immutable except stop and description; prompt is set once, with labels and priority.
// +kubebuilder:validation:XValidation:rule="self.agentRef == oldSelf.agentRef",message="agentRef is immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.prompt) || (has(self.prompt) && self.prompt == oldSelf.prompt)",message="prompt is immutable once set"
// +kubebuilder:validation:XValidation:rule="has(self.volumeClaimTemplates) == has(oldSelf.volumeClaimTemplates) && (!has(self.volumeClaimTemplates) || self.volumeClaimTemplates == oldSelf.volumeClaimTemplates)",message="volumeClaimTemplates is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.volumeMounts) == has(oldSelf.volumeMounts) && (!has(self.volumeMounts) || self.volumeMounts == oldSelf.volumeMounts)",message="volumeMounts is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.priority) == has(oldSelf.priority) && (!has(self.priority) || self.priority == oldSelf.priority)) || (!has(oldSelf.prompt) && has(self.prompt))",message="priority is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.labels) == has(oldSelf.labels) && (!has(self.labels) || self.labels == oldSelf.labels)) || (!has(oldSelf.prompt) && has(self.prompt))",message="labels is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.poolRef) == has(oldSelf.poolRef) && (!has(self.poolRef) || self.poolRef == oldSelf.poolRef)",message="poolRef is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.chatRefs) == has(oldSelf.chatRefs) && (!has(self.chatRefs) || self.chatRefs == oldSelf.chatRefs)",message="chatRefs is immutable"
type SessionSpec struct {
	AgentRef ObjectName `json:"agentRef"`
	// +kubebuilder:validation:MaxLength=262144
	Prompt string `json:"prompt,omitempty"`
	// VolumeClaimTemplates are the volumes of this Session alone.
	// +kubebuilder:validation:MaxItems=16
	VolumeClaimTemplates []VolumeClaimTemplate `json:"volumeClaimTemplates,omitempty"`
	// VolumeMounts are where the agent container has them.
	// +kubebuilder:validation:MaxItems=16
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
	Priority     int32                `json:"priority,omitempty"`
	// +kubebuilder:validation:MaxProperties=64
	Labels  map[string]LabelValue `json:"labels,omitempty"`
	PoolRef ObjectName            `json:"poolRef,omitempty"`
	Stop    bool                  `json:"stop,omitempty"`
	// ChatRefs are the rooms the Session is in.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	ChatRefs []ChatRef `json:"chatRefs,omitempty"`
	// Description is what the list of the members of a room says about the Session.
	Description string `json:"description,omitempty"`
}

// +kubebuilder:validation:MaxLength=256
type LabelValue string

// +kubebuilder:validation:Enum=Queued;Warm;Starting;Running;Finished;Failed
type SessionPhase string

const (
	PhaseQueued   SessionPhase = "Queued"
	PhaseWarm     SessionPhase = "Warm"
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

// +kubebuilder:validation:XValidation:rule="!has(self.warmSessions) || self.warmSessions <= self.maxSessions",message="warmSessions must not be above maxSessions"
type SessionPoolSpec struct {
	AgentRef ObjectName `json:"agentRef"`
	// VolumeClaimTemplates and VolumeMounts are copied into the new Sessions of the pool.
	// +kubebuilder:validation:MaxItems=16
	VolumeClaimTemplates []VolumeClaimTemplate `json:"volumeClaimTemplates,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxSessions int32 `json:"maxSessions"`
	// WarmSessions is how many empty Sessions the pool keeps ready for its next events.
	// +kubebuilder:validation:Minimum=0
	WarmSessions int32 `json:"warmSessions,omitempty"`
	// HistoryHours is how long a finished run stays readable; 0: no history.
	// A pointer: a 0 written by a Go client would turn into the default otherwise.
	// +kubebuilder:default=72
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=87600
	HistoryHours *int32 `json:"historyHours,omitempty"`
	// ChatRefs are the rooms of the pool, copied into its new Sessions.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	ChatRefs []ChatRef `json:"chatRefs,omitempty"`
	// Description is copied into the new Sessions of the pool.
	Description string `json:"description,omitempty"`
	// MaxUsageThreshold holds new Sessions back while the login of the Agent has used this much.
	MaxUsageThreshold *UsageThreshold `json:"maxUsageThreshold,omitempty"`
}

// UsageThreshold is the limit of a pool: percentages for a subscription, dollars for an API key.
type UsageThreshold struct {
	// Enabled switches the check on.
	Enabled bool `json:"enabled,omitempty"`
	// FiveHour is percent of the 5 hour window.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	FiveHour *int32 `json:"5h,omitempty"`
	// Weekly is percent of the weekly window.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	Weekly *int32 `json:"weekly,omitempty"`
	// Cost is dollars per calendar month.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:ExclusiveMinimum=true
	Cost *float64 `json:"cost,omitempty"`
}

type SessionPoolStatus struct {
	Queued  int32 `json:"queued"`
	Running int32 `json:"running"`
	// Warm counts the empty Sessions whose pod is up.
	Warm int32 `json:"warm,omitempty"`
	// TokenHash is the SHA-256 of the pool's token in hex; empty: the pool is closed.
	TokenHash string `json:"tokenHash,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ConditionTokenReady tells whether a pool has the token its TokenHash names.
const ConditionTokenReady = "TokenReady"

// ConditionWithinUsageLimit tells whether the login of a pool is below its maxUsageThreshold.
const ConditionWithinUsageLimit = "WithinUsageLimit"

// HashToken is what TokenHash holds of a token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=spool,categories=any-agents
// +kubebuilder:printcolumn:name="Queued",type=integer,JSONPath=`.status.queued`
// +kubebuilder:printcolumn:name="Running",type=integer,JSONPath=`.status.running`
// +kubebuilder:printcolumn:name="Warm",type=integer,JSONPath=`.status.warm`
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
