package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnvVar is an environment variable of the agent container, literal or from a Secret.
// +kubebuilder:validation:XValidation:rule="!(has(self.value) && has(self.secretKeyRef))",message="set value or secretKeyRef, not both"
type EnvVar struct {
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z][-._a-zA-Z0-9]*$`
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
	// +optional
	SecretKeyRef *SecretKeyRef `json:"secretKeyRef,omitempty"`
}

// Scripts are shell texts the wrapper runs in the agent container.
type Scripts struct {
	Start  string `json:"start,omitempty"`
	Resume string `json:"resume,omitempty"`
	Stop   string `json:"stop,omitempty"`
}

// PodOverrides are the pod fields an Agent may set. The operator refuses values that would
// weaken the sandbox; the host fields exist only to be refused by name.
type PodOverrides struct {
	Resources                     *corev1.ResourceRequirements  `json:"resources,omitempty"`
	SecurityContext               *corev1.SecurityContext       `json:"securityContext,omitempty"`
	PodSecurityContext            *corev1.PodSecurityContext    `json:"podSecurityContext,omitempty"`
	NodeSelector                  map[string]string             `json:"nodeSelector,omitempty"`
	Affinity                      *corev1.Affinity              `json:"affinity,omitempty"`
	Tolerations                   []corev1.Toleration           `json:"tolerations,omitempty"`
	PriorityClassName             string                        `json:"priorityClassName,omitempty"`
	ImagePullSecrets              []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	ServiceAccountName            string                        `json:"serviceAccountName,omitempty"`
	Annotations                   map[string]string             `json:"annotations,omitempty"`
	Labels                        map[string]string             `json:"labels,omitempty"`
	TerminationGracePeriodSeconds *int64                        `json:"terminationGracePeriodSeconds,omitempty"`
	Volumes                       []corev1.Volume               `json:"volumes,omitempty"`
	VolumeMounts                  []corev1.VolumeMount          `json:"volumeMounts,omitempty"`
	HostNetwork                   bool                          `json:"hostNetwork,omitempty"`
	HostPID                       bool                          `json:"hostPID,omitempty"`
	HostIPC                       bool                          `json:"hostIPC,omitempty"`
	ShareProcessNamespace         bool                          `json:"shareProcessNamespace,omitempty"`
}

type AgentSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// ClaudeSettings are merged under the managed settings of the operator.
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	ClaudeSettings *apiextensionsv1.JSON `json:"claudeSettings,omitempty"`
	Env            []EnvVar              `json:"env,omitempty"`
	Scripts        Scripts               `json:"scripts,omitempty"`
	// +kubebuilder:default="1h"
	IdleTimeout metav1.Duration `json:"idleTimeout,omitempty"`
	// +kubebuilder:default="4h"
	BackgroundMax metav1.Duration `json:"backgroundMax,omitempty"`
	// TurnMax limits one turn; 0 does not.
	// +kubebuilder:default="0s"
	TurnMax metav1.Duration `json:"turnMax,omitempty"`
	Pod     PodOverrides    `json:"pod,omitempty"`
	// MaxCrashRestarts is how many times in a row the operator continues a Session by itself
	// after a run that was cut before a turn completed; 0 never does. It waits 30s, then 2m,
	// then 8m each time. Past it the Session is Failed until a new message.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxCrashRestarts *int32 `json:"maxCrashRestarts,omitempty"`
}

// ConditionStatus is the status of the configuration kinds.
type ConditionStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=aag,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentSpec       `json:"spec"`
	Status            ConditionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Agent `json:"items"`
}
