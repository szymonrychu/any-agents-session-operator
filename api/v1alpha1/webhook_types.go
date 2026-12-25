package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// WebhookSecret is where the sender puts its proof and the Secret it is checked against.
type WebhookSecret struct {
	// Header empty means the default of the login way.
	Header       string       `json:"header,omitempty"`
	SecretKeyRef SecretKeyRef `json:"secretKeyRef"`
}

// WebhookAuth is the login of a sender.
// +kubebuilder:validation:XValidation:rule="has(self.hmac) != has(self.token)",message="set exactly one of hmac and token"
type WebhookAuth struct {
	// HMAC is SHA-256 of the body in hex, with or without "sha256="; default header X-Hub-Signature-256.
	HMAC *WebhookSecret `json:"hmac,omitempty"`
	// Token is the secret itself; default header Authorization, with "Bearer ".
	Token *WebhookSecret `json:"token,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="!(has(self.key) && has(self.reuse) && self.reuse)",message="set key or reuse, not both"
type WebhookSpec struct {
	// PoolRef is a SessionPool of the same namespace.
	PoolRef ObjectName `json:"poolRef"`
	// Path is the last part of the address; empty: the uid of the Webhook.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9]([A-Za-z0-9._-]{0,126}[A-Za-z0-9])?$`
	Path string `json:"path,omitempty"`
	// Auth empty means anyone who knows the address starts sessions.
	Auth *WebhookAuth `json:"auth,omitempty"`
	// Filter is one CEL expression over body and header.
	// +kubebuilder:validation:MaxLength=16384
	Filter string `json:"filter,omitempty"`
	// Reuse sends later events to the session of this Webhook while it is alive.
	Reuse bool `json:"reuse,omitempty"`
	// Key is static text, not with reuse.
	Key SessionKey `json:"key,omitempty"`
	// StartPrompt is a Go template over body and header.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=262144
	StartPrompt string `json:"startPrompt"`
	// FollowupPrompt goes to a living session; empty: StartPrompt.
	// +kubebuilder:validation:MaxLength=262144
	FollowupPrompt string `json:"followupPrompt,omitempty"`
	// HistoryHours is how long an entry of the trigger log stays; 0: none.
	// +kubebuilder:default=72
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=87600
	HistoryHours *int32 `json:"historyHours,omitempty"`
}

type WebhookStatus struct {
	// URL is the address events are sent to.
	URL string `json:"url,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=wh,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Webhook struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              WebhookSpec   `json:"spec"`
	Status            WebhookStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type WebhookList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Webhook `json:"items"`
}
