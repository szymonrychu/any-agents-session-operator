package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// Header is a header the sidecar adds to requests; the agent never sees the value.
type Header struct {
	// +kubebuilder:validation:Pattern=`^[-A-Za-z0-9]+$`
	Name string `json:"name"`
	// Prefix is put before the Secret value, for example "Bearer ".
	// +kubebuilder:validation:Pattern=`^[^{}\r\n]*$`
	Prefix       string       `json:"prefix,omitempty"`
	SecretKeyRef SecretKeyRef `json:"secretKeyRef"`
}

type McpServerSpec struct {
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@]+(/[^?#]*)?$`
	URL     string   `json:"url"`
	Headers []Header `json:"headers,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=amcp,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentMcpServer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              McpServerSpec   `json:"spec"`
	Status            ConditionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentMcpServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentMcpServer `json:"items"`
}

// +kubebuilder:validation:Enum=Allow;Deny
type Action string

const (
	Allow Action = "Allow"
	Deny  Action = "Deny"
)

// +kubebuilder:validation:Enum=GET;HEAD;POST;PUT;PATCH;DELETE;OPTIONS
type Method string

// Path is exact, or ends in /* to cover everything under it.
// +kubebuilder:validation:MaxLength=1024
// +kubebuilder:validation:Pattern=`^/[^*?\[\\]*$|^(/[^*?\[\\]*)?/\*$`
type Path string

// EgressRule allows or denies requests to one host. Deny wins over every Allow.
// +kubebuilder:validation:XValidation:rule="self.action != 'Deny' || !has(self.inject)",message="a Deny rule cannot inject"
type EgressRule struct {
	// Host is an exact DNS name; no wildcard, no IP address.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?\.)*[a-z]([-a-z0-9]*[a-z0-9])?$`
	Host string `json:"host"`
	// +kubebuilder:default=443
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// +kubebuilder:default=https
	// +kubebuilder:validation:Enum=http;https
	Scheme string `json:"scheme,omitempty"`
	// Methods empty means every method.
	Methods []Method `json:"methods,omitempty"`
	// Paths empty means every path.
	Paths []Path `json:"paths,omitempty"`
	// +kubebuilder:default=Allow
	Action Action  `json:"action,omitempty"`
	Inject *Header `json:"inject,omitempty"`
}

type HttpEgressSpec struct {
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Rules []EgressRule `json:"rules"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=aeg,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentHttpEgress struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              HttpEgressSpec  `json:"spec"`
	Status            ConditionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentHttpEgressList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentHttpEgress `json:"items"`
}
