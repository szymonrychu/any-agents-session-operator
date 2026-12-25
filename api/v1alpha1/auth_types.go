package v1alpha1

import (
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AgentAuthSpec is how the Claude of an Agent logs in.
// +kubebuilder:validation:XValidation:rule="!(has(self.monitorUsage) && self.monitorUsage && has(self.endpoint))",message="monitorUsage works with subscription and apiKey only"
// +kubebuilder:validation:XValidation:rule="(has(self.subscription) ? 1 : 0) + (has(self.apiKey) ? 1 : 0) + (has(self.endpoint) ? 1 : 0) == 1",message="set exactly one of subscription, apiKey and endpoint"
type AgentAuthSpec struct {
	// Subscription is a Claude subscription token.
	Subscription *AuthSecret `json:"subscription,omitempty"`
	// APIKey is an Anthropic API key.
	APIKey *AuthSecret `json:"apiKey,omitempty"`
	// Endpoint is an own server that speaks the Anthropic Messages format.
	Endpoint *AuthEndpoint `json:"endpoint,omitempty"`
	// MonitorUsage reports what this login has used, from the sessions that run with it.
	MonitorUsage bool `json:"monitorUsage,omitempty"`
}

type AuthSecret struct {
	SecretKeyRef SecretKeyRef `json:"secretKeyRef"`
}

type AuthEndpoint struct {
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@]+(/[^?#]*)?$`
	URL string `json:"url"`
	// +kubebuilder:validation:Enum=Authorization;x-api-key
	// +kubebuilder:default=Authorization
	Header       string        `json:"header,omitempty"`
	SecretKeyRef *SecretKeyRef `json:"secretKeyRef,omitempty"`
	Models       *AuthModels   `json:"models,omitempty"`
}

// ModelName is the name of a model of an endpoint. The suffix [1m] asks Claude Code for the long
// context and is not sent.
// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][-A-Za-z0-9._:/@\[\]]{0,127}$`
type ModelName string

// AuthModels are the own models of an endpoint; an absent one sets nothing.
type AuthModels struct {
	Default  ModelName `json:"default,omitempty"`
	Opus     ModelName `json:"opus,omitempty"`
	Sonnet   ModelName `json:"sonnet,omitempty"`
	Haiku    ModelName `json:"haiku,omitempty"`
	Subagent ModelName `json:"subagent,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=aau,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentAuth struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentAuthSpec   `json:"spec"`
	Status            ConditionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentAuthList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentAuth `json:"items"`
}

// ModelNames are the own models of an endpoint as they are sent: distinct, without the suffix [1m].
func (a *AgentAuth) ModelNames() []string {
	if a.Spec.Endpoint == nil || a.Spec.Endpoint.Models == nil {
		return nil
	}
	m := a.Spec.Endpoint.Models
	var out []string
	for _, name := range []ModelName{m.Default, m.Opus, m.Sonnet, m.Haiku, m.Subagent} {
		sent := strings.TrimSuffix(string(name), "[1m]")
		if sent != "" && !slices.Contains(out, sent) {
			out = append(out, sent)
		}
	}
	return out
}
