package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// McpAuth is how to log in to an MCP server.
// +kubebuilder:validation:XValidation:rule="(has(self.token) ? 1 : 0) + (has(self.userPassword) ? 1 : 0) + (has(self.oidc) ? 1 : 0) == 1",message="set exactly one of token, userPassword and oidc"
type McpAuth struct {
	// Token is sent as "Authorization: Bearer <value>".
	Token *McpTokenAuth `json:"token,omitempty"`
	// UserPassword is sent as HTTP Basic.
	UserPassword *McpUserPasswordAuth `json:"userPassword,omitempty"`
	Oidc         *McpOidcAuth         `json:"oidc,omitempty"`
}

type McpTokenAuth struct {
	SecretRef SecretKeyRef `json:"secretRef"`
}

type McpUserPasswordAuth struct {
	UsernameRef SecretKeyRef `json:"usernameRef"`
	PasswordRef SecretKeyRef `json:"passwordRef"`
}

// +kubebuilder:validation:Enum=ClientCredentials;RefreshToken
type OidcGrant string

const (
	GrantClientCredentials OidcGrant = "ClientCredentials"
	GrantRefreshToken      OidcGrant = "RefreshToken"
)

// McpOidcAuth gets access tokens from an OAuth token endpoint.
// +kubebuilder:validation:XValidation:rule="(self.grant == 'RefreshToken') == has(self.refreshTokenRef)",message="set refreshTokenRef for the grant RefreshToken and for no other"
// +kubebuilder:validation:XValidation:rule="self.grant != 'ClientCredentials' || has(self.clientSecretRef)",message="the grant ClientCredentials needs clientSecretRef"
type McpOidcAuth struct {
	Grant OidcGrant `json:"grant"`
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@]+(/[^#]*)?$`
	TokenURL string `json:"tokenURL"`
	// +kubebuilder:validation:MinLength=1
	ClientID        string        `json:"clientID"`
	ClientSecretRef *SecretKeyRef `json:"clientSecretRef,omitempty"`
	RefreshTokenRef *SecretKeyRef `json:"refreshTokenRef,omitempty"`
	Scopes          []string      `json:"scopes,omitempty"`
}

// McpHeader is an extra header of the requests to an MCP server.
// +kubebuilder:validation:XValidation:rule="has(self.value) != has(self.secretRef)",message="set exactly one of value and secretRef"
type McpHeader struct {
	// +kubebuilder:validation:Pattern=`^[-A-Za-z0-9]+$`
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^[^\r\n]*$`
	Value     string        `json:"value,omitempty"`
	SecretRef *SecretKeyRef `json:"secretRef,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="!has(self.auth) || !has(self.headers) || self.headers.all(h, !h.name.matches('^(?i)authorization$'))",message="headers cannot set Authorization when auth is set"
// +kubebuilder:validation:XValidation:rule="!has(self.headers) || self.headers.all(h, !h.name.matches('^(?i)x-aaso-'))",message="headers cannot start with X-Aaso-"
type McpServerSpec struct {
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@]+(/[^?#]*)?$`
	URL string `json:"url"`
	// Auth unset means no login.
	Auth *McpAuth `json:"auth,omitempty"`
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	Headers []McpHeader `json:"headers,omitempty"`
	// SessionHeaders tells the server the namespace, name and uid of the calling Session.
	SessionHeaders bool `json:"sessionHeaders,omitempty"`
}

type AgentMcpServerStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Tools are the names the server listed last.
	Tools              []string     `json:"tools,omitempty"`
	LastDiscovered     *metav1.Time `json:"lastDiscovered,omitempty"`
	ObservedGeneration int64        `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=amcp,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentMcpServer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              McpServerSpec        `json:"spec"`
	Status            AgentMcpServerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentMcpServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentMcpServer `json:"items"`
}

// McpToolOverrideSpec renames or redescribes one tool of one server.
// +kubebuilder:validation:XValidation:rule="has(self.name) || has(self.description)",message="set name or description"
type McpToolOverrideSpec struct {
	McpServerRef ObjectName `json:"mcpServerRef"`
	// Tool is the name the server gives the tool.
	Tool ToolName `json:"tool"`
	// Name is what the agent sees and calls instead.
	Name ToolName `json:"name,omitempty"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16384
	Description string `json:"description,omitempty"`
}

// McpTool is a tool as its server describes it.
type McpTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type McpToolOverrideStatus struct {
	// Original is the tool the override replaces.
	Original *McpTool `json:"original,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=amto,categories=any-agents
// +kubebuilder:printcolumn:name="Server",type=string,JSONPath=`.spec.mcpServerRef`
// +kubebuilder:printcolumn:name="Tool",type=string,JSONPath=`.spec.tool`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentMcpServerToolOverride struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              McpToolOverrideSpec   `json:"spec"`
	Status            McpToolOverrideStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentMcpServerToolOverrideList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentMcpServerToolOverride `json:"items"`
}
