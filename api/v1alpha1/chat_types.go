package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// ChatRef puts a Session, or the Sessions of a pool, into a room.
type ChatRef struct {
	// Name is an AgentsChat of the same namespace.
	Name ObjectName `json:"name"`
	// AllowNewSessions lets the session start sessions in the pools of the room.
	AllowNewSessions bool `json:"allowNewSessions,omitempty"`
	// AllowRoomMessages lets the session send a message to the whole room at once.
	AllowRoomMessages bool `json:"allowRoomMessages,omitempty"`
}

type AgentsChatSpec struct {
	// StartPrompt is a Go template for a session that a message starts; empty: the default text.
	// +kubebuilder:validation:MaxLength=262144
	StartPrompt string `json:"startPrompt,omitempty"`
	// FollowupPrompt goes to a living session; empty: the default text.
	// +kubebuilder:validation:MaxLength=262144
	FollowupPrompt string `json:"followupPrompt,omitempty"`
	// HistoryHours is how long a message stays readable; 0: not at all.
	// +kubebuilder:default=72
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=87600
	HistoryHours *int32 `json:"historyHours,omitempty"`
	// EnableSlashCommands lets a text that is a "/" command run in the session it goes to.
	// +kubebuilder:default=false
	EnableSlashCommands bool `json:"enableSlashCommands,omitempty"`
	// EnableAtCommands lets an "@" in a text attach a file or start a subagent there.
	// +kubebuilder:default=false
	EnableAtCommands bool `json:"enableAtCommands,omitempty"`
	// EnableExclCommands lets a text that starts with "!" run in the shell there.
	// +kubebuilder:default=false
	EnableExclCommands bool `json:"enableExclCommands,omitempty"`
}

type AgentsChatStatus struct {
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AgentsChat is a room whose sessions send each other messages.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=achat,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentsChat struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentsChatSpec   `json:"spec"`
	Status            AgentsChatStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentsChatList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentsChat `json:"items"`
}
