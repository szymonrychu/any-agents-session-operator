package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// +kubebuilder:validation:XValidation:rule="!(has(self.key) && has(self.reuse) && self.reuse)",message="set key or reuse, not both"
type ScheduleSpec struct {
	// PoolRef is a SessionPool of the same namespace.
	PoolRef ObjectName `json:"poolRef"`
	// Schedule is five cron fields, or @daily and the like.
	// +kubebuilder:validation:MinLength=1
	Schedule string `json:"schedule"`
	// +kubebuilder:default="Etc/UTC"
	TimeZone string `json:"timeZone,omitempty"`
	// Reuse sends a run to the session of this Schedule while it is alive.
	Reuse bool `json:"reuse,omitempty"`
	// Key is static text, not with reuse.
	Key SessionKey `json:"key,omitempty"`
	// QueueMissed makes up a missed run instead of dropping it.
	QueueMissed bool `json:"queueMissed,omitempty"`
	// StartPrompt is plain text.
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

type ScheduleStatus struct {
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`
	NextScheduleTime *metav1.Time `json:"nextScheduleTime,omitempty"`
	// ObservedSchedule is "<timeZone> <schedule>" the next time was counted from.
	ObservedSchedule string `json:"observedSchedule,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sched,categories=any-agents
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Schedule",type=string,JSONPath=`.spec.schedule`
// A string: a date column prints a time to come as invalid.
// +kubebuilder:printcolumn:name="Next",type=string,JSONPath=`.status.nextScheduleTime`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Schedule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ScheduleSpec   `json:"spec"`
	Status            ScheduleStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ScheduleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Schedule `json:"items"`
}
