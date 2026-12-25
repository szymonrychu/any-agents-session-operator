package v1alpha1

// SecretKeyRef names one key of a Secret in the same namespace.
type SecretKeyRef struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key"`
}

// ConditionAccepted tells whether the operator can use an object.
const ConditionAccepted = "Accepted"

// SessionKey means what "key" of POST /v1/messages means: the event goes to the living session
// of the pool with this key, else it starts one that has it.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=256
// +kubebuilder:validation:Pattern=`^[\p{L}\p{M}\p{N}\p{P}\p{S} ]*$`
// +kubebuilder:validation:XValidation:rule="!self.startsWith('webhook/') && !self.startsWith('schedule/')",message="a key cannot start with webhook/ or schedule/"
type SessionKey string
