package metrics

import "time"

// What a monitored login reports: the windows of a subscription, or the dollars of an API key.
const KindPercent, KindCost = "percent", "cost"

// Login is the monitored login a run was made with. Auth is "namespace/name".
type Login struct{ Auth, Kind, Secret, Key string }

// Credential is what percentages belong to: two AgentAuths of one Secret share them.
type Credential struct{ Namespace, Secret, Key string }

// Window is the last figure of a rate limit window and when it was reported.
type Window struct {
	Percent      float64
	ResetsAt, At time.Time
}

// Usage is what the logins have used.
type Usage struct {
	Windows map[Credential]map[string]Window // only those whose reset is ahead
	Cost    map[string]float64               // of this month, by Login.Auth
}
