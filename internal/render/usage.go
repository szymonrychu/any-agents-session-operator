package render

import (
	"errors"
	"fmt"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// AnnotationUsage on a Job names the monitored login of its run, which the pod cannot change.
const AnnotationUsage = "any-agents.io/usage"

// UsageLogin returns the monitored login of an AgentAuth, or nil when it is not monitored.
func UsageLogin(a *v1alpha1.AgentAuth) *metrics.Login {
	if !a.Spec.MonitorUsage {
		return nil
	}
	kind, secret := metrics.KindPercent, a.Spec.Subscription
	if secret == nil {
		kind, secret = metrics.KindCost, a.Spec.APIKey
	}
	if secret == nil {
		return nil
	}
	return &metrics.Login{Auth: a.Namespace + "/" + a.Name, Kind: kind, Secret: secret.SecretKeyRef.Name, Key: secret.SecretKeyRef.Key}
}

// CheckUsageLimit returns why the limit of a pool cannot work with the login, or nil when it can
// or there is no enabled limit.
func CheckUsageLimit(t *v1alpha1.UsageThreshold, a *v1alpha1.AgentAuth) error {
	if t == nil || !t.Enabled {
		return nil
	}
	if t.FiveHour == nil && t.Weekly == nil && t.Cost == nil {
		return errors.New("maxUsageThreshold: set at least one of 5h, weekly and cost")
	}
	login := UsageLogin(a)
	switch {
	case login == nil:
		return fmt.Errorf("maxUsageThreshold: monitorUsage of AgentAuth %q is off", a.Name)
	case login.Kind == metrics.KindPercent && t.Cost != nil:
		return fmt.Errorf("maxUsageThreshold.cost: AgentAuth %q is a subscription, it has 5h and weekly", a.Name)
	case login.Kind == metrics.KindCost && t.FiveHour != nil:
		return fmt.Errorf("maxUsageThreshold.5h: AgentAuth %q is an API key, it has cost", a.Name)
	case login.Kind == metrics.KindCost && t.Weekly != nil:
		return fmt.Errorf("maxUsageThreshold.weekly: AgentAuth %q is an API key, it has cost", a.Name)
	}
	return nil
}
