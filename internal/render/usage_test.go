package render_test

import (
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

func monitored(name string, spec v1alpha1.AgentAuthSpec) *v1alpha1.AgentAuth {
	spec.MonitorUsage = true
	return &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "sessions"}, Spec: spec}
}

func TestCheckUsageLimit(t *testing.T) {
	key := &v1alpha1.AuthSecret{SecretKeyRef: loginKey}
	subscription := monitored("claude", v1alpha1.AgentAuthSpec{Subscription: key})
	apiKey := monitored("key", v1alpha1.AgentAuthSpec{APIKey: key})
	off := subscription.DeepCopy()
	off.Spec.MonitorUsage = false
	percent, dollars := ptr.To[int32](80), ptr.To(25.5)
	on := func(fiveHour, weekly *int32, cost *float64) *v1alpha1.UsageThreshold {
		return &v1alpha1.UsageThreshold{Enabled: true, FiveHour: fiveHour, Weekly: weekly, Cost: cost}
	}
	for name, c := range map[string]struct {
		limit *v1alpha1.UsageThreshold
		auth  *v1alpha1.AgentAuth
		want  string
	}{
		"none":             {nil, off, ""},
		"not enabled":      {&v1alpha1.UsageThreshold{Weekly: percent, Cost: dollars}, off, ""},
		"percentages":      {on(percent, percent, nil), subscription, ""},
		"cost":             {on(nil, nil, dollars), apiKey, ""},
		"no number":        {on(nil, nil, nil), subscription, `maxUsageThreshold: set at least one of 5h, weekly and cost`},
		"not monitored":    {on(nil, percent, nil), off, `maxUsageThreshold: monitorUsage of AgentAuth "claude" is off`},
		"cost on a token":  {on(nil, nil, dollars), subscription, `maxUsageThreshold.cost: AgentAuth "claude" is a subscription, it has 5h and weekly`},
		"5h on an API key": {on(percent, nil, nil), apiKey, `maxUsageThreshold.5h: AgentAuth "key" is an API key, it has cost`},
		"weekly on a key":  {on(nil, percent, nil), apiKey, `maxUsageThreshold.weekly: AgentAuth "key" is an API key, it has cost`},
	} {
		got := ""
		if err := render.CheckUsageLimit(c.limit, c.auth); err != nil {
			got = err.Error()
		}
		if got != c.want {
			t.Errorf("%s: got %q, want %q", name, got, c.want)
		}
	}
}

func TestAMonitoredRun(t *testing.T) {
	key := &v1alpha1.AuthSecret{SecretKeyRef: loginKey}
	for kind, spec := range map[string]v1alpha1.AgentAuthSpec{
		"percent": {Subscription: key},
		"cost":    {APIKey: key},
	} {
		in := goldenInput()
		in.Auth = monitored("claude", spec)
		job := mustRender(t, in).Job
		same(t, kind+" annotation", job.Annotations[render.AnnotationUsage],
			`{"Auth":"sessions/claude","Kind":"`+kind+`","Secret":"model-token","Key":"token"}`)
		same(t, kind+" variable", env(job.Spec.Template.Spec.Containers[0], "WRAPPER_USAGE"), map[string]string{"WRAPPER_USAGE": kind})

		in.Auth.Spec.MonitorUsage = false
		job = mustRender(t, in).Job
		if _, ok := job.Annotations[render.AnnotationUsage]; ok {
			t.Errorf("%s: annotated without monitorUsage", kind)
		}
		same(t, kind+" without", env(job.Spec.Template.Spec.Containers[0], "WRAPPER_USAGE"), map[string]string{})
	}

	in := goldenInput()
	in.Auth = monitored("claude", v1alpha1.AgentAuthSpec{Subscription: key})
	in.Agent.Spec.ClaudeSettings = &apiextensionsv1.JSON{Raw: []byte(`{"statusLine":{"type":"command","command":"x"}}`)}
	_, err := render.AgentLogin(in.Agent.Spec, in.Auth, nil)
	if want := "claudeSettings.statusLine: agentauth claude monitors the usage with it"; err == nil || err.Error() != want {
		t.Errorf("own statusLine: got %v", err)
	}
	in.Auth.Spec.MonitorUsage = false
	mustRender(t, in)
}
