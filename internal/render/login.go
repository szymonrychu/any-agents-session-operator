package render

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

const anthropicHost = "api.anthropic.com"

// switchedOff are the variables with which a cloned project would take the login elsewhere.
// Model variables are not here: without own models a project may choose its model.
var switchedOff = []string{
	"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "ANTHROPIC_CUSTOM_HEADERS", "ANTHROPIC_PROFILE",
	"ANTHROPIC_FEDERATION_RULE_ID", "ANTHROPIC_ORGANIZATION_ID", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX",
	"CLAUDE_CODE_USE_FOUNDRY", "CLAUDE_CODE_USE_MANTLE", "CLAUDE_CODE_USE_ANTHROPIC_AWS", "CLAUDE_CODE_USE_ANTHROPIC_GOOGLE_CLOUD",
}

// login returns the egress rule of an AgentAuth and the variables of the agent container. They
// hold the placeholder where Claude wants a credential; the sidecar puts the real one in.
func login(a *v1alpha1.AgentAuth) (rule, []corev1.EnvVar, error) {
	origin := "agentauth " + a.Name
	var vars []corev1.EnvVar
	add := func(name, value string) {
		if value != "" {
			vars = append(vars, corev1.EnvVar{Name: name, Value: value})
		}
	}
	var (
		r        rule
		base     string
		variable string
		header   = "Authorization"
		key      *v1alpha1.SecretKeyRef
	)
	s := a.Spec
	switch {
	case s.Subscription != nil && s.APIKey == nil && s.Endpoint == nil:
		r = rule{host: anthropicHost, port: 443, scheme: "https"}
		variable, key = "CLAUDE_CODE_OAUTH_TOKEN", &s.Subscription.SecretKeyRef
	case s.APIKey != nil && s.Subscription == nil && s.Endpoint == nil:
		r = rule{host: anthropicHost, port: 443, scheme: "https"}
		variable, header, key = "ANTHROPIC_API_KEY", "x-api-key", &s.APIKey.SecretKeyRef
	case s.Endpoint != nil && s.Subscription == nil && s.APIKey == nil:
		e := s.Endpoint
		var err error
		if r, err = destination(origin, "spec.endpoint.url", e.URL, false); err != nil {
			return rule{}, nil, err
		}
		base = strings.TrimRight(r.paths[0], "/")
		variable, key = "ANTHROPIC_AUTH_TOKEN", e.SecretKeyRef
		if e.Header == "x-api-key" {
			variable, header = "ANTHROPIC_API_KEY", e.Header
		}
	default:
		return rule{}, nil, fmt.Errorf("%s: spec: set exactly one of subscription, apiKey and endpoint", origin)
	}
	r.origin, r.anyHTTP = origin, true
	r.methods, r.paths = []string{"POST"}, []string{base + "/v1/messages", base + "/v1/messages/*"}
	if key != nil {
		r.inject = &v1alpha1.Header{Name: header, SecretKeyRef: *key}
		if header == "Authorization" {
			r.inject.Prefix = "Bearer "
		}
	}

	add(variable, placeholder)
	if e := s.Endpoint; e != nil {
		add("ANTHROPIC_BASE_URL", strings.TrimRight(e.URL, "/"))
		if m := e.Models; m != nil {
			add("ANTHROPIC_MODEL", string(m.Default))
			add("ANTHROPIC_DEFAULT_OPUS_MODEL", string(m.Opus))
			add("ANTHROPIC_DEFAULT_SONNET_MODEL", string(m.Sonnet))
			add("ANTHROPIC_DEFAULT_HAIKU_MODEL", string(m.Haiku))
			add("CLAUDE_CODE_SUBAGENT_MODEL", string(m.Subagent))
		}
	}
	return r, vars, nil
}

// ValidateAuth reports an AgentAuth no run could use.
func ValidateAuth(a *v1alpha1.AgentAuth) error {
	_, _, err := login(a)
	return err
}

// AgentLogin returns the login rule of an Agent for its status, or why its spec, its AgentAuth
// and its egress rules do not go together.
func AgentLogin(spec v1alpha1.AgentSpec, a *v1alpha1.AgentAuth, egresses []*v1alpha1.AgentHttpEgress) (*v1alpha1.AgentLogin, error) {
	r, _, err := login(a)
	if err != nil {
		return nil, err
	}
	service := func(host string) string { return strings.TrimSuffix(host, ".cluster.local") }
	for _, e := range egresses {
		for i, own := range e.Spec.Rules {
			if o := toRule("", own); o.port == r.port && service(o.host) == service(r.host) {
				return nil, fmt.Errorf("agenthttpegress %s: spec.rules[%d]: %s is the login host of agentauth %s, the operator makes its rule",
					e.Name, i, r.dest(), a.Name)
			}
		}
	}
	if err := refuseModelSettings(spec, a); err != nil {
		return nil, err
	}
	if err := refuseStatusLine(spec, a); err != nil {
		return nil, err
	}
	out := &v1alpha1.AgentLogin{Host: r.host, Port: r.port, Paths: r.paths}
	if r.inject != nil {
		out.Header = r.inject.Name
	}
	return out, nil
}

// loginEnv reports the variables that decide where Claude logs in and which models it asks
// for, see https://code.claude.com/docs/en/env-vars.
func loginEnv(name string) bool {
	switch {
	case strings.HasPrefix(name, "ANTHROPIC_"):
		return name != "ANTHROPIC_BETAS" && !strings.HasSuffix(name, "_SUPPORTED_CAPABILITIES")
	case strings.HasPrefix(name, "CLAUDE_CODE_USE_"):
		return name != "CLAUDE_CODE_USE_POWERSHELL_TOOL"
	}
	return strings.HasPrefix(name, "CLAUDE_CODE_OAUTH_") || strings.HasPrefix(name, "CLAUDE_CODE_SUBAGENT_MODEL") ||
		// The first makes Claude ignore the model of the managed settings, the second replaces
		// the model of every request.
		name == "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST" || name == "CLAUDE_CODE_EXTRA_BODY"
}

// refuseLoginSettings rejects the settings that reach the login of any Agent.
func refuseLoginSettings(doc map[string]any) error {
	env, _ := doc["env"].(map[string]any)
	for _, name := range slices.Sorted(maps.Keys(env)) {
		if loginEnv(name) {
			return fmt.Errorf("claudeSettings.env.%s: comes from the AgentAuth", name)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(doc)) {
		// policyHelper computes managed settings, so it could set all the rest.
		if key == "apiKeyHelper" || key == "customHeadersHelper" || key == "policyHelper" || strings.HasPrefix(key, "forceLogin") {
			return fmt.Errorf("claudeSettings.%s: the login comes from the AgentAuth", key)
		}
	}
	return nil
}

// refuseModelSettings rejects the settings that would replace the own models of an endpoint.
func refuseModelSettings(spec v1alpha1.AgentSpec, a *v1alpha1.AgentAuth) error {
	e := a.Spec.Endpoint
	if e == nil || e.Models == nil {
		return nil
	}
	doc, err := claudeSettings(spec)
	if err != nil {
		return err
	}
	keys := []string{"modelOverrides", "availableModels", "deniedModels"}
	if e.Models.Default != "" {
		keys = append(keys, "model")
	}
	for _, key := range keys {
		if _, ok := doc[key]; ok {
			return fmt.Errorf("claudeSettings.%s: agentauth %s sets the models of the endpoint", key, a.Name)
		}
	}
	return nil
}

// refuseStatusLine rejects an own status line while the login is monitored: the wrapper's one
// would lose against it, and the figures would silently stop.
func refuseStatusLine(spec v1alpha1.AgentSpec, a *v1alpha1.AgentAuth) error {
	if UsageLogin(a) == nil {
		return nil
	}
	doc, err := claudeSettings(spec)
	if err != nil {
		return err
	}
	if _, ok := doc["statusLine"]; ok {
		return fmt.Errorf("claudeSettings.statusLine: agentauth %s monitors the usage with it", a.Name)
	}
	return nil
}

// claudeSettings reads the own settings of an Agent; without any it is empty.
func claudeSettings(spec v1alpha1.AgentSpec) (map[string]any, error) {
	var doc map[string]any
	if spec.ClaudeSettings == nil || len(spec.ClaudeSettings.Raw) == 0 {
		return doc, nil
	}
	if err := json.Unmarshal(spec.ClaudeSettings.Raw, &doc); err != nil {
		return nil, errors.New("claudeSettings: must be an object")
	}
	return doc, nil
}
