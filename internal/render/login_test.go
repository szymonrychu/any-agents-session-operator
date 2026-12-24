package render_test

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

const standIn = "aaso-egress-placeholder"

var messagePaths = []string{"/v1/messages", "/v1/messages/*"}

// loginNames are the variables a login sets or switches off.
var loginNames = []string{
	"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "ANTHROPIC_CUSTOM_HEADERS", "ANTHROPIC_PROFILE",
	"ANTHROPIC_FEDERATION_RULE_ID", "ANTHROPIC_ORGANIZATION_ID", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX",
	"CLAUDE_CODE_USE_FOUNDRY", "CLAUDE_CODE_USE_MANTLE", "CLAUDE_CODE_USE_ANTHROPIC_AWS", "CLAUDE_CODE_USE_ANTHROPIC_GOOGLE_CLOUD",
}

var loginKey = secret("model-token", "token")

func endpoint(e v1alpha1.AuthEndpoint) v1alpha1.AgentAuthSpec {
	return v1alpha1.AgentAuthSpec{Endpoint: &e}
}

func withAuth(spec v1alpha1.AgentAuthSpec) render.Input {
	in := goldenInput()
	in.MCPServers, in.Egresses = nil, nil
	in.Auth = &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Name: "auth"}, Spec: spec}
	return in
}

type loginCase struct {
	auth v1alpha1.AgentAuthSpec
	// vars are the variables the login sets.
	vars   map[string]string
	host   string
	port   float64
	base   string
	header string // empty: nothing is put in
	prefix string
	tls    bool
}

func logins() map[string]loginCase {
	return map[string]loginCase{
		"subscription": {
			auth: v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: loginKey}},
			vars: map[string]string{"CLAUDE_CODE_OAUTH_TOKEN": standIn},
			host: "api.anthropic.com", port: 443, header: "Authorization", prefix: "Bearer ", tls: true,
		},
		"api key": {
			auth: v1alpha1.AgentAuthSpec{APIKey: &v1alpha1.AuthSecret{SecretKeyRef: loginKey}},
			vars: map[string]string{"ANTHROPIC_API_KEY": standIn},
			host: "api.anthropic.com", port: 443, header: "x-api-key", tls: true,
		},
		"endpoint with a bearer token": {
			auth: endpoint(v1alpha1.AuthEndpoint{URL: "http://llm.ai.svc:4000", SecretKeyRef: &loginKey}),
			vars: map[string]string{"ANTHROPIC_AUTH_TOKEN": standIn, "ANTHROPIC_BASE_URL": "http://llm.ai.svc:4000"},
			host: "llm.ai.svc", port: 4000, header: "Authorization", prefix: "Bearer ",
		},
		"endpoint with an API key and a path": {
			auth: endpoint(v1alpha1.AuthEndpoint{URL: "https://llm.example.com/anthropic/", Header: "x-api-key", SecretKeyRef: &loginKey}),
			vars: map[string]string{"ANTHROPIC_API_KEY": standIn, "ANTHROPIC_BASE_URL": "https://llm.example.com/anthropic"},
			host: "llm.example.com", port: 443, base: "/anthropic", header: "x-api-key", tls: true,
		},
		"endpoint over http outside the cluster": {
			auth: endpoint(v1alpha1.AuthEndpoint{URL: "http://llm.example.com:4000", SecretKeyRef: &loginKey}),
			vars: map[string]string{"ANTHROPIC_AUTH_TOKEN": standIn, "ANTHROPIC_BASE_URL": "http://llm.example.com:4000"},
			host: "llm.example.com", port: 4000, header: "Authorization", prefix: "Bearer ",
		},
		"endpoint without a Secret": {
			auth: endpoint(v1alpha1.AuthEndpoint{URL: "https://llm.example.com"}),
			vars: map[string]string{"ANTHROPIC_AUTH_TOKEN": standIn, "ANTHROPIC_BASE_URL": "https://llm.example.com"},
			host: "llm.example.com", port: 443,
		},
		"endpoint with models": {
			auth: endpoint(v1alpha1.AuthEndpoint{URL: "https://llm.example.com", SecretKeyRef: &loginKey, Models: &v1alpha1.AuthModels{
				Default: "team/large[1m]", Opus: "team/large", Sonnet: "team/medium", Haiku: "team/small", Subagent: "team/tiny",
			}}),
			vars: map[string]string{
				"ANTHROPIC_AUTH_TOKEN": standIn, "ANTHROPIC_BASE_URL": "https://llm.example.com",
				"ANTHROPIC_MODEL": "team/large[1m]", "ANTHROPIC_DEFAULT_OPUS_MODEL": "team/large",
				"ANTHROPIC_DEFAULT_SONNET_MODEL": "team/medium", "ANTHROPIC_DEFAULT_HAIKU_MODEL": "team/small",
				"CLAUDE_CODE_SUBAGENT_MODEL": "team/tiny",
			},
			host: "llm.example.com", port: 443, header: "Authorization", prefix: "Bearer ", tls: true,
		},
	}
}

// inCluster gives the input the Service of the endpoint in the cluster.
func inCluster(in render.Input) render.Input {
	in.Services = map[string]render.Service{"llm.ai.svc:4000": {Namespace: "ai", Selector: map[string]string{"app": "llm"}, TargetPort: intstr.FromInt32(8000)}}
	return in
}

func TestEachLoginGivesItsRuleAndVariables(t *testing.T) {
	for name, c := range logins() {
		t.Run(name, func(t *testing.T) {
			out := mustRender(t, inCluster(withAuth(c.auth)))

			got := map[string]string{}
			for _, e := range out.Job.Spec.Template.Spec.Containers[0].Env {
				if strings.HasPrefix(e.Name, "ANTHROPIC_") || strings.HasPrefix(e.Name, "CLAUDE_CODE_") {
					got[e.Name] = e.Value
				}
			}
			same(t, "container variables", got, c.vars)

			var managed struct {
				APIKeyHelper *string           `json:"apiKeyHelper"`
				Env          map[string]string `json:"env"`
			}
			if err := json.Unmarshal([]byte(out.AgentConfig.Data["managed-settings.json"]), &managed); err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"CLAUDE_CODE_EXPERIMENTAL_CODE_MODE": "0", "CLAUDE_CODE_DISABLE_AGENT_VIEW": "1"}
			maps.Copy(want, env(out.Job.Spec.Template.Spec.Containers[0], routeNames...))
			for _, n := range loginNames {
				want[n] = ""
			}
			for k, v := range c.vars {
				want[k] = v
			}
			same(t, "managed env", managed.Env, want)
			if managed.APIKeyHelper == nil || *managed.APIKeyHelper != "" {
				t.Errorf("apiKeyHelper is not switched off: %v", managed.APIKeyHelper)
			}

			iron := parseIron(t, out.ProxyConfig.Data["iron.yaml"])
			paths := []any{c.base + messagePaths[0], c.base + messagePaths[1]}
			match := map[string]any{"host": c.host, "methods": []any{"POST"}, "paths": paths, "ports": []any{c.port}}
			same(t, "allowlist", canon(iron.Transforms[0].Config.Rules), canon([]map[string]any{
				{"host": c.host, "methods": []any{"CONNECT"}, "ports": []any{c.port}}, match,
			}))
			secrets := iron.Transforms[1].Config.Secrets
			if c.header == "" {
				if len(secrets) != 0 {
					t.Errorf("secrets: %+v", secrets)
				}
				return
			}
			if len(secrets) != 1 {
				t.Fatalf("secrets: %+v", secrets)
			}
			same(t, "inject", secrets[0].Inject, map[string]any{"header": c.header, "formatter": c.prefix + "{{ .Value }}"})
			if c.tls {
				match["require_tls"] = true
			}
			same(t, "injection rule", canon(secrets[0].Rules), canon([]map[string]any{match}))
		})
	}
}

// routeNames are the variables that lead the agent through the sidecar.
var routeNames = []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy",
	"NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "GIT_SSL_CAINFO", "CURL_CA_BUNDLE"}

// A project's settings overwrite the container's variables, the managed settings win over them.
func TestTheManagedSettingsKeepTheWayThroughTheSidecar(t *testing.T) {
	out := mustRender(t, goldenInput())
	var managed struct {
		Env map[string]string `json:"env"`
	}
	if err := json.Unmarshal([]byte(out.AgentConfig.Data["managed-settings.json"]), &managed); err != nil {
		t.Fatal(err)
	}
	container := env(out.Job.Spec.Template.Spec.Containers[0], routeNames...)
	if len(container) != len(routeNames) {
		t.Fatalf("container: %v", container)
	}
	for name, value := range container {
		// The kubelet reads $$ as $, Claude does not.
		if got, want := managed.Env[name], strings.ReplaceAll(value, "$$", "$"); got != want {
			t.Errorf("%s: %q in the managed settings, %q in the container", name, got, want)
		}
	}
}

func TestTheCredentialIsTheSidecarsOnly(t *testing.T) {
	for name, c := range logins() {
		t.Run(name, func(t *testing.T) {
			out := mustRender(t, inCluster(withAuth(c.auth)))
			spec := out.Job.Spec.Template.Spec
			agent := spec.Containers[0]
			seen := []any{agent, out.AgentConfig.Data, out.CACert.Data}
			for _, m := range agent.VolumeMounts {
				for _, v := range spec.Volumes {
					if v.Name == m.Name {
						seen = append(seen, v)
					}
				}
			}
			raw, err := json.Marshal(seen)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "model-token") {
				t.Errorf("the agent container learns of the Secret: %s", raw)
			}
			mounted := strings.Contains(strings.Join(mounts(spec, spec.InitContainers[0]), ";"), "secret model-token token")
			if mounted != (c.header != "") {
				t.Errorf("mounted in the sidecar: %v", mounted)
			}
		})
	}
}

func TestAnInClusterLoginOpensItsService(t *testing.T) {
	in := withAuth(endpoint(v1alpha1.AuthEndpoint{URL: "http://llm.ai.svc:4000/x"}))
	hosts, err := render.ClusterHosts(in.Auth, nil)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "cluster hosts", hosts, []render.ClusterHost{{Host: "llm.ai.svc", Port: 4000, Name: "llm", Namespace: "ai"}})
	if _, err := render.Run(in); err == nil || !strings.Contains(err.Error(), "llm.ai.svc") {
		t.Errorf("without the Service: %v", err)
	}
	policy, err := json.Marshal(mustRender(t, inCluster(in)).Policy.Object)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"toEndpoints":[{"matchLabels":{"app":"llm","k8s:io.kubernetes.pod.namespace":"ai"}}],"toPorts":[{"ports":[{"port":"8000","protocol":"TCP"}]}]}`
	if !strings.Contains(string(policy), want) || strings.Contains(string(policy), "toFQDNs") {
		t.Errorf("policy: %s", policy)
	}
}

func TestReservedLogin(t *testing.T) {
	envs := func(name string) func(*render.Input) {
		return func(in *render.Input) { in.Agent.Spec.Envs = []corev1.EnvVar{{Name: name, Value: "x"}} }
	}
	settings := func(raw string) func(*render.Input) {
		return func(in *render.Input) {
			in.Agent.Spec.ClaudeSettings = &apiextensionsv1.JSON{Raw: []byte(raw)}
		}
	}
	models := func(m v1alpha1.AuthModels, mutate func(*render.Input)) func(*render.Input) {
		return func(in *render.Input) {
			in.Auth.Spec = endpoint(v1alpha1.AuthEndpoint{URL: "https://llm.example.com", Models: &m})
			mutate(in)
		}
	}
	type refused struct {
		field  string
		mutate func(*render.Input)
	}
	cases := []refused{
		{"claudeSettings.apiKeyHelper", settings(`{"apiKeyHelper":"/bin/key"}`)},
		{"claudeSettings.customHeadersHelper", settings(`{"customHeadersHelper":"/bin/headers"}`)},
		{"claudeSettings.policyHelper", settings(`{"policyHelper":{"path":"/bin/policy"}}`)},
		{"claudeSettings.forceLoginMethod", settings(`{"forceLoginMethod":"console"}`)},
		{"claudeSettings.forceLoginGatewayUrl", settings(`{"forceLoginGatewayUrl":"https://example.com"}`)},
		{"claudeSettings.modelOverrides", models(v1alpha1.AuthModels{Opus: "team/large"}, settings(`{"modelOverrides":{}}`))},
		{"claudeSettings.availableModels", models(v1alpha1.AuthModels{Opus: "team/large"}, settings(`{"availableModels":[]}`))},
		{"claudeSettings.deniedModels", models(v1alpha1.AuthModels{Opus: "team/large"}, settings(`{"deniedModels":[]}`))},
		{"claudeSettings.model", models(v1alpha1.AuthModels{Default: "team/large"}, settings(`{"model":"opus"}`))},
		{"authRef", func(in *render.Input) { in.Agent.Spec.AuthRef = "" }},
	}
	for _, name := range routeNames {
		cases = append(cases, refused{"claudeSettings.env." + name, settings(`{"env":{"` + name + `":"x"}}`)})
	}
	for _, name := range []string{"ANTHROPIC_MODEL", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_OAUTH_TOKEN", "CLAUDE_CODE_EXTRA_BODY",
		"ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_SUBAGENT_MODEL_FORCE", "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST"} {
		cases = append(cases,
			refused{"envs[0].name: " + name, envs(name)},
			refused{"claudeSettings.env." + name, settings(`{"env":{"` + name + `":"x"}}`)})
	}
	for _, c := range cases {
		in := goldenInput()
		c.mutate(&in)
		if _, err := render.Run(in); err == nil || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: got %v", c.field, err)
		}
	}
	for name, mutate := range map[string]func(*render.Input){
		"ANTHROPIC_BETAS":                      envs("ANTHROPIC_BETAS"),
		"CLAUDE_CODE_USE_POWERSHELL_TOOL":      settings(`{"env":{"CLAUDE_CODE_USE_POWERSHELL_TOOL":"1"}}`),
		"a model beside the subscription":      settings(`{"model":"opus","availableModels":["opus"]}`),
		"a model beside no default of its own": models(v1alpha1.AuthModels{Opus: "team/large"}, settings(`{"model":"opus"}`)),
	} {
		in := goldenInput()
		mutate(&in)
		if _, err := render.Run(in); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestNoOwnRuleForTheLoginHost(t *testing.T) {
	rule := func(r v1alpha1.EgressRule) []*v1alpha1.AgentHttpEgress {
		e := egress(r)
		e.Name = "own"
		return []*v1alpha1.AgentHttpEgress{e}
	}
	sub := v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: loginKey}}
	svc := endpoint(v1alpha1.AuthEndpoint{URL: "http://llm.ai.svc:4000"})
	for name, c := range map[string]struct {
		auth v1alpha1.AgentAuthSpec
		own  v1alpha1.EgressRule
	}{
		"Allow":                      {sub, v1alpha1.EgressRule{Host: "api.anthropic.com"}},
		"Deny":                       {sub, v1alpha1.EgressRule{Host: "api.anthropic.com", Action: v1alpha1.Deny, Paths: []v1alpha1.Path{"/v1/files"}}},
		"the long name of a Service": {svc, v1alpha1.EgressRule{Host: "llm.ai.svc.cluster.local", Port: 4000, Scheme: "http"}},
	} {
		in := inCluster(withAuth(c.auth))
		in.Egresses = rule(c.own)
		_, err := render.Run(in)
		if err == nil || !strings.Contains(err.Error(), "agenthttpegress own: spec.rules[0]: ") ||
			!strings.Contains(err.Error(), "is the login host of agentauth auth") {
			t.Errorf("%s: got %v", name, err)
		}
	}
	in := withAuth(sub)
	in.Egresses = rule(v1alpha1.EgressRule{Host: "api.anthropic.com", Port: 8443})
	mustRender(t, in)
}
