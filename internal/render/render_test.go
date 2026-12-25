package render_test

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

const (
	repo    = "/example/project.git"
	mcpHost = "tools.sessions.svc.cluster.local"

	gatewayKey = "0123456789abcdef0123456789abcdef"
)

var repoPaths = []v1alpha1.Path{repo + "/info/refs", repo + "/git-upload-pack", repo + "/git-receive-pack"}

func secret(name, key string) v1alpha1.SecretKeyRef {
	return v1alpha1.SecretKeyRef{Name: name, Key: key}
}

// goldenInput describes through the CRDs what testdata holds by hand.
func goldenInput() render.Input {
	return render.Input{
		Session: &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "s1", Namespace: "sessions", UID: "uid-1"},
			Spec:       v1alpha1.SessionSpec{AgentRef: "a"},
		},
		Agent: &v1alpha1.Agent{Spec: v1alpha1.AgentSpec{
			AuthRef:          "auth",
			Harness:          v1alpha1.Harness{Image: "img:1"},
			NodeSelector:     map[string]string{"example.com/sessions": "true"},
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "registry-credentials"}},
			InitContainers:   []corev1.Container{{Name: "fetch", Image: "tools:1", Command: []string{"fetch"}}},
			SidecarContainers: []corev1.Container{{
				Name: "database", Image: "db:1", Ports: []corev1.ContainerPort{{ContainerPort: 5432}},
			}},
			StartHooks:  []v1alpha1.Hook{{Name: "clone", Shell: "git clone x"}},
			ResumeHooks: []v1alpha1.Hook{{Name: "pull", ConfigMapRef: &v1alpha1.ConfigMapKeyRef{Name: "shared-hooks", Key: "pull.sh"}}},
			StopHooks:   []v1alpha1.Hook{{Name: "push", Shell: "#!/bin/bash\ngit push"}},
			StopMessage: "Wrap up.",
		}},
		Auth: &v1alpha1.AgentAuth{
			ObjectMeta: metav1.ObjectMeta{Name: "auth"},
			Spec:       v1alpha1.AgentAuthSpec{Subscription: &v1alpha1.AuthSecret{SecretKeyRef: secret("model-token", "token")}},
		},
		MCPServers: []*v1alpha1.AgentMcpServer{{
			ObjectMeta: metav1.ObjectMeta{Name: "docs"},
			Spec: v1alpha1.McpServerSpec{
				URL:     "http://" + mcpHost + ":8080/docs/mcp",
				Headers: []v1alpha1.McpHeader{{Name: "X-Agent-Key", SecretRef: &v1alpha1.SecretKeyRef{Name: "tool-keys", Key: "agent"}}},
			},
		}},
		Egresses: []*v1alpha1.AgentHttpEgress{
			egress(v1alpha1.EgressRule{
				Host: "github.com", Methods: []v1alpha1.Method{"GET", "POST"}, Paths: repoPaths,
				Inject: &v1alpha1.Header{Name: "Authorization", Prefix: "Basic ", SecretKeyRef: secret("git-credentials", "GIT_BASIC")},
			}),
		},
		Run:               1,
		Gateway:           render.Gateway{Service: "aaso-mcp-gateway", Port: 8080, Key: []byte(gatewayKey)},
		OperatorNamespace: "aaso-system",
		OperatorLabels:    map[string]string{"app.kubernetes.io/name": "any-agents-session-operator"},
	}
}

func egress(rules ...v1alpha1.EgressRule) *v1alpha1.AgentHttpEgress {
	return &v1alpha1.AgentHttpEgress{Spec: v1alpha1.HttpEgressSpec{Rules: rules}}
}

func mustRender(t *testing.T, in render.Input) render.Objects {
	t.Helper()
	out, err := render.Run(in)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	return out
}

func readYAML(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Only the first document of a file is compared.
	first, _, _ := strings.Cut(string(raw), "\n---\n")
	if err := yaml.Unmarshal([]byte(first), into); err != nil {
		t.Fatal(err)
	}
}

func same[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !equality.Semantic.DeepEqual(got, want) {
		g, _ := json.Marshal(got)
		w, _ := json.Marshal(want)
		t.Errorf("%s differs\n got: %s\nwant: %s", what, g, w)
	}
}

// mounts lists what a container mounts, secrets named by their source so that volume names do
// not matter.
func mounts(spec corev1.PodSpec, c corev1.Container) []string {
	var out []string
	for _, m := range c.VolumeMounts {
		for _, v := range spec.Volumes {
			if v.Name != m.Name {
				continue
			}
			desc := "other"
			switch {
			case v.EmptyDir != nil:
				desc = "emptyDir " + m.MountPath
			case v.Secret != nil:
				mode := int32(0o644)
				if v.Secret.DefaultMode != nil {
					mode = *v.Secret.DefaultMode
				}
				var keys []string
				for _, i := range v.Secret.Items {
					keys = append(keys, i.Key)
				}
				name := v.Secret.SecretName
				if strings.HasSuffix(name, "-ca") {
					name = "CA"
				}
				desc = "secret " + name + " " + strings.Join(keys, ",") + " " + string(rune('0'+mode>>6)) + string(rune('0'+(mode>>3)&7)) + string(rune('0'+mode&7))
			case v.ConfigMap != nil:
				desc = "configMap " + m.MountPath
			}
			if m.ReadOnly {
				desc += " ro"
			}
			if m.SubPath != "" {
				desc += " subPath"
			}
			out = append(out, desc)
		}
	}
	sort.Strings(out)
	return out
}

func env(c corev1.Container, names ...string) map[string]string {
	out := map[string]string{}
	for _, e := range c.Env {
		if slices.Contains(names, e.Name) {
			out[e.Name] = e.Value
		}
	}
	return out
}

func TestPodMatchesGolden(t *testing.T) {
	var want batchv1.Job
	readYAML(t, "testdata/job.yaml", &want)
	got := mustRender(t, goldenInput()).Job
	w, g := want.Spec.Template.Spec, got.Spec.Template.Spec

	same(t, "backoffLimit", got.Spec.BackoffLimit, want.Spec.BackoffLimit)
	same(t, "podReplacementPolicy", got.Spec.PodReplacementPolicy, want.Spec.PodReplacementPolicy)
	same(t, "restartPolicy", g.RestartPolicy, w.RestartPolicy)
	same(t, "automount", g.AutomountServiceAccountToken, w.AutomountServiceAccountToken)
	same(t, "enableServiceLinks", g.EnableServiceLinks, w.EnableServiceLinks)
	same(t, "shareProcessNamespace", g.ShareProcessNamespace, w.ShareProcessNamespace)
	same(t, "grace", g.TerminationGracePeriodSeconds, w.TerminationGracePeriodSeconds)
	same(t, "host", []bool{g.HostNetwork, g.HostPID, g.HostIPC}, []bool{false, false, false})
	same(t, "dnsConfig", g.DNSConfig, w.DNSConfig)
	same(t, "nodeSelector", g.NodeSelector, w.NodeSelector)
	same(t, "imagePullSecrets", g.ImagePullSecrets, w.ImagePullSecrets)
	same(t, "podSecurityContext", g.SecurityContext, w.SecurityContext)

	if len(g.InitContainers) != 3 || len(g.Containers) != 1 {
		t.Fatalf("containers: %d init, %d", len(g.InitContainers), len(g.Containers))
	}
	same(t, "own containers", g.InitContainers[1:], w.InitContainers[1:])
	for _, v := range w.Volumes {
		if v.Name == "agent-config" {
			i := slices.IndexFunc(g.Volumes, func(o corev1.Volume) bool { return o.Name == v.Name })
			if i < 0 {
				t.Fatal("no agent-config volume")
			}
			same(t, "agent-config", g.Volumes[i], v)
		}
	}
	files := mustRender(t, goldenInput()).AgentConfig.Data
	same(t, "start hook", files["start-00-clone"], "git clone x")
	same(t, "stop hook", files["stop-00-push"], "#!/bin/bash\ngit push")
	gp, wp := g.InitContainers[0], w.InitContainers[0]
	for _, c := range []struct{ got, want corev1.Container }{{gp, wp}, {g.Containers[0], w.Containers[0]}} {
		same(t, c.want.Name+" name", c.got.Name, c.want.Name)
		same(t, c.want.Name+" securityContext", c.got.SecurityContext, c.want.SecurityContext)
		same(t, c.want.Name+" resources", c.got.Resources, c.want.Resources)
		want := mounts(w, c.want)
		if c.want.Name == "agent" {
			// The settings are what the operator adds.
			want = append(want, "configMap /etc/claude-code ro")
			sort.Strings(want)
		}
		same(t, c.want.Name+" mounts", mounts(g, c.got), want)
	}
	same(t, "proxy image", gp.Image, wp.Image)
	same(t, "proxy args", gp.Args, wp.Args)
	same(t, "proxy restartPolicy", gp.RestartPolicy, wp.RestartPolicy)
	same(t, "proxy probe", gp.StartupProbe.ProbeHandler, wp.StartupProbe.ProbeHandler)
	same(t, "proxy env", len(gp.Env), 0)
	ga, wa := g.Containers[0], w.Containers[0]
	same(t, "agent ports", []int32{ga.Ports[0].ContainerPort}, []int32{wa.Ports[0].ContainerPort})
	same(t, "agent probe", ga.ReadinessProbe.ProbeHandler, wa.ReadinessProbe.ProbeHandler)
	names := []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy",
		"NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "GIT_SSL_CAINFO", "CURL_CA_BUNDLE", "CLAUDE_CODE_OAUTH_TOKEN",
		"WRAPPER_HOOK_DIR", "WRAPPER_STOP_MESSAGE", "WRAPPER_STOP_GRACE"}
	same(t, "agent env", env(ga, names...), env(wa, names...))
}

type ironConfig struct {
	DNS        map[string]any `json:"dns"`
	Proxy      map[string]any `json:"proxy"`
	TLS        map[string]any `json:"tls"`
	Metrics    map[string]any `json:"metrics"`
	Log        map[string]any `json:"log"`
	Transforms []struct {
		Name   string `json:"name"`
		Config struct {
			Warn    bool             `json:"warn"`
			Rules   []map[string]any `json:"rules"`
			Secrets []struct {
				Source struct {
					Type string `json:"type"`
					Path string `json:"path"`
				} `json:"source"`
				Inject  map[string]any   `json:"inject"`
				Replace map[string]any   `json:"replace"`
				Rules   []map[string]any `json:"rules"`
			} `json:"secrets"`
		} `json:"config"`
	} `json:"transforms"`
}

func parseIron(t *testing.T, raw string) ironConfig {
	t.Helper()
	var c ironConfig
	if err := yaml.UnmarshalStrict([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func canon(rules []map[string]any) []string {
	out := []string{}
	for _, r := range rules {
		b, _ := json.Marshal(r)
		out = append(out, string(b))
	}
	sort.Strings(out)
	return out
}

// injections names each secrets entry by the Secret it reads.
func injections(t *testing.T, c ironConfig, spec corev1.PodSpec) map[string]any {
	t.Helper()
	bySecret := map[string]string{}
	for _, m := range spec.InitContainers[0].VolumeMounts {
		for _, v := range spec.Volumes {
			if v.Name == m.Name && v.Secret != nil {
				for _, i := range v.Secret.Items {
					bySecret[m.MountPath+"/"+i.Path] = v.Secret.SecretName + "/" + i.Key
				}
			}
		}
	}
	out := map[string]any{}
	for _, s := range c.Transforms[1].Config.Secrets {
		if s.Replace != nil {
			t.Error("replace must not be used")
		}
		out[bySecret[s.Source.Path]] = []any{s.Source.Type, s.Inject, canon(s.Rules)}
	}
	return out
}

func TestProxyConfigMatchesGolden(t *testing.T) {
	var cm corev1.ConfigMap
	readYAML(t, "testdata/proxy.yaml", &cm)
	var job batchv1.Job
	readYAML(t, "testdata/job.yaml", &job)
	out := mustRender(t, goldenInput())
	got, want := parseIron(t, out.ProxyConfig.Data["iron.yaml"]), parseIron(t, cm.Data["iron.yaml"])

	same(t, "dns", got.DNS, want.DNS)
	same(t, "proxy", got.Proxy, want.Proxy)
	same(t, "tls", got.TLS, want.TLS)
	same(t, "metrics", got.Metrics, want.Metrics)
	same(t, "log", got.Log, want.Log)
	if len(got.Transforms) != 2 || got.Transforms[0].Name != "allowlist" || got.Transforms[0].Config.Warn || got.Transforms[1].Name != "secrets" {
		t.Fatalf("transforms: %+v", got.Transforms)
	}
	same(t, "allowlist", canon(got.Transforms[0].Config.Rules), canon(want.Transforms[0].Config.Rules))
	same(t, "secrets", injections(t, got, out.Job.Spec.Template.Spec), injections(t, want, job.Spec.Template.Spec))
}

func TestPolicyMatchesGolden(t *testing.T) {
	var want map[string]any
	readYAML(t, "testdata/network-policy.yaml", &want)
	got := mustRender(t, goldenInput()).Policy
	raw, _ := json.Marshal(got.Object["spec"])
	var spec map[string]any
	_ = json.Unmarshal(raw, &spec)
	wantSpec := want["spec"].(map[string]any)

	same(t, "egress", sorted(spec["egress"]), sorted(wantSpec["egress"]))
	ingress := spec["ingress"].([]any)
	if len(ingress) != 1 {
		t.Fatalf("ingress: %v", ingress)
	}
	in := ingress[0].(map[string]any)
	same(t, "ingress ports", in["toPorts"], wantSpec["ingress"].([]any)[0].(map[string]any)["toPorts"])
	// The controller and the API call the wrapper; the gateway, which carries the same labels, does not.
	same(t, "ingress from", in["fromEndpoints"], any([]any{map[string]any{
		"matchLabels": map[string]any{
			"k8s:io.kubernetes.pod.namespace": "aaso-system", "app.kubernetes.io/name": "any-agents-session-operator",
		},
		"matchExpressions": []any{map[string]any{
			"key": "app.kubernetes.io/component", "operator": "In", "values": []any{"controller", "api"},
		}},
	}}))
	selector := spec["endpointSelector"].(map[string]any)["matchLabels"].(map[string]any)
	podLabels := mustRender(t, goldenInput()).Job.Spec.Template.Labels
	if len(selector) == 0 {
		t.Fatal("policy selects every pod")
	}
	for k, v := range selector {
		if podLabels[k] != v {
			t.Errorf("pod lacks selected label %s=%v", k, v)
		}
	}
}

// sorted orders every list by its JSON so that order does not count.
func sorted(v any) any {
	switch v := v.(type) {
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = sorted(v[i])
		}
		sort.Slice(out, func(i, j int) bool {
			a, _ := json.Marshal(out[i])
			b, _ := json.Marshal(out[j])
			return string(a) < string(b)
		})
		return out
	case map[string]any:
		out := map[string]any{}
		for k := range v {
			out[k] = sorted(v[k])
		}
		return out
	}
	return v
}

func TestCA(t *testing.T) {
	out := mustRender(t, goldenInput())
	block, _ := pem.Decode(out.CASecret.Data["ca.crt"])
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if !cert.IsCA || cert.KeyUsage != x509.KeyUsageCertSign|x509.KeyUsageCRLSign {
		t.Errorf("isCA=%v keyUsage=%v", cert.IsCA, cert.KeyUsage)
	}
	if life := cert.NotAfter.Sub(cert.NotBefore); life.Hours() > 8*24 {
		t.Errorf("validity %v", life)
	}
	same(t, "agent cert", out.CACert.Data["ca.crt"], string(out.CASecret.Data["ca.crt"]))
	if len(out.CACert.Data) != 1 {
		t.Error("the agent's ConfigMap holds more than the certificate")
	}
}

func TestGuardrails(t *testing.T) {
	yes, no, root, proxy := true, false, int64(0), int64(65531)
	agent := func(f func(a *v1alpha1.AgentSpec)) func(in *render.Input) {
		return func(in *render.Input) { f(&in.Agent.Spec) }
	}
	sc := func(c corev1.SecurityContext) func(in *render.Input) {
		return agent(func(a *v1alpha1.AgentSpec) { a.Harness.SecurityContext = &c })
	}
	psc := func(c corev1.PodSecurityContext) func(in *render.Input) {
		return agent(func(a *v1alpha1.AgentSpec) { a.SecurityContext = &c })
	}
	mine := []corev1.Volume{{Name: "mine", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	volumeMount := func(name, path string) func(in *render.Input) {
		return agent(func(a *v1alpha1.AgentSpec) {
			a.Volumes, a.VolumeMounts = mine, []corev1.VolumeMount{{Name: name, MountPath: path}}
		})
	}
	for field, mutate := range map[string]func(in *render.Input){
		"harness.image":                                    agent(func(a *v1alpha1.AgentSpec) { a.Harness.Image = "" }),
		"harness.securityContext.runAsUser":                sc(corev1.SecurityContext{RunAsUser: &root}),
		"harness.securityContext.runAsGroup":               sc(corev1.SecurityContext{RunAsGroup: &proxy}),
		"harness.securityContext.runAsNonRoot":             sc(corev1.SecurityContext{RunAsNonRoot: &no}),
		"harness.securityContext.privileged":               sc(corev1.SecurityContext{Privileged: &yes}),
		"harness.securityContext.capabilities.add":         sc(corev1.SecurityContext{Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"NET_RAW"}}}),
		"harness.securityContext.allowPrivilegeEscalation": sc(corev1.SecurityContext{AllowPrivilegeEscalation: &yes}),
		"securityContext.runAsUser":                        psc(corev1.PodSecurityContext{RunAsUser: &proxy}),
		"securityContext.runAsGroup":                       psc(corev1.PodSecurityContext{RunAsGroup: &proxy}),
		"securityContext.runAsNonRoot":                     psc(corev1.PodSecurityContext{RunAsNonRoot: &no}),
		"volumes[0].hostPath": agent(func(a *v1alpha1.AgentSpec) {
			a.Volumes = []corev1.Volume{{Name: "h", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}}}
		}),
		"volumes[0].name":           agent(func(a *v1alpha1.AgentSpec) { a.Volumes = []corev1.Volume{{Name: "ca"}} }),
		"volumeMounts[0].name":      volumeMount("cred-0", "/x"),
		"volumeMounts[0].mountPath": volumeMount("mine", "/etc/claude-code/managed-settings.d"),
		"proxy.volumeMounts[0].mountPath": agent(func(a *v1alpha1.AgentSpec) {
			a.Volumes, a.Proxy.VolumeMounts = mine, []corev1.VolumeMount{{Name: "mine", MountPath: "/creds/cred-0"}}
		}),
		`volumeMounts[0].mountPath: "/etc"`:                           sessionVolume("m", "m", "/etc"),
		"volumeMounts[0].name: cred-0 is not in volumeClaimTemplates": sessionVolume("m", "cred-0", "/x"),
		"volumeMounts[0].name: mine is not in volumeClaimTemplates": func(in *render.Input) {
			sessionVolume("m", "mine", "/x")(in)
			in.Agent.Spec.Volumes = mine
		},
		"volumeClaimTemplates[0].metadata.name: ca is a volume of the operator": sessionVolume("ca", "ca", "/x"),
		"volumeClaimTemplates[0].metadata.name: cache is a volume of the Agent": func(in *render.Input) {
			sessionVolume("cache", "cache", "/x")(in)
			in.Agent.Spec.Volumes = []corev1.Volume{{Name: "cache"}}
		},
		"volumeClaimTemplates[1].metadata.name: work is there twice": func(in *render.Input) {
			sessionVolume("work", "work", "/x")(in)
			t := in.Session.Spec.VolumeClaimTemplates
			in.Session.Spec.VolumeClaimTemplates = append(t, t[0])
		},
		"envs[0].name": agent(func(a *v1alpha1.AgentSpec) {
			a.Envs = []corev1.EnvVar{{Name: "HTTPS_PROXY", Value: "http://elsewhere"}}
		}),
		"stopMessage":  agent(func(a *v1alpha1.AgentSpec) { a.StopMessage = "/compact" }),
		"stopMessage:": agent(func(a *v1alpha1.AgentSpec) { a.StopMessage = "!git push" }),
		"stopHooks[0].shell": agent(func(a *v1alpha1.AgentSpec) {
			a.StartHooks = []v1alpha1.Hook{{Name: "a", Shell: strings.Repeat("a", 256<<10)}}
			a.StopHooks = []v1alpha1.Hook{{Name: "b", Shell: strings.Repeat("b", 256<<10+1)}}
		}),
		"securityContext.supplementalGroups": agent(func(a *v1alpha1.AgentSpec) {
			a.GVisor.Enabled, a.SecurityContext = true, &corev1.PodSecurityContext{SupplementalGroups: []int64{3000}}
		}),
		"gVisor.enabled": agent(func(a *v1alpha1.AgentSpec) {
			a.GVisor.Enabled, a.RuntimeClassName = true, new("kata")
		}),
		"volumes[0].name: aaso-gvisor-run": agent(func(a *v1alpha1.AgentSpec) { a.Volumes = []corev1.Volume{{Name: "aaso-gvisor-run"}} }),
		"gVisor.image":                     agent(func(a *v1alpha1.AgentSpec) { a.GVisor.Enabled = true }),
		`volumeMounts[0].mountPath: "/aaso/x"`: func(in *render.Input) {
			in.Agent.Spec.GVisor.Enabled = true
			volumeMount("mine", "/aaso/x")(in)
		},
		`volumeMounts[0].mountPath: "/aaso"`: func(in *render.Input) {
			in.Agent.Spec.GVisor.Enabled, in.GVisorImage = true, "gvisor:1"
			sessionVolume("m", "m", "/aaso")(in)
		},
	} {
		t.Run(field, func(t *testing.T) {
			in := goldenInput()
			mutate(&in)
			_, err := render.Run(in)
			if err == nil || !strings.Contains(err.Error(), field) {
				t.Errorf("want an error naming %s, got %v", field, err)
			}
		})
	}
	// What gVisor refuses is free without it.
	for _, mutate := range []func(in *render.Input){
		volumeMount("mine", "/aaso/x"),
		agent(func(a *v1alpha1.AgentSpec) { a.RuntimeClassName = new("kata") }),
	} {
		in := goldenInput()
		mutate(&in)
		mustRender(t, in)
	}
}

func TestDenyWins(t *testing.T) {
	broad := v1alpha1.EgressRule{
		Host: "api.example.com", Methods: []v1alpha1.Method{"GET", "POST"}, Paths: []v1alpha1.Path{"/a", "/b/*"},
		Inject: &v1alpha1.Header{Name: "Authorization", SecretKeyRef: secret("s", "k")},
	}
	deny := func(methods []v1alpha1.Method, paths ...v1alpha1.Path) v1alpha1.EgressRule {
		return v1alpha1.EgressRule{Host: "api.example.com", Action: v1alpha1.Deny, Methods: methods, Paths: paths}
	}
	input := func(rules ...v1alpha1.EgressRule) render.Input {
		in := goldenInput()
		in.MCPServers, in.Egresses = nil, []*v1alpha1.AgentHttpEgress{egress(rules[0]), egress(rules[1:]...)}
		return in
	}
	allowed := func(t *testing.T, in render.Input) []string {
		t.Helper()
		out := mustRender(t, in)
		c := parseIron(t, out.ProxyConfig.Data["iron.yaml"])
		var rules []map[string]any
		rules = append(rules, c.Transforms[0].Config.Rules...)
		for _, s := range c.Transforms[1].Config.Secrets {
			rules = append(rules, s.Rules...)
		}
		// The rule of the login is the operator's own.
		rules = slices.DeleteFunc(rules, func(r map[string]any) bool { return r["host"] == "api.anthropic.com" })
		return canon(rules)
	}

	t.Run("a denied path is taken out of the allow and its injection", func(t *testing.T) {
		got := strings.Join(allowed(t, input(broad, deny(nil, "/b/*"))), "\n")
		if strings.Contains(got, "/b") || !strings.Contains(got, `"/a"`) {
			t.Error(got)
		}
	})
	t.Run("a denied method is taken out", func(t *testing.T) {
		got := strings.Join(allowed(t, input(broad, deny([]v1alpha1.Method{"POST"}))), "\n")
		if strings.Contains(got, "POST") || !strings.Contains(got, "GET") {
			t.Error(got)
		}
	})
	t.Run("denying the host removes it from proxy and policy", func(t *testing.T) {
		out := mustRender(t, input(broad, deny(nil)))
		policy, _ := json.Marshal(out.Policy.Object)
		for _, s := range []string{out.ProxyConfig.Data["iron.yaml"], string(policy)} {
			if strings.Contains(s, "api.example.com") {
				t.Error(s)
			}
		}
	})
	for name, d := range map[string]v1alpha1.EgressRule{
		"a path inside an allowed prefix": deny(nil, "/b/secret"),
		"a method out of every method":    deny([]v1alpha1.Method{"DELETE"}),
	} {
		t.Run(name+" cannot be expressed", func(t *testing.T) {
			allow := broad
			if d.Paths == nil {
				allow.Methods = nil
			}
			_, err := render.Run(input(allow, d))
			if err == nil || !strings.Contains(err.Error(), "api.example.com") {
				t.Errorf("got %v", err)
			}
		})
	}
}

func TestUserSettingsCannotWeakenTheFixedPart(t *testing.T) {
	in := goldenInput()
	set := func(s string) { in.Agent.Spec.ClaudeSettings = &apiextensionsv1.JSON{Raw: []byte(s)} }
	set(`{"model":"opus","autoCompactEnabled":false,"permissions":{"defaultMode":"default","deny":["WebFetch"]},"skipDangerousModePermissionPrompt":false,
		"env":{"MY":"1","CLAUDE_CODE_DISABLE_AGENT_VIEW":"0"}}`)
	var got struct {
		Model       string `json:"model"`
		AutoCompact *bool  `json:"autoCompactEnabled"`
		Permissions struct {
			DefaultMode string   `json:"defaultMode"`
			Deny        []string `json:"deny"`
		} `json:"permissions"`
		Skip bool              `json:"skipDangerousModePermissionPrompt"`
		Env  map[string]string `json:"env"`
	}
	if err := json.Unmarshal([]byte(mustRender(t, in).AgentConfig.Data["managed-settings.json"]), &got); err != nil {
		t.Fatal(err)
	}
	if got.Model != "opus" || got.AutoCompact == nil || *got.AutoCompact || got.Env["MY"] != "1" || got.Env["CLAUDE_CODE_DISABLE_AGENT_VIEW"] != "1" ||
		got.Permissions.DefaultMode != "bypassPermissions" || !got.Skip {
		t.Errorf("%+v", got)
	}
	for _, d := range []string{"AskUserQuestion", "ExitPlanMode", "EnterPlanMode", "WebFetch"} {
		if !slices.Contains(got.Permissions.Deny, d) {
			t.Errorf("deny lacks %s: %v", d, got.Permissions.Deny)
		}
	}
	for field, s := range map[string]string{
		"claudeSettings.permissions.disableBypassPermissionsMode": `{"permissions":{"disableBypassPermissionsMode":"disable"}}`,
		"claudeSettings.permissions.ask":                          `{"permissions":{"ask":["WebFetch"]}}`,
		"claudeSettings.permissions.deny":                         `{"permissions":{"deny":["Bash(rm:*)"]}}`,
		"claudeSettings.disableAllHooks":                          `{"disableAllHooks":true}`,
	} {
		set(s)
		if _, err := render.Run(in); err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("%s: got %v", field, err)
		}
	}
}

// claimTemplate is the smallest template the API server takes.
func claimTemplate(name string) v1alpha1.VolumeClaimTemplate {
	return v1alpha1.VolumeClaimTemplate{
		Metadata: v1alpha1.VolumeClaimMetadata{Name: name},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
		},
	}
}

func sessionVolume(template, name, path string) func(in *render.Input) {
	return func(in *render.Input) {
		in.Session.Spec.VolumeClaimTemplates = []v1alpha1.VolumeClaimTemplate{claimTemplate(template)}
		in.Session.Spec.VolumeMounts = []corev1.VolumeMount{{Name: name, MountPath: path}}
	}
}

func TestVolumeClaimTemplates(t *testing.T) {
	in := goldenInput()
	work := claimTemplate("work")
	work.Metadata.Labels = map[string]string{"team": "a", "any-agents.io/created-by-session": "other"}
	work.Metadata.Annotations = map[string]string{"backup": "no"}
	work.Spec.StorageClassName = new("fast")
	work.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"disk": "ssd"}}
	work.Spec.DataSource = &corev1.TypedLocalObjectReference{Kind: "PersistentVolumeClaim", Name: "seed"}
	work.Spec.VolumeAttributesClassName = new("gold")
	mount := corev1.VolumeMount{Name: "work", MountPath: "/workspace", SubPathExpr: "$(HOME)"}
	in.Session.Spec.VolumeClaimTemplates = []v1alpha1.VolumeClaimTemplate{work}
	in.Session.Spec.VolumeMounts = []corev1.VolumeMount{mount}
	sidecar := corev1.VolumeMount{Name: "work", MountPath: "/src"}
	in.Agent.Spec.SidecarContainers = []corev1.Container{{Name: "index", Image: "indexer", VolumeMounts: []corev1.VolumeMount{sidecar}}}
	given := in.Session.DeepCopy()

	out := mustRender(t, in)
	if len(out.PVCs) != 1 {
		t.Fatalf("%+v", out.PVCs)
	}
	claim := out.PVCs[0]
	same(t, "name", claim.Name, "s1.work")
	same(t, "spec", claim.Spec, work.Spec)
	same(t, "annotations", claim.Annotations, work.Metadata.Annotations)
	same(t, "labels", claim.Labels, map[string]string{"team": "a", "any-agents.io/created-by-session": "s1"})
	same(t, "owners", []string{fmt.Sprint(len(claim.OwnerReferences)), claim.OwnerReferences[0].Kind, claim.OwnerReferences[0].Name},
		[]string{"1", "Session", "s1"})
	same(t, "the Session of the caller", in.Session, given)

	pod := out.Job.Spec.Template.Spec
	if !slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool {
		return v.Name == "work" && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "s1.work"
	}) {
		t.Errorf("volumes %+v", pod.Volumes)
	}
	var at []corev1.VolumeMount
	for _, m := range pod.Containers[0].VolumeMounts {
		if m.MountPath == "/workspace" {
			at = append(at, m)
		}
	}
	same(t, "the mount", at, []corev1.VolumeMount{mount})
	same(t, "the sidecar", pod.InitContainers[len(pod.InitContainers)-1].VolumeMounts, []corev1.VolumeMount{sidecar})
}

func TestHooksKeepTheirOrder(t *testing.T) {
	in := goldenInput()
	var want []string
	in.Agent.Spec.StartHooks = nil
	for i := range 12 {
		// Names that sort against the list order.
		name := string(rune('z' - i))
		in.Agent.Spec.StartHooks = append(in.Agent.Spec.StartHooks, v1alpha1.Hook{Name: name, Shell: "true"})
		want = append(want, fmt.Sprintf("start-%02d-%s", i, name))
	}
	var got []string
	for file := range mustRender(t, in).AgentConfig.Data {
		if strings.HasPrefix(file, "start-") {
			got = append(got, file)
		}
	}
	slices.Sort(got)
	same(t, "files", got, want)
}

func TestTheProxyKeepsTheOperatorsIdentity(t *testing.T) {
	in := goldenInput()
	root := int64(0)
	in.ProxyImage = "flag:1"
	in.Agent.Spec.Volumes = []corev1.Volume{{Name: "mine"}}
	in.Agent.Spec.Proxy = v1alpha1.Proxy{
		Image:           "own:1",
		SecurityContext: &corev1.SecurityContext{RunAsUser: &root, AllowPrivilegeEscalation: new(true)},
		Envs:            []corev1.EnvVar{{Name: "A", Value: "b"}},
		VolumeMounts:    []corev1.VolumeMount{{Name: "mine", MountPath: "/mine"}},
	}
	got := mustRender(t, in).Job.Spec.Template.Spec.InitContainers[0]
	want := mustRender(t, goldenInput()).Job.Spec.Template.Spec.InitContainers[0]
	same(t, "image", got.Image, "own:1")
	same(t, "securityContext", got.SecurityContext, want.SecurityContext)
	same(t, "env", got.Env, in.Agent.Spec.Proxy.Envs)
	same(t, "mounts", got.VolumeMounts, append(want.VolumeMounts, in.Agent.Spec.Proxy.VolumeMounts...))
}

func TestRunIdentity(t *testing.T) {
	in := goldenInput()
	in.Session.UID, in.Run = "u-1", 3
	spec := mustRender(t, in).Job.Spec.Template.Spec
	same(t, "env", env(spec.Containers[0], "WRAPPER_RUN_ID", "WRAPPER_PROTOCOL"),
		map[string]string{"WRAPPER_RUN_ID": "u-1/3", "WRAPPER_PROTOCOL": "4"})
}

func TestThePullSecretIsAddedOnce(t *testing.T) {
	in := goldenInput()
	own := []corev1.LocalObjectReference{{Name: "registry-credentials"}}
	for secret, want := range map[string][]corev1.LocalObjectReference{
		"":                     own,
		"registry-credentials": own,
		"operator-pull":        {own[0], {Name: "operator-pull"}},
	} {
		in.PullSecret = secret
		same(t, secret, mustRender(t, in).Job.Spec.Template.Spec.ImagePullSecrets, want)
	}
}

func TestRunNames(t *testing.T) {
	long := strings.Repeat("a", 49) + ".bc"
	a, b := render.RunName(long, "11111111-2222-3333-4444-555555555555", 1234), render.RunName("web", "aaaaaaaa-0000-0000-0000-000000000000", 1)
	if len(a) > 63 || !strings.HasSuffix(a, "-11111111-1234") || strings.Contains(a, ".-") || b != "web-aaaaaaaa-1" {
		t.Errorf("%q (%d) %q", a, len(a), b)
	}
}

// What would change how the pod is isolated is refused.
func TestIsolationCannotBeChanged(t *testing.T) {
	for name, change := range map[string]func(*v1alpha1.AgentSpec){
		"token": func(p *v1alpha1.AgentSpec) {
			p.Volumes = []corev1.Volume{{Name: "t", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}}
		},
		"apparmor": func(p *v1alpha1.AgentSpec) {
			p.Annotations = map[string]string{"container.apparmor.security.beta.kubernetes.io/agent": "unconfined"}
		},
		"network": func(p *v1alpha1.AgentSpec) {
			p.Annotations = map[string]string{"k8s.v1.cni.cncf.io/networks": "lan"}
		},
		"injector": func(p *v1alpha1.AgentSpec) {
			p.Annotations = map[string]string{"sidecar.istio.io/inject": "true"}
		},
	} {
		in := goldenInput()
		change(&in.Agent.Spec)
		if _, err := render.Run(in); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	in := goldenInput()
	in.Agent.Spec.Annotations = map[string]string{"prometheus.io/scrape": "true"}
	mustRender(t, in)
	in.Agent.Spec.Envs = []corev1.EnvVar{{Name: "ALL_PROXY", Value: "x"}}
	if _, err := render.Run(in); err == nil {
		t.Error("ALL_PROXY accepted")
	}
}

func TestCredentialsNeedTLSOutsideTheCluster(t *testing.T) {
	in := goldenInput()
	in.MCPServers = nil
	rule := v1alpha1.EgressRule{Host: "api.example.com", Port: 80, Scheme: "http",
		Inject: &v1alpha1.Header{Name: "Authorization", SecretKeyRef: secret("s", "k")}}
	in.Egresses = []*v1alpha1.AgentHttpEgress{egress(rule)}
	if _, err := render.Run(in); err == nil {
		t.Error("a credential over plain http left the cluster")
	}
}

// whole is everything rendered of a run.
func whole(t *testing.T, out render.Objects) string {
	t.Helper()
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// The URL, login and headers of a server are the gateway's to use: no pod learns of them.
func TestNothingOfAnMcpServerReachesThePod(t *testing.T) {
	in := goldenInput()
	spec := &in.MCPServers[0].Spec
	spec.Auth = &v1alpha1.McpAuth{UserPassword: &v1alpha1.McpUserPasswordAuth{
		UsernameRef: secret("login", "user"), PasswordRef: secret("login", "password"),
	}}
	spec.Headers = append(spec.Headers, v1alpha1.McpHeader{Name: "X-Plain", Value: "plain-value"})
	out := mustRender(t, in)
	all := whole(t, out)
	for _, s := range []string{mcpHost, "/docs/mcp", "login", "tool-keys", "X-Agent-Key", "X-Plain", "plain-value"} {
		if strings.Contains(all, s) {
			t.Errorf("rendered: %s", s)
		}
	}
	if got := out.AgentConfig.Data["mcp.json"]; !strings.Contains(got, `"Authorization": "Bearer aaso-egress-placeholder"`) ||
		!strings.Contains(got, `"http://aaso-mcp-gateway.aaso-system.svc.cluster.local:8080/v1/servers/docs"`) {
		t.Errorf("mcp.json: %s", got)
	}
}

func TestGatewayKeyIsTheSidecarsOnly(t *testing.T) {
	out := mustRender(t, goldenInput())
	key := string(out.KeySecret.Data["key"])
	claims, err := mcpkey.Verify([]byte(gatewayKey), key)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "claims", claims, mcpkey.Claims{Namespace: "sessions", Session: "s1", UID: "uid-1", Run: 1})
	if len(out.KeySecret.OwnerReferences) != 1 || out.KeySecret.OwnerReferences[0].Name != "s1" {
		t.Errorf("owner: %+v", out.KeySecret.OwnerReferences)
	}
	spec := out.Job.Spec.Template.Spec
	mounted := func(c corev1.Container) bool {
		return strings.Contains(strings.Join(mounts(spec, c), ";"), "secret "+out.KeySecret.Name+" ")
	}
	if !mounted(spec.InitContainers[0]) || mounted(spec.Containers[0]) {
		t.Error("the key is not mounted into the sidecar alone")
	}
	out.KeySecret = nil
	if all := whole(t, out); strings.Contains(all, key) {
		t.Error("the key is outside its Secret")
	}
}

func TestWithoutMcpServersThereIsNoKeyAndNoGateway(t *testing.T) {
	in := goldenInput()
	in.MCPServers = nil
	out := mustRender(t, in)
	if all := whole(t, out); out.KeySecret != nil || strings.Contains(all, "aaso-mcp-gateway") || strings.Contains(all, "-mcp\"") {
		t.Errorf("%+v %s", out.KeySecret, all)
	}
}

// The controller accepts no host the gateway would refuse.
func TestMcpServerHostRule(t *testing.T) {
	server := &v1alpha1.AgentMcpServer{Spec: v1alpha1.McpServerSpec{URL: "https://a_b.example.com/mcp"}}
	if err := render.ValidateMcpServer(server); err == nil {
		t.Error("a_b.example.com is accepted")
	}
}

func TestSelfCommandEnv(t *testing.T) {
	for name, c := range map[string]struct {
		self *v1alpha1.SelfCommand
		want map[string]string
	}{
		"unset": {nil, map[string]string{}},
		"off":   {&v1alpha1.SelfCommand{AllowedCommands: []v1alpha1.AllowedCommand{"self-close"}}, map[string]string{}},
		"on": {&v1alpha1.SelfCommand{Enabled: true, AllowedCommands: []v1alpha1.AllowedCommand{"compact *", "self-close"}},
			map[string]string{"WRAPPER_SELF_COMMAND": `["compact *","self-close"]`}},
		"empty": {&v1alpha1.SelfCommand{Enabled: true}, map[string]string{"WRAPPER_SELF_COMMAND": `[]`}},
	} {
		in := goldenInput()
		in.Agent.Spec.SelfCommand = c.self
		same(t, name, env(mustRender(t, in).Job.Spec.Template.Spec.Containers[0], "WRAPPER_SELF_COMMAND"), c.want)
	}
}

func TestTheNameSessionIsTaken(t *testing.T) {
	spec := goldenInput().Agent.Spec
	spec.McpServerRefs = []v1alpha1.McpServerRef{{Name: "session"}}
	if err := render.ValidateAgent(spec, nil); err != nil {
		t.Error(err)
	}
	spec.SelfCommand = &v1alpha1.SelfCommand{Enabled: true}
	want := "mcpServerRefs: session is the name of the wrapper's own MCP server, which selfCommand turns on"
	if err := render.ValidateAgent(spec, nil); err == nil || err.Error() != want {
		t.Error(err)
	}
}

func TestARunWithARoom(t *testing.T) {
	const chatHost = "aaso-chat.aaso-system.svc.cluster.local"
	chat := render.Gateway{Service: "aaso-chat", Port: 8070, Key: []byte(gatewayKey)}
	rooms := []v1alpha1.ChatRef{{Name: "feature"}}
	call := map[string]any{"host": chatHost, "methods": []string{"POST"}, "paths": []string{"/v1/chat/*"}, "ports": []int{8070}}
	// opened are the rules of a host: what the sidecar lets through and where it puts the key.
	opened := func(out render.Objects, host string) (allowed, keyed []string) {
		t.Helper()
		of := func(rules []map[string]any) []string {
			return canon(slices.DeleteFunc(slices.Clone(rules), func(r map[string]any) bool { return r["host"] != host }))
		}
		iron := parseIron(t, out.ProxyConfig.Data["iron.yaml"])
		var injected []map[string]any
		for _, s := range iron.Transforms[1].Config.Secrets {
			injected = append(injected, s.Rules...)
		}
		return of(iron.Transforms[0].Config.Rules), of(injected)
	}

	in := goldenInput()
	in.MCPServers, in.Chat, in.Session.Spec.ChatRefs = nil, chat, rooms
	out := mustRender(t, in)
	spec := out.Job.Spec.Template.Spec
	mounted := func(c corev1.Container) bool {
		return strings.Contains(strings.Join(mounts(spec, c), ";"), "secret "+out.KeySecret.Name+" ")
	}
	if out.KeySecret == nil || !mounted(spec.InitContainers[0]) || mounted(spec.Containers[0]) {
		t.Fatal("the key is not mounted into the sidecar alone")
	}
	allowed, keyed := opened(out, chatHost)
	same(t, "allowed", allowed, canon([]map[string]any{{"host": chatHost, "methods": []string{"CONNECT"}, "ports": []int{8070}}, call}))
	same(t, "keyed", keyed, canon([]map[string]any{call}))
	policy, _ := json.Marshal(out.Policy.Object["spec"].(map[string]any)["egress"])
	want := `{"toEndpoints":[{"matchLabels":{"app.kubernetes.io/component":"api","app.kubernetes.io/name":"any-agents-session-operator",` +
		`"k8s:io.kubernetes.pod.namespace":"aaso-system"}}],"toPorts":[{"ports":[{"port":"8070","protocol":"TCP"}]}]}`
	if !strings.Contains(string(policy), want) || strings.Contains(string(policy), "mcp-gateway") {
		t.Errorf("egress: %s", policy)
	}
	same(t, "env", env(spec.Containers[0], "WRAPPER_CHAT_URL"),
		map[string]string{"WRAPPER_CHAT_URL": "http://" + chatHost + ":8070/v1/chat/"})

	in = goldenInput()
	in.Chat, in.Session.Spec.ChatRefs = chat, rooms
	out = mustRender(t, in)
	_, keyed = opened(out, chatHost)
	_, gatewayKeyed := opened(out, "aaso-mcp-gateway.aaso-system.svc.cluster.local")
	secrets := parseIron(t, out.ProxyConfig.Data["iron.yaml"]).Transforms[1].Config.Secrets
	got := injections(t, parseIron(t, out.ProxyConfig.Data["iron.yaml"]), out.Job.Spec.Template.Spec)
	if len(keyed) != 1 || len(gatewayKeyed) != 1 || got[out.KeySecret.Name+"/key"] == nil || len(got) != len(secrets) {
		t.Errorf("one key, both destinations: %v %v %v", keyed, gatewayKeyed, got)
	}

	// Without rooms the key of a run with MCP servers opens no way to the chat.
	in = goldenInput()
	in.Chat = chat
	if all := whole(t, mustRender(t, in)); strings.Contains(all, "aaso-chat") || strings.Contains(all, "WRAPPER_CHAT_URL") {
		t.Error(all)
	}
}

func TestRevision(t *testing.T) {
	input := func() render.Input {
		in := goldenInput()
		in.Egresses = append(in.Egresses, egress(v1alpha1.EgressRule{Host: "db.sessions.svc", Port: 5432}))
		in.Services = map[string]render.Service{"db.sessions.svc:5432": {Namespace: "sessions", Selector: map[string]string{"app": "db"}, TargetPort: intstr.FromInt32(5432)}}
		return in
	}
	first, second := mustRender(t, input()), mustRender(t, input())
	if first.CASecret.Data["ca.crt"] == nil || first.CACert.Data["ca.crt"] == second.CACert.Data["ca.crt"] {
		t.Fatal("the CA of two runs has to differ for this test to say anything")
	}
	if first.Revision() != second.Revision() {
		t.Error("the same input gives two revisions")
	}
	for what, change := range map[string]func(in *render.Input){
		"image":  func(in *render.Input) { in.Agent.Spec.Harness.Image = "img:2" },
		"hook":   func(in *render.Input) { in.Agent.Spec.StartHooks[0].Shell = "git clone y" },
		"secret": func(in *render.Input) { in.Auth.Spec.Subscription.SecretKeyRef.Name = "other" },
		"host":   func(in *render.Input) { in.Egresses[0].Spec.Rules[0].Host = "gitlab.com" },
		"targetPort": func(in *render.Input) {
			in.Services["db.sessions.svc:5432"] = render.Service{Namespace: "sessions", Selector: map[string]string{"app": "db"}, TargetPort: intstr.FromInt32(6432)}
		},
	} {
		in := input()
		change(&in)
		if mustRender(t, in).Revision() == first.Revision() {
			t.Errorf("another %s, the same revision", what)
		}
	}
}

// On by default; the defaults also stand for a spec the API server did not fill.
func TestSelfCompactionEnv(t *testing.T) {
	defaults := map[string]string{"WRAPPER_SELF_COMPACTION": `{"minTokens":200000,"idleAfter":900000000000,` +
		`"urgentIdleAfter":2700000000000,"maxTokens":400000,"repeatTokens":50000}`}
	for name, c := range map[string]struct {
		change func(*v1alpha1.AgentSpec)
		want   map[string]string
	}{
		"unset": {func(*v1alpha1.AgentSpec) {}, defaults},
		"off": {func(s *v1alpha1.AgentSpec) {
			s.SelfCompaction = &v1alpha1.SelfCompaction{Enabled: ptr.To(false)}
		}, map[string]string{}},
		// Such an Agent was accepted before the block: it stays so, without the wrapper's server.
		"own server session": {func(s *v1alpha1.AgentSpec) {
			s.McpServerRefs = []v1alpha1.McpServerRef{{Name: "session"}}
		}, map[string]string{}},
	} {
		in := goldenInput()
		c.change(&in.Agent.Spec)
		if name == "own server session" {
			in.MCPServers = append(in.MCPServers, &v1alpha1.AgentMcpServer{ObjectMeta: metav1.ObjectMeta{Name: "session"},
				Spec: v1alpha1.McpServerSpec{URL: "https://mcp.example.com/mcp"}})
		}
		same(t, name, env(mustRender(t, in).Job.Spec.Template.Spec.Containers[0], "WRAPPER_SELF_COMPACTION"), c.want)
		if said := render.AgentNote(in.Agent.Spec) != ""; said != (name == "own server session") {
			t.Errorf("%s: note %q", name, render.AgentNote(in.Agent.Spec))
		}
	}
}
