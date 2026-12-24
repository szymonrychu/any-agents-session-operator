package controller_test

import (
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
)

func TestTheChatPortIsOpenToSessionsOnly(t *testing.T) {
	for name, form := range map[string]struct {
		enabled string
		ports   []string
		key     bool
	}{
		"on":  {"true", []string{"8070"}, true},
		"off": {"false", nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			chart := renderChart(t, "--set", "namespaces={one}", "--set", "cnpg.enabled=true",
				"--set", "objectBucket.enabled=true", "--set", "objectBucket.storageClassName=c",
				"--set", "networkPolicy.enabled=true", "--set", "chat.enabled="+form.enabled)
			var ports []string
			var key, api bool
			documents := yaml.NewYAMLOrJSONDecoder(strings.NewReader(chart), 4096)
			for {
				var raw runtime.RawExtension
				if err := documents.Decode(&raw); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				// A template that renders nothing but comments leaves an empty document.
				if len(raw.Raw) == 0 || string(raw.Raw) == "null" {
					continue
				}
				var meta metav1.PartialObjectMetadata
				if err := json.Unmarshal(raw.Raw, &meta); err != nil {
					t.Fatal(err)
				}
				if meta.Name != "r-any-agents-session-operator-api" {
					continue
				}
				switch meta.Kind {
				case "NetworkPolicy":
					var policy networkingv1.NetworkPolicy
					if err := json.Unmarshal(raw.Raw, &policy); err != nil {
						t.Fatal(err)
					}
					for _, rule := range policy.Spec.Ingress {
						if !slices.ContainsFunc(rule.From, func(peer networkingv1.NetworkPolicyPeer) bool {
							return peer.PodSelector != nil && peer.PodSelector.MatchLabels["any-agents.io/role"] == "agent"
						}) {
							continue
						}
						for _, port := range rule.Ports {
							ports = append(ports, port.Port.String())
						}
					}
				case "Deployment":
					api = true
					var deployment appsv1.Deployment
					if err := json.Unmarshal(raw.Raw, &deployment); err != nil {
						t.Fatal(err)
					}
					key = slices.ContainsFunc(deployment.Spec.Template.Spec.Containers[0].Env,
						func(env corev1.EnvVar) bool { return env.Name == "MCP_GATEWAY_KEY" })
				}
			}
			slices.Sort(ports)
			if !slices.Equal(ports, form.ports) || key != form.key || !api {
				t.Errorf("sessions reach the ports %v of the API, key %v; want %v, %v", ports, key, form.ports, form.key)
			}
		})
	}
}
