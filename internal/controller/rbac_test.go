package controller_test

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// The controller creates and deletes Secrets and never reads them: in a namespace shared with
// others it would open every token there. The API has no right on them at all. The MCP gateway and the webhook process have to
// read them, so their roles may only be bound to them.
func TestTheControllerCannotReadSecrets(t *testing.T) {
	chart := renderChart(t,
		"--set", "namespaces={one,two}", "--set", "serviceNamespaces={other}",
		"--set", "cnpg.enabled=true", "--set", "objectBucket.enabled=true",
		"--set", "objectBucket.storageClassName=c", "--set", "webhook.enabled=true")
	generated, err := os.ReadFile("../../config/rbac/role.yaml")
	if err != nil {
		t.Fatal(err)
	}
	readers := []string{"-mcp-gateway", "-webhook"}
	checked := 0
	for _, manifest := range []string{chart, string(generated)} {
		documents := yaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)
		for {
			// Holds a Role and a RoleBinding alike.
			var role struct {
				rbacv1.Role `json:",inline"`
				RoleRef     rbacv1.RoleRef   `json:"roleRef"`
				Subjects    []rbacv1.Subject `json:"subjects"`
			}
			if err := documents.Decode(&role); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			for _, reader := range readers {
				if !strings.HasSuffix(role.RoleRef.Name, reader) {
					continue
				}
				for _, subject := range role.Subjects {
					if !strings.HasSuffix(subject.Name, reader) {
						t.Errorf("%s/%s binds the role %s to %s", role.Namespace, role.Name, role.RoleRef.Name, subject.Name)
					}
				}
			}
			if !strings.HasSuffix(role.Kind, "Role") ||
				slices.ContainsFunc(readers, func(reader string) bool { return strings.HasSuffix(role.Name, reader) }) {
				continue
			}
			checked++
			for _, rule := range role.Rules {
				if !slices.Contains(rule.Resources, "secrets") && !slices.Contains(rule.Resources, "*") {
					continue
				}
				for _, verb := range rule.Verbs {
					if strings.HasSuffix(role.Name, "-api") {
						t.Errorf("%s %s/%s: %s on Secrets", role.Kind, role.Namespace, role.Name, verb)
						continue
					}
					if slices.Contains([]string{"get", "list", "watch", "patch", "update", "*"}, verb) {
						t.Errorf("%s %s/%s: %s on Secrets", role.Kind, role.Namespace, role.Name, verb)
					}
				}
			}
		}
	}
	// The controller and the API of two namespaces, the services of a third, the leader
	// election and the two generated ones.
	if checked < 8 {
		t.Errorf("only %d roles checked", checked)
	}
}

func renderChart(t *testing.T, args ...string) string {
	t.Helper()
	chart, err := exec.Command("helm", append([]string{"template", "r", "../../charts/any-agents-session-operator",
		"--set", "image.repository=i", "--set", "adminToken.value=x",
		"--set", "mcpGatewayKey.value=0123456789abcdef0123456789abcdef"}, args...)...).Output()
	if err != nil {
		var failed *exec.ExitError
		if errors.As(err, &failed) {
			t.Fatalf("helm: %s", failed.Stderr)
		}
		t.Fatalf("this test needs helm: %v", err)
	}
	return string(chart)
}

// The private registry may hold the proxy and wrapper images, so every session pod needs the
// pull Secret without its Agent naming it.
func TestThePullSecretReachesSessionPods(t *testing.T) {
	for name, form := range map[string]struct {
		set, secret string
		made        []string
	}{
		"value":      {"imagePullSecret.value=x", "r-any-agents-session-operator-pull", []string{"one", "two"}},
		"secretFrom": {"imagePullSecret.secretFrom.name=regcred,imagePullSecret.secretFrom.value=.dockerconfigjson", "regcred", nil},
	} {
		t.Run(name, func(t *testing.T) {
			// The release namespace is one of the session namespaces.
			chart := renderChart(t, "--namespace", "one", "--set", "namespaces={one,two}",
				"--set", "s3.endpoint=http://s:1", "--set", "s3.bucket=b", "--set", "cnpg.enabled=true",
				"--set", "s3.accessKey.value=a", "--set", "s3.secretKey.value=b", "--set", form.set)
			var made []string
			documents := yaml.NewYAMLOrJSONDecoder(strings.NewReader(chart), 4096)
			for {
				var secret corev1.Secret
				if err := documents.Decode(&secret); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				if secret.Kind == "Secret" && secret.Type == corev1.SecretTypeDockerConfigJson {
					if secret.Name != form.secret {
						t.Errorf("made %s, want %s", secret.Name, form.secret)
					}
					made = append(made, secret.Namespace)
				}
			}
			slices.Sort(made)
			if !slices.Equal(made, form.made) {
				t.Errorf("made the Secret in %v, want %v", made, form.made)
			}
			if flag := "- --session-pull-secret=" + form.secret + "\n"; strings.Count(chart, flag) != 1 {
				t.Errorf("the controller lacks %q", flag)
			}
		})
	}
}
