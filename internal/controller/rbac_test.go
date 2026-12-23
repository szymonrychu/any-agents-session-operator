package controller_test

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// The controller creates and deletes Secrets and never reads them: in a namespace shared with
// others it would open every token there. The MCP gateway has to read them, so its roles may
// only be bound to it.
func TestTheControllerCannotReadSecrets(t *testing.T) {
	chart, err := exec.Command("helm", "template", "r", "../../charts/any-agents-session-operator",
		"--set", "namespaces={one,two}", "--set", "serviceNamespaces={other}", "--set", "image.repository=i",
		"--set", "adminToken.value=x", "--set", "mcpGatewayKey.value=0123456789abcdef0123456789abcdef",
		"--set", "cnpg.enabled=true", "--set", "objectBucket.enabled=true",
		"--set", "objectBucket.storageClassName=c").Output()
	if err != nil {
		var failed *exec.ExitError
		if errors.As(err, &failed) {
			t.Fatalf("helm: %s", failed.Stderr)
		}
		t.Fatalf("this test needs helm: %v", err)
	}
	generated, err := os.ReadFile("../../config/rbac/role.yaml")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, manifest := range []string{string(chart), string(generated)} {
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
			if strings.HasSuffix(role.RoleRef.Name, "-mcp-gateway") {
				for _, subject := range role.Subjects {
					if !strings.HasSuffix(subject.Name, "-mcp-gateway") {
						t.Errorf("%s/%s binds the role of the gateway to %s", role.Namespace, role.Name, subject.Name)
					}
				}
			}
			if !strings.HasSuffix(role.Kind, "Role") || strings.HasSuffix(role.Name, "-api") || strings.HasSuffix(role.Name, "-mcp-gateway") {
				continue
			}
			checked++
			for _, rule := range role.Rules {
				if !slices.Contains(rule.Resources, "secrets") && !slices.Contains(rule.Resources, "*") {
					continue
				}
				for _, verb := range rule.Verbs {
					if slices.Contains([]string{"get", "list", "watch", "patch", "update", "*"}, verb) {
						t.Errorf("%s %s/%s: %s on Secrets", role.Kind, role.Namespace, role.Name, verb)
					}
				}
			}
		}
	}
	// Two namespaces, the services of a third, the leader election and the generated ones.
	if checked < 6 {
		t.Errorf("only %d roles checked", checked)
	}
}
