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
// others it would open every token there.
func TestTheControllerCannotReadSecrets(t *testing.T) {
	chart, err := exec.Command("helm", "template", "r", "../../charts/any-agents-session-operator",
		"--set", "namespaces={one,two}", "--set", "serviceNamespaces={other}", "--set", "image.repository=i",
		"--set", "adminToken.value=x", "--set", "cnpg.enabled=true", "--set", "objectBucket.enabled=true",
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
			var role rbacv1.Role
			if err := documents.Decode(&role); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if !strings.HasSuffix(role.Kind, "Role") || strings.HasSuffix(role.Name, "-api") {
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
