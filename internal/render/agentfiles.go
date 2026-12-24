package render

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/settings"
)

// Files of the agent's ConfigMap.
const (
	fileSettings = "managed-settings.json"
	fileMCP      = "mcp.json"
	// dirHooks holds the hooks below dirAgent.
	dirHooks = "hooks"
)

type hookList struct {
	phase, field string
	hooks        []v1alpha1.Hook
}

func hookLists(spec v1alpha1.AgentSpec) []hookList {
	return []hookList{{"start", "startHooks", spec.StartHooks}, {"resume", "resumeHooks", spec.ResumeHooks}, {"stop", "stopHooks", spec.StopHooks}}
}

// hookFile is the name the wrapper sorts by, so that the hooks of a phase run in list order.
func hookFile(phase string, i int, h v1alpha1.Hook) string {
	return fmt.Sprintf("%s-%02d-%s", phase, i, h.Name)
}

// configVolume is /etc/aaso: the MCP list and the hooks of the run's ConfigMap, then the
// hooks kept in ConfigMaps of the user.
func configVolume(spec v1alpha1.AgentSpec, run string) corev1.Volume {
	own := &corev1.ConfigMapProjection{
		LocalObjectReference: corev1.LocalObjectReference{Name: run},
		Items:                []corev1.KeyToPath{{Key: fileMCP, Path: fileMCP}},
	}
	sources := []corev1.VolumeProjection{{ConfigMap: own}}
	for _, l := range hookLists(spec) {
		for i, h := range l.hooks {
			file := hookFile(l.phase, i, h)
			item := corev1.KeyToPath{Key: file, Path: dirHooks + "/" + file}
			if ref := h.ConfigMapRef; ref != nil {
				item.Key = ref.Key
				sources = append(sources, corev1.VolumeProjection{ConfigMap: &corev1.ConfigMapProjection{
					LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name}, Items: []corev1.KeyToPath{item},
				}})
				continue
			}
			own.Items = append(own.Items, item)
		}
	}
	// The wrapper executes the hooks.
	return corev1.Volume{Name: volAgentConfig, VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{Sources: sources, DefaultMode: ptr.To[int32](0o555)},
	}}
}

// managedSettings merges the user's settings under the fixed ones of the wrapper and of the
// login of the run.
func managedSettings(user *apiextensionsv1.JSON, login []corev1.EnvVar) (string, error) {
	doc := map[string]any{}
	if user != nil && len(user.Raw) > 0 {
		if err := json.Unmarshal(user.Raw, &doc); err != nil || doc == nil {
			return "", errors.New("claudeSettings: must be an object")
		}
	}
	if err := refuseSettings(doc); err != nil {
		return "", err
	}
	raw, err := settings.RenderManaged()
	if err != nil {
		return "", err
	}
	fixed := map[string]any{}
	if err := json.Unmarshal(raw, &fixed); err != nil {
		return "", err
	}
	// Claude lets env of a project's settings overwrite the container's variables; managed
	// settings win over the project.
	env, _ := fixed["env"].(map[string]any)
	for _, name := range switchedOff {
		env[name] = ""
	}
	for _, v := range append(routeEnv(), login...) {
		env[v.Name] = v.Value
	}
	fixed["apiKeyHelper"] = ""
	return toJSON(merge(doc, fixed))
}

// refuseSettings rejects the keys that take bypass mode or the hooks away without overriding
// a fixed key.
func refuseSettings(doc map[string]any) error {
	for _, key := range []string{"disableAllHooks", "allowManagedHooksOnly"} {
		if _, ok := doc[key]; ok {
			return fmt.Errorf("claudeSettings.%s: the wrapper needs its hooks", key)
		}
	}
	if err := refuseLoginSettings(doc); err != nil {
		return err
	}
	env, _ := doc["env"].(map[string]any)
	for _, v := range routeEnv() {
		if _, ok := env[v.Name]; ok {
			return fmt.Errorf("claudeSettings.env.%s: is set by the operator", v.Name)
		}
	}
	raw, ok := doc["permissions"]
	if !ok {
		return nil
	}
	permissions, ok := raw.(map[string]any)
	if !ok {
		return errors.New("claudeSettings.permissions: must be an object")
	}
	for _, key := range []string{"disableBypassPermissionsMode", "ask"} {
		if _, ok := permissions[key]; ok {
			return fmt.Errorf("claudeSettings.permissions.%s: sessions run with bypassed permissions", key)
		}
	}
	denied, _ := permissions["deny"].([]any)
	for _, d := range denied {
		text, _ := d.(string)
		tool, _, _ := strings.Cut(text, "(")
		if tool == "Bash" || tool == "Edit" || tool == "Read" {
			return fmt.Errorf("claudeSettings.permissions.deny: a %s rule switches bypass mode off", tool)
		}
	}
	return nil
}

// merge lays fixed over user: objects merge, lists join, any other value of fixed wins.
func merge(user, fixed map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range user {
		out[k] = v
	}
	for k, f := range fixed {
		switch f := f.(type) {
		case map[string]any:
			u, _ := out[k].(map[string]any)
			out[k] = merge(u, f)
		case []any:
			u, _ := out[k].([]any)
			list := slices.Clone(f)
			for _, v := range u {
				if s, ok := v.(string); ok && !slices.Contains(list, any(s)) {
					list = append(list, s)
				}
			}
			out[k] = list
		default:
			out[k] = f
		}
	}
	return out
}

// placeholder stands for a header value the sidecar replaces.
const placeholder = "aaso-egress-placeholder"

// mcpConfig points claude at the gateway, one address per linked server.
func (in Input) mcpConfig() (string, error) {
	out := map[string]any{}
	for _, s := range in.MCPServers {
		out[s.Name] = map[string]any{
			"type": "http", "url": "http://" + in.serviceAddress(in.Gateway) + serverPath(s.Name),
			"headers": map[string]string{"Authorization": "Bearer " + placeholder},
		}
	}
	return toJSON(map[string]any{"mcpServers": out})
}
