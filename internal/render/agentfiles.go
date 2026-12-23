package render

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/settings"
)

// Files of the agent's ConfigMap.
const (
	fileSettings = "managed-settings.json"
	fileMCP      = "mcp.json"
)

// scriptFiles maps the file of each set script to its text. A text without a shebang is shell.
func scriptFiles(s v1alpha1.Scripts) map[string]string {
	out := map[string]string{}
	for name, text := range map[string]string{"start": s.Start, "resume": s.Resume, "stop": s.Stop} {
		if text != "" {
			if !strings.HasPrefix(text, "#!") {
				text = "#!/bin/sh\n" + text
			}
			out[name+".sh"] = text
		}
	}
	return out
}

// managedSettings merges the user's settings under the fixed ones of the wrapper.
func managedSettings(user *apiextensionsv1.JSON) (string, error) {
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
const placeholder = "placeholder"

func mcpConfig(servers []*v1alpha1.AgentMcpServer) (string, error) {
	out := map[string]any{}
	for _, s := range servers {
		entry := map[string]any{"type": "http", "url": s.Spec.URL}
		secret, err := mcpSecretHeaders(s)
		if err != nil {
			return "", err
		}
		headers := map[string]string{}
		for _, h := range s.Spec.Headers {
			if h.SecretRef == nil {
				headers[h.Name] = h.Value
			}
		}
		for _, h := range secret {
			headers[h.Name] = h.Prefix + placeholder
		}
		if len(headers) > 0 {
			entry["headers"] = headers
		}
		out[s.Name] = entry
	}
	return toJSON(map[string]any{"mcpServers": out})
}
