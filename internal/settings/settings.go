// Package settings renders what Claude Code reads at boot: the --settings JSON (hooks at the hook
// server, bypass permissions, no feedback survey), the managed settings of the image and the seeded <CLAUDE_CONFIG_DIR>/.claude.json
// (onboarding done, workdir trusted) so a session boots without dialogs.
package settings

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
)

const (
	// HookTimeoutSeconds is the timeout of every hook.
	HookTimeoutSeconds = 30
	// ManagedDir holds managed-settings.json inside the image; Claude may not edit it.
	ManagedDir = "/etc/claude-code"
)

// pinnedEnv is switched off in every settings file: no Code Mode, no agent view.
func pinnedEnv() map[string]string {
	return map[string]string{
		"CLAUDE_CODE_EXPERIMENTAL_CODE_MODE": "0",
		"CLAUDE_CODE_DISABLE_AGENT_VIEW":     "1",
	}
}

// HookTarget is where the hooks point; *hooks.Server implements it.
type HookTarget interface {
	URL(event string) string
	Token() string
}

// Render returns the --settings JSON. With usage, the status line goes to the hook server. With
// compaction, claude compacts by itself only near the model's limit, as the wrapper asks before;
// the managed settings, and so claudeSettings of the Agent, win over these.
func Render(t HookTarget, usage, compaction bool) ([]byte, error) {
	env := pinnedEnv()
	env["CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY"] = "1"
	events := map[string]any{}
	for _, event := range hooks.Events {
		events[event] = []any{map[string]any{
			"matcher": "",
			"hooks":   []any{hook(t, event)},
		}}
	}
	doc := map[string]any{
		"hooks":                             events,
		"permissions":                       map[string]any{"defaultMode": "bypassPermissions"},
		"skipDangerousModePermissionPrompt": true,
		"feedbackSurveyRate":                0,
		"disableAgentView":                  true,
		"env":                               env,
	}
	if usage {
		// What the command printed would be shown in the terminal the wrapper reads.
		doc["statusLine"] = map[string]any{"type": "command", "command": forward(t, hooks.StatusLine) + " 2>&1"}
	}
	if compaction {
		doc["autoCompactEnabled"] = true
		doc["autoCompactWindow"] = 1_000_000
		doc["idleCompaction"] = false
	}
	return json.MarshalIndent(doc, "", "  ")
}

// hook is an http hook, except for SessionStart: Claude Code runs only command (and MCP tool)
// hooks on it, so curl forwards its input.
func hook(t HookTarget, event string) map[string]any {
	if event == hooks.SessionStart {
		return map[string]any{"type": "command", "command": forward(t, event), "timeout": HookTimeoutSeconds}
	}
	return map[string]any{
		"type":    "http",
		"url":     t.URL(event),
		"headers": map[string]string{"Authorization": "Bearer " + t.Token()},
		"timeout": HookTimeoutSeconds,
	}
}

// forward is the command that posts its input to event of the hook server.
func forward(t HookTarget, event string) string {
	return "curl -sS --noproxy '*' -m 10 -H 'Authorization: Bearer " + t.Token() +
		"' -H 'Content-Type: application/json' --data-binary @- '" + t.URL(event) + "' >/dev/null"
}

// RenderManaged returns the managed settings the image installs at ManagedDir/managed-settings.json.
// No Edit, Read or Bash rule may be denied: that switches Claude's allow-all variable off.
func RenderManaged() ([]byte, error) {
	doc := map[string]any{
		"permissions": map[string]any{
			"defaultMode": "bypassPermissions",
			"deny":        []string{"AskUserQuestion", "EnterPlanMode", "ExitPlanMode"},
		},
		"skipDangerousModePermissionPrompt": true,
		"disableAgentView":                  true,
		// The log holds the thinking; managed, so that no Agent switches it off.
		"showThinkingSummaries": true,
		"env":                   pinnedEnv(),
	}
	return json.MarshalIndent(doc, "", "  ")
}

// Write renders the settings into path (mode 0600: it holds the hook token).
func Write(path string, t HookTarget, usage, compaction bool) error {
	raw, err := Render(t, usage, compaction)
	if err != nil {
		return err
	}
	return atomicWrite(path, raw)
}

// SeedClaudeJSON merges the boot-dialog answers into <configDir>/.claude.json, keeping every key
// it does not own. A non-empty apiKey has its last 20 characters approved, so Claude does not ask
// whether to use it.
func SeedClaudeJSON(configDir, workdir, apiKey string) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(configDir, ".claude.json")
	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(raw, &doc); err != nil || doc == nil {
			return fmt.Errorf("settings: %s is not a JSON object", path)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	doc["hasCompletedOnboarding"] = true
	doc["autoUpdates"] = false
	doc["bypassPermissionsModeAccepted"] = true
	projects, ok := doc["projects"].(map[string]any)
	if !ok {
		projects = map[string]any{}
	}
	abs, err := filepath.Abs(workdir)
	if err != nil {
		return err
	}
	keys := []string{abs}
	if real, err := filepath.EvalSymlinks(abs); err == nil && real != abs {
		keys = append(keys, real)
	}
	for _, key := range keys {
		entry, ok := projects[key].(map[string]any)
		if !ok {
			entry = map[string]any{}
		}
		entry["hasTrustDialogAccepted"] = true
		projects[key] = entry
	}
	doc["projects"] = projects
	if apiKey != "" {
		responses, ok := doc["customApiKeyResponses"].(map[string]any)
		if !ok {
			responses = map[string]any{}
		}
		approved, _ := responses["approved"].([]any)
		if _, ok := responses["rejected"].([]any); !ok {
			responses["rejected"] = []any{}
		}
		suffix := apiKey[max(0, len(apiKey)-20):]
		if !slices.Contains(approved, any(suffix)) {
			approved = append(approved, suffix)
		}
		responses["approved"] = approved
		doc["customApiKeyResponses"] = responses
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(path, raw)
}

func atomicWrite(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
