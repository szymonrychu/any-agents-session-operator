package settings

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type target struct{}

func (target) URL(event string) string { return "http://127.0.0.1:9/hooks/" + event }
func (target) Token() string           { return "tok" }

func TestRenderHooksPermissionsAndEnv(t *testing.T) {
	raw, err := Render(target{}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	hooks := doc["hooks"].(map[string]any)
	if len(hooks) != 8 {
		t.Fatalf("hooks = %v", hooks)
	}
	for event, groups := range hooks {
		hook := groups.([]any)[0].(map[string]any)["hooks"].([]any)[0].(map[string]any)
		url := "http://127.0.0.1:9/hooks/" + event
		if event == "SessionStart" { // Claude runs no http hook on SessionStart
			cmd, _ := hook["command"].(string)
			if hook["type"] != "command" || !strings.Contains(cmd, url) || !strings.Contains(cmd, "Bearer tok") {
				t.Errorf("%s hook = %v", event, hook)
			}
			continue
		}
		if hook["type"] != "http" || hook["url"] != url || hook["headers"].(map[string]any)["Authorization"] != "Bearer tok" {
			t.Errorf("%s hook = %v", event, hook)
		}
	}
	if doc["permissions"].(map[string]any)["defaultMode"] != "bypassPermissions" {
		t.Errorf("permissions = %v", doc["permissions"])
	}
	if doc["skipDangerousModePermissionPrompt"] != true || doc["feedbackSurveyRate"] != 0.0 {
		t.Errorf("flags = %v", doc)
	}
	env := doc["env"].(map[string]any)
	if env["CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY"] != "1" || env["CLAUDE_CODE_EXPERIMENTAL_CODE_MODE"] != "0" ||
		env["CLAUDE_CODE_DISABLE_AGENT_VIEW"] != "1" || doc["disableAgentView"] != true {
		t.Errorf("env = %v, disableAgentView = %v", doc["env"], doc["disableAgentView"])
	}
}

func TestRenderStatusLine(t *testing.T) {
	for _, usage := range []bool{false, true} {
		raw, err := Render(target{}, usage, false)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		line, ok := doc["statusLine"].(map[string]any)
		if ok != usage {
			t.Fatalf("usage %v: statusLine = %v", usage, doc["statusLine"])
		}
		if !usage {
			continue
		}
		cmd, _ := line["command"].(string)
		if line["type"] != "command" || !strings.Contains(cmd, "http://127.0.0.1:9/hooks/StatusLine") ||
			!strings.Contains(cmd, "Bearer tok") || !strings.HasSuffix(cmd, ">/dev/null 2>&1") {
			t.Errorf("statusLine = %v", line)
		}
		if n := len(doc["hooks"].(map[string]any)); n != 8 {
			t.Errorf("%d hooks", n)
		}
	}
}

func TestRenderManagedNeverDeniesEditReadOrBash(t *testing.T) {
	raw, err := RenderManaged()
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Permissions struct {
			Deny []string `json:"deny"`
		} `json:"permissions"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, rule := range doc.Permissions.Deny {
		if name, _, _ := strings.Cut(rule, "("); name == "Edit" || name == "Read" || name == "Bash" || name == "Write" {
			t.Errorf("deny rule %q disables allow-all", rule)
		}
	}
	for _, tool := range []string{"AskUserQuestion", "EnterPlanMode", "ExitPlanMode"} {
		if !slices.Contains(doc.Permissions.Deny, tool) {
			t.Errorf("%s is not denied", tool)
		}
	}
}

func TestWriteIsPrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.json")
	if err := Write(path, target{}, false, false); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("stat %v %v", st, err)
	}
}

func readJSON(t *testing.T, path string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestSeedClaudeJSONCreatesFile(t *testing.T) {
	cfg, work := t.TempDir(), t.TempDir()
	if err := SeedClaudeJSON(cfg, work, ""); err != nil {
		t.Fatal(err)
	}
	doc := readJSON(t, filepath.Join(cfg, ".claude.json"))
	if doc["hasCompletedOnboarding"] != true || doc["autoUpdates"] != false || doc["bypassPermissionsModeAccepted"] != true {
		t.Fatalf("doc = %v", doc)
	}
	if _, ok := doc["customApiKeyResponses"]; ok {
		t.Fatalf("no API key, no customApiKeyResponses: %v", doc)
	}
	real, _ := filepath.EvalSymlinks(work)
	for _, key := range []string{work, real} {
		proj, ok := doc["projects"].(map[string]any)[key].(map[string]any)
		if !ok || proj["hasTrustDialogAccepted"] != true {
			t.Errorf("project %s not trusted: %v", key, doc["projects"])
		}
	}
}

func TestSeedClaudeJSONKeepsUnknownKeys(t *testing.T) {
	cfg, work := t.TempDir(), t.TempDir()
	existing := `{"userID":"abc","autoUpdates":true,"projects":{"/other":{"allowedTools":["x"]},"` + work + `":{"history":[1],"hasTrustDialogAccepted":false}}}`
	if err := os.WriteFile(filepath.Join(cfg, ".claude.json"), []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := SeedClaudeJSON(cfg, work, ""); err != nil {
		t.Fatal(err)
	}
	doc := readJSON(t, filepath.Join(cfg, ".claude.json"))
	if doc["userID"] != "abc" || doc["autoUpdates"] != false || doc["hasCompletedOnboarding"] != true {
		t.Fatalf("doc = %v", doc)
	}
	projects := doc["projects"].(map[string]any)
	if projects["/other"].(map[string]any)["allowedTools"] == nil {
		t.Fatal("other project dropped")
	}
	mine := projects[work].(map[string]any)
	if mine["history"] == nil || mine["hasTrustDialogAccepted"] != true {
		t.Fatalf("project = %v", mine)
	}
}

func TestSeedClaudeJSONApprovesTheAPIKeySuffix(t *testing.T) {
	cfg, work := t.TempDir(), t.TempDir()
	existing := `{"customApiKeyResponses":{"approved":["old"]}}`
	if err := os.WriteFile(filepath.Join(cfg, ".claude.json"), []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}
	key := "sk-ant-api03-0123456789abcdefghijklmnop"
	for i := 0; i < 2; i++ { // twice: the suffix is not added again
		if err := SeedClaudeJSON(cfg, work, key); err != nil {
			t.Fatal(err)
		}
	}
	resp := readJSON(t, filepath.Join(cfg, ".claude.json"))["customApiKeyResponses"].(map[string]any)
	approved := resp["approved"].([]any)
	if len(approved) != 2 || approved[0] != "old" || approved[1] != key[len(key)-20:] {
		t.Errorf("approved = %v", approved)
	}
	if rejected, ok := resp["rejected"].([]any); !ok || len(rejected) != 0 {
		t.Errorf("rejected = %v", resp["rejected"])
	}
}

func TestSeedClaudeJSONShortAPIKeyIsApprovedWhole(t *testing.T) {
	cfg := t.TempDir()
	if err := SeedClaudeJSON(cfg, t.TempDir(), "short"); err != nil {
		t.Fatal(err)
	}
	resp := readJSON(t, filepath.Join(cfg, ".claude.json"))["customApiKeyResponses"].(map[string]any)
	if got := resp["approved"].([]any); len(got) != 1 || got[0] != "short" {
		t.Errorf("approved = %v", got)
	}
}
