package redact

import (
	"strings"
	"testing"
)

func TestRedactExactValuesLongestFirst(t *testing.T) {
	r := New("supersecret", "supersecret-extended")
	got := r.Redact("a supersecret-extended b supersecret c")
	if got != "a *** b *** c" {
		t.Fatalf("got %q", got)
	}
}

func TestRedactIgnoresShortValues(t *testing.T) {
	r := New("short", "")
	if got := r.Redact("short stays"); got != "short stays" {
		t.Fatalf("got %q", got)
	}
}

func TestFromEnvPicksSecretNames(t *testing.T) {
	r := FromEnv([]string{
		"GITHUB_TOKEN=ghvalue-12345678",
		"MY_PASSWORD=hunter2hunter2",
		"PATH=/usr/bin:/bin/bin",
		"BROKEN",
		"API_KEY=",
	})
	got := r.Redact("x ghvalue-12345678 y hunter2hunter2 z /usr/bin:/bin/bin")
	if got != "x *** y *** z /usr/bin:/bin/bin" {
		t.Fatalf("got %q", got)
	}
}

func TestFromEnvKeepsHarmlessNamesReadable(t *testing.T) {
	env := []string{"GIT_AUTHOR_NAME=Ada Lovelace", "SSH_AUTH_SOCK=/run/agent.sock",
		"NPM_AUTH=npmvalue-12345678", "PGPASSWORD=pgvalue-12345678", "AWS_SECRET_ACCESS_KEY=awsvalue-12345678"}
	got := FromEnv(env).Redact("Ada Lovelace /run/agent.sock npmvalue-12345678 pgvalue-12345678 awsvalue-12345678")
	if got != "Ada Lovelace /run/agent.sock *** *** ***" {
		t.Fatalf("got %q", got)
	}
}

func TestRedactPatterns(t *testing.T) {
	r := New()
	cases := map[string]string{
		"key sk-ant-api03-AbC_def-123 end":                   "key *** end",
		"Authorization: Bearer abc.DEF-123_x/y= end":         "Authorization: Bearer *** end",
		"tok ghp_" + strings.Repeat("a", 24) + " end":        "tok *** end",
		"tok glpat-" + strings.Repeat("b", 20) + " end":      "tok *** end",
		"clone https://user:s3cretpass@example.com/repo.git": "clone https://user:***@example.com/repo.git",
		"nothing to see here":                                "nothing to see here",
		"ghp_short is not a token":                           "ghp_short is not a token",
		"bearer lowercase.token1 works":                      "Bearer *** works",
	}
	for in, want := range cases {
		if got := r.Redact(in); got != want {
			t.Errorf("Redact(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestRedactValueWalksStructures(t *testing.T) {
	r := New("topsecretvalue")
	in := map[string]any{
		"a": "has topsecretvalue",
		"b": []any{"topsecretvalue", 3.0, map[string]any{"c": "topsecretvalue"}},
	}
	out := r.RedactValue(in).(map[string]any)
	if out["a"] != "has ***" {
		t.Fatalf("a = %v", out["a"])
	}
	list := out["b"].([]any)
	if list[0] != "***" || list[1] != 3.0 || list[2].(map[string]any)["c"] != "***" {
		t.Fatalf("b = %v", list)
	}
	if in["a"] != "has topsecretvalue" {
		t.Fatal("input mutated")
	}
}

func TestNilRedactorIsNoop(t *testing.T) {
	var r *Redactor
	if r.Redact("sk-ant-abc") != "sk-ant-abc" {
		t.Fatal("nil redactor must not change text")
	}
}

// A saved tool output can be JSON, where the value stands escaped as JSON.stringify writes it.
func TestRedactMasksTheJSONForm(t *testing.T) {
	r := New("first line\n\"two\" a\\b & c")
	if got := r.Redact(`{"text":"is first line\n\"two\" a\\b & c."}`); got != `{"text":"is ***."}` {
		t.Fatalf("got %s", got)
	}
}
