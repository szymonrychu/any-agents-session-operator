package webhook

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/prompt"
)

func compile(t *testing.T, s v1alpha1.WebhookSpec) *Rules {
	t.Helper()
	if s.StartPrompt == "" {
		s.StartPrompt = "go"
	}
	r, err := Compile(s)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func parse(t *testing.T, raw string) any {
	t.Helper()
	body, err := ParseBody([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func example(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestFilters(t *testing.T) {
	const githubIssue = `header["x-github-event"] == "issues" && body.action == "opened"
&& body.issue.labels.exists(l, l.name == "agent")`
	issues := map[string]string{"x-github-event": "issues"}
	for _, c := range []struct {
		data, filter string
		header       map[string]string
		from, to     string // makes the event one the filter refuses
	}{
		{"github-issue", githubIssue, issues, `"opened"`, `"closed"`},
		{"github-issue", githubIssue, issues, `"agent"`, `"other"`},
		{"github-pull-request", `header["x-github-event"] == "pull_request" && body.action in ["opened", "synchronize"]`,
			map[string]string{"x-github-event": "pull_request"}, `"opened"`, `"closed"`},
		{"gitlab-issue", `body.object_kind == "issue" && body.object_attributes.action == "open"`, nil, `"open"`, `"close"`},
		{"gitlab-merge-request", `body.object_kind == "merge_request" && body.object_attributes.action == "open"`, nil, `"open"`, `"merge"`},
		{"grafana", `body.status == "firing"`, nil, `"status":"firing"`, `"status":"resolved"`},
		{"trading", `body.tier == 1`, nil, `"tier":1`, `"tier":2`},
		{"trading", `body.tier == 1`, nil, `"tier":1`, `"tier":1.5`},
	} {
		r := compile(t, v1alpha1.WebhookSpec{Filter: c.filter})
		raw := example(t, c.data)
		if ok, why := r.Match(t.Context(), parse(t, raw), c.header); !ok {
			t.Errorf("%s: no: %q", c.data, why)
		}
		if ok, _ := r.Match(t.Context(), parse(t, strings.ReplaceAll(raw, c.from, c.to)), c.header); ok {
			t.Errorf("%s with %s: yes", c.data, c.to)
		}
	}

	if ok, why := compile(t, v1alpha1.WebhookSpec{Filter: `body.tier == 1`}).Match(t.Context(), parse(t, `{"tier":1.0}`), nil); !ok {
		t.Errorf("1.0: no: %q", why)
	}

	const private = "value-of-the-event"
	event := parse(t, `{"name":"`+private+`"}`)
	for _, filter := range []string{`body.gone == 1`, `body[body.name] == 1`, `body.name`, `int(body.name) == 1`} {
		ok, why := compile(t, v1alpha1.WebhookSpec{Filter: filter}).Match(t.Context(), event, nil)
		if ok || why == "" || strings.Contains(why, private) {
			t.Errorf("%s: %v, %q", filter, ok, why)
		}
	}

	if ok, why := compile(t, v1alpha1.WebhookSpec{}).Match(t.Context(), event, nil); !ok {
		t.Errorf("without a filter: no: %q", why)
	}
}

func TestPrompts(t *testing.T) {
	prompts := func(start, followup, raw string) (string, string, error) {
		s, f, startErr, followupErr := compile(t, v1alpha1.WebhookSpec{StartPrompt: start, FollowupPrompt: followup}).
			Prompts(parse(t, raw), map[string]string{"x-github-event": "issues"})
		return s, f, errors.Join(startErr, followupErr)
	}

	start, followup, err := prompts(`Issue #{{ .body.issue.number }} in {{ .body.repository.full_name }} was opened.
{{ .body.issue.title }}
{{ .body.issue.body }}
`, `Another issue: #{{ .body.issue.number }} {{ .body.issue.title }}`, example(t, "github-issue"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "Issue #1 in Codertocat/Hello-World was opened.\nSpelling error in the README file\n" +
		"It looks like you accidently spelled 'commit' with two 't's.\n"; start != want {
		t.Errorf("start %q", start)
	}
	if want := "Another issue: #1 Spelling error in the README file"; followup != want {
		t.Errorf("followup %q", followup)
	}

	for _, c := range []struct{ template, raw, want string }{
		{`{{ .body.a.b }}`, `{}`, "<no value>"},
		{`{{ .body.a.b }}`, `{"a":null}`, "<no value>"},
		{`{{ .body.a.b }}`, `null`, "<no value>"},
		{`{{ range .body.l }}{{ .a.b }}{{ end }}`, `{"l":[{"a":null}]}`, "<no value>"},
		{`{{ .body.id }}`, `{"id":444500041}`, "444500041"},
		{`{{ .body.id }}`, `{"id":18446744073709551615}`, "18446744073709551615"},
		{`{{ json .body }}`, `{"id":444500041,"gone":null,"t":"a<b"}`, `{"id":444500041,"t":"a<b"}`},
		{`{{ index .header "x-github-event" }}`, `{}`, "issues"},
	} {
		start, followup, err := prompts(c.template, "", c.raw)
		if err != nil || start != c.want || followup != c.want {
			t.Errorf("%s of %s: %q, %q, %v", c.template, c.raw, start, followup, err)
		}
	}

	// Go's own message would quote the event.
	_, _, err = prompts(`{{ .body.action.name }}`, "", `{"action":"opened"}`)
	if !errors.Is(err, prompt.ErrTemplate) || strings.Contains(err.Error(), "opened") {
		t.Errorf("a field of a text: %v", err)
	}
	if _, _, err := prompts("ok", `{{ .body.action.name }}`, `{"action":"opened"}`); !errors.Is(err, prompt.ErrTemplate) {
		t.Errorf("a followup that fails: %v", err)
	}

	// 2^40 rounds of 1 KiB end only if the writer stops them.
	long := `{"l":[` + strings.Repeat("1,", 1023) + `1],"t":"` + strings.Repeat("x", 1024) + `"}`
	loop := `{{ range .body.l }}{{ range $.body.l }}{{ range $.body.l }}{{ range $.body.l }}` +
		`{{ $.body.t }}{{ end }}{{ end }}{{ end }}{{ end }}`
	if _, _, err := prompts(loop, "", long); !errors.Is(err, prompt.ErrTooLarge) {
		t.Errorf("a loop: %v", err)
	}
	full := strings.Repeat("x", 256<<10)
	if start, _, err := prompts(full, "", `{}`); err != nil || start != full {
		t.Errorf("256 KiB: %d, %v", len(start), err)
	}
}

func TestCompileSaysWhatIsWrong(t *testing.T) {
	for field, s := range map[string]v1alpha1.WebhookSpec{
		"filter":         {Filter: `body.a ==`, StartPrompt: "go"},
		"filter ":        {Filter: `1 + 1`, StartPrompt: "go"},
		"startPrompt":    {StartPrompt: `{{ .body.a `},
		"followupPrompt": {StartPrompt: "go", FollowupPrompt: `{{ nothing }}`},
	} {
		if _, err := Compile(s); err == nil || !strings.HasPrefix(err.Error(), strings.TrimSpace(field)+": ") {
			t.Errorf("%s: %v", field, err)
		}
	}
}
