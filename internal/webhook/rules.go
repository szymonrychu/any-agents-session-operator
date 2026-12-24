package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"text/template"
	"time"

	"cel.dev/cel-go/cel"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

const (
	maxPrompt     = 256 << 10
	filterTimeout = 5 * time.Second
)

// Errors of Prompts.
var (
	ErrTooLarge = errors.New("the prompt is over 256 KiB")
	ErrTemplate = errors.New("the template cannot be filled with this event")
)

// Rules are the compiled filter and templates of one Webhook.
type Rules struct {
	filter          cel.Program // nil: every event passes
	start, followup *template.Template
}

// Compile returns an error that names the field, for the status of the Webhook.
func Compile(s v1alpha1.WebhookSpec) (*Rules, error) {
	r := &Rules{}
	var err error
	if s.Filter != "" {
		if r.filter, err = compileFilter(s.Filter); err != nil {
			return nil, fmt.Errorf("filter: %w", err)
		}
	}
	if r.start, err = compileTemplate("startPrompt", s.StartPrompt); err != nil {
		return nil, fmt.Errorf("startPrompt: %w", err)
	}
	r.followup = r.start
	if s.FollowupPrompt != "" {
		if r.followup, err = compileTemplate("followupPrompt", s.FollowupPrompt); err != nil {
			return nil, fmt.Errorf("followupPrompt: %w", err)
		}
	}
	return r, nil
}

func compileFilter(expression string) (cel.Program, error) {
	env, err := cel.NewEnv(
		cel.Variable("body", cel.DynType),
		cel.Variable("header", cel.MapType(cel.StringType, cel.StringType)),
		cel.CrossTypeNumericComparisons(true),
	)
	if err != nil {
		return nil, err
	}
	ast, issues := env.Compile(expression)
	if issues.Err() != nil {
		return nil, issues.Err()
	}
	// What a field of the body holds is known only with the event.
	if t := ast.OutputType(); !t.IsExactType(cel.BoolType) && !t.IsExactType(cel.DynType) {
		return nil, fmt.Errorf("gives %s, not true or false", t)
	}
	return env.Program(ast, cel.InterruptCheckFrequency(100))
}

func compileTemplate(name, text string) (*template.Template, error) {
	return template.New(name).Funcs(template.FuncMap{"json": toJSON}).Parse(text)
}

func toJSON(v any) (string, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}

// Match says whether the filter lets the event pass. why is empty when the filter said no,
// and names the trouble when it could not say.
func (r *Rules) Match(ctx context.Context, body any, header map[string]string) (ok bool, why string) {
	if r.filter == nil {
		return true, ""
	}
	ctx, cancel := context.WithTimeout(ctx, filterTimeout)
	defer cancel()
	out, _, err := r.filter.ContextEval(ctx, map[string]any{"body": body, "header": header})
	switch {
	case ctx.Err() != nil:
		return false, "the filter was stopped before it was done"
	case err != nil:
		// The text of CEL's error may quote the event.
		return false, "the filter could not be evaluated: a field is missing or of another type"
	}
	ok, isBool := out.Value().(bool)
	if !isBool {
		return false, "the filter did not give true or false"
	}
	return ok, ""
}

// Prompts fills both templates. They see the body without its null fields, so that a field
// below a null prints as a missing one does.
func (r *Rules) Prompts(body any, header map[string]string) (start, followup string, err error) {
	data := map[string]any{"header": header}
	if body != nil {
		data["body"] = withoutNulls(body)
	}
	if start, err = fill(r.start, data); err != nil {
		return "", "", err
	}
	if r.followup == r.start {
		return start, start, nil
	}
	if followup, err = fill(r.followup, data); err != nil {
		return "", "", err
	}
	return start, followup, nil
}

func fill(t *template.Template, data any) (string, error) {
	var w capped
	if err := t.Execute(&w, data); err != nil {
		if errors.Is(err, ErrTooLarge) {
			return "", ErrTooLarge
		}
		// The text of Go's error may quote the event.
		return "", ErrTemplate
	}
	return w.b.String(), nil
}

// capped stops a template at the size of the largest prompt.
type capped struct{ b strings.Builder }

func (c *capped) Write(p []byte) (int, error) {
	if c.b.Len()+len(p) > maxPrompt {
		return 0, ErrTooLarge
	}
	return c.b.Write(p)
}

// withoutNulls copies: the filter and the log keep the event as it came.
func withoutNulls(v any) any {
	switch t := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, e := range t {
			if e != nil {
				m[k] = withoutNulls(e)
			}
		}
		return m
	case []any:
		l := make([]any, len(t))
		for i, e := range t {
			l[i] = withoutNulls(e)
		}
		return l
	}
	return v
}
