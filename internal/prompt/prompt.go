// Package prompt fills the templates that turn what arrived into the text for an agent.
package prompt

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"text/template"

	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

const maxPrompt = 256 << 10

// Errors of Fill.
var (
	ErrTooLarge = errors.New("the prompt is over 256 KiB")
	ErrTemplate = errors.New("the template cannot be filled with this event")
)

// Compile parses a template that may use json.
func Compile(name, text string) (*template.Template, error) {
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

// Fill returns ErrTooLarge or ErrTemplate.
func Fill(t *template.Template, data any) (string, error) {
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

// Unfit is why a prompt that was filled with this result cannot be used; empty: it can.
func Unfit(text string, err error) string {
	switch {
	case errors.Is(err, ErrTooLarge):
		return "too_large"
	case err != nil:
		return "template"
	}
	return session.CheckText(text)
}
