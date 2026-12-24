package mcpserver

import (
	"encoding/json"
	"iter"

	"github.com/szymonrychu/any-agents-session-operator/internal/history"
)

const (
	// maxAnswer is the most bytes of the text of one answer, frame what is left of them for
	// everything around the entries of a page.
	maxAnswer = 40000
	frame     = 1000
	room      = maxAnswer - frame

	cutChars = 200
)

// page fills an answer entry by entry and stops before the one that would pass room; next is
// then the key of the last entry shown. The entries are read no further than that.
func page[T any](entries iter.Seq2[T, error], room int, key func(T) string) (shown []json.RawMessage, next string, err error) {
	shown = []json.RawMessage{}
	size, last := 0, ""
	for entry, err := range entries {
		if err != nil {
			return nil, "", err
		}
		out, err := fit(entry, room)
		if err != nil {
			return nil, "", err
		}
		if len(shown) > 0 && size+len(out) > room {
			return shown, last, nil
		}
		shown, size, last = append(shown, out), size+len(out)+1, key(entry)
	}
	return shown, "", nil
}

// fit is the entry as sent. One larger than room comes without its labels and with its message,
// prompt and text cut.
func fit(entry any, room int) (json.RawMessage, error) {
	out, err := history.Encode(entry)
	if err != nil || len(out) <= room {
		return out, err
	}
	var fields map[string]any
	if err := json.Unmarshal(out, &fields); err != nil {
		return nil, err
	}
	delete(fields, "labels")
	for _, name := range []string{"message", "prompt", "text"} {
		if text, ok := fields[name].(string); ok {
			fields[name], _ = history.Preview(text, cutChars)
		}
	}
	fields["cut"] = true
	return history.Encode(fields)
}
