package mcpgateway

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
)

// maxAnswer bounds one answer or one event of a server.
const maxAnswer = 8 << 20

var errAnswer = errors.New("the answer of the MCP server cannot be read")

// filterAnswer re-reads a message of the server and leaves in a tool list only what the policy
// offers. Any result with tools counts, whatever request it answers: a list can arrive on the
// stream of another request, on a GET stream or in a replay. listing says that the message must
// be the answer to a tools/list.
func filterAnswer(data []byte, listing bool, current func() (policy, error)) (map[string]any, error) {
	body, err := decode(data)
	if errors.Is(err, errTooMany) {
		return nil, err
	}
	if err != nil {
		return nil, errAnswer
	}
	for k := range body {
		if !slices.Contains(messageKeys, k) {
			delete(body, k)
		}
	}
	raw, hasResult := body["result"]
	result, isObject := raw.(map[string]any)
	if !isObject {
		if hasResult && listing {
			return nil, errAnswer
		}
		return body, nil
	}
	dropSpellings(result, "tools")
	list, hasTools := result["tools"]
	if !hasTools {
		if listing {
			return nil, errAnswer
		}
		return body, nil
	}
	tools, ok := list.([]any)
	if !ok {
		return nil, errAnswer
	}
	p, err := current()
	if err != nil {
		return nil, err
	}
	out := []any{}
	for _, t := range tools {
		tool, ok := t.(map[string]any)
		if !ok {
			return nil, errAnswer
		}
		dropSpellings(tool, "name")
		dropSpellings(tool, "description")
		name, ok := tool["name"].(string)
		if !ok {
			return nil, errAnswer
		}
		offered, description, ok := p.offer(name)
		if !ok {
			continue
		}
		tool["name"] = offered
		if description != "" {
			tool["description"] = description
		}
		out = append(out, tool)
	}
	result["tools"] = out
	return body, nil
}

func dropSpellings(m map[string]any, key string) {
	for k := range m {
		if k != key && strings.EqualFold(k, key) {
			delete(m, k)
		}
	}
}

// event is one server-sent event.
type event struct {
	comment         bool
	name, id, retry string
	data            string
	hasData, hasID  bool
}

// readEvents calls fn for each event of an event stream. Lines end with CR, LF or both, as the
// client may read them, so no field written from an event can hold a line of its own.
func readEvents(r io.Reader, fn func(event) error) error {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 64<<10), maxAnswer)
	afterCR := false
	s.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		skip := 0
		if afterCR && len(data) > 0 {
			afterCR = false
			if data[0] == '\n' {
				skip, data = 1, data[1:]
			}
		}
		if i := bytes.IndexAny(data, "\r\n"); i >= 0 {
			afterCR = data[i] == '\r'
			return skip + i + 1, data[:i], nil
		}
		// An unfinished line at the end belongs to an unfinished event: the client drops it too.
		return skip, nil, nil
	})
	var e event
	var data []string
	size, first := 0, true
	for s.Scan() {
		line := s.Text()
		if first {
			line, first = strings.TrimPrefix(line, "\ufeff"), false
		}
		if line == "" {
			e.data = strings.Join(data, "\n")
			if e.hasData || e.hasID || e.retry != "" {
				if err := fn(e); err != nil {
					return err
				}
			}
			e, data, size = event{}, nil, 0
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "":
			if err := fn(event{comment: true}); err != nil {
				return err
			}
		case "data":
			if size += len(value) + 1; size > maxAnswer {
				return errAnswer
			}
			data, e.hasData = append(data, value), true
		case "event":
			e.name = value
		case "id":
			e.id, e.hasID = value, true
		case "retry":
			if _, err := strconv.ParseUint(value, 10, 32); err == nil {
				e.retry = value
			}
		}
	}
	return s.Err()
}

// text is the event as the gateway writes it.
func (e event) text() string {
	if e.comment {
		return ":\n\n"
	}
	var b strings.Builder
	if e.name != "" {
		b.WriteString("event: " + e.name + "\n")
	}
	if e.hasID {
		b.WriteString("id: " + e.id + "\n")
	}
	if e.retry != "" {
		b.WriteString("retry: " + e.retry + "\n")
	}
	if e.hasData {
		b.WriteString("data: " + e.data + "\n")
	}
	b.WriteString("\n")
	return b.String()
}
