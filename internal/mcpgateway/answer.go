package mcpgateway

import (
	"errors"
	"slices"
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
