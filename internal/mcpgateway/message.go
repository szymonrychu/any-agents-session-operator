package mcpgateway

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// JSON-RPC error codes.
const (
	codeParse    = -32700
	codeRequest  = -32600
	codeMethod   = -32601
	codeParams   = -32602
	codeInternal = -32603
)

var errMessage = errors.New("not a single JSON-RPC 2.0 message")

var messageKeys = []string{"jsonrpc", "id", "method", "params", "result", "error"}

// requestMethods are the methods of requests the gateway forwards. Every other method is refused:
// a server may know it as another spelling of tools/call.
var requestMethods = map[string]bool{
	"initialize": true, "ping": true, "server/discover": true,
	methodToolsList: true, methodToolsCall: true,
	"resources/list": true, "resources/templates/list": true, "resources/read": true,
	"resources/subscribe": true, "resources/unsubscribe": true, "subscriptions/listen": true,
	"prompts/list": true, "prompts/get": true, "completion/complete": true, "logging/setLevel": true,
	"tasks/get": true, "tasks/result": true, "tasks/cancel": true, "tasks/update": true,
}

var notificationMethods = map[string]bool{
	"notifications/initialized": true, "notifications/cancelled": true, "notifications/progress": true,
	"notifications/roots/list_changed": true, "notifications/tasks/status": true,
}

const (
	methodToolsList = "tools/list"
	methodToolsCall = "tools/call"
)

// decode reads one JSON object. Duplicate keys, invalid UTF-8 and lone surrogates are refused, and
// numbers keep their text.
func decode(data []byte) (map[string]any, error) {
	if countItems(data) > maxItems {
		return nil, errTooMany
	}
	if !jsontext.Value(data).IsValid() {
		return nil, errMessage
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var out map[string]any
	if err := d.Decode(&out); err != nil || out == nil {
		return nil, errMessage
	}
	return out, nil
}

// encode is the gateway's own encoding of a message, on one line.
func encode(m map[string]any) ([]byte, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(m); err != nil {
		return nil, fmt.Errorf("encoding a message: %w", err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// request is a message of the agent.
type request struct {
	body   map[string]any
	method string // empty for an answer to a request of the server
	id     any    // nil for a notification
	params map[string]any
}

// onlyKeys reports a key of m outside keys. It matches exactly, so another spelling of a known key
// is refused too.
func onlyKeys(m map[string]any, keys ...string) error {
	for k := range m {
		if !slices.Contains(keys, k) {
			return fmt.Errorf("unexpected member %q", k)
		}
	}
	return nil
}

// spelled returns the member key of m as a string and refuses another spelling of it.
func spelled(m map[string]any, key string) (string, error) {
	for k := range m {
		if k != key && strings.EqualFold(k, key) {
			return "", fmt.Errorf("unexpected member %q", k)
		}
	}
	s, ok := m[key].(string)
	if !ok {
		return "", fmt.Errorf("params.%s must be a string", key)
	}
	return s, nil
}

func parseRequest(data []byte) (request, error) {
	body, err := decode(data)
	if err != nil {
		return request{}, err
	}
	if err := onlyKeys(body, messageKeys...); err != nil {
		return request{}, err
	}
	if body["jsonrpc"] != "2.0" {
		return request{}, errMessage
	}
	out := request{body: body}
	id, hasID := body["id"]
	if hasID {
		switch id.(type) {
		case string, json.Number:
			out.id = id
		default:
			return request{}, errors.New("id must be a string or a number")
		}
	}
	_, result := body["result"]
	_, failed := body["error"]
	rawMethod, hasMethod := body["method"]
	if !hasMethod {
		if _, params := body["params"]; params || !hasID || result == failed {
			return request{}, errMessage
		}
		return out, nil
	}
	method, ok := rawMethod.(string)
	if !ok || method == "" || result || failed {
		return request{}, errMessage
	}
	out.method = method
	if p, ok := body["params"]; ok {
		if out.params, ok = p.(map[string]any); !ok {
			return out, errors.New("params must be an object")
		}
	}
	return out, nil
}
