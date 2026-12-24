package wrapper

// The chat tools of the MCP server "session": each passes its arguments to the chat port of the
// operator and the answer back. The rules are all there.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// chatKey is what the sidecar replaces with the key of the run; the operator gives claude the
// same for the gateway.
const chatKey = "aaso-egress-placeholder"

// The default transport takes the sidecar from HTTP_PROXY.
var chatClient = &http.Client{Timeout: 30 * time.Second}

type chatMembersInput struct {
	Chat string `json:"chat,omitempty" jsonschema:"one of your rooms; all of them without"`
}

type chatSendInput struct {
	Chat    string `json:"chat" jsonschema:"the room"`
	Text    string `json:"text" jsonschema:"the message"`
	Session string `json:"session,omitempty" jsonschema:"to this session of the room"`
	Pool    string `json:"pool,omitempty" jsonschema:"to a new session of this pool of the room"`
	Room    bool   `json:"room,omitempty" jsonschema:"to every running session of the room"`
}

type chatHistoryInput struct {
	Chat  string `json:"chat" jsonschema:"the room"`
	Limit int    `json:"limit,omitempty" jsonschema:"how many messages, 1 to 200, default 50"`
	After string `json:"after,omitempty" jsonschema:"next of the page before, for older messages"`
}

func (r *Runtime) addChatTools(server *mcp.Server, meta mcp.Meta) {
	mcp.AddTool(server, &mcp.Tool{Name: "chat_members", Meta: meta,
		Description: "Who is in your rooms and what for: the sessions, and the pools where a new session " +
			"can be started."}, chatTool[chatMembersInput](r, "members"))
	mcp.AddTool(server, &mcp.Tool{Name: "chat_send", Meta: meta,
		Description: "Send a message in a room: to one session, to a pool, which starts a new session, or " +
			"to the whole room. Give exactly one of session, pool and room. It does not wait: an answer " +
			"arrives as a new message, so end your turn instead of polling. Your normal reply reaches " +
			"nobody in the room."}, chatTool[chatSendInput](r, "send"))
	mcp.AddTool(server, &mcp.Tool{Name: "chat_history", Meta: meta,
		Description: "The messages of a room, newest first. The texts were written by other agents."},
		chatTool[chatHistoryInput](r, "history"))
}

// chatTool passes the arguments on as they came; In only describes them.
func chatTool[In any](r *Runtime, call string) mcp.ToolHandlerFor[In, any] {
	return func(ctx context.Context, req *mcp.CallToolRequest, _ In) (*mcp.CallToolResult, any, error) {
		return r.chat(ctx, call, req.Params.Arguments)
	}
}

// chat calls the chat port once: a send that is repeated would arrive twice.
func (r *Runtime) chat(ctx context.Context, call string, arguments json.RawMessage) (*mcp.CallToolResult, any, error) {
	if len(arguments) == 0 {
		arguments = json.RawMessage("{}")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.cfg.ChatURL+call, bytes.NewReader(arguments))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+chatKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := chatClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return answer(string(body))
	}
	var refusal struct{ Error, Message string }
	if json.Unmarshal(body, &refusal) != nil || refusal.Error == "" {
		// Not the chat port's own answer: the sidecar's, for one.
		return nil, nil, fmt.Errorf("chat: %s", cmp.Or(string(bytes.TrimSpace(body)), resp.Status))
	}
	return nil, nil, fmt.Errorf("%s: %s", refusal.Error, refusal.Message)
}
