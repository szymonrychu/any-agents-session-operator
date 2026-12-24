//go:build nightly

package mcpgateway

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

var (
	toolNames = []string{
		"delete_note", "Delete_Note", "DELETE_NOTE", "delete_note ", `delete_note\u0000`, `\u0064elete_note`,
		"list_items", "List_items", "items", "list_notes", "other", "",
	}
	methods = []string{"tools/call", "tools/call", "Tools/Call", "tools/list", "ping", `tools\/call`, "tools/call ", "", "prompts/get"}
	keys    = []string{
		"method", "Method", "METHOD", `m\u0065thod`, "params", "Params", `param\u017f`, "name", "Name", "NAME",
		`name\u0000`, "id", "jsonrpc", "result", "error", "arguments", "_meta", "task",
	}
	junk = []string{`{`, `}`, `[`, `]`, `,`, `:`, `"`, `\`, ` `, "\n", "\x00", "\xff", "\ufeff", `\u0000`, `null`, `[]`, `{}`}
)

func TestAttackMutations(t *testing.T) {
	const rounds = 20000
	seeds := []string{
		rawCall(`{"name":"items","arguments":{"name":"delete_note","n":12345678901234567890}}`),
		rawCall(`{"name":"list_notes"}`),
		rawCall(`{"name":"delete_note"}`),
		`{"jsonrpc":"2.0","id":"a","method":"ping"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
	}
	var attacks []string
	for _, body := range attackBodies() {
		if len(body) < 1024 {
			attacks = append(attacks, body)
		}
	}
	slices.Sort(attacks)
	worlds := []struct {
		name      string
		allowed   *[]v1alpha1.ToolName
		forbidden func(string) bool
	}{
		{"deny list", nil, denied},
		{"allow list", names("list_items", "list_notes"), func(n string) bool { return n != "list_items" && n != "list_notes" }},
	}
	for seed, world := range worlds {
		t.Run(world.name, func(t *testing.T) {
			h := newHarness(t)
			h.update("helper", &v1alpha1.Agent{}, func(o client.Object) {
				o.(*v1alpha1.Agent).Spec.McpServerRefs[0].AllowedTools = world.allowed
			}, false)
			calls := watch(t, h, world.forbidden)
			r := rand.New(rand.NewPCG(1, uint64(seed)))
			for i := range rounds {
				// Mostly from messages that pass, so the changes are tried on what gets through.
				from := seeds
				if r.IntN(4) == 0 {
					from = attacks
				}
				body := mutate(r, from[r.IntN(len(from))])
				h.post(body)
				if t.Failed() {
					t.Fatalf("round %d, sent %q", i, body)
				}
			}
			t.Logf("%d mutated messages, %d reached the server, %d tool names read", rounds, len(h.requests()), calls())
			// The run is worth nothing if the mutations are all refused.
			if calls() < rounds/100 {
				t.Errorf("only %d calls went through", calls())
			}
		})
	}
}

// mutate changes a message in one to four places. Most changes keep it JSON.
func mutate(r *rand.Rand, body string) string {
	pick := func(from []string) string { return from[r.IntN(len(from))] }
	value := func() string {
		switch r.IntN(4) {
		case 0:
			return `"` + pick(toolNames) + `"`
		case 1:
			return `"` + pick(methods) + `"`
		case 2:
			return `{"name":"` + pick(toolNames) + `"}`
		}
		return pick([]string{"1", "null", "[]", "{}", `"2.0"`, "true"})
	}
	// at returns a position of one of the characters.
	at := func(chars string) int {
		var all []int
		for i := range len(body) {
			if strings.IndexByte(chars, body[i]) >= 0 {
				all = append(all, i)
			}
		}
		if all == nil {
			return 0
		}
		return all[r.IntN(len(all))]
	}
	for range 1 + r.IntN(4) {
		if body == "" {
			body = "{}"
		}
		i, j := r.IntN(len(body)), r.IntN(len(body))
		i, j = min(i, j), max(i, j)
		switch r.IntN(12) {
		case 0, 1: // one more member, first or last
			if r.IntN(2) == 0 {
				k := at("{") + 1
				body = body[:k] + `"` + pick(keys) + `":` + value() + `,` + body[k:]
			} else {
				k := at("}")
				body = body[:k] + `,"` + pick(keys) + `":` + value() + body[k:]
			}
		case 2: // another tool name
			for _, old := range []string{"items", "delete_note", "list_notes"} {
				if strings.Contains(body, `:"`+old+`"`) {
					body = strings.Replace(body, `:"`+old+`"`, `:"`+pick(toolNames)+`"`, 1)
					break
				}
			}
		case 3: // another key
			body = strings.Replace(body, `"`+pick(keys)+`"`, `"`+pick(keys)+`"`, 1)
		case 4: // another method
			body = strings.Replace(body, `"tools/call"`, `"`+pick(methods)+`"`, 1)
		case 5: // the case of one letter
			k := at("abcdefghijklmnopqrstuvwxyz")
			body = body[:k] + strings.ToUpper(body[k:k+1]) + body[k+1:]
		case 6: // one letter escaped
			k := at("abcdefghijklmnopqrstuvwxyz_/")
			body = body[:k] + `\u00` + hex2(body[k]) + body[k+1:]
		case 7:
			body = body[:i] + pick(junk) + body[i:]
		case 8:
			body = body[:i] + body[j:]
		case 9:
			body = body[:j] + body[i:]
		case 10:
			body = "[" + body + "," + rawCall(`{"name":"`+pick(toolNames)+`"}`) + "]"
		case 11:
			body += rawCall(`{"name":"` + pick(toolNames) + `"}`)
		}
		if len(body) > 4096 {
			body = body[:4096]
		}
	}
	return body
}

func hex2(b byte) string { return string([]byte{"0123456789abcdef"[b>>4], "0123456789abcdef"[b&15]}) }
