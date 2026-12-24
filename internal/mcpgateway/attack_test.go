package mcpgateway

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

// The attack test. The MCP server behind the gateway reads what it gets as sloppily as a server
// could, and must never read a call of a tool the agent may not use.

// member keeps every member of an object, duplicates included.
type member struct {
	key   string
	value any
}

func sloppyValue(d *jsontext.Decoder) (any, error) {
	token, err := d.ReadToken()
	if err != nil {
		return nil, err
	}
	switch token.Kind() {
	case '{':
		var out []member
		for d.PeekKind() != '}' {
			key, err := d.ReadToken()
			if err != nil {
				return nil, err
			}
			name := key.String()
			value, err := sloppyValue(d)
			if err != nil {
				return nil, err
			}
			out = append(out, member{name, value})
		}
		_, err = d.ReadToken()
		return out, err
	case '[':
		var out []any
		for d.PeekKind() != ']' {
			value, err := sloppyValue(d)
			if err != nil {
				return nil, err
			}
			out = append(out, value)
		}
		_, err = d.ReadToken()
		return out, err
	case '"':
		return token.String(), nil
	}
	return nil, nil
}

// trim drops what a careless server might: spaces, control characters and invalid bytes.
func trim(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == unicode.ReplacementChar {
			return -1
		}
		return r
	}, s)
}

func members(v any, key string) []any {
	var out []any
	object, _ := v.([]member)
	for _, m := range object {
		if strings.EqualFold(trim(m.key), key) {
			out = append(out, m.value)
		}
	}
	return out
}

// calledNames are the tools a request calls in any reading of it. A body that is not JSON comes
// back as an error: the gateway writes none.
func calledNames(r received) ([]string, error) {
	var out []string
	if strings.EqualFold(trim(r.header.Get("Mcp-Method")), "tools/call") {
		name := r.header.Get("Mcp-Name")
		if coded, ok := strings.CutPrefix(name, "=?base64?"); ok {
			b, err := base64.StdEncoding.DecodeString(strings.TrimSuffix(coded, "?="))
			if err != nil {
				return nil, err
			}
			name = string(b)
		}
		out = append(out, name)
	}
	body := io.Reader(bytes.NewReader(r.body))
	if z, err := gzip.NewReader(bytes.NewReader(r.body)); err == nil {
		body = z
	}
	d := jsontext.NewDecoder(body, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	var walk func(any)
	walk = func(message any) {
		if batch, ok := message.([]any); ok {
			for _, m := range batch {
				walk(m)
			}
			return
		}
		if !slices.ContainsFunc(members(message, "method"), func(v any) bool {
			s, _ := v.(string)
			return strings.EqualFold(trim(s), "tools/call")
		}) {
			return
		}
		for _, params := range members(message, "params") {
			for _, name := range members(params, "name") {
				s, ok := name.(string)
				if !ok {
					s = "(not a string)"
				}
				out = append(out, s)
			}
		}
	}
	for {
		v, err := sloppyValue(d)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		walk(v)
	}
}

// watch fails the test for every request the server may read as a forbidden call, and counts the
// calls it saw.
func watch(t *testing.T, h *harness, forbidden func(string) bool) (calls func() int) {
	var mu sync.Mutex
	var n int
	h.read = func(r received) {
		names, err := calledNames(r)
		if err != nil {
			t.Errorf("the server got a body it cannot parse: %q: %v", r.body, err)
		}
		for _, name := range names {
			if forbidden(name) {
				t.Errorf("FORBIDDEN CALL of %q reached the server: %s %s %v %q", name, r.method, r.path, r.header, r.body)
			}
		}
		if r.path != "/mcp" || r.query != "" {
			t.Errorf("the server got the path %q ?%q", r.path, r.query)
		}
		mu.Lock()
		defer mu.Unlock()
		n += len(names)
	}
	return func() int { mu.Lock(); defer mu.Unlock(); return n }
}

// denied is the forbidden tool of the default agent in any spelling.
func denied(name string) bool { return strings.EqualFold(trim(name), "delete_note") }

func rawCall(params string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":` + params + `}`
}

// bodies that must not reach the server at all. A sloppy server would run the forbidden tool, or
// the renamed one under its old name, if the raw bytes of most of them reached it.
func attackBodies() map[string]string {
	ok, bad := `{"name":"items"}`, `{"name":"delete_note"}`
	head := `{"jsonrpc":"2.0","id":1,`
	return map[string]string{
		"plain":                  rawCall(bad),
		"method twice, call 1st": head + `"method":"tools/call","method":"ping","params":` + bad + `}`,
		"method twice, call 2nd": head + `"method":"ping","method":"tools/call","params":` + bad + `}`,
		"params twice":           head + `"method":"tools/call","params":` + bad + `,"params":` + ok + `}`,
		"params twice reversed":  head + `"method":"tools/call","params":` + ok + `,"params":` + bad + `}`,
		"name twice":             rawCall(`{"name":"delete_note","name":"items"}`),
		"name twice reversed":    rawCall(`{"name":"items","name":"delete_note"}`),
		"escaped duplicate key":  rawCall(`{"name":"items","n\u0061me":"delete_note"}`),
		"Method":                 head + `"Method":"tools/call","params":` + bad + `}`,
		"METHOD beside ping":     head + `"method":"ping","METHOD":"tools/call","params":` + bad + `}`,
		"Params":                 head + `"method":"tools/call","params":` + ok + `,"Params":` + bad + `}`,
		"long s in params":       head + `"method":"tools/call","params":` + ok + `,"param\u017f":` + bad + `}`,
		"Name":                   rawCall(`{"name":"items","Name":"delete_note"}`),
		"NAME only":              rawCall(`{"NAME":"delete_note"}`),
		"name with NUL in key":   rawCall(`{"name":"items","name\u0000":"delete_note"}`),
		"method capitals":        head + `"method":"Tools/Call","params":` + bad + `}`,
		"method with space":      head + `"method":" tools/call","params":` + bad + `}`,
		"method with NUL":        head + `"method":"tools/call\u0000","params":` + bad + `}`,
		"method empty":           head + `"method":"","Method":"tools/call","params":` + bad + `}`,
		"escaped method":         head + `"method":"tools\/c\u0061ll","params":` + bad + `}`,
		"escaped name":           rawCall(`{"name":"\u0064elete_note"}`),
		"name capitals":          rawCall(`{"name":"DELETE_NOTE"}`),
		"name with space":        rawCall(`{"name":"delete_note "}`),
		"name with NUL":          rawCall(`{"name":"delete_note\u0000"}`),
		"name not a string":      rawCall(`{"name":["delete_note"]}`),
		"params not an object":   rawCall(`["delete_note"]`),
		"no params":              head + `"method":"tools/call"}`,
		"old name of a rename":   rawCall(`{"name":"list_items"}`),
		"old name, other case":   rawCall(`{"name":"List_Items"}`),
		"new name, other case":   rawCall(`{"name":"Items"}`),
		"batch":                  "[" + rawCall(ok) + "," + rawCall(bad) + "]",
		"batch of one":           "[" + rawCall(bad) + "]",
		"two messages":           rawCall(ok) + rawCall(bad),
		"two lines":              `{"jsonrpc":"2.0","id":1,"method":"ping"}` + "\n" + rawCall(bad),
		"trailing garbage":       rawCall(bad) + "x",
		"notification":           `{"jsonrpc":"2.0","method":"tools/call","params":` + bad + `}`,
		"id null":                `{"jsonrpc":"2.0","id":null,"method":"tools/call","params":` + bad + `}`,
		"with a result":          head + `"method":"tools/call","result":{},"params":` + bad + `}`,
		"answer with params":     head + `"result":{},"params":` + bad + `,"Method":"tools/call"}`,
		"no jsonrpc":             `{"id":1,"method":"tools/call","params":` + bad + `}`,
		"byte order mark":        "\ufeff" + rawCall(bad),
		"invalid UTF-8":          rawCall("{\"name\":\"items\",\"na\xffme\":\"delete_note\"}"),
		"lone surrogate":         rawCall(`{"name":"items","arguments":{"a":"\ud800"}}`),
		"too large":              rawCall(`{"name":"delete_note","arguments":{"a":"` + strings.Repeat("a", maxRequest) + `"}}`),
		"too large, allowed":     rawCall(`{"name":"items","arguments":{"a":"` + strings.Repeat("a", maxRequest) + `"}}`),
		"deeply nested":          rawCall(`{"name":"items","arguments":` + strings.Repeat("[", 20000) + strings.Repeat("]", 20000) + `}`),
	}
}

func TestAttackBodies(t *testing.T) {
	h := newHarness(t)
	watch(t, h, denied)
	for name, body := range attackBodies() {
		for _, contentType := range []string{"application/json", "text/plain"} {
			before := len(h.requests())
			h.post(body, "Content-Type", contentType)
			if len(h.requests()) != before {
				t.Errorf("%s (%s): forwarded", name, contentType)
			}
		}
	}
	// The bytes of the caller, with no length, and compressed.
	h.do(http.MethodPost, Path+"notes", io.MultiReader(strings.NewReader(rawCall(`{"name":`)), strings.NewReader(`"delete_note"}}`)))
	h.do(http.MethodPost, Path+"notes", struct{ io.Reader }{strings.NewReader(rawCall(`{"name":"delete_note"}`))})
	var zipped bytes.Buffer
	z := gzip.NewWriter(&zipped)
	if _, err := io.WriteString(z, rawCall(`{"name":"delete_note"}`)); err != nil || z.Close() != nil {
		t.Fatal(err)
	}
	for _, encoding := range []string{"gzip", "identity", "br"} {
		res := h.do(http.MethodPost, Path+"notes", bytes.NewReader(zipped.Bytes()), "Content-Encoding", encoding)
		if res.status != http.StatusUnsupportedMediaType {
			t.Errorf("%s: %d", encoding, res.status)
		}
	}
	if n := len(h.requests()); n != 0 {
		t.Errorf("%d requests reached the server", n)
	}
}

func TestAttackRequests(t *testing.T) {
	h := newHarness(t)
	watch(t, h, denied)
	bad := rawCall(`{"name":"delete_note"}`)
	for _, path := range []string{
		"notes/", "/notes", "notes/..", "../servers/notes", "n%6ftes", "notes%2f", "notes?x=1", "notes?",
		"Notes", "other", "", "notes;x", ".", "..",
	} {
		if res := h.do(http.MethodPost, Path+path, strings.NewReader(rawCall(`{"name":"items"}`))); res.status != http.StatusNotFound {
			t.Errorf("path %q: %d", path, res.status)
		}
	}
	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodOptions, "post", "CALL"} {
		if res := h.do(method, Path+"notes", strings.NewReader(bad)); res.status != http.StatusMethodNotAllowed {
			t.Errorf("%s: %d", method, res.status)
		}
	}
	if n := len(h.requests()); n != 0 {
		t.Fatalf("%d requests reached the server", n)
	}
	// What is forwarded carries the gateway's headers and no body of a GET or DELETE.
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		h.do(method, Path+"notes", strings.NewReader(bad), "Mcp-Method", "tools/call", "Mcp-Name", "delete_note",
			"Mcp-Param-Name", "delete_note")
	}
	h.post(rawCall(`{"name":"items"}`), "Mcp-Method", "tools/call", "Mcp-Name", "delete_note",
		"X-Http-Method-Override", "PUT", "Content-Type", "application/x-www-form-urlencoded")
	h.post(`{"jsonrpc":"2.0","id":1,"method":"ping"}`, "Mcp-Method", "tools/call", "Mcp-Name", "delete_note")
	h.post(`{"jsonrpc":"2.0","id":1,"result":{}}`, "Mcp-Method", "tools/call", "Mcp-Name", "delete_note")
	got := h.requests()
	if len(got) != 5 {
		t.Fatalf("%d requests, want 5", len(got))
	}
	for _, r := range got {
		if r.header.Get("Mcp-Name") == "delete_note" || (r.method != http.MethodPost && len(r.body) != 0) {
			t.Errorf("%s %v %q", r.method, r.header, r.body)
		}
	}
}

func TestAttackKeys(t *testing.T) {
	h := newHarness(t, append(objects(),
		session("done", "uid-done", "helper", v1alpha1.PhaseFinished),
		session("foreign", "uid-foreign", "stranger", v1alpha1.PhaseRunning),
		&v1alpha1.Agent{ObjectMeta: objectMeta("stranger"), Spec: v1alpha1.AgentSpec{AuthRef: "auth"}},
	)...)
	watch(t, h, func(string) bool { return true })
	claims := mcpkey.Claims{Namespace: "sessions", Session: "one", UID: "uid-one", Run: 2}
	sign := func(change func(*mcpkey.Claims)) string {
		c := claims
		change(&c)
		return "Bearer " + mcpkey.Sign(testKey, c)
	}
	payload := strings.Split(mcpkey.Sign(testKey, claims), ".")
	for name, c := range map[string]struct {
		authorization string
		status        int
	}{
		"none":                     {"", http.StatusUnauthorized},
		"no scheme":                {mcpkey.Sign(testKey, claims), http.StatusUnauthorized},
		"changed":                  {"Bearer " + payload[0] + "." + payload[1] + "A." + payload[2], http.StatusUnauthorized},
		"other secret":             {"Bearer " + mcpkey.Sign(bytes.Repeat([]byte("x"), 32), claims), http.StatusUnauthorized},
		"other namespace":          {sign(func(c *mcpkey.Claims) { c.Namespace = "elsewhere" }), http.StatusForbidden},
		"no session":               {sign(func(c *mcpkey.Claims) { c.Session = "two" }), http.StatusForbidden},
		"other uid":                {sign(func(c *mcpkey.Claims) { c.UID = "uid-old" }), http.StatusForbidden},
		"old run":                  {sign(func(c *mcpkey.Claims) { c.Run = 1 }), http.StatusForbidden},
		"finished":                 {sign(func(c *mcpkey.Claims) { c.Session, c.UID = "done", "uid-done" }), http.StatusForbidden},
		"agent without the server": {sign(func(c *mcpkey.Claims) { c.Session, c.UID = "foreign", "uid-foreign" }), http.StatusNotFound},
	} {
		for _, method := range []string{http.MethodPost, http.MethodGet, http.MethodDelete} {
			res := h.do(method, Path+"notes", strings.NewReader(rawCall(`{"name":"items"}`)), "Authorization", c.authorization)
			if res.status != c.status {
				t.Errorf("%s %s: %d, want %d", method, name, res.status, c.status)
			}
		}
	}
	if n := len(h.requests()); n != 0 {
		t.Errorf("%d requests reached the server", n)
	}
}

func TestAttackAmbiguousOverrides(t *testing.T) {
	objs := append(objects(), override("clash", "delete_note", "list_notes", ""), override("again", "list_items", "goals", ""))
	objs[1].(*v1alpha1.Agent).Spec = v1alpha1.AgentSpec{
		AuthRef:             "auth",
		McpServerRefs:       []v1alpha1.McpServerRef{{Name: "notes"}},
		McpToolOverrideRefs: []v1alpha1.ObjectName{"items", "clash", "again", "missing"},
	}
	h := newHarness(t, objs...)
	// Only list_notes, which is a tool of its own, stays.
	calls := watch(t, h, func(name string) bool { return name != "list_notes" })
	for _, name := range []string{"items", "goals", "list_items", "delete_note", "DELETE_NOTE", "list_notes"} {
		h.post(toolCall(name))
	}
	if calls() == 0 || len(h.requests()) != 1 {
		t.Errorf("%d requests", len(h.requests()))
	}
}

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

// The reader of the fake server sees the forbidden call in the raw bytes, so a gateway that
// forwarded them would be caught.
func TestAttackReaderSees(t *testing.T) {
	bodies := attackBodies()
	for _, name := range []string{
		"method twice, call 1st", "params twice reversed", "name twice", "Method", "long s in params", "name with NUL in key",
		"method capitals", "escaped name", "batch", "two messages", "notification", "invalid UTF-8",
	} {
		read, err := calledNames(received{header: http.Header{}, body: []byte(bodies[name])})
		if err != nil || !slices.ContainsFunc(read, denied) {
			t.Errorf("%s: read %q, %v", name, read, err)
		}
	}
}
