package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/archive"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpauth"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

const (
	adminToken = "admin-token-for-the-tests-only-0000"
	mcpToken   = "mcp-token-for-the-tests-only-000000"
)

var (
	waitingID = uuid.MustParse("00000000-0000-0000-0000-000000000001")
	secondID  = uuid.MustParse("00000000-0000-0000-0000-000000000002")
	runningID = uuid.MustParse("00000000-0000-0000-0000-000000000003")
	triggerID = uuid.MustParse("00000000-0000-0000-0000-000000000004")
	chatID    = uuid.MustParse("00000000-0000-0000-0000-000000000005")
	started   = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

// fakeQueue has what the tools need; the other methods panic.
type fakeQueue struct {
	queue.Queue
	items    []queue.Item // queued first, in order
	messages []queue.Message
	runs     []queue.Run // newest first
	triggers []queue.TriggerEntry
	chat     []queue.ChatMessage // newest first
	living   []queue.Living
	sent     []queue.ChatSend
	fail     error // of Enqueue
	usage    metrics.Usage
	days     []queue.TokenDay
	context  string // of every run, as JSON
}

func (q *fakeQueue) Living(context.Context, string) ([]queue.Living, error) { return q.living, nil }

func (q *fakeQueue) SendChat(_ context.Context, s queue.ChatSend) ([]queue.SessionRef, error) {
	q.sent = append(q.sent, s)
	if s.Stored != nil {
		*s.Stored = queue.Stored{Outcome: queue.OutcomeStarted, Item: queue.Item{State: queue.StateQueued}}
	}
	return []queue.SessionRef{{Namespace: s.Message.Namespace, Name: "session-new"}}, nil
}

// Session knows team/s only.
func (q *fakeQueue) Session(_ context.Context, ref queue.SessionRef) (queue.Session, error) {
	if ref.Name != "s" {
		return queue.Session{}, queue.ErrNotFound
	}
	return queue.Session{Ref: ref, Pool: "p"}, nil
}

func (q *fakeQueue) AddMessage(_ context.Context, to queue.SessionRef, id, text string, lane queue.Lane, _ queue.Trigger,
	_ queue.Log,
) (queue.Stored, error) {
	m := queue.Message{ID: uuid.New(), DedupID: id, Lane: lane, State: queue.MessagePending}
	q.messages = append(q.messages, m)
	return queue.Stored{Message: m, Session: to}, nil
}

func (q *fakeQueue) RunContext(context.Context, string, int32) (*metrics.Context, error) {
	if q.context == "" {
		return nil, nil
	}
	out := &metrics.Context{}
	return out, json.Unmarshal([]byte(q.context), out)
}

func (q *fakeQueue) Usage(context.Context) (metrics.Usage, error) { return q.usage, nil }

func (q *fakeQueue) TokenDays(context.Context, queue.TokenFilter) ([]queue.TokenDay, error) {
	return q.days, nil
}

func (q *fakeQueue) ListChat(_ context.Context, f queue.ChatFilter) ([]queue.ChatMessage, bool, error) {
	all := q.chat
	if f.After.ID != uuid.Nil {
		all = all[slices.IndexFunc(all, func(m queue.ChatMessage) bool { return m.ID == f.After.ID })+1:]
	}
	n := len(all)
	if f.Limit > 0 {
		n = min(n, f.Limit)
	}
	return all[:n], n < len(all), nil
}

func (q *fakeQueue) GetChat(_ context.Context, _, _ string, id uuid.UUID) (queue.ChatMessage, error) {
	n := slices.IndexFunc(q.chat, func(m queue.ChatMessage) bool { return m.ID == id })
	if n < 0 {
		return queue.ChatMessage{}, queue.ErrNotFound
	}
	return q.chat[n], nil
}

func (q *fakeQueue) End(context.Context, queue.SessionRef, string, string) error { return nil }
func (q *fakeQueue) ListTriggers(context.Context, queue.TriggerFilter) ([]queue.TriggerEntry, error) {
	return q.triggers, nil
}

func (q *fakeQueue) GetTrigger(_ context.Context, id uuid.UUID) (queue.TriggerEntry, error) {
	for _, e := range q.triggers {
		if e.ID == id {
			return e, nil
		}
	}
	return queue.TriggerEntry{}, queue.ErrNotFound
}
func (q *fakeQueue) List(context.Context, queue.PoolRef) ([]queue.Item, error) {
	return slices.Clone(q.items), nil
}

func (q *fakeQueue) index(id uuid.UUID) int {
	return slices.IndexFunc(q.items, func(i queue.Item) bool { return i.ID == id })
}

func (q *fakeQueue) Get(_ context.Context, id uuid.UUID) (queue.Item, error) {
	n := q.index(id)
	if n < 0 {
		return queue.Item{}, queue.ErrNotFound
	}
	return q.items[n], nil
}

func (q *fakeQueue) MoveFirst(_ context.Context, id uuid.UUID) error {
	n := q.index(id)
	item := q.items[n]
	q.items = slices.Insert(slices.Delete(q.items, n, n+1), 0, item)
	for i := range q.items {
		if q.items[i].State == queue.StateQueued {
			q.items[i].Position = i + 1
		}
	}
	return nil
}

func (q *fakeQueue) Remove(_ context.Context, id uuid.UUID) error {
	n := q.index(id)
	q.items = slices.Delete(q.items, n, n+1)
	return nil
}

func (q *fakeQueue) Store(_ context.Context, e queue.Event) (queue.Stored, error) {
	if q.fail != nil {
		return queue.Stored{}, q.fail
	}
	item := queue.Item{ID: uuid.New(), Pool: e.Pool, Prompt: e.Prompt, State: queue.StateQueued, DedupID: e.DedupID}
	q.items = append(q.items, item)
	return queue.Stored{Outcome: queue.OutcomeStarted, Item: item}, nil
}

func (q *fakeQueue) Messages(context.Context, queue.SessionRef) ([]queue.Message, error) {
	return q.messages, nil
}

func (q *fakeQueue) ListRuns(_ context.Context, f queue.RunFilter) ([]queue.Run, error) {
	var out []queue.Run
	for _, r := range q.runs {
		if f.After.UID == "" || r.EndedAt.Before(f.After.EndedAt) {
			out = append(out, r)
		}
	}
	return out[:min(len(out), f.Limit)], nil
}

func (q *fakeQueue) GetRun(_ context.Context, uid string, run int32) (queue.Run, error) {
	for _, r := range q.runs {
		if r.UID == uid && r.Run == run {
			return r, nil
		}
	}
	return queue.Run{}, queue.ErrNotFound
}

func (q *fakeQueue) EraseRun(_ context.Context, uid string, run int32) error {
	q.runs = slices.DeleteFunc(q.runs, func(r queue.Run) bool { return r.UID == uid && r.Run == run })
	return nil
}

type fakeArchive struct {
	archive.Archive
	events []archive.Event
	// hold, when set, keeps every read until it gets a value or is closed.
	hold    chan struct{}
	holding chan struct{}
}

func (a *fakeArchive) RunEvents(ctx context.Context, _ archive.SessionKey, run int, after int64) iter.Seq2[archive.Event, error] {
	return func(yield func(archive.Event, error) bool) {
		if a.hold != nil {
			a.holding <- struct{}{}
			select {
			case <-a.hold:
			case <-ctx.Done():
			}
		}
		for _, e := range a.events {
			if e.Run == run && e.Seq > after && !yield(e, nil) {
				return
			}
		}
	}
}

func (a *fakeArchive) DeleteRun(context.Context, archive.SessionKey, int) error { return nil }

type fakeWrapper struct {
	api.Wrapper
	interrupted int
}

func (w *fakeWrapper) Interrupt(context.Context, wrapperclient.Target) error {
	w.interrupted++
	return nil
}

type env struct {
	t         *testing.T
	queue     *fakeQueue
	archive   *fakeArchive
	wrapper   *fakeWrapper
	kube      client.Client
	http, mcp string
	server    *server
	mcpClient *mcp.ClientSession
}

func object(namespace, name string) *v1alpha1.Session {
	return &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID("uid-" + name)},
		Spec:       v1alpha1.SessionSpec{AgentRef: "agent", PoolRef: "p"},
		Status:     v1alpha1.SessionStatus{Phase: v1alpha1.PhaseRunning, PodIP: "10.0.0.1", Run: 1},
	}
}

type bearer struct{}

func (bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+mcpToken)
	return http.DefaultTransport.RoundTrip(r)
}

// newEnv serves the Session team/s, two waiting items and a running one, two messages, a run of
// a Session that is gone and the objects given.
func newEnv(t *testing.T, funcs interceptor.Funcs, objects ...client.Object) *env {
	t.Helper()
	scheme := runtime.NewScheme()
	check(t, errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)))
	objects = append(objects, object("team", "s"), &v1alpha1.SessionPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "p"},
		Spec:       v1alpha1.SessionPoolSpec{MaxSessions: 2},
	}, &v1alpha1.AgentsChat{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "room"}},
		&v1alpha1.AgentAuth{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "login"},
			Spec: v1alpha1.AgentAuthSpec{MonitorUsage: true,
				APIKey: &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: "claude", Key: "key"}}},
		})
	e := &env{t: t, archive: &fakeArchive{}, wrapper: &fakeWrapper{}, queue: &fakeQueue{}}
	e.kube = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithInterceptorFuncs(funcs).Build()
	pool := queue.PoolRef{Namespace: "team", Name: "p"}
	for n, id := range []uuid.UUID{waitingID, secondID, runningID} {
		item := queue.Item{ID: id, Pool: pool, Prompt: "work", State: queue.StateQueued, Position: n + 1, CreatedAt: started}
		if id == runningID {
			item.State, item.Position, item.Session.Name = queue.StateClaimed, 0, "s"
		}
		e.queue.items = append(e.queue.items, item)
	}
	for _, id := range []string{"first", "second"} {
		e.queue.messages = append(e.queue.messages, queue.Message{ID: uuid.New(), DedupID: id, Lane: queue.LaneRegular, State: queue.MessagePending})
	}
	e.queue.triggers = []queue.TriggerEntry{{
		ID: triggerID, Namespace: "team", Pool: "p", Outcome: queue.OutcomeStarted,
		Trigger: queue.Trigger{Kind: "webhook", Name: "gh", ID: triggerID.String(), At: started}, EraseAt: started,
		Headers: map[string]string{"x-event": "issues"}, Body: []byte(`{"action":"<opened>"}`),
	}}
	side := queue.ChatSide{Session: "s", SessionUID: "uid-s", Run: 1, Pool: "p"}
	e.queue.chat = []queue.ChatMessage{{ID: chatID, At: started, From: side, To: []queue.ChatSide{side}, Text: "<hi>"}}
	e.queue.runs = []queue.Run{{UID: "uid-gone", Namespace: "team", Session: "gone", Run: 1, Agent: "agent", EndedAt: started}}
	e.archive.events = []archive.Event{
		{Run: 1, Seq: 1, Data: json.RawMessage(`{"type":"user.message","text":"<hi>"}`)},
		{Run: 1, Seq: 2, Data: json.RawMessage(`{"type":"agent.message","text":"hello"}`)},
	}
	e.queue.usage.Cost = map[string]float64{"team/login": 1.5}
	e.queue.days = []queue.TokenDay{{Day: started, Agent: "team/agent", Model: "m", Input: 1, Output: 2}}
	dir := t.TempDir()
	check(t, os.WriteFile(filepath.Join(dir, "admin"), []byte(adminToken), 0o600))
	check(t, os.WriteFile(filepath.Join(dir, "mcp"), []byte(mcpToken), 0o600))
	a := &api.Server{
		Client: e.kube, Reader: e.kube, Queue: e.queue, Archive: e.archive, Wrapper: e.wrapper,
		AdminTokenFile: filepath.Join(dir, "admin"), Namespaces: []string{"team"},
	}
	plain := httptest.NewServer(a.Handler())
	t.Cleanup(plain.Close)
	auth, err := mcpauth.New(t.Context(), mcpauth.Config{TokenFile: filepath.Join(dir, "mcp")})
	check(t, err)
	e.server = newServer(a, Commands{})
	served := httptest.NewServer(auth.Handler(e.server.handler()))
	t.Cleanup(served.Close)
	e.http, e.mcp = plain.URL, served.URL+"/mcp"
	e.mcpClient, err = mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: e.mcp, HTTPClient: &http.Client{Transport: bearer{}}, DisableStandaloneSSE: true}, nil)
	check(t, err)
	t.Cleanup(func() { _ = e.mcpClient.Close() })
	return e
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// call returns the text blocks of the answer of a tool and whether it is an error.
func (e *env) call(tool string, args any) ([]string, bool) {
	e.t.Helper()
	res, err := e.mcpClient.CallTool(e.t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	check(e.t, err)
	var out []string
	total := 0
	for _, c := range res.Content {
		text := c.(*mcp.TextContent).Text
		out, total = append(out, text), total+len(text)
	}
	if total > maxAnswer {
		e.t.Fatalf("%s: an answer of %d bytes", tool, total)
	}
	if res.StructuredContent != nil {
		e.t.Fatalf("%s: structured content", tool)
	}
	return out, res.IsError
}

// object is the one JSON block of a successful call.
func (e *env) object(tool string, args any) map[string]any {
	e.t.Helper()
	blocks, failed := e.call(tool, args)
	if failed || len(blocks) != 1 {
		e.t.Fatalf("%s %v: %v", tool, args, blocks)
	}
	return decoded(e.t, blocks[0])
}

func (e *env) fails(tool string, args any, want string) []string {
	e.t.Helper()
	blocks, failed := e.call(tool, args)
	if !failed || len(blocks) != 1 || decoded(e.t, blocks[0])["error"] != want {
		e.t.Errorf("%s %v: %v, want %s", tool, args, blocks, want)
	}
	return blocks
}

func decoded(t *testing.T, text string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("not a JSON object: %v: %s", err, text)
	}
	return out
}

// plain calls the HTTP API as the admin.
func (e *env) plain(method, path, body string) string {
	e.t.Helper()
	req, err := http.NewRequestWithContext(e.t.Context(), method, e.http+path, strings.NewReader(body))
	check(e.t, err)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	res, err := http.DefaultClient.Do(req)
	check(e.t, err)
	defer func() { _ = res.Body.Close() }()
	out, err := io.ReadAll(res.Body)
	check(e.t, err)
	if res.StatusCode >= 300 {
		e.t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, out)
	}
	return strings.TrimSuffix(string(out), "\n")
}

func (e *env) session() (*v1alpha1.Session, error) {
	s := &v1alpha1.Session{}
	return s, e.kube.Get(e.t.Context(), types.NamespacedName{Namespace: "team", Name: "s"}, s)
}

func TestEveryToolHasItsAPICall(t *testing.T) {
	session := map[string]any{"namespace": "team", "name": "s"}
	run := map[string]any{"uid": "uid-gone", "run": 1}
	cases := []struct {
		tool, method, path, body string
		args                     map[string]any
		effect                   func(*env) bool // of a tool that changes
	}{
		{"session_list", "GET", "/v1/sessions", "", map[string]any{}, nil},
		{"session_get", "GET", "/v1/sessions/team/s", "", session, nil},
		{"message_list", "GET", "/v1/sessions/team/s/messages", "", session, nil},
		{"history_list", "GET", "/v1/history", "", map[string]any{}, nil},
		{"history_get", "GET", "/v1/history/uid-gone/1", "", run, nil},
		{"event_get", "GET", "/v1/history/uid-gone/1/1", "", map[string]any{"uid": "uid-gone", "run": 1, "seq": 1}, nil},
		{"queue_list", "GET", "/v1/pools/team/p/queue", "", map[string]any{"namespace": "team", "pool": "p"}, nil},
		{"queue_get", "GET", "/v1/queue/" + waitingID.String(), "", map[string]any{"item": waitingID}, nil},
		{"trigger_list", "GET", "/v1/triggers", "", map[string]any{}, nil},
		{"trigger_get", "GET", "/v1/triggers/" + triggerID.String(), "", map[string]any{"id": triggerID}, nil},
		{"chat_list", "GET", "/v1/chats", "", map[string]any{}, nil},
		{"chat_message_list", "GET", "/v1/chats/team/room/messages", "", map[string]any{"namespace": "team", "chat": "room"}, nil},
		{"chat_message_get", "GET", "/v1/chats/team/room/messages/" + chatID.String(), "",
			map[string]any{"namespace": "team", "chat": "room", "id": chatID}, nil},
		{"usage_list", "GET", "/v1/usage", "", map[string]any{}, nil},
		{"usage_token_list", "GET", "/v1/usage/tokens", "", map[string]any{}, nil},
		{"pool_list", "GET", "/v1/pools", "", map[string]any{}, nil},
		{"message_send", "POST", "/v1/messages", `{"id":"m1","namespace":"team","session":"s","text":"go"}`,
			map[string]any{"id": "m1", "namespace": "team", "session": "s", "text": "go"},
			func(e *env) bool { return len(e.queue.messages) == 3 && e.queue.messages[2].DedupID == "m1" }},
		{"session_start", "POST", "/v1/messages", `{"id":"m1","namespace":"team","pool":"p","text":"go"}`,
			map[string]any{"namespace": "team", "pool": "p", "text": "go"},
			func(e *env) bool { return len(e.queue.items) == 4 && e.queue.items[3].Prompt == "go" }},
		{"queue_move", "PATCH", "/v1/queue/" + secondID.String(), `{"first":true}`, map[string]any{"item": secondID, "first": true},
			func(e *env) bool { return e.queue.items[0].ID == secondID }},
		{"queue_remove", "DELETE", "/v1/queue/" + waitingID.String(), "", map[string]any{"item": waitingID},
			func(e *env) bool { return e.queue.index(waitingID) < 0 }},
		{"session_interrupt", "POST", "/v1/sessions/team/s/interrupt", "", session,
			func(e *env) bool { return e.wrapper.interrupted == 1 }},
		{"session_stop", "POST", "/v1/sessions/team/s/stop", "", session,
			func(e *env) bool { s, err := e.session(); return err == nil && s.Spec.Stop }},
		{"session_delete", "DELETE", "/v1/sessions/team/s", "", session,
			func(e *env) bool { _, err := e.session(); return apierrors.IsNotFound(err) }},
		{"history_delete", "DELETE", "/v1/history/uid-gone/1", "", run,
			func(e *env) bool { return len(e.queue.runs) == 0 }},
	}

	listed, err := newEnv(t, interceptor.Funcs{}).mcpClient.ListTools(t.Context(), nil)
	check(t, err)
	hints := map[string]bool{}
	for _, tool := range listed.Tools {
		hints[tool.Name] = tool.Annotations != nil && tool.Annotations.ReadOnlyHint
	}
	if len(hints) != len(cases) {
		t.Fatalf("tools: %v", hints)
	}
	var changing []string
	for _, c := range cases {
		hint, known := hints[c.tool]
		reads := c.method == "GET"
		if !known || hint != reads || reads != (strings.HasSuffix(c.tool, "_list") || strings.HasSuffix(c.tool, "_get")) {
			t.Errorf("%s: listed %v, read only %v, %s", c.tool, known, hint, c.method)
		}
		if !reads {
			changing = append(changing, c.tool)
		}
	}
	want := []string{"message_send", "session_start", "queue_move", "queue_remove", "session_interrupt", "session_stop", "session_delete", "history_delete"}
	if !slices.Equal(changing, want) {
		t.Errorf("changing tools: %v", changing)
	}

	for _, c := range cases {
		t.Run(c.tool, func(t *testing.T) {
			e := newEnv(t, interceptor.Funcs{})
			if c.effect != nil {
				other := newEnv(t, interceptor.Funcs{})
				other.plain(c.method, c.path, c.body)
				if !c.effect(other) || c.effect(e) {
					t.Fatal("the check of the effect proves nothing")
				}
				got := e.object(c.tool, c.args)
				if !c.effect(e) {
					t.Fatalf("no effect: %v", got)
				}
				switch c.tool {
				case "message_send":
					if got["state"] != "pending" || got["session"] != "s" {
						t.Errorf("%v", got)
					}
				case "session_start":
					// It waits for a slot, and is named all the same.
					if got["state"] != "queued" || got["id"] == "" || got["session"] != fmt.Sprint("session-", got["item"]) {
						t.Errorf("%v", got)
					}
				case "queue_move":
					if got["item"] != secondID.String() || got["position"] != 1.0 {
						t.Errorf("%v", got)
					}
				case "session_stop", "session_delete":
					if got["status"] != "accepted" {
						t.Errorf("%v", got)
					}
				default:
					if got["status"] != "done" {
						t.Errorf("%v", got)
					}
				}
				return
			}
			want := e.plain(c.method, c.path, c.body)
			blocks, failed := e.call(c.tool, c.args)
			if failed || len(blocks) != 1 {
				t.Fatalf("%v", blocks)
			}
			if c.tool == "event_get" {
				if blocks[0] != want {
					t.Fatalf("got  %s\nwant %s", blocks[0], want)
				}
				return
			}
			expected := decoded(t, want)
			if c.tool == "queue_list" {
				expected["items"] = append(expected["waiting"].([]any), expected["running"].([]any)...)
				delete(expected, "waiting")
				delete(expected, "running")
			}
			if got := decoded(t, blocks[0]); !reflect.DeepEqual(got, expected) {
				t.Fatalf("got  %v\nwant %v", got, expected)
			}
		})
	}
}

func TestWarmSessionsAreListed(t *testing.T) {
	warm := object("team", "w")
	warm.Status.Phase = v1alpha1.PhaseWarm
	e := newEnv(t, interceptor.Funcs{}, warm)
	e.queue.items = append(e.queue.items, queue.Item{
		ID: uuid.New(), Kind: queue.KindWarm, State: queue.StateClaimed, Pool: queue.PoolRef{Namespace: "team", Name: "p"},
		Session: queue.SessionRef{Namespace: "team", Name: "w"},
	})
	if got := e.all("session_list", "sessions", map[string]any{"phase": "Warm"}); len(got) != 1 || got[0]["name"] != "w" {
		t.Errorf("session_list: %v", got)
	}
	got := e.object("queue_list", map[string]any{"namespace": "team", "pool": "p"})
	if counts := got["counts"].(map[string]any); len(got["items"].([]any)) != 3 || counts["warm"] != 1.0 || counts["running"] != 1.0 {
		t.Errorf("queue_list: %v", got)
	}
}

func TestSessionListOmitsSubagents(t *testing.T) {
	e := newEnv(t, interceptor.Funcs{})
	for _, subagents := range []string{`[]`, `[{"id":"a"}]`} {
		e.queue.context = `{"main":{"tokens":7},"subagents":` + subagents + `}`
		for omit, want := range map[bool]bool{false: true, true: false} {
			got := e.all("session_list", "sessions", map[string]any{"omitSubagents": omit})[0]["context"].(map[string]any)
			if _, has := got["subagents"]; has != want || got["main"] == nil {
				t.Errorf("omitSubagents %v of %s: %v", omit, subagents, got)
			}
		}
	}
}

func TestCommandsAreRefused(t *testing.T) {
	for _, c := range []struct {
		name, text string
		enabled    Commands
		code       string // of a refusal
	}{
		{name: "slash", text: "/compact", code: "slash_commands_not_allowed"},
		{name: "at", text: "read @notes.md", code: "at_commands_not_allowed"},
		{name: "excl", text: "!env", code: "excl_commands_not_allowed"},
		{name: "slash on", text: "/compact", enabled: Commands{Slash: true}},
		{name: "at on", text: "read @notes.md", enabled: Commands{At: true}},
		{name: "excl on", text: "!env", enabled: Commands{Excl: true}},
		{name: "slash with the others on", text: "/compact", enabled: Commands{At: true, Excl: true},
			code: "slash_commands_not_allowed"},
		{name: "at with the others on", text: "read @notes.md", enabled: Commands{Slash: true, Excl: true},
			code: "at_commands_not_allowed"},
		{name: "excl with the others on", text: "!env", enabled: Commands{Slash: true, At: true},
			code: "excl_commands_not_allowed"},
		{name: "ordinary", text: "go on"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, interceptor.Funcs{})
			e.server.commands = c.enabled
			for tool, args := range map[string]map[string]any{
				"message_send":  {"id": "m1", "namespace": "team", "session": "s", "text": c.text},
				"session_start": {"namespace": "team", "pool": "p", "text": c.text},
			} {
				stored := len(e.queue.items) + len(e.queue.messages)
				if c.code == "" {
					e.object(tool, args)
					if len(e.queue.items)+len(e.queue.messages) != stored+1 {
						t.Errorf("%s: not stored", tool)
					}
					continue
				}
				got := decoded(t, e.fails(tool, args, c.code)[0])
				if got["field"] != "text" || len(got) != 2 || len(e.queue.items)+len(e.queue.messages) != stored {
					t.Errorf("%s: %v", tool, got)
				}
			}
		})
	}
}

// headers is what the MCP gateway adds for a server with sessionHeaders.
type headers map[string]string

func (h headers) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range h {
		r.Header.Set(k, v)
	}
	return bearer{}.RoundTrip(r)
}

func TestSessionStartWithReplyChat(t *testing.T) {
	sender := object("team", "planner")
	sender.Spec.ChatRefs = []v1alpha1.ChatRef{{Name: "room"}}
	pool := &v1alpha1.SessionPool{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "helpers"},
		Spec:       v1alpha1.SessionPoolSpec{AgentRef: "agent", ChatRefs: []v1alpha1.ChatRef{{Name: "room"}}},
	}
	args := map[string]any{"namespace": "team", "pool": "helpers", "text": "review it", "replyChat": "room"}
	call := func(t *testing.T, e *env, uid string) *mcp.CallToolResult {
		t.Helper()
		h := headers{}
		if uid != "" {
			h = headers{"X-Aaso-Namespace": "team", "X-Aaso-Session": "planner", "X-Aaso-Session-Uid": uid}
		}
		c, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(t.Context(),
			&mcp.StreamableClientTransport{Endpoint: e.mcp, HTTPClient: &http.Client{Transport: h}, DisableStandaloneSSE: true}, nil)
		check(t, err)
		t.Cleanup(func() { _ = c.Close() })
		res, err := c.CallTool(t.Context(), &mcp.CallToolParams{Name: "session_start", Arguments: args})
		check(t, err)
		return res
	}
	text := func(res *mcp.CallToolResult) string { return res.Content[0].(*mcp.TextContent).Text }

	e := newEnv(t, interceptor.Funcs{}, sender, pool)
	res := call(t, e, "uid-planner")
	if res.IsError || len(e.queue.sent) != 1 || decoded(t, text(res))["session"] != "session-new" {
		t.Fatalf("%s, %+v", text(res), e.queue.sent)
	}
	got := e.queue.sent[0]
	if got.Pool != "helpers" || got.Message.Chat != "room" || got.Message.Text != "review it" ||
		got.Message.From.Session != "planner" || got.Message.From.SessionUID != "uid-planner" ||
		!strings.HasPrefix(got.Prompt, "Message from the agent planner (agent) in the chat room:\nreview it\n") ||
		!strings.Contains(got.Prompt, `call chat_send with chat "room" and session "planner"`) {
		t.Errorf("stored %+v", got)
	}

	args["key"] = "matrix/team-room"
	res = call(t, e, "uid-planner")
	got = e.queue.sent[len(e.queue.sent)-1]
	if res.IsError || decoded(t, text(res))["state"] != "queued" || got.Key != "matrix/team-room" ||
		got.Followup == "" || !strings.Contains(got.Followup, "review it") {
		t.Fatalf("with a key: %s, %+v", text(res), got)
	}

	outside := object("team", "outside")
	e = newEnv(t, interceptor.Funcs{}, sender.DeepCopy(), pool.DeepCopy(), outside)
	e.queue.living = []queue.Living{{Ref: queue.SessionRef{Namespace: "team", Name: "outside"},
		UID: string(outside.UID), Pool: "helpers", Key: "matrix/team-room"}}
	if res = call(t, e, "uid-planner"); !res.IsError || decoded(t, text(res))["error"] != "session_not_in_chat" || len(e.queue.sent) != 0 {
		t.Errorf("a session of the key outside the room: %s", text(res))
	}
	e = newEnv(t, interceptor.Funcs{}, sender.DeepCopy(), pool.DeepCopy())
	e.queue.living = []queue.Living{{Ref: queue.SessionRef{Namespace: "team", Name: "planner"},
		UID: "uid-planner", Pool: "helpers", Key: "matrix/team-room"}}
	if res = call(t, e, "uid-planner"); !res.IsError || decoded(t, text(res))["error"] != "own_session" || len(e.queue.sent) != 0 {
		t.Errorf("the key of the caller: %s", text(res))
	}
	delete(args, "replyChat")
	if res = call(t, e, "uid-planner"); !res.IsError || decoded(t, text(res))["field"] != "key" {
		t.Errorf("key without replyChat: %s", text(res))
	}
	delete(args, "key")
	args["replyChat"] = "room"

	stopped := sender.DeepCopy()
	stopped.Spec.Stop = true
	for name, c := range map[string]struct {
		sender *v1alpha1.Session
		uid    string
	}{"no headers": {sender, ""}, "wrong uid": {sender, "uid-before"}, "stopped sender": {stopped, "uid-planner"}} {
		e := newEnv(t, interceptor.Funcs{}, c.sender.DeepCopy(), pool.DeepCopy())
		res := call(t, e, c.uid)
		if !res.IsError || decoded(t, text(res))["error"] != "no_sender" || len(e.queue.sent) != 0 {
			t.Errorf("%s: %s", name, text(res))
		}
	}
}

// all reads a list to its end and returns the entries in order.
func (e *env) all(tool, field string, args map[string]any) []map[string]any {
	e.t.Helper()
	var out []map[string]any
	after := ""
	for {
		args["after"] = after
		page := e.object(tool, args)
		for _, entry := range page[field].([]any) {
			out = append(out, entry.(map[string]any))
		}
		next, _ := page["next"].(string)
		if next == "" {
			return out
		}
		if next == after {
			e.t.Fatalf("%s: the same cursor again: %s", tool, next)
		}
		after = next
	}
}

func TestAnswersFit(t *testing.T) {
	text := strings.Repeat("é€<", 67) // 201 characters
	labels := map[string]string{}
	crd := map[string]v1alpha1.LabelValue{}
	for i := range 64 {
		k, v := fmt.Sprintf("%s%02d", strings.Repeat("k", 254), i), strings.Repeat("é", 256)
		labels[k], crd[k] = v, v1alpha1.LabelValue(v)
	}
	var objects []client.Object
	for i := range 299 {
		s := object("team", fmt.Sprintf("s%03d", i))
		s.Status.Message = text
		if i == 150 {
			s.Spec.Labels = crd
			s.Status.Message = strings.Repeat("é", 1000)
		}
		objects = append(objects, s)
	}
	e := newEnv(t, interceptor.Funcs{}, objects...)
	e.queue.items, e.queue.messages, e.queue.runs = nil, nil, nil
	for i := range 300 {
		item := queue.Item{ID: uuid.New(), Prompt: text, State: queue.StateQueued, Pool: queue.PoolRef{Namespace: "team", Name: "p"}}
		run := queue.Run{
			UID: fmt.Sprintf("uid%03d", i), Namespace: "team", Session: "s", Run: 1, Prompt: text,
			EndedAt: started.Add(-time.Duration(i) * time.Second),
		}
		if i == 150 {
			item.Labels, run.Labels, run.Prompt = labels, labels, strings.Repeat("é", 1000)
		}
		e.queue.items, e.queue.runs = append(e.queue.items, item), append(e.queue.runs, run)
	}
	for i := range 2000 {
		e.queue.messages = append(e.queue.messages, queue.Message{ID: uuid.New(), DedupID: fmt.Sprintf("%s%d", strings.Repeat("m", 100), i)})
	}
	e.queue.chat = nil
	for i := range 300 {
		m := queue.ChatMessage{ID: uuid.New(), At: started.Add(-time.Duration(i) * time.Second), Text: text}
		if i == 150 {
			m.Text = strings.Repeat("é", 30000)
		}
		e.queue.chat = append(e.queue.chat, m)
	}
	for _, c := range []struct {
		tool, field, key string
		args             map[string]any
		want             int
		cut              string // the field cut to 200 characters in the large entry
	}{
		{"session_list", "sessions", "name", map[string]any{}, 300, "message"},
		{"queue_list", "items", "item", map[string]any{"namespace": "team", "pool": "p"}, 300, "prompt"},
		{"message_list", "messages", "id", map[string]any{"namespace": "team", "name": "s"}, 2000, ""},
		{"history_list", "runs", "uid", map[string]any{"limit": 200}, 300, "prompt"},
		{"chat_message_list", "messages", "id", map[string]any{"namespace": "team", "chat": "room", "limit": 200}, 300, "text"},
	} {
		entries := e.all(c.tool, c.field, c.args)
		seen := map[any]bool{}
		large := 0
		for _, entry := range entries {
			seen[entry[c.key]] = true
			if entry["cut"] == true {
				large++
				if entry["labels"] != nil || utf8.RuneCountInString(entry[c.cut].(string)) != 200 {
					e.t.Errorf("%s: %v", c.tool, entry)
				}
			}
		}
		if len(entries) != c.want || len(seen) != c.want || large != min(1, len(c.cut)) {
			t.Errorf("%s: %d entries, %d different, %d cut", c.tool, len(entries), len(seen), large)
		}
	}
	e.fails("queue_list", map[string]any{"namespace": "team", "pool": "p", "after": uuid.NewString()}, "cursor_gone")
	e.fails("message_list", map[string]any{"namespace": "team", "name": "s", "after": uuid.NewString()}, "cursor_gone")
	// A single entry is held to the same limit.
	if got := e.object("session_get", map[string]any{"namespace": "team", "name": "s150"}); got["cut"] != true {
		t.Errorf("session_get: %v", got)
	}
	got := e.object("chat_message_get", map[string]any{"namespace": "team", "chat": "room", "id": e.queue.chat[150].ID})
	if got["cut"] != true || utf8.RuneCountInString(got["text"].(string)) != 4000 {
		t.Errorf("chat_message_get: %.200v", got)
	}
}

func TestALargeEventInParts(t *testing.T) {
	e := newEnv(t, interceptor.Funcs{})
	large := strings.Repeat("é€ab", 768<<10/7)
	e.archive.events = []archive.Event{
		{Run: 1, Seq: 1, Data: json.RawMessage(`{"type":"user.message","text":"a"}`)},
		{Run: 1, Seq: 2, Data: json.RawMessage(`{"type":"agent.message","text":"` + large + `"}`)},
		{Run: 1, Seq: 3, Data: json.RawMessage(`{"type":"agent.message","text":"b"}`)},
	}
	for _, view := range []string{"short", "full"} {
		var ids []string
		args := map[string]any{"uid": "uid-gone", "run": 1, "view": view}
		for {
			page := e.object("history_get", args)
			for _, v := range page["events"].([]any) {
				event := v.(map[string]any)
				ids = append(ids, event["id"].(string))
				if cut := event["cut"] == true; cut != (event["id"] == "1.2") {
					t.Errorf("%s: cut %v of %v", view, cut, event["id"])
				}
			}
			next, more := page["next"]
			if !more {
				break
			}
			args["after"] = next
		}
		if !slices.Equal(ids, []string{"1.1", "1.2", "1.3"}) {
			t.Errorf("%s: %v", view, ids)
		}
	}

	want := e.plain("GET", "/v1/history/uid-gone/1/2", "")
	args := map[string]any{"uid": "uid-gone", "run": 1, "seq": 2}
	e.parts(args, want)
	for _, offset := range []int{strings.Index(want, "é") + 1, len(want), -1} {
		args["offset"] = offset
		e.fails("event_get", args, "bad_request")
	}

	// Bytes that are no UTF-8 take three bytes each as sent, unless they are replaced first.
	for _, text := range []string{strings.Repeat("\xff", 90000), strings.Repeat("\x80", 90000), strings.Repeat("a\xff", 45000)} {
		e.archive.events = []archive.Event{{Run: 1, Seq: 2, Data: json.RawMessage(`{"type":"agent.message","text":"` + text + `"}`)}}
		want := strings.ToValidUTF8(e.plain("GET", "/v1/history/uid-gone/1/2", ""), "\uFFFD")
		e.parts(map[string]any{"uid": "uid-gone", "run": 1, "seq": 2}, want)
	}
	// Under a page as stored, over it as sent: call fails on an answer past the limit.
	e.archive.events[0].Data = json.RawMessage(`{"type":"agent.message","text":"` + strings.Repeat("a\xff", 15000) + `"}`)
	page := e.object("history_get", map[string]any{"uid": "uid-gone", "run": 1, "view": "full"})
	if events := page["events"].([]any); len(events) != 1 || events[0].(map[string]any)["cut"] != true {
		t.Errorf("full: %.200v", events)
	}
}

// parts reads an event with event_get to its end and checks that the parts put together are want.
func (e *env) parts(args map[string]any, want string) {
	e.t.Helper()
	var got strings.Builder
	for {
		blocks, failed := e.call("event_get", args)
		if failed || !utf8.ValidString(blocks[0]) {
			e.t.Fatalf("%.200v", blocks)
		}
		got.WriteString(blocks[0])
		if len(blocks) == 1 {
			break
		}
		more := decoded(e.t, blocks[1])
		if more["bytes"] != float64(len(want)) || more["next"] != float64(got.Len()) {
			e.t.Fatalf("%v after %d of %d", more, got.Len(), len(want))
		}
		args["offset"] = got.Len()
	}
	if got.String() != want {
		e.t.Fatalf("%d bytes, want %d", got.Len(), len(want))
	}
}

func TestErrorsQuoteNothing(t *testing.T) {
	const prompt, message = "the-prompt-of-the-caller", "the-text-of-the-message"
	quoted := errors.New("rejected: " + prompt + " " + message)
	e := newEnv(t, interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "sessions"}, "s", quoted)
		},
	})
	e.queue.fail = quoted
	var log bytes.Buffer
	var mu sync.Mutex
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(writer(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return log.Write(p)
	}), nil)))
	t.Cleanup(func() { slog.SetDefault(before) })

	start := map[string]any{"namespace": "team", "pool": "p", "text": message}
	for tool, args := range map[string]map[string]any{"session_start": start, "session_stop": {"namespace": "team", "name": "s"}} {
		answer := strings.Join(e.fails(tool, args, "internal"), "")
		if strings.Contains(answer, prompt) || strings.Contains(answer, message) {
			t.Errorf("%s: the answer quotes: %s", tool, answer)
		}
	}
	mu.Lock()
	logged := log.String()
	mu.Unlock()
	for _, text := range []string{prompt, message, "id-of-the-message"} {
		if strings.Contains(logged, text) {
			t.Errorf("the log holds %q: %s", text, logged)
		}
	}
	for _, want := range []string{
		`login=token subject="" client="" tool=session_start target=team/p result=*errors.errorString`,
		`login=token subject="" client="" tool=session_stop target=team/s result=Forbidden`,
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("no %s in %s", want, logged)
		}
	}

	blocks, failed := e.call("session_get", map[string]any{"namespace": "team", "name": "s", "nmae": message})
	if got := decoded(t, blocks[0]); !failed || got["error"] != "bad_request" || got["field"] != "nmae" || len(got) != 2 {
		t.Errorf("unknown argument: %v", blocks)
	}
	blocks, _ = e.call("queue_list", map[string]any{"namespace": "team", "pool": 7})
	if got := decoded(t, blocks[0]); got["error"] != "bad_request" || got["field"] != "pool" {
		t.Errorf("wrong kind of argument: %v", blocks)
	}

	// Without an archive the read panics.
	e.server.api.Archive = nil
	e.fails("history_get", map[string]any{"uid": "uid-gone", "run": 1}, "internal")
	e.object("session_get", map[string]any{"namespace": "team", "name": "s"})
}

type writer func([]byte) (int, error)

func (w writer) Write(p []byte) (int, error) { return w(p) }

// post sends one JSON-RPC message and returns the status and the body.
func (e *env) post(body string, header ...string) (int, string) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(e.t.Context(), time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.mcp, strings.NewReader(body))
	check(e.t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := (&http.Client{Transport: bearer{}}).Do(req)
	check(e.t, err)
	defer func() { _ = res.Body.Close() }()
	out, err := io.ReadAll(res.Body)
	check(e.t, err)
	return res.StatusCode, string(out)
}

const listTools = `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`

func TestPlaces(t *testing.T) {
	e := newEnv(t, interceptor.Funcs{})
	e.server.wait = 100 * time.Millisecond
	e.archive.hold, e.archive.holding = make(chan struct{}), make(chan struct{}, maxCalls+1)
	get := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"history_get","arguments":{"uid":"uid-gone","run":1}}}`
	var held sync.WaitGroup
	for range maxCalls {
		held.Go(func() {
			if code, body := e.post(get); code != http.StatusOK {
				t.Errorf("held call: %d %s", code, body)
			}
		})
	}
	for range maxCalls {
		<-e.archive.holding
	}
	if code, body := e.post(listTools); code != http.StatusServiceUnavailable || !strings.Contains(body, "too_many_requests") {
		t.Errorf("one more: %d %s", code, body)
	}
	// Only the refusal needs a short wait; a slow machine must not fail the next call.
	e.server.wait = time.Minute
	e.archive.hold <- struct{}{}
	if code, body := e.post(listTools); code != http.StatusOK {
		t.Errorf("after one ended: %d %s", code, body)
	}
	close(e.archive.hold)
	held.Wait()

	// The calls of a batch would run at once in one place.
	batch := " \r\n\t[" + listTools + "," + listTools + "]"
	for _, header := range [][]string{nil, {"Mcp-Protocol-Version", "2025-03-26"}} {
		if code, body := e.post(batch, header...); code != http.StatusBadRequest || !strings.Contains(body, "bad_request") {
			t.Errorf("batch %v: %d %s", header, code, body)
		}
	}
	if code, body := e.post(" \r\n\t" + listTools); code != http.StatusOK {
		t.Errorf("white space first: %d %s", code, body)
	}

	// A client that leaves gives its place back; without that the calls below would hold it
	// for the time of a tool.
	e.server.toolTime = time.Hour
	e.archive.hold = make(chan struct{})
	defer close(e.archive.hold)
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	for range maxCalls {
		held.Go(func() {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.mcp, strings.NewReader(get))
			if err != nil {
				t.Error(err)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			if res, err := (&http.Client{Transport: bearer{}}).Do(req); err == nil {
				_ = res.Body.Close()
				t.Errorf("a held call answered %d", res.StatusCode)
			}
		})
	}
	for range maxCalls {
		<-e.archive.holding
	}
	leave()
	held.Wait()
	if code, body := e.post(listTools); code != http.StatusOK {
		t.Errorf("after the clients left: %d %s", code, body)
	}

	if code, _ := e.post(listTools, "Origin", "https://elsewhere.example.com"); code != http.StatusForbidden {
		t.Errorf("foreign origin: %d", code)
	}
	if code, _ := e.post(listTools); code != http.StatusOK {
		t.Errorf("without origin: %d", code)
	}
	// The server announces no changes, so it has nothing to hold a stream open for.
	code, body := e.post(`{"jsonrpc":"2.0","id":2,"method":"subscriptions/listen","params":{"notifications":{"toolsListChanged":true},`+
		`"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},`+
		`"io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}}}}`,
		"Mcp-Protocol-Version", "2026-07-28", "Mcp-Method", "subscriptions/listen")
	if code != http.StatusOK || !strings.Contains(body, `"result"`) {
		t.Errorf("listen: %d %s", code, body)
	}
}
