package mcpgateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// mcpServer answers tools/list with pages of tool names, described by their own name.
type mcpServer struct {
	mu      sync.Mutex
	legacy  bool // wants initialize and a session, and answers in event streams
	status  int  // answered to every request
	pages   [][]string
	cursor  func(page int) string // of the answer to a page
	methods []string
}

func (s *mcpServer) set(change func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change()
}

func (s *mcpServer) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.methods)
}

func (s *mcpServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var request struct {
		ID     json.Number
		Method string
		Params struct {
			Cursor string
			Meta   map[string]any `json:"_meta"`
		}
	}
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &request)
	s.mu.Lock()
	defer s.mu.Unlock()
	method := request.Method
	if r.Method == http.MethodDelete {
		method = "DELETE"
	}
	s.methods = append(s.methods, method)
	switch {
	case s.status != 0:
		w.WriteHeader(s.status)
		return
	case s.legacy && method != "initialize" && r.Header.Get(sessionIDHeader) != "s1":
		w.WriteHeader(http.StatusBadRequest)
		return
	case !s.legacy && (r.Header.Get(versionHeader) != modernVersion || r.Header.Get("Mcp-Method") != method ||
		request.Params.Meta["io.modelcontextprotocol/protocolVersion"] != modernVersion):
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var result string
	switch method {
	case "initialize":
		w.Header().Set(sessionIDHeader, "s1")
		result = `{"protocolVersion":"2025-06-18","capabilities":{}}`
	case methodToolsList:
		page, _ := strconv.Atoi(request.Params.Cursor)
		var tools []v1alpha1.McpTool
		for _, name := range s.pages[page%len(s.pages)] {
			tools = append(tools, v1alpha1.McpTool{Name: name, Description: "does " + name})
		}
		list, _ := json.Marshal(tools)
		next := ""
		if page+1 < len(s.pages) {
			next = strconv.Itoa(page + 1)
		}
		if s.cursor != nil {
			next = s.cursor(page)
		}
		result = fmt.Sprintf(`{"tools":%s,"nextCursor":%q}`, list, next)
	default:
		w.WriteHeader(http.StatusAccepted)
		return
	}
	answer := `{"jsonrpc":"2.0","id":` + request.ID.String() + `,"result":` + result + `}`
	if s.legacy {
		reply(w, "text/event-stream", ": hi\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n\ndata: "+answer+"\n\n")
		return
	}
	reply(w, "application/json", answer)
}

func discoverer(g *Gateway) *discovery {
	return &discovery{
		g: g, interval: time.Hour, retry: 50 * time.Millisecond, timeout: 500 * time.Millisecond,
		found: map[types.NamespacedName]found{},
	}
}

func TestDiscoveryLimits(t *testing.T) {
	many := make([]string, maxTools+1)
	for i := range many {
		many[i] = "t" + strconv.Itoa(i)
	}
	for name, c := range map[string]struct {
		handler http.Handler
		want    string
	}{
		"too many tools": {&mcpServer{pages: [][]string{many}}, "more than 1000 tools"},
		"endless cursor": {&mcpServer{pages: [][]string{{"a"}}, cursor: func(int) string { return "0" }}, "repeats a cursor"},
		"endless pages":  {&mcpServer{pages: [][]string{{"a"}}, cursor: func(p int) string { return strconv.Itoa(p + 1) }}, "pages"},
		"down":           {&mcpServer{status: http.StatusBadGateway}, "answers 502"},
		"hanging": {http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			// The server notices the client leaving only once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}), "deadline exceeded"},
	} {
		t.Run(name, func(t *testing.T) {
			g := New(Options{Transport: serve(t, map[string]http.HandlerFunc{"mcp.tools.svc": c.handler.ServeHTTP})})
			t.Cleanup(g.Close)
			// A legacy server is asked too before an error is reported.
			_, err := discoverer(g).discover(context.Background(), &v1alpha1.AgentMcpServer{
				Spec: v1alpha1.McpServerSpec{URL: "http://mcp.tools.svc/mcp"},
			})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%v, want %q", err, c.want)
			}
		})
	}
}

// eventually reads o until ok.
func eventually(t *testing.T, ns, name string, o client.Object, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(4 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if err := api.kube.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, o); err != nil {
			t.Fatal(err)
		}
		if ok() {
			return
		}
		if time.Now().After(deadline) {
			data, _ := json.Marshal(o)
			t.Fatalf("%s: %s", name, data)
		}
	}
}

func is(conditions []metav1.Condition, kind string, status metav1.ConditionStatus, message string) bool {
	c := meta.FindStatusCondition(conditions, kind)
	return c != nil && c.Status == status && strings.Contains(c.Message, message)
}

// accepted writes the condition the controller owns on the same objects.
func accepted(conditions *[]metav1.Condition) {
	meta.SetStatusCondition(conditions, metav1.Condition{Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted"})
}

func TestDiscovery(t *testing.T) {
	ns := namespace(t)
	object := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: ns, Name: name} }
	modern := &mcpServer{pages: [][]string{{"delete_note", "bad name"}, {"list_notes", "list_items"}}}
	legacy := &mcpServer{legacy: true, pages: [][]string{{"read"}}}

	override := func(name, server, tool, newName string) *v1alpha1.AgentMcpServerToolOverride {
		return &v1alpha1.AgentMcpServerToolOverride{ObjectMeta: object(name), Spec: v1alpha1.McpToolOverrideSpec{
			McpServerRef: v1alpha1.ObjectName(server), Tool: v1alpha1.ToolName(tool), Name: v1alpha1.ToolName(newName),
		}}
	}
	server := func(name, host string) *v1alpha1.AgentMcpServer {
		return &v1alpha1.AgentMcpServer{ObjectMeta: object(name), Spec: v1alpha1.McpServerSpec{URL: "http://" + host + ".tools.svc/mcp"}}
	}
	notes := server("notes", "modern")
	create(t, notes, server("old", "legacy"))
	accepted(&notes.Status.Conditions)
	if err := api.kube.Status().Update(context.Background(), notes); err != nil {
		t.Fatal(err)
	}
	create(t,
		override("good", "notes", "list_items", "items"), override("unknown", "notes", "gone", "x"),
		override("taken", "notes", "list_notes", "delete_note"), override("twice-a", "notes", "delete_note", "a"),
		override("twice-b", "notes", "delete_note", "b"), override("lost", "nowhere", "read", "y"),
		&v1alpha1.Agent{ObjectMeta: object("helper"), Spec: v1alpha1.AgentSpec{
			AuthRef: "auth",
			Harness: v1alpha1.Harness{Image: "i"},
			McpServerRefs: []v1alpha1.McpServerRef{
				{Name: "notes", AllowedTools: names("list_notes", "nothing"), DeniedTools: []v1alpha1.ToolName{"neither"}},
				{Name: "old"},
			},
			McpToolOverrideRefs: []v1alpha1.ObjectName{"twice-a", "twice-b"},
		}},
	)

	mgr, err := ctrl.NewManager(api.config, ctrl.Options{
		Scheme: api.scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	g := New(Options{
		Client: mgr.GetClient(), Direct: api.kube,
		Transport: serve(t, map[string]http.HandlerFunc{"modern.tools.svc": modern.ServeHTTP, "legacy.tools.svc": legacy.ServeHTTP}),
	})
	t.Cleanup(g.Close)
	if err := setupDiscovery(mgr, discoverer(g), controller.Options{}); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})

	var s v1alpha1.AgentMcpServer
	eventually(t, ns, "notes", &s, func() bool {
		return slices.Equal(s.Status.Tools, []string{"delete_note", "list_items", "list_notes"}) && s.Status.LastDiscovered != nil &&
			is(s.Status.Conditions, ConditionDiscovered, metav1.ConditionTrue, `"bad name"`) &&
			is(s.Status.Conditions, v1alpha1.ConditionAccepted, metav1.ConditionTrue, "")
	})
	eventually(t, ns, "old", &s, func() bool { return slices.Equal(s.Status.Tools, []string{"read"}) })
	if seen := legacy.seen(); !slices.Contains(seen, "notifications/initialized") || !slices.Contains(seen, "DELETE") {
		t.Errorf("legacy saw %v", seen)
	}

	var o v1alpha1.AgentMcpServerToolOverride
	for name, want := range map[string]struct {
		status  metav1.ConditionStatus
		message string
	}{
		"good":    {metav1.ConditionTrue, ""},
		"unknown": {metav1.ConditionFalse, `no tool "gone"`},
		"taken":   {metav1.ConditionFalse, "used by another tool"},
		"twice-a": {metav1.ConditionFalse, "agent helper: two overrides for the tool"},
		"lost":    {metav1.ConditionFalse, "no AgentMcpServer nowhere"},
	} {
		eventually(t, ns, name, &o, func() bool {
			return is(o.Status.Conditions, v1alpha1.ConditionAccepted, want.status, want.message)
		})
		if name == "good" && (o.Status.Original == nil || *o.Status.Original != (v1alpha1.McpTool{Name: "list_items", Description: "does list_items"})) {
			t.Errorf("original %+v", o.Status.Original)
		}
	}

	var a v1alpha1.Agent
	eventually(t, ns, "helper", &a, func() bool {
		return is(a.Status.Conditions, ConditionToolsKnown, metav1.ConditionFalse, `notes: "neither", notes: "nothing"`)
	})
	a.Spec.McpServerRefs = a.Spec.McpServerRefs[1:]
	if err := api.kube.Update(context.Background(), &a); err != nil {
		t.Fatal(err)
	}
	eventually(t, ns, "helper", &a, func() bool { return is(a.Status.Conditions, ConditionToolsKnown, metav1.ConditionTrue, "") })

	// A server that does not answer keeps its last list, and is tried again.
	modern.set(func() { modern.status = http.StatusBadGateway })
	eventually(t, ns, "notes", &s, func() bool { return s.Status.LastDiscovered != nil })
	s.Spec.URL += "2"
	if err := api.kube.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
	eventually(t, ns, "notes", &s, func() bool {
		return is(s.Status.Conditions, ConditionDiscovered, metav1.ConditionFalse, "answers 502") && len(s.Status.Tools) == 3
	})
	modern.set(func() { modern.status, modern.pages = 0, [][]string{{"new"}} })
	eventually(t, ns, "notes", &s, func() bool {
		return is(s.Status.Conditions, ConditionDiscovered, metav1.ConditionTrue, "1 tools") && slices.Equal(s.Status.Tools, []string{"new"})
	})
}

// A status that another writer changed meanwhile is read again, and only the own fields change.
func TestStatusConflict(t *testing.T) {
	ns := namespace(t)
	s := &v1alpha1.AgentMcpServer{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "s"}, Spec: v1alpha1.McpServerSpec{URL: "http://a.tools.svc/mcp"}}
	create(t, s)
	attempts := 0
	err := updateStatus(context.Background(), api.kube, client.ObjectKeyFromObject(s),
		func() *v1alpha1.AgentMcpServer { return &v1alpha1.AgentMcpServer{} },
		func(o *v1alpha1.AgentMcpServer) {
			if attempts++; attempts == 1 {
				other := o.DeepCopy()
				accepted(&other.Status.Conditions)
				if err := api.kube.Status().Update(context.Background(), other); err != nil {
					t.Fatal(err)
				}
			}
			o.Status.Tools = []string{"a"}
		})
	if err != nil {
		t.Fatal(err)
	}
	if err := api.kube.Get(context.Background(), client.ObjectKeyFromObject(s), s); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || len(s.Status.Conditions) != 1 || len(s.Status.Tools) != 1 {
		t.Errorf("%d attempts, %+v", attempts, s.Status)
	}
}

// A server created again under the name of a deleted one starts anew.
func TestDiscoveryOfARecreatedServer(t *testing.T) {
	mcp := &mcpServer{pages: [][]string{{"old"}}}
	server := func(uid types.UID) *v1alpha1.AgentMcpServer {
		return &v1alpha1.AgentMcpServer{
			ObjectMeta: metav1.ObjectMeta{Namespace: "sessions", Name: "s", UID: uid, Generation: 1},
			Spec:       v1alpha1.McpServerSpec{URL: "http://mcp.tools.svc/mcp"},
		}
	}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.AgentMcpServer{}).
		WithObjects(server("first")).Build()
	g := New(Options{Client: kube, Direct: kube, Transport: serve(t, map[string]http.HandlerFunc{"mcp.tools.svc": mcp.ServeHTTP})})
	t.Cleanup(g.Close)
	d := discoverer(g)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "sessions", Name: "s"}}
	reconcile := func() []string {
		t.Helper()
		if _, err := d.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
		var s v1alpha1.AgentMcpServer
		if err := kube.Get(context.Background(), request.NamespacedName, &s); err != nil {
			t.Fatal(err)
		}
		return s.Status.Tools
	}
	reconcile()
	if err := kube.Delete(context.Background(), server("first")); err != nil {
		t.Fatal(err)
	}
	if err := kube.Create(context.Background(), server("second")); err != nil {
		t.Fatal(err)
	}
	mcp.set(func() { mcp.pages = [][]string{{"new"}} })
	if tools := reconcile(); !slices.Equal(tools, []string{"new"}) {
		t.Errorf("%v", tools)
	}
}
