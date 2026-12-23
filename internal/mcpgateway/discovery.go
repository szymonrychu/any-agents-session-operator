package mcpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

const (
	discoveryInterval = 10 * time.Minute
	discoveryRetry    = 10 * time.Second
	discoveryTimeout  = 30 * time.Second
	maxTools          = 1000
	maxPages          = 100
	maxDescription    = 16 << 10
	maxMessage        = 1024

	modernVersion = "2026-07-28"
	legacyVersion = "2025-11-25"

	// ConditionDiscovered tells whether the tools of a server could be read.
	ConditionDiscovered = "Discovered"
	// ConditionToolsKnown warns about tool lists of an Agent that name no tool of the server.
	ConditionToolsKnown = "McpToolsKnown"
)

var protocolDate = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

// found is what the last discovery of a server gave.
type found struct {
	uid        types.UID
	generation int64
	next       time.Time
	failures   int
	// tools are those of the last discovery that worked, nil before one.
	tools []v1alpha1.McpTool
}

// discovery keeps the status of the servers, their overrides and the Agents. It runs in one copy.
type discovery struct {
	g               *Gateway
	interval, retry time.Duration
	timeout         time.Duration

	mu    sync.Mutex
	found map[types.NamespacedName]found
}

// SetupDiscovery reads the tools of every server when it is created or changed and then every
// ten minutes, in the elected copy.
func SetupDiscovery(mgr ctrl.Manager, g *Gateway) error {
	return setupDiscovery(mgr, &discovery{
		g: g, interval: discoveryInterval, retry: discoveryRetry, timeout: discoveryTimeout, found: map[types.NamespacedName]found{},
	}, controller.Options{MaxConcurrentReconciles: 4})
}

func setupDiscovery(mgr ctrl.Manager, d *discovery, options controller.Options) error {
	changed := builder.WithPredicates(predicate.GenerationChangedPredicate{})
	servers := func(namespace string, names ...v1alpha1.ObjectName) []reconcile.Request {
		var out []reconcile.Request
		for _, n := range names {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: string(n)}})
		}
		return out
	}
	return ctrl.NewControllerManagedBy(mgr).Named("mcp-discovery").WithOptions(options).
		For(&v1alpha1.AgentMcpServer{}, changed).
		Watches(&v1alpha1.AgentMcpServerToolOverride{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				override, ok := o.(*v1alpha1.AgentMcpServerToolOverride)
				if !ok {
					return nil
				}
				return servers(o.GetNamespace(), override.Spec.McpServerRef)
			}), changed).
		Watches(&v1alpha1.Agent{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				agent, ok := o.(*v1alpha1.Agent)
				if !ok {
					return nil
				}
				var names []v1alpha1.ObjectName
				for _, ref := range agent.Spec.McpServerRefs {
					names = append(names, ref.Name)
				}
				return servers(o.GetNamespace(), names...)
			}), changed).
		Complete(d)
}

// Reconcile implements reconcile.Reconciler for one server.
func (d *discovery) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var server v1alpha1.AgentMcpServer
	err := d.g.kube.Get(ctx, req.NamespacedName, &server)
	if apierrors.IsNotFound(err) {
		d.mu.Lock()
		delete(d.found, req.NamespacedName)
		d.mu.Unlock()
		return ctrl.Result{}, errors.Join(d.overrides(ctx, req.NamespacedName, nil), d.agents(ctx, req.Namespace))
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading the server: %w", err)
	}
	d.mu.Lock()
	last, ok := d.found[req.NamespacedName]
	d.mu.Unlock()
	// Another server of the same name: nothing of the one before counts.
	if last.uid != server.UID {
		last, ok = found{uid: server.UID}, false
	}
	if !ok || last.generation != server.Generation || !time.Now().Before(last.next) {
		tools, why := d.discover(ctx, &server)
		last.generation = server.Generation
		if why == nil {
			last.tools, last.failures, last.next = tools, 0, time.Now().Add(d.interval)
		} else {
			slog.Warn("discovery failed", "namespace", req.Namespace, "server", req.Name, "err", why)
			last.failures++
			last.next = time.Now().Add(min(d.retry<<min(last.failures-1, 16), d.interval))
		}
		if err := d.serverStatus(ctx, &server, tools, why); err != nil {
			return ctrl.Result{}, err
		}
		d.mu.Lock()
		d.found[req.NamespacedName] = last
		d.mu.Unlock()
	}
	if err := errors.Join(d.overrides(ctx, req.NamespacedName, &server), d.agents(ctx, req.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: max(time.Until(last.next), time.Millisecond)}, nil
}

// known are the tool names of a server, and false while none was ever listed.
func (d *discovery) known(server *v1alpha1.AgentMcpServer) ([]string, []v1alpha1.McpTool, bool) {
	d.mu.Lock()
	last := d.found[client.ObjectKeyFromObject(server)]
	d.mu.Unlock()
	if last.tools == nil || last.uid != server.UID {
		return server.Status.Tools, nil, server.Status.LastDiscovered != nil
	}
	var names []string
	for _, t := range last.tools {
		if toolName.MatchString(t.Name) {
			names = append(names, t.Name)
		}
	}
	return names, last.tools, true
}

// updateStatus changes the fields of the gateway in the status of an object. Others write the
// same status, so the object is read anew after a conflict.
func updateStatus[T client.Object](ctx context.Context, kube client.Client, key types.NamespacedName,
	blank func() T, change func(T)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		o := blank()
		if err := kube.Get(ctx, key, o); err != nil {
			return err
		}
		before := o.DeepCopyObject()
		change(o)
		if equality.Semantic.DeepEqual(before, o) {
			return nil
		}
		return kube.Status().Update(ctx, o)
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("status of %s: %w", key, err)
	}
	return nil
}

func condition(kind string, status metav1.ConditionStatus, reason, message string, generation int64) metav1.Condition {
	return metav1.Condition{
		Type: kind, Status: status, Reason: reason, Message: cut(message, maxMessage), ObservedGeneration: generation,
	}
}

// cut shortens s to at most n bytes of whole characters.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func (d *discovery) serverStatus(ctx context.Context, server *v1alpha1.AgentMcpServer, tools []v1alpha1.McpTool, why error) error {
	return updateStatus(ctx, d.g.direct, client.ObjectKeyFromObject(server),
		func() *v1alpha1.AgentMcpServer { return &v1alpha1.AgentMcpServer{} },
		func(o *v1alpha1.AgentMcpServer) {
			o.Status.ObservedGeneration = server.Generation
			if why != nil {
				meta.SetStatusCondition(&o.Status.Conditions, condition(ConditionDiscovered, metav1.ConditionFalse,
					"DiscoveryFailed", why.Error(), server.Generation))
				return
			}
			var names, left []string
			for _, t := range tools {
				if toolName.MatchString(t.Name) {
					names = append(names, t.Name)
				} else {
					left = append(left, fmt.Sprintf("%q", cut(t.Name, 64)))
				}
			}
			slices.Sort(names)
			message := strconv.Itoa(len(names)) + " tools"
			if len(left) > 0 {
				message += "; left out, not names a tool can have: " + strings.Join(left, ", ")
			}
			now := metav1.Now()
			o.Status.Tools, o.Status.LastDiscovered = slices.Compact(names), &now
			meta.SetStatusCondition(&o.Status.Conditions, condition(ConditionDiscovered, metav1.ConditionTrue,
				"Discovered", message, server.Generation))
		})
}

// overrides writes the status of the overrides of one server; server is nil when it is gone.
func (d *discovery) overrides(ctx context.Context, key types.NamespacedName, server *v1alpha1.AgentMcpServer) error {
	var list v1alpha1.AgentMcpServerToolOverrideList
	var agents v1alpha1.AgentList
	in := client.InNamespace(key.Namespace)
	if err := errors.Join(d.g.kube.List(ctx, &list, in), d.g.kube.List(ctx, &agents, in)); err != nil {
		return fmt.Errorf("listing: %w", err)
	}
	mine := map[string]v1alpha1.McpToolOverrideSpec{}
	for _, o := range list.Items {
		if string(o.Spec.McpServerRef) == key.Name {
			mine[o.Name] = o.Spec
		}
	}
	var names []string
	var tools []v1alpha1.McpTool
	discovered := false
	if server != nil {
		names, tools, discovered = d.known(server)
	}
	// Two overrides clash only when one Agent links both.
	clashes := map[string]string{}
	for _, a := range agents.Items {
		var linked []string
		var specs []v1alpha1.McpToolOverrideSpec
		for _, ref := range a.Spec.McpToolOverrideRefs {
			if spec, ok := mine[string(ref)]; ok {
				linked, specs = append(linked, string(ref)), append(specs, spec)
			}
		}
		for i, why := range conflicts(specs, names) {
			if why != "" {
				clashes[linked[i]] = "agent " + a.Name + ": " + why
			}
		}
	}
	var errs []error
	for name, spec := range mine {
		status, reason, message := metav1.ConditionTrue, "Accepted", ""
		switch {
		case server == nil:
			status, reason, message = metav1.ConditionFalse, "NoServer", "there is no AgentMcpServer "+key.Name
		case !discovered:
			status, reason, message = metav1.ConditionUnknown, "NotDiscovered", "the tools of the server are not known yet"
		case !slices.Contains(names, string(spec.Tool)):
			status, reason, message = metav1.ConditionFalse, "UnknownTool", fmt.Sprintf("the server has no tool %q", spec.Tool)
		case conflicts([]v1alpha1.McpToolOverrideSpec{spec}, names)[0] != "":
			status, reason, message = metav1.ConditionFalse, "Conflict", conflicts([]v1alpha1.McpToolOverrideSpec{spec}, names)[0]
		case clashes[name] != "":
			status, reason, message = metav1.ConditionFalse, "Conflict", clashes[name]
		}
		errs = append(errs, updateStatus(ctx, d.g.direct, types.NamespacedName{Namespace: key.Namespace, Name: name},
			func() *v1alpha1.AgentMcpServerToolOverride { return &v1alpha1.AgentMcpServerToolOverride{} },
			func(o *v1alpha1.AgentMcpServerToolOverride) {
				if i := slices.IndexFunc(tools, func(t v1alpha1.McpTool) bool { return t.Name == string(o.Spec.Tool) }); i >= 0 {
					o.Status.Original = &tools[i]
				} else if reason == "UnknownTool" || reason == "NoServer" {
					o.Status.Original = nil
				}
				meta.SetStatusCondition(&o.Status.Conditions,
					condition(v1alpha1.ConditionAccepted, status, reason, message, o.Generation))
			}))
	}
	return errors.Join(errs...)
}

// agents warns on the Agents of a namespace whose tool lists name a tool their server lacks.
func (d *discovery) agents(ctx context.Context, namespace string) error {
	var agents v1alpha1.AgentList
	var servers v1alpha1.AgentMcpServerList
	in := client.InNamespace(namespace)
	if err := errors.Join(d.g.kube.List(ctx, &agents, in), d.g.kube.List(ctx, &servers, in)); err != nil {
		return fmt.Errorf("listing: %w", err)
	}
	known := map[string][]string{}
	for i := range servers.Items {
		if names, _, ok := d.known(&servers.Items[i]); ok {
			known[servers.Items[i].Name] = names
		}
	}
	var errs []error
	for _, a := range agents.Items {
		var unknown []string
		for _, ref := range a.Spec.McpServerRefs {
			names, ok := known[string(ref.Name)]
			if !ok {
				continue
			}
			listed := slices.Clone(ref.DeniedTools)
			if ref.AllowedTools != nil {
				listed = append(listed, *ref.AllowedTools...)
			}
			for _, t := range listed {
				if !slices.Contains(names, string(t)) {
					unknown = append(unknown, fmt.Sprintf("%s: %q", ref.Name, t))
				}
			}
		}
		if len(unknown) == 0 && meta.FindStatusCondition(a.Status.Conditions, ConditionToolsKnown) == nil {
			continue
		}
		slices.Sort(unknown)
		errs = append(errs, updateStatus(ctx, d.g.direct, types.NamespacedName{Namespace: namespace, Name: a.Name},
			func() *v1alpha1.Agent { return &v1alpha1.Agent{} },
			func(o *v1alpha1.Agent) {
				c := condition(ConditionToolsKnown, metav1.ConditionTrue, "Known", "", o.Generation)
				if len(unknown) > 0 {
					c = condition(ConditionToolsKnown, metav1.ConditionFalse, "UnknownTool",
						"no such tool: "+strings.Join(unknown, ", "), o.Generation)
				}
				meta.SetStatusCondition(&o.Status.Conditions, c)
			}))
	}
	return errors.Join(errs...)
}

// mcpClient is one conversation of the gateway itself with a server.
type mcpClient struct {
	g      *Gateway
	server *v1alpha1.AgentMcpServer
	header http.Header
	meta   map[string]any
	id     int
	// answered tells that the server gave a result: it speaks this way.
	answered bool
}

// discover lists the tools of a server: first as MCP 2026-07-28 does it, without a session, then
// with the initialize of the versions before.
func (d *discovery) discover(ctx context.Context, server *v1alpha1.AgentMcpServer) ([]v1alpha1.McpTool, error) {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	info := map[string]any{"name": "any-agents-mcp-gateway", "version": "1"}
	modern := &mcpClient{g: d.g, server: server, header: http.Header{versionHeader: {modernVersion}}, meta: map[string]any{
		"io.modelcontextprotocol/protocolVersion":    modernVersion,
		"io.modelcontextprotocol/clientInfo":         info,
		"io.modelcontextprotocol/clientCapabilities": map[string]any{},
	}}
	tools, err := modern.tools(ctx)
	if _, login := errors.AsType[loginError](err); err == nil || modern.answered || login || ctx.Err() != nil {
		return tools, err
	}
	legacy := &mcpClient{g: d.g, server: server, header: http.Header{}}
	var version string
	header, err := legacy.call(ctx, "initialize",
		map[string]any{"protocolVersion": legacyVersion, "capabilities": map[string]any{}, "clientInfo": info},
		func(result map[string]any) error {
			version, _ = result["protocolVersion"].(string)
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("initialize: %w", err)
	}
	if !protocolDate.MatchString(version) {
		return nil, errors.New("initialize: no protocol version")
	}
	legacy.header.Set(versionHeader, version)
	if id := header.Get(sessionIDHeader); id != "" {
		legacy.header.Set(sessionIDHeader, id)
		defer legacy.end(context.WithoutCancel(ctx))
	}
	if err := legacy.notify(ctx, "notifications/initialized"); err != nil {
		return nil, err
	}
	return legacy.tools(ctx)
}

// tools reads every page of tools/list.
func (c *mcpClient) tools(ctx context.Context) ([]v1alpha1.McpTool, error) {
	out := []v1alpha1.McpTool{}
	seen, names := map[string]bool{}, map[string]bool{}
	cursor, size := "", 0
	add := toolsOf(&out, names, &size)
	for range maxPages {
		params := map[string]any{}
		if c.meta != nil {
			params["_meta"] = c.meta
		}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var next string
		_, err := c.call(ctx, methodToolsList, params, func(result map[string]any) error {
			list, ok := result["tools"].([]any)
			if !ok {
				return errAnswer
			}
			next, _ = result["nextCursor"].(string)
			return add(list)
		})
		if err != nil {
			return nil, fmt.Errorf("tools/list: %w", err)
		}
		if next == "" {
			return out, nil
		}
		if seen[next] {
			return nil, errors.New("tools/list repeats a cursor")
		}
		seen[next], cursor = true, next
	}
	return nil, fmt.Errorf("tools/list has more than %d pages", maxPages)
}

// toolsOf adds the tools of one page.
func toolsOf(out *[]v1alpha1.McpTool, names map[string]bool, size *int) func([]any) error {
	return func(list []any) error {
		for _, v := range list {
			tool, _ := v.(map[string]any)
			name, ok := tool["name"].(string)
			if !ok {
				return errAnswer
			}
			description, _ := tool["description"].(string)
			if *size += len(name) + len(description); len(*out) == maxTools || *size > maxAnswer {
				return fmt.Errorf("the server lists more than %d tools or %d bytes", maxTools, maxAnswer)
			}
			if !names[name] {
				names[name] = true
				// Cloned: a part of a long text would keep all of it.
				*out = append(*out, v1alpha1.McpTool{Name: strings.Clone(name), Description: strings.Clone(cut(description, maxDescription))})
			}
		}
		return nil
	}
}

func (c *mcpClient) post(ctx context.Context, message map[string]any, method string) (*http.Response, error) {
	body, err := encode(message)
	if err != nil {
		return nil, err
	}
	header := c.header.Clone()
	header.Set("Content-Type", "application/json")
	header.Set("Accept", "application/json, text/event-stream")
	header.Set("Mcp-Method", method)
	return c.g.send(ctx, c.server, http.MethodPost, header, body, nil)
}

func closeBody(resp *http.Response) {
	if err := resp.Body.Close(); err != nil {
		slog.Debug("closing the answer failed", "err", transportError(err))
	}
}

func (c *mcpClient) notify(ctx context.Context, method string) error {
	resp, err := c.post(ctx, map[string]any{"jsonrpc": "2.0", "method": method}, method)
	if err != nil {
		return err
	}
	defer closeBody(resp)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: the server answers %d", method, resp.StatusCode)
	}
	return nil
}

// end drops the session of the server.
func (c *mcpClient) end(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, clientTimeout)
	defer cancel()
	resp, err := c.g.send(ctx, c.server, http.MethodDelete, c.header, nil, nil)
	if err != nil {
		slog.Debug("ending the session failed", "server", c.server.Name, "err", err)
		return
	}
	closeBody(resp)
}

// call sends a request and hands its result to use, which keeps what it needs of it. Errors
// hold nothing the server wrote: it may repeat what it was sent.
func (c *mcpClient) call(ctx context.Context, method string, params map[string]any,
	use func(result map[string]any) error) (http.Header, error) {
	c.id++
	upstream, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, err := c.post(upstream, map[string]any{"jsonrpc": "2.0", "id": c.id, "method": method, "params": params}, method)
	if err != nil {
		return nil, err
	}
	defer closeBody(resp)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the server answers %d", resp.StatusCode)
	}
	err = c.g.answerTo(ctx, resp, strconv.Itoa(c.id), func(m map[string]any) error {
		if e, failed := m["error"].(map[string]any); failed {
			return fmt.Errorf("the server answers with %s", errorCode(e["code"]))
		}
		result, ok := m["result"].(map[string]any)
		if !ok {
			return errAnswer
		}
		c.answered = true
		return use(result)
	})
	return resp.Header, err
}

// errorCode names the error of a peer by its code, only when that is one of JSON-RPC: any other
// number could be anything the peer wants to say.
func errorCode(code any) string {
	number, _ := code.(json.Number)
	n, err := strconv.ParseInt(number.String(), 10, 64)
	if err != nil || n < -32768 || n > -32000 {
		return "an error"
	}
	return "the error " + strconv.FormatInt(n, 10)
}

// answerTo finds the answer to the request id, in a JSON body or in an event stream, within the
// same pools and limits as the answers for the agents. use runs while the decode share is held,
// so what is kept of the answer is small.
func (g *Gateway) answerTo(ctx context.Context, resp *http.Response, id string, use func(map[string]any) error) error {
	// take decodes data and hands it to use when it is the answer.
	found := errors.New("found")
	take := func(data []byte) error {
		done, err := g.decoding.take(ctx, 0, decodeCost(data))
		if err != nil {
			return err
		}
		defer done()
		m, err := decode(data)
		if errors.Is(err, errTooMany) {
			return err
		}
		if _, request := m["method"]; err != nil || request || fmt.Sprint(m["id"]) != id {
			return nil
		}
		if err := use(m); err != nil {
			return err
		}
		return found
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")) // anything else is refused below
	var err error
	switch mediaType {
	case "application/json":
		if resp.ContentLength > maxAnswer {
			return errAnswer
		}
		size := maxAnswer + 1
		if resp.ContentLength >= 0 {
			size = int(resp.ContentLength)
		}
		release, busy := g.answers.take(ctx, 0, size)
		if busy != nil {
			return busy
		}
		defer release()
		// The context of the discovery bounds the time.
		data, read := readSized(io.LimitReader(resp.Body, maxAnswer+1), size)
		if read != nil || len(data) > maxAnswer {
			return errAnswer
		}
		err = take(data)
	case "text/event-stream":
		release := func() {}
		defer func() { release() }()
		err = readEvents(resp.Body, hooks{
			begin: func() {}, end: func() {},
			large: func() (err error) {
				release, err = g.answers.take(ctx, 0, maxEvent)
				return err
			},
			done: func() { release() },
		}, func(e event) error {
			if len(e.data) == 0 {
				return nil
			}
			return take(e.data)
		})
	}
	switch {
	case errors.Is(err, found):
		return nil
	case err == nil:
		return errAnswer
	}
	return err
}
