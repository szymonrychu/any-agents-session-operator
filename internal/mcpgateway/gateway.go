// Package mcpgateway is the boundary between the session pods and their MCP servers: it forwards
// only what the Agent of a Session allows.
package mcpgateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

const (
	// Path of a server is Path plus its name.
	Path = "/v1/servers/"

	maxRequest = 4 << 20
	// clientTimeout drops a client that does not read.
	clientTimeout = 10 * time.Second

	sessionIDHeader = "Mcp-Session-Id"
	versionHeader   = "Mcp-Protocol-Version"
)

// Options of a Gateway.
type Options struct {
	// Client reads the configuration objects; nothing here reads a Secret through it.
	Client client.Client
	// Direct reads and writes without a cache: Secrets and Leases, one at a time.
	Direct client.Client
	// Key signs the keys of the session pods.
	Key []byte
	// ServiceNamespaces are the namespaces whose Services a server may be; nil allows all.
	ServiceNamespaces []string
	// DeniedCIDRs are addresses no host that is not a Service may resolve to.
	DeniedCIDRs []netip.Prefix
	// Transport to the servers and the token endpoints; nil is the default.
	Transport http.RoundTripper
}

// Gateway serves the MCP requests of session pods.
type Gateway struct {
	kube, direct      client.Client
	key               []byte
	serviceNamespaces map[string]bool
	logins            *logins
	// budget is shared by all messages in the works; wait is how long one waits for it.
	budget *semaphore.Weighted
	wait   time.Duration
	client *http.Client
	// closing ends the streams a client keeps open for ever.
	closing   chan struct{}
	closeOnce sync.Once

	// Requests counts the requests by method and result.
	Requests *prometheus.CounterVec
}

// New returns a Gateway.
func New(o Options) *Gateway {
	g := &Gateway{
		kube: o.Client, direct: o.Direct, key: o.Key, closing: make(chan struct{}),
		budget: semaphore.NewWeighted(memoryBudget), wait: budgetWait,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aaso_mcp_gateway_requests_total", Help: "Requests of session pods.",
		}, []string{"method", "result"}),
	}
	if o.ServiceNamespaces != nil {
		g.serviceNamespaces = map[string]bool{}
		for _, ns := range o.ServiceNamespaces {
			g.serviceNamespaces[ns] = true
		}
	}
	transport := o.Transport
	if transport == nil {
		transport = newTransport(o.DeniedCIDRs)
	}
	g.client = &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	g.logins = newLogins(o.Direct, g.client.Transport, g.serviceNamespaces, g.closing)
	return g
}

func (g *Gateway) share() *share { return &share{of: g.budget, wait: g.wait} }

// Close ends the GET streams and the retries, so a shutdown does not wait for them.
func (g *Gateway) Close() { g.closeOnce.Do(func() { close(g.closing) }) }

// Forget drops the login of a server that is gone. It waits for a renewal in the works.
func (g *Gateway) Forget(o any) {
	if unknown, ok := o.(cache.DeletedFinalStateUnknown); ok {
		o = unknown.Obj
	}
	if server, ok := o.(*v1alpha1.AgentMcpServer); ok {
		g.logins.forget(server.UID)
	}
}

// call is one request of a session pod that passed the checks of its key.
type call struct {
	claims mcpkey.Claims
	agent  string
	server *v1alpha1.AgentMcpServer
}

var errNotAllowed = errors.New("the tool is not allowed")

type refusal struct {
	status int
	text   string
}

func (r refusal) Error() string { return r.text }

// authenticate checks the key, that its run of the Session is live, and that the Agent of the
// Session links the server.
func (g *Gateway) authenticate(r *http.Request, name string) (call, error) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	claims, err := mcpkey.Verify(g.key, token)
	if !ok || err != nil {
		return call{}, refusal{http.StatusUnauthorized, "missing or wrong key"}
	}
	ctx := r.Context()
	get := func(name string, o client.Object, missing refusal) error {
		err := g.kube.Get(ctx, types.NamespacedName{Namespace: claims.Namespace, Name: name}, o)
		if apierrors.IsNotFound(err) {
			return missing
		}
		if err != nil {
			return fmt.Errorf("reading %s: %w", name, err)
		}
		return nil
	}
	over := refusal{http.StatusForbidden, "this run of the session is over"}
	var session v1alpha1.Session
	if err := get(claims.Session, &session, over); err != nil {
		return call{}, err
	}
	phase := session.Status.Phase
	if string(session.UID) != claims.UID || session.Status.Run != claims.Run ||
		(phase != v1alpha1.PhaseStarting && phase != v1alpha1.PhaseRunning) {
		return call{}, over
	}
	var agent v1alpha1.Agent
	if err := get(string(session.Spec.AgentRef), &agent, refusal{http.StatusForbidden, "the agent of the session is gone"}); err != nil {
		return call{}, err
	}
	unlinked := refusal{http.StatusNotFound, "no such MCP server"}
	if _, ok := serverRef(&agent, name); !ok {
		return call{}, unlinked
	}
	c := call{claims: claims, agent: agent.Name, server: &v1alpha1.AgentMcpServer{}}
	return c, get(name, c.server, unlinked)
}

func serverRef(a *v1alpha1.Agent, name string) (v1alpha1.McpServerRef, bool) {
	i := slices.IndexFunc(a.Spec.McpServerRefs, func(r v1alpha1.McpServerRef) bool { return string(r.Name) == name })
	if i < 0 {
		return v1alpha1.McpServerRef{}, false
	}
	return a.Spec.McpServerRefs[i], true
}

// policy reads the Agent anew, so a changed list applies at once.
func (g *Gateway) policy(ctx context.Context, c call) (policy, error) {
	ns := c.claims.Namespace
	var agent v1alpha1.Agent
	if err := g.kube.Get(ctx, types.NamespacedName{Namespace: ns, Name: c.agent}, &agent); err != nil {
		return policy{}, fmt.Errorf("reading the agent: %w", err)
	}
	ref, ok := serverRef(&agent, c.server.Name)
	if !ok {
		return policy{}, refusal{http.StatusNotFound, "no such MCP server"}
	}
	var overrides []v1alpha1.McpToolOverrideSpec
	for _, name := range agent.Spec.McpToolOverrideRefs {
		var o v1alpha1.AgentMcpServerToolOverride
		err := g.kube.Get(ctx, types.NamespacedName{Namespace: ns, Name: string(name)}, &o)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return policy{}, fmt.Errorf("reading an override: %w", err)
		}
		if string(o.Spec.McpServerRef) == c.server.Name {
			overrides = append(overrides, o.Spec)
		}
	}
	var server v1alpha1.AgentMcpServer
	if err := g.kube.Get(ctx, types.NamespacedName{Namespace: ns, Name: c.server.Name}, &server); err != nil {
		return policy{}, fmt.Errorf("reading the server: %w", err)
	}
	known := server.Status.Tools
	if known == nil && server.Status.LastDiscovered != nil {
		known = []string{}
	}
	return newPolicy(ref, overrides, known), nil
}

// ServeHTTP serves Path plus a server name. Nothing is cleaned or redirected: any other path is
// not found.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A call may take any time; each write sets a deadline of its own, and the next request of
	// the connection must not inherit it.
	setDeadline(w, time.Time{})
	name, ok := strings.CutPrefix(r.URL.EscapedPath(), Path)
	if !ok || name == "" || strings.ContainsAny(name, "/%") || r.URL.RawQuery != "" || r.URL.ForceQuery {
		g.refuse(w, r, "", http.StatusNotFound, nil, codeRequest, "not found")
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodGet && r.Method != http.MethodDelete {
		w.Header().Set("Allow", "GET, POST, DELETE")
		g.refuse(w, r, "", http.StatusMethodNotAllowed, nil, codeRequest, "method not allowed")
		return
	}
	c, err := g.authenticate(r, name)
	if err != nil {
		var no refusal
		if !errors.As(err, &no) {
			slog.Error("authentication failed", "err", err)
			no = refusal{http.StatusServiceUnavailable, "the gateway cannot check the request"}
		}
		g.refuse(w, r, "", no.status, nil, codeRequest, no.text)
		return
	}
	if r.Method == http.MethodPost {
		g.post(w, r, c)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		select {
		case <-g.closing:
			cancel()
		case <-ctx.Done():
		}
	}()
	g.forward(ctx, w, r, c, exchange{header: protocolHeaders(r.Header), method: r.Method})
}

// exchange is what goes to the server for one request.
type exchange struct {
	method string
	header http.Header
	body   []byte
	rpc    string // the JSON-RPC method, empty on GET, DELETE and for answers of the agent
	id     any
	tool   string // the server tool of a tools/call
	asked  string // and the name the agent gave it
	// check runs right before the request is sent.
	check func() error
}

// protocolHeaders are the headers of the agent a server gets.
func protocolHeaders(from http.Header) http.Header {
	out := http.Header{}
	for _, k := range []string{"Accept", versionHeader, sessionIDHeader, "Last-Event-Id"} {
		if v := from.Get(k); v != "" {
			out.Set(k, v)
		}
	}
	return out
}

// headerValue encodes a name for Mcp-Name, as MCP does for what a header cannot hold.
func headerValue(s string) string {
	plain := strings.TrimSpace(s) == s && !strings.HasPrefix(s, "=?base64?") &&
		!strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r > 0x7e })
	if plain {
		return s
	}
	return "=?base64?" + base64.StdEncoding.EncodeToString([]byte(s)) + "?="
}

// setDeadline of the writes of one response.
func setDeadline(w http.ResponseWriter, at time.Time) {
	if err := http.NewResponseController(w).SetWriteDeadline(at); err != nil && !errors.Is(err, http.ErrNotSupported) {
		slog.Debug("the client is gone", "err", err)
	}
}

// write sends the status and the body of an answer that is not a stream.
func write(w http.ResponseWriter, status int, body []byte) {
	setDeadline(w, time.Now().Add(clientTimeout))
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		slog.Debug("the client is gone", "err", err)
	}
}

// rejected refuses a message that was read: a request gets the error as its answer.
func (g *Gateway) rejected(w http.ResponseWriter, r *http.Request, method string, id any, code int, text string) {
	status := http.StatusOK
	if id == nil {
		status = http.StatusBadRequest
	}
	g.refuse(w, r, method, status, id, code, text)
}

func (g *Gateway) post(w http.ResponseWriter, r *http.Request, c call) {
	if r.Header.Get("Content-Encoding") != "" {
		g.refuse(w, r, "", http.StatusUnsupportedMediaType, nil, codeRequest, "no Content-Encoding")
		return
	}
	memory := g.share()
	defer memory.release()
	data, err := memory.read(r.Context(), http.MaxBytesReader(w, r.Body, maxRequest))
	if err == nil {
		err = memory.decoding(r.Context(), data)
	}
	if errors.Is(err, errBusy) {
		g.refuse(w, r, "", http.StatusServiceUnavailable, nil, codeInternal, err.Error())
		return
	}
	if err != nil {
		status := http.StatusBadRequest
		if _, large := errors.AsType[*http.MaxBytesError](err); large {
			status = http.StatusRequestEntityTooLarge
		}
		g.refuse(w, r, "", status, nil, codeRequest, "the body cannot be read")
		return
	}
	m, err := parseRequest(data)
	if err != nil {
		g.refuse(w, r, "", http.StatusBadRequest, m.id, codeParse, err.Error())
		return
	}
	x := exchange{method: http.MethodPost, header: protocolHeaders(r.Header), rpc: m.method, id: m.id}
	x.header.Set("Content-Type", "application/json")
	if x.header.Get("Accept") == "" {
		x.header.Set("Accept", "application/json, text/event-stream")
	}
	if m.method != "" {
		known := notificationMethods[m.method]
		if m.id != nil {
			known = requestMethods[m.method]
		}
		if !known {
			g.rejected(w, r, "other", m.id, codeMethod, "the gateway does not forward this method")
			return
		}
		x.header.Set("Mcp-Method", m.method)
	}
	var name string
	switch m.method {
	case methodToolsList:
		err = onlyKeys(m.params, "cursor", "_meta")
	case methodToolsCall:
		if err = onlyKeys(m.params, "name", "arguments", "_meta", "task", "inputResponses", "requestState"); err == nil {
			name, err = spelled(m.params, "name")
		}
	case "prompts/get":
		name, err = spelled(m.params, "name")
	case "resources/read":
		name, err = spelled(m.params, "uri")
	}
	if err != nil {
		g.rejected(w, r, m.method, m.id, codeParams, err.Error())
		return
	}
	if m.method == methodToolsCall {
		p, err := g.policy(r.Context(), c)
		if err != nil {
			slog.Error("reading the tool lists failed", "err", err)
			g.rejected(w, r, m.method, m.id, codeInternal, "the gateway cannot check the call")
			return
		}
		tool, ok := p.call(name)
		if !ok {
			g.logCall(c, name, "refused")
			g.rejected(w, r, m.method, m.id, codeParams, "tool not allowed: "+name)
			return
		}
		asked := name
		m.params["name"], name, x.tool, x.asked = tool, tool, tool, asked
		// A login can take long, and the lists may change meanwhile.
		x.check = func() error {
			p, err := g.policy(r.Context(), c)
			if err != nil {
				return err
			}
			if now, ok := p.call(asked); !ok || now != tool {
				return errNotAllowed
			}
			return nil
		}
		// A tool with x-mcp-header mirrors arguments into these.
		for k, v := range r.Header {
			if strings.HasPrefix(k, "Mcp-Param-") {
				x.header[k] = v
			}
		}
	}
	if name != "" {
		x.header.Set("Mcp-Name", headerValue(name))
	}
	if x.body, err = encode(m.body); err != nil {
		g.refuse(w, r, m.method, http.StatusBadRequest, m.id, codeParse, err.Error())
		return
	}
	// Nothing is held while the server is waited for.
	memory.release()
	g.forward(r.Context(), w, r, c, x)
}

func (g *Gateway) logCall(c call, tool, result string) {
	slog.Info("tool call", "namespace", c.claims.Namespace, "session", c.claims.Session, "run", c.claims.Run,
		"agent", c.agent, "server", c.server.Name, "tool", fmt.Sprintf("%.128s", tool), "result", result)
}

func (g *Gateway) count(method, result string) { g.Requests.WithLabelValues(method, result).Inc() }

// errorMessage is a JSON-RPC error of the gateway.
func errorMessage(id any, code int, text string) []byte {
	b, _ := json.Marshal(map[string]any{ // a string, a number, or nil always marshal
		"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": text},
	})
	return b
}

func (g *Gateway) refuse(w http.ResponseWriter, r *http.Request, method string, status int, id any, code int, text string) {
	if method == "" {
		method = r.Method
		if !slices.Contains([]string{http.MethodGet, http.MethodPost, http.MethodDelete}, method) {
			method = "other"
		}
	}
	g.count(method, "refused")
	w.Header().Set("Content-Type", "application/json")
	write(w, status, errorMessage(id, code, text))
}

// forward sends x and relays the answer. Only what the gateway could read and filter reaches the
// agent.
func (g *Gateway) forward(ctx context.Context, w http.ResponseWriter, r *http.Request, c call, x exchange) {
	method := x.rpc
	if method == "" {
		method = x.method
	}
	result := "ok"
	defer func() {
		g.count(method, result)
		if x.tool != "" {
			g.logCall(c, x.tool, result)
		}
	}()
	fail := func(status int, text string) {
		result = "failed"
		// A request gets the error as its answer; anything else has only the status.
		if x.rpc != "" && x.id != nil {
			status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		write(w, status, errorMessage(x.id, codeInternal, text))
	}
	resp, err := g.send(ctx, c.server, x.method, x.header, x.body, x.check)
	if errors.Is(err, errNotAllowed) {
		result = "refused"
		write(w, http.StatusOK, errorMessage(x.id, codeParams, "tool not allowed: "+x.asked))
		return
	}
	if err != nil {
		slog.Warn("no answer", "namespace", c.claims.Namespace, "server", c.server.Name, "err", err)
		text := "the MCP server cannot be reached"
		// The details of a failed login stay in the log: they name Secrets.
		if _, login := errors.AsType[loginError](err); login {
			text = errLogin
		} else if errors.Is(err, errPlainLogin) {
			text = errPlainLogin.Error()
		}
		fail(http.StatusBadGateway, text)
		return
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			slog.Debug("closing the answer failed", "err", transportError(err))
		}
	}()
	switch status := resp.StatusCode; {
	case status >= 300 && status < 400:
		fail(http.StatusBadGateway, "the MCP server redirects")
		return
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusProxyAuthRequired:
		// Passed on, it would send the agent looking for a login of its own.
		fail(http.StatusBadGateway, "the MCP server refuses the gateway")
		return
	}
	if e := resp.Header.Get("Content-Encoding"); e != "" && e != "identity" {
		fail(http.StatusBadGateway, errAnswer.Error())
		return
	}
	for _, k := range []string{sessionIDHeader, versionHeader} {
		if v := resp.Header.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	current := func() (policy, error) { return g.policy(ctx, c) }
	listing := x.rpc == methodToolsList
	good := resp.StatusCode >= 200 && resp.StatusCode < 300
	if !good {
		result = "failed"
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")) // unknown types are handled below
	if good && mediaType == "text/event-stream" {
		result = g.stream(ctx, w, resp, x, listing, current)
		return
	}
	memory := g.share()
	defer memory.release()
	data, err := memory.read(ctx, io.LimitReader(resp.Body, maxAnswer+1))
	if errors.Is(err, errBusy) {
		fail(http.StatusServiceUnavailable, errBusy.Error())
		return
	}
	if err != nil || len(data) > maxAnswer {
		fail(http.StatusBadGateway, errAnswer.Error())
		return
	}
	if len(data) == 0 {
		write(w, resp.StatusCode, nil)
		return
	}
	var body []byte
	if mediaType == "application/json" {
		if err := memory.decoding(ctx, data); err != nil {
			fail(http.StatusServiceUnavailable, err.Error())
			return
		}
		m, err := filterAnswer(data, listing && good, current)
		if err == nil {
			if result == "ok" {
				result = outcome(m)
			}
			body, err = encode(m)
		}
		if errors.Is(err, errTooMany) && good {
			fail(http.StatusBadGateway, errTooMany.Error())
			return
		}
		if err != nil && good {
			fail(http.StatusBadGateway, errAnswer.Error())
			return
		}
	} else if good {
		fail(http.StatusBadGateway, errAnswer.Error())
		return
	}
	memory.release()
	// An error status keeps its meaning, such as 404 for a session the server no longer has.
	if body != nil {
		w.Header().Set("Content-Type", "application/json")
	}
	write(w, resp.StatusCode, body)
}

// outcome of an answer, for the log.
func outcome(m map[string]any) string {
	if _, ok := m["error"]; ok {
		return "error"
	}
	if r, ok := m["result"].(map[string]any); ok && r["isError"] == true {
		return "error"
	}
	return "ok"
}

// stream relays an event stream, flushing each event.
func (g *Gateway) stream(ctx context.Context, w http.ResponseWriter, resp *http.Response, x exchange, listing bool, current func() (policy, error)) string {
	out := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	setDeadline(w, time.Now().Add(clientTimeout))
	w.WriteHeader(resp.StatusCode)
	send := func(text string) error {
		setDeadline(w, time.Now().Add(clientTimeout))
		if _, err := io.WriteString(w, text); err != nil {
			return fmt.Errorf("writing an event: %w", err)
		}
		return out.Flush()
	}
	result := "ok"
	memory := g.share()
	defer memory.release()
	if err := send(""); err != nil {
		return "failed"
	}
	err := readEvents(resp.Body, func(e event) error {
		if e.comment || e.data == "" {
			return send(e.text())
		}
		if e.name != "" && e.name != "message" {
			return nil
		}
		raw := []byte(e.data)
		var m map[string]any
		err := memory.take(ctx, 2*len(raw))
		if err == nil {
			err = memory.decoding(ctx, raw)
		}
		if err == nil {
			m, err = filterAnswer(raw, false, current)
		}
		// Only the answer to the tools/list itself must hold a list: requests and notifications
		// of the server come first on the same stream.
		if err == nil && listing && m["method"] == nil {
			if _, failed := m["error"]; !failed {
				if r, ok := m["result"].(map[string]any); !ok || r["tools"] == nil {
					err = errAnswer
				}
			}
		}
		var data []byte
		if err == nil {
			data, err = encode(m)
		}
		memory.release()
		if err != nil {
			slog.Warn("event dropped", "err", err)
			// A request whose answer may be the message that is left out gets an error.
			why := errAnswer
			if errors.Is(err, errBusy) || errors.Is(err, errTooMany) {
				why = err
			}
			if !listing && (x.id == nil || why == errAnswer) {
				return nil
			}
			result = "failed"
			e.data = string(errorMessage(x.id, codeInternal, why.Error()))
			if err := send(e.text()); err != nil {
				return err
			}
			return errAnswer
		}
		if m["method"] == nil && result == "ok" {
			result = outcome(m)
		}
		e.data = string(data)
		return send(e.text())
	})
	if err != nil {
		slog.Debug("the stream ended", "err", transportError(err))
		if !errors.Is(err, errAnswer) && !errors.Is(err, context.Canceled) {
			result = "failed"
		}
	}
	return result
}
