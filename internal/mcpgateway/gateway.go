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
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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
	// The pools are shared by all messages in the works; see budget.go.
	requests, answers, decoding *pool
	sessions                    sessions
	wait, finish                time.Duration
	client                      *http.Client
	// closing ends the streams a client keeps open for ever.
	closing   chan struct{}
	closeOnce sync.Once

	// Requests counts the requests by method and result.
	Requests *prometheus.CounterVec
	// PoolUsed is the used share of each memory pool.
	PoolUsed prometheus.Collector
}

// New returns a Gateway.
func New(o Options) *Gateway {
	g := &Gateway{
		kube: o.Client, direct: o.Direct, key: o.Key, closing: make(chan struct{}),
		requests: newPool(requestPool), answers: newPool(answerPool), decoding: newPool(decodePool),
		wait: budgetWait, finish: finishTimeout,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "aaso_mcp_gateway_requests_total", Help: "Requests of session pods.",
		}, []string{"method", "result"}),
	}
	g.PoolUsed = poolUsed{"requests": g.requests, "answers": g.answers, "decoding": g.decoding}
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
	if !claims.Live(&session) {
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
	leave, ok := g.sessions.add(&g.sessions.calls, c.claims.Namespace+"/"+c.claims.UID, 1, sessionCalls)
	if !ok {
		g.busy(w, r, "session_limit")
		return
	}
	defer leave()
	if r.Method == http.MethodPost {
		g.post(w, r, c)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	// Only a GET is a stream that may stay open for ever; a DELETE in flight finishes.
	if r.Method == http.MethodGet {
		go func() {
			select {
			case <-g.closing:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	g.forward(ctx, w, r, c, &exchange{header: protocolHeaders(r.Header), method: r.Method, sent: func() {}})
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
	// sent gives back what the body held, once the server answered or the call failed.
	sent func()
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

// busy refuses a request that was not sent to the server, so it is safe to repeat. result says
// which limit was reached: "busy" for a pool, "session_limit" for the Session's own.
func (g *Gateway) busy(w http.ResponseWriter, r *http.Request, result string) {
	g.count(methodLabel(r), result)
	writeError(w, http.StatusServiceUnavailable, nil, codeInternal, errBusy.Error())
}

func (g *Gateway) post(w http.ResponseWriter, r *http.Request, c call) {
	if r.Header.Get("Content-Encoding") != "" {
		g.refuse(w, r, "", http.StatusUnsupportedMediaType, nil, codeRequest, "no Content-Encoding")
		return
	}
	size := maxRequest
	if r.ContentLength >= 0 {
		size = int(min(r.ContentLength, maxRequest+1))
	}
	if size > maxRequest {
		g.refuse(w, r, "", http.StatusRequestEntityTooLarge, nil, codeRequest, "the body cannot be read")
		return
	}
	unhold, ok := g.sessions.add(&g.sessions.bytes, c.claims.Namespace+"/"+c.claims.UID, size, sessionRequests)
	if !ok {
		g.busy(w, r, "session_limit")
		return
	}
	defer unhold()
	release, err := g.requests.take(r.Context(), g.wait, size)
	if err != nil {
		g.busy(w, r, "busy")
		return
	}
	defer release()
	data, err := readSized(http.MaxBytesReader(w, r.Body, maxRequest), size)
	if err != nil {
		status := http.StatusBadRequest
		if _, large := errors.AsType[*http.MaxBytesError](err); large {
			status = http.StatusRequestEntityTooLarge
		}
		g.refuse(w, r, "", status, nil, codeRequest, "the body cannot be read")
		return
	}
	x, no := g.message(r, c, data)
	if no != nil {
		no(w)
		return
	}
	x.sent = func() {
		release()
		unhold()
	}
	g.forward(r.Context(), w, r, c, x)
}

// message reads the request of the agent and returns what goes to the server, or how to refuse
// it. The decode share is held only here, where nothing is waited for: a refusal is written after.
func (g *Gateway) message(r *http.Request, c call, data []byte) (*exchange, func(http.ResponseWriter)) {
	done, err := g.decoding.take(r.Context(), g.wait, decodeCost(data))
	if err != nil {
		return nil, func(w http.ResponseWriter) { g.busy(w, r, "busy") }
	}
	defer done()
	m, err := parseRequest(data)
	refuse := func(status int, method string, code int, text string) (*exchange, func(http.ResponseWriter)) {
		return nil, func(w http.ResponseWriter) { g.refuse(w, r, method, status, m.id, code, text) }
	}
	rejected := func(method string, code int, text string) (*exchange, func(http.ResponseWriter)) {
		return nil, func(w http.ResponseWriter) { g.rejected(w, r, method, m.id, code, text) }
	}
	if err != nil {
		return refuse(http.StatusBadRequest, "", codeParse, err.Error())
	}
	x := &exchange{method: http.MethodPost, header: protocolHeaders(r.Header), rpc: m.method, id: m.id}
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
			return rejected("other", codeMethod, "the gateway does not forward this method")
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
		return rejected(m.method, codeParams, err.Error())
	}
	if m.method == methodToolsCall {
		p, err := g.policy(r.Context(), c)
		if err != nil {
			slog.Error("reading the tool lists failed", "err", err)
			return rejected(m.method, codeInternal, "the gateway cannot check the call")
		}
		tool, ok := p.call(name)
		if !ok {
			g.logCall(c, name, "refused")
			return rejected(m.method, codeParams, "tool not allowed: "+name)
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
		return refuse(http.StatusBadRequest, m.method, codeParse, err.Error())
	}
	return x, nil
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
		method = methodLabel(r)
	}
	g.count(method, "refused")
	writeError(w, status, id, code, text)
}

// methodLabel is the HTTP method as a label of bounded values.
func methodLabel(r *http.Request) string {
	if !slices.Contains([]string{http.MethodGet, http.MethodPost, http.MethodDelete}, r.Method) {
		return "other"
	}
	return r.Method
}

func writeError(w http.ResponseWriter, status int, id any, code int, text string) {
	w.Header().Set("Content-Type", "application/json")
	write(w, status, errorMessage(id, code, text))
}

// mayHaveRun is added to the error of a tool call whose answer the gateway leaves out.
const mayHaveRun = "; the tool may already have run"

// forward sends x and relays the answer. Only what the gateway could read and filter reaches the
// agent.
func (g *Gateway) forward(ctx context.Context, w http.ResponseWriter, r *http.Request, c call, x *exchange) {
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
	dropped := func(why error) {
		text := why.Error()
		if x.tool != "" {
			text += mayHaveRun
		}
		fail(http.StatusBadGateway, text)
	}
	upstream, cancel := context.WithCancel(ctx)
	defer cancel()
	// Laid over the static headers and the login by send; only requests of agents pass here.
	if c.server.Spec.SessionHeaders {
		x.header.Set("X-Aaso-Namespace", c.claims.Namespace)
		x.header.Set("X-Aaso-Session", c.claims.Session)
		x.header.Set("X-Aaso-Session-Uid", c.claims.UID)
	}
	resp, err := g.send(upstream, c.server, x.method, x.header, x.body, x.check)
	x.body = nil
	x.sent()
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
		dropped(errAnswer)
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
		result = g.stream(ctx, cancel, w, resp, x, listing, current)
		return
	}
	size := maxAnswer + 1
	if resp.ContentLength >= 0 {
		size = int(min(resp.ContentLength, maxAnswer+1))
	}
	if size > maxAnswer && resp.ContentLength >= 0 {
		dropped(errAnswer)
		return
	}
	if size == 0 {
		write(w, resp.StatusCode, nil)
		return
	}
	// The request is sent: from here on the pools are waited for as long as the agent waits.
	release, err := g.answers.take(ctx, 0, size)
	if err != nil {
		dropped(err)
		return
	}
	// The share is kept while the body is written, which its deadline bounds.
	defer release()
	var slow atomic.Bool
	timer := time.AfterFunc(g.finish, func() {
		slow.Store(true)
		cancel()
	})
	data, err := readSized(io.LimitReader(resp.Body, maxAnswer+1), size)
	timer.Stop()
	switch {
	case slow.Load():
		dropped(errSlow)
		return
	case err != nil || len(data) > maxAnswer:
		dropped(errAnswer)
		return
	case len(data) == 0:
		write(w, resp.StatusCode, nil)
		return
	}
	var body []byte
	if mediaType == "application/json" {
		var said string
		body, said, err = g.answer(ctx, data, listing && good, current)
		if result == "ok" && err == nil {
			result = said
		}
	} else {
		err = errAnswer
	}
	if err != nil && good {
		if !errors.Is(err, errTooMany) && !errors.Is(err, errBusy) {
			err = errAnswer
		}
		dropped(err)
		return
	}
	// An error status keeps its meaning, such as 404 for a session the server no longer has.
	if body != nil {
		w.Header().Set("Content-Type", "application/json")
	}
	write(w, resp.StatusCode, body)
}

// answer filters and encodes one JSON message of a server, and tells its outcome. The decode
// share is held only here.
func (g *Gateway) answer(ctx context.Context, data []byte, listing bool, current func() (policy, error)) ([]byte, string, error) {
	done, err := g.decoding.take(ctx, 0, decodeCost(data))
	if err != nil {
		return nil, "", err
	}
	defer done()
	m, err := filterAnswer(data, listing, current)
	if err != nil {
		return nil, "", err
	}
	body, err := encode(m)
	return body, outcome(m), err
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

// stream relays an event stream, flushing each event. cancel ends the request to the server.
func (g *Gateway) stream(ctx context.Context, cancel context.CancelFunc, w http.ResponseWriter, resp *http.Response,
	x *exchange, listing bool, current func() (policy, error)) string {
	out := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	setDeadline(w, time.Now().Add(clientTimeout))
	w.WriteHeader(resp.StatusCode)
	send := func(e event) error {
		setDeadline(w, time.Now().Add(clientTimeout))
		if err := e.writeTo(w); err != nil {
			return fmt.Errorf("writing an event: %w", err)
		}
		return out.Flush()
	}
	result, answered := "ok", false
	// The answer to a request that the gateway leaves out is told as an error.
	leftOut := func(e event, why error) error {
		result, answered = "failed", true
		text := why.Error()
		if x.tool != "" {
			text += mayHaveRun
		}
		e.data, e.hasData = errorMessage(x.id, codeInternal, text), true
		return send(e)
	}
	setDeadline(w, time.Now().Add(clientTimeout))
	if err := out.Flush(); err != nil {
		return "failed"
	}
	var slow atomic.Bool
	var timer *time.Timer
	release := func() {}
	defer func() { release() }()
	h := hooks{
		// An idle stream stays open; an event that has begun has to end.
		begin: func() {
			timer = time.AfterFunc(g.finish, func() {
				slow.Store(true)
				cancel()
			})
		},
		end: func() { timer.Stop() },
		large: func() (err error) {
			release, err = g.answers.take(ctx, 0, maxEvent)
			return err
		},
		done: func() { release() },
	}
	err := readEvents(resp.Body, h, func(e event) error {
		if e.comment || len(e.data) == 0 {
			return send(e)
		}
		if e.name != "" && e.name != "message" {
			return nil
		}
		data, said, response, err := g.event(ctx, e.data, listing, current)
		if err != nil {
			slog.Warn("event dropped", "err", err)
			// An unreadable event of another request's stream may be anything but its answer.
			if x.id == nil || (!listing && !errors.Is(err, errBusy) && !errors.Is(err, errTooMany)) {
				return nil
			}
			if !errors.Is(err, errBusy) && !errors.Is(err, errTooMany) {
				err = errAnswer
			}
			if err := leftOut(e, err); err != nil {
				return err
			}
			return errAnswer
		}
		if response {
			answered = true
			if result == "ok" {
				result = said
			}
		}
		e.data = data
		return send(e)
	})
	if timer != nil {
		timer.Stop()
	}
	if err != nil {
		slog.Debug("the stream ended", "err", transportError(err))
		if slow.Load() {
			err = errSlow
		}
		// An answer the limits cut off is not left without one.
		if x.rpc != "" && x.id != nil && !answered && (errors.Is(err, errAnswer) || errors.Is(err, errSlow)) {
			if err := leftOut(event{}, err); err != nil {
				slog.Debug("the client is gone", "err", err)
			}
		}
		if !errors.Is(err, context.Canceled) {
			result = "failed"
		}
	}
	return result
}

// event filters and encodes the message of one event, and tells its outcome and whether it
// answers a request. The decode share is held only here.
func (g *Gateway) event(ctx context.Context, data []byte, listing bool, current func() (policy, error)) ([]byte, string, bool, error) {
	done, err := g.decoding.take(ctx, 0, decodeCost(data))
	if err != nil {
		return nil, "", false, err
	}
	defer done()
	m, err := filterAnswer(data, false, current)
	if err != nil {
		return nil, "", false, err
	}
	// Only the answer to the tools/list itself must hold a list: requests and notifications of
	// the server come first on the same stream.
	response := m["method"] == nil
	if listing && response {
		if _, failed := m["error"]; !failed {
			if r, ok := m["result"].(map[string]any); !ok || r["tools"] == nil {
				return nil, "", false, errAnswer
			}
		}
	}
	out, err := encode(m)
	return out, outcome(m), response, err
}
