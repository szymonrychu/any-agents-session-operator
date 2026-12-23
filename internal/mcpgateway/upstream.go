package mcpgateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

var errPlainLogin = errors.New("a credential goes over http only to a Service of the cluster, use https")

// hasCredential reports whether requests to s carry a secret.
func hasCredential(s *v1alpha1.AgentMcpServer) bool {
	return s.Spec.Auth != nil || slices.ContainsFunc(s.Spec.Headers, func(h v1alpha1.McpHeader) bool { return h.SecretRef != nil })
}

// serviceHost reports whether host names a Service of the cluster.
func serviceHost(host string) bool {
	namespace, err := render.McpHost(host)
	return err == nil && namespace != ""
}

var errAddress = errors.New("the address is not allowed")

// transportError stands for an error of net/http: those quote what the other side wrote, which
// may be the login it was sent.
func transportError(err error) error {
	var network net.Error
	var certificate *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	var operation *net.OpError
	switch {
	case errors.Is(err, errAddress):
		return errAddress
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.As(err, &network) && network.Timeout():
		return errors.New("timed out")
	case errors.As(err, &certificate), errors.As(err, &record), errors.As(err, &alert):
		return errors.New("the TLS handshake failed")
	case errors.As(err, &operation) && operation.Op == "dial":
		return errors.New("cannot connect")
	}
	return errors.New("no usable HTTP answer")
}

var (
	neverDenied = prefixes(render.DeniedCIDRs)
	// embedding are the ranges whose addresses carry an IPv4 address in their last four bytes:
	// IPv4-compatible, IPv4-translated and NAT64.
	embedding = prefixes([]string{"::/96", "::ffff:0:0:0/96", "64:ff9b::/96"})
)

func prefixes(cidrs []string) []netip.Prefix {
	out := make([]netip.Prefix, len(cidrs))
	for i, c := range cidrs {
		out[i] = netip.MustParsePrefix(c)
	}
	return out
}

func within(ranges []netip.Prefix, ip netip.Addr) bool {
	return slices.ContainsFunc(ranges, func(p netip.Prefix) bool { return p.Contains(ip) })
}

// checkAddress refuses the addresses no server is at, and for a host that is no Service the
// denied ranges too. An IPv6 address that stands for an IPv4 one is checked as both.
func checkAddress(address string, service bool, denied []netip.Prefix) error {
	at, err := netip.ParseAddrPort(address)
	if err != nil {
		return errAddress
	}
	ip := at.Addr().Unmap().WithZone("")
	as := []netip.Addr{ip}
	if within(embedding, ip) {
		b := ip.As16()
		as = append(as, netip.AddrFrom4([4]byte(b[12:])))
	}
	for _, ip := range as {
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsUnspecified() ||
			within(neverDenied, ip) || (!service && within(denied, ip)) {
			return errAddress
		}
	}
	return nil
}

// serverURL is the address of a server.
func serverURL(s *v1alpha1.AgentMcpServer, namespaces map[string]bool) (string, error) {
	u, err := url.Parse(s.Spec.URL)
	if err != nil || u.RawQuery != "" {
		return "", errors.New("spec.url must be a plain http or https URL")
	}
	if err := checkURL(u, namespaces, hasCredential(s)); err != nil {
		return "", fmt.Errorf("spec.url: %w", err)
	}
	return u.String(), nil
}

// checkURL refuses the addresses the gateway does not call. A Service must be in one of
// namespaces; nil allows all.
func checkURL(u *url.URL, namespaces map[string]bool, credential bool) error {
	if (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" {
		return errors.New("must be a plain http or https URL")
	}
	namespace, err := render.McpHost(u.Hostname())
	switch {
	case err != nil:
		return err
	case namespace != "" && namespaces != nil && !namespaces[namespace]:
		return fmt.Errorf("namespace %s is not listed in serviceNamespaces", namespace)
	case namespace == "" && u.Scheme == "http" && credential:
		return errPlainLogin
	}
	return nil
}

// newTransport checks every address it connects to after the name is resolved, so no other
// answer of a DNS server can differ from the one checked.
func newTransport(denied []netip.Prefix) *http.Transport {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		DisableCompression: true, IdleConnTimeout: 90 * time.Second, MaxResponseHeaderBytes: 64 << 10,
		TLSHandshakeTimeout: 10 * time.Second, ForceAttemptHTTP2: true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			// A rooted name is not tried in the search domains of the pod, so a short name cannot
			// reach a Service of a namespace that is not listed.
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("address: %w", err)
			}
			service := serviceHost(host)
			if !service && net.ParseIP(host) == nil {
				address = net.JoinHostPort(host+".", port)
			}
			checked := *dialer
			checked.Control = func(_, address string, _ syscall.RawConn) error { return checkAddress(address, service, denied) }
			return checked.DialContext(ctx, network, address)
		},
	}
}

// sentBody lets go of its bytes once they are read.
type sentBody struct{ rest []byte }

func (b *sentBody) Read(p []byte) (int, error) {
	if len(b.rest) == 0 {
		b.rest = nil
		return 0, io.EOF
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

func (b *sentBody) Close() error { return nil }

// send sends one HTTP request to a server, with its static headers and its login. header holds
// the headers of the MCP protocol. Redirects are not followed. A 401 is the only answer after
// which a request is sent again: the server has not run it. check, when given, may stop either.
func (g *Gateway) send(ctx context.Context, s *v1alpha1.AgentMcpServer, method string, header http.Header, body []byte,
	check func() error) (*http.Response, error) {
	address, err := serverURL(s, g.serviceNamespaces)
	if err != nil {
		return nil, err
	}
	login, err := g.logins.headers(ctx, s, nil)
	if err != nil {
		return nil, err
	}
	if check != nil {
		if err := check(); err != nil {
			return nil, err
		}
	}
	resp, err := g.sendOnce(ctx, s, method, address, header, login, body)
	if err != nil || resp.StatusCode != http.StatusUnauthorized || len(login) == 0 {
		return resp, err
	}
	fresh, err := g.logins.headers(ctx, s, login)
	if err != nil {
		slog.Warn("no new login after a 401", "namespace", s.Namespace, "server", s.Name, "err", err)
		return resp, nil
	}
	if maps.EqualFunc(fresh, login, slices.Equal[[]string]) {
		return resp, nil
	}
	if err := resp.Body.Close(); err != nil {
		slog.Debug("closing the answer failed", "err", transportError(err))
	}
	if check != nil {
		if err := check(); err != nil {
			return nil, err
		}
	}
	return g.sendOnce(ctx, s, method, address, header, fresh, body)
}

func (g *Gateway) sendOnce(ctx context.Context, s *v1alpha1.AgentMcpServer, method, address string,
	header, login http.Header, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, address, nil)
	if err != nil {
		return nil, fmt.Errorf("request to the MCP server: %w", err)
	}
	// net/http keeps a request until its answer is read, so the body is dropped from it once the
	// answer headers are there.
	held := &struct{ body []byte }{body}
	defer func() { held.body = nil }()
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
		req.GetBody = func() (io.ReadCloser, error) { return &sentBody{rest: held.body}, nil }
		req.Body = &sentBody{rest: body}
	}
	for _, h := range s.Spec.Headers {
		if h.SecretRef == nil {
			req.Header.Set(h.Name, h.Value)
		}
	}
	for k, v := range login {
		req.Header[http.CanonicalHeaderKey(k)] = v
	}
	for k, v := range header {
		// A configured header wins over one that mirrors an argument of the agent.
		if strings.HasPrefix(k, "Mcp-Param-") && req.Header[k] != nil {
			continue
		}
		req.Header[http.CanonicalHeaderKey(k)] = v
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the MCP server does not answer: %w", transportError(err))
	}
	return resp, nil
}
