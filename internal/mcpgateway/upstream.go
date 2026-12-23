package mcpgateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// Login gives the headers that log the gateway in to a server, secret values included.
type Login interface {
	Headers(ctx context.Context, server *v1alpha1.AgentMcpServer) (http.Header, error)
}

// errNoLogin is the refusal of a server that needs a login while the gateway has none.
var errNoLogin = errors.New("this MCP server needs a login, which the gateway does not support yet")

var errPlainLogin = errors.New("a credential goes over http only to a Service of the cluster, use https")

// hasCredential reports whether requests to s carry a secret.
func hasCredential(s *v1alpha1.AgentMcpServer) bool {
	return s.Spec.Auth != nil || slices.ContainsFunc(s.Spec.Headers, func(h v1alpha1.McpHeader) bool { return h.SecretRef != nil })
}

type noLogin struct{}

func (noLogin) Headers(_ context.Context, s *v1alpha1.AgentMcpServer) (http.Header, error) {
	if hasCredential(s) {
		return nil, errNoLogin
	}
	return http.Header{}, nil
}

var hostName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)+$`)

// serviceHost reports whether host names a Service of the cluster.
func serviceHost(host string) bool {
	return strings.HasSuffix(host, ".svc") || strings.HasSuffix(host, ".svc.cluster.local")
}

// serverURL is the address of a server. A Service must be in one of namespaces; nil allows all.
func serverURL(s *v1alpha1.AgentMcpServer, namespaces map[string]bool) (string, error) {
	u, err := url.Parse(s.Spec.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("spec.url must be a plain http or https URL")
	}
	host := u.Hostname()
	// A name of one label or an IP address would reach places no namespace list covers.
	if !hostName.MatchString(host) || net.ParseIP(host) != nil {
		return "", errors.New("spec.url: the host must be a lower case DNS name with a dot")
	}
	if serviceHost(host) {
		parts := strings.Split(strings.TrimSuffix(host, ".cluster.local"), ".")
		if len(parts) != 3 {
			return "", errors.New("spec.url: want <service>.<namespace>.svc")
		}
		if namespaces != nil && !namespaces[parts[1]] {
			return "", fmt.Errorf("spec.url: namespace %s is not listed in serviceNamespaces", parts[1])
		}
	} else if strings.HasSuffix(host, ".cluster.local") {
		return "", errors.New("spec.url: want <service>.<namespace>.svc")
	}
	if u.Scheme == "http" && !serviceHost(host) && hasCredential(s) {
		return "", errPlainLogin
	}
	return u.String(), nil
}

func newTransport() *http.Transport {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		DisableCompression: true, IdleConnTimeout: 90 * time.Second, MaxResponseHeaderBytes: 64 << 10,
		TLSHandshakeTimeout: 10 * time.Second, ForceAttemptHTTP2: true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			// A rooted name is not tried in the search domains of the pod, so a short name cannot
			// reach a Service of a namespace that is not listed.
			if host, port, err := net.SplitHostPort(address); err == nil && !serviceHost(host) {
				address = net.JoinHostPort(host+".", port)
			}
			return dialer.DialContext(ctx, network, address)
		},
	}
}

// send sends one HTTP request to a server, with its static headers and its login. header holds
// the headers of the MCP protocol. Redirects are not followed.
func (g *Gateway) send(ctx context.Context, s *v1alpha1.AgentMcpServer, method string, header http.Header, body []byte) (*http.Response, error) {
	address, err := serverURL(s, g.serviceNamespaces)
	if err != nil {
		return nil, err
	}
	login, err := g.login.Headers(ctx, s)
	if err != nil {
		return nil, err
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, reader)
	if err != nil {
		return nil, fmt.Errorf("request to the MCP server: %w", err)
	}
	for _, h := range s.Spec.Headers {
		if h.SecretRef == nil {
			req.Header.Set(h.Name, h.Value)
		}
	}
	for _, from := range []http.Header{header, login} {
		for k, v := range from {
			req.Header[http.CanonicalHeaderKey(k)] = v
		}
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the MCP server does not answer: %w", err)
	}
	return resp, nil
}
