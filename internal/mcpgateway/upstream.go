package mcpgateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

var errPlainLogin = errors.New("a credential goes over http only to a Service of the cluster, use https")

// hasCredential reports whether requests to s carry a secret.
func hasCredential(s *v1alpha1.AgentMcpServer) bool {
	return s.Spec.Auth != nil || slices.ContainsFunc(s.Spec.Headers, func(h v1alpha1.McpHeader) bool { return h.SecretRef != nil })
}

var hostName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)+$`)

// serviceHost reports whether host names a Service of the cluster.
func serviceHost(host string) bool {
	return strings.HasSuffix(host, ".svc") || strings.HasSuffix(host, ".svc.cluster.local")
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
	host := u.Hostname()
	// A name of one label or an IP address would reach places no namespace list covers.
	if !hostName.MatchString(host) || net.ParseIP(host) != nil {
		return errors.New("the host must be a lower case DNS name with a dot")
	}
	if serviceHost(host) {
		parts := strings.Split(strings.TrimSuffix(host, ".cluster.local"), ".")
		if len(parts) != 3 {
			return errors.New("want <service>.<namespace>.svc")
		}
		if namespaces != nil && !namespaces[parts[1]] {
			return fmt.Errorf("namespace %s is not listed in serviceNamespaces", parts[1])
		}
		return nil
	}
	if strings.HasSuffix(host, ".cluster.local") {
		return errors.New("want <service>.<namespace>.svc")
	}
	if u.Scheme == "http" && credential {
		return errPlainLogin
	}
	return nil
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
// the headers of the MCP protocol. Redirects are not followed. A 401 is the only answer after
// which a request is sent again: the server has not run it.
func (g *Gateway) send(ctx context.Context, s *v1alpha1.AgentMcpServer, method string, header http.Header, body []byte) (*http.Response, error) {
	address, err := serverURL(s, g.serviceNamespaces)
	if err != nil {
		return nil, err
	}
	login, err := g.logins.headers(ctx, s, nil)
	if err != nil {
		return nil, err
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
		slog.Debug("closing the answer failed", "err", err)
	}
	return g.sendOnce(ctx, s, method, address, header, fresh, body)
}

func (g *Gateway) sendOnce(ctx context.Context, s *v1alpha1.AgentMcpServer, method, address string,
	header, login http.Header, body []byte) (*http.Response, error) {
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
	for _, from := range []http.Header{login, header} {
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
