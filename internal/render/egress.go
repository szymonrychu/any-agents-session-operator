package render

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// rule is one EgressRule with its defaults. nil methods or paths mean all.
type rule struct {
	origin  string
	host    string
	port    int32
	scheme  string
	methods []string
	paths   []string
	inject  *v1alpha1.Header
	// anyHTTP lets the credential go over plain http to a host outside the cluster: a login
	// endpoint often has no certificate.
	anyHTTP bool
}

func (r rule) dest() string { return net.JoinHostPort(r.host, strconv.Itoa(int(r.port))) }

type egressSet struct {
	allow []rule
	// creds are the distinct Secret keys the sidecar reads; its index names the volume.
	creds []v1alpha1.SecretKeyRef
}

func credPath(i int) string { return "/creds/cred-" + strconv.Itoa(i) }

const credFile = "token"

func toRule(origin string, r v1alpha1.EgressRule) rule {
	out := rule{origin: origin, host: r.Host, port: r.Port, scheme: r.Scheme, inject: r.Inject}
	if out.scheme == "" {
		out.scheme = "https"
	}
	if out.port == 0 {
		out.port = 443
	}
	for _, m := range r.Methods {
		out.methods = append(out.methods, string(m))
	}
	for _, p := range r.Paths {
		out.paths = append(out.paths, string(p))
	}
	return out
}

// destination returns the rule that reaches raw, the URL in the field of origin. secret says
// that a credential goes there, which over plain http only a Service of the cluster may get.
func destination(origin, field, raw string, secret bool) (rule, error) {
	fail := func(why string) (rule, error) {
		return rule{}, fmt.Errorf("%s: %s: %s", origin, field, why)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fail("must be a plain http or https URL")
	}
	host := u.Hostname()
	if net.ParseIP(host) != nil || host == "" || host != strings.ToLower(host) || strings.ContainsAny(host, "*?[") {
		return fail("the host must be a lower case DNS name")
	}
	port := 443
	if u.Scheme == "http" {
		port = 80
	}
	if p := u.Port(); p != "" {
		if port, err = strconv.Atoi(p); err != nil || port < 1 || port > 65535 {
			return fail("bad port")
		}
	}
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	if strings.ContainsAny(path, `*?[\%`) {
		return fail("the path must not hold pattern or escaped characters")
	}
	if _, err := McpHost(host); err != nil {
		return fail(err.Error())
	}
	if secret && u.Scheme == "http" && !inCluster(host) {
		return rule{}, fmt.Errorf("%s: a credential goes over http only to a Service of the cluster, not to %s", origin, host)
	}
	return rule{origin: origin, host: host, port: int32(port), scheme: u.Scheme, paths: []string{path}}, nil
}

var mcpHostName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)+$`)

// McpHost is the one rule for the hosts of MCP servers and their token endpoints, here and in
// the gateway. It returns the namespace of a Service, or nothing for any other DNS name.
func McpHost(host string) (string, error) {
	// A name of one label or an IP address would reach places no namespace list covers.
	if !mcpHostName.MatchString(host) || net.ParseIP(host) != nil {
		return "", errors.New("the host must be a lower case DNS name with a dot")
	}
	if inCluster(host) {
		parts := strings.Split(strings.TrimSuffix(host, ".cluster.local"), ".")
		if len(parts) != 3 {
			return "", errors.New("want <service>.<namespace>.svc")
		}
		return parts[1], nil
	}
	if strings.HasSuffix(host, ".cluster.local") {
		return "", errors.New("want <service>.<namespace>.svc")
	}
	return "", nil
}

// ValidateMcpServer reports a server the gateway could not be asked to reach.
func ValidateMcpServer(s *v1alpha1.AgentMcpServer) error {
	secret := s.Spec.Auth != nil || slices.ContainsFunc(s.Spec.Headers, func(h v1alpha1.McpHeader) bool { return h.SecretRef != nil })
	_, err := destination("agentmcpserver "+s.Name, "spec.url", s.Spec.URL, secret)
	return err
}

// DeniedCIDRs are addresses no destination of a session may resolve to, neither through the
// sidecar nor through the MCP gateway: loopback, link-local, unspecified and cloud metadata.
var DeniedCIDRs = []string{"0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "::/128", "::1/128",
	"fe80::/10", "fd00:ec2::254/128", "fd20:ce::254/128"}

// ValidateEgress reports rules of one object that cannot be enforced.
func ValidateEgress(e *v1alpha1.AgentHttpEgress) error {
	_, err := compileEgress([]*v1alpha1.AgentHttpEgress{e})
	return err
}

// compileEgress merges every rule and takes the denied requests out of the allowed ones,
// because the allowlist of iron-proxy can only allow.
func compileEgress(egresses []*v1alpha1.AgentHttpEgress, operator ...rule) (egressSet, error) {
	var allow, deny []rule
	for _, e := range egresses {
		for i, r := range e.Spec.Rules {
			origin := fmt.Sprintf("agenthttpegress %s: spec.rules[%d]", e.Name, i)
			switch {
			case r.Action != v1alpha1.Deny:
				allow = append(allow, toRule(origin, r))
			case r.Inject != nil:
				return egressSet{}, fmt.Errorf("%s: a Deny rule cannot inject", origin)
			default:
				deny = append(deny, toRule(origin, r))
			}
		}
	}
	allow = append(allow, operator...)

	var set egressSet
	for _, a := range allow {
		pieces := []rule{a}
		for _, d := range deny {
			if d.host != a.host || d.port != a.port {
				continue
			}
			var next []rule
			for _, p := range pieces {
				left, err := subtract(p, d)
				if err != nil {
					return egressSet{}, fmt.Errorf("%s: cannot take the Deny of %s out of this Allow of %s: %w",
						a.origin, d.origin, a.dest(), err)
				}
				next = append(next, left...)
			}
			pieces = next
		}
		set.allow = append(set.allow, pieces...)
	}
	for i, a := range set.allow {
		if a.inject == nil {
			continue
		}
		if a.scheme == "http" && !a.anyHTTP && !inCluster(a.host) {
			return egressSet{}, fmt.Errorf("%s: a credential goes over http only to a Service of the cluster, not to %s", a.origin, a.host)
		}
		if !slices.Contains(set.creds, a.inject.SecretKeyRef) {
			set.creds = append(set.creds, a.inject.SecretKeyRef)
		}
		for _, b := range set.allow[:i] {
			if b.inject != nil && a.dest() == b.dest() && strings.EqualFold(a.inject.Name, b.inject.Name) &&
				(a.inject.SecretKeyRef != b.inject.SecretKeyRef || a.inject.Prefix != b.inject.Prefix) &&
				methodsOverlap(a.methods, b.methods) && pathsOverlap(a.paths, b.paths) {
				return egressSet{}, fmt.Errorf("%s: injects header %s on %s like %s does, with another value",
					a.origin, a.inject.Name, a.dest(), b.origin)
			}
		}
	}
	return set, nil
}

// subtract returns what is left of allow without the requests of deny.
func subtract(allow, deny rule) ([]rule, error) {
	if !pathsOverlap(allow.paths, deny.paths) {
		return []rule{allow}, nil
	}
	var out []rule
	hit := allow
	if deny.methods != nil {
		if allow.methods == nil {
			return nil, errors.New("list the methods of the Allow rule")
		}
		rest := allow
		rest.methods, hit.methods = nil, nil
		for _, m := range allow.methods {
			if slices.Contains(deny.methods, m) {
				hit.methods = append(hit.methods, m)
			} else {
				rest.methods = append(rest.methods, m)
			}
		}
		if hit.methods == nil {
			return []rule{allow}, nil
		}
		if rest.methods != nil {
			out = append(out, rest)
		}
	}
	if deny.paths == nil || slices.Contains(deny.paths, "/*") {
		return out, nil
	}
	if allow.paths == nil {
		return nil, errors.New("list the paths of the Allow rule")
	}
	var left []string
	for _, p := range allow.paths {
		switch {
		case slices.ContainsFunc(deny.paths, func(d string) bool { return covers(d, p) }):
		case slices.ContainsFunc(deny.paths, func(d string) bool { return covers(p, d) }):
			return nil, fmt.Errorf("path %s is only partly denied", p)
		default:
			left = append(left, p)
		}
	}
	if left != nil {
		hit.paths = left
		out = append(out, hit)
	}
	return out, nil
}

// covers reports whether every request path of inner matches outer, as iron-proxy matches them.
func covers(outer, inner string) bool {
	base, prefix := strings.CutSuffix(outer, "/*")
	if !prefix {
		return outer == inner
	}
	in := strings.TrimSuffix(inner, "/*")
	return in == base || strings.HasPrefix(in, base+"/")
}

func pathsOverlap(a, b []string) bool {
	if a == nil || b == nil {
		return true
	}
	for _, x := range a {
		for _, y := range b {
			if covers(x, y) || covers(y, x) {
				return true
			}
		}
	}
	return false
}

func methodsOverlap(a, b []string) bool {
	return a == nil || b == nil || slices.ContainsFunc(a, func(m string) bool { return slices.Contains(b, m) })
}

type ironRule struct {
	Host       string   `json:"host"`
	Methods    []string `json:"methods,omitempty"`
	Paths      []string `json:"paths,omitempty"`
	Ports      []int32  `json:"ports"`
	RequireTLS bool     `json:"require_tls,omitempty"`
}

type ironSecret struct {
	Source map[string]string `json:"source"`
	Inject map[string]string `json:"inject"`
	Rules  []ironRule        `json:"rules"`
}

func (s egressSet) proxyConfig() (string, error) {
	allow := []ironRule{}
	seen := map[string]bool{}
	secrets := []*ironSecret{}
	byValue := map[string]*ironSecret{}
	for _, r := range s.allow {
		if !seen[r.dest()] {
			seen[r.dest()] = true
			allow = append(allow, ironRule{Host: r.host, Methods: []string{"CONNECT"}, Ports: []int32{r.port}})
		}
		match := ironRule{Host: r.host, Methods: r.methods, Paths: r.paths, Ports: []int32{r.port}}
		allow = append(allow, match)
		if r.inject == nil {
			continue
		}
		cred := slices.Index(s.creds, r.inject.SecretKeyRef)
		key := strconv.Itoa(cred) + "\n" + r.inject.Name + "\n" + r.inject.Prefix
		entry := byValue[key]
		if entry == nil {
			entry = &ironSecret{
				Source: map[string]string{"type": "file", "path": credPath(cred) + "/" + credFile},
				Inject: map[string]string{"header": r.inject.Name, "formatter": r.inject.Prefix + "{{ .Value }}"},
			}
			byValue[key] = entry
			secrets = append(secrets, entry)
		}
		match.RequireTLS = r.scheme == "https"
		entry.Rules = append(entry.Rules, match)
	}
	raw, err := yaml.Marshal(map[string]any{
		"dns": map[string]any{"enabled": false},
		"proxy": map[string]any{
			"http_listen":                      "127.0.0.1:18080",
			"https_listen":                     "127.0.0.1:18443",
			"tunnel_listen":                    "127.0.0.1:" + strconv.Itoa(tunnelPort),
			"upstream_response_header_timeout": "10m",
			// Neither transform reads bodies, so larger ones are streamed, not cut.
			"max_request_body_bytes": 67108864,
			// Replaces the default list. Private ranges stay open for in-cluster services.
			"upstream_deny_cidrs": DeniedCIDRs,
		},
		"tls":     map[string]any{"mode": "mitm", "ca_cert": caDir + "/ca.crt", "ca_key": caDir + "/ca.key"},
		"metrics": map[string]any{"listen": "127.0.0.1:9090"},
		"transforms": []any{
			map[string]any{"name": "allowlist", "config": map[string]any{"rules": allow}},
			map[string]any{"name": "secrets", "config": map[string]any{"secrets": secrets}},
		},
		"log": map[string]any{"level": "info"},
	})
	return string(raw), err
}
