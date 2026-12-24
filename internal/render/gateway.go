package render

import (
	"errors"
	"maps"
	"net"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

// Gateway is a Service in the operator's namespace that runs reach with their key: the shared
// MCP gateway, or the chat port of the API.
type Gateway struct {
	Service string
	// Port of the Service and of its pods.
	Port int32
	// Key signs what a run shows it.
	Key []byte
}

// keyKey is the key of the run's key Secret.
const keyKey = "key"

// ChatOff is why a room cannot be used by an operator without a chat port.
const ChatOff = "the chat is off: set chat.enabled in the chart"

const chatPath = "/v1/chat/"

func serverPath(name string) string { return "/v1/servers/" + name }

func (in Input) serviceHost(g Gateway) string {
	return g.Service + "." + in.OperatorNamespace + ".svc.cluster.local"
}

func (in Input) serviceAddress(g Gateway) string {
	return net.JoinHostPort(in.serviceHost(g), strconv.Itoa(int(g.Port)))
}

// gateway returns what a run with MCP servers or rooms needs: the Secret with the key of the
// run, per destination the rule that opens its paths with the key injected, and the Service
// behind it for the policy. Without either there is none of it.
func (in *Input) gateway() (*corev1.Secret, []rule, error) {
	rooms := len(in.Session.Spec.ChatRefs) > 0
	if len(in.MCPServers) == 0 && !rooms {
		return nil, nil, nil
	}
	name := RunName(in.Session.Name, in.Session.UID, in.Run) + SuffixMCPKey
	services := map[string]Service{}
	var rules []rule
	var key []byte
	add := func(origin, component string, g Gateway, methods, paths []string) {
		r := rule{
			origin: origin, host: in.serviceHost(g), port: g.Port, scheme: "http", methods: methods, paths: paths,
			inject: &v1alpha1.Header{Name: "Authorization", Prefix: "Bearer ", SecretKeyRef: v1alpha1.SecretKeyRef{Name: name, Key: keyKey}},
		}
		selector := map[string]string{"app.kubernetes.io/component": component}
		maps.Copy(selector, in.OperatorLabels)
		services[ClusterHost{Host: r.host, Port: r.port}.Key()] = Service{
			Namespace: in.OperatorNamespace, Selector: selector, TargetPort: intstr.FromInt32(r.port),
		}
		rules, key = append(rules, r), g.Key
	}
	if len(in.MCPServers) > 0 {
		if in.Gateway.Service == "" || len(in.Gateway.Key) == 0 {
			return nil, nil, errors.New("mcpServerRefs: the operator has no MCP gateway")
		}
		var paths []string
		for _, s := range in.MCPServers {
			paths = append(paths, serverPath(s.Name))
		}
		add("mcp gateway", "mcp-gateway", in.Gateway, []string{"GET", "POST", "DELETE"}, paths)
	}
	if rooms {
		if in.Chat.Service == "" || len(in.Chat.Key) == 0 {
			return nil, nil, errors.New("chatRefs: " + ChatOff)
		}
		if slices.ContainsFunc(in.MCPServers, func(s *v1alpha1.AgentMcpServer) bool { return s.Name == "session" }) {
			return nil, nil, errors.New("mcpServerRefs: session is the name of the wrapper's own MCP server, which chatRefs turns on")
		}
		add("chat", "api", in.Chat, []string{"POST"}, []string{chatPath + "*"})
	}
	maps.Copy(services, in.Services)
	in.Services = services
	token := mcpkey.Sign(key, mcpkey.Claims{
		Namespace: in.Session.Namespace, Session: in.Session.Name, UID: string(in.Session.UID), Run: in.Run,
	})
	return &corev1.Secret{ObjectMeta: in.meta(name), Data: map[string][]byte{keyKey: []byte(token)}}, rules, nil
}
