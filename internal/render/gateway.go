package render

import (
	"errors"
	"maps"
	"net"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

// Gateway is the shared MCP gateway, a Service in the operator's namespace.
type Gateway struct {
	Service string
	// Port of the Service and of its pods.
	Port int32
	// Key signs what a run shows the gateway.
	Key []byte
}

// keyKey is the key of the run's key Secret.
const keyKey = "key"

func serverPath(name string) string { return "/v1/servers/" + name }

func (in Input) gatewayHost() string {
	return in.Gateway.Service + "." + in.OperatorNamespace + ".svc.cluster.local"
}

func (in Input) gatewayAddress() string {
	return net.JoinHostPort(in.gatewayHost(), strconv.Itoa(int(in.Gateway.Port)))
}

// gateway returns what a run with MCP servers needs: the Secret with the key of the run, the
// rule that opens their paths with the key injected, and the Service behind it for the policy.
// Without servers there is none of it.
func (in *Input) gateway() (*corev1.Secret, []rule, error) {
	if len(in.MCPServers) == 0 {
		return nil, nil, nil
	}
	if in.Gateway.Service == "" || len(in.Gateway.Key) == 0 {
		return nil, nil, errors.New("mcpServerRefs: the operator has no MCP gateway")
	}
	name := RunName(in.Session.Name, in.Session.UID, in.Run) + SuffixMCPKey
	token := mcpkey.Sign(in.Gateway.Key, mcpkey.Claims{
		Namespace: in.Session.Namespace, Session: in.Session.Name, UID: string(in.Session.UID), Run: in.Run,
	})
	r := rule{
		origin: "mcp gateway", host: in.gatewayHost(), port: in.Gateway.Port, scheme: "http",
		methods: []string{"GET", "POST", "DELETE"},
		inject:  &v1alpha1.Header{Name: "Authorization", Prefix: "Bearer ", SecretKeyRef: v1alpha1.SecretKeyRef{Name: name, Key: keyKey}},
	}
	for _, s := range in.MCPServers {
		r.paths = append(r.paths, serverPath(s.Name))
	}
	selector := map[string]string{"app.kubernetes.io/component": "mcp-gateway"}
	maps.Copy(selector, in.OperatorLabels)
	services := map[string]Service{ClusterHost{Host: r.host, Port: r.port}.Key(): {
		Namespace: in.OperatorNamespace, Selector: selector, TargetPort: intstr.FromInt32(r.port),
	}}
	maps.Copy(services, in.Services)
	in.Services = services
	return &corev1.Secret{ObjectMeta: in.meta(name), Data: map[string][]byte{keyKey: []byte(token)}}, []rule{r}, nil
}
