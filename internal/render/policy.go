package render

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// PolicyGVK is the kind of the network policy of a run.
var PolicyGVK = schema.GroupVersionKind{Group: "cilium.io", Version: "v2", Kind: "CiliumNetworkPolicy"}

const namespaceLabel = "k8s:io.kubernetes.pod.namespace"

// ClusterHost is an in-cluster destination; toFQDNs does not match those, so the policy needs
// the Service behind it.
type ClusterHost struct {
	Host      string
	Port      int32
	Name      string
	Namespace string
}

// Key of the destination in Input.Services.
func (h ClusterHost) Key() string { return h.Host + ":" + strconv.Itoa(int(h.Port)) }

func inCluster(host string) bool {
	return strings.HasSuffix(host, ".svc") || strings.HasSuffix(host, ".svc.cluster.local")
}

func clusterHost(r rule) (ClusterHost, error) {
	parts := strings.Split(strings.TrimSuffix(r.host, ".cluster.local"), ".")
	if len(parts) != 3 {
		return ClusterHost{}, fmt.Errorf("%s: host %s: want <service>.<namespace>.svc", r.origin, r.host)
	}
	return ClusterHost{Host: r.host, Port: r.port, Name: parts[0], Namespace: parts[1]}, nil
}

// ClusterHosts lists the destinations whose Services Run needs; a may be nil.
func ClusterHosts(a *v1alpha1.AgentAuth, egresses []*v1alpha1.AgentHttpEgress) ([]ClusterHost, error) {
	var operator []rule
	if a != nil {
		r, _, err := login(a)
		if err != nil {
			return nil, err
		}
		operator = []rule{r}
	}
	set, err := compileEgress(egresses, operator...)
	if err != nil {
		return nil, err
	}
	var out []ClusterHost
	for _, r := range set.allow {
		if !inCluster(r.host) {
			continue
		}
		h, err := clusterHost(r)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, h) {
			out = append(out, h)
		}
	}
	return out, nil
}

func tcp(port string) []any {
	return []any{map[string]any{"ports": []any{map[string]any{"port": port, "protocol": "TCP"}}}}
}

func stringMap(m map[string]string, more ...string) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	for i := 0; i+1 < len(more); i += 2 {
		out[more[i]] = more[i+1]
	}
	return out
}

func policy(in Input, set egressSet) (*unstructured.Unstructured, error) {
	var names []string
	var services []any
	external := map[int32][]any{}
	var ports []int32
	seen := map[string]bool{}
	for _, r := range set.allow {
		lookups := []string{r.host}
		// The resolver also tries the search domain of the cluster for a short name.
		if strings.HasSuffix(r.host, ".svc") {
			lookups = append(lookups, r.host+".cluster.local")
		}
		for _, name := range lookups {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		if seen[r.dest()] {
			continue
		}
		seen[r.dest()] = true
		if !inCluster(r.host) {
			if external[r.port] == nil {
				ports = append(ports, r.port)
			}
			external[r.port] = append(external[r.port], map[string]any{"matchName": r.host})
			continue
		}
		h, err := clusterHost(r)
		if err != nil {
			return nil, err
		}
		svc, ok := in.Services[h.Key()]
		if !ok || len(svc.Selector) == 0 {
			return nil, fmt.Errorf("%s: host %s: no Service with a selector and port %d", r.origin, r.host, r.port)
		}
		services = append(services, map[string]any{
			"toEndpoints": []any{map[string]any{"matchLabels": stringMap(svc.Selector, namespaceLabel, svc.Namespace)}},
			"toPorts":     tcp(svc.TargetPort.String()),
		})
	}

	// An empty rule denies all egress when nothing is allowed.
	egress := []any{map[string]any{}}
	if len(names) > 0 {
		var dns []any
		for _, n := range names {
			dns = append(dns, map[string]any{"matchName": n})
		}
		egress = []any{map[string]any{
			"toEndpoints": []any{map[string]any{"matchLabels": map[string]any{namespaceLabel: "kube-system", "k8s-app": "kube-dns"}}},
			"toPorts": []any{map[string]any{
				"ports": []any{
					map[string]any{"port": "53", "protocol": "UDP"},
					map[string]any{"port": "53", "protocol": "TCP"},
				},
				"rules": map[string]any{"dns": dns},
			}},
		}}
		for _, port := range ports {
			egress = append(egress, map[string]any{"toFQDNs": external[port], "toPorts": tcp(strconv.Itoa(int(port)))})
		}
		egress = append(egress, services...)
	}

	out := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
		"endpointSelector": map[string]any{"matchLabels": stringMap(in.labels())},
		"ingress": []any{map[string]any{
			"fromEndpoints": []any{map[string]any{
				"matchLabels": stringMap(in.OperatorLabels, namespaceLabel, in.OperatorNamespace),
				// The MCP gateway has the operator's labels too, and calls servers others name.
				"matchExpressions": []any{map[string]any{
					"key": "app.kubernetes.io/component", "operator": "In", "values": []any{"controller", "api"},
				}},
			}},
			"toPorts": tcp(strconv.Itoa(WrapperPort)),
		}},
		"egress": egress,
	}}}
	out.SetGroupVersionKind(PolicyGVK)
	out.SetName(RunName(in.Session.Name, in.Session.UID, in.Run))
	out.SetNamespace(in.Session.Namespace)
	out.SetLabels(in.labels())
	out.SetOwnerReferences(in.owner())
	return out, nil
}
