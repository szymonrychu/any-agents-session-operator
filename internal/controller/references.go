package controller

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// reference is one of our objects that another one names; object is where to read it into.
type reference struct {
	kind   string
	name   v1alpha1.ObjectName
	object client.Object
}

// sessionRefs is what a Session names itself.
func sessionRefs(s v1alpha1.SessionSpec) []reference {
	out := []reference{{"Agent", s.AgentRef, &v1alpha1.Agent{}}}
	if s.PoolRef != "" {
		out = append(out, reference{"SessionPool", s.PoolRef, &v1alpha1.SessionPool{}})
	}
	for _, room := range s.ChatRefs {
		out = append(out, reference{"AgentsChat", room.Name, &v1alpha1.AgentsChat{}})
	}
	return out
}

// agentRefs is what an Agent names.
func agentRefs(a v1alpha1.AgentSpec) []reference {
	out := []reference{{"AgentAuth", a.AuthRef, &v1alpha1.AgentAuth{}}}
	for _, server := range a.McpServerRefs {
		out = append(out, reference{"AgentMcpServer", server.Name, &v1alpha1.AgentMcpServer{}})
	}
	for _, name := range a.McpToolOverrideRefs {
		out = append(out, reference{"AgentMcpServerToolOverride", name, &v1alpha1.AgentMcpServerToolOverride{}})
	}
	for _, name := range a.EgressRefs {
		out = append(out, reference{"AgentHttpEgress", name, &v1alpha1.AgentHttpEgress{}})
	}
	return out
}

// Missing names what a Session of this spec needs and does not find; "" when it has all.
func Missing(ctx context.Context, r client.Reader, namespace string, s v1alpha1.SessionSpec) (string, error) {
	var missing []string
	var read func(refs []reference, of string) error
	read = func(refs []reference, of string) error {
		for _, ref := range refs {
			err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: string(ref.name)}, ref.object)
			switch {
			case apierrors.IsNotFound(err):
				missing = append(missing, fmt.Sprintf("%s %q%s is missing", ref.kind, ref.name, of))
			case err != nil:
				return err
			}
			if agent, ok := ref.object.(*v1alpha1.Agent); ok && err == nil {
				if err := read(agentRefs(agent.Spec), fmt.Sprintf(" of Agent %q", ref.name)); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := read(sessionRefs(s), ""); err != nil {
		return "", err
	}
	return strings.Join(missing, "; "), nil
}

// usersNamed is how many Sessions UsedBy names before it only counts them.
const usersNamed = 10

// UsedBy names the Sessions that use an object, kind as in "AgentAuth"; "" when none does.
func UsedBy(ctx context.Context, r client.Reader, kind, namespace, name string) (string, error) {
	var sessions v1alpha1.SessionList
	if err := r.List(ctx, &sessions, client.InNamespace(namespace)); err != nil {
		return "", err
	}
	names := func(refs []reference) bool {
		return slices.ContainsFunc(refs, func(ref reference) bool { return ref.kind == kind && string(ref.name) == name })
	}
	agents := map[v1alpha1.ObjectName][]reference{}
	var users []string
	for _, s := range sessions.Items {
		if !uses(&s) {
			continue
		}
		via := ""
		if !names(sessionRefs(s.Spec)) {
			linked, read := agents[s.Spec.AgentRef]
			if !read {
				var agent v1alpha1.Agent
				err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: string(s.Spec.AgentRef)}, &agent)
				if client.IgnoreNotFound(err) != nil {
					return "", err
				}
				linked = agentRefs(agent.Spec)
				agents[s.Spec.AgentRef] = linked
			}
			if !names(linked) {
				continue
			}
			via = fmt.Sprintf(" (Agent %q)", s.Spec.AgentRef)
		}
		users = append(users, fmt.Sprintf("Session %q%s", s.Name, via))
	}
	if len(users) == 0 {
		return "", nil
	}
	more := ""
	if n := len(users) - usersNamed; n > 0 {
		users, more = users[:usersNamed], fmt.Sprintf(" and %d more", n)
	}
	return fmt.Sprintf("%s %q is used by %s%s", kind, name, strings.Join(users, ", "), more), nil
}

// uses reports that what a Session names is still needed: it may run, or its pod is not gone.
func uses(s *v1alpha1.Session) bool {
	if !s.DeletionTimestamp.IsZero() {
		return controllerutil.ContainsFinalizer(s, SlotFinalizer)
	}
	// A Session given up for good counts until the cleanup deletes it.
	return !Over(s, math.MaxInt32)
}
