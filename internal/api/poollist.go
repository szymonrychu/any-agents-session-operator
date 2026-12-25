package api

import (
	"cmp"
	"context"
	"net/http"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// PoolQuery: zero fields do not filter.
type PoolQuery struct {
	Namespace string `json:"namespace,omitempty"`
	After     string `json:"after,omitempty" jsonschema:"next of the page before"`
}

type PoolView struct {
	Namespace   string   `json:"namespace"`
	Name        string   `json:"name"`
	Agent       string   `json:"agent"`
	Description string   `json:"description"`
	Chats       []string `json:"chats"` // never null
}

type PoolList struct {
	Pools []PoolView `json:"pools"` // never null
}

// Pools lists the SessionPools that are not being deleted, ordered by "<namespace>/<name>".
func (s *Server) Pools(ctx context.Context, c Caller, q PoolQuery) (PoolList, error) {
	out := PoolList{Pools: []PoolView{}}
	if err := s.adminOnly(c); err != nil {
		return out, err
	}
	// The cache answers a namespace it does not watch with an error.
	if q.Namespace != "" && !s.served(q.Namespace) {
		return out, nil
	}
	list := &v1alpha1.SessionPoolList{}
	if err := s.Client.List(ctx, list, client.InNamespace(q.Namespace)); err != nil {
		return out, err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if !s.served(p.Namespace) || p.DeletionTimestamp != nil || q.After != "" && p.Namespace+"/"+p.Name <= q.After {
			continue
		}
		v := PoolView{Namespace: p.Namespace, Name: p.Name, Agent: string(p.Spec.AgentRef),
			Description: p.Spec.Description, Chats: []string{}}
		for _, ref := range p.Spec.ChatRefs {
			v.Chats = append(v.Chats, string(ref.Name))
		}
		out.Pools = append(out.Pools, v)
	}
	slices.SortFunc(out.Pools, func(a, b PoolView) int {
		return cmp.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
	return out, nil
}

func (s *Server) listPools(w http.ResponseWriter, r *http.Request, c Caller) error {
	params, err := queryOf(r)
	if err != nil {
		return err
	}
	out, err := s.Pools(r.Context(), c, PoolQuery{Namespace: params.Get("namespace"), After: params.Get("after")})
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}
