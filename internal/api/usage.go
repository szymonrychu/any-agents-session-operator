package api

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/queue"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// maxDays is how many days of tokens one call answers.
const maxDays = 92

// UsageView is what one monitored login has used: windows of a subscription, dollars of an API key.
type UsageView struct {
	Namespace string `json:"namespace"`
	Auth      string `json:"auth"`
	Kind      string `json:"kind"`
	// Windows is there for a subscription only, also while it has no figure.
	Windows map[string]WindowView `json:"windows,omitzero"`
	CostUSD *float64              `json:"costUSD,omitempty"`
	Since   string                `json:"since,omitempty"` // the first day of CostUSD
}

type WindowView struct {
	Percent  float64   `json:"percent"`
	ResetsAt time.Time `json:"resetsAt"`
	At       time.Time `json:"at"`
}

type UsageList struct {
	Usage []UsageView `json:"usage"` // never null
}

// TokenQuery: zero fields do not filter; the days default to this month up to today.
type TokenQuery struct {
	Since, Until string // days, both included
	Agent, Model string
}

type TokenView struct {
	Day           string  `json:"day"`
	Agent         string  `json:"agent"`
	Model         string  `json:"model"`
	Input         float64 `json:"input"`
	Output        float64 `json:"output"`
	CacheRead     float64 `json:"cacheRead"`
	CacheCreation float64 `json:"cacheCreation"`
}

type TokenList struct {
	Tokens []TokenView `json:"tokens"` // never null
}

// firstOfMonth is in UTC, as the store counts.
func firstOfMonth(now time.Time) time.Time {
	y, m, _ := now.UTC().Date()
	return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
}

// Usage lists the monitored logins, ordered by namespace and name.
func (s *Server) Usage(ctx context.Context, c Caller) (UsageList, error) {
	out := UsageList{Usage: []UsageView{}}
	if err := s.adminOnly(c); err != nil {
		return out, err
	}
	used, err := s.Queue.Usage(ctx)
	if err != nil {
		return out, err
	}
	namespaces := s.Namespaces
	if len(namespaces) == 0 {
		namespaces = []string{""}
	}
	since := firstOfMonth(time.Now()).Format(time.DateOnly)
	for _, namespace := range namespaces {
		var auths v1alpha1.AgentAuthList
		if err := s.Reader.List(ctx, &auths, client.InNamespace(namespace)); err != nil {
			return out, err
		}
		for i := range auths.Items {
			a := &auths.Items[i]
			login := render.UsageLogin(a)
			if login == nil {
				continue
			}
			v := UsageView{Namespace: a.Namespace, Auth: a.Name, Kind: login.Kind}
			if login.Kind == metrics.KindCost {
				cost := used.Cost[login.Auth]
				v.CostUSD, v.Since = &cost, since
			} else {
				v.Windows = map[string]WindowView{}
				for name, w := range used.Windows[metrics.Credential{Namespace: a.Namespace, Secret: login.Secret, Key: login.Key}] {
					v.Windows[name] = WindowView{Percent: w.Percent, ResetsAt: w.ResetsAt.UTC(), At: w.At.UTC()}
				}
			}
			out.Usage = append(out.Usage, v)
		}
	}
	slices.SortFunc(out.Usage, func(a, b UsageView) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Auth, b.Auth))
	})
	return out, nil
}

// Tokens lists the tokens per day, Agent and model, oldest first.
func (s *Server) Tokens(ctx context.Context, c Caller, q TokenQuery) (TokenList, error) {
	out := TokenList{Tokens: []TokenView{}}
	if err := s.adminOnly(c); err != nil {
		return out, err
	}
	if !isText(q.Agent) || !isText(q.Model) {
		return out, errBadRequest
	}
	now := time.Now().UTC()
	f := queue.TokenFilter{Since: firstOfMonth(now), Until: now, Namespaces: s.Namespaces, Agent: q.Agent, Model: q.Model}
	for i, text := range []string{q.Since, q.Until} {
		if text == "" {
			continue
		}
		day, err := time.Parse(time.DateOnly, text)
		if err != nil {
			return out, errBadRequest
		}
		*[]*time.Time{&f.Since, &f.Until}[i] = day
	}
	if f.Until.Before(f.Since) || f.Until.Sub(f.Since) >= maxDays*24*time.Hour {
		return out, errBadRequest
	}
	days, err := s.Queue.TokenDays(ctx, f)
	if err != nil {
		return out, err
	}
	for _, d := range days {
		out.Tokens = append(out.Tokens, TokenView{Day: d.Day.Format(time.DateOnly), Agent: d.Agent, Model: d.Model,
			Input: d.Input, Output: d.Output, CacheRead: d.CacheRead, CacheCreation: d.CacheCreation})
	}
	return out, nil
}

func (s *Server) getUsage(w http.ResponseWriter, r *http.Request, c Caller) error {
	out, err := s.Usage(r.Context(), c)
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}

func (s *Server) getTokens(w http.ResponseWriter, r *http.Request, c Caller) error {
	q, err := queryOf(r)
	if err != nil {
		return err
	}
	out, err := s.Tokens(r.Context(), c, TokenQuery{
		Since: q.Get("since"), Until: q.Get("until"), Agent: q.Get("agent"), Model: q.Get("model")})
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, out)
}
