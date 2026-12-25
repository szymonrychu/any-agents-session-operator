package worker

import (
	"context"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// limit is what the usage limit of a pool says now: the condition, nil without an enabled limit
// that can work, and whether the pool starts no new Session. usage is asked only for such a limit.
func (d *dispatcher) limit(ctx context.Context, p *v1alpha1.SessionPool,
	usage func() (metrics.Usage, error)) (*metav1.Condition, bool, error) {
	t := p.Spec.MaxUsageThreshold
	if t == nil || !t.Enabled {
		return nil, false, nil
	}
	var (
		agent v1alpha1.Agent
		auth  v1alpha1.AgentAuth
	)
	err := d.client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: string(p.Spec.AgentRef)}, &agent)
	if err == nil {
		err = d.client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: string(agent.Spec.AuthRef)}, &auth)
	}
	// Without its login the limit cannot be checked, so nothing starts.
	if err != nil {
		return nil, true, client.IgnoreNotFound(err)
	}
	if render.CheckUsageLimit(t, &auth) != nil {
		return nil, true, nil
	}
	login := render.UsageLogin(&auth)
	used, err := usage()
	if err != nil {
		return nil, false, err
	}
	var reached, unknown []string
	if login.Kind == metrics.KindCost {
		// No row is no dollar spent, not an unknown figure.
		if cost := used.Cost[login.Auth]; cost >= *t.Cost {
			now := time.Now().UTC()
			next := time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			reached = append(reached, fmt.Sprintf("cost $%.2f this month, limit $%.2f, starts again %s",
				cost, *t.Cost, next.Format(time.RFC3339)))
		}
	} else {
		windows := used.Windows[metrics.Credential{Namespace: p.Namespace, Secret: login.Secret, Key: login.Key}]
		for _, l := range []struct {
			name    string
			percent *int32
		}{{metrics.WindowFiveHour, t.FiveHour}, {metrics.WindowWeekly, t.Weekly}} {
			if l.percent == nil {
				continue
			}
			switch w, known := windows[l.name]; {
			case !known:
				unknown = append(unknown, "no figure yet: "+l.name)
			case w.Percent >= float64(*l.percent):
				reached = append(reached, fmt.Sprintf("%s %g%%, limit %d%%, resets %s",
					l.name, w.Percent, *l.percent, w.ResetsAt.UTC().Format(time.RFC3339)))
			}
		}
	}
	c := &metav1.Condition{
		Type: v1alpha1.ConditionWithinUsageLimit, Status: metav1.ConditionTrue, Reason: "BelowLimit",
		ObservedGeneration: p.Generation,
	}
	switch {
	case len(reached) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "LimitReached", strings.Join(reached, "; ")
	case len(unknown) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, "NoFigure", strings.Join(unknown, "; ")
	}
	return c, c.Status == metav1.ConditionFalse, nil
}
