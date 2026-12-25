package wrapper

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
)

// usageReport is what of the status line was reported already.
type usageReport struct {
	mu      sync.Mutex
	windows map[string]events.UsageWindow
	cost    float64 // the last total
	// baseline: the next total is the one a resumed conversation starts with.
	baseline bool
}

type statusWindow struct {
	Percent  *float64 `json:"used_percentage"`
	ResetsAt int64    `json:"resets_at"`
}

// onStatus publishes what the status line holds that is new. It goes to the broker past the
// session: an event of the session counts as activity.
func (r *Runtime) onStatus(_ context.Context, p hooks.Payload) error {
	var doc struct {
		Cost struct {
			Total *float64 `json:"total_cost_usd"`
		} `json:"cost"`
		RateLimits struct {
			FiveHour *statusWindow `json:"five_hour"`
			SevenDay *statusWindow `json:"seven_day"`
		} `json:"rate_limits"`
	}
	if err := json.Unmarshal(p.Raw, &doc); err != nil {
		return fmt.Errorf("status line: %w", err)
	}
	u := &r.usage
	u.mu.Lock()
	defer u.mu.Unlock()
	e := events.Event{Type: events.UsageReported}
	switch r.cfg.Usage {
	case metrics.KindPercent:
		for name, w := range map[string]*statusWindow{"5h": doc.RateLimits.FiveHour, "weekly": doc.RateLimits.SevenDay} {
			if w == nil || w.Percent == nil {
				continue // absent is unknown, not 0
			}
			now := events.UsageWindow{Percent: *w.Percent, ResetsAt: w.ResetsAt}
			if u.windows[name] == now {
				continue
			}
			if e.Windows == nil {
				e.Windows = map[string]events.UsageWindow{}
			}
			u.windows[name], e.Windows[name] = now, now
		}
	case metrics.KindCost:
		if total := doc.Cost.Total; total != nil {
			switch {
			case u.baseline:
			case *total >= u.cost:
				e.CostUSD = *total - u.cost
			default: // claude began to count anew
				e.CostUSD = *total
			}
			u.cost, u.baseline = *total, false
		}
	}
	if e.Windows != nil || e.CostUSD > 0 {
		r.broker.publish(e)
	}
	return nil
}
