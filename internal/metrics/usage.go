package metrics

import (
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

// What a monitored login reports: the windows of a subscription, or the dollars of an API key.
const KindPercent, KindCost = "percent", "cost"

// The windows of a subscription, by the names they have everywhere.
const WindowFiveHour, WindowWeekly = "5h", "weekly"

const (
	maxCost  = 1000         // dollars one report may add
	maxReset = 253402300799 // the last second of the year 9999: a later time cannot be stored
)

// Login is the monitored login a run was made with. Auth is "namespace/name".
type Login struct{ Auth, Kind, Secret, Key string }

// Credential is what percentages belong to: two AgentAuths of one Secret share them.
type Credential struct{ Namespace, Secret, Key string }

// Window is the last figure of a rate limit window and when it was reported.
type Window struct {
	Percent      float64
	ResetsAt, At time.Time
}

// Usage is what the logins have used.
type Usage struct {
	Windows map[Credential]map[string]Window // only those whose reset is ahead
	Cost    map[string]float64               // of this month, by Login.Auth
}

// usage takes what a run reports of its monitored login: windows go into the state, dollars
// become a sample. The pod wrote it, so what does not fit is ignored.
func (s *RunState) usage(run Run, e events.Event) []Sample {
	if run.Login == nil {
		return nil
	}
	if run.Login.Kind == KindCost {
		if e.CostUSD > 0 && e.CostUSD <= maxCost {
			return []Sample{{Name: Cost, Labels: []string{run.Login.Auth, run.Agent}, Value: e.CostUSD}}
		}
		return nil
	}
	at := time.Now()
	if t, err := time.Parse(time.RFC3339Nano, e.Time); err == nil && t.Before(at) {
		at = t
	}
	for _, name := range []string{WindowFiveHour, WindowWeekly} {
		w, ok := e.Windows[name]
		if !ok || w.Percent < 0 || w.Percent > 100 || w.ResetsAt <= 0 || w.ResetsAt > maxReset {
			continue
		}
		if s.Windows == nil {
			s.Windows = map[string]Window{}
		}
		s.Windows[name] = Window{Percent: w.Percent, ResetsAt: time.Unix(w.ResetsAt, 0), At: at}
	}
	return nil
}
