package api_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/events"
	"github.com/szymonrychu/any-agents-session-operator/internal/metrics"
	"github.com/szymonrychu/any-agents-session-operator/internal/transcript"
)

func TestUsage(t *testing.T) {
	h := newHarness(t)
	h.server.Reader, h.server.Namespaces = h.kube, []string{"team"}
	secret := func(name string) *v1alpha1.AuthSecret {
		return &v1alpha1.AuthSecret{SecretKeyRef: v1alpha1.SecretKeyRef{Name: name, Key: "token"}}
	}
	for name, spec := range map[string]v1alpha1.AgentAuthSpec{
		"sub":   {MonitorUsage: true, Subscription: secret("one")},
		"key":   {MonitorUsage: true, APIKey: secret("two")},
		"quiet": {Subscription: secret("three")},
	} {
		check(t, h.kube.Create(t.Context(), &v1alpha1.AgentAuth{ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name}, Spec: spec}))
	}
	reset := time.Now().Add(time.Hour).Unix()
	count := func(uid string, login *metrics.Login, e events.Event) {
		t.Helper()
		r := metrics.Run{UID: uid, Run: 1, Namespace: "team", Session: uid, Pool: "team/a", Agent: "team/agent", Login: login}
		var state metrics.RunState
		e.Seq = 1
		samples := metrics.Fold(&state, r, nil, nil, e)
		check(t, h.queue.CountEvents(t.Context(), r, 1, state, samples))
	}
	count("p1", &metrics.Login{Auth: "team/sub", Kind: metrics.KindPercent, Secret: "one", Key: "token"},
		events.Event{Type: events.UsageReported, Windows: map[string]events.UsageWindow{"weekly": {Percent: 12, ResetsAt: reset}}})
	count("p2", &metrics.Login{Auth: "team/key", Kind: metrics.KindCost, Secret: "two", Key: "token"},
		events.Event{Type: events.UsageReported, CostUSD: 2.5})
	count("p3", nil, events.Event{Type: events.AgentUsage, Model: "claude-opus", Usage: &transcript.TokenUsage{InputTokens: 1, OutputTokens: 2}})
	count("p4", nil, events.Event{Type: events.AgentUsage, Model: "claude-haiku",
		Usage: &transcript.TokenUsage{CacheReadTokens: 3, CacheCreationTokens: 4}})

	got := h.want(http.StatusOK, adminToken, "GET", "/v1/usage", nil)["usage"].([]any)
	if len(got) != 2 {
		t.Fatalf("usage: %v", got)
	}
	key, sub := got[0].(map[string]any), got[1].(map[string]any)
	month := time.Now().UTC().Format("2006-01") + "-01"
	if key["namespace"] != "team" || key["auth"] != "key" || key["kind"] != "cost" || key["costUSD"] != 2.5 || key["since"] != month || key["windows"] != nil {
		t.Errorf("key: %v", key)
	}
	weekly, _ := sub["windows"].(map[string]any)["weekly"].(map[string]any)
	if sub["auth"] != "sub" || sub["kind"] != "percent" || weekly["percent"] != 12.0 || weekly["at"] == nil ||
		weekly["resetsAt"] != time.Unix(reset, 0).UTC().Format(time.RFC3339) || sub["costUSD"] != nil {
		t.Errorf("sub: %v", sub)
	}

	today := time.Now().UTC().Format(time.DateOnly)
	raw, err := json.Marshal(h.want(http.StatusOK, adminToken, "GET", "/v1/usage/tokens?model=claude-haiku&agent=team/agent", nil))
	check(t, err)
	if want := `{"tokens":[{"agent":"team/agent","cacheCreation":4,"cacheRead":3,"day":"` + today + `","input":0,"model":"claude-haiku","output":0}]}`; string(raw) != want {
		t.Errorf("tokens: %s", raw)
	}
	h.want(http.StatusOK, adminToken, "GET", "/v1/usage/tokens?since=2026-01-01&until=2026-04-02", nil)
	h.want(http.StatusOK, adminToken, "GET", "/v1/usage/tokens?since=2026-01-01&until=2026-01-01", nil)
	h.want(http.StatusBadRequest, adminToken, "GET", "/v1/usage/tokens?since=2026-01-01&until=2026-04-03", nil)
	// The default since is the 1st of this month, after this until.
	h.want(http.StatusBadRequest, adminToken, "GET", "/v1/usage/tokens?until=2026-01-01", nil)
	for _, path := range []string{"/v1/usage", "/v1/usage/tokens"} {
		h.want(http.StatusForbidden, "pool-a", "GET", path, nil)
	}
}
