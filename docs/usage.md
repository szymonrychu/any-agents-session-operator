# Usage of a login and limits of a pool

The operator can show what a login has used. A pool can stop starting new Sessions at a limit.

- [Switch it on](#switch-it-on)
- [While a limit is reached](#while-a-limit-is-reached)
- [The condition of the pool](#the-condition-of-the-pool)
- [What is refused](#what-is-refused)
- [Switch it off](#switch-it-off)
- [Metrics](#metrics)
- [What the figures leave out](#what-the-figures-leave-out)

## Switch it on

```yaml
kind: AgentAuth
spec:
  monitorUsage: true          # default false; not with endpoint
  subscription: {secretKeyRef: {name: claude-login, key: token}}
---
kind: SessionPool
spec:
  maxUsageThreshold:
    enabled: true             # default false: nothing is checked
    5h: 80                    # percent, 1 to 100; with a subscription
    weekly: 90                # percent, 1 to 100; with a subscription
    cost: 25.5                # dollars per calendar month, above 0; with an API key
```

A subscription takes `5h` and `weekly`. An API key takes `cost`.
[examples/usage.yaml](../examples/usage.yaml) has the whole set of objects.

The figures come from the status line that Claude Code runs in each session. No request is added.
The wrapper image of the Agent has to be 0.12.0 or newer. An older one reports nothing, so its
pools never hold. A Session reports from its next run on.

The API answers `GET /v1/usage` and `GET /v1/usage/tokens` ([API](api.md)). The same is in the
[MCP server](mcp.md).

## While a limit is reached

A limit is reached when the figure is equal to it or above it. One reached limit is enough.

| What | What happens |
|---|---|
| A message, a `Webhook` or `chat_send` that needs a new Session | Accepted as before. It waits without a time limit |
| A `Session` made with `kubectl` in this pool | Waits as `Queued` |
| A message to a living Session, running Sessions | Go on |
| A crashed Session | Is continued |
| [Warm Sessions](warm.md) of the pool | Stay. None is handed out and none is made |
| A `Schedule` | As with a full pool: with `queueMissed` it waits. Else runs are `no_slot` once what waits fills `maxSessions` |
| The window resets, the month begins, the limit is raised or switched off | The next pass starts what waits, up to `maxSessions` |

## The condition of the pool

A pool with an enabled limit has the condition `WithinUsageLimit`.

| Status | Reason | Message, for example |
|---|---|---|
| `True` | `BelowLimit` | |
| `False` | `LimitReached` | `weekly 83%, limit 80%, resets 2026-12-26T11:00:00Z` |
| `False` | `LimitReached` | `cost $26.10 this month, limit $25.50, starts again 2027-01-01T00:00:00Z` |
| `Unknown` | `NoFigure` | `no figure yet: 5h` |

`Unknown` starts Sessions. A figure is unknown before the first answer and after its reset time.
A `5h` limit for an account without that window never holds.

## What is refused

| What | Answer |
|---|---|
| `monitorUsage` with `endpoint` | Refused by the API server: `monitorUsage works with subscription and apiKey only` |
| A `statusLine` in `claudeSettings` of an Agent with a monitored login | The Agent is `Accepted: False` |
| A limit with no number, with `monitorUsage` off, or for the other kind of login | The pool is `Accepted: False` and starts nothing, crashed Sessions included |
| Switching `monitorUsage` off, or changing the kind of the login, while an enabled limit relies on it | The update of the `AgentAuth` is refused and names the pools ([what is locked](references.md#what-is-locked)) |

A `statusLine` in the settings file of a cloned project loses against the one of the wrapper.
Deleting the `AgentAuth` or leading the Agent to another one stays allowed. The pool then says what
is wrong.

## Switch it off

Switch off in this order:

1. Set `maxUsageThreshold.enabled: false` in each pool that uses the login.
2. Set `monitorUsage: false` in the `AgentAuth`.

Helm applies the `AgentAuth` before the pool. So do it in two upgrades.

## Metrics

`auth` and `agent` are `namespace/name`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `aaso_usage_percent` | gauge | `auth`, `window` (`5h`, `weekly`) | Used part of a window of a subscription |
| `aaso_usage_reset_timestamp_seconds` | gauge | `auth`, `window` | When that window resets |
| `aaso_cost_usd_total` | counter | `auth`, `agent` | Dollars of an API key |

A window without a figure is absent, not 0.

Tokens per day and model:

```
sum by (model) (increase(aaso_tokens_total[1d]))
```

## What the figures leave out

Percentages:

- They are of the whole account, but as old as the last answer of a session of this operator.
- A window the account does not have is absent.
- The separate weekly limit of single models is not shown.

Dollars:

- They are an estimate by Claude Code at list price for the sessions of this operator.
- Not in them: other users of the key, other AgentAuths of it, discounts and contract rates, prices
  newer than the Claude Code version, taxes, and the last answer of a pod that was killed.
- For a hard limit use the spend limit in the Claude Console.
- The month is UTC and cannot be set.
- In the first month only what came after switching on counts.
- After an outage late events count when they are read.

Tokens:

- They come from the transcript. Requests that shorten a conversation are missing there.

Limits:

- Only new Sessions wait, so running ones can pass the limit.
- After a reset up to `maxSessions` start at once.

Whose figure it is:

- Percentages belong to the Secret and key of the login. Two AgentAuths of one Secret show the
  same percentages.
- Dollars belong to the AgentAuth. A replaced key does not reset the budget.
- The same token in two Secrets counts as two logins.

What can go wrong:

- An agent can forge the figures of its own login, as it can forge its tokens.
- A false percentage lasts a week at most. False dollars hold the pool until the month ends or the
  limit is raised.

Before it ends Claude, the wrapper waits until 1 s has passed since the last event, so that the
last report gets out. With a grace period of only a few seconds this wait can leave no time for
stop hooks. An `Agent` cannot set `terminationGracePeriodSeconds` below 30.
