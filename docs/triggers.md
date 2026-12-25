# Sessions, webhooks and schedules

A Session starts from a message of the [API](api.md) or the [MCP server](mcp.md), from a
`Webhook`, from a `Schedule`, from [`session_start`](chat.md#starting-a-session) with a room, or from a `Session`
object made with `kubectl`.

- [Alive or ended](#alive-or-ended)
- [What triggered a session](#what-triggered-a-session)
- [Webhook](#webhook)
- [Schedule](#schedule)
- [Key](#key)
- [What you have to know](#what-you-have-to-know)

## Alive or ended

A Session is alive or ended. It never sleeps, and an ended one never starts again. One rule holds
for every sender.

| Session | Is |
|---|---|
| waiting for a slot, starting, working, idle | alive |
| cut by a crash, a lost pod or a drained node, and to be continued | alive |
| Claude did not get ready, the next try is due | alive |
| idle for `idleTimeout`, stopped, deleted, removed from the queue | ended |
| closed by its agent with `self_close` | ended |
| failed for good: too many crashes, 8 failed starts, broken pod protocol | ended |

**Idle end.** `idleTimeout` of the `Agent` is 1h by default, and `0` never ends a Session. A
Session is not idle while a turn, a message or background work runs. A changed value counts within
30 seconds, also for running Sessions.

**Self-close.** An agent with [`selfCommand`](../README.md#self-command-and-self-close) can end
its Session itself. Waiting messages are handled first; a new event starts a new Session.

**A message and an ended Session.**

- A message to an ended Session gets 404 `not_found`, at once, also while it is still closing. It
  is the answer for a name that never existed. What became of the Session is in the history and
  the trigger log.
- A message is either stored before the end, and then the Session stays and handles it, or it is
  refused. With a [key](api.md#keys), as with `reuse: true`, it starts a new Session instead. So an
  event is never lost and never delivered twice.
- A repeated `id` that was taken before still answers `duplicate: true`, for 720h after the end
  (`--dedup-retention`). For the target `pool` an id counts once per pool. For the target
  `session` it belongs to that Session object: a new one of the same name starts afresh.
- When a person stops or deletes a Session, or it fails for good, messages that still wait are
  closed. The trigger log shows them as `failed`, `session_ended`. What started a Session that
  never had a run shows `failed` with the reason of the end.
- A `Session` made with `kubectl` takes messages once the operator has seen it, usually within a
  second. Until then they get 404.

**After the end,** in this order: the pod is gone and its events are saved; the history entry is
written, with `reason` and `message` (for example why the image could not be pulled); the slot is
free; the operator deletes the `Session` object with its volumes, raw transcript, subagent files
and queue entries.

- Only the history stays, for its `historyHours`. Stopping does not erase it, deleting by hand
  does.
- An open event stream gets everything up to `run.complete`. Deleting a `Session` during a run is
  the exception: the stream ends at once with what was saved by then, without `run.complete`.
- A Session removed from the queue, or stopped before its first try, has no run. The trigger log
  shows why.
- With `historyHours: 0` nothing stays. The reason is then only in the operator's log and the
  metrics. The object goes about 10 seconds after the end, so that open streams finish; the slot
  is free before.

**A run that the operator did not end is cut,** and the operator continues it by itself: see
[When a run is cut](api.md#when-a-run-is-cut). This also holds for an idle Session whose pod goes
away: it gets a new pod and is idle again, and nothing is typed. A Session whose Claude does not
get ready is tried 8 times: see [When a run fails](api.md#when-a-run-fails).

## What triggered a session

One shape everywhere:

```json
{"kind": "webhook", "name": "github-issues", "id": "0192f0c1-...", "from": "", "at": "2026-12-24T10:00:00Z"}
```

| `kind` | `name` | `id` | `from` |
|---|---|---|---|
| `webhook` | the Webhook | its log entry | |
| `schedule` | the Schedule | its log entry | |
| `matrix` | set by the caller | set by the caller | set by the caller |
| `api` | | the caller's message id | |
| `chat` | the room (`AgentsChat`) | the message | the sending session |
| `resource` | | | |

`api` is the plain API and the MCP server, `resource` a `Session` made with `kubectl`. Every run in
the history has the `trigger` that started its Session, and every message in the message list the
one it came from.

### The trigger log

The log has one entry per event, also for those that started nothing.

| `outcome` | Means |
|---|---|
| `started` | A new Session. While it waits for a slot, `sessionUid` is empty and `run` is 0. |
| `sent` | Went to a living Session. `run` is 0 until the message goes to a run. |
| `filtered` | The filter of a Webhook said no, or could not be evaluated (`reason`). |
| `missed` | A Schedule only: `operator_down` or `no_slot`. |
| `failed` | Not run; `reason` says why. |

| `reason` of `failed` | Means |
|---|---|
| `too_large` | The prompt is over 256 KiB. |
| `blocked_command` | The prompt is `/exit`, `/quit`, `/login` or `/logout`. |
| `bad_text` | The prompt is empty or has a NUL character. |
| `template` | A prompt template cannot be filled with this event. |
| `dropped` | Claude gave the message up three times. |
| `interrupted` | An interrupt took the message before Claude recorded it. |
| `bad_message`, `bad_json`, `body_too_large`, `blocked_command` | The pod refused the message. |
| `removed` | Removed from the queue, or the Session was deleted before its first run. |
| `stopped`, `failed` | The Session was stopped, or failed for good, before its first run. |
| `pool_deleted`, `namespace_not_watched`, `invalid_session` | The operator removed it from the queue. |
| `session_ended` | The Session ended before the message ran. |

`sessionUid` and `run` of an entry are what `history_get` takes. Read the log with `trigger_list`
and `trigger_get`, or [`GET /v1/triggers`](api.md#triggers). Both need a login.

A webhook entry holds the whole event, body and headers, without masking. Only the header that
carries the login is left out. An entry stays for `historyHours` of the Webhook or Schedule, of
the room for `chat`; for the other kinds for those of the pool, else the operator's default. The time is fixed when the
entry is written, and 0 keeps none.

## Webhook

A `Webhook` gives GitHub, GitLab, Grafana or another sender an address. An event sent there starts
a Session in a `SessionPool`, or goes to the Session of the event before it. The event's JSON fills
the prompt.

```yaml
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata:
  name: github-issues
spec:
  poolRef: events                 # a SessionPool of this namespace
  path: github-issues             # optional; default: the uid of the object
  auth:                           # optional; exactly one of hmac and token
    hmac:                         # SHA-256 of the body in hex, with or without "sha256="
      header: X-Hub-Signature-256 # the default
      secretKeyRef: {name: github-webhook, key: secret}
    # token:                      # the secret itself
    #   header: Authorization     # default, sent as "Bearer <value>"; GitLab: X-Gitlab-Token
    #   secretKeyRef: {name: grafana-webhook, key: token}
  filter: >-                      # optional, one CEL expression
    header["x-github-event"] == "issues" && body.action == "opened"
    && body.issue.labels.exists(l, l.name == "agent")
  reuse: false                    # default
  # key: matrix/owner             # not with reuse; see Key
  startPrompt: |                  # required, a Go template
    Issue #{{ .body.issue.number }} in {{ .body.repository.full_name }} was opened.
    {{ .body.issue.title }}
    {{ .body.issue.body }}
  followupPrompt: |               # optional, for reuse; default: startPrompt
    Another issue: #{{ .body.issue.number }} {{ .body.issue.title }}
  historyHours: 72                # default
status:
  url: https://hooks.example.com/hooks/github-issues
  conditions:
    - {type: Accepted, status: "True"}
```

[examples/webhooks.yaml](../examples/webhooks.yaml) has six, ready to use: GitHub issue and pull
request, GitLab issue and merge request, Grafana alert, and an event of a trading server.

### Turn it on

Webhooks are off by default. With the chart:

```yaml
webhook:
  enabled: true
  publicURL: https://hooks.example.com   # without it status.url shows the Service in the cluster
  httpRoute: {enabled: true, parentRefs: [{name: public, namespace: gateway}]}   # or ingress, gateway
networkPolicy:
  enabled: true
  webhookIngressFrom: []                 # your senders, ingress controller or proxies; empty: nobody
```

`operator webhook` runs as a Deployment of its own, two copies by default. It serves only
`/hooks/` and reads the Secrets of the served namespaces, which the API may not. While it is off a
`Webhook` has no status. More values are in the
[chart README](../charts/any-agents-session-operator/README.md#webhooks).

### Login, filter and prompts

- A request is checked for its login, then filtered, then the prompt is made, then it is stored.
  The answer does not wait for a Session.
- A changed Secret works within 30 seconds. Space around its value is cut off, and an empty one is
  refused.
- `filter` and prompts see `body`, the JSON, and `header`, with names in lower case. Several values
  of one header are joined with `, `. The login header is in neither.
- The filter is [CEL](https://cel.dev). It is stopped after 5 seconds. `body.tier == 1` is true for
  `1` and `1.0`.
- A prompt is a [Go template](https://pkg.go.dev/text/template). `{{ json .body }}` prints a part
  as JSON, whole numbers stay whole, and `{{ index .header "x-github-event" }}` prints a header.
- A missing field prints `<no value>` in a prompt. A JSON `null` acts like a missing field there,
  also in the middle of a path and in `json`; the filter sees the nulls.
- A field asked of a text or a list, such as `.body.action.name` when `action` is a text, cannot be
  printed: the event is `failed`, `template`.
- Begin a template with your own words. If it begins with text from the event, its sender can run
  `/command` and `!command` in the session. Own words in front do not help against `@path`: Claude
  Code adds that file to the conversation wherever the word stands. The operator does not check
  templates.

### Reuse

- `reuse: false`: every event starts its own Session, also while another one works.
- `reuse: true`: the first event starts a Session with `startPrompt`. Later ones go to it with
  `followupPrompt` while it is alive. Then a new one starts. It is one Session per Webhook. An
  event that comes while the first still waits for a slot joins it and runs after it.
- Only the prompt that is used can fail an event.
- A Webhook made again under the same name goes on with the Session that still lives.

A full pool: the event waits in the queue, without a limit. It waits there too while something the
pool [needs](references.md#what-a-session-needs) is missing. A changed `poolRef` counts for the next
event that starts a Session. A deleted Webhook leaves its Sessions, and its log until it expires.

### Answers

| Case | Answer |
|---|---|
| Taken: started or sent | 202 `{"trigger": "<id>"}` |
| Filter false, or it reads a field that is missing | 202, `filtered` |
| The prompt cannot be used | 202, `failed` with the reason |
| Body is not JSON | 400 |
| Wrong or missing login | 401, a log line of the operator, no entry |
| Unknown path | 404 |
| Body over 25 MB, GitHub's own limit | 413 |
| The Webhook is not accepted, the database or the Kubernetes API is down, or too many large bodies are in work | 503 |

With `historyHours: 0` no entry is kept, and the `trigger` of a 202 is `""`.

A Webhook is not accepted (`Accepted: False`, with the reason) for a bad filter or template, a
missing pool or Secret, or a path that an older Webhook has.

### What to set at the sender

The address is `status.url` of the Webhook (`kubectl get wh`).

| Sender | Set |
|---|---|
| GitHub | Payload URL: the address. **Content type `application/json`** (the other one gets 400). Secret: the value in the Kubernetes Secret. Events: those of the filter, for example "Issues" or "Pull requests". |
| GitLab | URL: the address. Secret token: the value in the Kubernetes Secret, sent as `X-Gitlab-Token`. Trigger: "Issues events" or "Merge request events". |
| Grafana | A contact point of type "Webhook" with the address as URL. Authorization header: scheme `Bearer`, credentials the value in the Kubernetes Secret. |

## Schedule

A `Schedule` starts a Session at fixed times, with a fixed prompt.

```yaml
apiVersion: any-agents.io/v1alpha1
kind: Schedule
metadata:
  name: nightly
spec:
  poolRef: dreams                 # a SessionPool of this namespace
  schedule: "0 3 * * *"           # five fields, @daily and the like, or @every 5m
  timeZone: Europe/Warsaw         # default: Etc/UTC
  reuse: false                    # default
  # key: matrix/owner             # not with reuse; see Key
  queueMissed: false              # default: a missed run is dropped
  startPrompt: |                  # required, plain text
    Look over the runs that ended since the last dream and keep what is worth keeping.
  followupPrompt: |               # optional, for reuse; default: startPrompt
    Look over what ended since your last look.
  historyHours: 72                # default
status:
  lastScheduleTime: "2026-12-24T02:00:00Z"
  nextScheduleTime: "2026-12-25T02:00:00Z"
  conditions:
    - {type: Accepted, status: "True"}
```

[examples/dream.yaml](../examples/dream.yaml) has a daily agent. The chart needs no value: the
controller keeps the time.

- The prompts are static, nothing is filled in.
- `reuse: false`: every run starts its own Session, also while the one before still works.
- `reuse: true`: the run goes to the Session of this Schedule with `followupPrompt` while it is
  alive, which needs no free slot. Else a new one starts with `startPrompt`. A Schedule made again
  under the same name goes on with the Session that still lives. Only the prompt that is used can
  fail a run.
- Each run happens once, also when the leader changes at that moment.
- A new Schedule runs first at its next time. A changed `schedule` or `timeZone` counts from the
  change, and earlier times are not made up for. A changed prompt loses no run.
- A deleted Schedule leaves its Sessions, its log until it expires, and its waiting runs in the
  queue.
- `Accepted: False`, with the reason, for a bad `schedule` or `timeZone`, a `TZ=` or `CRON_TZ=`
  prefix, a plan that never comes (`0 0 30 2 *`) or a missing pool. The clock stands meanwhile
  and counts again from when the Schedule is accepted.

Past runs, the missed ones too, are in the [trigger log](#the-trigger-log): `trigger_list` with
`kind: schedule` and `name`. The `at` of the trigger is the planned time.

### Missed runs

A run is missed when the operator was down at its time (more than 1 minute late), or when a new
Session is needed and the pool has no free slot. Every Session that waits in the pool takes one
of the free slots, and an idle Session still holds its slot. The slot of a
[warm Session](warm.md) counts as free: the run takes it.

A pool at its [usage limit](usage.md) starts no new Session. With `queueMissed: true` a run waits.
Else runs are `no_slot` once what waits fills `maxSessions`. A run of a `reuse: true` Schedule
still goes to its living Session.

A run also waits while something the pool [needs](references.md#what-a-session-needs) is missing,
and what waits takes the pool's slots.

- `queueMissed: false`: the run is dropped. The log shows `missed`, with `operator_down` or
  `no_slot`.
- `queueMissed: true`: the run waits in the pool's queue, without a time limit. After an outage
  every missed run is made up; with `reuse: true` they go one after another to one Session.

### Clock changes

A time that does not exist on the day the clocks go forward has no run. A time that exists twice on
the day they go back runs twice. With `30 2 * * *` in `Europe/Warsaw` there is no run on
2027-03-28 and there are two on 2027-10-31.

## Key

`key` of a `Schedule` or a `Webhook` means what [`key` of a message](api.md#keys) means: the event
goes to the living Session of the pool that has the key, whoever started it, else it starts one
that has it. It has the same limits, and it is static text: nothing is filled in.

- The living Session gets `followupPrompt`, else `startPrompt`, as a message of the lane `next`: in
  the middle of a turn it waits for that turn. A new Session starts with `startPrompt`.
- `reuse: true` picks the Session too, so the CRD refuses it together with `key`.
- `maxSessions` and `queueMissed` count only when a new Session is needed. A Session that waits for
  a slot is living: the event joins it. With `queueMissed: false` a run while the operator was down
  is still dropped, and runs made up with `queueMissed: true` go to one Session.
- Senders with one pool and key share one conversation.

**The Session of a chat room.** The
[Matrix connector](https://github.com/szymonrychu/any-agents-matrix-connector) serves a Session
only when its key is `matrix/<room object>` and its pool is that room's. So set `key:
matrix/<room object>` and, as `poolRef`, the pool of the room.

## What you have to know

Webhooks and input from outside:

- A path is not a login. Without `auth` anyone who knows the address starts Sessions.
- A Webhook with `key` but without `auth` lets anyone who reaches the address write into the living
  Session of that key, with its history and rights. With `key`, set `auth`.
- Text from outside goes into the prompt as it is.
  [Write the template](#login-filter-and-prompts) with that in mind.
- With `reuse: true` all events of a Webhook share one conversation, unrelated pull requests too.
- A sender that repeats a delivery starts it twice.
- Agents that trigger each other over GitHub go on for ever, unless the filter leaves out their
  own account.
- The trigger log holds whole events, personal data included. The open
  [history](api.md#history) shows the prompt made of them and who triggered it.

Schedules:

- An hourly schedule with `maxSessions: 1` and the default `idleTimeout` of 1h drops runs: the idle
  Session still holds the slot. Use a short `idleTimeout` or `queueMissed: true`.
- With `queueMissed: true` a long outage or a full pool can fill the queue: a run every minute and
  two hours of outage give 120 Sessions. There is no limit.
- With `reuse: true` a Session that never idles out goes on for ever and its context grows.
- Do not plan runs between 02:00 and 03:00 if the clock change matters.

The end of a Session:

- An idle Session holds its slot. With one Session per event use a short `idleTimeout`.
- An ended Session frees its own volumes. Results must leave it before: a push, a comment, a shared
  volume.
- **Do not keep a Session in GitOps.** Its object vanishes at the end. `kubectl apply` by hand runs
  it once. A tool that keeps the cluster equal to git makes it again, and the work runs again, for
  ever: Argo CD with self-heal within seconds, Flux at its next interval, Helm at the next upgrade
  of that release. One round is the work plus `idleTimeout`, or one to two and a half hours of
  failed starts. Use a `Schedule`, a `Webhook` or `POST /v1/messages`. Agents, pools and the rest
  belong in GitOps as before.
- `kubectl get session` shows only living Sessions. Why one ended is in the history.
- [Upgrade from 0.7.0](../README.md#upgrading-from-070) while nothing is sent: old and new copies
  disagree about ended Sessions for its duration.
