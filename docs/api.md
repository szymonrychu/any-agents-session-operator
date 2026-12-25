# Operator API

Clients talk only to this API, never to session pods. Every `/v1` call needs
`Authorization: Bearer <token>`: the admin token, or the token of one SessionPool
(in the Secret `<pool>-token`, made by the operator; a deleted Secret is replaced within a
minute). A pool token sees its pool, items and Sessions only; everything else answers 404, and the reads
of the [chats](#chats) and the [usage](#usage) 403.
There are no query tokens. The one exception: the three reads of `/v1/history` need no token
and read none, see [History](#history).

The same data and actions are MCP tools on a port of their own, see [mcp.md](mcp.md).
What a Session is, when it ends, and Webhooks and Schedules are in [triggers.md](triggers.md).

## Endpoints

| Method and path | Does |
|---|---|
| `POST /v1/messages` | A message for a pool or a Session, see below. 202. |
| `GET /v1/pools/{ns}/{pool}/queue` | `waiting` (with position), `running`, `maxSessions`, `counts` (`queued`, `running`, and `warm`: the empty Sessions of `warmSessions`, which are in neither list). |
| `GET /v1/queue/{item}` | One item with `state` and `reason`. |
| `PATCH /v1/queue/{item}` | `{"before": "<item>"}` or `{"first": true}`. 409 once claimed. |
| `DELETE /v1/queue/{item}` | 204; 409 once claimed. |
| `GET /v1/sessions?namespace=&pool=&agent=&phase=&label=k=v` | `sessions`, see [Sessions](#sessions). |
| `GET /v1/sessions/{ns}/{name}` | `uid`, `agent`, `labels`, `key`, `phase`, `run`, `position`, `unread`, `lastActivity`, `message`. |
| `GET /v1/sessions/{ns}/{name}/messages` | `messages` with `state` (`pending`, `delivered`, `unconfirmed`), `trigger`, `turnId` and, when a message was closed without running, `reason`. |
| `GET /v1/events?namespace=&session=` | Server-sent events of a Session, see below. |
| `GET /v1/sessions/{ns}/{name}/transcript` | The saved transcript (JSONL). |
| `POST /v1/sessions/{ns}/{name}/interrupt` | 409 when no turn runs. |
| `POST /v1/sessions/{ns}/{name}/stop` | 202, sets `spec.stop`. |
| `DELETE /v1/sessions/{ns}/{name}` | 202, deletes the Session and, through its finalizer, its data, all its runs in the history too. |
| `GET /v1/history` | Finished runs, newest end first. No token. |
| `GET /v1/history/{uid}/{run}` | The events of a run, in pages. No token. |
| `GET /v1/history/{uid}/{run}/{seq}` | One event in full. No token. |
| `DELETE /v1/history/{uid}/{run}` | 204, erases one run; admin token only; 409 while its Session exists. |
| `GET /v1/triggers` | The [trigger log](#triggers), newest first. |
| `GET /v1/triggers/{id}` | One entry with the whole event. |
| `GET /v1/pools?namespace=&after=` | The `SessionPool`s: `{"pools": [{"namespace", "name", "agent", "description", "chats"}]}`, ordered by `<namespace>/<name>`; admin token only. |
| `GET /v1/chats?namespace=&after=` | The rooms (`AgentsChat`), see [Chats](#chats); admin token only. |
| `GET /v1/chats/{ns}/{chat}/messages` | The messages of a room, newest first; admin token only. |
| `GET /v1/chats/{ns}/{chat}/messages/{id}` | One message; admin token only. |
| `GET /v1/usage` | What the monitored logins have used, see [Usage](#usage); admin token only. |
| `GET /v1/usage/tokens` | Tokens per day, Agent and model; admin token only. |
| `GET /healthz`, `/readyz` | No token. |

## Sessions

Only living Sessions are here. A Session that ended takes no message at once and is deleted
shortly after; from then on every call for it answers 404,
except the reads of the history (see [Alive or ended](triggers.md#alive-or-ended)).

Every entry of `GET /v1/sessions`, and the answer of `GET /v1/sessions/{ns}/{name}`, names the
`uid`, the `agent` and, when there are any, the `labels` and the `key` of the Session. The list is ordered by
namespace and name. The history of a Session is at `GET /v1/history/{uid}/{run}`: runs count from 1
and a run is there after it ended.

Every filter is optional. `label` can be repeated and all must match. `pool=` with an empty
value selects the Sessions without a pool. A `namespace` that is not served gives an empty
list. A query that cannot be parsed, a `label` without `=`, one key with two values and `ns`
(now `namespace`) are 400 `bad_request`.

## Context

`context` says how full each agent of a run is. A context is the input, cache read and cache
creation tokens of the agent's latest message, without the answer.

    {"main": {"model": "claude-x", "tokens": 80000, "firstTokens": 30000, "peakTokens": 120000,
              "windowTokens": 1000000, "compactions": 1,
              "growth": [{"tool": "Read", "tokens": 40000, "calls": 7}]},
     "subagents": [{"id": "a1", "type": "Explore", "parentId": "a0", "model": "claude-x", ...}]}

| Where | Of which run |
|---|---|
| `GET /v1/sessions`, `GET /v1/sessions/{ns}/{name}` | The current one, else the last that said it. |
| `GET /v1/history` | Each entry. |
| `GET /v1/history/{uid}/{run}` | Beside `events`, on the first page (without `after`). |

The MCP tools `session_list`, `session_get`, `history_list` and `history_get` give the same.

- `context` is absent while no usage was seen, and for runs of an older version.
- `windowTokens` is the model's window and absent while unknown. A percentage of it is of that
  window; Claude compacts earlier.
- `growth` is an estimate: what the context grew by between two messages, without the answer,
  split between the tools that ran in between by the size of their results. At most 8 tools,
  the rest under `other`.
- At most 50 subagents have an entry; the rest share the one with `id` `other`.
- The lists leave out the `growth` of the subagents only, not that of the main agent. An answer
  whose `context` would pass 24 KiB leaves out the `growth` of the subagents too.
- After a compaction `tokens` is an estimate until the next message: the size Claude gives for
  the compacted conversation plus `firstTokens`, at most `peakTokens`.
- The value lags by one message.

## Messages

`POST /v1/messages` takes `{id, namespace, text}` and exactly one target:

| Target | Does | Further fields |
|---|---|---|
| `pool` | Queues the message; it starts a Session, with `text` as its prompt. With a `key` it can go to a living one. | `priority`, `labels`, `key`, `followupText`, `trigger` |
| `session` | Stores the message for the living Session; it is delivered later. | `lane`: `next` (default) or `interrupt` |

A field of the other target is 400. 202 answers `{id, duplicate, state, position, session,
trigger}`, and `reason` when there is one. `id` is the caller's and dedupes: a repeat stores
nothing and answers with `duplicate: true`, also after the Session ended. `trigger` is the id of
the entry in the [trigger log](#triggers), left out when none is kept. With it a client finds
`sessionUid` and `run`, and so the history, after the Session is gone.

| Target | `state` | `session`, `position` |
|---|---|---|
| `pool` | Of the queue item: `queued`, `claimed`, `done`, `removed`. | `session` is empty while it waits; `position` is in the pool's queue, 0 once it left. The answer also has `item`, the id `/v1/queue` takes. A warm Session takes the message at once: `claimed`, with `session`. |
| `session` | Of the message: `pending`, `delivered`, `unconfirmed`. | The Session and its queue position, 0 when it does not wait. |

A message that joins a living Session through its `key` answers as one for the target `session`:
`state` is that of the message, `session` its name, also while it waits for a slot, `position` that
of the Session in the queue, and there is no `item`.

A message to an ended Session is 404 `not_found`, at once, also while it closes. A stopped or
deleted Session is ended as soon as that call answered. A Session in phase `Warm`, which no event
has taken yet, is 404 too.

A message to a pool whose Agent, login, rooms or anything else it needs is missing is 202
`queued`: it waits, the pool says why, and it starts when the object is there. See
[references.md](references.md).

### Keys

For the target `pool`:

```json
{"id": "...", "namespace": "sessions", "pool": "chat", "key": "matrix/owner",
 "text": "used when a session starts", "followupText": "used when it lives",
 "trigger": {"kind": "matrix", "name": "owner", "id": "$event", "from": "@anna:example.org"}}
```

- `key`: messages with the same pool and key go to the same Session while it is alive, else a new
  one starts. Looking it up and storing are one step, also with several API copies. Without `key`
  every message starts a Session. A [`Schedule` or `Webhook`](triggers.md#key) can have a `key` too.
  A key is 1 to 256 printable characters; those that start with
  `webhook/` or `schedule/` are the operator's (400). An empty one is none.
- `followupText` goes to the living Session; without it `text` is used for both. It needs `key`
  (400), and it is bound like `text`.
- `trigger`: what caused the message. A caller may set only the kind `matrix` (400 otherwise),
  with `name`, `id` and `from` of at most 256 characters each and without NUL. Without `trigger` the kind is `api`
  and its `id` that of the message.
- An `id` counts once per pool, whatever Session it went to.
- For a message that joins a living Session `priority` and `labels` have no effect.

Removing what a Session waits for ends the Session: its object is deleted, and the
[trigger log](#triggers) shows `failed`, `removed`. A removed continuation of a cut run is the
exception: the entry stays `started` with its `run`, as that run did happen, and the history of that
run says how it was cut. Messages that still wait show `failed`, `session_ended`.

Refusals are `{"error": "<code>"}`. Unknown body fields are 400: a sender cannot choose
MCP servers, egress or volumes. An `id` is 1 to 128 of `A-Z a-z 0-9 . _ : -` and does not start
with `aaso:` (400). `text` is at most 256 KiB (413);
`/exit`, `/quit`, `/login` and `/logout` are 422.

A token that opens nothing gets 404, whatever its body says. The requests with a body that one
API copy works on may declare 16 MiB together, those of one pool's token half of that; a request
without `Content-Length` counts as 2 MiB. One that does not fit gets 503 `too_many_requests`:
send it again. A refusal is sent once the body, up to 2 MiB of it, was read.
A read of the history that declares a body gets 400, after at most a second for that body.

## Triggers

`GET /v1/triggers?namespace=&kind=&name=&pool=&sessionUid=&run=&outcome=&since=&until=&limit=&after=`

One entry per event that started or fed a run, also for those that started nothing. The
[outcomes and reasons](triggers.md#the-trigger-log) are explained there. Both calls need the
admin token, or a pool token for the entries of its own pool.

Every filter is optional. The answer is `{"triggers": [...], "next": "..."}`, ordered by `at`,
newest first, and `since` and `until` (RFC 3339) select by it: `since` included, `until` not. A run
that a Schedule made up stands at its planned time. `limit` (1 to 200, default 50), `after` and
`next` work as in [the list of the history](#the-list).

```json
{"id": "0192f0c1-...",
 "trigger": {"kind": "webhook", "name": "github-issues", "id": "0192f0c1-...", "from": "", "at": "..."},
 "namespace": "sessions", "outcome": "started", "reason": "",
 "pool": "triage", "session": "session-...", "sessionUid": "...", "run": 1, "eraseAt": "..."}
```

`sessionUid` and `run` are what `/v1/history/{uid}/{run}` takes. While a new Session waits for a
slot they are `""` and `0`; `run` of a `sent` entry stays `0` until its message goes to a run.

`GET /v1/triggers/{id}` adds, for an event of a Webhook, `event` with `headers` and `body`: the
whole event, without masking and without the header that carries the login. `body` is the JSON as
it came, apart from white space; bytes that are no UTF-8 come as U+FFFD.

## Chats

Sessions send these messages among themselves, see [chat.md](chat.md); here they are only read.
All three need the admin token: a pool token gets 403 `admin_only`, since a room can span pools.

`GET /v1/chats` answers `{"chats": [{"namespace", "name"}]}`, ordered by `<namespace>/<name>`.
Both filters are optional; `after` is a `<namespace>/<name>`.

`GET /v1/chats/{ns}/{chat}/messages?sessionUid=&since=&until=&limit=&after=` answers
`{"messages": [...], "next": "..."}`, newest first. `sessionUid` selects what that Session sent or
got. `since` and `until` (RFC 3339) select by the time of sending: `since` included, `until` not.
`limit` is 1 to 200, default 50; a page also ends after 256 KiB of text, with at least one
message. Pass `next` as `after`. A deleted room still answers its messages.

A message is `{"id", "at", "from", "to", "text"}`. `from` and each entry of `to` are
`{"session", "sessionUid", "run", "pool"}`; `uid` and `run` are what `/v1/history/{uid}/{run}`
takes. `GET /v1/chats/{ns}/{chat}/messages/{id}` answers one. A message whose time is over is in
neither.

## Usage

Both need the admin token: a pool token gets 403 `admin_only`.

`GET /v1/usage` answers `{"usage": [...]}`, one entry per AgentAuth with `monitorUsage`, ordered
by namespace and name. With a subscription it is
`{"namespace", "auth", "kind": "percent", "windows": {"weekly": {"percent", "resetsAt", "at"}}}`:
the windows are `5h` and `weekly`, `at` is when the figure was reported, and a window without a
figure, or past its reset, is absent. With an API key it is
`{"namespace", "auth", "kind": "cost", "costUSD", "since"}`: the dollars since `since`, the 1st
of this month (UTC).

`GET /v1/usage/tokens?since=&until=&agent=&model=` answers
`{"tokens": [{"day", "agent", "model", "input", "output", "cacheRead", "cacheCreation"}]}`,
oldest first. Days are UTC, written as `2026-12-24`; `since` and `until` are both included and
default to the 1st of this month and today. More than 92 days, an `until` before `since`, or a day that cannot be read, is
400 `bad_request`. `agent` is `<namespace>/<name>`.

## What a Session can reach

The `methods` and `paths` of an egress rule bind only traffic that goes through the proxy,
which also adds the token. An agent can connect directly to any listed host, without a token,
and there no method or path rule applies. For this API it means: an agent whose rules list it
can read all of [History](#history) on the direct way too. For everything else the API asks for
a token.

## Events

`GET /v1/events?namespace=<ns>&session=<name>[&after=<run>.<seq>][&follow=false][&agent=main]`

Each event has the id `<run>.<seq>`, its type as `event:` and one JSON object as `data:`. The
stream starts with the history and follows the Session, also into later runs. When the Session ends, an
open stream still gets everything up to `run.complete` and then ends; once the Session is deleted a
new one gets 404. A Session deleted during a run (`DELETE` or `kubectl`) is the exception: the
stream ends at once with what was saved by then, without `run.complete`. The
token is
checked when the stream opens only: an open one goes on after the token changed. Resume with
`Last-Event-ID` or `after`; the header wins. `follow=false` ends after what exists now.
`agent=main` leaves out every event of a subagent (those with `agent_id`); they leave no gap,
and a stream resumed by id neither misses nor repeats one. Another value of `agent` is 400.

A stream also ends when its API copy stops, as in an upgrade: resume it the same way.

An event `gap` means the events up to its id are lost to the stream. `run.complete` closes a
run (its seq is 9223372036854775807); the events of the next run follow it. Comment lines are
heartbeats. A client that stops reading is disconnected: each write has 10 s to be taken.

One API copy serves at most 32 streams at once, at most 16 of them with the tokens of one pool
(an admin's streams count for the 32 only). Above that the answer is 503 `too_many_streams`.

Every object has `type`, `id` and `run`, set by the API; a pod cannot choose them. Events of
the pod and of the operator also have `time` (RFC 3339, UTC; `run.complete` has none), those of
the pod `seq`. Further
fields are there only when they say something:

| `type` | Fields |
|---|---|
| `run.ready` | `claude_session_id` |
| `run.boot_failed` | `reason` |
| `run.closing` | `reason` |
| `run.ended` | `reason`, `exit_code` (see [wrapper.md](wrapper.md)) |
| `run.continued` | `reason`, `restarts`, `limit` |
| `run.complete` | none: all of the run is in the archive |
| `session.started`, `session.changed` | `claude_session_id` (changed: for example after `/clear`) |
| `session.dead` | `reason` |
| `session.trimmed` | `reason`, `bytes` cut off an uploaded transcript, `claude_session_id` |
| `session.compacted` | `text`, the summary that replaced the conversation |
| `session.nudged` | `reason` (`idle`, `urgent_idle`, `size`), `context_tokens`, `turn_id`: the wrapper asked the agent to [compact](../README.md#self-compaction) |
| `session.close_requested` | `text`, the explanation the agent gave with [`self_close`](../README.md#self-command-and-self-close) |
| `hook.finished` | `phase` (`start`, `resume`, `stop`), `hook`, `text`, `is_error`, `reason`, `duration_ms` |
| `turn.started` | `turn_id`, `source` (`user`, `self`: Claude started it, or it is a self-command or the message after it, `nudge`), `text` for a slash command only |
| `turn.completed` | `turn_id`, `text` (the answer), `duration_ms` |
| `turn.failed` | `turn_id`, `reason`, `duration_ms` |
| `turn.interrupted` | `turn_id`, `duration_ms` |
| `message.confirmed` | `message_id`, `turn_id` |
| `message.delivered` | `message_id`, `turn_id`, `new_turn` |
| `message.dropped` | `message_id`, `turn_id`, `reason` |
| `message.queued` | `message_id`, `turn_id`, `text` |
| `user.message` | `text`, `source` (`user`, `self`: a self-command and the message after it, `stop`, `nudge`: a nudge to compact, `agent`: the prompt of a subagent, `system`: notifications and notes), `turn_id` |
| `agent.message` | `text`, `model`, `turn_id` |
| `agent.thinking` | `text`, `turn_id` |
| `agent.tool_use` | `tool_use_id`, `name`, `input`, `turn_id` |
| `agent.tool_result` | `tool_use_id`, `name`, `text`, `is_error`, `turn_id` |
| `agent.usage` | `message_id`, `model`, `usage` (`input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_creation_tokens`), `context_window` of the model (absent while unknown), `turn_id` |
| `session.compacted` | `text`, the summary; `pre_tokens` and `post_tokens`, the context before and after, when Claude said them |
| `usage.reported` | `windows` (`5h`, `weekly`, each `percent` and `resets_at` in Unix seconds), or `cost_usd`, the dollars added; only with a monitored login |
| `subagent.started`, `subagent.finished` | `agent_id`, `parent_tool_use_id`, `parent_agent_id`, `agent_type`, `description`, `depth`, `model` |
| `gap` | `seq`, the last one lost |

A record of the main agent outside a turn has no `turn_id`.

### The tree of agents

Every event of a subagent has `agent_id`; one without it belongs to the main agent.
`parent_tool_use_id` is the `tool_use_id` of the `agent.tool_use` that started the subagent,
and `parent_agent_id` the subagent that made that call (absent: the main agent). A subagent
that is woken again starts and stops again: expect several `subagent.started` and
`subagent.finished` for one `agent_id`. Events of different agents are in no fixed order, so
a child can show before the call that started it.

### What is cut or missing

- An event is at most 768 KiB: the end of `text` is cut, a too large `input` becomes a string
  with the start of its JSON, and `truncated` with `bytes`, the full size, say so. An
  `agent.tool_result` whose whole output could not be read has `truncated` without `bytes`.
- An MCP answer above Claude Code's token limit is shown as the file Claude Code saved: the
  JSON of its content blocks, not the text of the blocks.
- An MCP answer with text and an image can be cut by Claude Code itself, without a file and
  without `truncated`.
- The `text` of `hook.finished` is the last 16 KiB of the hook's output.
- A failed command keeps about 10,000 characters: Claude Code stores no more.
- `agent.thinking` is a summary of the thinking, and is there only when the model thinks.
- A run that sends more than 2 GiB loses its later `agent.*`, `user.*` and `subagent.*`
  events, which show as a `gap`.
- The files of subagents are saved at the end of a run only; a killed pod loses them, and so
  can a save that takes more than 15s. Their events up to then are in the log.
- The log is a record of what Claude wrote, not proof against an agent that edits its own
  files.

## History

A finished run stays readable for the `historyHours` of its pool, counted from its end, also
when its Session is gone. The hours are fixed when the run ends: a later change of the pool does
not move it. A Session without a pool has the hours of `--default-history-hours`. With 0 hours,
and for a run that ends after its pool was deleted, there is no history. A run whose time is
over is gone from every read of the history at once. Its data is erased within the next hour if
its Session is gone; while the Session exists only the entry in the history goes, and its events
stay readable at `/v1/events` with a token. A run in progress is not listed. A run that never
started (`boot_failed`, `never_started`) is listed too, with little or no content. A Session that
was removed from the queue or stopped before its first try has no run.

Reading needs no token; who can reach the API port can read
(see [README](../README.md#history)).

Deleting a Session (`DELETE /v1/sessions/{ns}/{name}` or `kubectl delete`) erases all its runs.
The end of a Session does not, a stop included. `DELETE /v1/history/{uid}/{run}` erases one run of
a Session that is gone. After a `DELETE` of a running Session its earlier runs stay readable until
its pod is gone.

### The list

`GET /v1/history?namespace=&agent=&pool=&label=k=v&since=&until=&limit=&after=`

Every filter is optional. `label` can be repeated and all must match. `since` and `until`
(RFC 3339) select by the end of the run: `since` included, `until` not. `limit` is 1 to 200,
default 50. The answer is `{"runs": [...], "next": "..."}`; pass `next` as `after` for the
following page. Without `next` there is none.

An entry of `runs`:

| Field | Is |
|---|---|
| `uid`, `run` | What names the run in the addresses. |
| `namespace`, `session` | The Session. |
| `agent`, `pool` | Names; `pool` is empty without one. |
| `labels` | Those of the Session. |
| `prompt` | The first 200 characters of the prompt of the Session, the same for each of its runs. Only known token shapes are masked in it. |
| `trigger` | What started the Session, see [triggers.md](triggers.md#what-triggered-a-session). |
| `message` | What the status of the Session said, for example why the image could not be pulled; for `self_closed` the first 4096 characters of the agent's explanation. |
| `reason` | Why it ended: `idle`, `self_closed`, `stopped`, `claude_died`, `boot_failed`, `never_started`, `interrupted`, `aborted`, `lost` (the `reason` of `aaso_runs_total`). |
| `startedAt`, `endedAt`, `eraseAt` | RFC 3339. |

### The events of a run

`GET /v1/history/{uid}/{run}?view=&type=&after=` answers `{"events": [...], "next": 17}`.

- `view` is `short` (default) or `full`. `full` returns each event as
  [Events](#events) describes it, with its `id` and `run`.
- `type` keeps only events of that type; repeat it for more. It filters what the view has: a type
  the short form leaves out gives nothing there.
- A page holds up to 256 KiB of events in the short view and 4 MiB in the full one, and at
  least one event if it has one to show. The commas between events count. It also ends after
  32 MiB of the log were read, so a page can be empty and still have a `next`. Pass `next` as
  `after` until there is none.

The short form:

| `type` | Kept beside `id`, `type`, `time`, `turn_id`, `agent_id` |
|---|---|
| `user.message`, `agent.message`, `session.compacted`, `session.close_requested` | `source`, `text` up to 4096 bytes |
| `turn.started` of a slash command | `source`, `text` up to 4096 bytes |
| `agent.tool_use` | `tool_use_id`, `name`, `input`: the first 200 characters of its JSON, as a string |
| `agent.tool_result` | `tool_use_id`, `name`, `is_error`, `bytes`, `text`: the first 200 characters |
| `turn.completed`, `turn.failed`, `turn.interrupted` | `reason`, `duration_ms`; the answer is in the last `agent.message` |
| `subagent.finished` | `parent_tool_use_id`, `parent_agent_id`, `agent_type`, `description`, `reason` |

All other events are left out. Every other string is cut to 200 characters too. A field that is
empty, zero or false is absent, except `duration_ms`, which can be 0. `cut: true` says that the short form cut something,
`truncated: true` that the log already had it cut. `bytes` is the full size of `text` or
`input`: always there for a tool result, elsewhere when it was cut.

To see a cut event in full, take its id, which is `<run>.<seq>`, and ask
`GET /v1/history/{uid}/{run}/{seq}`. The answer is the event object, as in `view=full`.

What the log lacks ([What is cut or missing](#what-is-cut-or-missing)), history lacks too.

### Limits and codes

One API copy serves at most 8 of the three reads at once; a further one gets 503
`too_many_requests`. A request has 30 seconds.

| Code | When |
|---|---|
| 400 `bad_request` | A query that cannot be parsed (a bad escape, a semicolon, too many parameters), or a bad `limit` (outside 1 to 200), time, cursor, `label` (no `=`, or one key with two values), `view` or `after`. |
| 401 | `DELETE` without a token. |
| 403 `admin_only` | `DELETE` with another token than the admin's, a pool token included. |
| 404 `not_found` | No such run or event, its time is over, or its namespace is not served. |
| 409 `session_exists` | `DELETE` of a run whose Session exists. |
| 503 `too_many_requests` | All 8 places are taken. |
| 504 `timeout` | The read did not finish in its 30 seconds. |

## What runs once

| What | Guarantee |
|---|---|
| Message to a pool (`id`) | Taken once per pool: one Session, or one message of the living Session of its `key`. A repeat answers with the first, until 720h after its Session ended. |
| Message to a Session (`id`) | One message of its Session; a repeat stores nothing, and answers `duplicate` until 720h after the end. A new Session of the same name starts afresh. |
| Starting prompt | The first message of its Session, with the guarantees of a message. |
| Run of a Schedule | Once per planned time. |
| Delivery of a Webhook | Not deduped: a sender that repeats it starts it twice. |
| Message that is `pending` | Sent until Claude has recorded it. It stays `pending` until then; a pod that may have it is asked, the message is not typed twice. One typed during a long tool call waits for its end, and later messages wait behind it; the `interrupt` lane does not. |
| Message that is `delivered` | Claude recorded it; a resumed conversation has it. If its run dies before the transcript is saved, it is `pending` again and runs again. |
| Slash or shell command, as message or prompt | At most once. |

A message that an interrupt stopped before Claude recorded it is `delivered` with `reason`
`interrupted` and is not sent again.

A slash command is never repeated. Custom commands, skills, `/compact` and `/clear` are
`delivered` once recorded; others (`/cost`, `/model`) leave no record and are `unconfirmed`
(it may or may not have run; send it again with a new `id` if it should).

A [shell command](wrapper.md#shell-commands) (`!`) is never repeated either. It is `delivered`
once it is over, but one sent into a running turn is `unconfirmed` at once. One that runs longer than 30 seconds is `unconfirmed`, though it runs on; until
then other messages to its Session wait. Its output is in the history all the same.

The transcript of a running Session is saved right after a message is delivered, every
`--save-interval` (30s) while it grows, and at the end of each turn.

## When a run is cut

A run that the operator did not end is cut: the pod is lost, deleted or out of memory, its node is
drained, the operator is upgraded in a way that ends the run, Claude dies. The operator continues
the Session by itself, after 30s, 2m, and 8m for every further time, with the saved transcript; the
`resumeHooks` run then. Continuations go before new work in the queue.

When a turn was unfinished, it sends one message first: that the run was interrupted, that the
outcome of a command that was running is unknown and should be checked before it is repeated, and
to go on with the task. A starting prompt that was never recorded is sent instead of that note;
waiting messages follow. `status.restarts` counts this, the condition `Interrupted` shows it, and
the new run starts its events with

```json
{"type":"run.continued","run":2,"restarts":1,"limit":3,"reason":"the pod was lost","time":"..."}
```

A Session that was idle when its pod went away gets a new pod and is idle again. Nothing is typed.
If its wrapper ended with exit code 0, as on a drained node, this counts against no limit.

At most `spec.maxCrashRestarts` of the Agent (default 3, 0 never continues) cut runs in a row are
continued without a completed turn; a completed turn resets the count. Then the Session ends: its
object is deleted, and the history says why. The limit of the Agent at the time the run ends
counts; raising it later changes nothing. A stopped or deleted Session is not continued, and an
interrupted turn is not run again: the Session goes on and is idle.

What remains:

- A command that was running may or may not have had its effect.
- Up to one save interval of the conversation can be lost.
- Messages typed before a `/clear` in a run that dies can be lost.

## When a run fails

A run whose Claude never got ready (boot failure, no start, start timeout, a wrapper that speaks
another protocol) is repeated after 30s, doubled each time up to 30m. An Agent that was changed
meanwhile counts at the next try. After 8 tries, one to two and a half hours, the Session ends, and
a changed Agent does not bring it back. Each try has its entry in the history, with `reason` and
`message`.

A pod that breaks the protocol while it runs ends the Session at once.

`message` reads `the last history was not saved: the next run resumes from older history` when the
last transcript could not be saved.

## Items

`GET /v1/queue/{item}` and the answer to a repeated message to a pool give the item's `state` (`queued`,
`claimed`, `done`, `removed`). A removed item ends its Session. `reason` is set when the operator removed it: `pool_deleted`,
`namespace_not_watched` or `invalid_session`. Items of a pool that is not `Accepted` wait.

## Send a prompt and follow the answer

```sh
API=https://operator.example
AUTH="Authorization: Bearer $POOL_TOKEN"

MESSAGE='{"id":"ticket-42","namespace":"team","pool":"reviews","text":"Summarise the open tickets"}'

item=$(curl -sf -H "$AUTH" "$API/v1/messages" -d "$MESSAGE" | jq -r .item)

# The Session exists once the item leaves the queue: repeating the request returns its name.
until session=$(curl -sf -H "$AUTH" "$API/v1/messages" -d "$MESSAGE" | jq -r .session) && [ -n "$session" ]; do
  sleep 2
done

# 404 until the Session object is there.
until curl -sf -o /dev/null -H "$AUTH" "$API/v1/sessions/team/$session"; do sleep 2; done
curl -N -H "$AUTH" "$API/v1/events?namespace=team&session=$session"
```

The answer of a turn is the `text` of its `turn.completed` event. Once the Session ended, its
events are in the [history](#history): `GET /v1/triggers/{id}` with the `trigger` of the answer
gives `sessionUid` and `run`.
