# Operator API

Clients talk only to this API, never to session pods. Every `/v1` call needs
`Authorization: Bearer <token>`: the admin token, or the token of one SessionPool
(`spec.accessTokenSecretRef`; a rotation takes effect within a minute). A pool token sees
its pool, items and Sessions only; everything else answers 404. There are no query tokens.

## Endpoints

| Method and path | Does |
|---|---|
| `POST /v1/messages` | A message for a pool or a Session, see below. 202. |
| `GET /v1/pools/{ns}/{pool}/queue` | `waiting` (with position), `running`, `counts`, `maxSessions`. |
| `GET /v1/queue/{item}` | One item with `state` and `reason`. |
| `PATCH /v1/queue/{item}` | `{"before": "<item>"}` or `{"first": true}`. 409 once claimed. |
| `DELETE /v1/queue/{item}` | 204; 409 once claimed. |
| `GET /v1/sessions?ns=&pool=&phase=` | `sessions`. |
| `GET /v1/sessions/{ns}/{name}` | `phase`, `run`, `position`, `unread`, `lastActivity`, `message`. |
| `GET /v1/sessions/{ns}/{name}/messages` | `messages` with `state` (`pending`, `delivered`, `unconfirmed`), `turnId` and, when a message was closed without running, `reason`. |
| `GET /v1/sessions/{ns}/{name}/events` | Server-sent events, see below. |
| `GET /v1/sessions/{ns}/{name}/transcript` | The saved transcript (JSONL). |
| `POST /v1/sessions/{ns}/{name}/interrupt` | 409 when no turn runs. |
| `POST /v1/sessions/{ns}/{name}/stop` | 202, sets `spec.stop`. |
| `DELETE /v1/sessions/{ns}/{name}` | 202, deletes the Session and, through its finalizer, its data. |
| `GET /healthz`, `/readyz`, `/metrics` | No token. |

## Messages

`POST /v1/messages` takes `{id, namespace, text}` and exactly one target:

| Target | Does | Further fields |
|---|---|---|
| `pool` | Queues the message; it starts a Session, with `text` as its prompt. | `priority`, `labels` |
| `session` | Stores the message for the Session; it is delivered later. | `lane`: `next` (default) or `interrupt` |

A field of the other target is 400. 202 answers `{id, duplicate, state, position, session}`,
and `reason` when there is one. `id` is the caller's and dedupes: a repeat stores nothing and
answers with `duplicate: true`.

| Target | `state` | `session`, `position` |
|---|---|---|
| `pool` | Of the queue item: `queued`, `claimed`, `done`, `removed`. | `session` is empty while it waits; `position` is in the pool's queue, 0 once it left. The answer also has `item`, the id `/v1/queue` takes. |
| `session` | Of the message: `pending`, `delivered`, `unconfirmed`. | The Session and its queue position, 0 when it does not wait. |

Removing what a Session waits for: a Session created as a CR that never ran becomes
`Finished` with the message `removed from the queue` (it is not deleted). A removed resume
stays removed, and the messages sent before the removal stay pending. In both cases a newer
message queues the Session again.

Refusals are `{"error": "<code>"}`. Unknown body fields are 400: a sender cannot choose
MCP servers, egress or mounts. An `id` is 1 to 128 of `A-Z a-z 0-9 . _ : -` and does not start
with `aaso:` (400). `text` is at most 256 KiB (413);
`/exit`, `/quit`, `/login` and `/logout` are 422.

## What a Session can reach

The `methods` and `paths` of an egress rule bind only traffic that goes through the proxy,
which also adds the token. An agent can connect directly to any listed host, without a token,
and there no method or path rule applies.

## Events

Each event has the id `<run>.<seq>`, its type as `event:` and the JSON of the wrapper as
`data:`. The stream starts with the history and follows the Session, also into later runs.
Resume with `Last-Event-ID` or `?after=<run>.<seq>`; `?follow=false` ends after what exists
now. An event `gap` means the events up to its id are lost. `run.complete` closes a run (its
seq is 9223372036854775807); the events of the next run follow it. Comment lines are
heartbeats.
A client that stops reading is disconnected.

## What runs once

| What | Guarantee |
|---|---|
| Message to a pool (`id`) | One item and one Session; a repeat answers with the first, until 720h after its Session is gone. |
| Message to a Session (`id`) | One message of its Session; a repeat stores nothing. |
| Starting prompt | The first message of its Session, with the guarantees of a message. |
| Message that is `pending` | Sent until Claude has recorded it. It stays `pending` until then; a pod that may have it is asked, the message is not typed twice. One typed during a long tool call waits for its end, and later messages wait behind it; the `interrupt` lane does not. |
| Message that is `delivered` | Claude recorded it; a resumed conversation has it. If its run dies before the transcript is saved, it is `pending` again and runs again. |
| Slash command, as message or prompt | At most once. |

A message that an interrupt stopped before Claude recorded it is `delivered` with `reason`
`interrupted` and is not sent again.

A slash command is never repeated. Custom commands, skills, `/compact` and `/clear` are
`delivered` once recorded; others (`/cost`, `/model`) leave no record and are `unconfirmed`
(it may or may not have run; send it again with a new `id` if it should).

The transcript of a running Session is saved right after a message is delivered, every
`--save-interval` (30s) while it grows, and at the end of each turn.

## When a run is cut

A run can end with a turn unfinished: the pod is lost or out of memory, its node is drained,
Claude dies. The operator then resumes the Session by itself, after 30s, 2m, and 8m for every
further time, and sends one message first: that the run was interrupted, that the outcome of a
command that was running is unknown and should be checked before it is repeated, and to go on
with the task. A starting prompt that was never recorded is sent instead of that note; waiting
messages follow. `status.restarts` counts this, the condition `Interrupted` shows it, and the
new run starts its events with

```json
{"type":"run.continued","run":2,"restarts":1,"limit":3,"reason":"the pod was lost","time":"..."}
```

At most `spec.maxCrashRestarts` of the Agent (default 3, 0 never continues) runs in a row are
continued without a completed turn; a completed turn resets the count. Then the Session stays
`Failed`, `message` names the limit, and a new message starts it again. Raising the limit
alone does not. A stopped or deleted Session and an interrupted turn are not continued.

What remains:

- A command that was running may or may not have had its effect.
- Up to one save interval of the conversation can be lost.
- Messages typed before a `/clear` in a run that dies can be lost.

## When a run fails

A run whose Claude never got ready (boot failure, no start, start timeout) is repeated after
30s, doubled each time up to 30m. After 8 in a row the Session stays `Failed`, with the reason
in `message`, until a newer message or a changed Agent. Other failed runs that were not cut
resume with the next message; a run given up because its pod broke the protocol waits for a
newer one. `message` reads `the last history was not saved: the next run
resumes from older history` when the last transcript could not be saved.

## Items

`GET /v1/queue/{item}` and the answer to a repeated message to a pool give the item's `state` (`queued`,
`claimed`, `done`, `removed`). `reason` is set when the operator removed it: `pool_deleted`,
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
curl -N -H "$AUTH" "$API/v1/sessions/team/$session/events"
```

The answer of a turn is the `text` of its `turn.completed` event.
