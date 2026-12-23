# Wrapper

One process per pod. It drives interactive Claude Code in a PTY and serves it over HTTP on
`WRAPPER_LISTEN`. The API has no authentication: reach it only over a trusted network.

| Request | Does |
|---|---|
| `PUT /v1/transcript?claude_session_id=<uuid>` | upload a transcript to resume, before start |
| `GET /v1/transcript` | the current transcript (JSONL), id in `X-Claude-Session-Id` |
| `POST /v1/start` `{"resume"}` | boot claude, once; `resume` may be empty. It types nothing |
| `POST /v1/messages` `{"id","text","lane"}` | start a turn or type into the running one; `lane` is `next` or `interrupt` |
| `GET /v1/messages/{id}` | the state of a message |
| `POST /v1/interrupt` | stop the running turn |
| `POST /v1/saved` `{"seq"}` | the caller has every event up to `seq`: the process may end. 409 `not_ended` before `exited` or for a smaller `seq` |
| `GET /v1/events` | server-sent events, resumable with `Last-Event-ID` |
| `GET /v1/state`, `/healthz`, `/readyz` | status; `state` has `background`, the unfinished background tasks, `run_id`, `last_seq`, the newest event, `ready_once` and `transcript_bytes` |

`WRAPPER_PROTOCOL` must be `3`, the protocol of this wrapper, or the process does not start. Every
answer names it as `X-Aaso-Protocol`, and the operator gives up a run whose wrapper names another.

`WRAPPER_RUN_ID` names the run of the pod. It is returned as `X-Aaso-Run` on every answer, and a
request with another `X-Aaso-Run` is refused with 421 `wrong_run`: pod addresses are reused.
Without the header a request is served.

`/exit`, `/quit`, `/login` and `/logout` are refused. Text starting with `!` is typed after a
space, so claude never runs it in the shell. A turn ended by an API error is `turn_failed`.

## Messages

The starting prompt is the first message. `/v1/start` answers before claude is up: wait for
`ready_once` or `session_ready`, before which a message is refused with 409 `not_ready`. An id
is 1 to 128 of `A-Z a-z 0-9 . _ : -`, chosen by the caller.

`POST /v1/messages` answers 202 `{disposition, turn_id, confirmed, state}` once claude has
recorded the text, at most `WRAPPER_CONFIRM_TIMEOUT` (30s) after typing it. Give the request a
longer timeout than that. A text typed into a running turn is answered at once, as `typed`.

| `state` | Meaning |
|---|---|
| `unknown` | never typed: send it |
| `typed` | claude has it in memory only: a crash loses it |
| `confirmed` | it is in the transcript: a resume of that transcript knows it |
| `dropped` | claude gave it up: it exited, the turn failed or was interrupted first |

The proof is the marker `<!-- aaso message: <id> -->` in a `user` record or a `queued_command`
attachment of the transcript, and `message_confirmed` follows it. The `UserPromptSubmit` hook
is no proof: on Claude Code 2.1.357 a message queued during a turn is at that point only in
memory, and a resume does not replay its `queue-operation` record. An idle claude records a
message within a second (about 6s for the first of a conversation); one typed into a running
turn is recorded at the next tool boundary, or when the turn ends, so it can stay `typed` for
as long as a tool or a reply takes. It may still become `confirmed` later, even from `dropped`.
A repeated id is never typed again: it answers `disposition: duplicate` with the present state.
`message_dropped` names a message to send again under a new id; a turn interrupted before
claude recorded its text drops it without that event.

`disposition` is `started`, `delivered`, `duplicate` or `queued`. A slash command is confirmed
only when typed to an idle claude that records it: custom commands, skills, `/compact` and
`/clear`. Commands the screen handles alone (`/cost`, `/model`, an unknown one) leave no
record and stay `typed`; the request returns when their turn ends, about 12s. `queued` is a
slash command typed into a running turn: claude reports nothing that names it, so
`message_queued` is its last event, it stays `typed` and the request returns at once.

After an interrupted or crashed run the caller continues the conversation with a message of its
own, sent like any first message.

## Transcripts

`GET /v1/transcript` returns whole lines only and may be read every few seconds during a turn.
`claude_session_id` with `transcript_bytes` of `/v1/state` tells whether it changed; the id
changes on `/clear`. Claude Code 2.1.357 resumes every prefix of whole lines that holds a
`user` or `assistant` record: after a prompt without a reply, after a tool call without its
result, between parallel results and with a subagent running (the subagent's own work is not
in the file and is lost). Claude closes what is open itself. `PUT` cuts an unfinished last line
off; a file without any such record, which claude refuses to resume, is left out altogether and
`/v1/start` with that id starts a new conversation under it. `transcript_trimmed` reports either,
with `reason` `cut_line` or `no_conversation` and the `bytes` cut.

## Events

Every event has `type`, `seq` (also the SSE `id`) and `time` (RFC 3339, UTC, milliseconds).
A `gap` event means earlier events were dropped from the buffer. `script_finished` reports one
lifecycle hook: `script` is its phase (`start`, `resume`, `stop`), `hook` its name, `text` the
last 16 KiB of its output, redacted, `duration_ms` how long it ran, and `is_error` with `reason`
say that it failed.

`session_ready` follows the first time claude is up; `/v1/state` then says `ready_once: true`
(`/v1/start` answers before the boot). `exited` is the last event, with `reason` and
`exit_code`. An event above 768 KiB is sent without its `input` and with a shortened `text`,
marked `truncated`.

## Exit codes

| Code | `reason` of `exited` | When |
|---|---|---|
| 0 | `idle_timeout`, `signal` | idle for `WRAPPER_IDLE_TIMEOUT` (1h, `0` disables), or SIGTERM while no turn ran |
| 1 | `claude_died` | claude died after it was ready; also when the wrapper itself cannot start (no events) |
| 3 | `boot_failed` | claude never became ready, a failing start or resume hook included |
| 4 | `start_timeout` | no `/v1/start` within `WRAPPER_START_TIMEOUT` (15m, `0` waits for ever); the idle timeout does not run before the start |
| 5 | `interrupted` | SIGTERM cut a running turn or a message short |

A turn may run as long as it likes unless `WRAPPER_TURN_MAX` (a duration, default `0`: off) says
otherwise.

## Closing

From the moment it closes (`exiting`), messages and interrupts are refused with 409. On SIGTERM,
when claude was ready and `WRAPPER_STOP_MESSAGE` is set, that text is typed into the
conversation on the interrupt lane, without an Escape, with the id `aaso:stop:<uuid>`. The
wrapper waits for claude to record it and be ready again, or for a dialog or claude's end. Then
it ends the turn that still runs and claude with its background work, runs the stop hooks,
publishes `exited` and waits for `POST /v1/saved`.

`WRAPPER_STOP_GRACE` (`180s`) is the time for all of that, G, counted from the signal: the message
has until 2/3 G, the hooks until 8/9 G, `saved` until G minus 2s (G/15 when that is less). Without
a message the hooks have 2/9 G and `saved` until G/3. Give the pod a grace period of G.

## What the operator accepts from a pod

The agent runs as the same user as the wrapper and could take over its port, so
`internal/wrapperclient` trusts no answer: 64 KiB of headers and of a small answer, 1 MiB per
event line, 256 MiB of transcript, seqs from 1 that only increase (after a `gap`, past its id),
no redirects, 1m per call, 5m per transcript and 45s of silence on the event stream. Breaking
a size or seq rule is `ErrViolation`, which is final for the run.

## Background work

The idle timer does not start while work claude started is unfinished: background shells,
subagents, monitors and scheduled wakeups. A task counts for at most `WRAPPER_BACKGROUND_MAX`
(`4h`, `0` no limit). The list comes from the `Stop` hook; the starts and task notifications
seen between stops cover interrupted and failed turns. Not seen: processes a command detaches
by itself (`nohup cmd &`, `setsid`).

## MCP servers

`WRAPPER_MCP_CONFIG` names a `{"mcpServers":{...}}` file, passed as `--mcp-config`. A missing
or invalid file fails the boot.

## Lifecycle hooks

`WRAPPER_HOOK_DIR` holds files named `<phase>-<NN>-<name>`, phase `start`, `resume` or `stop`.
The files of a phase run one by one, sorted by name, in the workdir with claude's environment. A
file without `#!` runs as `/bin/sh <file>`.

`start`, or `resume` when `/v1/start` names a session, runs before claude launches. The first
failure ends the list and fails the boot; all of them together have `WRAPPER_HOOK_TIMEOUT`
(`10m`).

`stop` runs after claude stopped, on every exit of a process that was started, with
`AASO_STOP_REASON` set to `idle_timeout`, `signal` or `failed`. Every one runs, and their
failures change nothing else. All of them share the time until the end of the hooks (see
Closing): each gets the time left divided by the hooks left.

The output of a hook also goes to the log, one line per output line (`hook output` with `phase`,
`hook` and `line`), redacted, the last 64 KiB at most.

Also read: `WRAPPER_WORKDIR` (`/workspace`), `WRAPPER_CLAUDE_BIN` (`claude`),
`CLAUDE_CONFIG_DIR`. Everything but `WRAPPER_*` is passed to claude.
