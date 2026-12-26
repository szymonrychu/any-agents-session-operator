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
| `POST /v1/close` | end an idle run: 202, also repeated; 409 `busy` while `idle_ms` is 0 for work that runs, 409 `not_started` before the start |
| `POST /v1/saved` `{"seq"}` | the caller has every event up to `seq`: the process may end. 409 `not_ended` before `run.ended` or for a smaller `seq` |
| `GET /v1/events` | server-sent events, resumable with `Last-Event-ID` |
| `GET /v1/subagents` | the subagent files of this run, `application/gzip`: a tar of `<claude session id>/agent-<id>.jsonl` and `.meta.json`; 404 `no_subagents` |
| `GET /v1/state`, `/healthz`, `/readyz` | status; `state` has `background`, the unfinished background tasks, `run_id`, `last_seq`, the newest event, `ready_once`, `transcript_bytes`, `self_close` `{"explanation"}` (the first 4096 characters) once the agent asked to end, and `idle_ms`: 0 while a turn, a delivery, the boot or background work runs, else the time since the last of them ended; with `self_close`, background work does not count |

`WRAPPER_PROTOCOL` must be `4`, the protocol of this wrapper, or the process does not start. Every
answer names it as `X-Aaso-Protocol`, and the operator gives up a run whose wrapper names another.

`WRAPPER_RUN_ID` names the run of the pod. It is returned as `X-Aaso-Run` on every answer, and a
request with another `X-Aaso-Run` is refused with 421 `wrong_run`: pod addresses are reused.
Without the header a request is served.

`/exit`, `/quit`, `/login` and `/logout` are refused. Text starting with `!` is a
[shell command](#shell-commands). A turn ended by an API error is `turn.failed`.

## Messages

The starting prompt is the first message. `/v1/start` answers before claude is up: wait for
`ready_once` or `run.ready`, before which a message is refused with 409 `not_ready`. An id
is 1 to 128 of `A-Z a-z 0-9 . _ : -`, chosen by the caller.

`POST /v1/messages` answers 202 `{disposition, turn_id, confirmed, state}` once claude has
recorded the text, at most `WRAPPER_CONFIRM_TIMEOUT` (30s) after typing it. Give the request a
longer timeout than that. A text typed into a running turn is answered at once, as `typed`.

| `state` | Meaning |
|---|---|
| `unknown` | never typed: send it |
| `typed` | claude has it in memory only: a crash loses it |
| `confirmed` | it is in the transcript: a resume of that transcript knows it |
| `dropped` | claude gave it up: it exited, the turn failed or was interrupted first, or never recorded it |

A slash command is typed as several pastes of at most 400 runes and 2 line breaks, since Claude
Code 2.1.357 runs none in a paste over 800 UTF-16 units or 2 line breaks, which it marks as pasted
content; every other text stays one paste. Recheck these limits at each Claude Code version bump.

The proof is the marker `<!-- aaso message: <id> -->` in a `user` record or a `queued_command`
attachment of the transcript, and `message.confirmed` follows it. The `UserPromptSubmit` hook
is no proof: on Claude Code 2.1.357 a message queued during a turn is at that point only in
memory, and a resume does not replay its `queue-operation` record. An idle claude records a
message within a second (about 6s for the first of a conversation); one typed into a running
turn is recorded at the next tool boundary, or when the turn ends, so it can stay `typed` for
as long as a tool or a reply takes. It may still become `confirmed` later, even from `dropped`.
A repeated id is never typed again: it answers `disposition: duplicate` with the present state.
`message.dropped` names a message to send again under a new id; a turn interrupted before
claude recorded its text drops it without that event. A
message typed into a turn that claude has not recorded 10s after the turn's end, with no other
turn running, is given up with that event too.

`disposition` is `started`, `delivered`, `duplicate` or `queued`. A slash command is confirmed
only when typed to an idle claude that records it: custom commands, skills, `/compact` and
`/clear`. Commands the screen handles alone (`/cost`, `/model`, an unknown one) leave no
record and stay `typed`; the request returns when their turn ends, about 12s. `queued` is a
slash or shell command typed into a running turn: claude reports nothing that names it, so
`message.queued` is its last event, it stays `typed` and the request returns at once.

After an interrupted or crashed run the caller continues the conversation with a message of its
own, sent like any first message.

## Shell commands

A text that starts with `!` runs in the shell mode of Claude Code, for every caller. It is typed
as it came, without a marker. Control, format and other invisible characters are dropped from it,
white space stays. A lone `!` is ordinary text.

| Case | What happens |
|---|---|
| `!cmd` or `! cmd` to an idle session | It runs at once, without a permission rule. Then Claude answers by itself and may use tools. |
| The command is over | The records `<bash-input>` and `<bash-stdout>` are written together, not before. The message is `confirmed`. |
| The turn is over | The `Stop` hook after Claude's answer. There is no `UserPromptSubmit`. |
| `respondToBashCommands: false` in `claudeSettings` | A record `<local-command-caveat>` comes first, no answer and no `Stop`. The turn is over with `<bash-stdout>`. |
| Longer than 30 seconds | The message is not confirmed in time, though the command runs on. |
| Longer than 2 minutes | It goes on in the background; the record says so. |
| Interrupted | No hook, no record. The command is back in the input box, which the wrapper empties before each prompt. |
| Sent into a running turn | It runs after it, as a turn Claude starts itself. The answer is `queued`. |
| White space in front | Ordinary text. |
| Invisible character in front | The wrapper drops it. |

A command sent right after a turn that has a queued command may be `confirmed` and completed by
the record of the queued one: its own answer then comes as a turn of source `self`, and if the pod
dies in between it counts as `delivered` without having run.

## Self-commands

`WRAPPER_SELF_COMMAND` is the list of allowed commands as JSON, `[]` for an empty one (see
[the README](../README.md#self-command-and-self-close)). With it set, the wrapper serves an MCP
server `session` on a free port of `127.0.0.1` with the tools `self_command` and `self_close`
(see also [the nudges](#nudges-to-compact), which give `self_command` without it).
The same server has the [chat tools](#chat-tools).

A command is held until the running turn is over and then typed as a turn of its own, followed
by the next message. The order is: a message typed into the running turn that claude has not
read yet, the command, the next message, waiting messages. From the call until the next message
is typed, `POST /v1/messages` answers 409 `busy`, on both lanes. One exception: when no turn
runs and the command waits only for a message that claude never read, a message is taken; while
its turn runs it is 409 again, and at its end the unread one is dropped and the command starts.
While a turn runs, `POST /v1/interrupt`
drops the commands, the next message and the wish to close; with no turn running it answers 409
`no_turn` and drops nothing.

The turns of the command and of the next message, and their `user.message`, have the source
`self`; the message has the id `aaso:self:<random>`. Claude Code 2.1.357 writes the records of a
compaction after its turn: `session.compacted` carries the `turn_id` of the turn after it.

## Nudges to compact

`WRAPPER_SELF_COMPACTION` is JSON with `minTokens`, `idleAfter`, `urgentIdleAfter` (both in
nanoseconds), `maxTokens` and `repeatTokens` (see
[the README](../README.md#self-compaction)). With it set, the wrapper checks every minute, types
the nudge that is due with a message id `aaso:nudge:<random>` and the source `nudge`, and
publishes `session.nudged`. The server `session` then has `self_command`, which allows `/compact`
with a text on top of `WRAPPER_SELF_COMMAND`, and the settings of claude get
`autoCompactEnabled: true`, `autoCompactWindow: 1000000` and `idleCompaction: false`.
`idle_ms` of `/v1/state` goes on over a nudge, its answer and its `/compact`, unless the agent did
other work in between.

## Chat tools

With `WRAPPER_CHAT_URL` set, the server `session` has the tools `chat_members`, `chat_send` and
`chat_history`, with or without `WRAPPER_SELF_COMMAND` (see [chat.md](chat.md)). A call is a
`POST` to that address followed by `members`, `send` or `history`, with the arguments as body and
the placeholder `aaso-egress-placeholder` as bearer token, which the sidecar replaces with the
key of the run. The answer is passed back as it is; a refusal is the tool error `<code>:
<message>`. A call has 30s and is not repeated: a send that is repeated would arrive twice.

## Transcripts

`GET /v1/transcript` returns whole lines only and may be read every few seconds during a turn.
`claude_session_id` with `transcript_bytes` of `/v1/state` tells whether it changed; the id
changes on `/clear`. Claude Code 2.1.357 resumes every prefix of whole lines that holds a
`user` or `assistant` record: after a prompt without a reply, after a tool call without its
result, between parallel results and with a subagent running (the subagent's own work is not
in the file and is lost). Claude closes what is open itself. `PUT` cuts an unfinished last line
off; a file without any such record, which claude refuses to resume, is left out altogether and
`/v1/start` with that id starts a new conversation under it. `session.trimmed` reports either,
with `reason` `cut_line` or `no_conversation` and the `bytes` cut.

## Events

Every event has `type`, `seq` (also the SSE `id`) and `time` (RFC 3339, UTC, milliseconds).
A `gap` event means earlier events were dropped from the buffer. `hook.finished` reports one
lifecycle hook: `phase` is `start`, `resume` or `stop`, `hook` its name, `text` the
last 16 KiB of its output, redacted, `duration_ms` how long it ran, and `is_error` with `reason`
say that it failed.

`run.ready` follows the first time claude is up; `/v1/state` then says `ready_once: true`
(`/v1/start` answers before the boot). `run.ended` is the last event, with `reason` and
`exit_code`.

The log holds every record claude writes to its transcripts, secrets masked:

- `user.message`: `text` without the markers, `source` `user` (sent over the API, a slash
  or a shell command), `self` (a self-command and the message after it), `stop` (the stop message), `agent` (a prompt to a subagent) or `system` (task
  notifications, interrupt notes and what claude writes itself). `turn.started` carries `text`
  only for a slash command, which claude may not record; `message.queued` carries it too.
- `agent.message`, `agent.thinking` (a summary, when the model thinks at all), `agent.tool_use`,
  `agent.tool_result` with the tool's `name` and the whole output (of a failed command claude
  keeps about 10,000 characters), `session.compacted`, `session.close_requested` (`text` is the explanation of `self_close`). A block of an unknown type in an answer
  (`redacted_thinking`) shows as `agent.thinking` with the text `[<type>]`.
- `agent.usage`: once per message, with its highest counts, when the next message of that agent
  follows or the turn, the subagent or the run ends.
- `subagent.started` and `subagent.finished`, more than once for one that is woken again, with
  `parent_agent_id`, `agent_type`, `description` and `depth`. Every event of a subagent has
  `agent_id` and `parent_tool_use_id`, the call that started it, and no `turn_id`.

A record of the main agent outside a turn has no `turn_id`. The ends of a turn have
`duration_ms`. An event above 768 KiB loses the end of its `text`, or has as `input` a string
with the start of its JSON; `truncated` is set and `bytes` is the full size. The wrapper keeps
the last 16384 events or 64 MiB. Once claude has ended, what it wrote last is read for at most
the time it had to end.

## Usage

With `WRAPPER_USAGE` set to `percent` (a subscription) or `cost` (an API key), claude's status
line command posts to the wrapper, which publishes what is new as `usage.reported`. The figures
are what Claude Code says about itself; the wrapper does not check them against the account.

- `percent`: `windows`, per window (`5h`, `weekly`) its `percent` and `resets_at` (Unix
  seconds), only the windows that changed. A window claude does not name is left out.
- `cost`: `cost_usd`, what was added since the last report. A resumed conversation starts at the
  total of its first status line, a new one at 0; a lower total (`/clear`) counts from 0.

A report is no activity: it does not change `idle_ms`. Before it ends claude, the wrapper waits
until 1s has passed since the last event, so that the report of the last answer arrives.

## Exit codes

| Code | `reason` of `run.ended` | When |
|---|---|---|
| 0 | `idle_timeout`, `self_close`, `signal` | `POST /v1/close` while idle (`self_close`: the agent asked for it), or SIGTERM while no turn ran |
| 1 | `claude_died` | claude died after it was ready; also when the wrapper itself cannot start (no events) |
| 3 | `boot_failed` | claude never became ready, a failing start or resume hook included |
| 4 | `start_timeout` | no `/v1/start` within `WRAPPER_START_TIMEOUT` (15m, `0` waits for ever) |
| 5 | `interrupted` | SIGTERM cut a running turn or a message short |

With [gVisor](../README.md#gvisor), 128 is the launcher's: gVisor did not start (no events).

A turn may run as long as it likes unless `WRAPPER_TURN_MAX` (a duration, default `0`: off) says
otherwise.

## Closing

From the moment it closes (`run.closing`), messages and interrupts are refused with 409. A close
after `self_close` types no stop message. On SIGTERM,
when claude was ready and `WRAPPER_STOP_MESSAGE` is set, that text is typed into the
conversation on the interrupt lane, without an Escape, with the id `aaso:stop:<uuid>`. The
wrapper waits for claude to record it and be ready again, or for a dialog or claude's end, and
then for the transcript to hold the answer, within the message's time: claude may write it after
the turn has ended. Then
it ends the turn that still runs and claude with its background work, runs the stop hooks,
publishes `run.ended` and waits for `POST /v1/saved`.

`WRAPPER_STOP_GRACE` (`180s`) is the time for all of that, G, counted from the signal: the message
has until 2/3 G, the hooks until 8/9 G, `saved` until G minus 2s (G/15 when that is less). Without
a message the hooks have 2/9 G and `saved` until G/3. A run that never became ready waits at most
5s for `saved`. Give the pod a grace period of G.

## What the operator accepts from a pod

The agent runs as the same user as the wrapper and could take over its port, so
`internal/wrapperclient` trusts no answer: 64 KiB of headers and of a small answer, 1 MiB per
event line, 256 MiB of transcript, seqs from 1 that only increase (after a `gap`, past its id),
no redirects, 1m per call, 5m per transcript and 45s of silence on the event stream. Breaking
a size or seq rule is `ErrViolation`, which is final for the run.

## Background work

The wrapper is not idle, and `/v1/close` is refused, while work claude started is unfinished:
background shells, subagents, monitors and scheduled wakeups. After `self_close` it does not
count and is ended with claude. The wrapper has no idle timer of
its own: the operator asks for `idle_ms` and decides. A task counts for at most `WRAPPER_BACKGROUND_MAX`
(`4h`, `0` no limit). The list comes from the `Stop` hook; the starts and task notifications
seen between stops cover interrupted and failed turns. Not seen: processes a command detaches
by itself (`nohup cmd &`, `setsid`).

## MCP servers

`WRAPPER_MCP_CONFIG` names a `{"mcpServers":{...}}` file, passed as `--mcp-config`. A missing
or invalid file fails the boot.

With `WRAPPER_SELF_COMMAND` or `WRAPPER_CHAT_URL` set, claude gets a file of the wrapper's own
instead: the servers of
that file unchanged, if it is given, and the server `session`.

## Lifecycle hooks

`WRAPPER_HOOK_DIR` holds files named `<phase>-<NN>-<name>`, phase `start`, `resume` or `stop`.
The files of a phase run one by one, sorted by name, in the workdir with claude's environment. A
file without `#!` runs as `/bin/sh <file>`.

`start`, or `resume` when `/v1/start` names a session, runs before claude launches. The first
failure ends the list and fails the boot; all of them together have `WRAPPER_HOOK_TIMEOUT`
(`10m`).

`stop` runs after claude stopped, on every exit of a process that was started, with
`AASO_STOP_REASON` set to `idle_timeout`, `self_close`, `signal` or `failed`. Every one runs, and their
failures change nothing else. All of them share the time until the end of the hooks (see
Closing): each gets the time left divided by the hooks left.

The output of a hook also goes to the log, one line per output line (`hook output` with `phase`,
`hook` and `line`), redacted, the last 64 KiB at most.

Also read: `WRAPPER_WORKDIR` (`/workspace`), `WRAPPER_CLAUDE_BIN` (`claude`),
`CLAUDE_CONFIG_DIR`. Everything but `WRAPPER_*` is passed to claude.
