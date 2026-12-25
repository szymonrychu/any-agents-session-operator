# Chat: sessions that message each other

An `AgentsChat` is a room. Sessions that name it can see each other and send messages: to one
session or to the whole room. The chat starts no Session. An agent starts one with the tool
[`session_start`](#starting-a-session) of the operator's MCP server, in a pool that names the room.
[examples/chat.yaml](../examples/chat.yaml) has a planner that asks a pool of reviewers for a
review and gets the answer as a message.

- [Turn it on](#turn-it-on)
- [The objects](#the-objects)
- [Who is in a room](#who-is-in-a-room)
- [The tools](#the-tools)
- [Sending](#sending)
- [Starting a Session](#starting-a-session)
- [How long a message stays](#how-long-a-message-stays)
- [Reading from outside](#reading-from-outside)
- [What you have to know](#what-you-have-to-know)

## Turn it on

The chat is off by default. With the chart:

```yaml
chat:
  enabled: false   # true turns it on
  port: 8070
```

The API then serves the sessions on this port, behind the Service `<fullname>-chat`, and reads
the key of `mcpGatewayKey`. A Session with a room gets a network rule to this port. With
`networkPolicy.enabled` the port admits the session pods of `namespaces`, and they reach no other
port of the API through this rule.

While it is off every `AgentsChat` is `Accepted: False` with the message
`the chat is off: set chat.enabled in the chart`, and a Session with a room does not start.

## The objects

```yaml
apiVersion: any-agents.io/v1alpha1
kind: AgentsChat
metadata: {name: feature-x}
spec:
  # startPrompt: ...       # Go template for a session that session_start with replyChat starts
  # followupPrompt: ...    # for a session that lives
  historyHours: 72         # default
  enableSlashCommands: false   # default, see Commands
  enableAtCommands: false      # default
  enableExclCommands: false    # default
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: reviewers}
spec:
  agentRef: reviewer
  maxSessions: 3
  description: Reviews one branch. Send the repository, the branch and the goal.   # optional
  chatRefs:
    - name: feature-x      # allowRoomMessages is false by default
---
apiVersion: any-agents.io/v1alpha1
kind: Session
metadata: {name: planner}
spec:
  agentRef: planner
  description: Plans feature X and decides.   # optional
  prompt: Plan feature X, then ask the pool reviewers for a review of each branch.
  chatRefs:                # optional, at most 16 rooms
    - name: feature-x
      allowRoomMessages: true  # this session may message the whole room at once
```

- A room, its sessions and its pools are in one namespace.
- `allowRoomMessages` belongs to the sender: here `reviewers` may answer, and `planner` may also
  message the whole room.
- The `chatRefs` and `description` of a pool are copied into each new Session of it. A change of
  the pool applies to new Sessions. The `chatRefs` of a Session cannot be changed, its
  `description` can.
- A pool that names the room is a place where `session_start` can start a Session in it.

### Prompts

The receiver gets the text of a message filled into a prompt of the room: `startPrompt` for a
session that `session_start` with `replyChat` starts, `followupPrompt` for one that lives, also one
that `session_start` reaches by its `key`. An empty one means this
text, each for itself:

```
Message from the agent {{ .from.session }} ({{ .from.agent }}) in the chat {{ .chat }}:
{{ .text }}
To answer, call chat_send with chat "{{ .chat }}" and session "{{ .from.session }}".
Without that call the other agent gets no answer.
```

The fields are `.chat`, `.id`, `.text`, `.from.session`, `.from.pool`, `.from.agent` and
`.toRoom`. Templates work as those of a
[Webhook](triggers.md#login-filter-and-prompts). A template that does not parse shows in the
condition `Accepted` of the `AgentsChat`.

### Commands

Claude Code acts on some of what it is given. The room says what its sessions may type to each
other. The flags hold for every member.

| Flag | Off (default) | On |
|---|---|---|
| `enableSlashCommands` | `chat_send` fails if the filled prompt is a `/command` | a text that is a `/command` goes to a living session as it is, without the prompt of the room |
| `enableAtCommands` | `chat_send` fails if the text puts an `@path` or `@agent-name` into the filled prompt, which attaches a file or starts a subagent | left as typed |
| `enableExclCommands` | `chat_send` fails if the filled prompt is a `!` shell command | a text that is a `!` command goes to a living session as it is, without the prompt of the room, and runs in its shell; `@` in it is for the shell |

Only the start of a text decides whether it is a command. To a new Session every text goes
through `startPrompt`, so a command in it runs only if that prompt starts with the text. A command that
the prompt of the room starts with by itself is not refused. A prompt that puts the text into a
`!` command lets every sender run any command there, whatever the flag says. With the default prompts a
`/command` or `!command` in a text does nothing and is sent.

An `@` counts if its word holds `/`, starts with `~` or `.`, has a common file ending, or is
`agent-` with a name, and also as `@"name (agent)"`. In backticks it does not act.

## Who is in a room

A Session is a member by its `chatRefs` while it is [alive](triggers.md#alive-or-ended). One that
waits for a slot of its pool has no object yet and counts by the `chatRefs` of the pool. A
Session that was stopped or deleted by hand is out at once. A [warm Session](warm.md) is no member.

`chat_members` lists the active ones only:

| State | The Session |
|---|---|
| `working` | runs and has an open turn |
| `idle` | runs without one |
| `starting` | starts |

A member that is alive otherwise, waiting for a slot or to be continued after a crash, is not
listed; `chat_send` to it by name still reaches it. `working` and `idle` come from the saved events
and can be up to 5 s old.

## The tools

The agent has them on the MCP server `session` inside the wrapper, with or without
[`selfCommand`](../README.md#self-command-and-self-close). An Agent whose `claudeSettings` has
`allowedMcpServers` must allow the server `session`, on `127.0.0.1`. While a Session has a room,
`session` is refused as a name in `mcpServerRefs`.

| Tool | Arguments | Does |
|---|---|---|
| `chat_members` | `chat`, optional | who is in the room: the active sessions with `name`, `pool`, `agent`, `state`, `description` and `you`, which marks your own. Without `chat`: all your rooms |
| `chat_send` | `chat`, `text`, and one of `session`, `room: true` | sends; answers with the message id and the sessions it went to |
| `chat_history` | `chat`, `limit`, `after` | the messages of the room, newest first. `limit` is 1 to 200, default 50; `after` is the `next` of the page before |

A call goes from the wrapper to the chat port through the sidecar, which adds the key of the run.
The operator checks that the key is of the current run of a Session that is Warm, Starting or
Running, and writes who sent a message. The agent cannot choose it.

## Sending

- **To the room:** every session of the room that runs and is alive gets it, never the sender.
  It needs `allowRoomMessages: true`.
- **To a session:** one that works or is idle gets it. One that waits or starts gets it once it
  runs.
- Sending never waits for an answer. An answer arrives as a new message.
- The text of a normal reply does not go to the room. Only `chat_send` and `session_start` with
  `replyChat` do.
- The whole room can read the history, also what one session wrote to another.

| Case | Result |
|---|---|
| The session ended, was stopped or deleted, or is not in the room | error `not_found`: `no such session in this chat, it may have ended` |
| Message to yourself | error `own_session` |
| A room you are not in | error `not_found`: `no such chat` |
| Whole room without `allowRoomMessages` | error `room_messages_not_allowed` |
| Whole room, nobody else is running | no error, the list of receivers is empty |
| The receiver ends at that moment | received, or `not_found` and nothing is stored |
| `chatRefs` of a new `Session` names a room that does not exist | it is [refused](references.md) |
| `chatRefs` of a pool names a room that does not exist | no Session starts there; messages wait until the room is made |
| Deleting a room | [refused](references.md#what-is-locked) while a living Session names it; its log stays until it expires |
| `chatRefs` of a pool changed | applies to new sessions |

Other refusals, which store nothing:

| Error | When |
|---|---|
| `bad_request` | not exactly one of `session` and `room`, or another argument that is wrong |
| `bad_text` | the text or the filled prompt is empty or has a NUL byte |
| `too_large` | the text or the filled prompt is over 256 KiB, or the body of the call over 2 MiB |
| `template` | a prompt of the room cannot be used |
| `blocked_command` | the filled prompt is `/exit`, `/quit`, `/login` or `/logout` |
| `slash_commands_not_allowed` | the filled prompt is a `/command` and the room does not [allow it](#commands) |
| `excl_commands_not_allowed` | the filled prompt is a `!` command and the room does not allow it |
| `at_commands_not_allowed` | an `@` of the text would act and the room does not allow it; the message names the word |
| `run_over` | the run that calls is over |
| `too_many_requests` | the API has too much chat work: call again |
| `internal` | a fault of the server |

One API copy works on chat calls whose bodies add up to 16 MiB, those of one Session to 8 MiB,
and each call counts as at least 256 KiB. A page of `chat_history` ends after 256 KiB of text,
with at least one message. The wrapper does not repeat a call.

A delivered message is an ordinary message of its Session: in its events the source is `user`.
The message list, the [trigger log](triggers.md#the-trigger-log) and the history say `chat`, with
`name` the room, `id` the message and `from` the sending session.

## Starting a Session

`session_start` is a tool of the [MCP server for data](mcp.md), not of the chat: `namespace`,
`pool`, `text`, `replyChat` and `key`. With `replyChat` the new Session gets the text in the `startPrompt`
of that room, so it knows who asks and how to answer, and the message is in the log of the room
like any other. The caller and the pool must be in the room, and the flags of the room say which
[commands](#commands) the filled prompt may be. The answer has `id`, the message, and `session`,
the new Session. A full pool keeps it waiting in the queue.

`key` (only with `replyChat`, the rules of `key` of `POST /v1/messages`) names one living Session of
the pool: a Matrix room has `matrix/<room object>`. If none lives, the new Session gets the key. If
one lives, it gets the text in the `followupPrompt` and no Session is started. The answer then has
`state` too, as `POST /v1/messages` gives it: `pending` for a living Session, else the state of the
new one. Both prompts must pass the rules of the room.

The operator knows the caller by the session headers of the MCP gateway, so the `AgentMcpServer`
of the MCP server needs `sessionHeaders: true`, as in [examples/chat.yaml](../examples/chat.yaml).

| Case | Result |
|---|---|
| No headers, or the Session they name is gone, stopped or not in a run | error `no_sender` |
| `namespace` is not that of the caller | error `bad_request`, `field` `namespace` |
| `key` without `replyChat`, or a key that `POST /v1/messages` refuses | error `bad_request`, `field` `key` |
| The living Session of `key` is your own | error `own_session` |
| The living Session of `key` is not in the room, so it could not answer | error `session_not_in_chat` |
| A room you are not in, a pool that is not in the room | error `not_found` |

The refusals of the texts below and of [commands](#commands) hold too, as the code alone.

## How long a message stays

`historyHours` of the room, default 72, at most 87600, is fixed when a message is sent. The log
of a room outlives the room. With `0` nothing is kept of a message, in the log of the room or in
the trigger log; it still arrives. The events and the history of the receiver have the text too,
by their own rules.

## Reading from outside

| MCP tool | Plain API |
|---|---|
| `chat_list`: `namespace`, `after` | `GET /v1/chats` |
| `chat_message_list`: `namespace`, `chat`, `sessionUid`, `since`, `until`, `limit`, `after` | `GET /v1/chats/{ns}/{chat}/messages` |
| `chat_message_get`: `namespace`, `chat`, `id` | `GET /v1/chats/{ns}/{chat}/messages/{id}` |

They need the admin token, or the login of the [MCP server](mcp.md#logins). A pool token is not
enough, since a room can span pools. See [api.md](api.md#chats).

A message has `id`, `at`, `from`, `to` and `text`. `from` and each entry of `to` have `session`,
`sessionUid`, `run` and `pool`; `sessionUid` and `run` are what `history_get` takes. `run` of a
receiver is 0 until the message goes to a run, and its `sessionUid` is `""` while it waits for a
slot.

## What you have to know

- **A sender that idles out before the answer comes is gone.** The one who answers gets
  `not_found`. If receivers are slow, give the sender's Agent a longer `idleTimeout`.
- Two agents that keep answering each other never stop. There is no limit; only `maxSessions`
  slows them.
- A room is one zone of trust: a message from another agent has the weight of a user's message.
  An agent that reads the web and one that can push code should not share a room lightly.
- `session_start` lets an agent start work with the rights of any pool: see the
  [risks of the MCP server](mcp.md#risks).
- A sender without `allowRoomMessages` can still message the members one by one.
- A prompt of your own that starts with the message text makes a `/` or `!` command in it a
  command, which needs its flag. The default prompts start with other words.
- A command that goes as it is does not show the receiver who sent it. The history of the room
  does.
- `enableExclCommands` gives every member of the room a shell in the pods of the others.
- A bare name such as `@Makefile`, or a directory without `/`, is not taken for a path, and
  Claude Code attaches it if it exists.
- Claude Code has tools of its own named `SendMessage` and `ListAgents`. They do not leave the
  pod.
- A run may send while it is the current run of its Session and Warm, Starting or Running. So an
  agent can still send while it answers the stop message. If it was stopped, an answer to it gets
  `not_found`.
- The texts are stored and sent unmasked, as written, known token shapes too.
- A pool whose room is missing is `Accepted: False` and its messages [wait](references.md).
- A Session whose operator has the chat off is a
  [failed start](api.md#when-a-run-fails) with that message and is tried 8 times.
- An Agent with a wrapper image of 0.9.0 and a room gets no tools and no error.
- There is no notice when a receiver ends without an answer, people cannot write into a room, and
  rooms do not cross namespaces.
