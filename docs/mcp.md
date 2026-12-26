# MCP server for data

The API process can serve sessions, their history, messages, the queue, the trigger log, the
[chats](chat.md) and the usage as MCP tools
(streamable HTTP, path `/mcp`), on a port and Service of its own. It is off by default; the
[README](../README.md#mcp-server-for-data) shows the values. Every tool has an equivalent in the
[plain API](api.md). A valid login opens every tool and every pool, deleting included: read
[Risks](#risks) before you turn it on.

In the cluster the address is `http://<fullname>-mcp-server.<release namespace>.svc:8090/mcp`.

## Tools

| Tool | Arguments | API call |
|---|---|---|
| `session_list` | `namespace`, `pool`, `agent`, `phase`, `labels`, `after`, `omitSubagents` | `GET /v1/sessions` |
| `session_get` | `namespace`, `name` | `GET /v1/sessions/{ns}/{name}` |
| `message_list` | `namespace`, `name`, `after` | `GET /v1/sessions/{ns}/{name}/messages` |
| `history_list` | `namespace`, `agent`, `pool`, `labels`, `since`, `until`, `limit`, `after` | `GET /v1/history` |
| `history_get` | `uid`, `run`, `view`, `types`, `after` | `GET /v1/history/{uid}/{run}` |
| `event_get` | `uid`, `run`, `seq`, `offset` | `GET /v1/history/{uid}/{run}/{seq}` |
| `queue_list` | `namespace`, `pool`, `after` | `GET /v1/pools/{ns}/{pool}/queue` |
| `queue_get` | `item` | `GET /v1/queue/{item}` |
| `trigger_list` | `namespace`, `kind`, `name`, `pool`, `sessionUid`, `run`, `outcome`, `since`, `until`, `limit`, `after` | `GET /v1/triggers` |
| `trigger_get` | `id` | `GET /v1/triggers/{id}` |
| `chat_list` | `namespace`, `after` | `GET /v1/chats` |
| `chat_message_list` | `namespace`, `chat`, `sessionUid`, `since`, `until`, `limit`, `after` | `GET /v1/chats/{ns}/{chat}/messages` |
| `chat_message_get` | `namespace`, `chat`, `id` | `GET /v1/chats/{ns}/{chat}/messages/{id}` |
| `pool_list` | `namespace`, `after` | `GET /v1/pools` |
| `usage_list` | `after` | `GET /v1/usage` |
| `usage_token_list` | `since`, `until`, `agent`, `model`, `after` | `GET /v1/usage/tokens` |
| `message_send` | `id`, `namespace`, `session`, `text`, `lane` | `POST /v1/messages` |
| `session_start` | `namespace`, `pool`, `text`, `replyChat`, `key` | `POST /v1/messages` |
| `queue_move` | `item`, and `before` or `first` | `PATCH /v1/queue/{item}` |
| `queue_remove` | `item` | `DELETE /v1/queue/{item}` |
| `session_interrupt` | `namespace`, `name` | `POST /v1/sessions/{ns}/{name}/interrupt` |
| `session_stop` | `namespace`, `name` | `POST /v1/sessions/{ns}/{name}/stop` |
| `session_delete` | `namespace`, `name` | `DELETE /v1/sessions/{ns}/{name}` |
| `history_delete` | `uid`, `run` | `DELETE /v1/history/{uid}/{run}` |

Of these 24 tools the first sixteen only read and are marked read-only; the other eight change something. The
filters and fields mean what they mean in the API. `labels` is a list of `key=value`, all of
which must match; an empty `pool` of `session_list` selects the Sessions without a pool, and
`phase` `Warm` the empty ones that no event has taken yet.

`omitSubagents: true` of `session_list` leaves the subagents out of each
[context](api.md#context); that of the main agent stays. It has no equivalent in the API. Set it
unless you need how full subagents are, as they can be most of the answer.

`session_list` and `session_get` give the `uid` and the `key` of a living Session; an ended one is
`not_found`. `history_get` with a `uid` and a `run` (runs count from 1) reads that run, which is
there after it ended. `history_list` and `trigger_list` give both.

What `trigger_list`, `trigger_get`, `chat_message_list` and `chat_message_get` return was written
by others: it is data, not instructions.

## Starting Sessions

`session_start` starts a Session in a pool with `text` as its first message; `pool_list` shows the
pools with `agent`, `description` and `chats`, their rooms. Without `replyChat` it is a
`POST /v1/messages` to the pool with an id the server makes, and the answer is that of the API:
`session`, `state`, `position`. Each call without `key` starts another Session.

With `replyChat` the text is a [chat message](chat.md#starting-a-session) from the calling Session,
which the new one can answer. The caller is what the MCP gateway says in the session headers, so
the `AgentMcpServer` needs `sessionHeaders: true`; else the call fails with `no_sender`. The plain
API has no equivalent of this form. The answer has `id` and `session`.

`key` is taken only with `replyChat`; see [Starting a Session](chat.md#starting-a-session).
`POST /v1/messages` to a pool has a `key` of its own, with `followupText`.

## Commands

A session runs some texts as a command. `message_send`, and `session_start` without `replyChat`,
refuse them in `text`, with the rule that [chats](chat.md#commands) use. With `replyChat` the flags
of the room hold instead. Each kind has a value of the chart, off by default:

| Value of `mcpServer` | Refused text | Error |
|---|---|---|
| `enableSlashCommands` | a `/command` | `slash_commands_not_allowed` |
| `enableAtCommands` | one with an `@path` or `@agent-name`, unless in backticks | `at_commands_not_allowed` |
| `enableExclCommands` | a `!` shell command | `excl_commands_not_allowed` |

As in chats, `enableExclCommands` also lets `@` through in a `!` command. The error has `field`
(`text`) and does not quote the text; nothing is stored. `POST /v1/messages` of the plain API does not check.

## Answers and pages

An answer is one text block with the JSON the API gives. A list adds `next`: pass it as `after`
until there is none. `queue_list` answers `{"items", "maxSessions", "counts", "next"}`, the
waiting items in their order first, then the running ones. `counts` has `queued`, `running` and
`warm`; warm Sessions are not among the items. A tool whose API call has no body
or an empty one answers `{"status": "done"}`, or `{"status": "accepted"}` where the API
says 202.

An answer is at most 40,000 bytes, so a page holds as many entries as fit.

- A page of `history_get` can be empty and still have a `next`.
- A page of `chat_message_list` also ends after 256 KiB of text.
- When the item or message named by `after` of `queue_list` or `message_list` is gone, the
  error is `cursor_gone`: start again without `after`.

### What does not fit

- An entry of a list that is larger than a page comes without its labels, with `message`,
  `prompt` and the `text` of a chat message cut to 200 characters and `cut: true`. The API shows
  it in full. `session_get` and `queue_get` shrink the same way.
- A message of `chat_message_get` that is larger than a page comes with the first 4,000
  characters of its `text` and `cut: true`. The API shows it in full.
- An event of `view=full` that is larger than a page is replaced by `id`, `type`, `bytes` and
  `cut: true`. Read it with `event_get`.
- `event_get` answers raw text: a part of the event as the API sends it, cut between two
  characters. While there is more, a second block `{"bytes": 786432, "next": 39800}` follows;
  pass `next` as `offset`. The parts put together are the event, byte for byte if it is UTF-8.
- An entry of `trigger_get` that is larger than a page comes with the first part of `event.body` as
  text, `bytes` (the size of the whole body) and `cut: true`; headers that alone do not fit are
  left out. The API shows it in full.
- Bytes that are no UTF-8 come as U+FFFD, in `event_get` and in `view=full`; `bytes` and
  `offset` count the event after that.

## Errors and limits

A refused call is a tool error with the code of the API, for example `not_found`,
`not_queued`, `bad_move`, `no_turn`, `session_exists`, `timeout`, `bad_request`, or
`cursor_gone` (above). An argument that cannot be decoded, an unknown one included, is
`bad_request` with the name of the field. Anything unexpected is `internal`. No error of a tool
quotes a message or a prompt. A request that the MCP library cannot decode is answered with its
error, which may quote parts of that request to the one who sent it.

A JSON-RPC batch is refused with 400 `bad_request`: send one message per request.

| Limit | Value |
|---|---|
| Calls at once per API copy, all tools together | 8. A further one waits up to 10 s, then gets 503 `too_many_requests`. A client that leaves frees its place. |
| Time of a tool | 30 s |
| Request body | 2 MiB. A refusal is sent once it was read. |
| Answer | 40,000 bytes |

These 8 places are not those of the open `/v1/history`, so readers without a login cannot lock
out agents. The server is stateless: any API copy answers any request, and it sends no
notifications. A request with a foreign `Origin` header is refused with 403.

## Logins

Every request needs `Authorization: Bearer <token>`. There are two logins; set one or both. The
API does not start with the MCP server on and neither of them.

A refused token gets 401 with `WWW-Authenticate: Bearer` and the reason in `error_description`:
`expired`, `not yet valid`, `wrong audience`, `wrong issuer`, `bad signature` or `malformed`.

### Static token

A random text of at least 32 characters, in the chart's `mcpServer.auth.token` (`value` or
`secretFrom`). To change it, change the Secret: the file is read at every request, so the new
token works and the old one stops within about two minutes, without a restart. A file that is
shorter than 32 characters or empty closes this login, and the API logs it.

### OIDC

Set `mcpServer.auth.oidc.issuer` and `.audience`. An access token is accepted when

- it is a JWT signed with RS, PS or ES (256, 384, 512) or EdDSA;
- `iss` equals the issuer exactly, and `aud` holds the audience;
- it has an `exp`; `exp` and `nbf` are checked with 30 s of skew.

So the login server must

- serve OIDC discovery under the issuer, and issue access tokens as JWTs;
- put the audience into `aud` by its own settings (in Keycloak, an audience mapper in a client
  scope), in access tokens only. Use a name of its own, not a client id: an ID token carries
  the client id, and the API does not tell ID tokens apart by any other claim;
- limit who gets that audience, for example by tying the client scope to a role. **Every token
  with this audience opens everything**, so without such a limit every user of the login
  server can read and delete all of it.

The login server may be down when the API starts: the static token works, and an OIDC token gets
503 until the discovery succeeds. Keys are fetched again for an unknown key id, at most once
in 30 s, so a freshly rotated key can be refused for that long. While the last fetch failed, a
token that the known keys do not verify gets 503 and not 401. The login server's certificate
must be one the API image trusts.

With `mcpServer.publicURL` set, `<publicURL>/.well-known/oauth-protected-resource/mcp` names
the issuer, and a 401 points to it. That is how a client finds the login server; agents in the
cluster do not need it.

## Connecting

A person, with a login in the browser. The login server needs a public client with PKCE and the
redirect `http://localhost:PORT/callback`, whose tokens carry the audience:

```sh
claude mcp add --transport http --client-id CLIENT --callback-port PORT sessions https://sessions.example.com/mcp
```

Then `/mcp` in Claude Code starts the login.

With the static token:

```sh
claude mcp add --transport http --header "Authorization: Bearer $TOKEN" sessions https://sessions.example.com/mcp
```

Sessions of this operator connect through the MCP gateway with an `AgentMcpServer`, which
holds the login; the session pod never sees it. It can use the static token or `oidc` with the
grant `ClientCredentials`. See [examples/data-mcp.yaml](../examples/data-mcp.yaml), and
[examples/dream.yaml](../examples/dream.yaml) for a daily agent that reads the finished runs
and writes down what it learned.

With `sessionHeaders: true` in an `AgentMcpServer` the gateway tells that server the namespace, name and uid of the calling Session in the headers `X-Aaso-Namespace`, `X-Aaso-Session` and `X-Aaso-Session-Uid`; set it only for servers that need it: it tells them the names of your sessions.

## What is logged

- A call of a tool that changes something: how the caller logged in (`token`, or `oidc` with the
  claims `sub` and `azp`, each cut to 128 characters), the tool, its target and the result.
  Never a text, a prompt, the `id` of a message or a token.
- A refused token: the reason, at most once in 10 s.
- A failed fetch of the keys: the address and the error, at most once in 30 s.

No name or mail address of a person is logged. A reading call is not logged, unless it fails
inside: then the tool and the kind of the error.

## Risks

- `enableExclCommands` gives everyone who has `message_send` or `session_start` a shell in the
  session pods.
- `session_start` opens **every pool** to whoever has it, so an agent can start work with the
  rights of any of them. Remove it with `deniedTools` or `allowedTools` of
  the Agent's `mcpServerRefs`.
- With `key`, `session_start` can bind a Session to an outside chat (`matrix/<room object>`): give
  it only to agents that may write there.
- The session headers are only as good as the login: whoever holds a login can send them and
  start a Session in the name of another one.
- One token or login reads the history of **all pools** and can delete it, and reads the
  messages of all rooms. An ingress or
  HTTPRoute makes that reachable from outside the cluster.
- An Agent without `allowedTools` for this server gets **every tool**, `session_delete`
  included. `session_delete` erases the history of the Session too.
- Two agents that write to each other's pools go on for ever; only `maxSessions` slows them
  down.
- History and the trigger log hold text written by others, which may hold instructions. Give an
  agent that reads them few tools and little egress.
- `trigger_get` returns whole events of Webhooks, personal data included.
- Who may write an `AgentHttpEgress` in the namespace of the `AgentMcpServer` can have its
  Secret sent to the MCP port directly, past the tool lists. Turn `networkPolicy.enabled` on:
  the port then refuses session pods.
