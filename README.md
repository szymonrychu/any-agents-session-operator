# any-agents-session-operator

A Kubernetes operator that runs interactive [Claude Code](https://claude.com/claude-code)
sessions, one per pod. You send a prompt to an HTTP API, a pod works on it, and you follow the
events it produces. The tokens the session needs stay in a sidecar outside the agent: the agent
sees placeholders, and the sidecar adds the real values to the requests you allowed.

This project is not made, endorsed or supported by Anthropic.

**Status: alpha.** The API is `any-agents.io/v1alpha1` and may change without a migration path.

| Kind | What it says |
|---|---|
| `Agent` | what a session pod looks like: image, resources, environment, containers, hooks, Claude settings; its MCP servers and egress |
| `AgentMcpServer` | an MCP server, its login and extra headers |
| `AgentMcpServerToolOverride` | another name or description for one tool of a server |
| `AgentHttpEgress` | hosts, methods and paths a session may reach, and which token goes where |
| `SessionPool` | an Agent, mounts, a limit of running sessions and an access token |
| `Session` | one conversation; the operator makes it from a prompt and runs it, again when needed |

How a prompt travels:

1. A client posts `{id, namespace, pool, text}` to `/v1/messages` of the API. It is queued in
   PostgreSQL; the same `id` is taken once.
2. When the pool and the operator have a free slot, the operator creates a `Session` and for it a
   Job: the pod holds the wrapper with Claude Code, the proxy sidecar and its own network policy.
3. The wrapper types the prompt into Claude Code. The client follows the events through the API.
4. The transcript is saved to S3 while the session runs. An idle pod exits; a later message
   starts another run that resumes the conversation.

## Limits

- It needs Cilium: the network boundary of a session is a `CiliumNetworkPolicy`.
- Tokens an egress rule injects are not renewed. A token that expires stays expired until
  someone updates its Secret. Only the logins of an `AgentMcpServer` with `oidc` are renewed.
- While the MCP gateway is down, sessions have no MCP tools.
- The MCP gateway can read every Secret of the operator's namespaces, because Kubernetes rights
  cannot be limited to names that are not known in advance. The controller cannot.
- An MCP server without a login stays open to other pods of the cluster; that is for the
  server's own network policy.
- An egress rule for the host of an MCP server lets the agent go around the gateway, its tool
  lists included. It is not checked.
- Prompts and resources of MCP servers pass unfiltered.
- The gateway connects to no loopback, link-local, unspecified or multicast address. Set
  `mcpGateway.deniedCIDRs` to the pod and Service ranges of the cluster: without it a DNS name
  that points inside the cluster goes around `serviceNamespaces`.
- Through the MCP gateway a request is at most 4 MiB, an answer or an event of a server 8 MiB,
  and each holds at most 300000 values. An answer, or an event that has begun, has 60 seconds to
  end.
- A session has at most 128 requests in flight at the gateway, open streams included, and 32 MiB
  of request bodies.
- A server that sends a large answer very slowly can make small answers of other sessions wait
  about twice the 60 seconds; nothing is lost.
- A large request holds its share of the gateway until the tool answers. While a few sessions
  fill it with calls to slow tools, others get 503 before their call is sent.
- A busy gateway refuses a request with 503 before it sends it on; once sent, it waits. An answer
  that is left out for its size or time is an error that says the tool may already have run.
- With the grant `ClientCredentials` each gateway copy holds its own token, so a login server
  that cancels older tokens needs `mcpGateway.replicas: 1`.
- `networkPolicy.enabled` is off by default. Then every pod of the cluster reaches the ports of
  the MCP gateway, its metrics included; a call still needs a session's key.
- If the gateway stops in the short moment between getting a new refresh token and storing it, a
  new one has to be put into the Secret by hand.
- Who may write an `Agent` may set pod labels, and other NetworkPolicies of the cluster may trust
  those labels.
- `serviceNamespaces` opens whole namespaces: MCP servers and egress rules may point at any
  Service in a listed namespace, or in one of `namespaces`.
- The agent container is the only boundary around what the agent runs. There is no gVisor or
  virtual machine underneath.

## Install

Needs: Kubernetes with Cilium, `helm`, `helmfile`, `kubectl`, `jq`, a PostgreSQL (the
example uses CloudNativePG) and an S3 bucket (the example uses an ObjectBucketClaim).

The images (`ghcr.io/szymonrychu/any-agents-session-operator` and
`ghcr.io/szymonrychu/any-agents-session-wrapper`, `0.3.0`) and the chart
(`oci://ghcr.io/szymonrychu/charts/any-agents-session-operator`, same version) are published by
the release. To run your own build, make the images from `images/`.

```sh
git clone https://github.com/szymonrychu/any-agents-session-operator
cd any-agents-session-operator

# Your namespaces and storage classes.
$EDITOR helmfile.values.yaml

kubectl create namespace sessions
# Paste the output of `claude setup-token`, without a newline, then press Ctrl-D twice.
kubectl -n sessions create secret generic claude-token --from-file=CLAUDE_CODE_OAUTH_TOKEN=/dev/stdin

./scripts/make-secrets.sh --pool sessions/quickstart-pool-token   # writes secrets.yaml
helmfile sync                                                     # or `apply`, with helm-diff
kubectl -n sessions apply -f examples/quickstart.yaml
```

The API group is `any-agents.io`; `kubectl get any-agents -n sessions` lists every object of it.

Then ask something:

```sh
kubectl -n any-agents-session-operator port-forward svc/aaso-any-agents-session-operator-api 8080 &
auth() { printf 'Authorization: Bearer %s\n' "$(kubectl -n sessions get secret quickstart-pool-token -o jsonpath='{.data.token}' | base64 --decode)"; }
api=http://127.0.0.1:8080/v1

curl -sS -H @<(auth) -d '{"id":"hello-1","namespace":"sessions","pool":"quickstart","text":"Say hello"}' $api/messages
name=$(curl -sS -H @<(auth) $api/sessions | jq -r '.sessions[0].name')   # empty for a moment
curl -sN -H @<(auth) "$api/events?namespace=sessions&session=$name"       # the answer: turn.completed
```

### Secrets

`secrets.yaml` is gitignored; `secrets.yaml.example` shows its keys. `make-secrets.sh` can
copy a registry pull secret (`--pull-secret-from NAMESPACE/SECRET`). `helmfile sync`, `apply`
and `diff` need the file every time. Once installed you may delete it: Helm keeps the values
in the release Secret in the cluster. To upgrade later, either

- make it again (`make-secrets.sh` with the same flags), which gives new tokens to all
  callers, or
- keep the Secrets and name them with `secretFrom`. A Secret the release made is removed when
  its value is, unless it is told to stay first:
  `kubectl annotate secret NAME helm.sh/resource-policy=keep`. Then drop `secrets.yaml` from
  `helmfile.yaml` and set, in `helmfile.values.yaml`:

  ```yaml
  adminToken:
    secretFrom: {name: aaso-any-agents-session-operator-admin, value: token}
  mcpGatewayKey:
    secretFrom: {name: aaso-any-agents-session-operator-mcp-key, value: key}
  poolTokens:
    - namespace: sessions
      secretFrom: {name: quickstart-pool-token, value: token}
  # only if you had one: {name: aaso-any-agents-session-operator-pull, value: .dockerconfigjson}
  ```

Do not keep the output of `helmfile template`: it holds the Secrets.

## Upgrading from 0.2.0

What changed:

- `Agent`: `image` is `harness.image`, `env` is `envs` in the Pod form
  (`valueFrom.secretKeyRef`), `scripts` are `startHooks`, `resumeHooks` and `stopHooks`, and the
  fields of `pod` moved up into `spec` (`pod.resources` and `pod.securityContext` into
  `harness`, `pod.podSecurityContext` to `securityContext`).
- A stopping pod now types `stopMessage` to Claude. It has a default.
- API: both ways to send are `POST /v1/messages`, `prompt` is `text`, the lane `regular` is
  `next`, events are at `GET /v1/events?namespace=&session=`, and event types have dots
  (`turn.completed`). The API no longer serves `/metrics`; see Metrics.
- Chart: `networkPolicy.mcpGatewayMetricsFrom` is `networkPolicy.metricsFrom`.
  `imagePullSecret` also reaches session pods, so with `secretFrom` the Secret must be in each
  of `namespaces` too.

There is no conversion, so the order is:

1. Stop senders.
2. While 0.2.0 still runs, delete the `Session`s: its finalizers clear S3, volumes and rows.
   Then delete the `SessionPool`s and `Agent`s.
3. Upgrade the chart. It changes the CRDs, and the database is migrated at start.
4. Apply the `Agent`s in the new form, with the `harness.image` of the same release, then the
   pools.
5. Move the clients to `POST /v1/messages` and `GET /v1/events`.

What is missed fails visibly: a leftover 0.2.0 `Agent` is not `Accepted`
(`harness.image: required`), an image of another protocol fails the run, and a 0.2.0 pod that
still runs is given up. After a failed upgrade go forward, not back: Helm would restore the old
CRDs, but the database stays migrated. If 0.2.0 has to return, empty its database first.

## MCP servers

A session pod reaches no MCP server itself. Claude gets one address of the MCP gateway per
server its Agent links, the sidecar adds a key that names the session and its run, and the
gateway applies the Agent's tool lists and overrides, adds the server's login and forwards the
call. The URL, the login and the extra headers of a server never reach the pod.

```yaml
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: tickets}
spec:
  url: http://tickets.tools.svc.cluster.local:8080/mcp
  auth:                       # absent: no login; else exactly one of token, userPassword, oidc
    oidc:
      grant: ClientCredentials          # or RefreshToken
      tokenURL: https://auth.example.com/token
      clientID: my-client
      clientSecretRef: {name: tickets, key: clientSecret}
      # refreshTokenRef: {name: tickets, key: refresh}   # RefreshToken only
      scopes: [openid]
  headers:                    # extra headers, value or secretRef
    - {name: X-Client, value: sessions}
---
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServerToolOverride
metadata: {name: careful-close}
spec:
  mcpServerRef: tickets
  tool: close_ticket          # the server's name
  name: close_after_review    # optional
  description: "Closes a ticket. Ask the owner first."   # optional
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: support}
spec:
  harness: {image: "ghcr.io/szymonrychu/any-agents-session-wrapper:0.3.0"}
  mcpServerRefs:
    - name: tickets
      allowedTools: [list_tickets, close_ticket]
  mcpToolOverrideRefs: [careful-close]
  egressRefs: [anthropic]
```

- **Tool lists.** Without `allowedTools` every tool is allowed, with an empty one none, and
  `deniedTools` always wins. Names are full names, the server's own, as in
  `status.tools` of the `AgentMcpServer`, so a rename never changes what is allowed. A changed
  list applies at once, also to running sessions. A newly linked server appears at a session's
  next run.
- **Overrides** are per Agent. The agent sees and calls the new name, and the old one stops
  working for it. Only name and description can be replaced.
- **Discovery.** The gateway reads the tools of each server when it is created or changed and
  every 10 minutes, and writes them to its status. If a server does not answer, the last good
  list stays and a condition says why.
- **Logins.** `token` is sent as `Authorization: Bearer`, `userPassword` as HTTP Basic. With
  `oidc` the gateway gets access tokens and renews them before they expire. For the grant
  `RefreshToken`, put the first refresh token into the Secret by hand; there is no login page.
  The gateway keeps the newest one in a Secret `<server>-mcp-oauth` of its own, and a new value
  in your Secret replaces it. Without a token a call is refused.
- A Service of the cluster must be in one of `namespaces` or `serviceNamespaces`.

A network policy of an MCP server has to admit the gateway's pods: those of the release
namespace with the labels `app.kubernetes.io/name: any-agents-session-operator`,
`app.kubernetes.io/instance: <release>` and `app.kubernetes.io/component: mcp-gateway`. Session
pods need no admission there.

## Wrapper

Each session pod runs a wrapper that drives Claude Code and serves it to the operator over HTTP:
[docs/wrapper.md](docs/wrapper.md). The API for clients is in [docs/api.md](docs/api.md).

## Agents

An `Agent` describes its session pod with the names a Pod uses:

```yaml
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: builder}
spec:
  harness:                      # the agent container; image is required
    image: ghcr.io/szymonrychu/any-agents-session-wrapper:0.3.0
    resources: {requests: {cpu: "1", memory: 2Gi}}
    # securityContext: {...}
  envs:
    - {name: CLAUDE_CODE_OAUTH_TOKEN, value: placeholder}
  volumes: [{name: cache, emptyDir: {}}]
  volumeMounts: [{name: cache, mountPath: /cache}]
  proxy:                        # the sidecar: image, resources, securityContext, envs, volumeMounts
    resources: {limits: {memory: 512Mi}}
  initContainers:
    - {name: fetch, image: busybox, command: ["true"]}
  sidecarContainers:
    - {name: redis, image: redis, ports: [{containerPort: 6379}]}
  startHooks:
    - {name: clone, shell: "git clone https://example.com/project.git ."}
  resumeHooks:
    - name: update
      configMapRef: {name: my-hooks, key: update.sh}
  stopHooks:
    - {name: push, shell: "git push"}
  stopMessage: Commit your work and write a short handover.
  terminationGracePeriodSeconds: 300
```

Also read as in a Pod: `securityContext`, `nodeSelector`, `tolerations`, `affinity`,
`topologySpreadConstraints`, `imagePullSecrets`, `priorityClassName`, `serviceAccountName`,
`schedulerName`, `runtimeClassName`, `labels` and `annotations`.

- **Proxy.** `proxy.image` wins over the operator's `--proxy-image`. Own `envs` and
  `volumeMounts` are added. Its user, group, capabilities and privilege escalation are the
  operator's, and a mount may not cover its configuration, CA or tokens.
- **Own containers.** `initContainers` and `sidecarContainers` are copied into the pod without
  any check, after the proxy and in that order; sidecars get `restartPolicy: Always`. They are
  as trusted as whoever writes the `Agent`: they can read the pod's tokens, use its network and
  reach the wrapper API. The operator sets nothing for them, so they must set `HTTPS_PROXY`
  (`http://127.0.0.1:3128`) and the CA (`ca.crt` of the volume `ca-cert`) themselves.
- **Hooks.** At most 16 per list and 512 KiB of `shell` per Agent; each has exactly one of
  `shell` and `configMapRef`, and runs in list order. A `shell` without a shebang runs with
  `/bin/sh`.
- **Stopping.** `stopMessage` (at most 16 KiB, no slash command) is typed to Claude when the
  pod is told to stop, and `stopHooks` run within `terminationGracePeriodSeconds` (default
  180, at least 30). On a hard kill or the loss of the node, nothing runs.

An Agent cannot change how its agent container is isolated. Its `annotations` must start with
`prometheus.io/`, `checksum/`, `cluster-autoscaler.kubernetes.io/` or `karpenter.sh/`
(others select AppArmor and seccomp profiles, extra networks or injected sidecars), projected
service account tokens are refused, and so are environment variables that override the proxy
or the CA of the operator. An egress rule injects a credential over `http` only towards a
Service of the cluster.

## Metrics

The controller serves the business metrics on port 8081 at `/metrics`. Only the leader answers
with them, and it asks the database at most every 10 seconds. The counters are kept in PostgreSQL,
so a restart loses and doubles nothing. With the chart, `metrics.serviceMonitor.enabled` has
Prometheus scrape them.

`pool` and `agent` are `namespace/name`; a session without a pool has the pool `none`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `aaso_queue_items` | gauge | `pool`, `state` (`queued`, `claimed`) | Items in the queue |
| `aaso_queue_oldest_wait_seconds` | gauge | `pool` | How long the oldest item waits for its first start |
| `aaso_queue_wait_seconds` | histogram | `pool`, `kind` (`new`, `resume`) | Wait until the first start |
| `aaso_sessions` | gauge | `pool`, `phase` | Sessions that exist |
| `aaso_runs_total` | counter | `pool`, `agent`, `reason` | Ended runs: `idle`, `stopped`, `claude_died`, `boot_failed`, `never_started`, `interrupted`, `aborted`, `lost` |
| `aaso_oldest_turn_seconds` | gauge | `pool`, `agent` | How long the oldest running turn takes; absent without one |
| `aaso_turns_total` | counter | `pool`, `agent`, `result` (`completed`, `failed`, `interrupted`) | Ended turns of the main agent |
| `aaso_turn_duration_seconds` | histogram | `agent` | Duration of those turns |
| `aaso_tokens_total` | counter | `agent`, `model`, `type` (`input`, `output`, `cache_read`, `cache_creation`) | Tokens, subagents included |
| `aaso_tool_calls_total` | counter | `agent`, `tool`, `result` (`ok`, `error`) | Finished tool calls, subagents included |

The pod reports what is counted, so the labels are bounded: `model` has at most 16 Claude models
per agent, `tool` is a tool of Claude Code or `mcp:<server>` of a server the Agent links, and
anything else is `other`.

## Operator start

`operator controller` and `operator api` serve `/healthz` while PostgreSQL is not reachable and
stay not ready, retrying after 1s doubled up to 15s. Wrong credentials or a failing migration
are logged as an error and show in the answer of `/readyz`.

## Network rules

The `methods` and `paths` of an egress rule bind only traffic that goes through the proxy,
which also adds the token. An agent can connect directly to any listed host, without a token,
and there no method or path rule applies. List a host only if that is acceptable.

## Develop

The tests need Linux, Docker, `helm` and the envtest binaries:

    mise run test

Without Linux, the parts that need neither Docker nor envtest run in a container:

    docker run --rm -v "$PWD":/src -w /src golang:1.27.4-bookworm go test ./internal/session/ ./internal/wrapper/

Image:

    mise run image

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
