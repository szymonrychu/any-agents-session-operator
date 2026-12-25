# any-agents-session-operator chart

The controller, the API, the MCP gateway and, when enabled, the webhook process, from one image,
plus the CRDs.

Required values: `image.repository`, `namespaces`, an admin token, `mcpGatewayKey` (random, at
least 32 characters), a database (or
`cnpg.enabled`) and object storage (`s3.endpoint` and `s3.bucket` with credentials; or
`objectBucket.enabled`; or `s3.bucketConfigMap` with credentials for an ObjectBucketClaim made
elsewhere). See `values.yaml`.

## Secrets

`adminToken`, `mcpGatewayKey`, `database.url`, `s3.accessKey`, `s3.secretKey`, `s3.ca`,
`mcpServer.auth.token` and `imagePullSecret` take one of two shapes, never both:

```yaml
value: "..."                               # the chart makes the Secret and hands it to the pods
secretFrom: {name: my-secret, value: key}  # an existing Secret; value is the key inside it
```

A changed plain value of the database URL, an S3 key, the S3 CA or the gateway key rolls the pods (a salted
checksum annotation; the salt is in its own Secret). Tokens are read on use and need no restart.
A referenced Secret cannot be tracked: after changing one the pods read only at start, restart the
Deployments.

`imagePullSecret` also reaches session pods: the controller adds it to each of them. With `value`
the chart makes it in the release namespace and in each of `namespaces`; with `secretFrom` a
Secret of that name must be in all of those.

Helm keeps plain values in the release Secret in the cluster: whoever may read Secrets of the
release namespace reads them.

## MCP gateway

Two replicas (`mcpGateway.replicas`) behind the Service `<fullname>-mcp-gateway`, with a
disruption budget. Session pods reach it and no MCP server. With `networkPolicy.enabled` it
admits the session pods of `namespaces` on its MCP port and
`networkPolicy.metricsFrom` on its metrics port 8081. It is off by default: then every
pod of the cluster reaches both ports, and a call is refused only for want of a session's key.

It connects to no loopback, link-local, unspecified or multicast address. Put the pod and Service
ranges of the cluster into `mcpGateway.deniedCIDRs`: without them a DNS name that points inside
the cluster goes around `serviceNamespaces`. With the grant `ClientCredentials` each copy holds
its own token, so a login server that cancels older tokens needs `mcpGateway.replicas: 1`.

`mcpGateway.autoscaling.enabled` lets a HorizontalPodAutoscaler set the number of copies instead
of `replicas`; the cluster needs a metrics API, for example metrics-server. The default metric is
CPU: memory says little, as Go keeps it up to its limit. Connections, not requests, are spread over
the copies, so a connection that stays open stays on its copy. A copy that goes away finishes its
calls for up to 60s and ends its streams, which clients open again. With the grant
`ClientCredentials` and a login server that cancels older tokens, leave it off and keep one copy.
Switching it on in a running release can take the gateway to one copy for a moment, because
`replicas` leaves the manifest.

The gauge `aaso_mcp_gateway_pool_used_ratio` (see "Metrics") shows when more copies help, and any
metrics adapter, for example KEDA, can scale on it; its label `pool` is `requests`, `answers` or
`decoding`. In `aaso_mcp_gateway_requests_total` the result `busy` (the `requests` or `decoding`
pool is full) is helped by more copies, `session_limit` (one session at its own limit) is not. A
full `answers` pool makes calls wait and shows only in the gauge.

Upgrading from 0.5.0: see the README of the repository.

In a rolling update a stopping copy of the API or the gateway accepts for 5s more and gives
the requests in flight 60s; a tool call that takes longer is cut off. Open event streams end.

A network policy of an MCP server has to admit the gateway's pods: those of the release
namespace with the labels `app.kubernetes.io/name: any-agents-session-operator`,
`app.kubernetes.io/instance: <release>` and `app.kubernetes.io/component: mcp-gateway`.

## Admission

Always on. The API answers a validating admission webhook on port 9443, behind the Service
`<fullname>-admission`:

- A Session is not created while something it needs is missing: its Agent, pool or a room, or the
  AgentAuth, an AgentMcpServer, override or AgentHttpEgress of its Agent. All that is missing is
  named.
- What a Session that may still run uses is not deleted: its Agent, pool, rooms and what that
  Agent links. The refusal names the Sessions.

The chart makes the certificate, for ten years, in the Secret `<fullname>-admission`, and keeps it
over upgrades with `lookup`. `helm template` and a diff without cluster access show a new one each
time; with helm-diff, `--dry-run=server` stops that. A changed certificate is read without a
restart.

`failurePolicy` is `Fail`: while no copy of the API answers, both are refused. The controller may
still create its Sessions, and a namespace can still be deleted. The way out by hand is to delete
the ValidatingWebhookConfiguration `<release namespace>-<fullname>`; the next upgrade makes it
again.

The port is open to every pod, also with `networkPolicy.enabled`, because a NetworkPolicy cannot
name the API server. It answers with names of objects and Sessions only. Each copy holds at most
32 MiB of request bodies in work, answers 503 beyond that, and checks 4 requests at once. One that
waited 5 s for its turn is refused as `not checked`: send it again.

The webhook covers the `namespaces` only. The ValidatingWebhookConfiguration is cluster-wide, so
whoever installs or upgrades the chart needs the right to make one.

## Chat

`chat.enabled` lets the sessions of an `AgentsChat` message each other. The API serves them on
`chat.port` behind the Service `<fullname>-chat` and reads the gateway key. It is off by default.
With `networkPolicy.enabled` that port admits the session pods of `namespaces`.

## MCP server

`mcpServer.enabled` makes the API serve sessions, history, messages and the queue as MCP tools at
`/mcp`, on port `mcpServer.port` behind the Service `<fullname>-mcp-server`. It is off by
default. A valid login opens every tool and every pool, deleting included: see `docs/mcp.md` in
the repository.

The login is a static token (`mcpServer.auth.token`, `value` or `secretFrom`, at least 32
characters; a changed one works without a restart), OIDC (`mcpServer.auth.oidc.issuer` and
`.audience`) or both.

Sessions reach the server through the MCP gateway: put the release namespace into
`serviceNamespaces` and name the Service in an `AgentMcpServer`. The gateway reads the login from
a Secret in the namespace of that `AgentMcpServer`, so with a static token the same value is in two
Secrets. Who may write an `AgentHttpEgress` there could send that Secret to the MCP port past the
tool list: turn `networkPolicy.enabled` on, so that the port refuses session pods. It then admits
the gateway's pods and `networkPolicy.mcpIngressFrom` only.

From outside the cluster, all off by default, on the host of `mcpServer.publicURL`, for `/mcp` and
the login metadata only:

- `mcpServer.ingress`: an Ingress.
- `mcpServer.httpRoute`: an HTTPRoute on an existing Gateway (`parentRefs`).
- `mcpServer.gateway`: with the HTTPRoute and instead of `parentRefs`, a Gateway of the chart's
  own, with the certificate of `tlsSecret`.

Add the pods of the ingress controller or of the Gateway's proxies to
`networkPolicy.mcpIngressFrom`.

## Webhooks

`webhook.enabled` runs `operator webhook`: the addresses of the `Webhook` objects, under
`/hooks/`, behind the Service `<fullname>-webhook` on `webhook.port`. It is off by default, and a
`Webhook` then has no status. `webhook.publicURL` is what `status.url` shows; without it the
Service in the cluster.

From outside the cluster, all off by default, on the host of `webhook.publicURL`, for `/hooks/`
only: `webhook.ingress`, `webhook.httpRoute` and `webhook.gateway`, which work as those of the
MCP server above.

With `networkPolicy.enabled` it admits `networkPolicy.webhookIngressFrom` only, and an empty list
admits nobody: list the senders, the ingress controller or the proxies of the Gateway there.

## Disruption budgets

The controller, the API, the MCP gateway and the webhook each have one with `maxUnavailable: 1`.

## Metrics

The controller and the MCP gateway serve Prometheus metrics on port 8081, path `/metrics`.
`metrics.serviceMonitor.enabled` adds a headless Service for each and one ServiceMonitor that
keeps the `aaso_` metrics only. With `networkPolicy.enabled` port 8081 of both admits
`networkPolicy.metricsFrom` only: list your Prometheus there.
`metrics.contextGauges` adds `aaso_context_tokens` and `aaso_context_window_tokens`, a series per
running session and subagent.

## CRDs

They are templates, not `crds/`: Helm never upgrades what is in `crds/`. They carry
`helm.sh/resource-policy: keep`, so removing the release leaves them and every Session.
Delete them by hand. `files/crds` is a link to `config/crd`.

## Access

Roles and RoleBindings only in the listed namespaces; the one object of the release outside them
and the release namespace is the ValidatingWebhookConfiguration of "Admission". The controller makes the token of each
SessionPool in the Secret `<pool>-token`; the API has no right on Secrets.

What RBAC cannot express:

- The MCP gateway gets, creates and updates Secrets in the listed namespaces, for the logins of
  the MCP servers. It can read every Secret there.
- With `webhook.enabled` the webhook process gets Secrets in the listed namespaces, for the
  logins of the webhooks. It can read every Secret there.
- The controller has no get, list or watch on Secrets, but `delete` covers every Secret of
  the namespace and returns the deleted object.
- Whoever may create Jobs can mount any Secret of the namespace. The controller therefore
  has to be trusted with all of them.
- `create` takes no resource names, so "only the Secrets it made" does not exist.
- An in-cluster MCP, egress or `AgentAuth` endpoint host in a namespace that is in neither `namespaces` nor
  `serviceNamespaces` is refused: the gateway does not reach such a server, and the controller
  cannot look up such an egress Service.
