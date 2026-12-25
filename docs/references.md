# What a Session needs and what it locks

Two rules:

1. A `Session` is not made while something it needs is missing.
2. What a living Session uses cannot be deleted.

Everything else is accepted in any order and becomes good by itself: an Agent before its login, a
pool before its Agent or its room. The `Accepted` condition of the Agent and of the pool says what
is missing.

- [What a Session needs](#what-a-session-needs)
- [What is locked](#what-is-locked)
- [Deleting a pool](#deleting-a-pool)
- [Installing](#installing)
- [Helm](#helm)
- [When no API copy is up](#when-no-api-copy-is-up)

## What a Session needs

Its Agent, its pool, its rooms, and what the Agent names: the `AgentAuth`, the `AgentMcpServer`s,
the `AgentMcpServerToolOverride`s and the `AgentHttpEgress`es. Missing means that the object does
not exist. All that is missing is named:

```
AgentAuth "claude" of Agent "planner" is missing; AgentsChat "feature-x" is missing
```

| Something the pool needs is missing | What happens |
|---|---|
| `POST /v1/messages` to the pool, also from the MCP server or Matrix | 202, `queued`. It waits, the pool says why, and it starts when the object is there |
| `Webhook`, `Schedule`, `chat_send` to the pool | The same. A Schedule without `queueMissed` drops further runs as `no_slot` while what waits takes the pool's slots |
| The pool itself is missing | The API answers 404. A Webhook answers 503 and a Schedule stands still, both `Accepted: False` |
| A message to a living Session | 202, as ever |
| `kubectl create` of a `Session` | Refused at once |

The API never refuses a message because an object is missing.

## What is locked

A deletion is refused at once while a living Session uses the object:

```
AgentAuth "claude" is used by Session "a" (Agent "planner"), Session "b" (Agent "planner")
```

After ten names it only counts them: `and 7 more`. Locked this way are `Agent`, `AgentAuth`,
`AgentMcpServer`, `AgentMcpServerToolOverride`, `AgentHttpEgress`, `AgentsChat` and `SessionPool`.

- An update is refused in one case. An `AgentAuth` cannot switch `monitorUsage` off or change the
  kind of its login while an enabled [usage limit](usage.md) of a pool relies on it. Pools count,
  with or without Sessions:

  ```
  SessionPool "a", SessionPool "b" rely on it: maxUsageThreshold: monitorUsage of AgentAuth "claude" is off
  ```

- A Session is living while it may still run: also while it is queued, while its next try is due,
  or while it is to be continued after a crash. One that is being stopped or deleted counts until
  its pod is gone, not until its history is cleaned up.
- A [warm Session](warm.md), in phase `Warm`, locks nothing: no event has taken it yet.
- A Session's own fields count, not those its pool has today. After a pool was changed to another
  Agent, its old Sessions lock the old Agent and not the new one.
- The garbage collector is refused like everybody else: an object in use whose owner was deleted
  stays, and goes by itself once the Sessions ended.
- Configuration that only refers locks no deletion: an Agent and a pool without a Session can
  lose anything.
- Not guarded: `Webhook`, `Schedule` and `Session` themselves, Secrets, volumes, Services, and
  objects of other operators. A missing Secret shows on the Session when it starts.
- Kubernetes has no lock over two objects. A creation and a deletion within the same milliseconds
  can both pass. The Session then fails to start with a message that names the object, is tried 8
  times and recovers when the object is back in that time. The same holds for an Agent that is
  changed to name something missing while its Session waits to be continued.

## Deleting a pool

A pool with a living Session cannot be deleted. A message that still waits for a slot has no
Session yet and does not lock: deleting the pool drops waiting messages, and the
[trigger log](triggers.md#the-trigger-log) shows them as `failed`, `pool_deleted`. A message that
waits for a missing Agent or room is not lost: it starts when they are back.

## Installing

- The chart makes one object outside the namespaces, a `ValidatingWebhookConfiguration`. Whoever
  installs or upgrades it needs the right to make, change and delete
  `validatingwebhookconfigurations`.
- The chart makes the certificate of the webhook, for ten years, and keeps it over upgrades. A
  diff without cluster access shows a new one each time: run helm-diff with `--dry-run=server`
  (`helmfile diff --diff-args --dry-run=server`). A tool that renders with `helm template` makes a
  new certificate at each render.
- A changed certificate refuses creations, guarded deletions and changes of a monitored
  `AgentAuth` for about a minute, until the API has read the new one.
- The API's admission port (9443) answers every pod of the cluster, also with
  `networkPolicy.enabled`, since a NetworkPolicy cannot name the API server. It answers with names
  of objects and Sessions, nothing else. Session pods do not reach it.
- Only the `namespaces` of the installation are covered.

## Helm

A chart that holds Agents and pools cannot be removed while their Sessions live.
[examples/pre-delete-hook.yaml](../examples/pre-delete-hook.yaml) is a `pre-delete` hook for its
`templates/`: it points each of the pools given to the Job at an Agent that does not exist, so
that they start nothing new, then stops their living Sessions and waits for them. Their history
stays.

- Helm does not say why a deletion was refused, only that it failed. Run it with `--debug`, or
  `kubectl delete --dry-run=server` the object, to see which Session holds it.
- Give Helm a `--timeout` above the time the Sessions need to stop.
- The hook ends the Sessions of its pools only. Stop Sessions made by hand yourself.
- `pre-delete` hooks run on an uninstall only. A `helm upgrade` that drops an object in use fails;
  repeat it once the Sessions ended.
- Removing the operator is never blocked: Helm removes the `ValidatingWebhookConfiguration` first,
  also when Agents and pools are in the same release. Deleting a namespace or a CRD goes through.

## When no API copy is up

The API process answers the webhook. While no copy of it answers, a `Session` cannot be made by
hand, nothing that is guarded can be deleted, and an `AgentAuth` with `monitorUsage` cannot be
changed, not even by a `helm upgrade` that changes nothing. A lock that opens in an outage is
none. The operator's own Sessions start as always, and a namespace can still be deleted. The way
out by hand:

```sh
kubectl delete validatingwebhookconfiguration <release namespace>-<chart fullname>
```

The next upgrade of the operator makes it again.
