# Warm sessions

A pool can keep empty Sessions ready. Their pods run, Claude does not. The next event takes one, so
it does not wait for the image and the volumes.

```yaml
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: triage}
spec:
  agentRef: triage
  maxSessions: 5
  warmSessions: 2     # default 0, at most maxSessions
status:
  queued: 0
  running: 1          # without the warm ones
  warm: 2             # those whose pod is up
```

[examples/warm.yaml](../examples/warm.yaml) has a whole set of objects.

A warm Session is a `Session` in the phase `Warm`. It holds a slot of its pool. The answer to a
message that takes one has `state: "claimed"` and the name of the Session.

| Case | What happens |
|---|---|
| An event needs a new Session | It takes a warm one at once, also one whose pod still starts. Else it starts or waits as without them |
| An event for a living Session (`key`, `reuse: true`) | It goes there and takes none |
| Something already waits in the pool | A new event takes none |
| One was taken | The next is made, while a slot is free and nothing waits |
| All slots are warm and one event comes | It takes one. Warm and active together never exceed `maxSessions` |
| All slots are warm, and a crashed Session or one made with `kubectl` waits | One warm Session goes and frees its slot |
| The pool, the Agent or something the Agent names changes | The warm ones are replaced. No event starts on the old Agent |
| The pool reaches its [usage limit](usage.md) | Warm ones stay, none is handed out, none is made |
| The pool is refused or deleted | Its warm ones go |
| The pod of a warm one is lost, crashes or never comes up | The Session goes, and the pool pauses (below) |
| A warm one is stopped or deleted by hand | It goes, and the pool makes another |
| A message to a warm Session by its name | 404, as for an ended one |

A warm Session that no event took leaves no history. It [locks nothing](references.md#what-is-locked)
and is [in no room](chat.md#who-is-in-a-room).

## What to know

- Each warm Session holds the CPU and memory it requests all day, and its own volume if the pool
  makes one. It uses no tokens.
- Slow preparation saves time only in `initContainers`. A start hook runs when the event is there.
  A short `git fetch` in a start hook makes an old clone new.
- Any change of the pool's `spec` replaces them, also of `maxSessions` alone.
- Events may start a little later while warm Sessions are replaced.
- A warm Session older than 24 hours is replaced. The certificate of a run is valid for 7 days from
  the start of its pod.
- A warm Session uses a changed Secret once Kubernetes has updated the file. The exception: one of
  its init containers or sidecars already sent a request with that credential. From the first such
  request on, a Session keeps the value until its pod ends.
- A new image under the same tag is not noticed until the 24 hours are over. Deleting the warm
  Sessions helps at once.
- A Secret that an Agent gives to a container as an environment variable is fixed when the pod
  starts.
- A warm Session that fails is not repaired. It ends, and its pool makes no new one for one minute.
  Events start as without warm Sessions meanwhile.
