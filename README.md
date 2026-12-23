# any-agents-session-operator

A Kubernetes operator that runs interactive [Claude Code](https://claude.com/claude-code)
sessions, one per pod. You send a prompt to an HTTP API, a pod works on it, and you follow the
events it produces. The tokens the session needs stay in a sidecar outside the agent: the agent
sees placeholders, and the sidecar adds the real values to the requests you allowed.

This project is not made, endorsed or supported by Anthropic.

**Status: alpha.** The API is `any-agents.io/v1alpha1` and may change without a migration path.

| Kind | What it says |
|---|---|
| `Agent` | what a session pod looks like: image, resources, environment, Claude settings; its MCP servers and egress |
| `AgentMcpServer` | an MCP server, its login and extra headers |
| `AgentMcpServerToolOverride` | another name or description for one tool of a server (not applied yet) |
| `AgentHttpEgress` | hosts, methods and paths a session may reach, and which token goes where |
| `SessionPool` | an Agent, mounts, a limit of running sessions and an access token |
| `Session` | one conversation; the operator makes it from a prompt and runs it, again when needed |

How a prompt travels:

1. A client posts `{id, prompt}` to a pool of the API. It is queued in PostgreSQL; the same `id`
   is taken once.
2. When the pool and the operator have a free slot, the operator creates a `Session` and for it a
   Job: the pod holds the wrapper with Claude Code, the proxy sidecar and its own network policy.
3. The wrapper types the prompt into Claude Code. The client follows the events through the API.
4. The transcript is saved to S3 while the session runs. An idle pod exits; a later message
   starts another run that resumes the conversation.

## Limits

- It needs Cilium: the network boundary of a session is a `CiliumNetworkPolicy`.
- Injected tokens are not renewed. A token that expires stays expired until someone updates its
  Secret.
- There are no per-tool limits for MCP servers: a session may call every tool of a server it is
  given. The `allowedTools` and `deniedTools` of an Agent are not enforced yet. Do not connect a
  server whose tools can do harm.
- Of the logins of an `AgentMcpServer` only `token` works yet: `userPassword` and `oidc` are
  refused.
- Who may write an `Agent` may set pod labels, and other NetworkPolicies of the cluster may trust
  those labels.
- `serviceNamespaces` opens whole namespaces: MCP servers and egress rules may point at any
  Service in a listed namespace.
- The agent container is the only boundary around what the agent runs. There is no gVisor or
  virtual machine underneath.

## Install

Needs: Kubernetes with Cilium, `helm`, `helmfile`, `kubectl`, `jq`, a PostgreSQL (the
example uses CloudNativePG) and an S3 bucket (the example uses an ObjectBucketClaim).

The images (`ghcr.io/szymonrychu/any-agents-session-operator` and
`ghcr.io/szymonrychu/any-agents-session-wrapper`, `0.1.0`) and the chart
(`oci://ghcr.io/szymonrychu/charts/any-agents-session-operator`) exist from the first release
on. To run your own build, make the images from `images/`.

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

curl -sS -H @<(auth) -d '{"id":"hello-1","prompt":"Say hello"}' $api/pools/sessions/quickstart/events
name=$(curl -sS -H @<(auth) $api/sessions | jq -r '.sessions[0].name')   # empty for a moment
curl -sN -H @<(auth) $api/sessions/sessions/$name/events                  # the answer: turn_completed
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
  poolTokens:
    - namespace: sessions
      secretFrom: {name: quickstart-pool-token, value: token}
  # only if you had one: {name: aaso-any-agents-session-operator-pull, value: .dockerconfigjson}
  ```

Do not keep the output of `helmfile template`: it holds the Secrets.

## Wrapper

Each session pod runs a wrapper that drives Claude Code and serves it to the operator over HTTP:
[docs/wrapper.md](docs/wrapper.md). The API for clients is in [docs/api.md](docs/api.md).

## Agents

An Agent cannot change how its pod is isolated. Its `pod.annotations` must start with
`prometheus.io/`, `checksum/`, `cluster-autoscaler.kubernetes.io/` or `karpenter.sh/`
(others select AppArmor and seccomp profiles, extra networks or injected sidecars), projected
service account tokens are refused, and so are environment variables that override the proxy
or the CA of the operator. An egress rule injects a credential over `http` only towards a
Service of the cluster.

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
