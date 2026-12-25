# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034 # variables shared with the script that sources this
# What test/cluster/run.sh and test/demand/run.sh both use.

NAMESPACE=${NAMESPACE:-sessions} # where the Sessions run
OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator}
RELEASE=${RELEASE:-aaso}
WRAPPER_IMAGE=${WRAPPER_IMAGE:-} # default: that of the running operator's version
STORAGE_CLASS=${STORAGE_CLASS:-} # default: the cluster's
PULL_SECRET=${PULL_SECRET:-}     # for the MCP server's pod; session pods get the operator's
KEEP=${KEEP:-}
GVISOR=${GVISOR:-}
READER_LABELS=${READER_LABELS:-any-agents.io/role=agent any-agents.io/history-reader=true}
MCP_CLIENT_LABEL=${MCP_CLIENT_LABEL:-aaso-test-mcp-client=true}

k() { kubectl -n "$NAMESPACE" --request-timeout=30s "$@"; }
op() { kubectl -n "$OPERATOR_NAMESPACE" --request-timeout=30s "$@"; }
# token_secret and case_pool: a case that sends to a second pool while pool names another.
token_of() { k get secret "${token_secret:-$pool-token}" -o jsonpath='{.data.token}' | base64 --decode; }
auth() { printf 'Authorization: Bearer %s\n' "$(token_of)"; }
api_call() { curl -fsS --max-time 15 -H @<(auth) "$API$1" "${@:2}"; }
apply() { k apply -f - >&2; }
# A pod may take its grace period, 180 s by default, and then its history is saved and erased.
end_sessions() { # session/name...
  k delete "$@" --ignore-not-found --timeout=300s && return
  k get session,pod
  k get session -o json | jq -c '.items[] | [.metadata.name, .metadata.finalizers, .status.conditions]' # what holds it
  return 1
}
# A pool with a living Session cannot be deleted: first no new one, then those that live.
end_pools() { # pool...
  local pool sessions failed=0
  for pool; do
    [[ -n $(k get sessionpool "$pool" --ignore-not-found -o name) ]] || continue
    k patch sessionpool "$pool" --type=merge -p '{"spec":{"agentRef":"uninstalled"}}' || failed=1
    k wait --for=condition=Accepted=false "sessionpool/$pool" --timeout=60s || failed=1
  done
  for pool; do
    sessions=$(k get session -o jsonpath="{range .items[?(@.spec.poolRef==\"$pool\")]}session/{.metadata.name} {end}") || failed=1
    # shellcheck disable=SC2086 # a list of names
    [[ -z $sessions ]] || end_sessions $sessions || failed=1
    k delete sessionpool "$pool" --ignore-not-found --timeout=60s || failed=1
  done
  return "$failed"
}
cleanup() {
  local sessions pools kinds f failed=0 # every step is tried
  for f in $(compgen -A function cleanup_); do "$f" || failed=1; done # those of the cases
  k delete webhook,schedule -l aaso-test=true --ignore-not-found --timeout=60s || failed=1
  # The pools first, so that no new Session comes; a Session needs its Agent to go.
  pools=$(k get sessionpool -l aaso-test=true -o jsonpath='{.items[*].metadata.name}') || failed=1
  # shellcheck disable=SC2086 # a list of names
  end_pools $pools || failed=1
  # Sessions of no pool, or of one that is gone. A pool's labels go into spec.labels: by name.
  sessions=$(k get session -o json | jq -r '.items[] | select((.spec.poolRef // "" | test("^aaso-test(-|$)")) or .metadata.labels["aaso-test"] == "true") | "session/\(.metadata.name)"') || failed=1
  # shellcheck disable=SC2086 # a list of names
  [[ -z $sessions ]] || end_sessions $sessions || failed=1
  k delete agent,agentauth,agenthttpegress,agentmcpserver,pod,service,configmap,secret -l aaso-test=true \
    --ignore-not-found --timeout=90s || failed=1
  # A release before chat has no such kind.
  kinds=$(k api-resources --api-group=any-agents.io -o name) || failed=1
  [[ $kinds != *agentschats.* ]] || k delete agentschat -l aaso-test=true --ignore-not-found --timeout=60s || failed=1
  op delete pod,networkpolicy -l aaso-test=true --ignore-not-found --timeout=60s || failed=1
  return "$failed"
}

# --- what a case is made of; each runs in a subshell of its own, with case, session and n

fail() {
  echo "FAIL $case: $1" >"$tmp/$case"
  exit 1
}
check() { # what is wrong otherwise, command...
  "${@:2}" || fail "$1"
  n=$((n + 1))
}
wait_for() { # seconds, what, command...
  local end=$((SECONDS + $1))
  until "${@:3}" 2>/dev/null; do
    ((SECONDS < end)) || fail "no $2 within ${1}s"
    sleep 1
  done
}
claimed() { session=$(message "$2" pool "${case_pool:-$pool}" "$1" | jq -r '.session // empty') && [[ -n $session ]]; }
start() { wait_for 90 'Session' claimed "$1" "${2:-1}"; } # prompt [message id, for a case's next Session]
send() { message "${2:-2}" session "$session" "$1" >/dev/null; } # text [message id]
has() { events | jq -es "any(.[]; $1)" >/dev/null; }
turns() { events | jq -es "[.[] | select(.type == \"turn.completed\")] | length >= $1" >/dev/null; }
turn() { wait_for "${2:-150}" "completed turn $1" turns "$1"; } # number, seconds
answer() { events | jq -rs "[.[] | select(.type == \"turn.completed\")][$1 - 1].text"; }
says() { # turn, pattern
  local got
  got=$(answer "$1")
  # shellcheck disable=SC2053 # a pattern
  [[ $got == $2 ]] || {
    echo "$case: turn $1 answered: $got" >&2
    return 1
  }
}
session_is() { api_call "/sessions/$NAMESPACE/$session" | jq -e "$1" >/dev/null; }
session_pod() { k get pod -l "any-agents.io/session=$session" --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}'; }
# What a script said with report in a run of the Session; its turn is held until a message.
reported() { # [run]
  local said=".type == \"agent.message\" and .run == ${1:-1} and (.text | startswith(\"report \"))"
  wait_for 150 'report of the script' has "$said"
  events | jq -rs "first(.[] | select($said)).text[7:]"
}
# The agent container; with GVISOR=1 through runsc into the sandbox, as a plain exec lands beside it.
# shellcheck disable=SC2016
IN_SANDBOX='e=(); while IFS= read -r -d "" v; do e+=("-env=$v"); done < <(env -0); exec /aaso/gvisor/runsc --root=/aaso/run exec "-user=$(id -u):$(id -g)" "-cwd=$PWD" "${e[@]}" agent bash -c "$1"'
in_agent() { # script
  local pod
  pod=$(session_pod) || return
  if [[ -n $GVISOR ]]; then k exec "$pod" -c agent -- bash -c "$IN_SANDBOX" sandbox "$1"; else k exec "$pod" -c agent -- bash -c "$1"; fi
}
lacks() { ! grep -aqiF -f <(printf '%s\n' "$1") "$2"; } # value file; the value in no argument list
# A pod of the test outside the Sessions, and what its curl gets: "<http code> <exit code>".
outside_pod() { # name
  apply <<YAML || fail "pod $1 was not applied"
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {aaso-test: "true"}}
spec:
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: curl
      image: $WRAPPER_IMAGE
      command: [sleep, "900"]
      resources: {requests: {cpu: 10m, memory: 32Mi}, limits: {memory: 128Mi}}
YAML
  k wait --for=condition=Ready "pod/$1" --timeout=120s >&2 || fail "pod $1 is not ready"
}
outside() { # pod curl-arguments
  k exec "$1" -- sh -c 'curl -s -o /dev/null --connect-timeout 8 -m 10 -w "%{http_code}" "$@"; echo " $?"' sh "${@:2}"
}
outside_gets() { [[ $(outside "$1" "${@:3}") == "$2" ]]; } # pod answer curl-arguments
entry() { # reason
  found=$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$pool" |
    jq -ce --arg s "$session" --arg r "$1" 'first(.runs[] | select(.session == $s and .reason == $r))')
}

# --- the data MCP server of the release

mcp_service() {
  op get svc -l "app.kubernetes.io/instance=$RELEASE" -o json |
  jq -r '.items[].metadata.name | select(endswith("-mcp-server"))'
}
# The Secret of the static token, which the API mounts: name and key.
token_secret() {
  op get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" -o json |
    jq -er '.items[0].spec.template.spec.volumes[] | select(.name == "mcp-token") | .secret | "\(.secretName) \(.items[0].key)"'
}
static_token() { # name key
  op get secret "$1" -o json | jq -er --arg k "$2" '.data[$k] | @base64d'
}
# The data MCP server of the release as aaso-test-data, or the name given, with a copy of its
# static token and the lines given added to its spec. Sets service and static, which a caller may
# declare local.
data_server() { # [name, spec lines]
  local secret key name=${1:-aaso-test-data} copy=aaso-test-mcp-token
  [[ -z ${1:-} ]] || copy=$1-token
  service=$(mcp_service)
  check 'no Service of the MCP server: is mcpServer enabled?' test -n "$service"
  read -r secret key <<<"$(token_secret)"
  check 'the release has no static MCP token' test -n "$key"
  static=$(static_token "$secret" "$key")
  # The AgentMcpServer reads its token in the namespace of the Sessions: a copy, over stdin.
  printf %s "$static" | k create secret generic "$copy" --from-file=token=/dev/stdin --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'the token was not copied'
  apply <<YAML || fail 'the AgentMcpServer was not applied'
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: $name, labels: {aaso-test: "true"}}
spec:
  url: http://$service.$OPERATOR_NAMESPACE.svc.cluster.local:8090/mcp
  auth: {token: {secretRef: {name: $copy, key: token}}}
  ${2:-}
YAML
  check 'the AgentMcpServer is not accepted' k wait --for=condition=Accepted "agentmcpserver/$name" --timeout=90s
}
