#!/usr/bin/env bash
# Checks a person starts by hand against an installed operator. Those of the group claude use the
# real Claude Code and cost tokens; storage, git and load run the stand-in of test/cluster and cost
# none. Nothing in CI calls them. Parameters by environment, see below and test/cluster/run.sh.
#
#   test/demand/run.sh claude  turn-subscription|model-subscription|handover-100k|subagents|big-output
#                              |data-pages|data-dream|tr-model|tr-dream|interrupt-{sonnet,opus}-{think,bash}
#   test/demand/run.sh storage volume
#   test/demand/run.sh git     git
#   test/demand/run.sh load    data-load
#
# KUBECONFIG must name a file. KEEP=1 keeps the objects. The objects named aaso-test* in NAMESPACE
# are replaced and deleted, so one run at a time, and not beside test/cluster/run.sh.
set -euo pipefail

NAMESPACE=${NAMESPACE:-sessions} # where the Sessions run
OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator}
RELEASE=${RELEASE:-aaso}
WRAPPER_IMAGE=${WRAPPER_IMAGE:-} # default: that of the running operator's version
TOOLS_IMAGE=${TOOLS_IMAGE:-docker.io/library/python:3.14-slim-bookworm}
CLAUDE_SECRET=${CLAUDE_SECRET:-claude-login} # the subscription token, in NAMESPACE
CLAUDE_SECRET_KEY=${CLAUDE_SECRET_KEY:-token}
STORAGE_CLASS=${STORAGE_CLASS:-} # default: the cluster's
ACCESS_MODE=${ACCESS_MODE:-ReadWriteOnce}
PULL_SECRET=${PULL_SECRET:-}
KEEP=${KEEP:-}
GVISOR=${GVISOR:-}
READER_LABELS=${READER_LABELS:-any-agents.io/role=agent any-agents.io/history-reader=true}
MCP_CLIENT_LABEL=${MCP_CLIENT_LABEL:-aaso-test-mcp-client=true}

usage() { sed -n '6,10s/^# \{0,1\}//p' "$0" >&2; exit 2; }
group=${1:-} case=${2:-}
[[ $# == 2 ]] || usage
case "$group $case" in
"claude turn-subscription" | "claude model-subscription" | "claude handover-100k" | "claude subagents" | \
  "claude big-output" | "claude interrupt-sonnet-think" | "claude interrupt-sonnet-bash" | \
  "claude interrupt-opus-think" | "claude interrupt-opus-bash")
  needs="the subscription token in the Secret $CLAUDE_SECRET (key $CLAUDE_SECRET_KEY) of $NAMESPACE; costs tokens" ;;
"claude data-pages")
  needs="the Secret $CLAUDE_SECRET; costs tokens" ;;
"claude data-dream" | "claude tr-dream")
  needs="the Secret $CLAUDE_SECRET and mcpServer with a static token; costs tokens" ;;
"claude tr-model")
  needs="the Secret $CLAUDE_SECRET and webhook.enabled; costs tokens" ;;
"storage volume")
  needs="gVisor, image volumes and a storage class for $ACCESS_MODE (STORAGE_CLASS=${STORAGE_CLASS:-the default}); costs no tokens" ;;
"git git")
  needs="GIT_REPOS, GIT_OTHERS and GIT_SECRETS (one https URL, other URL and Secret of $NAMESPACE each); costs no tokens" ;;
"load data-load")
  needs="mcpServer with a static token, an API admitting READER_LABELS and MCP_CLIENT_LABEL, and get on nodes/proxy; costs no tokens" ;;
*) usage ;;
esac
echo "$group $case needs: $needs" >&2
[[ -n ${KUBECONFIG:-} && -f $KUBECONFIG ]] || { echo 'set KUBECONFIG to the file of the cluster to test' >&2; exit 2; }

here=$(cd "$(dirname "$0")" && pwd)
cluster=$here/../cluster
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
run=$(date +%s)-$$
pool=aaso-test
port_forward='' pull='[]'
[[ -z $PULL_SECRET ]] || pull="[{name: $PULL_SECRET}]"
PLACEHOLDER=aaso-egress-placeholder # what the agent holds where Claude wants a credential
# shellcheck disable=SC2034 # for claude.sh
PLACEHOLDER=aaso-egress-placeholder
# Shapes of real tokens, long enough not to match the prefixes that ship inside tools.
SHAPES='sk-ant-oat[0-9]{2}-[A-Za-z0-9_-]{40,}|gh[pousr]_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{60,}|x-access-token:[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{20,}|eC1hY2Nlc3MtdG9rZW46[A-Za-z0-9+/]{20,}|b2F1dGgyOmdscGF0[A-Za-z0-9+/]{10,}'

# The helpers of the cluster test: its functions only, cut out of its script.
eval "$(sed -n -e '/^k() {/,/^api_call()/p' -e '/^cleanup() {/,/^}/p' \
  -e '/^# --- what a case is made of/,/^# --- the cases/p' -e '/^entry() {/,/^history_holds()/p' "$cluster/run.sh")"
declare -F cleanup check wait_for message outside_blocked entry >/dev/null || { echo 'test/cluster/run.sh changed: helpers not found' >&2; exit 2; }
apply() { k apply -f - >&2; }

finish() {
  local status=$?
  trap - EXIT INT TERM
  # shellcheck disable=SC2086 # a list of processes
  [[ -z $port_forward ]] || { kill $port_forward && wait $port_forward; } 2>/dev/null || true
  if [[ -z $KEEP ]]; then
    { k delete schedule -l aaso-test=true --ignore-not-found --timeout=60s && cleanup &&
      k delete persistentvolumeclaim -l aaso-test=true --ignore-not-found --wait=false; } >&2 ||
      { echo 'cleanup failed: remove the aaso-test objects by hand' >&2; status=1; }
  fi
  rm -rf "$tmp"
  exit "$status"
}

# Like that of the cluster test, but the text goes over stdin: it may be larger than an argument.
message() { # id suffix, target field, target, text
  printf %s "$4" | jq -Rsc --arg id "$run-$case-$1" --arg ns "$NAMESPACE" --arg f "$2" --arg to "$3" \
    '{id: $id, namespace: $ns, text: .} + {($f): $to}' | api_call /messages -d @-
}
# The events of the Session, and once it is gone those of its runs in the history.
events() {
  local out uid number page after
  if out=$(api_call "/events?namespace=$NAMESPACE&session=$session&follow=false" 2>/dev/null); then
    sed -n 's/^data: //p' <<<"$out"
    return
  fi
  out=$(curl -fsS --max-time 30 "$API/history?namespace=$NAMESPACE&pool=$pool&limit=200") || return
  while read -r uid number <&3; do
    after=
    while :; do
      page=$(curl -fsS --max-time 60 "$API/history/$uid/$number?view=full${after:+&after=$after}") || return
      jq -c '.events[]' <<<"$page" || return
      after=$(jq -r '.next // empty' <<<"$page")
      [[ -n $after ]] || break
    done
  done 3< <(jq -r --arg s "$session" '[.runs[] | select(.session == $s)] | sort_by(.run)[] | "\(.uid) \(.run)"' <<<"$out")
}

# An Agent and a SessionPool aaso-test-<name>; stdin: more of the Agent's spec. The auth aaso-test
# runs the stand-in in place of Claude Code; aaso-test-claude is the real one.
agent() { # name auth maxSessions
  local extra mounts=''
  extra=$(cat)
  pool=aaso-test-$1
  [[ -z $GVISOR || $extra == *gVisor:* ]] || extra+=$'\ngVisor: {enabled: true}'
  [[ $extra == *idleTimeout:* ]] || extra+=$'\nidleTimeout: 10m'
  if [[ $2 == aaso-test ]]; then
    mounts="volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}${VOLUME:+, $VOLUME}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}${MOUNT:+
    - $MOUNT}"
  fi
  apply <<YAML || fail "$pool was not applied"
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: $pool, labels: {aaso-test: "true"}}
spec:
  authRef: $2
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 100m, memory: 512Mi}, limits: {memory: 2Gi}}
  $mounts
$(sed '/^$/d; s/^/  /' <<<"$extra")
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: $pool, labels: {aaso-test: "true"}}
spec: {agentRef: $pool, maxSessions: $3}
YAML
  k wait --for=condition=Accepted "agent/$pool" --timeout=90s >&2 || fail "$pool is not accepted"
  k wait --for=condition=TokenReady "sessionpool/$pool" --timeout=90s >&2 || fail "$pool has no token"
}

# The agent container; with GVISOR=1 through runsc into the sandbox, as a plain exec lands beside it.
# shellcheck disable=SC2016
IN_SANDBOX='e=(); while IFS= read -r -d "" v; do e+=("-env=$v"); done < <(env -0); exec /aaso/gvisor/runsc --root=/aaso/run exec "-user=$(id -u):$(id -g)" "-cwd=$PWD" "${e[@]}" agent bash -c "$1"'
in_agent() { # script
  local pod
  pod=$(session_pod) || return
  if [[ -n $GVISOR ]]; then k exec "$pod" -c agent -- bash -c "$IN_SANDBOX" sandbox "$1"; else k exec "$pod" -c agent -- bash -c "$1"; fi
}
dump_agent() {
  in_agent 'cat /proc/[0-9]*/environ /proc/[0-9]*/cmdline 2>/dev/null
    find /home/agent /workspace /tmp /var/tmp /dev/shm /run /etc -type f -exec cat {} + 2>/dev/null; true'
}
# What the command prints holds no token shape and not the pool's token; a failed or empty read fails.
clean() { # command...
  "$@" >"$tmp/$case.scan" && [[ -s $tmp/$case.scan ]] || return 1
  ! grep -qaE "$SHAPES" "$tmp/$case.scan" && ! grep -qaF -e "$(token_of)" "$tmp/$case.scan"
}
transcript_and_events() { api_call "/sessions/$NAMESPACE/$session/transcript" && events; }
tool_used() { has ".type == \"agent.tool_use\" and (((.name // \"\") + ((.input // {}) | tostring)) | contains(\"$1\"))"; } # text
session_gone() { local o && o=$(k get session "$session" --ignore-not-found -o name) && [[ -z $o ]]; }
pods_over() { local o && o=$(k get pod -l "any-agents.io/session=$session" -o name) && [[ -z $o ]]; }
ended_idle() { # the Session ran once, ended idle and is in the history
  wait_for 400 'end of the Session' session_gone
  wait_for 90 'idle run in the history' entry idle
  # shellcheck disable=SC2154 # set by entry
  check 'the Session took more than one run' test "$(jq -r .run <<<"$found")" = 1
}

# The data MCP server of the release as aaso-test-data, with a copy of its static token.
data_server() {
  local service secret key
  # shellcheck source=/dev/null
  . "$cluster/case-data.sh"
  service=$(mcp_service)
  check 'no Service of the MCP server: is mcpServer enabled?' test -n "$service"
  read -r secret key <<<"$(token_secret)"
  check 'the release has no static MCP token' test -n "$key"
  static=$(static_token "$secret" "$key")
  printf %s "$static" | k create secret generic aaso-test-mcp-token --from-file=token=/dev/stdin --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'the token was not copied'
  apply <<YAML || fail 'the AgentMcpServer was not applied'
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: aaso-test-data, labels: {aaso-test: "true"}}
spec:
  url: http://$service.$OPERATOR_NAMESPACE.svc.cluster.local:8090/mcp
  auth: {token: {secretRef: {name: aaso-test-mcp-token, key: token}}}
YAML
  check 'the AgentMcpServer is not accepted' k wait --for=condition=Accepted agentmcpserver/aaso-test-data --timeout=90s
}
# tools.py in a pod, as AgentMcpServer aaso-test-tools.
tools_server() {
  k create configmap aaso-test-tools --from-file="$here/tools.py" --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'tools.py was not applied'
  apply <<YAML || fail 'the tools server was not applied'
apiVersion: v1
kind: Pod
metadata: {name: aaso-test-tools, labels: {aaso-test: "true", aaso-test-app: tools}}
spec:
  automountServiceAccountToken: false
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: app
      image: $TOOLS_IMAGE
      command: [python3, -u, -B, /app/tools.py]
      readinessProbe: {tcpSocket: {port: 8080}, periodSeconds: 1}
      resources: {requests: {cpu: 20m, memory: 32Mi}, limits: {memory: 128Mi}}
      volumeMounts: [{name: app, mountPath: /app}]
  volumes: [{name: app, configMap: {name: aaso-test-tools}}]
---
apiVersion: v1
kind: Service
metadata: {name: aaso-test-tools, labels: {aaso-test: "true"}}
spec:
  selector: {aaso-test-app: tools}
  ports: [{port: 8080}]
---
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: aaso-test-tools, labels: {aaso-test: "true"}}
spec:
  url: http://aaso-test-tools.$NAMESPACE.svc.cluster.local:8080/mcp
YAML
  check 'the tools server is not ready' k wait --for=condition=Ready pod/aaso-test-tools --timeout=180s
  check 'the tools server is not accepted' k wait --for=condition=Accepted agentmcpserver/aaso-test-tools --timeout=90s
}
tools_http() { # path [body]: GET, or POST of the body
  k exec aaso-test-tools -- python3 -c 'import sys, urllib.request as u
data = sys.argv[2].encode() if len(sys.argv) > 2 else None
print(u.urlopen("http://127.0.0.1:8080" + sys.argv[1], data, timeout=30).read().decode())' "$@"
}

forward() { # service port; sets FORWARDED
  local log=$tmp/forward-$1 end=$((SECONDS + 30))
  kubectl -n "$OPERATOR_NAMESPACE" port-forward "svc/$1" ":$2" >"$log" 2>&1 &
  port_forward+=" $!"
  local port=''
  until port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$log") && [[ -n $port ]]; do
    ((SECONDS < end)) || return
    sleep 1
  done
  FORWARDED=http://127.0.0.1:$port
}
service_of() { # component
  op get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$1" -o jsonpath='{.items[0].metadata.name}'
}

setup() {
  local operator file files=()
  k delete schedule -l aaso-test=true --ignore-not-found --timeout=60s >&2 && cleanup >&2 || return
  if [[ -z $WRAPPER_IMAGE ]]; then
    operator=$(op get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" \
      -o jsonpath='{.items[0].spec.template.spec.containers[0].image}') || return
    WRAPPER_IMAGE=${operator/session-operator:/session-wrapper:}
  fi
  for file in "$cluster"/claude.sh "$cluster"/case-*.sh "$here"/case-*.sh; do files+=("--from-file=$file"); done
  k create configmap aaso-test-scripts "${files[@]}" --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || return
  apply <<YAML || return
apiVersion: v1
kind: Secret
metadata: {name: aaso-test-key, labels: {aaso-test: "true"}}
stringData: {token: made-up-no-model-is-asked}
---
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  apiKey:
    secretKeyRef: {name: aaso-test-key, key: token}
YAML
  [[ $group != claude ]] || apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test-claude, labels: {aaso-test: "true"}}
spec:
  subscription:
    secretKeyRef: {name: $CLAUDE_SECRET, key: $CLAUDE_SECRET_KEY}
YAML
  api_service=$(service_of api) || return
  forward "$api_service" 8080 || return
  API=$FORWARDED/v1
}

# shellcheck source=/dev/null
. "$here/$group.sh"
trap finish EXIT
trap 'exit 130' INT TERM
setup || { echo "FAIL $case: setup, see the lines above"; exit 1; }
session='' n=0
set +e
(
  set -e
  case $case in
  interrupt-*) IFS=- read -r _ model mode <<<"$case" && check_interrupt "$model" "$mode" ;;
  *) "check_${case//-/_}" ;;
  esac
  ((n > 0)) || fail 'asserted nothing'
  echo "ok $case" >"$tmp/$case"
) >&2
set -e
line=$(cat "$tmp/$case" 2>/dev/null) || line="FAIL $case: the check died"
echo "$line"
[[ $line == "ok $case" ]]
