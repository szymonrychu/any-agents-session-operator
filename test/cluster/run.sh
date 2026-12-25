#!/usr/bin/env bash
# Tests the operator of a cluster with Sessions in which claude.sh stands in for Claude Code: no
# model is asked. Parameters by environment, see below. KEEP=1 keeps the objects.
# The objects named aaso-test* in NAMESPACE are replaced and deleted, so one run at a time; with an
# operator image pinned by digest WRAPPER_IMAGE must be set. GVISOR=1 runs the Sessions in gVisor.
# The chat case is left out when the release has no chat port. It needs NAMESPACE among the release's
# namespaces: with networkPolicy.enabled the chart admits their session pods to that port.
# The webhook case is left out when the release has no webhook. Its events come from the pod
# aaso-test-mcp: a release with networkPolicy.enabled must admit it in webhookIngressFrom.
# The lock case is left out when the release has no chat port or no ValidatingWebhookConfiguration.
# The usage case is left out when the release has no ValidatingWebhookConfiguration.
set -euo pipefail

NAMESPACE=${NAMESPACE:-sessions} # where the Sessions run
OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator}
RELEASE=${RELEASE:-aaso}
WRAPPER_IMAGE=${WRAPPER_IMAGE:-} # default: that of the running operator's version
MCP_IMAGE=${MCP_IMAGE:-}         # needs perl; default: WRAPPER_IMAGE
STORAGE_CLASS=${STORAGE_CLASS:-} # default: the cluster's
PULL_SECRET=${PULL_SECRET:-}     # for the MCP server's pod; session pods get the operator's
KEEP=${KEEP:-}
GVISOR=${GVISOR:-}

cases=(message tool mcp resume stop self shell)
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=case-webhook.sh
. "$here/case-webhook.sh"
# shellcheck source=case-self.sh
. "$here/case-self.sh"
# shellcheck source=case-chat.sh
. "$here/case-chat.sh"
# shellcheck source=case-lock.sh
. "$here/case-lock.sh"
# shellcheck source=case-usage.sh
. "$here/case-usage.sh"
# shellcheck source=case-warm.sh
. "$here/case-warm.sh"
# shellcheck source=case-shell.sh
. "$here/case-shell.sh"
tmp=$(mktemp -d)
run=$(date +%s)-$$ # message ids are taken once, so they differ between runs
port_forward=

k() { kubectl -n "$NAMESPACE" --request-timeout=30s "$@"; }
auth() { printf 'Authorization: Bearer %s\n' "$(k get secret "${token_secret:-aaso-test-token}" -o jsonpath='{.data.token}' | base64 --decode)"; }
api_call() { curl -fsS --max-time 15 -H @<(auth) "$API$1" "${@:2}"; }

cleanup() {
  # The pools first, so that no new Session comes; a Session needs its Agent to go.
  local failed=0 # every step is tried
  end_pools aaso-test aaso-test-chat || failed=1
  cleanup_lock || failed=1
  cleanup_usage || failed=1
  cleanup_warm || failed=1
  k delete webhook/aaso-test secret/aaso-test-hook --ignore-not-found --timeout=60s || failed=1
  k delete agent/aaso-test agent/aaso-test-chat agentschat/aaso-test agentauth/aaso-test agenthttpegress/aaso-test-api agentmcpserver/aaso-test-mcp \
    pod/aaso-test-mcp service/aaso-test-mcp configmap/aaso-test-scripts secret/aaso-test-key \
    --ignore-not-found --timeout=90s || failed=1
  return "$failed"
}
finish() {
  local status=$?
  trap - EXIT INT TERM
  [[ -z $port_forward ]] || { kill "$port_forward" && wait "$port_forward"; } 2>/dev/null || true
  if [[ -z $KEEP ]] && ! cleanup >&2; then
    echo 'cleanup failed: remove the aaso-test objects by hand' >&2
    ((status)) || status=1
  fi
  rm -rf "$tmp"
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT TERM

setup_failed() {
  local c
  for c in "${cases[@]}"; do echo "FAIL $c: setup: $1"; done
  echo "total 0/${#cases[@]} ok"
  exit 1
}

apply() { k apply -f - >&2; }

setup() {
  local operator api_service pull='[]' storage='' gvisor=''
  local c case_files=() webhook chat api_address
  cleanup >&2 || return
  webhook=$(kubectl -n "$OPERATOR_NAMESPACE" get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=webhook" \
    -o jsonpath='{range .items[*]}http://{.metadata.name}.{.metadata.namespace}.svc.cluster.local:{.spec.ports[0].port}{end}') || return
  if [[ -n $webhook ]]; then
    cases+=(webhook)
    # shellcheck disable=SC2034 # for case-webhook.sh
    WEBHOOK=$webhook hook_secret=$(openssl rand -hex 32)
  else
    echo 'skip webhook: the release has no webhook'
  fi
  if [[ -z $WRAPPER_IMAGE ]]; then
    operator=$(kubectl -n "$OPERATOR_NAMESPACE" get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" \
      -o jsonpath='{.items[0].spec.template.spec.containers[0].image}') || return
    WRAPPER_IMAGE=${operator/session-operator:/session-wrapper:}
  fi
  # By name: other Services of the API's pods carry its labels too.
  api_service=$(kubectl -n "$OPERATOR_NAMESPACE" get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | grep -- '-api$') || return
  chat=$(kubectl -n "$OPERATOR_NAMESPACE" get svc "${api_service%-api}-chat" --ignore-not-found \
    -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}') || return
  api_address=$(kubectl -n "$OPERATOR_NAMESPACE" get svc "$api_service" -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}') || return
  if [[ -n $chat ]]; then
    cases+=(chat)
  else
    echo 'skip chat: the release has no chat port'
  fi
  local lock
  lock=$(kubectl get validatingwebhookconfiguration "$OPERATOR_NAMESPACE-${api_service%-api}" --ignore-not-found -o name) || return
  if [[ -z $lock ]]; then
    echo "skip lock: the release has no ValidatingWebhookConfiguration $OPERATOR_NAMESPACE-${api_service%-api}"
  elif [[ -z $chat ]]; then
    echo 'skip lock: it needs a room, and the release has no chat port'
  else
    cases+=(lock)
  fi
  if [[ -z $lock ]]; then
    echo "skip usage: the release has no ValidatingWebhookConfiguration $OPERATOR_NAMESPACE-${api_service%-api}"
  else
    cases+=(usage)
  fi
  for c in "${cases[@]}"; do case_files+=("--from-file=$here/case-$c.sh"); done
  [[ -z $PULL_SECRET ]] || pull="[{name: $PULL_SECRET}]"
  [[ -z $STORAGE_CLASS ]] || storage="storageClassName: $STORAGE_CLASS, "
  [[ -z $GVISOR ]] || gvisor='gVisor: {enabled: true}'

  k create configmap aaso-test-scripts --from-file="$here/claude.sh" --from-file="$here/mcp.pl" \
    "${case_files[@]}" --dry-run=client -o json | jq '.metadata.labels = {"aaso-test": "true"}' | apply || return
  apply <<YAML || return
apiVersion: v1
kind: Secret
metadata: {name: aaso-test-key, labels: {aaso-test: "true"}}
stringData: {token: made-up-no-model-is-asked}
---
apiVersion: v1
kind: Pod
metadata: {name: aaso-test-mcp, labels: {aaso-test: "true", aaso-test-app: mcp}}
spec:
  automountServiceAccountToken: false
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: mcp
      image: ${MCP_IMAGE:-$WRAPPER_IMAGE}
      command: [perl, /aaso-test/mcp.pl]
      readinessProbe: {tcpSocket: {port: 8080}, periodSeconds: 1}
      resources: {requests: {cpu: 10m, memory: 32Mi}, limits: {memory: 128Mi}}
      volumeMounts: [{name: scripts, mountPath: /aaso-test}]
  volumes: [{name: scripts, configMap: {name: aaso-test-scripts}}]
---
apiVersion: v1
kind: Service
metadata: {name: aaso-test-mcp, labels: {aaso-test: "true"}}
spec:
  selector: {aaso-test-app: mcp}
  ports: [{port: 8080}]
YAML
  k wait --for=condition=Ready pod/aaso-test-mcp --timeout=90s >&2 || return
  apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  apiKey:
    secretKeyRef: {name: aaso-test-key, key: token}
---
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: aaso-test-mcp, labels: {aaso-test: "true"}}
spec:
  url: http://aaso-test-mcp.$NAMESPACE.svc.cluster.local:8080/mcp
---
apiVersion: any-agents.io/v1alpha1
kind: AgentHttpEgress
metadata: {name: aaso-test-api, labels: {aaso-test: "true"}}
spec:
  rules:
    - {host: $api_service.$OPERATOR_NAMESPACE.svc.cluster.local, port: 8080, scheme: http, methods: [GET], paths: [/v1/history]}
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  idleTimeout: 20s
  selfCommand: {enabled: true}
  terminationGracePeriodSeconds: 30
  stopMessage: aaso-test says stop
  labels: {any-agents.io/history-reader: "true"} # for an operator whose API admits only those
  envs:
    - {name: AASO_TEST_API, value: "http://$api_service.$OPERATOR_NAMESPACE.svc.cluster.local:8080"}
    - {name: AASO_TEST_CHAT, value: "$chat"}
  egressRefs: [aaso-test-api]
  mcpServerRefs: [{name: aaso-test-mcp}]
  volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test
  maxSessions: ${#cases[@]}
  volumeClaimTemplates:
    - metadata: {name: work}
      spec: {${storage}accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
  volumeMounts: [{name: work, mountPath: /workspace}]
YAML
  k wait --for=condition=Accepted agentmcpserver/aaso-test-mcp agent/aaso-test --timeout=60s >&2 || return
  k wait --for=condition=TokenReady sessionpool/aaso-test --timeout=90s >&2 || return
  [[ -z $chat ]] || setup_chat || return
  [[ " ${cases[*]} " != *' lock '* ]] || setup_lock || return
  [[ " ${cases[*]} " != *' usage '* ]] || setup_usage || return
  if [[ -n $webhook ]]; then
    apply <<YAML || return
apiVersion: v1
kind: Secret
metadata: {name: aaso-test-hook, labels: {aaso-test: "true"}}
stringData: {secret: "$hook_secret"}
---
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  poolRef: aaso-test
  path: aaso-test
  auth: {hmac: {secretKeyRef: {name: aaso-test-hook, key: secret}}}
  startPrompt: "webhook {{ .body.word }}"
YAML
    k wait --for=condition=Accepted webhook/aaso-test --timeout=120s >&2 || return
  fi

  kubectl -n "$OPERATOR_NAMESPACE" port-forward "svc/$api_service" :8080 >"$tmp/port-forward" 2>&1 &
  port_forward=$!
  local port='' end=$((SECONDS + 30))
  until port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/port-forward") && [[ -n $port ]]; do
    ((SECONDS < end)) || return
    sleep 1
  done
  API=http://127.0.0.1:$port/v1
}

# The room of the chat case, and an Agent and a pool in it. Reads the locals of setup.
setup_chat() {
  apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentsChat
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  startPrompt: "chat peer {{ .from.session }} {{ .text }}"
  followupPrompt: "{{ .from.session }}: {{ .text }}"
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test-chat, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  idleTimeout: 60s
  terminationGracePeriodSeconds: 30
  envs:
    - {name: AASO_TEST_CHAT, value: "$chat"}
    - {name: AASO_TEST_API_ADDR, value: "$api_address"}
  volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-test-chat, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test-chat
  maxSessions: 3
  chatRefs: [{name: aaso-test, allowNewSessions: true, allowRoomMessages: true}]
YAML
  k wait --for=condition=Accepted agentschat/aaso-test agent/aaso-test-chat --timeout=60s >&2 || return
  k wait --for=condition=TokenReady sessionpool/aaso-test-chat --timeout=90s >&2 || return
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
message() { # id suffix, target field, target, text
  api_call /messages -d "$(jq -nc --arg id "$run-$case-$1" --arg ns "$NAMESPACE" --arg f "$2" --arg to "$3" --arg t "$4" \
    '{id: $id, namespace: $ns, text: $t} + {($f): $to}')"
}
claimed() { session=$(message 1 pool "${case_pool:-aaso-test}" "$1" | jq -r '.session // empty') && [[ -n $session ]]; }
start() { wait_for 90 'Session' claimed "$1"; } # prompt
send() { message 2 session "$session" "$1" >/dev/null; }
events() { api_call "/events?namespace=$NAMESPACE&session=$session&follow=false" | sed -n 's/^data: //p'; }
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

# --- the cases

case_message() {
  start "message $run"
  wait_for 150 'script waiting for input' has '.type == "agent.message" and .text == "waiting"'
  send "more $run"
  turn 1 60
  check 'the answer lacks the prompt or the message' says 1 "got: message $run + more $run"
  check 'no message.delivered event' has '.type == "message.delivered"'
}

case_tool() {
  local gvisor=no
  [[ -z $GVISOR ]] || gvisor=yes
  start tool
  turn 1
  check 'the command did not reach the API through the proxy' says 1 'tool: code=200 via=127.0.0.1 runs=array gvisor=*'
  check "gVisor is not $gvisor" says 1 "* gvisor=$gvisor"
}

case_mcp() {
  start "mcp $run"
  turn 1
  check 'the MCP tool did not answer' says 1 "mcp: mcp-server got mcp $run"
}

case_resume() {
  local first second read='.type == "turn.completed" and (.text | startswith("read="))'
  start "resume write $run"
  turn 1
  check 'the file was not written' says 1 'wrote on *'
  first=$(answer 1)
  check 'the pod was not deleted' k delete pod -l "any-agents.io/session=$session" --wait=false
  wait_for 90 'second run' session_is '.run == 2'
  send 'resume read'
  wait_for 150 'answer of the second run' has "$read"
  second=$(events | jq -rs "[.[] | select($read)][0].text")
  check "the file or the conversation is gone: $second" test "${second% on *}" = "read=$run earlier=1"
  check 'the second run is in the same pod' test "${first##* on }" != "${second##* on }"
}

entry() { # reason
  found=$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=aaso-test" |
    jq -ce --arg s "$session" --arg r "$1" 'first(.runs[] | select(.session == $s and .reason == $r))')
}
history_has() { # jq condition on an event, jq arguments
  curl -fsS --max-time 15 "$API/history/$(jq -r '"\(.uid)/\(.run)"' <<<"$found")?view=full" |
    jq -e "${@:2}" "any(.events[]; $1)" >/dev/null
}
# shellcheck disable=SC2016 # a jq program
history_holds() { history_has '.type == "turn.completed" and .text == $t' --arg t "$1"; } # text of an answer

case_stop() {
  start "stop $run"
  turn 1
  check 'the prompt was not answered' says 1 "ready $run"
  check 'the stop was refused' api_call "/sessions/$NAMESPACE/$session/stop" -X POST -o /dev/null
  # The Session is deleted right after its end: what it answered is read from the history.
  wait_for 90 'stopped run in the history' entry stopped
  check 'the history lacks the answer' history_holds "handover $run: aaso-test says stop"
}

run_case() {
  case=$1 n=0 session=
  "case_$case"
  ((n > 0)) || fail 'asserted nothing'
  echo "ok $case" >"$tmp/$case"
}

setup || setup_failed 'see the lines above'
[[ ${1:-} != warm ]] || cases=(warm) # by name only
for c in "${cases[@]}"; do
  run_case "$c" >&2 &
done
# Not a plain wait: the port-forward never ends.
for job in $(jobs -p); do
  [[ $job == "$port_forward" ]] || wait "$job" || true
done

passed=0
for c in "${cases[@]}"; do
  line=$(cat "$tmp/$c" 2>/dev/null) || line="FAIL $c: the case died"
  echo "$line"
  [[ $line != "ok $c" ]] || passed=$((passed + 1))
done
echo "total $passed/${#cases[@]} ok"
((passed == ${#cases[@]}))
