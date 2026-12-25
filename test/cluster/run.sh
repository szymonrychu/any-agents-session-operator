#!/usr/bin/env bash
# Tests the operator of a cluster with Sessions in which claude.sh stands in for Claude Code: no
# model is asked. Parameters by environment, see below and lib.sh. KEEP=1 keeps the objects.
#
#   test/cluster/run.sh             # message tool mcp resume stop self shell, and webhook, chat, lock and
#                                   # usage if there are
#   test/cluster/run.sh case...     # those only, of the above and of
#     security wrapper-port containers logs closing                       (case-pod.sh)
#     endpoint-x-api-key endpoint-bearer hostile auth-missing-secret      (case-login.sh)
#     history-agent-proxy history-agent-direct history-outside history-no-egress  (case-history.sh)
#     data-read-static data-network data-rotate                           (case-data.sh)
#     tr-payloads tr-background tr-idle-race tr-memory tr-bad-image       (case-triggers.sh)
#     history-load history-expiry                                         (case-load.sh)
#     self-name self-many                                                 (case-self.sh)
#     nudge                                                               (case-nudge.sh)
#     gv-inside gv-net gv-stop gv-memory gv-image gv-long                 (case-gvisor.sh)
#     chat                                                               (case-chat.sh)
#     warm                                                               (case-warm.sh)
#     rolling rolling-upgrade kill outage evict                           (case-ha-fail.sh)
#
# The named cases may need: networkPolicy.enabled with apiIngressFrom admitting READER_LABELS from
# NAMESPACE (history-*, data-network); mcpServer.enabled with a static token (data-*), with
# mcpIngressFrom admitting MCP_CLIENT_LABEL (data-network) and two API copies (data-rotate, which
# changes the release's token for a while and runs after the others).
# tr-payloads and tr-memory: a webhook that admits their pods aaso-test-*-send (label aaso-test=true).
# tr-idle-race: the clock of this machine agrees with the cluster's.
# tr-bad-image: controller.extraArgs [--start-timeout=60s, --start-backoff=1s, --start-backoff-max=5s].
# gv-*: apiIngressFrom as above (gv-net, gv-stop), and nodes that gVisor starts on (up.sh). gv-long
# takes GV_LONG_ROUNDS (2) rounds, GV_LONG_EVERY (180) seconds apart.
# history-load: apiIngressFrom as above, and nodes/proxy for the memory (also tr-memory).
# history-expiry, on a throwaway cluster only, as it writes to the database and restarts the
# controller, after the others: PSQL (a command that reads SQL, e.g. "kubectl -n db exec -i
# deploy/postgres -- psql -U postgres"), S3_URL (the bucket as a pod of NAMESPACE reaches it, e.g.
# http://s3.db.svc.cluster.local:7070/sessions), S3_USER (access:secret), S3_REGION, S3_PREFIX.
# rolling to evict: see case-ha-fail.sh; on a throwaway cluster only, alone, one after another.
# tr-payloads, tr-memory and history-load run python in PYTHON_IMAGE.
# The objects named aaso-test* in NAMESPACE are replaced and deleted, so one run at a time; with an
# operator image pinned by digest WRAPPER_IMAGE must be set. GVISOR=1 runs the Sessions in gVisor.
# The chat case is left out when the release has no chat port or no MCP server for data (with its
# static token). It needs NAMESPACE among the release's
# namespaces: with networkPolicy.enabled the chart admits their session pods to that port.
# The webhook case is left out when the release has no webhook. Its events come from the pod
# aaso-test-mcp: a release with networkPolicy.enabled must admit it in webhookIngressFrom.
# The lock case is left out when the release has no chat port or no ValidatingWebhookConfiguration.
# The usage case is left out when the release has no ValidatingWebhookConfiguration.
set -euo pipefail

MCP_IMAGE=${MCP_IMAGE:-}         # needs perl; default: WRAPPER_IMAGE

named=$#
cases=(message tool mcp resume stop self shell)
((named == 0)) || cases=("$@")
pool=aaso-test # a case with an Agent of its own changes it
set_up=''       # the cases whose setup_<case> runs in setup
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
. "$here/lib.sh"
tmp=$(mktemp -d)
run=$(date +%s)-$$ # message ids are taken once, so they differ between runs
port_forward=

wants() { [[ " ${cases[*]} " == *" $1 "* ]]; }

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

# A default case that needs something of the release: without it, left out with a line, or a
# failure when it was asked for by name. Its case-<name>.sh may have setup_ and cleanup_<name>.
optional() { # case, value and what is missing when it is empty, ...
  local c=$1
  shift
  while (($#)); do
    if [[ -z $1 ]]; then
      ((named)) || { echo "skip $c: $2"; return 0; }
      ! wants "$c" || { echo "$c: $2" >&2; return 1; }
      return 0
    fi
    shift 2
  done
  if ((named == 0)); then
    cases+=("$c")
    loaded "$c"
  fi
  ! wants "$c" || set_up+=" $c"
}

setup_failed() {
  local c
  for c in "${cases[@]}"; do echo "FAIL $c: setup: $1"; done
  echo "total 0/${#cases[@]} ok"
  exit 1
}

setup() {
  local operator file case_files=() webhook
  pull='[]' storage='' gvisor=''
  cleanup >&2 || return
  webhook=$(kubectl -n "$OPERATOR_NAMESPACE" get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=webhook" \
    -o jsonpath='{range .items[*]}http://{.metadata.name}.{.metadata.namespace}.svc.cluster.local:{.spec.ports[0].port}{end}') || return
  if ((named == 0)); then
    if [[ -n $webhook ]]; then
      cases+=(webhook)
      loaded webhook
    else
      echo 'skip webhook: the release has no webhook'
    fi
  fi
  # shellcheck disable=SC2034 # for case-webhook.sh and case-triggers.sh
  WEBHOOK=$webhook
  if wants webhook; then
    [[ -n $webhook ]] || { echo 'the release has no webhook' >&2; return 1; }
    # shellcheck disable=SC2034 # for case-webhook.sh
    hook_secret=$(openssl rand -hex 32)
  fi
  for file in "$here"/case-*.sh "$here"/*.py; do case_files+=("--from-file=$file"); done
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
  # Not optional(): setup_chat is run by the case itself.
  local data_mcp
  data_mcp=$(mcp_service) || return
  if ((named == 0)); then
    if [[ -n $chat && -n $data_mcp ]]; then
      cases+=(chat)
      loaded chat
    else
      echo 'skip chat: the release has no chat port or no MCP server for data'
    fi
  fi
  if wants chat; then
    [[ -n $chat && -n $data_mcp ]] || { echo 'the release has no chat port or no MCP server for data' >&2; return 1; }
  fi
  local admission no_admission="the release has no ValidatingWebhookConfiguration $OPERATOR_NAMESPACE-${api_service%-api}"
  admission=$(kubectl get validatingwebhookconfiguration "$OPERATOR_NAMESPACE-${api_service%-api}" --ignore-not-found -o name) || return
  optional lock "$admission" "$no_admission" "$chat" 'it needs a room, and the release has no chat port' || return
  optional usage "$admission" "$no_admission" || return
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
  local c
  for c in $set_up; do "setup_$c" || return; done
  if wants webhook; then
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

  # The last ready copy: history-load fills every stream place of the first (api_pod_ip).
  local api_pod
  api_pod=$(op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" -o json |
    jq -er '[.items[] | select(.metadata.deletionTimestamp == null and any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | last | .metadata.name // empty') || return
  kubectl -n "$OPERATOR_NAMESPACE" port-forward "pod/$api_pod" :8080 >"$tmp/port-forward" 2>&1 &
  port_forward=$!
  local port='' end=$((SECONDS + 30))
  until port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/port-forward") && [[ -n $port ]]; do
    ((SECONDS < end)) || return
    sleep 1
  done
  API=http://127.0.0.1:$port/v1
}

# --- what a case is made of; each runs in a subshell of its own, with case, session and n

message() { # id suffix, target field, target, text
  api_call /messages -d "$(jq -nc --arg id "$run-$case-$1" --arg ns "$NAMESPACE" --arg f "$2" --arg to "$3" --arg t "$4" \
    '{id: $id, namespace: $ns, text: $t} + {($f): $to}')"
}
events() { api_call "/events?namespace=$NAMESPACE&session=$session&follow=false" | sed -n 's/^data: //p'; }
# An Agent and a SessionPool aaso-test-<name> of a case's own; stdin: more of the Agent's spec.
own_agent() { # name auth
  pool=aaso-test-$1
  {
    cat <<YAML
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: $pool, labels: {aaso-test: "true"}}
spec:
  authRef: $2
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
YAML
    sed 's/^/  /'
    cat <<YAML
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: $pool, labels: {aaso-test: "true"}}
spec: {agentRef: $pool, maxSessions: 1}
YAML
  } | apply || fail "$pool was not applied"
  k wait --for=condition=Accepted "agent/$pool" --timeout=90s >&2 || fail "$pool is not accepted"
  k wait --for=condition=TokenReady "sessionpool/$pool" --timeout=90s >&2 || fail "$pool has no token"
}
# The environments, command lines and files of the agent container hold none of the values. The
# placeholder, which they do hold, shows that they were read.
agent_holds_none() { # value...
  local v
  in_agent 'cat /proc/[0-9]*/environ /proc/[0-9]*/cmdline 2>/dev/null; true' >"$tmp/$case.dump"
  in_agent 'find /home/agent /workspace /tmp /var/tmp /dev/shm /run /etc -type f -exec cat {} + 2>/dev/null; true' >"$tmp/$case.files"
  check 'control: the placeholder is not in a file of the agent container' grep -aqF aaso-egress-placeholder "$tmp/$case.files"
  check 'control: the placeholder is not in the agent container' grep -aqF aaso-egress-placeholder "$tmp/$case.dump"
  cat "$tmp/$case.files" >>"$tmp/$case.dump"
  for v; do
    check 'a value to search for is empty' test -n "$v"
    check 'a secret is in the agent container' lacks "$v" "$tmp/$case.dump"
  done
}
outside_blocked() { case $(outside "$@") in '000 7' | '000 28') ;; *) return 1 ;; esac; }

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

# shellcheck disable=SC2154 # found is set by entry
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

# The files with mock and test side; the others are the session pod's only.
for file in "$here"/case-*.sh; do
  # shellcheck source=/dev/null
  ! grep -q 'transcript:-' "$file" || . "$file"
done

run_case() {
  case=$1 n=0 session=
  set -E # the last failed command is what ended a case that died
  trap 'echo "${BASH_SOURCE[0]##*/}:$LINENO: $BASH_COMMAND" >"$tmp/$case.died"' ERR
  "case_${case//-/_}"
  ((n > 0)) || fail 'asserted nothing'
  echo "ok $case" >"$tmp/$case"
}

# A case without a function would only say that it died: the run ends before anything is applied.
loaded() { # case...
  local c
  for c; do
    declare -F "case_${c//-/_}" >/dev/null || {
      echo "no case $c" >&2
      trap - EXIT
      rm -rf "$tmp"
      exit 2
    }
  done
}
loaded "${cases[@]}"
# They change what the others use (the token, the controller, the release): alone, after them.
alone=(data-rotate history-expiry rolling rolling-upgrade kill outage evict)
setup || setup_failed 'see the lines above'
for c in "${cases[@]}"; do
  [[ " ${alone[*]} " == *" $c "* ]] || run_case "$c" >&2 &
done
# Not a plain wait: the port-forward never ends.
for job in $(jobs -p); do
  [[ $job == "$port_forward" ]] || wait "$job" || true
done
# In the foreground, where an interrupt still reaches the restore of data-rotate.
for c in "${alone[@]}"; do
  wants "$c" || continue
  set +e
  (
    set -e
    run_case "$c"
  ) >&2
  set -e
done

passed=0
for c in "${cases[@]}"; do
  line=$(cat "$tmp/$c" 2>/dev/null) || line="FAIL $c: the case died at $(head -n 1 "$tmp/$c.died" 2>/dev/null)"
  echo "$line"
  [[ $line != "ok $c" ]] || passed=$((passed + 1))
done
echo "total $passed/${#cases[@]} ok"
((passed == ${#cases[@]}))
