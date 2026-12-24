#!/usr/bin/env bash
# Sends one webhook event per second to one Session in which claude.sh stands in for Claude Code,
# reads its event stream and prints a line for each event that was refused, lost or doubled.
# No model is asked. Everything is sent and read by a pod in the cluster, through the Services:
#
#   test/cluster/steady.sh [seconds]     # default 600
#
# Parameters by environment as of run.sh; KEEP=1 keeps the objects. The objects labelled
# aaso-test=steady in NAMESPACE are replaced and deleted, so one run at a time. The release needs a
# webhook, and with networkPolicy.enabled must admit the pod aaso-steady in webhookIngressFrom and
# apiIngressFrom. Exit 0: every event arrived once, in one Session.
set -euo pipefail

# --- in the pod

# HOOK_URL, HOOK_TOKEN, HOOK_NAME, API, TOKEN and NAMESPACE come from the pod's env.
# shellcheck disable=SC2153
send() { # number
  local out
  out=$(curl -sS --max-time 15 -H "Authorization: Bearer $HOOK_TOKEN" -d "{\"n\":$1}" -w '\n%{http_code}' "$HOOK_URL") || out=$'\n000'
  echo "$1 ${out##*$'\n'} $(jq -r '.trigger // empty' <<<"${out%$'\n'*}" 2>/dev/null)" >"sent/$1"
}

get() { curl -fsS --max-time 15 -H "Authorization: Bearer $TOKEN" "$API$1"; }

# Appends the data of every complete event to the file events, also over a restart of the API.
follow() { # session
  local field id='' data='' last=''
  while true; do
    while IFS= read -r field; do
      case $field in
        'id: '*) id=${field#id: } ;;
        'data: '*) data=${field#data: } ;;
        '')
          [[ -z $data ]] || {
            printf '%s\n' "$data" >>events
            last=$id
          }
          data=
          ;;
      esac
    done < <(curl -sN -H "Authorization: Bearer $TOKEN" ${last:+-H "Last-Event-ID: $last"} \
      "$API/events?namespace=$NAMESPACE&session=$1" 2>/dev/null)
    data=
    sleep 1
  done
}

typed() { jq -r 'select(.type == "user.message") | .text | select(startswith("steady ")) | ltrimstr("steady ")' events; }

entries() {
  local after='' page
  : >entries
  while true; do
    page=$(get "/triggers?kind=webhook&name=$HOOK_NAME&limit=200${after:+&after=$after}") || return
    jq -c '.triggers[]' <<<"$page" >>entries
    after=$(jq -r '.next // empty' <<<"$page")
    [[ -n $after ]] || return 0
  done
}

listen() { # once the Session of the webhook is in the log
  local session
  session=$(get "/triggers?kind=webhook&name=$HOOK_NAME&limit=1" | jq -r '.triggers[0].session // empty') || return 0
  [[ -n $session ]] || return 0
  follow "$session" &
  follower=$!
}

inside() { # seconds
  local n end
  follower=
  cd /tmp
  mkdir sent
  : >events
  for ((n = 1; n <= $1; n++)); do
    send "$n" &
    [[ -n $follower ]] || listen
    sleep 1
  done
  until (($(find sent -type f | wc -l) >= $1)); do sleep 1; done
  cat sent/* | sort -n >answers

  # Until every accepted event is typed, or nothing more came for 5 minutes.
  local missing before=-1
  end=$((SECONDS + 300))
  while true; do
    [[ -n $follower ]] || listen
    missing=$(comm -23 <(awk '$2 == 202 {print $1}' answers | sort) <(typed 2>/dev/null | sort -u) | wc -l)
    ((missing > 0)) || break
    ((missing == before)) || end=$((SECONDS + 300))
    before=$missing
    ((SECONDS < end)) || break
    sleep 5
  done
  sleep 10 # for one that is typed twice
  [[ -z $follower ]] || kill "$follower" 2>/dev/null || true
  typed >numbers
  for ((n = 0; n < 60; n++)); do
    ! entries || break
    sleep 5
  done

  jq -r --rawfile answers answers --rawfile typed numbers -n '
    def lines(text): text | split("\n") | map(select(. != ""));
    [inputs] as $entries
    | (lines($answers) | map(split(" ") | {n: .[0], status: .[1], id: .[2]})) as $sent
    | (lines($typed) | reduce .[] as $n ({}; .[$n] += 1)) as $count
    | ($entries | map({key: .id, value: .}) | from_entries) as $byID
    | ($sent | map(select(.status == "202"))) as $accepted
    | [ $sent[] | select(.status != "202") | "refused \(.n): status \(.status)" ] as $refused
    | [ $accepted[] | . as $a | $byID[$a.id] as $e
        | if $e == null then "lost \($a.n): not in the trigger log"
          elif $e.outcome != "started" and $e.outcome != "sent" then "lost \($a.n): \($e.outcome) \($e.reason)"
          elif $count[$a.n] == null then "lost \($a.n): not delivered"
          else empty end ] as $lost
    | [ $sent[] | select(($count[.n] // 0) > 1) | "doubled \(.n): delivered \($count[.n]) times" ] as $doubled
    | ($accepted | map({key: .id, value: true}) | from_entries) as $known
    | [ $entries[] | select($known[.id] | not) | "unanswered entry \(.id): \(.outcome) \(.reason)" ] as $unanswered
    | ([ $entries[].session | select(. != "") ] | unique) as $sessions
    | ($refused + $lost + $doubled + $unanswered)[],
      "sessions: \($sessions | join(" "))",
      "sent \($sent | length) accepted \($accepted | length) refused \($refused | length) lost \($lost | length)"
      + " doubled \($doubled | length) entries \($entries | length) sessions \($sessions | length)"
  ' entries >report
  jq -r 'select(.type == "gap") | "gap: events up to \(.id) are lost to the stream"' events >>report
  cat report
  ! grep -qE '^(refused|lost|doubled|gap)' report && grep -q ' sessions 1$' report
}

if [[ ${1:-} == inside ]]; then
  inside "$2"
  exit
fi

# --- outside

seconds=${1:-600}
NAMESPACE=${NAMESPACE:-sessions}
OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator}
RELEASE=${RELEASE:-aaso}
WRAPPER_IMAGE=${WRAPPER_IMAGE:-}
PULL_SECRET=${PULL_SECRET:-}
KEEP=${KEEP:-}
GVISOR=${GVISOR:-}
here=$(cd "$(dirname "$0")" && pwd)
name=aaso-steady-$(date +%s)

k() { kubectl -n "$NAMESPACE" --request-timeout=30s "$@"; }
apply() { k apply -f - >&2; }
service() { # component
  kubectl -n "$OPERATOR_NAMESPACE" get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$1" \
    -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.namespace} {.spec.ports[0].port}{"\n"}{end}' |
    awk -v end="-$1\$" '$1 ~ end { printf "http://%s.%s.svc.cluster.local:%s", $1, $2, $3 }' # by name: others carry the label too
}

cleanup() {
  local sessions failed=0
  k delete webhook,sessionpool,pod -l aaso-test=steady --ignore-not-found --timeout=90s || failed=1
  sessions=$(k get session -o jsonpath='{range .items[?(@.spec.poolRef=="aaso-steady")]}session/{.metadata.name} {end}') || failed=1
  # shellcheck disable=SC2086 # a list of names
  [[ -z $sessions ]] || k delete $sessions --ignore-not-found --timeout=120s || failed=1
  k delete agent,agentauth,configmap,secret -l aaso-test=steady --ignore-not-found --timeout=90s || failed=1
  return "$failed"
}
finish() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -z $KEEP ]] && ! cleanup >&2; then
    echo 'cleanup failed: remove the objects labelled aaso-test=steady by hand' >&2
    ((status)) || status=1
  fi
  exit "$status"
}

webhook=$(service webhook)
api=$(service api)
[[ -n $webhook && -n $api ]] || {
  echo "the release $RELEASE has no API or no webhook" >&2
  exit 1
}
if [[ -z $WRAPPER_IMAGE ]]; then
  operator=$(kubectl -n "$OPERATOR_NAMESPACE" get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" \
    -o jsonpath='{.items[0].spec.template.spec.containers[0].image}')
  WRAPPER_IMAGE=${operator/session-operator:/session-wrapper:}
fi
pull='[]' gvisor=''
[[ -z $PULL_SECRET ]] || pull="[{name: $PULL_SECRET}]"
[[ -z $GVISOR ]] || gvisor='gVisor: {enabled: true}'
hook_token=$(openssl rand -hex 32)
trap finish EXIT
trap 'exit 130' INT TERM
cleanup >&2

# shellcheck disable=SC2016 # expands in the session pod
k create configmap aaso-steady-scripts --from-file="$here/claude.sh" --from-file="$here/steady.sh" \
  --from-literal='case-steady.sh=answer "got: $line"' --dry-run=client -o json |
  jq '.metadata.labels = {"aaso-test": "steady"}' | apply
apply <<YAML
apiVersion: v1
kind: Secret
metadata: {name: aaso-steady-key, labels: {aaso-test: steady}}
stringData: {token: made-up-no-model-is-asked}
---
apiVersion: v1
kind: Secret
metadata: {name: aaso-steady-hook, labels: {aaso-test: steady}}
stringData: {token: "$hook_token"}
---
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-steady, labels: {aaso-test: steady}}
spec:
  apiKey:
    secretKeyRef: {name: aaso-steady-key, key: token}
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-steady, labels: {aaso-test: steady}}
spec:
  authRef: aaso-steady
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  idleTimeout: 1h
  volumes: [{name: aaso-test, configMap: {name: aaso-steady-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-steady, labels: {aaso-test: steady}}
spec:
  agentRef: aaso-steady
  maxSessions: 1
---
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata: {name: $name, labels: {aaso-test: steady}}
spec:
  poolRef: aaso-steady
  path: $name
  auth: {token: {secretKeyRef: {name: aaso-steady-hook, key: token}}}
  reuse: true
  startPrompt: "steady {{ .body.n }}"
YAML
k wait --for=condition=TokenReady sessionpool/aaso-steady --timeout=90s >&2
k wait --for=condition=Accepted "webhook/$name" --timeout=120s >&2
apply <<YAML
apiVersion: v1
kind: Pod
metadata: {name: aaso-steady, labels: {aaso-test: steady}}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: steady
      image: $WRAPPER_IMAGE
      command: [bash, /aaso-test/steady.sh, inside, "$seconds"]
      env:
        - {name: NAMESPACE, value: "$NAMESPACE"}
        - {name: API, value: "$api/v1"}
        - {name: HOOK_NAME, value: "$name"}
        - {name: HOOK_URL, value: "$webhook/hooks/$name"}
        - {name: TOKEN, valueFrom: {secretKeyRef: {name: aaso-steady-token, key: token}}}
        - {name: HOOK_TOKEN, valueFrom: {secretKeyRef: {name: aaso-steady-hook, key: token}}}
      resources: {requests: {cpu: 100m, memory: 64Mi}, limits: {memory: 512Mi}}
      volumeMounts: [{name: scripts, mountPath: /aaso-test}]
  volumes: [{name: scripts, configMap: {name: aaso-steady-scripts}}]
YAML

# The pod is polled: a watch would not live through an upgrade.
end=$((SECONDS + seconds + 900))
phase=
until [[ $phase == Succeeded || $phase == Failed ]]; do
  ((SECONDS < end)) || {
    echo 'the pod aaso-steady did not end' >&2
    break
  }
  sleep 10
  phase=$(k get pod aaso-steady -o jsonpath='{.status.phase}') || phase=
done
k logs aaso-steady
[[ $phase == Succeeded ]]
