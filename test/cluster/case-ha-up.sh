# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016,SC2031 # variables shared with claude.sh and run.sh; jq programs
# What the failure cases (case-ha-fail.sh) stand on: the release under the traffic of case-ha.sh,
# a turn that is held, and the judgement of both. Sourced by run.sh.
if [[ -z ${transcript:-} ]]; then
  HA_POD=aaso-test-ha-traffic

  ha_forward() { # a port-forward of its own: the one of run.sh ends with its API pod
    local port='' end=$((SECONDS + 60))
    [[ -z ${forward:-} ]] || kill "$forward" 2>/dev/null || true
    while :; do
      kubectl -n "$OPERATOR_NAMESPACE" port-forward "svc/$api_service" :8080 >"$tmp/$case.forward" 2>&1 &
      forward=$!
      sleep 2
      port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/$case.forward")
      API=http://127.0.0.1:$port/v1
      [[ -z $port ]] || ! curl -fsS --max-time 5 "$API/history?limit=1" >/dev/null 2>&1 || return 0
      kill "$forward" 2>/dev/null || true
      ((SECONDS < end)) || fail 'no port-forward to the API'
    done
  }

  ha_down() { # also on a failure or an interrupt: the network policies must go
    [[ -z ${forward:-} ]] || kill "$forward" 2>/dev/null || true
    op delete networkpolicy -l aaso-test=true --ignore-not-found >&2 || true
    [[ -z $KEEP ]] || return 0
    k delete schedule,webhook,sessionpool -l "aaso-test-case=$case" --ignore-not-found --timeout=60s >&2 || true
    k delete pod "$HA_POD" --ignore-not-found --timeout=60s >&2 || true
    local s
    s=$(k get session -o json | jq -r --arg p "aaso-test-$case" \
      '.items[] | select(.spec.poolRef == $p or .spec.poolRef == $p + "-churn") | "session/\(.metadata.name)"') || return 0
    # shellcheck disable=SC2086 # a list of names
    [[ -z $s ]] || k delete $s --ignore-not-found --timeout=120s >&2 || true
  }

  ha_pool() { # name, maxSessions: again, with the label of this case and a volume
    apply <<YAML || fail "$1 was not applied"
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: $1, labels: {aaso-test: "true", aaso-test-case: $case}}
spec:
  agentRef: $1
  maxSessions: $2
  mounts: [{name: work, mountPath: /workspace, template: {${storage}size: 100Mi}}]
YAML
  }

  ha_now() { k exec "$HA_POD" -- date +%s; }
  ha_records_get() { k logs "$HA_POD" | grep '^{"k"' >"$tmp/$case.records"; }
  ha_seen() { ha_records_get && jq -es "$1" "$tmp/$case.records" >/dev/null; } # jq condition
  # The probe pods of the case wrapper-port carry the labels of the release.
  ha_pods() { op get pods -l "app.kubernetes.io/instance=$RELEASE,aaso-test!=true" -o json; }
  ha_leases() { op get lease any-agents-session-operator any-agents-mcp-gateway any-agents-webhook -o json; }
  ha_holder() { # lease: the pod that holds it
    local h
    h=$(op get lease "$1" -o jsonpath='{.spec.holderIdentity}') && [[ -n $h ]] && echo "${h%%_*}"
  }
  ha_entries() { # kind, name: the whole trigger log of it
    local after='' page
    while :; do
      page=$(api_call "/triggers?namespace=$NAMESPACE&kind=$1&name=$2&limit=200${after:+&after=$after}") || return 1
      jq -c '.triggers[]' <<<"$page" || return 1
      after=$(jq -r '.next // "" | @uri' <<<"$page")
      [[ -n $after ]] || return 0
    done
  }
  ha_events_of() { session=$1 events; } # of a living Session
  ha_entry_session() { # kind, name: the Session its events go to
    ha_entries "$1" "$2" | jq -rs 'first(.[].session | select(. != ""))'
  }

  # The pools, a main Session, a Webhook and a Schedule of every minute, both with one Session, and
  # the pod that sends. Sets main, hooks (their name) and churn.
  ha_up() {
    local webhook_url=$WEBHOOK service static
    check 'the release has no webhook' test -n "$webhook_url"
    trap ha_down EXIT
    # The trigger log keeps entries by name over runs: each run has names of its own.
    hooks=aaso-test-$case-$run churn=aaso-test-$case-churn
    data_server
    own_agent "$case-churn" aaso-test <<<'idleTimeout: 10s'
    ha_pool "$churn" 3
    own_agent "$case" aaso-test <<<$'idleTimeout: 1h\nmcpServerRefs: [{name: aaso-test-mcp}]'
    ha_pool "$pool" 5
    ha_forward
    start 'ha main'
    main=$session
    turn 1
    openssl rand -hex 32 | tr -d '\n' | k create secret generic aaso-test-ha-hook --from-file=token=/dev/stdin \
      --dry-run=client -o json | jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'the webhook token was not applied'
    apply <<YAML || fail 'the Webhook and the Schedule were not applied'
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata: {name: $hooks, labels: {aaso-test: "true", aaso-test-case: $case}}
spec:
  poolRef: $pool
  path: $hooks
  auth: {token: {secretKeyRef: {name: aaso-test-ha-hook, key: token}}}
  reuse: true
  startPrompt: "ha say h-{{ .body.n }}."
---
apiVersion: any-agents.io/v1alpha1
kind: Schedule
metadata: {name: $hooks, labels: {aaso-test: "true", aaso-test-case: $case}}
spec:
  poolRef: $pool
  schedule: "* * * * *"
  reuse: true
  startPrompt: ha say scheduled
YAML
    k wait --for=condition=Accepted "webhook/$hooks" "schedule/$hooks" --timeout=120s >&2 || fail 'not accepted'
    # A release that shuts others out admits the traffic pod beside its own rules.
    if [[ -n $(op get networkpolicy -l "app.kubernetes.io/instance=$RELEASE" -o name) ]]; then
      op apply -f - >&2 <<YAML || fail 'the network policy was not applied'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: aaso-test-ha-traffic, labels: {aaso-test: "true"}}
spec:
  podSelector: {matchLabels: {app.kubernetes.io/instance: $RELEASE}}
  policyTypes: [Ingress]
  ingress:
    - from:
        - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $NAMESPACE}}
          podSelector: {matchLabels: {aaso-test-app: ha-traffic}}
YAML
    fi
    apply <<YAML || fail 'the traffic pod was not applied'
apiVersion: v1
kind: Pod
metadata: {name: $HA_POD, labels: {aaso-test: "true", aaso-test-app: ha-traffic}}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: traffic
      image: $WRAPPER_IMAGE
      command: [bash, /aaso-test/case-ha.sh, traffic]
      env:
        - {name: NAMESPACE, value: "$NAMESPACE"}
        - {name: TAG, value: "$run-$case"}
        - {name: API, value: "http://$api_service.$OPERATOR_NAMESPACE.svc.cluster.local:8080/v1"}
        - {name: SESSION, value: "$main"}
        - {name: CHURN_POOL, value: "$churn"}
        - {name: HOOK_URL, value: "$webhook_url/hooks/$hooks"}
        - {name: MCP_URL, value: "http://$service.$OPERATOR_NAMESPACE.svc.cluster.local:8090/mcp"}
        - {name: TOKEN, valueFrom: {secretKeyRef: {name: $pool-token, key: token}}}
        - {name: CHURN_TOKEN, valueFrom: {secretKeyRef: {name: $churn-token, key: token}}}
        - {name: HOOK_TOKEN, valueFrom: {secretKeyRef: {name: aaso-test-ha-hook, key: token}}}
        - {name: MCP_TOKEN, valueFrom: {secretKeyRef: {name: aaso-test-mcp-token, key: token}}}
      resources: {requests: {cpu: 100m, memory: 128Mi}, limits: {memory: 1Gi}}
      volumeMounts: [{name: scripts, mountPath: /aaso-test}]
  volumes: [{name: scripts, configMap: {name: aaso-test-scripts}}]
YAML
    k wait --for=condition=Ready "pod/$HA_POD" --timeout=120s >&2 || fail 'the traffic pod is not ready'
  }

  ha_gateway_log() { k exec "$(session=$main session_pod)" -c agent -- cat /tmp/aaso-gw.log; }
  ha_churned() { # a pool message of this run has its history
    local id uid
    ha_records_get || return 1
    id=$(jq -rs 'first(.[] | select(.k == "msg" and .t == "p" and .code == "202")).id' "$tmp/$case.records") &&
      uid=$(pool=$churn api_call "/triggers/$id" | jq -er '.sessionUid | select(. != "")') &&
      history_runs "pool=$churn" | jq -es --arg u "$uid" 'any(.[]; .uid == $u)' >/dev/null
  }
  ha_working() {
    ha_seen '([.[] | select(.k == "msg" and .code == "202")] | length >= 5) and
      ([.[] | select(.k == "hook" and .code == "202")] | length >= 5) and ([.[] | select(.k == "mcp" and .ok)] | length >= 5)' &&
      [[ $(ha_gateway_log | grep -c '^ok$') -ge 5 ]] && [[ -n $(ha_entry_session schedule "$hooks") ]] && ha_churned
  }
  # Everything works before it is disturbed, or nothing is proven afterwards.
  ha_control() { wait_for 240 'control: traffic of every kind (does the network policy admit it?)' ha_working; }

  ha_churn_over() {
    [[ $(k get session -o json | jq --arg p "$churn" '[.items[] | select(.spec.poolRef == $p)] | length') == 0 ]] &&
      pool=$churn api_call "/pools/$NAMESPACE/$churn/queue" | jq -e '.waiting | length == 0' >/dev/null
  }
  ha_wanted() { # s|h: the numbers of what was accepted
    jq -r --arg k "$1" 'select(.code == "202" and (.t // "h") == $k and (.k == "msg" or .k == "hook")) | .n' \
      "$tmp/$case.records" >"$tmp/$case.want-$1"
  }
  ha_all_there() { # s|h, Session: nothing is missing yet
    ha_events_of "$2" >"$tmp/$case.events-$1" &&
      ! ha_once "$1" user.message "$tmp/$case.want-$1" "$tmp/$case.events-$1" | grep -q '^lost'
  }

  # Stops the traffic and judges all of it. strict 1: not one request may have failed.
  ha_finish() { # strict, from, to, strict for the Schedule
    local strict=$1 strict_schedule=${4:-$1} bad=$tmp/$case.bad end hooked scheduled id uid
    ha_forward
    sleep 30
    check 'the traffic was not told to stop' k exec "$HA_POD" -- touch /tmp/stop
    end=$(ha_now)
    wait_for 700 'end of the traffic' ha_seen 'any(.[]; .k == "done")'
    hooked=$(ha_entry_session webhook "$hooks")
    scheduled=$(ha_entry_session schedule "$hooks")
    check 'no Session of the Webhook' test -n "$hooked"
    check 'no Session of the Schedule' test -n "$scheduled"
    k delete schedule "$hooks" --timeout=60s >&2 || fail 'the Schedule was not deleted'
    wait_for 400 'end of the pool Sessions' ha_churn_over
    # What is late gets time; what never comes is named below.
    ha_records_get || fail 'no records of the traffic'
    ha_wanted s
    ha_wanted h
    local late=$((SECONDS + 180))
    until ha_all_there s "$main" && ha_all_there h "$hooked"; do
      ((SECONDS < late)) || break
      sleep 5
    done
    sleep 10 # for one that comes twice
    ha_events_of "$main" >"$tmp/$case.events-s"
    ha_events_of "$hooked" >"$tmp/$case.events-h"
    ha_events_of "$scheduled" >"$tmp/$case.events-c"
    ha_entries webhook "$hooks" >"$tmp/$case.hooks"
    ha_entries schedule "$hooks" >"$tmp/$case.schedule"
    ha_gateway_log >"$tmp/$case.gateway"
    # The pool messages: each has a Session of its own, which answered it once.
    jq -r 'select(.k == "msg" and .t == "p" and .code == "202") | .n' "$tmp/$case.records" >"$tmp/$case.want-p"
    : >"$tmp/$case.uids"
    for id in $(jq -r 'select(.k == "msg" and .t == "p" and .code == "202") | .id' "$tmp/$case.records"); do
      pool=$churn api_call "/triggers/$id" | jq -c '.sessionUid | select(. != "")' >>"$tmp/$case.uids"
    done
    history_runs "pool=$churn" >"$tmp/$case.runs"
    : >"$tmp/$case.events-p"
    for uid in $(jq -r . "$tmp/$case.uids" | sort -u); do
      past_events "pool=$churn" "$uid" >>"$tmp/$case.events-p" || fail "no history of $uid"
    done
    {
      ha_records "$strict" "$2" "$3" "$tmp/$case.records"
      ha_once s user.message "$tmp/$case.want-s" "$tmp/$case.events-s"
      ha_once s turn.completed "$tmp/$case.want-s" "$tmp/$case.events-s" | grep -v '^lost' || true
      ha_once h user.message "$tmp/$case.want-h" "$tmp/$case.events-h"
      ha_hooks "$tmp/$case.records" "$tmp/$case.hooks"
      ha_schedule "$strict_schedule" "$end" "$tmp/$case.schedule" "$tmp/$case.events-c"
      ha_gateway "$strict" "$tmp/$case.gateway"
      ha_once p user.message "$tmp/$case.want-p" "$tmp/$case.events-p"
      ha_once p turn.completed "$tmp/$case.want-p" "$tmp/$case.events-p"
      ha_rows "$tmp/$case.uids" "$tmp/$case.runs"
      jq -rn --slurpfile u "$tmp/$case.uids" --slurpfile w "$tmp/$case.want-p" \
        'select(($u | unique | length) != ($w | length)) | "\($w | length) pool messages, \($u | unique | length) Sessions"'
    } >"$bad"
    cat "$bad" >&2
    check "$(wc -l <"$bad" | tr -d ' ') wrong, the first: $(head -3 "$bad" | tr '\n' ';')" test ! -s "$bad"
  }

  ha_none() { # what, file
    check "$1: $(head -3 "$2" | tr '\n' ';')" test ! -s "$2"
  }
  ha_rollout() {
    local d
    for d in $(op get deploy -l "app.kubernetes.io/instance=$RELEASE" -o name); do
      op rollout status "$d" --timeout=600s --request-timeout=0 >&2 || fail "$d is not rolled out"
    done
  }
  ha_leases_held() {
    ha_pods >"$tmp/$case.pods" && ha_leases >"$tmp/$case.leases" && [[ -z $(ha_held "$tmp/$case.pods" "$tmp/$case.leases") ]]
  }

  # A Session whose one turn lasts until /tmp/go. Sets gate, gate_uid, gate_pod.
  ha_gate() {
    start "ha gate $run" 9
    gate=$session
    wait_for 90 'turn of the gate' has '.type == "turn.started"'
    gate_uid=$(k get session "$gate" -o jsonpath='{.metadata.uid}')
    gate_pod=$(k get pod "$(session_pod)" -o jsonpath='{.metadata.uid}')
  }
  ha_open() { k exec "$(session=$gate session_pod)" -c agent -- touch /tmp/go; }
  # The turn ended once, in the pod and the run it began in, and is so in the history.
  ha_gate_once() {
    session=$gate
    wait_for 180 'answer of the held turn' has ".type == \"turn.completed\" and .text == \"gated $run\""
    sleep 10
    events >"$tmp/$case.events-g"
    check 'the held turn was not answered once from one prompt' jq -es --arg t "gated $run" --arg p "ha gate $run" '
      ([.[] | select(.type == "turn.completed")] | length == 1 and .[0].text == $t) and
      ([.[] | select(.type == "user.message" and (.text | contains($p)))] | length == 1)' "$tmp/$case.events-g"
    check 'the held turn is in another run' session_is '.run == 1'
    check 'the pod of the held turn was replaced' test "$(k get pod "$(session_pod)" -o jsonpath='{.metadata.uid}')" = "$gate_pod"
    check 'the Session was not stopped' api_call "/sessions/$NAMESPACE/$gate/stop" -X POST -o /dev/null
    wait_for 120 'end of the gate Session' gone "$gate"
    history_runs "pool=$pool" >"$tmp/$case.runs-g"
    run_events "$gate_uid" 1 >"$tmp/$case.history-g"
    check 'the history has not one run of it' jq -es --arg u "$gate_uid" '[.[] | select(.uid == $u)] | length == 1' "$tmp/$case.runs-g"
    check 'the history has not the answer once' jq -es --arg t "gated $run" \
      '[.[] | select(.type == "turn.completed" and .text == $t)] | length == 1' "$tmp/$case.history-g"
  }
fi
