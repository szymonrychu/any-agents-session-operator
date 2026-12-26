# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016,SC2030,SC2031,SC2329 # shared variables; jq programs; wait_for
# rolling, rolling-upgrade, kill, outage, evict: they disturb the whole release, so run.sh runs them
# alone, on a throwaway cluster only. Sourced by run.sh, after case-ha.sh and case-ha-up.sh.
# rolling-upgrade: UPGRADE is the command that upgrades the operator, for example
# "test/cluster/up.sh operator" after an install with OPERATOR_VERSION. Without it helm upgrades
# the release to the chart of this working tree with one more label, which replaces every pod.
# outage: up.sh's Deployments postgres and s3 in OPERATOR_NAMESPACE, and a CNI with NetworkPolicy.
if [[ -z ${transcript:-} ]]; then
  case_rolling() {
    local from to
    ha_up
    ha_control
    from=$(ha_now)
    ha_pods >"$tmp/$case.before"
    check 'the restart was not asked for' op rollout restart deploy -l "app.kubernetes.io/instance=$RELEASE"
    ha_rollout
    sleep 20
    to=$(ha_now)
    ha_pods >"$tmp/$case.after"
    ha_replaced "$tmp/$case.before" "$tmp/$case.after" >"$tmp/$case.pods-bad"
    ha_none 'not a clean restart' "$tmp/$case.pods-bad"
    wait_for 60 'holder of every lease' ha_leases_held
    ha_finish 1 "$from" "$to"
  }

  ha_upgrade() {
    if [[ -n ${UPGRADE:-} ]]; then
      bash -c "$UPGRADE" >&2
    else
      helm upgrade "$RELEASE" "$here/../../charts/any-agents-session-operator" -n "$OPERATOR_NAMESPACE" \
        --reset-then-reuse-values --set-string "commonLabels.aaso-test-upgrade=$run" --timeout 10m >&2
    fi
  }

  case_rolling_upgrade() {
    local from to
    ha_up
    ha_control
    ha_gate
    from=$(ha_now)
    ha_pods >"$tmp/$case.before"
    check 'the upgrade failed' ha_upgrade
    ha_rollout
    sleep 20
    to=$(ha_now)
    ha_pods >"$tmp/$case.after"
    ha_replaced "$tmp/$case.before" "$tmp/$case.after" >"$tmp/$case.pods-bad"
    ha_none 'not a clean upgrade' "$tmp/$case.pods-bad"
    wait_for 60 'holder of every lease' ha_leases_held
    ha_forward
    session=$gate
    check 'the held turn ended with the upgrade' session_is '.run == 1'
    check 'the held turn was not let go' ha_open
    ha_gate_once
    ha_finish 1 "$from" "$to"
  }

  ha_kill() { # kubectl selection, deleted without grace: TERM, and KILL 2 s later
    check "$* was not killed" op delete pod "$@" --grace-period=0 --force
    sleep 5 # until the Deployment has noticed
    ha_rollout
  }
  ha_restarts() { op get pod "$1" -o json | jq '[.status.containerStatuses[].restartCount] | add'; } # pod
  ha_restarted() { [[ $(ha_restarts "$1") -gt $2 ]]; } # pod, restarts before
  ha_ended() { op get pod "$1" -o json | jq -er ".status.containerStatuses[0].lastState.terminated | $2"; } # pod, jq
  # SIGKILL and no TERM before it, as out of memory: only the node can, here the one of kind.
  ha_sigkill() { # pod
    local node id before
    node=$(op get pod "$1" -o jsonpath='{.spec.nodeName}')
    id=$(op get pod "$1" -o jsonpath='{.status.containerStatuses[0].containerID}')
    before=$(ha_restarts "$1")
    check "no container of $1" test -n "$node" -a -n "$id"
    apply <<YAML || fail 'the pod that kills was not applied'
apiVersion: v1
kind: Pod
metadata: {name: aaso-test-ha-sigkill, labels: {aaso-test: "true"}}
spec:
  nodeName: $node
  restartPolicy: Never
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 1
  tolerations: [{operator: Exists}]
  containers:
    - name: kill
      image: $WRAPPER_IMAGE
      command: [chroot, /host, crictl, stop, --timeout, "0", "${id#*://}"]
      securityContext: {privileged: true, runAsUser: 0, runAsNonRoot: false}
      volumeMounts: [{name: host, mountPath: /host}]
  volumes: [{name: host, hostPath: {path: /}}]
YAML
    wait_for 120 "restart of $1" ha_restarted "$1" "$before"
    check "$1 did not end by SIGKILL" test "$(ha_ended "$1" .exitCode)" = 137
    k delete pod aaso-test-ha-sigkill --ignore-not-found --timeout=60s >&2 || fail 'the pod that kills stays'
    ha_rollout
  }
  # Between the kills the release must take events again: two copies of each are left.
  ha_accepting() { wait_for 60 'events accepted again' ha_hook_since "$(ha_now)" '== "202"'; }
  ha_taken_over() { # the holder before
    local h
    h=$(op get lease any-agents-webhook -o jsonpath='{.spec.holderIdentity}') && [[ $h == *_* && $h != "$1" && $h != aaso-test_* ]]
  }
  ha_fresh() { # sets before: the holder of the webhook lease, renewed in the last 5 s
    before=$(op get lease any-agents-webhook -o json | jq -er \
      '.spec | select(now - (.renewTime | sub("[.][0-9]+"; "") | fromdateiso8601) < 5) | .holderIdentity')
  }
  ha_lost() { # pod that had to restart
    op get lease any-agents-webhook -o yaml
    op get pods -l "app.kubernetes.io/instance=$RELEASE" -o wide
    op logs "$1" --tail=100
  }
  ha_direct() { # url, or nothing to stop
    k exec "$HA_POD" -- sh -c "echo $1 >/tmp/direct" || fail 'the sender to one copy was not told'
  }
  ha_no_objects() { # kinds, Sessions
    local o
    o=$(k get "$1" -l "any-agents.io/session in ($2)" -o name) && [[ -z $o ]]
  }

  case_kill() {
    local from to component lease holder before restarts ip ended sessions objects
    ha_up
    ha_control
    from=$(ha_now)
    # One copy of each, the leader where there is one; the webhook one while events of 4 MiB come.
    for component in controller:any-agents-session-operator mcp-gateway:any-agents-mcp-gateway webhook:any-agents-webhook api:; do
      lease=${component#*:} component=${component%:*}
      [[ $component != webhook ]] || k exec "$HA_POD" -- touch /tmp/large
      sleep 5
      if [[ -n $lease ]]; then
        holder=$(ha_holder "$lease") || fail "no holder of $lease"
      else
        holder=$(op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$component,aaso-test!=true" \
          -o jsonpath='{.items[0].metadata.name}')
      fi
      ha_sigkill "$holder"
      ha_accepting
    done
    # The webhook leader loses its lease while events arrive at it: another takes the work over.
    wait_for 60 'holder of every lease' ha_leases_held
    # The lease of a killed leader keeps its name until it runs out: wait for a live holder.
    wait_for 60 'live holder of the webhook lease' ha_fresh
    holder=${before%%_*}
    ip=$(op get pod "$holder" -o jsonpath='{.status.podIP}')
    restarts=$(ha_restarts "$holder")
    ha_direct "http://$ip:${WEBHOOK##*:}/hooks/$hooks"
    sleep 16 # one takes 14 s: from now on some are always on their way
    check "the lease was not taken away from $before" op patch lease any-agents-webhook --type=json \
      -p "[{\"op\":\"test\",\"path\":\"/spec/holderIdentity\",\"value\":\"$before\"},
        {\"op\":\"replace\",\"path\":\"/spec/holderIdentity\",\"value\":\"aaso-test_x\"},
        {\"op\":\"replace\",\"path\":\"/spec/renewTime\",\"value\":\"$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)\"},
        {\"op\":\"replace\",\"path\":\"/spec/leaseDurationSeconds\",\"value\":20}]"
    (wait_for 90 "control: restart of $holder, which lost the lease" ha_restarted "$holder" "$restarts") || {
      ha_lost "$holder" >&2
      exit 1
    }
    ha_direct ''
    ended=$(ha_ended "$holder" '.finishedAt | fromdateiso8601') || fail "no end of $holder"
    ha_under() { ha_records_get && ha_under_way "$ended" "$tmp/$case.records"; }
    wait_for 60 "control: an event under way on $holder when it lost the lease" ha_under
    wait_for 120 'new holder of the webhook lease' ha_taken_over "$before"
    k exec "$HA_POD" -- rm /tmp/large || fail 'the large events go on'
    ha_rollout
    ha_accepting
    ha_kill -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component in (controller,api,mcp-gateway,webhook)"
    ha_accepting
    to=$(ha_now)
    wait_for 120 'holder of every lease' ha_leases_held
    # A run of the Schedule is missed only when it is over 60 s late: no kill takes that long.
    ha_finish 0 "$from" "$to" 1
    # Nothing is left of the Sessions, and the history has a row for every run.
    : >"$tmp/$case.living"
    sessions=$(jq -rn --arg a "$main" --arg b "$(ha_entry_session webhook "$hooks")" \
      --arg c "$(ha_entry_session schedule "$hooks")" '[$a, $b, $c] | unique | join(",")')
    for session in ${sessions//,/ }; do
      k get session "$session" -o jsonpath='"{.metadata.uid}"{"\n"}' >>"$tmp/$case.living"
    done
    objects="job,pod,configmap,pvc,ciliumnetworkpolicy"
    check 'control: no object with the label of a living Session' test -n "$(k get "$objects" -l "any-agents.io/session in ($sessions)" -o name)"
    for session in ${sessions//,/ }; do
      api_call "/sessions/$NAMESPACE/$session/stop" -X POST -o /dev/null || fail "$session was not stopped"
    done
    for session in ${sessions//,/ }; do wait_for 180 "end of $session" gone "$session"; done
    sessions=$({ tr , '\n' <<<"$sessions"; jq -r .session "$tmp/$case.runs"; } | sort -u | paste -sd, -)
    wait_for 180 "clean-up of $objects of the Sessions" ha_no_objects "$objects" "$sessions"
    history_runs "pool=$pool" >"$tmp/$case.rows"
    ha_rows "$tmp/$case.living" "$tmp/$case.rows" >"$tmp/$case.rows-bad"
    ha_none 'the history of the long Sessions' "$tmp/$case.rows-bad"
  }

  ha_away() { # app
    op apply -f - >&2 <<YAML || fail "$1 was not cut off"
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: aaso-test-ha-away-$1, labels: {aaso-test: "true"}}
spec: {podSelector: {matchLabels: {app: $1}}, policyTypes: [Ingress]}
YAML
  }
  ha_back() { op delete networkpolicy "aaso-test-ha-away-$1" >&2 || fail "$1 stays cut off"; }
  ha_unread() { # uid/run: not readable, although the API itself answers
    curl -fsS --max-time 10 "$API/history?limit=1" >/dev/null 2>&1 && ! curl -fsS --max-time 10 "$API/history/$1" >/dev/null 2>&1
  }
  ha_hook_since() { # time, jq condition on the code
    ha_seen "any(.[]; .k == \"hook\" and .at > $1 and (.code $2))"
  }

  case_outage() {
    local from to past cut back
    ha_up
    ha_control
    ha_gate
    past=$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$churn&limit=1" | jq -r '.runs[0] | "\(.uid)/\(.run)"')
    check "control: the run $past is not readable" curl -fsS --max-time 15 -o /dev/null "$API/history/$past"
    # More than the pool takes at once: some are accepted and still wait when the stores go.
    k exec "$HA_POD" -- touch /tmp/burst || fail 'no burst'
    wait_for 60 'the burst accepted' ha_seen '[.[] | select(.k == "msg" and .t == "p" and .n > 100000 and .code == "202")] | length == 8'
    from=$(ha_now)
    ha_away s3
    wait_for 60 'control: S3 is away' ha_unread "$past"
    check 'the held turn was not let go' ha_open
    sleep 30
    cut=$(ha_now)
    ha_away postgres
    wait_for 90 'control: PostgreSQL is away' ha_hook_since "$cut" '!= "202"'
    sleep 45
    ha_back postgres
    ha_back s3
    back=$(ha_now)
    wait_for 180 'events accepted again' ha_hook_since "$back" '== "202"'
    to=$(ha_now)
    ha_forward
    ha_gate_once
    ha_finish 0 "$from" "$to"
  }

  ha_evict() { # pod: as a drain does
    printf '{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"%s","namespace":"%s"}}' "$1" "$NAMESPACE" |
      k create --raw "/api/v1/namespaces/$NAMESPACE/pods/$1/eviction" -f - >&2
  }
  ha_evicted() { # the Session: gets a second run in a new pod
    local pod old
    pod=$(session_pod)
    old=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
    check "control: no pod of $session" test -n "$old"
    check "$pod was not evicted" ha_evict "$pod"
    wait_for 180 'second run' session_is '.run == 2 and .phase == "Running"'
    check 'the run is in the same pod' test "$(k get pod "$(session_pod)" -o jsonpath='{.metadata.uid}')" != "$old"
  }
  ha_restarts_are() { # number
    local r
    r=$(k get session "$session" -o jsonpath='{.status.restarts}') && [[ ${r:-0} == "$1" ]]
  }
  ha_log() { events | jq -es "$1" >/dev/null; } # jq condition on all events

  case_evict() {
    local note='The previous run was interrupted'
    trap ha_down EXIT
    own_agent "$case" aaso-test <<<$'idleTimeout: 1h\nterminationGracePeriodSeconds: 30'
    ha_pool "$pool" 2
    ha_forward
    # During a turn: continued, told so once, and the prompt is not typed again.
    start "ha hold $run"
    wait_for 90 'held turn' has '.type == "turn.started"'
    sleep 10 # the prompt is saved
    ha_evicted
    wait_for 150 'completed turn after the note' turns 1
    check 'no run.continued of the eviction' has \
      '.type == "run.continued" and .run == 2 and .restarts == 1 and .reason == "the pod was stopped during a turn"'
    check 'not one restart is counted' ha_restarts_are 1
    check 'the note or the prompt is not there once' ha_log \
      "([.[] | select(.type == \"user.message\" and (.text | contains(\"$note\")))] | length == 1) and
       ([.[] | select(.type == \"user.message\" and (.text | contains(\"ha hold $run\")))] | length == 1)"
    send "ha say after-$run" 4
    wait_for 90 'turn for a message after the eviction' turns 2

    # While idle: a new pod, nothing typed, no restart counted.
    start "ha say idle-$run" 2
    turn 1
    sleep 10
    ha_evicted
    sleep 30
    check 'a restart is counted for an idle pod' ha_restarts_are 0
    check 'something was typed after an eviction while idle' ha_log '[.[] | select(.type == "user.message" and .source != "stop")] | length == 1'
    send "ha say again-$run" 3
    wait_for 90 'answer in the new pod' has ".type == \"turn.completed\" and .run == 2 and (.text | contains(\"again-$run\"))"
  }
fi
