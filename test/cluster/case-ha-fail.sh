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

  ha_kill() { # kubectl selection: without grace
    check "$* was not killed" op delete pod "$@" --grace-period=0 --force
    sleep 5 # until the Deployment has noticed
    ha_rollout
  }
  ha_restarted() { # pod
    [[ $(op get pod "$1" -o json | jq '[.status.containerStatuses[].restartCount] | add') -ge 1 ]]
  }
  ha_taken_over() { # the holder before
    local h
    h=$(op get lease any-agents-webhook -o jsonpath='{.spec.holderIdentity}') && [[ $h == *_* && $h != "$1" && $h != aaso-test_* ]]
  }

  case_kill() {
    local from to component lease holder before sessions objects
    ha_up
    ha_control
    from=$(ha_now)
    # One copy of each, the leader where there is one; the webhook one while events of 4 MiB come.
    for component in controller:any-agents-session-operator mcp-gateway:any-agents-mcp-gateway webhook:any-agents-webhook api:; do
      lease=${component#*:} component=${component%:*}
      [[ $component != webhook ]] || k exec "$HA_POD" -- touch /tmp/large
      sleep 10
      if [[ -n $lease ]]; then
        holder=$(ha_holder "$lease") || fail "no holder of $lease"
      else
        holder=$(op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$component" \
          -o jsonpath='{.items[0].metadata.name}')
      fi
      ha_kill "$holder"
      sleep 10
    done
    # The webhook leader loses its lease and lives on: another takes the work over.
    wait_for 60 'holder of every lease' ha_leases_held
    before=$(op get lease any-agents-webhook -o jsonpath='{.spec.holderIdentity}')
    holder=${before%%_*}
    check 'the lease was not taken away' op patch lease any-agents-webhook --type=merge \
      -p "{\"spec\":{\"holderIdentity\":\"aaso-test_x\",\"renewTime\":\"$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)\",\"leaseDurationSeconds\":20}}"
    wait_for 90 "control: restart of $holder, which lost the lease" ha_restarted "$holder"
    wait_for 120 'new holder of the webhook lease' ha_taken_over "$before"
    k exec "$HA_POD" -- rm /tmp/large || fail 'the large events go on'
    ha_kill -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component in (controller,api,mcp-gateway,webhook)"
    sleep 30
    to=$(ha_now)
    wait_for 120 'holder of every lease' ha_leases_held
    ha_finish 0 "$from" "$to"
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
    ha_no_objects() { [[ -z $(k get "$objects" -l "any-agents.io/session in ($sessions)" -o name) ]]; }
    wait_for 180 "clean-up of $objects of the Sessions" ha_no_objects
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
  ha_unread() { ! curl -fsS --max-time 10 "$API/history/$1" >/dev/null 2>&1; } # uid/run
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
    own_agent "$case" aaso-test <<<'idleTimeout: 1h'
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
    check 'something was typed after an eviction while idle' ha_log '[.[] | select(.type == "user.message")] | length == 1'
    send "ha say again-$run" 3
    wait_for 90 'answer in the new pod' has ".type == \"turn.completed\" and .run == 2 and (.text | contains(\"again-$run\"))"
  }
fi
