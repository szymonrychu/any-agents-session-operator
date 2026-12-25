# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The usage case: a pool at its limit starts no new Session until the window resets. In the session
# pod this is the script of the prompts "usage ..."; run.sh sources it for the case and for what it
# needs. The figures are made up, the reset is 60 s after the report.
if [[ -n ${transcript:-} ]]; then
  answer "usage: $line"
  [[ $line != 'usage report '* ]] || status "$(jq -nc --arg s "$sid" \
    '{session_id: $s, rate_limits: {seven_day: {used_percentage: 85, resets_at: (now + 60 | floor)}}}')"
else
  cleanup_usage() {
    local failed=0
    # The limit first: monitoring that a limit relies on stays on.
    if [[ -n $(k get sessionpool aaso-test-usage --ignore-not-found -o name) ]]; then
      k patch sessionpool aaso-test-usage --type=merge -p '{"spec":{"maxUsageThreshold":{"enabled":false}}}' || failed=1
    fi
    end_pools aaso-test-usage || failed=1
    k delete agent/aaso-test-usage agentauth/aaso-test-usage --ignore-not-found --timeout=90s || failed=1
    return "$failed"
  }

  # Reads the locals of setup.
  setup_usage() {
    apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test-usage, labels: {aaso-test: "true"}}
spec:
  monitorUsage: true
  subscription:
    secretKeyRef: {name: aaso-test-key, key: token}
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test-usage, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test-usage
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  idleTimeout: 10m
  terminationGracePeriodSeconds: 30
  volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-test-usage, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test-usage
  maxSessions: 2
  maxUsageThreshold: {enabled: true, weekly: 80}
YAML
    k wait --for=condition=Accepted agent/aaso-test-usage --timeout=60s >&2 || return
    k wait --for=condition=TokenReady sessionpool/aaso-test-usage --timeout=90s >&2 || return
  }

  usage_held() {
    k get sessionpool aaso-test-usage -o json | jq -e 'any(.status.conditions[];
      .type == "WithinUsageLimit" and .status == "False" and (.message | startswith("weekly 85%, limit 80%, resets ")))' >/dev/null
  }
  other_sessions() { # of the pool, without the first one
    k get session -o json | jq -r --arg s "$1" \
      '.items[] | select(.spec.poolRef == "aaso-test-usage" and .metadata.name != $s) | .metadata.name'
  }
  second_session() { other=$(other_sessions "$session") && [[ -n $other ]]; }

  case_usage() {
    local waiting others other
    case_pool=aaso-test-usage token_secret=aaso-test-usage-token
    start "usage report $run"
    turn 1
    check 'the prompt was not answered' says 1 "usage: usage report $run"
    wait_for 40 'pool held at 85%' usage_held

    waiting=$(message 3 pool "$case_pool" "usage later $run")
    check "the second message was not queued: $waiting" jq -e '.state == "queued" and (.session // "") == ""' <<<"$waiting"
    check 'the message to the living Session was refused' send "more $run"
    turn 2 60
    check 'the living Session did not answer' says 2 'done'
    others=$(other_sessions "$session") || fail 'the Sessions cannot be read'
    check "the held pool made a Session: $others" test -z "$others"
    check 'switching monitorUsage off was not refused with the pool' refused 'SessionPool "aaso-test-usage"' \
      k patch agentauth aaso-test-usage --type=merge -p '{"spec":{"monitorUsage":false}}' --dry-run=server

    # Only read from here on: the waiting message starts by itself.
    wait_for 180 'Session for the waiting message after the reset' second_session
    session=$other
    turn 1
    check 'the waiting message was not answered' says 1 "usage: usage later $run"
  }
fi
