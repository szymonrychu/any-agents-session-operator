# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The warm case, by name only: a pool keeps an empty Session ready, and an event takes it. In the
# session pod this is the script of the prompts "warm ..."; run.sh sources it for the case.
if [[ -n ${transcript:-} ]]; then
  answer "warm: $line greeting=$AASO_TEST_GREETING hooked=$(cat /tmp/aaso-hooked)"
else
  cleanup_warm() {
    local failed=0
    end_pools aaso-test-warm || failed=1
    k delete agent/aaso-test-warm agentauth/aaso-test-warm configmap/aaso-test-warm --ignore-not-found --timeout=90s || failed=1
    return "$failed"
  }

  setup_warm() {
    local gv=''
    [[ -z $GVISOR ]] || gv='gVisor: {enabled: true}'
    k create configmap aaso-test-warm --from-file="$here/claude.sh" --from-file="$here/case-warm.sh" \
      --dry-run=client -o json | jq '.metadata.labels = {"aaso-test": "true"}' | apply || return
    apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test-warm, labels: {aaso-test: "true"}}
spec:
  apiKey:
    secretKeyRef: {name: aaso-test-key, key: token}
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test-warm, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test-warm
  $gv
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  terminationGracePeriodSeconds: 30
  envs:
    - {name: AASO_TEST_GREETING, value: one}
  startHooks:
    - {name: mark, shell: "date +%s >/tmp/aaso-hooked"}
  volumes: [{name: aaso-test, configMap: {name: aaso-test-warm, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-test-warm, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test-warm
  maxSessions: 2
  warmSessions: 1
YAML
    k wait --for=condition=Accepted agent/aaso-test-warm --timeout=60s >&2 || return
    k wait --for=condition=TokenReady sessionpool/aaso-test-warm --timeout=90s >&2 || return
  }

  warm_names() { # phase condition
    k get session -o json | jq -r ".items[] | select(.spec.poolRef == \"aaso-test-warm\" and (.status.phase $1 \"Warm\")) | .metadata.name"
  }
  # A warm Session other than the one given, up.
  next_warm() {
    [[ $(k get sessionpool aaso-test-warm -o jsonpath='{.status.warm}') == 1 ]] &&
      warm=$(warm_names '==') && [[ -n $warm && $warm != "${1:-}" ]]
  }
  only_warm() {
    local others
    others=$(warm_names '!=') && [[ -z $others ]] && next_warm
  }
  in_pod() { k exec "$(k get pod -l "any-agents.io/session=$1" --field-selector=status.phase=Running -o name)" -c agent -- "${@:2}"; }
  again() { session=$(message 3 pool "$case_pool" "warm again $run" | jq -r '.session // empty') && [[ -n $session ]]; }
  left() { k get session,job,pod,secret,ciliumnetworkpolicy -l "any-agents.io/session in ($1)" -o name; }
  nothing_left() {
    local warm others objects
    warm=$(warm_names '==') && others=$(warm_names '!=') && objects=$(left "$1") && [[ -z $warm$others$objects ]]
  }

  case_warm() {
    local warm first second third sent got hooked
    case_pool=aaso-test-warm token_secret=aaso-test-warm-token
    setup_warm || fail 'the objects were not made'

    wait_for 150 'warm Session' next_warm
    first=$warm
    check 'the start hook ran in the empty pod' in_pod "$first" test ! -e /tmp/aaso-hooked

    sent=$(in_pod "$first" date +%s) || fail 'the pod of the warm Session has no time'
    got=$(message 1 pool "$case_pool" "warm $run")
    check "the message did not take the warm Session: $got" jq -e --arg s "$first" '.state == "claimed" and .session == $s' <<<"$got"
    session=$first
    turn 1
    check 'the message was not answered by its pod' says 1 "warm: warm $run greeting=one hooked=*"
    hooked=$(answer 1)
    check "the start hook ran before the message: ${hooked##*=} < $sent" test "${hooked##*=}" -ge "$sent"
    wait_for 150 'new warm Session' next_warm "$first"

    check 'the Agent was not changed' k patch agent aaso-test-warm --type=merge \
      -p '{"spec":{"envs":[{"name":"AASO_TEST_GREETING","value":"two"}]}}'
    wait_for 90 'Session for the second message' again
    second=$session
    turn 1
    check 'the message after the change ran on the old Agent' says 1 "warm: warm again $run greeting=two hooked=*"

    for session in "$first" "$second"; do
      check 'the stop was refused' api_call "/sessions/$NAMESPACE/$session/stop" -X POST -o /dev/null
    done
    wait_for 180 'pool with only a warm Session' only_warm
    third=$warm
    check 'pool, Agent or login are locked by a warm Session' \
      k delete sessionpool/aaso-test-warm agent/aaso-test-warm agentauth/aaso-test-warm --dry-run=server
    check 'the pool was not deleted' k delete sessionpool aaso-test-warm --timeout=60s
    check 'Agent and login were not deleted' k delete agent/aaso-test-warm agentauth/aaso-test-warm --timeout=60s
    wait_for 120 'end of everything of the Sessions' nothing_left "$first,$second,$third"
  }
fi
