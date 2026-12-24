# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The lock case: what a living Session uses cannot be deleted. In the session pod this is the
# script of the prompt "lock <run>"; run.sh sources it for the case and for what it needs.
if [[ -n ${transcript:-} ]]; then
  answer "locked: $line"
else
  # A pool with a living Session cannot be deleted: first no new one, then those that live.
  end_pools() { # pools
    local pool sessions failed=0
    for pool in "$@"; do
      [[ -n $(k get sessionpool "$pool" --ignore-not-found -o name) ]] || continue
      k patch sessionpool "$pool" --type=merge -p '{"spec":{"agentRef":"uninstalled"}}' || failed=1
      k wait --for=condition=Accepted=false "sessionpool/$pool" --timeout=60s || failed=1
    done
    for pool in "$@"; do
      sessions=$(k get session -o jsonpath="{range .items[?(@.spec.poolRef==\"$pool\")]}session/{.metadata.name} {end}") || failed=1
      # shellcheck disable=SC2086 # a list of names
      [[ -z $sessions ]] || k delete $sessions --ignore-not-found --timeout=120s || failed=1
      k delete sessionpool "$pool" --ignore-not-found --timeout=60s || failed=1
    done
    return "$failed"
  }

  cleanup_lock() {
    local failed=0
    end_pools aaso-test-lock || failed=1
    k delete agent/aaso-test-lock agentauth/aaso-test-lock agentschat/aaso-test-lock --ignore-not-found --timeout=90s || failed=1
    return "$failed"
  }

  # All but the room, which the case makes. Reads the locals of setup.
  setup_lock() {
    apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentAuth
metadata: {name: aaso-test-lock, labels: {aaso-test: "true"}}
spec:
  apiKey:
    secretKeyRef: {name: aaso-test-key, key: token}
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test-lock, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test-lock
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
metadata: {name: aaso-test-lock, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test-lock
  maxSessions: 1
  chatRefs: [{name: aaso-test-lock}]
YAML
    k wait --for=condition=Accepted agent/aaso-test-lock --timeout=60s >&2 || return
    k wait --for=condition=TokenReady sessionpool/aaso-test-lock --timeout=90s >&2 || return
    k wait --for=condition=Accepted=false sessionpool/aaso-test-lock --timeout=60s >&2 || return
  }

  refused() { # text the refusal holds, command...
    local out
    ! out=$("${@:2}" 2>&1) && [[ $out == *"$1"* ]] && return
    echo "$case: $out" >&2
    return 1
  }
  no_room_session() {
    k create --dry-run=server -f - <<YAML
apiVersion: any-agents.io/v1alpha1
kind: Session
metadata: {generateName: aaso-test-lock-}
spec: {agentRef: aaso-test-lock, chatRefs: [{name: aaso-test-lock-none}]}
YAML
  }
  # The script of the Job in the example, as it stands there.
  hook_script() {
    awk '/^ *- \|$/ { match($0, /^ */); depth = RLENGTH; inside = 1; next }
      inside && NF { match($0, /^ */); if (RLENGTH <= depth) exit }
      inside' "$here/../../examples/pre-delete-hook.yaml"
  }
  run_hook() { # pools
    local script
    script=$(hook_script) && [[ -n $script ]] || return
    NAMESPACE=$NAMESPACE bash -c 'kubectl() { command kubectl -n "$NAMESPACE" "$@"; }'$'\n'"$script" hook "$@" >&2
  }
  lock_history() {
    found=$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=aaso-test-lock" |
      jq -ce --arg s "$session" 'first(.runs[] | select(.session == $s and .reason == "stopped"))')
  }

  case_lock() {
    local object waiting
    case_pool=aaso-test-lock token_secret=aaso-test-lock-token
    check 'a Session without its room was not refused' refused 'AgentsChat "aaso-test-lock-none" is missing' no_room_session

    check 'the message to the pool without its room was refused' message 1 pool "$case_pool" "lock $run" >/dev/null
    sleep 5
    waiting=$(message 1 pool "$case_pool" "lock $run")
    check "the message does not wait for the room: $waiting" jq -e '.state == "queued" and (.session // "") == ""' <<<"$waiting"
    check 'the room was not made' apply <<YAML
apiVersion: any-agents.io/v1alpha1
kind: AgentsChat
metadata: {name: aaso-test-lock, labels: {aaso-test: "true"}}
spec:
  startPrompt: "{{ .text }}"
YAML
    start "lock $run"
    turn 1
    check 'the message that waited was not answered' says 1 "locked: lock $run"

    for object in sessionpool agent agentauth agentschat; do
      check "the deletion of the $object was not refused with the Session" \
        refused "Session \"$session\"" k delete "$object/aaso-test-lock" --dry-run=server
    done
    check 'the script of the hook failed' run_hook aaso-test-lock
    check 'the Session is still there' test -z "$(k get session "$session" --ignore-not-found -o name)"
    wait_for 90 'stopped run in the history' lock_history
    check 'the history lacks the answer' history_holds "locked: lock $run"
    for object in sessionpool agent agentauth agentschat; do
      check "the $object cannot be deleted" k delete "$object/aaso-test-lock" --timeout=60s >&2
    done
  }
fi
