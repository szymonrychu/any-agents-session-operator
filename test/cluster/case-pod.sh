# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The session pod: security, wrapper-port, containers, logs, closing. In the pod this is the script
# of the prompt "pod <what> ..."; run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ what a b c <<<"$line"
  code() { curl -s -o /dev/null --connect-timeout 6 -m 10 -w '%{http_code}' "$@"; }
  through() { code -x http://127.0.0.1:3128 --noproxy '' "$1"; }
  past() { code --noproxy '*' "$1"; } # past the proxy
  alive() {
    local f cmd found=none
    for f in /proc/[0-9]*/cmdline; do
      cmd=$(tr '\0' ' ' 2>/dev/null <"$f")
      case $cmd in 'sleep 60'[12]*) found=$cmd ;; esac
    done
    echo "alive: $found"
  }
  case $what in
  security) report "listed=$(through "$c/v1/history") unlisted=$(through "$a") direct=$(past "$a") by-ip=$(past "$b")" ;;
  logs) report "$(tr '[:lower:]' '[:upper:]' <<<"$a")" ;;
  closing)
    sleep 601 >/dev/null 2>&1 &
    sub=${transcript%.jsonl}/subagents
    mkdir -p "$sub"
    jq -nc '{type:"assistant",message:{id:"msg_sub",role:"assistant",model:"stand-in",content:[{type:"text",text:"subagent at work"}]}}' \
      >"$sub/agent-aaso.jsonl"
    echo '{"agentType":"general-purpose","description":"stand-in","toolUseId":"toolu_aaso","spawnDepth":1}' >"$sub/agent-aaso.meta.json"
    sleep 602 >/dev/null 2>&1 &
    say "report $(alive)"
    queued # the stop message
    answer "handover $a: ${text%%$'\n'*}"
    ;;
  *) report held ;;
  esac
else
  case_security() {
    local server=aaso-test-mcp.$NAMESPACE.svc.cluster.local ip got token
    ip=$(k get pod aaso-test-mcp -o jsonpath='{.status.podIP}')
    check 'control: the test server does not answer' k exec aaso-test-mcp -- curl -s -o /dev/null -m 10 "http://$server:8080/"
    start "pod security http://$server:8080/ http://$ip:8080/ http://$api_service.$OPERATOR_NAMESPACE.svc.cluster.local:8080"
    got=$(reported)
    check "egress of the session pod: $got" test "$got" = 'listed=200 unlisted=403 direct=000 by-ip=000'
    token=$(token_of)
    agent_holds_none made-up-no-model-is-asked "$token"
    send release
    turn 1 60
    events >"$tmp/$case.log"
    api_call "/sessions/$NAMESPACE/$session/transcript" >>"$tmp/$case.log"
    check 'control: the events and transcript were not read' grep -q 'report listed' "$tmp/$case.log"
    check 'the model key is in events or transcript' lacks made-up-no-model-is-asked "$tmp/$case.log"
    check 'the pool token is in events or transcript' lacks "$token" "$tmp/$case.log"
  }

  probe() { # component address: open or closed; nothing when the probe did not run
    op exec "aaso-test-probe-$1" -- bash -c 'timeout 6 bash -c "exec 3<>/dev/tcp/$1/8080" 2>/dev/null
      case $? in 0) echo open ;; 1 | 124) echo closed ;; esac' probe "$2"
  }
  case_wrapper_port() {
    local ip labels component extra probe_ip service
    start 'pod hold'
    reported >/dev/null
    ip=$(k get pod "$(session_pod)" -o jsonpath='{.status.podIP}')
    # Pods that the network policies see as the gateway and the controller of the release.
    labels=$(op get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" -o json |
      jq -c '.items[0].spec.selector.matchLabels + {"aaso-test": "true"}')
    for component in mcp-gateway controller; do
      # Never Ready: the gateway Service selects these labels and must not send it anything.
      extra=
      [[ $component != mcp-gateway ]] || extra='readinessGates: [{conditionType: any-agents.io/aaso-test-never}]'
      op apply -f - >&2 <<YAML || fail "probe $component was not applied"
apiVersion: v1
kind: Pod
metadata:
  name: aaso-test-probe-$component
  labels: $(jq -c --arg c "$component" '."app.kubernetes.io/component" = $c' <<<"$labels")
spec:
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  $extra
  containers:
    - name: probe
      image: $WRAPPER_IMAGE
      command: [sleep, "600"]
      resources: {requests: {cpu: 10m, memory: 16Mi}, limits: {memory: 64Mi}}
YAML
      check "probe $component did not start" op wait --for=condition=ContainersReady "pod/aaso-test-probe-$component" --timeout=120s
    done
    probe_ip=$(op get pod aaso-test-probe-mcp-gateway -o jsonpath='{.status.podIP}')
    service=$(op get svc -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=mcp-gateway" -o jsonpath='{.items[0].metadata.name}')
    check 'the gateway Service sends the probe something' test "$(op get endpointslices -l "kubernetes.io/service-name=$service" -o json |
      jq --arg ip "$probe_ip" '[.items[].endpoints[]? | select((.addresses | index($ip)) and .conditions.ready != false)] | length')" = 0
    check 'control: the controller does not reach the wrapper port' test "$(probe controller "$ip")" = open
    check 'a gateway pod is not kept off the wrapper port' test "$(probe mcp-gateway "$ip")" = closed
    check 'control after the try' test "$(probe controller "$ip")" = open
    op delete pod aaso-test-probe-mcp-gateway aaso-test-probe-controller --wait=false >&2
  }

  case_containers() {
    local pod want
    own_agent containers aaso-test <<YAML
idleTimeout: 20s
initContainers:
  - {name: aaso-init, image: $WRAPPER_IMAGE, command: ["true"], securityContext: {runAsUser: 65534}}
sidecarContainers:
  - {name: aaso-root, image: $WRAPPER_IMAGE, command: [sh, -c, "trap exit TERM; sleep 3600 & wait"], securityContext: {runAsUser: 0, runAsNonRoot: false}}
YAML
    start 'pod hold'
    reported >/dev/null
    pod=$(session_pod)
    # The operator's pull Secret, once, although the Agent names none.
    want=$(op get deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" -o json |
      jq -c '[.items[0].spec.template.spec.containers[0].args[] | select(startswith("--session-pull-secret=")) | sub("^[^=]*="; "")]')
    check "the pod does not list the pull Secrets $want" test "$(k get pod "$pod" -o json | jq -c '[.spec.imagePullSecrets[]?.name]')" = "$want"
    check 'an image pull failed' test "$(k get events --field-selector "involvedObject.name=$pod" -o json |
      jq '[.items[] | select(.message | test("ImagePull|pull image"; "i") and test("Failed|BackOff"))] | length')" = 0
    check 'the init container has not run, or the sidecar does not run' jq -e \
      '[.status.initContainerStatuses[]?, .status.containerStatuses[]?]
        | any(.name == "aaso-init" and .state.terminated.exitCode == 0) and any(.name == "aaso-root" and .state.running != null)' \
      <<<"$(k get pod "$pod" -o json)"
    send release
    turn 1 60
    wait_for 120 'idle end beside the sidecar' entry idle
  }

  # The pods of a component of the release, without those wrapper-port makes beside it.
  component() { echo "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$1,aaso-test!=true"; }
  case_logs() {
    local word=slate$RANDOM$RANDOM since got c bad
    since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    start "pod logs $word"
    got=$(reported)
    check 'the script did not answer' test "$got" = "$(tr '[:lower:]' '[:upper:]' <<<"$word")"
    k logs "$(session_pod)" --all-containers >"$tmp/$case.log"
    for c in api controller mcp-gateway; do
      check "no pod of the $c, its logs were not read" test -n "$(op get pod -l "$(component "$c")" -o name)"
      op logs -l "$(component "$c")" --all-containers --since-time="$since" --tail=-1 >>"$tmp/$case.log"
    done
    # The controller logs its start. The API logs warnings and errors only, so it may have no line at all.
    check 'no log line of the controller' test -n "$(op logs -l "$(component controller)" --all-containers --tail=1)"
    check 'hardly any log lines' test "$(grep -c . "$tmp/$case.log")" -ge 5
    bad=$(jq -rR 'select(length > 0) | select((try (fromjson | type) catch "text") != "object")' "$tmp/$case.log" | grep -c . || true)
    check "$bad log lines are no JSON" test "$bad" = 0
    check 'the prompt or answer is in the logs' lacks "$word" "$tmp/$case.log"
    check 'the model key is in the logs' lacks made-up-no-model-is-asked "$tmp/$case.log"
    check 'the placeholder is in the logs' lacks aaso-egress-placeholder "$tmp/$case.log"
    check 'the pool token is in the logs' lacks "$(token_of)" "$tmp/$case.log"
  }

  run_listed() {
    found=$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$pool" |
      jq -ce --arg s "$session" 'first(.runs[] | select(.session == $s and .run == 1))')
  }
  in_log() { jq -es "${@:2}" "any(.[]; $1)" <<<"$log" >/dev/null; } # jq condition, jq arguments
  case_closing() {
    local got log said
    own_agent closing aaso-test <<'YAML'
idleTimeout: 20s
terminationGracePeriodSeconds: 30
stopMessage: aaso-test says stop
stopHooks:
  - {name: one, shell: 'echo one'}
  - {name: two, shell: 'echo two'}
  - name: three
    shell: |
      found=none
      for f in /proc/[0-9]*/cmdline; do
        c=$(tr '\0' ' ' 2>/dev/null <"$f")
        case $c in "sleep 60"[12]*) found=$c ;; esac
      done
      echo "alive: $found"
YAML
    start "pod closing $run"
    got=$(reported)
    check "control: the task has no process: $got" test "${got#alive: sleep 60}" != "$got"
    check 'the pod was not deleted' k delete pod "$(session_pod)" --wait=false
    wait_for 120 'run 1 in the history: was the log saved before the pod ended?' run_listed
    log=$(curl -fsS --max-time 15 "$API/history/$(jq -r '"\(.uid)/\(.run)"' <<<"$found")?view=full" | jq -c '.events[]')
    said="handover $run: aaso-test says stop"
    check 'the stop message was not typed' in_log '.type == "user.message" and .source == "stop"'
    check 'the handover answer is no agent.message' in_log '.type == "agent.message" and .agent_id == null and .text == $t' --arg t "$said"
    check 'the turn did not complete with the handover' in_log '.type == "turn.completed" and .text == $t' --arg t "$said"
    check 'a turn was interrupted' test "$(jq -s '[.[] | select(.type == "turn.interrupted")] | length' <<<"$log")" = 0
    check 'the three stop hooks did not run in order' test \
      "$(jq -rs '[.[] | select(.type == "hook.finished" and .phase == "stop") | .hook] | join(" ")' <<<"$log")" = 'one two three'
    check 'a process of the task is alive at the last hook' in_log '.type == "hook.finished" and .hook == "three" and (.text | contains("alive: none"))'
    check 'the log lacks the subagent' in_log '.type == "subagent.started"'
    check 'the log does not end with run.ended and run.complete' test \
      "$(jq -rs '[.[].type][-2:] | join(" ")' <<<"$log")" = 'run.ended run.complete'
    api_call "/sessions/$NAMESPACE/$session/transcript" >"$tmp/$case.log"
    check 'the handover is not in the saved transcript' jq -es --arg t "$said" \
      'any(.[] | select(.type == "assistant") | .message.content[]?; .text == $t)' "$tmp/$case.log"
  }
fi
