# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# Sessions in gVisor: gv-inside, gv-net, gv-stop, gv-memory, gv-image, gv-long. In the session pod
# this is the script of the prompt "gvisor <what> ..."; run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ what a b <<<"$line"
  # Only gVisor's kernel log says so.
  in_gvisor() { if dmesg 2>/dev/null | grep -q 'Starting gVisor'; then echo gvisor=yes; else echo gvisor=no; fi; }
  code() { curl -s -o /dev/null --connect-timeout 6 -m 10 -w '%{http_code}' "$@"; }
  through() { code -x http://127.0.0.1:3128 --noproxy '' "$1"; }
  past() { code --noproxy '*' "$1"; } # past the proxy
  seen() { local d; for d in /creds /etc/iron-proxy /ca /etc/aaso-ca; do [[ ! -e $d ]] || printf '%s,' "$d"; done; }
  case $what in
  inside) answer "$(in_gvisor) ids=$(id -u):$(id -g) cwd=$PWD home=$HOME proxy=$HTTPS_PROXY kernel=$(uname -r)" ;;
  net)
    api=$AASO_TEST_API/v1/history
    answer "$(in_gvisor) listed=$(through "$api") unlisted=$(through "$a") direct=$(past "$a") by-ip=$(past "$b") past=$(past "$api") dirs=$(seen)"
    ;;
  stop)
    say "report $(in_gvisor)"
    queued # the stop message
    answer "handover: ${text%%$'\n'*}"
    ;;
  *) answer "$(in_gvisor)" ;;
  esac
  while prompt; do
    case $line in
    round*) answer "$line $(in_gvisor)" ;;
    big) # 1 GiB on disk, with a memory limit of half of it
      head -c 1073741824 /dev/zero >/tmp/aaso-big
      got=$(wc -c </tmp/aaso-big)
      rm -f /tmp/aaso-big
      answer "bytes=$((got))"
      ;;
    eat) # and in memory, once the turn is over
      (sleep 5 && head -c 1073741824 /dev/zero | tail | wc -c) >/dev/null 2>&1 &
      answer eating
      ;;
    *) answer "done" ;;
    esac
  done
else
  # Rounds and seconds between them of gv-long; the nightly takes 12 and 300, an hour.
  GV_LONG_ROUNDS=${GV_LONG_ROUNDS:-2} GV_LONG_EVERY=${GV_LONG_EVERY:-180}

  # A Session of an Agent aaso-test-<name>, in gVisor or plain; stdin: more of the Agent's spec.
  gv_start() { # name gvisor|plain prompt [gVisor image]
    local gvisor='' # own_agent reads it: GVISOR=1 must not decide here
    own_agent "$1" aaso-test < <([[ $2 == plain ]] || echo "gVisor: {enabled: true${4:+, image: $4}}"; cat)
    start "$3" "$1"
  }
  # The probe of every case says no outside gVisor.
  gv_plain_says_no() {
    gv_start "$case-plain" plain 'gvisor where' <<<'idleTimeout: 20s'
    turn 1
    check 'control: a plain session is not said to be outside gVisor' says 1 'gvisor=no'
  }
  gv_watch() { # pod: its states go into a file, which outlives it
    kubectl -n "$NAMESPACE" get pod "$1" --watch -o json >"$tmp/$case.watch" 2>/dev/null &
    watcher=$!
    trap 'kill "$watcher" 2>/dev/null' EXIT
    sleep 2
  }
  gv_agent_end() { # "<exit code> <reason>" of the agent container
    jq -r '.status.containerStatuses[]? | select(.name == "agent") | .state.terminated // empty | "\(.exitCode) \(.reason)"' \
      "$tmp/$case.watch" 2>/dev/null | head -n 1 || true # kubectl may be writing the last object
  }
  gv_ended() { [[ -n $(gv_agent_end) ]]; }

  gv_inside_of() { # gvisor|plain, ids: sets inner and outer, the kernel of the mock and of kubectl exec
    local got mark=no name=$case
    [[ $1 == plain ]] && name=$case-plain || mark=yes
    gv_start "$name" "$1" 'gvisor inside' <<<'idleTimeout: 2m'
    turn 1 240
    got=$(answer 1)
    check "$1 session: $got" test "${got% kernel=*}" = \
      "gvisor=$mark ids=$2 cwd=/workspace home=/home/agent proxy=http://127.0.0.1:3128"
    inner=${got##* kernel=}
    outer=$(k exec "$(session_pod)" -c agent -- uname -r)
    check "$1 session: no kernel was read" test -n "$inner" -a -n "$outer"
  }
  case_gv_inside() {
    local inner outer
    gv_inside_of plain 65532:65532
    check "control: in a plain session kubectl exec sees another kernel: $inner, $outer" test "$inner" = "$outer"
    gv_inside_of gvisor 65532:65531
    check "the mock has the kernel of the node: $inner" test "$inner" != "$outer"
  }

  gv_net_of() { # gvisor|plain, mark, the two unlisted URLs
    local name=$case
    [[ $1 != plain ]] || name=$case-plain
    gv_start "$name" "$1" "gvisor net $3 $4" <<YAML
idleTimeout: 2m
labels: {any-agents.io/history-reader: "true"}
envs:
  - {name: AASO_TEST_API, value: "http://$api_service.$OPERATOR_NAMESPACE.svc.cluster.local:8080"}
egressRefs: [aaso-test-api]
YAML
    turn 1 240
    check "$1 session: $(answer 1)" says 1 "gvisor=$2 listed=200 unlisted=403 direct=000 by-ip=000 past=200 dirs=/etc/aaso-ca,"
  }
  case_gv_net() {
    local server=aaso-test-mcp.$NAMESPACE.svc.cluster.local ip
    ip=$(k get pod aaso-test-mcp -o jsonpath='{.status.podIP}')
    check 'control: the test server does not answer' k exec aaso-test-mcp -- curl -s -o /dev/null -m 10 "http://$server:8080/"
    gv_net_of plain no "http://$server:8080/" "http://$ip:8080/"
    gv_net_of gvisor yes "http://$server:8080/" "http://$ip:8080/"
    check 'control: the proxy container lacks /creds, /etc/iron-proxy or /ca' \
      k exec "$(session_pod)" -c proxy -- ls -d /creds /etc/iron-proxy /ca
  }

  case_gv_stop() {
    local got log said watcher end
    gv_plain_says_no
    gv_start "$case" gvisor "gvisor stop" <<'YAML'
idleTimeout: 10m
maxCrashRestarts: 0
terminationGracePeriodSeconds: 60
stopMessage: aaso-test says stop
stopHooks:
  - {name: one, shell: 'echo one'}
  - {name: two, shell: 'sleep 1000'}
  - {name: three, shell: 'echo three'}
YAML
    got=$(reported)
    check "not in gVisor: $got" test "$got" = gvisor=yes
    gv_watch "$(session_pod)"
    check 'the pod was not deleted' k delete pod "$(session_pod)" --wait=false
    wait_for 120 'end of the agent container' gv_ended
    end=$(gv_agent_end)
    case ${end%% *} in 0 | 5) ;; *) fail "the wrapper did not end by itself: $end" ;; esac
    wait_for 180 'run 1 in the history' run_listed
    log=$(run_events "$(jq -r .uid <<<"$found")" 1) || fail 'the events of run 1 were not read'
    said="handover: aaso-test says stop"
    check 'the stop message was not typed' in_log '.type == "user.message" and .source == "stop"'
    check 'the turn did not complete with the handover' in_log '.type == "turn.completed" and .text == $t' --arg t "$said"
    check 'the three stop hooks did not run in order' test \
      "$(jq -rs '[.[] | select(.type == "hook.finished" and .phase == "stop") | .hook] | join(" ")' <<<"$log")" = 'one two three'
    check 'the hanging hook had no share of the grace period or is no error' \
      in_log '.type == "hook.finished" and .hook == "two" and .is_error and .duration_ms >= 5000'
  }

  gv_run2() { session_is '.run == 2 and .phase == "Running"'; }
  case_gv_memory() {
    local pod watcher
    gv_plain_says_no
    gv_start "$case" gvisor 'gvisor where' <<<'idleTimeout: 10m' # 512Mi, as every Agent of a case
    turn 1 240
    check 'not in gVisor' says 1 gvisor=yes
    pod=$(session_pod)
    check 'control: the limit is not 512Mi' test \
      "$(k get pod "$pod" -o json | jq -r '.spec.containers[] | select(.name == "agent") | .resources.limits.memory')" = 512Mi
    send big big
    turn 2 300
    check 'control: 1 GiB into /tmp fails with the same limit' says 2 'bytes=1073741824'
    gv_watch "$pod"
    send eat eat
    wait_for 240 'end of the agent container' gv_ended
    check "the agent container was not OOMKilled: $(gv_agent_end)" test "$(gv_agent_end)" = '137 OOMKilled'
    wait_for 240 'second run' gv_run2
    check 'the proxy restarted' test "$(jq -s '[.[].status.initContainerStatuses[]? | select(.name == "proxy") | .restartCount] | max' \
      "$tmp/$case.watch")" = 0
    send 'gvisor where' again
    turn 4 240
    check 'run 2 does not run in gVisor' says 4 gvisor=yes
  }

  case_gv_image() {
    local gone=registry.invalid/aaso-test-gvisor:gone
    gv_plain_says_no
    gv_start "$case" gvisor 'gvisor where' <<<'idleTimeout: 20s'
    turn 1 240
    check 'control: with the default image it is not in gVisor' says 1 gvisor=yes
    # The wrapper image has no launcher.
    gv_start "$case-none" gvisor 'gvisor where' "$WRAPPER_IMAGE" <<<'idleTimeout: 20s'
    wait_for 240 'failed start in the history' entry never_started
    check "the history does not say that the launcher is missing: $(jq -r .message <<<"$found")" \
      jq -e '.message // "" | contains("/aaso/gvisor/launcher")' <<<"$found"
    check 'the Session ended at its first failed start' session_is .
    gv_start "$case-gone" gvisor 'gvisor where' "$gone" <<<'idleTimeout: 20s'
    wait_for 90 'name of the missing image in the status' session_is ".message // \"\" | contains(\"$gone\")"
  }

  gv_marks() { # uid and restarts of the pod of the Session
    k get pod "$(session_pod)" -o json |
      jq -r '"\(.metadata.uid) \([.status.initContainerStatuses[]?.restartCount, .status.containerStatuses[]?.restartCount] | add)"'
  }
  case_gv_long() {
    local marks i
    gv_plain_says_no
    gv_start "$case" gvisor 'gvisor where' <<<"idleTimeout: $((GV_LONG_EVERY + 600))s"
    turn 1 240
    check 'not in gVisor' says 1 gvisor=yes
    marks=$(gv_marks)
    check 'the pod was not read' test -n "$marks"
    for ((i = 1; i <= GV_LONG_ROUNDS; i++)); do
      sleep "$GV_LONG_EVERY"
      send "round $i" "round$i"
      turn $((i + 1)) 120
      check "round $i: $(answer $((i + 1)))" says $((i + 1)) "round $i gvisor=yes"
    done
    check 'another pod, or a restart' test "$(gv_marks)" = "$marks"
    check 'not run 1 any more' session_is '.run == 1'
  }
fi
