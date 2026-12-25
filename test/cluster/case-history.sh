# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# Who reaches the history: history-agent-proxy, history-agent-direct, history-outside,
# history-no-egress. In the session pod this is the script of the prompt "history <what> ...";
# run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ what a b c <<<"$line"
  code() { curl -s -o /dev/null -m 30 -w '%{http_code}' "$@"; }
  through() { code -x http://127.0.0.1:3128 --noproxy '' "$@"; }
  past() { code --noproxy '*' "$@"; } # past the proxy
  calls() { # through|past api uid
    echo "get=$("$1" "$2/v1/history/$3/1") delete=$("$1" -X DELETE "$2/v1/history/$3/1") sessions=$("$1" "$2/v1/sessions")"
  }
  case $what in
  past) answer "word $a" ;;
  proxy) report "$(calls through "$a" "$b")" ;;
  direct) report "$(calls past "$a" "$b")" ;;
  probe) # the API by name, Service address and pod address
    report "proxy=$(through "http://$a:8080/v1/history") name=$(tcp "$a" 8080) service=$(tcp "$b" 8080) pod=$(tcp "$c" 8080) control=$(tcp 127.0.0.1 3128)"
    ;;
  esac
else
  api_host() { echo "$api_service.$OPERATOR_NAMESPACE.svc.cluster.local"; }
  api_pod_ip() {
    op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" --field-selector=status.phase=Running \
      -o jsonpath='{.items[0].status.podIP}'
  }
  past_run() { # word: a finished run in the pool aaso-test; source_session, source_uid
    start "history past $1"
    wait_for 150 'finished run in the history' entry idle
    source_session=$session source_uid=$(jq -r .uid <<<"$found")
  }
  still_there() { curl -fsS --max-time 15 -o /dev/null "$API/history/$source_uid/1"; }
  reader() { # name: an Agent whose pods the API admits, with a rule to the history
    apply <<YAML || fail 'the egress rule was not applied'
apiVersion: any-agents.io/v1alpha1
kind: AgentHttpEgress
metadata: {name: aaso-test-$1, labels: {aaso-test: "true"}}
spec:
  rules:
    - {host: $(api_host), port: 8080, scheme: http, methods: [GET], paths: [/v1/history, "/v1/history/*"]}
YAML
    own_agent "$1" aaso-test <<YAML
idleTimeout: 20s
labels: {any-agents.io/history-reader: "true"}
egressRefs: [aaso-test-$1]
YAML
  }
  agent_reads() { # proxy|direct want
    local got
    past_run "$run-$1"
    reader "rd-$1"
    start "history $1 http://$(api_host):8080 $source_uid" 3
    got=$(reported)
    check "$1: $got" test "$got" = "$2"
    check 'the run is gone' still_there
  }
  case_history_agent_proxy() { agent_reads proxy 'get=200 delete=403 sessions=403'; }
  # Past the proxy the reads need no token, all else does.
  case_history_agent_direct() { agent_reads direct 'get=200 delete=401 sessions=401'; }

  case_history_outside() {
    local address addresses probe=aaso-test-outside
    outside_pod "$probe"
    # Addresses, not names: a name that does not resolve would look like a closed door.
    addresses=("$(op get svc "$api_service" -o jsonpath='{.spec.clusterIP}')" "$(api_pod_ip)")
    for address in "${addresses[@]}"; do
      check "a pod outside apiIngressFrom is not kept off $address" outside_blocked "$probe" "http://$address:8080/v1/history"
    done
    # shellcheck disable=SC2086 # a list of labels
    check 'the pod was not labelled' k label pod "$probe" $READER_LABELS
    for address in "${addresses[@]}"; do
      wait_for 90 "answer of $address to an admitted pod" outside_gets "$probe" '200 0' "http://$address:8080/v1/history"
      n=$((n + 1))
    done
  }

  case_history_no_egress() {
    local got target
    reader rd-rule
    target="$(api_host) $(op get svc "$api_service" -o jsonpath='{.spec.clusterIP}') $(api_pod_ip)"
    start "history probe $target"
    got=$(reported)
    check "control, the Agent with a rule: $got" test "$got" = 'proxy=200 name=open service=open pod=open control=open'
    # The same labels, so that only its missing rule can keep it out.
    own_agent rd-norule aaso-test <<<$'idleTimeout: 20s\nlabels: {any-agents.io/history-reader: "true"}'
    start "history probe $target" 3
    got=$(reported)
    check "the Agent without a rule: $got" test "$got" = 'proxy=403 name=blocked service=blocked pod=blocked control=open'
  }
fi
