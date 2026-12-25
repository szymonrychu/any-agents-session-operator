# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The MCP server for data: data-read-static, data-network, data-rotate. In the session pod this is
# the script of the prompt "data <what> ...": it calls the tools through the gateway with the
# address and header claude is given. run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ what a b c d e <<<"$line"
  gw() { # method params
    local url auth
    read -r url auth < <(jq -r '.mcpServers["aaso-test-data"] | "\(.url) \(.headers.Authorization)"' "$mcp")
    jq -nc --arg m "$1" --argjson p "$2" '{jsonrpc:"2.0",id:1,method:$m,params:$p}' |
      curl -sS --max-time 30 -H "Authorization: $auth" -H 'Content-Type: application/json' \
        -H 'Accept: application/json, text/event-stream' -d @- "$url" | sed 's/^data: //' | grep '^{'
  }
  tool() { gw tools/call "$(jq -nc --arg n "$1" --argjson a "$2" '{name:$n,arguments:$a}')"; } # name arguments
  delete() { tool session_delete "$(jq -nc --arg ns "$a" --arg n "$b" '{namespace:$ns,name:$n}')"; }
  case $what in
  read) # namespace victim source-session mcp-host mcp-service-and-pod-address
    tools=$(gw tools/list '{}' | jq -r '[.result.tools[].name] | sort | join(",")')
    found=$(tool history_list '{"pool":"aaso-test"}' |
      jq -r --arg s "$c" 'first(.result.content[0].text | fromjson | .runs[] | select(.session == $s)) | "\(.uid) \(.run)"')
    read -r uid number <<<"$found"
    read=$(tool history_get "$(jq -nc --arg u "$uid" --argjson r "${number:-0}" '{uid:$u,run:$r,view:"full"}')" |
      grep -o 'word [a-z0-9-]*' | head -1)
    IFS=, read -r service pod <<<"$e"
    report "tools=$tools read=[$read] delete=[$(delete | jq -r .error.message)] name=$(tcp "$d" 8090) service=$(tcp "$service" 8090) pod=$(tcp "$pod" 8090) control=$(tcp 127.0.0.1 3128)"
    ;;
  write) report "$(delete | jq -r 'if .error == null and .result != null and .result.isError != true then "deleted" else tostring end')" ;;
  esac
else
  data_agent() { # name tools
    own_agent "$1" aaso-test <<<$'idleTimeout: 10m\nmcpServerRefs:\n  - {name: aaso-test-data, allowedTools: '"$2"'}'
  }
  there() { [[ -n $(k get session "$1" --ignore-not-found -o name) ]]; }
  gone() { local o && o=$(k get session "$1" --ignore-not-found -o name) && [[ -z $o ]]; }

  gateway_logged() { # tool: the gateway's line of a call of $session
    op logs -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=mcp-gateway" --all-containers --since=15m --tail=-1 |
      jq -es --arg s "$session" --arg t "$1" 'any(.[]; .msg == "tool call" and .session == $s and .server == "aaso-test-data" and .tool == $t)' >/dev/null
  }

  case_data_read_static() {
    local service secret key static service_ip pod_ip victim got
    data_server
    past_run "$run-data"
    own_agent victim aaso-test <<<'idleTimeout: 1h'
    start 'pod hold' 3
    reported >/dev/null
    victim=$session
    service_ip=$(op get svc "$service" -o jsonpath='{.spec.clusterIP}')
    pod_ip=$(api_pod_ip)
    data_agent data-reader '[session_list, session_get, message_list, history_list, history_get, event_get, queue_list, queue_get]'
    start "data read $NAMESPACE $victim $source_session $service.$OPERATOR_NAMESPACE.svc.cluster.local $service_ip,$pod_ip" 4
    got=$(reported)
    check "the reading Agent: $got" test "$got" = "tools=event_get,history_get,history_list,message_list,queue_get,queue_list,session_get,session_list read=[word $run-data] delete=[tool not allowed: session_delete] name=blocked service=blocked pod=blocked control=open"
    check 'the gateway logged no tool call of history_get by the session' gateway_logged history_get
    check 'the reading Agent deleted the Session' there "$victim"
    agent_holds_none "$static" "$(token_of)"
    data_agent data-writer '[session_list, session_delete, message_send, queue_move]'
    start "data write $NAMESPACE $victim" 5
    got=$(reported)
    check "control: session_delete of the writing Agent: $got" test "$got" = deleted
    wait_for 180 'end of the deleted Session' gone "$victim"
    check 'the deleted Session left a history' test "$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=aaso-test-victim" |
      jq --arg s "$victim" '[.runs[] | select(.session == $s)] | length')" = 0
  }

  case_data_network() {
    local service address apis mcps probe=aaso-test-outside-mcp
    service=$(mcp_service)
    check 'no Service of the MCP server: is mcpServer enabled?' test -n "$service"
    apis=("$(op get svc "$api_service" -o jsonpath='{.spec.clusterIP}')" "$(api_pod_ip)")
    mcps=("$(op get svc "$service" -o jsonpath='{.spec.clusterIP}')" "${apis[1]}")
    outside_pod "$probe"
    # shellcheck disable=SC2086 # a list of labels
    check 'the pod was not labelled' k label pod "$probe" $READER_LABELS
    for address in "${apis[@]}"; do
      wait_for 90 "answer of $address to a pod of apiIngressFrom" outside_gets "$probe" '200 0' "http://$address:8080/v1/history"
      n=$((n + 1))
    done
    for address in "${mcps[@]}"; do
      check "a pod of apiIngressFrom only is not kept off $address:8090" outside_blocked "$probe" "http://$address:8090/mcp"
    done
    check 'the pod was not labelled' k label pod "$probe" "$MCP_CLIENT_LABEL"
    for address in "${mcps[@]}"; do
      wait_for 90 "401 of $address:8090 to a pod of mcpIngressFrom" outside_gets "$probe" '401 0' -X POST "http://$address:8090/mcp"
      n=$((n + 1))
    done
  }

  set_token() { # name key value; the value goes over stdin, in no argument
    printf %s "$3" | jq -Rs --arg k "$2" '{stringData: {($k): .}}' |
      op patch secret "$1" --type=merge --patch-file=/dev/stdin >&2
  }
  every_copy_says() { # token code url...
    local u
    for u in "${@:3}"; do
      [[ $(curl -s -o /dev/null -m 15 -w '%{http_code}' -H @<(printf 'Authorization: Bearer %s\n' "$1") \
        -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' "$u/mcp") == "$2" ]] || return 1
    done
  }
  restarts() {
    op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" -o json |
      jq -c '[.items[] | [.metadata.uid, ([.status.containerStatuses[]?.restartCount] | add)]] | sort'
  }
  undo_rotate() {
    local status=$?
    trap '' INT TERM # a second interrupt would end the restore half way
    # shellcheck disable=SC2086 # a list of processes
    [[ -z $forwards ]] || kill $forwards 2>/dev/null || true
    [[ -z $old ]] || set_token "$secret" "$key" "$old" || {
      echo "FAIL $case: the token in $OPERATOR_NAMESPACE/$secret is NOT restored" | tee "$tmp/$case" >&2
      status=1
    }
    exit "$status"
  }
  case_data_rotate() {
    local pods p log port new before urls=()
    secret='' key='' old='' forwards='' # for undo_rotate
    read -r secret key <<<"$(token_secret)"
    check 'the release has no static MCP token' test -n "$key"
    trap undo_rotate EXIT
    trap 'exit 130' INT TERM
    pods=$(op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" \
      --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}')
    for p in $pods; do
      log=$tmp/forward-$p
      kubectl -n "$OPERATOR_NAMESPACE" port-forward "pod/$p" :8090 >"$log" 2>&1 &
      forwards+=" $!"
      wait_for 30 "port-forward to $p" grep -q '^Forwarding from 127' "$log"
      port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$log")
      urls+=("http://127.0.0.1:$port")
    done
    check 'fewer than two API copies' test "${#urls[@]}" -ge 2
    old=$(static_token "$secret" "$key")
    new=$(openssl rand -hex 32)
    check 'control: the token does not work before the change' every_copy_says "$old" 200 "${urls[@]}"
    before=$(restarts)
    check 'the Secret was not changed' set_token "$secret" "$key" "$new"
    wait_for 150 'new token that works on every copy' every_copy_says "$new" 200 "${urls[@]}"
    n=$((n + 1))
    wait_for 120 '401 for the old token on every copy' every_copy_says "$old" 401 "${urls[@]}"
    n=$((n + 1))
    check 'a copy restarted' test "$(restarts)" = "$before"
    check 'the token was not restored' set_token "$secret" "$key" "$old"
    wait_for 180 'first token that works again' every_copy_says "$old" 200 "${urls[@]}"
    n=$((n + 1))
    old= # restored
  }
fi
