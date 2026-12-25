# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The chat case. In the session pod this is the script of the prompt "chat <role> ...": the
# stand-in calls the chat tools of the wrapper's own MCP server, and session_start of the
# operator's one through the gateway; run.sh sources it for the case.
if [[ -n ${transcript:-} ]]; then
  tool() { # name, arguments; prints isError and the text of the answer
    jq -nc --arg n "$1" --argjson a "$2" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:$n,arguments:$a}}' |
      curl -sS --noproxy '*' --max-time 30 -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        -d @- "$(jq -r .mcpServers.session.url "$mcp")" | jq -r '"\(.result.isError // false) \(.result.content[0].text)"'
  }
  send() { # target field, target as JSON, text
    tool chat_send "$(jq -nc --arg f "$1" --argjson to "$2" --arg t "$3" '{chat:"aaso-test", text:$t} + {($f): $to}')"
  }
  receivers() { jq -r '.sessions | sort | join(" ")' <<<"${1#false }"; }           # of a send
  peer_of() { # text; prints the Session that session_start made in the pool, with the room to answer in
    local url auth
    read -r url auth < <(jq -r '.mcpServers["aaso-test-operator"] | "\(.url) \(.headers.Authorization)"' "$mcp")
    jq -nc --arg ns "$AASO_TEST_NAMESPACE" --arg t "$1" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:"session_start",
        arguments:{namespace:$ns,pool:"aaso-test-chat",text:$t,replyChat:"aaso-test"}}}' |
      curl -sS --max-time 30 -H "Authorization: $auth" -H 'Content-Type: application/json' \
        -H 'Accept: application/json, text/event-stream' -d @- "$url" | sed 's/^data: //' | grep '^{' |
      jq -r 'if .result.isError == true then .result.content[0].text else .result.content[0].text | fromjson | .session end'
  }
  status() { curl -s --noproxy '*' --max-time 5 -o /dev/null -w '%{http_code}' "$@"; } # 000: no connection
  read -r _ role from said <<<"$line"
  case $role in
    alone) answer "alone: chat=$(status -X POST "http://$AASO_TEST_CHAT/v1/chat/members")" ;;
    peer) # of the prompt "chat peer <lead> <text>", then of "<lead>: <text>"
      answer "peer: $(send session "\"$from\"" "re $said")"
      while prompt; do answer "peer: $(send session "\"${line%%: *}\"" "re ${line#*: }")"; done
      ;;
    lead)
      one=$(peer_of one) two=$(peer_of two)
      answer "sent: $one $two chat=$(status -X POST "http://$AASO_TEST_CHAT/v1/chat/members") api=$(status "http://$AASO_TEST_API_ADDR/healthz")"
      prompt
      heard=$line
      answer 'one peer answered'
      prompt
      heard+="; $line"
      answer "room: $(receivers "$(send room true all)")"
      prompt
      heard+="; $line"
      answer 'one peer answered'
      prompt
      answer "heard: $heard; $line;"
      ;;
  esac
else
  # The room of the chat case, and an Agent and a pool in it.
  setup_chat() {
    local api_address service static
    api_address=$(op get svc "$api_service" -o jsonpath='{.spec.clusterIP}:{.spec.ports[0].port}') || return
    data_server aaso-test-operator 'sessionHeaders: true'
    apply <<YAML || return
apiVersion: any-agents.io/v1alpha1
kind: AgentsChat
metadata: {name: aaso-test, labels: {aaso-test: "true"}}
spec:
  startPrompt: "chat peer {{ .from.session }} {{ .text }}"
  followupPrompt: "{{ .from.session }}: {{ .text }}"
---
apiVersion: any-agents.io/v1alpha1
kind: Agent
metadata: {name: aaso-test-chat, labels: {aaso-test: "true"}}
spec:
  authRef: aaso-test
  $gvisor
  harness:
    image: $WRAPPER_IMAGE
    resources: {requests: {cpu: 50m, memory: 128Mi}, limits: {memory: 512Mi}}
  idleTimeout: 60s
  mcpServerRefs: [{name: aaso-test-operator, allowedTools: [session_start]}]
  terminationGracePeriodSeconds: 30
  envs:
    - {name: AASO_TEST_CHAT, value: "$chat"}
    - {name: AASO_TEST_NAMESPACE, value: "$NAMESPACE"}
    - {name: AASO_TEST_API_ADDR, value: "$api_address"}
  volumes: [{name: aaso-test, configMap: {name: aaso-test-scripts, defaultMode: 0555}}]
  volumeMounts:
    - {name: aaso-test, mountPath: /aaso-test, readOnly: true}
    - {name: aaso-test, mountPath: /usr/local/bin/claude, subPath: claude.sh, readOnly: true}
---
apiVersion: any-agents.io/v1alpha1
kind: SessionPool
metadata: {name: aaso-test-chat, labels: {aaso-test: "true"}}
spec:
  agentRef: aaso-test-chat
  maxSessions: 3
  chatRefs: [{name: aaso-test, allowRoomMessages: true}]
YAML
    k wait --for=condition=Accepted agentschat/aaso-test agent/aaso-test-chat --timeout=60s >&2 || return
    k wait --for=condition=TokenReady sessionpool/aaso-test-chat --timeout=90s >&2 || return
  }

  case_chat() {
    local lead one two port api heard reply
    setup_chat || fail 'the room of the chat was not set up'
    start 'chat alone'
    turn 1
    check 'a session without a room reaches the chat port' says 1 'alone: chat=000'
    pool=aaso-test-chat
    start 'chat lead'
    lead=$session
    turn 1
    read -r _ one two port api <<<"$(answer 1)"
    check "the pool did not start two other sessions: $one $two" test -n "$two" -a "$one" != "$two" -a "$one" != "$lead" -a "$two" != "$lead"
    check "the chat port without a key: $port" test "$port" = chat=401
    check "the session reaches the API port: $api" test "$api" = api=000
    turn 5 240
    check 'the room message did not go to the two peers only' says 3 "room: $(printf '%s\n' "$one" "$two" | sort | paste -sd' ' -)"
    heard=$(answer 5)
    for reply in "$one: re one" "$two: re two" "$one: re all" "$two: re all"; do
      check "no answer \"$reply\"" grep -qF "$reply;" <<<"$heard"
    done
  }
fi
