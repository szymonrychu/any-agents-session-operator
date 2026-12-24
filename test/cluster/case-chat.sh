# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The chat case. In the session pod this is the script of the prompt "chat <role> ...": the
# stand-in calls the chat tools of the wrapper's own MCP server; run.sh sources it for the case.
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
  status() { curl -s --noproxy '*' --max-time 5 -o /dev/null -w '%{http_code}' "$@"; } # 000: no connection
  read -r _ role from said <<<"$line"
  case $role in
    alone) answer "alone: chat=$(status -X POST "http://$AASO_TEST_CHAT/v1/chat/members")" ;;
    peer) # of the prompt "chat peer <lead> <text>", then of "<lead>: <text>"
      answer "peer: $(send session "\"$from\"" "re $said")"
      while prompt; do answer "peer: $(send session "\"${line%%: *}\"" "re ${line#*: }")"; done
      ;;
    lead)
      one=$(send pool '"aaso-test-chat"' one) two=$(send pool '"aaso-test-chat"' two)
      answer "sent: $(receivers "$one") $(receivers "$two") chat=$(status -X POST "http://$AASO_TEST_CHAT/v1/chat/members") api=$(status "http://$AASO_TEST_API_ADDR/healthz")"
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
  case_chat() {
    local lead one two chat api heard reply
    start 'chat alone'
    turn 1
    check 'a session without a room reaches the chat port' says 1 'alone: chat=000'
    case_pool=aaso-test-chat token_secret=aaso-test-chat-token
    start 'chat lead'
    lead=$session
    turn 1
    read -r _ one two chat api <<<"$(answer 1)"
    check "the pool did not start two other sessions: $one $two" test -n "$two" -a "$one" != "$two" -a "$one" != "$lead" -a "$two" != "$lead"
    check "the chat port without a key: $chat" test "$chat" = chat=401
    check "the session reaches the API port: $api" test "$api" = api=000
    turn 5 240
    check 'the room message did not go to the two peers only' says 3 "room: $(printf '%s\n' "$one" "$two" | sort | paste -sd' ' -)"
    heard=$(answer 5)
    for reply in "$one: re one" "$two: re two" "$one: re all" "$two: re all"; do
      check "no answer \"$reply\"" grep -qF "$reply;" <<<"$heard"
    done
  }
fi
