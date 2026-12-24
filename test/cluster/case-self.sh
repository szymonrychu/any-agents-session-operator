# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The self-command case. In the session pod this is the script of the prompt "self <run>": the
# stand-in calls the tools of the wrapper's own MCP server; run.sh sources it for the case.
if [[ -n ${transcript:-} ]]; then
  tool() { # name, arguments; prints isError and the text of the answer
    jq -nc --arg n "$1" --argjson a "$2" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:$n,arguments:$a}}' |
      curl -sS --noproxy '*' --max-time 30 -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        -d @- "$(jq -r .mcpServers.session.url "$mcp")" | jq -r '"\(.result.isError // false) \(.result.content[0].text)"'
  }
  said=${line#self }
  refused=$(tool self_command '{"command":"/config"}')
  answer "config: $refused; reload: $(tool self_command '{"command":"/reload-skills"}')"
  prompt # the command: claude records it and its output
  record '{type:"user",message:{role:"user",content:$t}}' "<command-name>$line</command-name>"
  record '{type:"system",subtype:"local_command",content:$t}' '<local-command-stdout></local-command-stdout>'
  prompt # the next message
  answer "next: ${text%%$'\n'*}; $(tool self_close "$(jq -nc --arg e "self-check $said" '{explanation:$e}')")"
else
  case_self() {
    start "self $run"
    wait_for 90 'self-closed run in the history' entry self_closed
    check 'the history lacks the explanation' jq -e --arg m "self-check $run" '.message == $m' <<<"$found"
    check '/config was not refused' history_holds "config: true /config is not allowed here; allowed: /compact [text], /reload-plugins, /reload-skills; reload: false Runs when this reply is over. Finish it now."
    check '/reload-skills was not typed' history_has '.type == "turn.started" and .text == "/reload-skills"'
    check 'the next message or self_close failed' history_holds "next: The command ran. Go on with your task.; false The session ends when this reply is over. Finish it now."
  }
fi
