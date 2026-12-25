# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The nudge to compact. In the session pod this is the script of the prompt "nudge <run>": the
# stand-in reports a context of 5000 tokens, answers the nudge with self_command and compacts;
# run.sh sources it for the case.
if [[ -n ${transcript:-} ]]; then
  record '{type:"assistant",message:{id:$id,role:"assistant",model:"stand-in",content:[{type:"text",text:$t}],usage:{input_tokens:5000,output_tokens:5}}}' "$line"
  stop "$line"
  prompt # the nudge
  answer "nudged: $(jq -nc '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:"self_command",arguments:{command:"/compact keep 7"}}}' |
    curl -sS --noproxy '*' --max-time 30 -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
      -d @- "$(jq -r .mcpServers.session.url "$mcp")" | jq -r '.result.content[0].text')"
  prompt # the command: claude records the summary, the command and its output
  record '{type:"user",isCompactSummary:true,message:{role:"user",content:$t}}' 'summary of the conversation'
  record '{type:"user",message:{role:"user",content:$t}}' '<command-name>/compact</command-name>'
  record '{type:"system",subtype:"local_command",content:$t}' '<local-command-stdout></local-command-stdout>'
else
  nudges_counted() { # pool: a copy of the controller counts one nudge of it
    local pod pid port end found=1
    for pod in $(op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" -o name); do
      kubectl -n "$OPERATOR_NAMESPACE" port-forward "$pod" :8081 >"$tmp/$case.forward" 2>&1 &
      pid=$!
      port='' end=$((SECONDS + 30))
      until port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/$case.forward") && [[ -n $port ]]; do
        ((SECONDS < end)) || break
        sleep 1
      done
      ! curl -fsS --max-time 15 "http://127.0.0.1:$port/metrics" |
        grep "^aaso_compaction_nudges_total{.*pool=\"$NAMESPACE/$1\".*reason=\"idle\".*} 1\$" >/dev/null || found=0
      { kill "$pid" && wait "$pid"; } 2>/dev/null || true
    done
    return "$found"
  }
  case_nudge() {
    own_agent nudge aaso-test <<<$'idleTimeout: 5m\nselfCompaction: {minTokens: 1000, idleAfter: 5s}'
    start "nudge $run"
    wait_for 240 'compaction' has '.type == "session.compacted"'
    check 'there was no nudge for the idle time' has '.type == "session.nudged" and .reason == "idle" and .context_tokens == 5005'
    check 'the nudged agent could not send itself /compact' has '.type == "agent.message" and (.text | startswith("nudged: Runs when this reply is over"))'
    check 'something was typed after the compaction' test "$(events | jq -s '[.[] | select(.type == "turn.started")] | length')" = 3
    wait_for 60 'nudge in the counter' nudges_counted "$pool"
  }
fi
