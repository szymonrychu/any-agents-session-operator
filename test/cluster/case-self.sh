# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The wrapper's own MCP server: self, self-name, self-many. In the session pod this is the script of
# the prompt "self <run>", "self name <run>" or "self many <id>": the stand-in calls the tools of the
# MCP server "session"; run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  tool() { # name, arguments; prints isError and the text of the answer
    jq -nc --arg n "$1" --argjson a "$2" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:$n,arguments:$a}}' |
      curl -sS --noproxy '*' --max-time 30 -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        -d @- "$(jq -r .mcpServers.session.url "$mcp")" | jq -r '"\(.result.isError // false) \(.result.content[0].text)"'
  }
  if [[ $line == 'self name '* ]]; then
    # With selfCommand off, "session" is the AgentMcpServer of that name, behind the gateway.
    read -r url auth < <(jq -r '.mcpServers.session | "\(.url) \(.headers.Authorization)"' "$mcp")
    answer "named: $(jq -nc --arg t "$line" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:"echo",arguments:{text:$t}}}' |
      curl -sS --max-time 30 -H "Authorization: $auth" -H 'Content-Type: application/json' \
        -H 'Accept: application/json, text/event-stream' -d @- "$url" | jq -r '.result.content[0].text' 2>&1)"
    return
  fi
  if [[ $line == 'self many '* ]]; then
    # Each message is its own answer, and each turn asks for the end again.
    while :; do
      tool self_close '{"explanation":"self-many"}' >/dev/null
      answer "$text"
      prompt
    done
  fi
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

  # --- self-name

  accepted_is() { # status message: the Accepted condition of the case's Agent, for its current spec
    k get agent "$pool" -o json | jq -e --arg s "$1" --arg m "$2" '.metadata.generation as $g | any(.status.conditions[]?;
      .type == "Accepted" and .observedGeneration == $g and .status == $s and ($s == "True" or .message == $m))' >/dev/null
  }
  self_command() { # true|false
    k patch agent "$pool" --type=merge -p "{\"spec\":{\"selfCommand\":{\"enabled\":$1}}}" >&2 || fail 'the Agent was not changed'
  }
  case_self_name() {
    local taken="mcpServerRefs: session is the name of the wrapper's own MCP server, which selfCommand turns on"
    check 'an AgentMcpServer session is there already' test -z "$(k get agentmcpserver session --ignore-not-found -o name)"
    apply <<YAML || fail 'the AgentMcpServer session was not applied'
apiVersion: any-agents.io/v1alpha1
kind: AgentMcpServer
metadata: {name: session, labels: {aaso-test: "true"}}
spec:
  url: http://aaso-test-mcp.$NAMESPACE.svc.cluster.local:8080/mcp
YAML
    own_agent name aaso-test <<<$'idleTimeout: 20s\nmcpServerRefs: [{name: session}]'
    self_command true
    wait_for 90 'refusal of the Agent with selfCommand and the server session' accepted_is False "$taken"
    n=$((n + 1))
    self_command false
    wait_for 90 'acceptance of the Agent without selfCommand' accepted_is True ''
    n=$((n + 1))
    sleep 3 # the operator reads Agents from its cache
    start "self name $run"
    turn 1
    check 'the MCP server session did not answer' says 1 "named: mcp-server got self name $run"
  }

  # --- self-many

  SELF_KEYS=20 SELF_MESSAGES=10 # messages of one key go to its living Session
  self_worker() { # key
    local i id body got
    for ((i = 1; i <= SELF_MESSAGES; i++)); do
      id="m-$run-$1-$i."
      body=$(jq -nc --arg id "$id" --arg ns "$NAMESPACE" --arg p "$pool" --arg k "key-$1" --arg t "self many $id" \
        '{id: $id, namespace: $ns, pool: $p, key: $k, text: $t}')
      got=$(api_call /messages -d "$body") || got=
      jq -nc --arg i "$id" --argjson a "${got:-null}" '{id: $i, accepted: ($a != null), trigger: ($a.trigger // "")}' >>"$tmp/$case.sent"
      sleep $(((RANDOM + $1) % 8)) # some join the living Session, some find it closed
    done
  }
  drained() { # nothing waits, no Session holds a slot, and every run of the pool has ended
    api_call "/pools/$NAMESPACE/$pool/queue" | jq -e '.waiting == [] and .running == []' >/dev/null &&
      history_runs "pool=$pool" | jq -se 'all(.[]; .reason != "")' >/dev/null
  }
  case_self_many() {
    local w id uid number pids=() p counts bad accepted answered sessions others
    own_agent many aaso-test <<<$'idleTimeout: 2m\nselfCommand: {enabled: true}'
    k patch sessionpool "$pool" --type=merge -p "{\"spec\":{\"maxSessions\":$SELF_KEYS,\"historyHours\":1}}" >&2 ||
      fail 'the pool was not changed'
    sleep 3 # the operator reads pools from its cache
    local f
    for f in sent entries answers; do : >"$tmp/$case.$f"; done
    for ((w = 1; w <= SELF_KEYS; w++)); do
      self_worker "$w" &
      pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || fail 'a sender died'; done
    wait_for 900 'end of every Session of the pool' drained
    for id in $(jq -r 'select(.trigger != "") | .trigger' "$tmp/$case.sent"); do
      # One that is not in the log stays unanswered or not: judged below.
      api_call "/triggers/$id" >>"$tmp/$case.entries" || true
    done
    history_runs "pool=$pool" >"$tmp/$case.runs" || fail 'the history was not listed'
    while read -r uid number <&3; do
      run_events "$uid" "$number" | jq -c --arg u "$uid" 'select(.type == "agent.message") | {uid: $u, text}' >>"$tmp/$case.answers" ||
        fail "no events of $uid run $number"
    done 3< <(jq -r '"\(.uid) \(.run)"' "$tmp/$case.runs")
    # Accepted: answered once and not failed, or not answered and failed with a reason.
    bad=$(jq -rn --slurpfile sent "$tmp/$case.sent" --slurpfile got "$tmp/$case.answers" --slurpfile entries "$tmp/$case.entries" '
      ($entries | map({key: .id, value: .}) | from_entries) as $log
      | [$sent[] | . as $m | ([$got[] | select(.text | contains($m.id))] | length) as $k | ($log[$m.trigger] // {}) as $e
          | select(if $m.accepted then (($k == 1 and $e.outcome != "failed") or ($k == 0 and $e.outcome == "failed" and $e.reason != "")) | not
              else $k > 1 end)
          | "\($m.id) answered \($k) times, \($e.outcome // "not in the log") \($e.reason // "")"] | .[:5] | join(", ")')
    check "lost or doubled: $bad" test -z "$bad"
    counts=$(jq -rn --slurpfile sent "$tmp/$case.sent" --slurpfile got "$tmp/$case.answers" --slurpfile runs "$tmp/$case.runs" '
      [$sent[] | select(.accepted)] as $ok
      | [$ok[] | . as $m | select(any($got[]; .text | contains($m.id)))] as $answered
      | [$got[] | . as $g | select(any($sent[]; . as $m | $g.text | contains($m.id))) | .uid] | unique as $uids
      | [$runs[] | select(.uid | IN($uids[]))] | group_by(.uid) | map(max_by(.run).reason) as $ends
      | "\($ok | length) \($answered | length) \($uids | length) \($ends | map(select(. != "self_closed")) | length)"')
    echo "$case: accepted, answered, Sessions, not closed by themselves: $counts" >&2
    read -r accepted answered sessions others <<<"$counts"
    check "only $accepted messages were accepted" test "$accepted" -ge 190
    check "only $answered messages were answered" test "$answered" -ge 150
    check "only $sessions Sessions answered" test "$sessions" -ge "$SELF_KEYS"
    check "$others Sessions did not close themselves" test "$others" = 0
  }
fi
