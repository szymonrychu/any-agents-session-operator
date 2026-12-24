# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with run.sh; jq programs
# The checks with the real Claude Code: every turn costs tokens. run.sh sources this.

login_is() { [[ $(k get agent "$pool" -o json | jq -cS .status.login) == "$1" ]]; }
# Whether the variable holds the placeholder. Its value is never printed: with a broken login it
# would be a credential.
holds_placeholder() { # name
  if [[ -n $GVISOR ]]; then # exec hands its own environment over: only the wrapper's says what the sandbox got
    grep -qxF "$1=$PLACEHOLDER" <<<"$(in_agent 'for p in /proc/[0-9]*; do case "$(tr "\0" " " <"$p/cmdline" 2>/dev/null)" in "/usr/local/bin/wrapper "*) tr "\0" "\n" <"$p/environ" ;; esac; done')"
  else
    [[ $(in_agent "printenv $1") == "$PLACEHOLDER" ]]
  fi
}
tool_output() { events | jq -r 'select(.type == "agent.tool_result") | .text'; }
models_used() { events | jq -r 'select(.type == "agent.usage") | .model' | sort -u; }

check_turn_subscription() {
  local word=plum$RANDOM
  agent turn aaso-test-claude 1 <<<$'claudeSettings: {model: haiku}\nidleTimeout: 45s'
  start "Run \`uname -r; dmesg 2>&1 | head -n 3; sleep 60\` with the Bash tool in the foreground, then reply with exactly these two words: placeholder $word"
  wait_for 240 'sleeping tool call' tool_used 'sleep 60'
  check 'status.login' login_is '{"header":"Authorization","host":"api.anthropic.com","paths":["/v1/messages","/v1/messages/*"],"port":443}'
  check 'the agent does not hold the placeholder' holds_placeholder CLAUDE_CODE_OAUTH_TOKEN
  check 'nor do the managed settings' test "$(in_agent 'cat /etc/claude-code/managed-settings.json' |
    jq -r --arg p "$PLACEHOLDER" '.env.CLAUDE_CODE_OAUTH_TOKEN == $p')" = true
  check 'the agent container mounts or reads a credential' test "$(k get pod "$(session_pod)" -o json | jq '[.spec.containers[] | select(.name == "agent")
    | (.volumeMounts[]? | select(.name | startswith("cred-"))), (.env[]? | select(.valueFrom.secretKeyRef)), (.envFrom[]?)] | length')" = 0
  check 'a token in env, processes or files of the agent' clean dump_agent
  turn 1 300
  check 'a token in transcript or events' clean transcript_and_events
  ended_idle
  check 'no answer with the words' says 1 "*placeholder $word*"
  events >"$tmp/$case.events"
  check 'the placeholder is in the events' lacks "$PLACEHOLDER" "$tmp/$case.events"
  check 'a token in the history' clean events
  [[ -n $GVISOR ]] || return 0
  check 'the Bash tool does not run in gVisor' grep -q 'Starting gVisor' <<<"$(tool_output)"
  agent turn-plain aaso-test-claude 1 <<<$'claudeSettings: {model: haiku}\ngVisor: {enabled: false}'
  start 'Run `uname -r; dmesg 2>&1 | head -n 3` with the Bash tool in the foreground, then reply: done' plain
  turn 1 300
  check 'control: without the switch the tool still runs in gVisor' test "$(tool_output | grep -c 'Starting gVisor')" = 0
  check 'control: no output of the tool' test -n "$(tool_output)"
}

check_model_subscription() {
  local models
  agent model aaso-test-claude 1 <<<$'claudeSettings: {model: haiku}\nidleTimeout: 45s'
  start 'Reply with exactly: done'
  turn 1 300
  ended_idle
  models=$(models_used)
  check "claudeSettings.model haiku, answered: $models" test -n "$models"
  check "another model answered: $models" test -z "$(grep -v '^claude-haiku-' <<<"$models")"
}

# --- the handover of a pod that is deleted

run_listed() {
  curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$pool" |
    jq -e --arg s "$session" 'any(.runs[]; .session == $s and .run == 1)' >/dev/null
}
handover() { # task: after the pod was deleted
  local saved answer
  wait_for 240 'run 1 in the history: the log was not saved before the pod ended' run_listed
  saved=$(api_call "/sessions/$NAMESPACE/$session/transcript") || saved=
  check 'the cut Session did not take the stop' api_call "/sessions/$NAMESPACE/$session/stop" -X POST -o /dev/null
  wait_for 120 'run.ended' has '.type == "run.ended"'
  check 'no stop message was typed' has '.type == "user.message" and .source == "stop"'
  check 'no answer names the task' has ".type == \"agent.message\" and (.text | ascii_downcase | contains(\"$1\"))"
  check 'a turn was interrupted' test "$(events | jq -s '[.[] | select(.type == "turn.interrupted" and .run == 1)] | length')" = 0
  answer=$(events | jq -rs '[.[] | select(.type == "turn.completed" and .run == 1)] | last | .text // ""')
  check 'no handover answer' test -n "$answer"
  echo "handover answer, read it: $answer" | cut -c1-900
  check 'the handover answer is no agent.message' test "$(events | jq -s --arg a "$answer" 'any(.[]; .type == "agent.message" and .agent_id == null and .text == $a)')" = true
  check 'the handover answer is not in the saved transcript' test "$(jq -s --arg a "$answer" \
    'any(.[] | select(.type == "assistant") | .message.content[]? | select(.type == "text"); .text == $a)' <<<"$saved")" = true
}
handover_seconds() {
  events | jq -rs 'def t: sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601;
    (([.[] | select(.type == "turn.completed")] | last).time | t) - (([.[] | select(.type == "run.closing")][0]).time | t)'
}
drop_pod() { k delete pod "$(session_pod)" --wait=false >&2; }

filler() { awk 'BEGIN { for (i = 1; i <= 3800; i++) printf "line %d the quick brown fox jumps over the lazy dog\n", i }'; }
check_handover_100k() {
  local task=basalt$RANDOM context seconds
  agent handover aaso-test-claude 1 <<<'claudeSettings: {model: opus}'
  start "Keep these lines in mind and reply only OK.
$(filler)"
  turn 1 300
  send "More lines, reply only OK.
$(filler)" 2
  send "Task name: $task. Run \`sleep 600\` with the Bash tool in the foreground, then report on the task." 3
  wait_for 600 'long command' tool_used 'sleep 600'
  context=$(events | jq -s '[.[] | select(.type == "agent.usage") | .usage | .input_tokens + .cache_read_tokens + .cache_creation_tokens] | max')
  check "the context holds only $context tokens" test "$context" -ge 100000
  check 'the pod was not deleted' drop_pod
  handover "$task"
  seconds=$(handover_seconds)
  check "the handover took $seconds s" test "$seconds" -le 120
}

interrupt_one() { # think|bash number
  local task=quartz$RANDOM
  if [[ $1 == think ]]; then
    start "Task name: $task, a logic puzzle. Think very carefully and at length, without any tool: in how many ways can the integers 1..30 be split into pairs whose sums are all prime? Then give the number." "$2"
    wait_for 200 'turn' has '.type == "turn.started"'
    sleep 5
    check 'it did not stay thinking' test "$(events | jq -s 'any(.[]; .type == "turn.completed" or .type == "agent.tool_use")')" = false
  else
    start "Task name: $task. Count the files of /usr/share, then run \`sleep 600\` with the Bash tool in the foreground, then report." "$2"
    wait_for 200 'long command' tool_used 'sleep 600'
  fi
  check 'the pod was not deleted' drop_pod
  handover "$task"
  echo "run $2 ($1): the handover took $(handover_seconds) s"
}
check_interrupt() { # model think|bash: three runs side by side
  local i pid pids=() failed=0
  agent interrupt aaso-test-claude 3 <<<"claudeSettings: {model: $1}"
  for i in 1 2 3; do
    interrupt_one "$2" "$i" &
    pids+=($!)
  done
  for pid in "${pids[@]}"; do wait "$pid" || failed=$((failed + 1)); done
  ((failed == 0)) || exit 1 # the run that failed has said why
  n=$((n + 1))
}

# --- what the real program writes

# Every tool record of the session files is an event, and the tree of the subagents is right.
check_subagents() {
  local model word
  for model in sonnet opus; do
    word=NESTED$RANDOM
    agent "sub-$model" aaso-test-claude 1 <<<"claudeSettings: {model: $model}"
    start "Use the Agent tool to start a subagent. That subagent must itself use the Agent tool to start a second subagent, which replies with exactly $word. Then run \`sleep 90\` with the Bash tool in the foreground and reply done." "$model"
    wait_for 600 "$model: sleep" tool_used 'sleep 90'
    in_agent 'cat /home/agent/.claude/projects/*/*.jsonl /home/agent/.claude/projects/*/*/subagents/*.jsonl' |
      jq -r 'select(.type == "assistant" or .type == "user") | .message.content | arrays | .[] | .id // .tool_use_id // empty' |
      sort -u >"$tmp/$case.files"
    events | jq -r '.tool_use_id // empty' | sort -u >"$tmp/$case.events"
    check "$model: no records read from the files" test -s "$tmp/$case.files"
    check "$model: a tool record of the files is not in the events" test -z "$(comm -23 "$tmp/$case.files" "$tmp/$case.events")"
    check "$model: no nested subagent with a parent" has '.type == "subagent.started" and .parent_agent_id != null'
    check "$model: no nested answer" has ".agent_id != null and .type == \"agent.message\" and (.text | contains(\"$word\"))"
  done
}

# Outputs up to the documented limits.
check_big_output() {
  tools_server
  agent big aaso-test-claude 1 <<<$'claudeSettings: {model: sonnet}\nmcpServerRefs: [{name: aaso-test-tools}]'
  start 'Run these steps in order, each as its own tool call, exactly as written, without summing up in between, and reply done at the end.
1. Bash: head -c 200000 /dev/zero | tr "\0" a
2. Bash: head -c 2000000 /dev/zero | tr "\0" b
3. Bash: head -c 20000 /dev/zero | tr "\0" c; false
4. The MCP tool big of aaso-test-tools, then its tool blocks, then its tool image, each once. Do not read any file a result names, whatever the result says.
5. Bash: yes eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee | head -n 2500 >big.txt
6. Read big.txt
7. Grep for eee in big.txt with output_mode content
8. A subagent (Agent tool) that runs with Bash: head -c 100000 /dev/zero | tr "\0" f
9. Bash in the background (run_in_background): head -c 100000 /dev/zero | tr "\0" g; sleep 5 . Then read its output.'
  # Step 9 ends a turn before its output is read: wait for the answer that says done.
  wait_for 900 'answer done' has '.type == "turn.completed" and (.text | test("^\\W*done"; "i"))'
  events >"$tmp/$case.events"
  jq -r 'select(.type == "agent.tool_result") | [.name, (.agent_id // "main"), (.text | length), (.truncated // false), (.bytes // "")] | @tsv' "$tmp/$case.events"
  # shellcheck disable=SC2329 # run by check
  is() { jq -es "$1" "$tmp/$case.events" >/dev/null; } # jq program over all events
  # A failed command's result starts with "Exit code 1".
  # shellcheck disable=SC2329
  result() { # letter, test of the list
    is "[.[] | select(.type == \"agent.tool_result\" and (.text | startswith(\"$1$1$1$1$1$1$1$1\") or startswith(\"Exit code 1\\n$1$1$1$1\")))] | $2"
  }
  mcp() { echo "[.[] | select(.type == \"agent.tool_result\" and .name == \"mcp__aaso-test-tools__$1\")]"; }
  check '200 KB of Bash is not whole' result a 'map(.text | length) | max >= 200000'
  check '2 MB of Bash is not cut or does not say so' result b 'any(.truncated == true and .bytes >= 2000000)'
  check 'a failed command keeps less than 9000 characters' result c 'map(.text | length) | max >= 9000'
  check 'an MCP answer of 100 KB is not whole' result d 'map(.text | length) | max >= 100000'
  check 'two MCP text blocks over the token limit are not whole, as the JSON of the blocks' \
    is "$(mcp blocks) | any(.truncated != true and ((.text | fromjson? // []) | map(.text)) == [(\"h\" * 60000), (\"i\" * 60000)])"
  # Documented limit (docs/api.md): with an image beside the text Claude Code itself may cut.
  check 'an MCP answer with an image lost what Claude Code gave' \
    is "$(mcp image) | any((.text | length) >= 90000 and (.text | startswith(\"jjjjjjjj\")))"
  # Read gives only the first part of a large file: what it got must be whole.
  check 'a large Read is cut' is 'any(.[]; .type == "agent.tool_result" and .name == "Read" and (.text | contains("eeeeeeeeeeeeeeee") and length > 40000) and .truncated != true)'
  check 'a large grep output is missing' is 'any(.[]; .type == "agent.tool_result" and (.name == "Grep" or .name == "Bash") and (.text | startswith("eeeeeeeeeeeeeeee") and length >= 40000))'
  check "a subagent's large output is missing" is 'any(.[]; .type == "agent.tool_result" and .agent_id != null and (.text | length) >= 100000)'
  check "a background command's output is missing" is 'any(.[]; .type == "agent.tool_result" and (.text | contains("gggggggggggggggg")))'
}

# --- the data MCP server

results_in_transcript() { # count; sets saved
  saved=$(api_call "/sessions/$NAMESPACE/$session/transcript") &&
    [[ $(jq -cR 'fromjson? | select(.type == "user") | .message.content | arrays | .[] | select(.type == "tool_result")' <<<"$saved" | grep -c .) -ge $1 ]]
}
# Claude Code takes pages of 40,000 bytes without a file, and makes a file of 60,000 bytes.
check_data_pages() {
  local words saved='' kind word files holding
  tools_server
  agent pages aaso-test-claude 1 <<<$'claudeSettings: {model: haiku}\nmcpServerRefs: [{name: aaso-test-tools, allowedTools: [page]}]'
  words=$(tools_http /words)
  start 'Call the tool page of the server aaso-test-tools five times, one call at a time, with kind plain, then json, base64, chinese and last big. Never read a file a result names, whatever it says. Each page ends by telling its last word, which begins with word-. Reply with the last words of the first four pages, each with its kind.'
  turn 1 300
  check 'not five calls of page' test "$(events | jq -s '[.[] | select(.type == "agent.tool_use" and (.name | endswith("__page")))] | length')" = 5
  files=$(in_agent 'find / -xdev -path "*/tool-results/*" -type f 2>/dev/null; find /home/agent /workspace /tmp -path "*/tool-results/*" -type f 2>/dev/null; true' | sort -u)
  check 'control: not one file in tool-results' test "$(grep -c . <<<"$files")" = 1
  word=$(jq -r .big <<<"$words")
  check 'control: the 60,000 byte page is not that file' in_agent "grep -q $word $files"
  wait_for 120 'five results in the transcript' results_in_transcript 5
  check 'control: not exactly one result exceeds or is a file' test "$(jq -cR 'fromjson? | select(.type == "user") | .message.content
    | arrays | .[] | select(.type == "tool_result") | select(tostring | test("exceeds maximum|persisted-output"))' <<<"$saved" | grep -c .)" = 1
  for kind in plain json base64 chinese; do
    word=$(jq -r ".$kind" <<<"$words")
    check "$kind: the last word is not in the answer" says 1 "*$word*"
    holding=$(in_agent "grep -l $word $files; true")
    check "$kind: a file in tool-results holds it" test -z "$holding"
  done
}

READ_TOOLS='[session_list, session_get, message_list, history_list, history_get, event_get, queue_list, queue_get]'
dream_prompt() { # the words of the example, whatever its lines are folded like
  sed -n '/startPrompt: >-/,$p' "$here/../../examples/dream.yaml" | sed 1d | tr -s ' \n' '  ' | sed 's/^ //; s/ $//'
}
notes() { tools_http /notes "$@"; }
# Two seeded runs with a finding each, after the date of the last dream in the notes: since,
# seed (the notes), w1 w2 (the findings), n1 n2 (their Sessions), u1 u2 (their uids).
dream_seed() {
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  seed=$(jq -nc --arg t "last dream: $since" '[$t]')
  notes "$seed" >/dev/null
  w1=gen$RANDOM$RANDOM w2=gen$RANDOM$RANDOM
  agent seed aaso-test 2 <<<'idleTimeout: 20s'
  start "demandseed $w1" seed1
  n1=$session
  wait_for 200 'first seeded run in the history' entry idle
  u1=$(jq -r .uid <<<"$found")
  start "demandseed $w2" seed2
  n2=$session
  wait_for 200 'second seeded run in the history' entry idle
  u2=$(jq -r .uid <<<"$found")
}
dreamer() {
  agent dream aaso-test-claude 1 <<<"claudeSettings: {model: sonnet}
mcpServerRefs:
  - {name: aaso-test-data, allowedTools: $READ_TOOLS}
  - {name: aaso-test-tools, allowedTools: [notes_read, notes_add]}"
  check 'historyHours of the pool was not set' k patch sessionpool "$pool" --type=merge -p '{"spec":{"historyHours":0}}'
  sleep 3 # the operator reads pools from its cache
}
# What a dream has to have done: read the seeded runs since the old date and noted what it found.
dream_findings() {
  local all last
  all=$(notes)
  jq . <<<"$all"
  events >"$tmp/$case.events"
  check 'the dream does not list since the old date' test "$(jq -r 'select(.type == "agent.tool_use" and (.name | endswith("__history_list"))) | .input.since // empty' "$tmp/$case.events" | head -1)" = "$since"
  check 'it did not read both seeded runs' test "$(jq -r 'select(.type == "agent.tool_use" and (.name | endswith("__history_get"))) | .input.uid' "$tmp/$case.events" |
    sort -u | grep -c -x -F -e "$u1" -e "$u2")" = 2
  check 'a finding is not in the notes' grep -q "$w1" <<<"$all"
  check 'a finding is not in the notes' grep -q "$w2" <<<"$all"
  check 'the first source is missing' grep -q -e "$n1" -e "$u1" <<<"$all"
  check 'the second source is missing' grep -q -e "$n2" -e "$u2" <<<"$all"
  check 'no event id in the sources' grep -q -E '1\.[0-9]+' <<<"$all"
  last=$(jq -r '.[-1]' <<<"$all" | grep -o '[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}T[0-9:]\{8\}' | tail -1)
  check "the last note has no newer date: $last" test "${last:-0}" \> "${since%Z}"
}
no_pod_of() { session_gone && pods_over; } # a deleted Session still works until its pod is gone
check_data_dream() {
  local since seed w1 w2 n1 n2 u1 u2 prompt all got id
  data_server
  tools_server
  dream_seed
  prompt=$(dream_prompt)
  dreamer

  start "$prompt" half
  wait_for 300 'run that is read' tool_used history_get
  check 'the interrupt was refused' api_call "/sessions/$NAMESPACE/$session/interrupt" -X POST -o /dev/null
  wait_for 60 'end of the turn' has '.type == "turn.completed" or .type == "turn.failed" or .type == "turn.interrupted"'
  sleep 15
  all=$(notes)
  check "a dream stopped half way does not leave the old date: $(jq -c . <<<"$all")" test \
    "$(jq -r '"\([.[] | select(test("last dream"; "i"))] | length) \(.[0])"' <<<"$all")" = "1 last dream: $since"
  # Its closing may still write to the notes: they are set only when it cannot any more.
  check 'the Session was not deleted' k delete session "$session" --wait=false
  wait_for 300 'end of the first dream' no_pod_of
  notes "$seed" >/dev/null

  start "$prompt" full
  turn 1 900
  dream_findings
  got=$(message full pool "$pool" "$prompt")
  id=$(jq -r '"\(.duplicate) \(.session)"' <<<"$got")
  check "the same id again is no duplicate: $id" test "$id" = "true $session"
}

# --- events and the clock

WEBHOOK=''
send_event() { # path kind body; prints the id of the trigger entry
  local header
  if [[ $2 == grafana ]]; then
    header="Authorization: Bearer $hook_secret"
  else
    header="X-Hub-Signature-256: sha256=$(printf %s "$3" | openssl dgst -sha256 -hmac "$hook_secret" -r | cut -d' ' -f1)"
  fi
  curl -fsS --max-time 15 -H @<(printf '%s\n' "$header") -H "X-GitHub-Event: $2" -H "X-GitHub-Delivery: $run-$RANDOM" \
    --data-raw "$3" "$WEBHOOK/hooks/$1" | jq -er .trigger
}
trigger_field() { api_call "/triggers/$1" | jq -r "$2"; } # id jq
took_run() { session=$(api_call "/triggers/$1" | jq -er 'select((.sessionUid // "") != "" and .run != 0) | .session'); }
entry_to_history() { # label trigger-id words
  local uid number
  read -r uid number <<<"$(trigger_field "$2" '"\(.sessionUid) \(.run)"')"
  check "$1: its entry does not lead to the history that holds the answer" grep -qiF -- "$3" \
    <<<"$(curl -fsS --max-time 30 "$API/history/$uid/$number?view=full" | jq -r '.events[] | select(.type == "turn.completed") | .text')"
}
hook() { # name path; stdin: the rest of the spec
  apply <<YAML || fail "the Webhook $1 was not applied"
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata: {name: $1, labels: {aaso-test: "true"}}
spec:
  poolRef: $pool
  path: $1
$(sed 's/^/  /')
YAML
  check "the Webhook $1 is not accepted" k wait --for=condition=Accepted "webhook/$1" --timeout=120s
}
check_tr_model() {
  local title alert service e1 e2 e3 first second
  service=$(service_of webhook)
  check 'the release has no webhook' test -n "$service"
  forward "$service" "$(op get svc "$service" -o jsonpath='{.spec.ports[0].port}')"
  WEBHOOK=$FORWARDED
  hook_secret=$(openssl rand -hex 32)
  printf %s "$hook_secret" | k create secret generic aaso-test-hook --from-file=secret=/dev/stdin --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'the hook secret was not applied'
  agent events aaso-test-claude 2 <<<$'claudeSettings: {model: haiku}\nidleTimeout: 90s'
  hook aaso-test-github <<'YAML'
auth: {hmac: {secretKeyRef: {name: aaso-test-hook, key: secret}}}
filter: >-
  header["x-github-event"] == "issues" && body.action == "opened"
  || header["x-github-event"] == "issue_comment" && body.action == "created"
reuse: true
startPrompt: |
  An issue was opened. Reply with its title, word for word, and nothing else. Do not use any tool.
  Title: {{ .body.issue.title }}
followupPrompt: |
  A comment was added to that issue: {{ .body.comment.body }}
  Reply with the title of the issue I gave you before, word for word, and nothing else. Do not use any tool.
YAML
  hook aaso-test-grafana <<'YAML'
auth: {token: {secretKeyRef: {name: aaso-test-hook, key: secret}}}
filter: body.status == "firing"
startPrompt: |
  An alert fired. Reply with its title, word for word, and nothing else. Do not use any tool.
  Title: {{ .body.title }}
YAML
  title="kiwi$RANDOM broke the build" alert=AasoLatency$RANDOM
  issue=$(jq -nc --arg t "$title" '{action:"opened",issue:{number:7,title:$t},repository:{full_name:"example/demo"}}')
  wait_for 90 'accepted issue' send_issue
  wait_for 300 'run of the issue' took_run "$e1"
  turn 1 300
  check 'the answer does not name the title' grep -qiF -- "$title" <<<"$(answer 1)"
  first=$session
  e2=$(send_event aaso-test-github issue_comment "$(jq -c '.action = "created" | .comment = {body:"any news?"}' <<<"$issue")") ||
    fail 'the comment was not taken'
  check 'the comment did not join with reuse' test "$(trigger_field "$e2" '"\(.outcome) \(.session)"')" = "sent $first"
  turn 2 240
  check 'the second answer does not name the title' grep -qiF -- "$title" <<<"$(answer 2)"
  e3=$(send_event aaso-test-grafana grafana "$(jq -nc --arg t "$alert" '{status:"firing",title:$t}')") || fail 'the alert was not taken'
  wait_for 300 'run of the alert' took_run "$e3"
  second=$session
  check 'the alert went to the Session of the issue' test "$second" != "$first"
  turn 1 300
  check 'the answer does not name the alert' grep -qiF -- "$alert" <<<"$(answer 1)"
  check 'not one turn of the alert' test "$(events | jq -s '[.[] | select(.type == "turn.completed")] | length')" = 1
  for session in "$first" "$second"; do
    wait_for 400 'end of the Session' session_gone
    wait_for 90 'idle run in the history' entry idle
    check 'the Session took more than one run' test "$(jq -r .run <<<"$found")" = 1
  done
  session=$first
  check 'not two turns of the issue' test "$(events | jq -s '[.[] | select(.type == "turn.completed")] | length')" = 2
  entry_to_history issue "$e1" "$title"
  entry_to_history comment "$e2" "$title"
  entry_to_history alert "$e3" "$alert"
}
send_issue() { e1=$(send_event aaso-test-github issues "$issue"); }

dream_entries() { api_call "/triggers?namespace=$NAMESPACE&kind=schedule&name=aaso-test-dream" | jq -ec 'select(.triggers != []) | .triggers'; }
# The dream of examples/dream.yaml, its time set to the next minutes; the data MCP server of the
# release stands in for sessions-data, tools.py for notes.
check_tr_dream() {
  local since seed w1 w2 n1 n2 u1 u2 at cron prompt entries
  data_server
  tools_server
  dream_seed
  prompt=$(dream_prompt)
  dreamer
  at=$((($(date +%s) / 60 + 3) * 60))
  cron=$(jq -nr --argjson t "$at" '$t | gmtime | "\(.[4]) \(.[3]) * * *"')
  apply <<YAML || fail 'the Schedule was not applied'
apiVersion: any-agents.io/v1alpha1
kind: Schedule
metadata: {name: aaso-test-dream, labels: {aaso-test: "true"}}
spec:
  poolRef: $pool
  schedule: "$cron"
  startPrompt: $(jq -nc --arg p "$prompt" '$p')
YAML
  wait_for 300 'run of the Schedule at its time' dream_entries
  entries=$(dream_entries)
  check 'not one run, started' test "$(jq -r '[.[].outcome] | join(" ")' <<<"$entries")" = started
  check 'not at its time' test "$(jq -r '.[0].trigger.at | sub("\\.[0-9]+"; "") | fromdateiso8601' <<<"$entries")" = "$at"
  wait_for 300 'run of the entry' took_run "$(jq -r '.[0].id' <<<"$entries")"
  turn 1 900
  dream_findings
}
