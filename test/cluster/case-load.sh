# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The history under load and at its end: history-load, history-expiry. In the session pod this is
# the script of the prompt "load large <n>": n tool results of 700 kB. run.sh sources it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ _ a <<<"$line"
  big=$(head -c 700000 /dev/zero | tr '\0' a)
  for ((i = 1; i <= a; i++)); do
    printf '{"type":"assistant","message":{"id":"msg_l%d","role":"assistant","model":"stand-in","content":[{"type":"tool_use","id":"toolu_l%d","name":"Bash","input":{"command":"aaso"}}]}}\n' "$i" "$i"
    printf '{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_l%d","content":"%s"}]}}\n' "$i" "$big"
  done >>"$transcript"
  answer "made $a"
else
  # The copies of a component of the release, with their restarts.
  component_pods() { op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=$1" -o json; }
  copies() { component_pods "$1" | jq -c '[.items[] | [.metadata.uid, ([.status.containerStatuses[]?.restartCount] | add)]] | sort'; }
  memory_of() { # node pod: the working set in bytes, as the kubelet reports it
    kubectl --request-timeout=30s get --raw "/api/v1/nodes/$1/proxy/stats/summary" |
      jq -r --arg ns "$OPERATOR_NAMESPACE" --arg p "$2" \
        '.pods[] | select(.podRef.namespace == $ns and .podRef.name == $p) | .containers[] | .memory.workingSetBytes'
  }
  sample() { # component: the memory of its copies every other second, until the case ends
    local pods
    pods=$(component_pods "$1" | jq -r '.items[] | "\(.spec.nodeName) \(.metadata.name)"')
    (while :; do
      while read -r node pod; do memory_of "$node" "$pod" </dev/null || true; done <<<"$pods"
      sleep 2
    done) >"$tmp/$case.memory" 2>/dev/null &
    sampler=$!
    trap 'kill "$sampler" 2>/dev/null' EXIT
  }
  peak_below() { # component: the highest sample is below its memory limit
    local peak limit
    kill "$sampler"
    limit=$(component_pods "$1" | jq -r '.items[0].spec.containers[0].resources.limits.memory |
      capture("^(?<n>[0-9]+)(?<u>[MG])i$") | (.n | tonumber) * (if .u == "G" then 1024 else 1 end)')
    peak=$(jq -s 'max // 0 | . / 1048576 | floor' "$tmp/$case.memory")
    echo "$case: peak working set of a $1 copy: $peak MiB of $limit" >&2
    check 'no memory sample (nodes/proxy)' test "$peak" -gt 0
    check "the $1 reached its memory limit: $peak MiB of $limit" test "$peak" -lt "$limit"
  }

  # --- history-load

  LOAD_RESULTS=150 LOAD_SECONDS=180
  large_listed() { # uid: run 1 is in the history with all its results
    run_events "$1" 1 short | jq -se "[.[] | select(.type == \"agent.tool_result\")] | length >= $LOAD_RESULTS" >/dev/null
  }
  case_history_load() {
    local x uid before out address sessions=() uids=() tokens=()
    for x in a b; do # two pools: a pool's token may hold 16 streams
      own_agent "load-$x" aaso-test <<<'idleTimeout: 1h'
      k patch agent "$pool" --type=merge -p '{"spec":{"harness":{"resources":{"limits":{"memory":"1Gi"}}}}}' >&2 ||
        fail 'the memory was not changed'
      start "load large $LOAD_RESULTS"
      wait_for 30 'uid of the Session' uid_of "$session"
      turn 1 600
      # The run ends, and is in the history; the Session lives on for the streams.
      check 'the pod was not deleted' k delete pod -l "any-agents.io/session=$session" --wait=false
      wait_for 240 'second run' session_is '.run == 2 and .phase == "Running"'
      wait_for 600 'the large run in the history' large_listed "$uid"
      sessions+=("$session") uids+=("$uid") tokens+=("$(token_of)")
    done
    py_pod aaso-test-load
    # shellcheck disable=SC2086 # a list of labels
    check 'the pod was not labelled' k label pod aaso-test-load $READER_LABELS
    address=$(api_pod_ip) # one copy: all the load is its own
    before=$(copies api)
    wait_for 90 'answer of the API to the load pod' k exec aaso-test-load -- \
      python3 -c "import urllib.request; urllib.request.urlopen('http://$address:8080/v1/history?limit=1', timeout=5)"
    sample api
    # The tokens go over stdin: in no argument, file or variable of the pod.
    out=$(printf '%s\n' "${tokens[@]}" | kubectl -n "$NAMESPACE" exec -i aaso-test-load -- python3 -B /aaso-test/load.py \
      "http://$address:8080" "$NAMESPACE" "$LOAD_SECONDS" "${uids[0]}" "${sessions[0]}" "${uids[1]}" "${sessions[1]}") ||
      fail 'the load did not finish'
    echo "$case: $out" >&2
    # Each result is a tool_use and a tool_result.
    check 'the readers in full: a request failed, or a run was not read whole' jq -e --argjson n $((2 * LOAD_RESULTS)) \
      '.readers | .failed == 0 and .done >= 8 and ([.events[] | length] == [1, 1]) and all(.events[][]; . >= $n)' <<<"$out"
    check 'the streams: one failed, or a Session was not read whole' jq -e --argjson n $((2 * LOAD_RESULTS)) \
      '.streams | .failed == 0 and .done >= 32 and ([.events[] | length] == [1, 1]) and all(.events[][]; . >= $n)' <<<"$out"
    check 'the API restarted' test "$(copies api)" = "$before"
    peak_below api
  }

  # --- history-expiry

  sql() { # statement, for the PostgreSQL of the throwaway cluster
    local command
    read -ra command <<<"$PSQL"
    "${command[@]}" -v ON_ERROR_STOP=1 -tA <<<"$1"
  }
  s3_keys() { # session uid: its objects, one a line, listed with the key of the test
    local out prefix="${S3_PREFIX:-}$NAMESPACE/$1/$2/"
    # The second header is the hash of an empty body, which this curl does not send itself.
    out=$(printf 'user = "%s"\n' "$S3_USER" | k exec -i aaso-test-s3 -- curl -fsS --max-time 20 -K - \
      --aws-sigv4 "aws:amz:${S3_REGION:-us-east-1}:s3" \
      -H 'x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855' \
      "$S3_URL?list-type=2&prefix=${prefix//\//%2F}") && [[ $out == *'<ListBucketResult'* ]] || return 1
    grep -o '<Key>[^<]*</Key>' <<<"$out" | sed 's/<[^>]*>//g' || true
  }
  s3_events_only() { # session uid: events of run 1 and nothing else
    local out
    out=$(s3_keys "$1" "$2") && [[ -n $out ]] && ! grep -qv "/$2/events/0000000001-" <<<"$out"
  }
  s3_none() { local out && out=$(s3_keys "$1" "$2") && [[ -z $out ]]; }
  run_answers() { curl -sS --max-time 30 -o /dev/null -w '%{http_code}' "$API/history/$1/1"; } # uid
  listed() { history_runs "pool=$pool" | jq -se --arg u "$1" "[.[] | select(.uid == \$u)] | length == $2" >/dev/null; } # uid count
  case_history_expiry() {
    local old old_uid kept kept_uid
    check 'history-expiry needs PSQL, S3_URL and S3_USER: see run.sh' test -n "${PSQL:-}" -a -n "${S3_URL:-}" -a -n "${S3_USER:-}"
    # The tables of the operator are in a schema of their own, aaso.
    check 'control: PSQL does not reach the table of the history' test "$(sql "SELECT to_regclass('aaso.history') IS NOT NULL")" = t
    outside_pod aaso-test-s3
    past_run "$run-expiry"
    old=$source_session old_uid=$source_uid
    start "history past $run-kept" 2
    wait_for 150 'finished run in the history' entry idle
    kept=$session kept_uid=$(jq -r .uid <<<"$found")
    wait_for 90 'end of the Sessions' gone "$old"
    wait_for 90 'end of the Sessions' gone "$kept"
    wait_for 90 'nothing but events of the finished run in S3' s3_events_only "$old" "$old_uid"
    check 'the run is not kept for 72 hours' jq -se --arg u "$old_uid" \
      'def t: sub("[.][0-9]+"; "") | fromdateiso8601; any(.[]; .uid == $u and (.eraseAt | t) - (.endedAt | t) == 72 * 3600)' \
      <<<"$(history_runs "pool=$pool")"
    check 'the end of its time was not set back' test \
      "$(sql "UPDATE aaso.history SET erase_at = now() - interval '1 second' WHERE session_uid = '$old_uid'")" = 'UPDATE 1'
    check 'after its time it is listed' listed "$old_uid" 0
    check 'after its time it is readable' test "$(run_answers "$old_uid")" = 404
    check 'control: the other run is not listed' listed "$kept_uid" 1
    check 'control: the other run is not readable' test "$(run_answers "$kept_uid")" = 200
    # The controller erases when it starts, and then every hour.
    check 'the controller was not restarted' op delete pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller"
    op rollout status deploy -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=controller" --timeout=150s \
      --request-timeout=0 >&2 || fail 'the controller did not come back'
    wait_for 180 'erasure of its objects' s3_none "$old" "$old_uid"
    check 'control: the objects of the other run are gone' s3_events_only "$kept" "$kept_uid"
  }
fi
