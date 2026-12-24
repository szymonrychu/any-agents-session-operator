# shellcheck shell=bash
# shellcheck disable=SC2153,SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The traffic of the failure cases (case-ha-fail.sh) and what judges it. Three sides:
# - in a session pod the script of the prompt "ha <what> ...",
# - in the pod aaso-test-ha-traffic, run as "case-ha.sh traffic": messages, webhook events and calls
#   of the data MCP server, one JSON record a line on stdout,
# - in run.sh the checks, which print one line for each thing that is wrong.

if [[ -n ${transcript:-} ]]; then
  read -r _ what tag <<<"$line"
  if [[ $what == hold ]]; then
    while :; do sleep 1; done # a turn that only the end of the pod ends
  fi
  if [[ $what == main ]]; then
    # Calls a tool through the MCP gateway every second, one line each: ok or bad.
    (
      read -r url auth < <(jq -r '.mcpServers["aaso-test-mcp"] | "\(.url) \(.headers.Authorization)"' "$mcp")
      while :; do
        got=$(jq -nc '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:"echo",arguments:{text:"ha"}}}' |
          curl -sS --max-time 10 -H "Authorization: $auth" -H 'Content-Type: application/json' \
            -H 'Accept: application/json, text/event-stream' -d @- "$url" | jq -r '.result.content[0].text')
        if [[ $got == 'mcp-server got ha' ]]; then echo ok; else echo bad; fi
        sleep 1
      done
    ) >/tmp/aaso-gw.log 2>/dev/null &
  fi
  if [[ $what == gate ]]; then
    until [[ -e /tmp/go ]]; do sleep 1; done
    answer "gated $tag"
  else
    answer "$text"
  fi
  while prompt; do answer "$text"; done

elif [[ ${BASH_SOURCE[0]} == "$0" && ${1:-} == traffic ]]; then
  cd /tmp || exit 1
  # An id is taken once: the same one is sent until it is answered, so it must count once.
  msg() { # s|p, number
    local body out code tries=0 at token=$TOKEN field=session to=$SESSION end=$((SECONDS + 600))
    [[ $1 == s ]] || { token=$CHURN_TOKEN field=pool to=$CHURN_POOL; }
    body=$(jq -nc --arg id "$TAG-$1-$2" --arg ns "$NAMESPACE" --arg f "$field" --arg to "$to" --arg t "ha say $1-$2." \
      '{id: $id, namespace: $ns, text: $t} + {($f): $to}')
    at=$(date +%s)
    while :; do
      tries=$((tries + 1))
      out=$(curl -sS --max-time 15 -H "Authorization: Bearer $token" -d "$body" -w '\n%{http_code}' "$API/messages") || out=$'\n000'
      code=${out##*$'\n'}
      [[ $code != 2?? && $code != 40[0-79] ]] || break
      ((SECONDS < end)) || break
      sleep 2
    done
    [[ $1 != s || $code != 202 ]] || echo "$2" >>accepted
    jq -nc --arg k "$1" --argjson n "$2" --arg c "$code" --argjson tries "$tries" --argjson at "$at" \
      --arg id "$(jq -r '.trigger // empty' <<<"${out%$'\n'*}" 2>/dev/null)" \
      '{k: "msg", t: $k, n: $n, code: $c, tries: $tries, at: $at, id: $id}'
  }
  # Sent once, as GitHub does: only an accepted one is owed.
  hook() { # number, url, more of curl; above 200000 the event is always large
    local out at
    at=$(date +%s)
    out=$({
      printf '{"n":%s,"pad":"' "$1"
      [[ ! -e large ]] && (($1 <= 200000)) || cat pad
      printf '"}'
    } | curl -sS --max-time 30 "${@:3}" -H "Authorization: Bearer $HOOK_TOKEN" --data-binary @- -w '\n%{http_code}' "$2") || out=$'\n000'
    jq -nc --argjson n "$1" --arg c "${out##*$'\n'}" --argjson at "$at" --argjson till "$(date +%s)" \
      --arg id "$(jq -r '.trigger // empty' <<<"${out%$'\n'*}" 2>/dev/null)" '{k: "hook", n: $n, code: $c, at: $at, till: $till, id: $id}'
  }
  probe() { # the data MCP server
    local ok=false
    curl -sS --max-time 10 -H "Authorization: Bearer $MCP_TOKEN" -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' "$MCP_URL" |
      sed 's/^data: //' | jq -es 'any(.[]; .result.tools | length > 0)' >/dev/null && ok=true
    echo "{\"k\":\"mcp\",\"ok\":$ok}"
  }
  # The data of every complete event, also over a restart of the API.
  follow() {
    local field id='' data='' last=''
    while :; do
      while IFS= read -r field; do
        case $field in
          'id: '*) id=${field#id: } ;;
          'data: '*) data=${field#data: } ;;
          '')
            [[ -z $data ]] || { printf '%s\n' "$data" >>stream; last=$id; }
            data=
            ;;
        esac
      done < <(curl -sN -H "Authorization: Bearer $TOKEN" ${last:+-H "Last-Event-ID: $last"} \
        "$API/events?namespace=$NAMESPACE&session=$SESSION" 2>/dev/null)
      data=
      sleep 1
    done
  }
  head -c 4194304 /dev/zero | tr '\0' a >pad
  : >stream
  : >accepted
  follow &
  follower=$!
  jobs_=()
  n=0 direct=0
  while [[ ! -e stop ]]; do
    n=$((n + 1))
    if ((n % 2)); then hook "$n" "$HOOK_URL" & else msg s "$n" & fi
    jobs_+=($!)
    # The file direct names one copy of the webhook: it gets events that take 14 s to arrive.
    if url=$(cat direct 2>/dev/null) && [[ -n $url ]]; then
      direct=$((direct + 1))
      hook $((200000 + direct)) "$url" --limit-rate 300k &
      jobs_+=($!)
    fi
    probe &
    jobs_+=($!)
    ((n % 15 != 1)) || { msg p "$n" & jobs_+=($!); }
    if [[ -e burst ]]; then
      rm burst
      for i in 1 2 3 4 5 6 7 8; do msg p $((100000 + i)) & jobs_+=($!); done
    fi
    sleep 1
  done
  wait "${jobs_[@]}"
  # After an outage the Session types its backlog for a while: the stream is read until it has all.
  end=$((SECONDS + 240))
  until jq -es --slurpfile want accepted '$want - [.[] | select(.type == "user.message") | .text |
    scan("say s-([0-9]+)[.]") | .[0] | tonumber] == []' stream >/dev/null 2>&1 || ((SECONDS >= end)); do
    sleep 2
  done
  sleep 10 # for one that comes twice
  kill "$follower"
  jq -sc '{k: "stream", gaps: ([.[] | select(.type == "gap")] | length),
    got: [.[] | select(.type == "user.message") | .text | scan("say s-([0-9]+)[.]") | .[0] | tonumber]}' stream
  echo '{"k":"done"}'
  sleep infinity

else
  # --- checks: files of JSON lines in, one line for each thing that is wrong out

  # Each of the wanted numbers is in one event of the type, none is in two.
  ha_once() { # s|h|p, event type, wanted numbers file, events file
    jq -rn --arg p "$1" --arg type "$2" --slurpfile want "$3" --slurpfile ev "$4" '
      ([$ev[] | select(.type == $type) | .text | scan("say " + $p + "-([0-9]+)[.]") | .[0]]
        | group_by(.) | map({key: .[0], value: length}) | from_entries) as $c
      | (if ($want | length) == 0 then "nothing was expected of \($p)" else empty end),
        ($want[] | select($c[tostring] == null) | "lost \($p)-\(.): no \($type)"),
        ($c | to_entries[] | select(.value > 1) | "doubled \($p)-\(.key): \(.value) times \($type)")'
  }

  # The records of the traffic pod. strict: no request may fail at all.
  ha_records() { # strict(0|1) from to (the disturbance, seconds) records
    jq -rs --argjson strict "$1" --argjson from "$2" --argjson to "$3" '
      def few(what; least): length | select(. < least) | "only \(.) \(what), not \(least)";
      map(select(.k == "msg")) as $m | map(select(.k == "hook")) as $h | map(select(.k == "mcp")) as $p
      | [.[] | select(.k == "stream")] as $s
      | ($m | map(select(.t == "s" and .code == "202"))) as $ms
      | (if any(.[]; .k == "done") | not then "the traffic did not end" else empty end),
        ($ms | few("session messages accepted"; 40)),
        ($m | map(select(.t == "p" and .code == "202")) | few("pool messages accepted"; 6)),
        ($h | map(select(.code == "202")) | few("webhook events accepted"; 40)),
        ($p | map(select(.ok)) | few("answers of the data MCP server"; 60)),
        ($m + $h | map(select(.at >= $from and .at <= $to)) | few("sends during the disturbance"; 5)),
        ($m[] | select(.code != "202") | "\(.t)-\(.n) was answered \(.code) after \(.tries) tries"),
        (select($strict == 1)
          | ($m[] | select(.tries != 1) | "\(.t)-\(.n) took \(.tries) tries"),
            ($h[] | select(.code != "202") | "h-\(.n) was answered \(.code)"),
            ($p | map(select(.ok | not)) | length | select(. > 0) | "\(.) calls of the data MCP server failed")),
        (if ($s | length) != 1 then "no record of the stream"
         else ($s[0].got | group_by(.) | map({key: (.[0] | tostring), value: length}) | from_entries) as $c
           | (select($s[0].gaps > 0) | "the stream has \($s[0].gaps) gaps"),
             ($ms[] | select($c[.n | tostring] != 1) | "the stream has s-\(.n) \($c[.n | tostring] // 0) times")
         end)' "$4"
  }

  # One event sent to the copy itself was taken, and one was on its way when its container ended.
  ha_under_way() { # the time it ended, records
    jq -es --argjson t "$1" 'map(select(.k == "hook" and .n > 200000))
      | any(.[]; .code == "202") and any(.[]; .at < $t and .till >= $t)' "$2" >/dev/null
  }

  # The accepted webhook events are in the trigger log and went to one Session.
  ha_hooks() { # records, entries
    jq -rn --slurpfile r "$1" --slurpfile e "$2" '
      ($e | map({key: .id, value: .}) | from_entries) as $log
      | ($r[] | select(.k == "hook" and .code == "202") | $log[.id] as $x
          | select($x == null or ($x.outcome != "started" and $x.outcome != "sent"))
          | "h-\(.n) is in the log as \($x.outcome // "nothing") \($x.reason // "")"),
        ([$e[].session | select(. != "")] | unique | select(length != 1) | "the Webhook has \(length) Sessions")'
  }

  # A run every minute, each once, up to the end; what was taken reached the Session.
  ha_schedule() { # strict(0|1), the time the traffic stopped, entries, events of its Session
    jq -rn --argjson strict "$1" --argjson stopped "$2" --slurpfile e "$3" --slurpfile ev "$4" '
      ($e | map(.trigger.at | sub("[.][0-9]+"; "") | fromdateiso8601) | sort) as $at
      | ([$e[] | select(.outcome == "started" or .outcome == "sent")] | length) as $taken
      | ([$ev[] | select(.type == "user.message") | .text | scan("say scheduled")] | length) as $got
      | (if ($at | length) < 2 then "only \($at | length) runs of the Schedule, not 2" else empty end),
        (range(1; $at | length) | select($at[.] - $at[. - 1] != 60) | "a run \($at[.] - $at[. - 1])s after the one before"),
        (select(($at | length) > 0 and $at[-1] < $stopped - 90) | "the Schedule stopped \($stopped - $at[-1])s before the traffic"),
        ($e[] | select(.outcome != "started" and .outcome != "sent" and ($strict == 1 or .reason != "operator_down"))
          | "a run of the Schedule was \(.outcome) \(.reason)"),
        (select($taken == 0 or $got != $taken) | "\($taken) runs were taken and \($got) prompts arrived")'
  }

  # The gateway loop of the main Session.
  ha_gateway() { # strict(0|1), log
    local ok bad
    ok=$(grep -c '^ok$' "$2" || true) bad=$(grep -c '^bad$' "$2" || true)
    ((ok >= 60)) || echo "only $ok calls through the MCP gateway, not 60"
    (($1 == 0 || bad == 0)) || echo "$bad calls through the MCP gateway failed"
  }

  # Every pod of the operator is a new one that never restarted.
  ha_replaced() { # pods before, pods after (kubectl get -o json)
    jq -rn --slurpfile a "$1" --slurpfile b "$2" '
      [$a[0].items[].metadata.uid] as $old | [$b[0].items[] | select(.metadata.deletionTimestamp == null)] as $new
      | ($new[] | select(.metadata.uid as $u | $old | index($u)) | "\(.metadata.name) was not replaced"),
        ($new[] | select([.status.containerStatuses[]?.restartCount] | add > 0) | "\(.metadata.name) restarted"),
        (("controller", "api", "mcp-gateway", "webhook") as $c
          | [$new[] | select(.metadata.labels["app.kubernetes.io/component"] == $c)] | length
          | select(. < 2) | "\(.) new copies of \($c)")'
  }

  # Each of the three leases is held by a pod that runs.
  ha_held() { # pods, leases (kubectl get -o json)
    jq -rn --slurpfile p "$1" --slurpfile l "$2" '
      [$p[0].items[] | select(.metadata.deletionTimestamp == null) | .metadata.name] as $pods
      | (select(($l[0].items | length) != 3) | "\($l[0].items | length) leases, not 3"),
        ($l[0].items[] | (.spec.holderIdentity // "" | split("_")[0] // "") as $h
          | select($pods | index($h) | not) | "the lease \(.metadata.name) is held by \($h | tojson)")'
  }

  # Every Session has its runs from 1 on in the history, one row each.
  ha_rows() { # uids (JSON strings), runs of the history
    jq -rn --slurpfile u "$1" --slurpfile r "$2" '
      (select(($u | length) == 0) | "no Session to look for"),
      ($u[] as $x | [$r[] | select(.uid == $x) | .run] | sort
        | select(length == 0 or . != [range(1; length + 1)]) | "\($x) has the runs \(.) in the history")'
  }
fi
