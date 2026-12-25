# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with claude.sh and run.sh; jq programs
# Webhooks and the end of a Session: tr-payloads, tr-background, tr-idle-race, tr-memory,
# tr-bad-image. In the session pod this is the script of the prompt "triggers <what> ..."; run.sh sources
# it for the cases.
if [[ -n ${transcript:-} ]]; then
  read -r _ what _ <<<"$line"
  if [[ $what == background ]]; then
    # A task of 90 s that the Stop hook lists, and after it no longer.
    answer started '[{"id":"bg1","type":"shell","status":"running"}]'
    (sleep 90 && stop 'done' '[]') >/dev/null 2>&1 &
  else
    answer "$text" # each prompt is its own answer
    while prompt; do answer "$text"; done
  fi
else
  PYTHON_IMAGE=${PYTHON_IMAGE:-docker.io/library/python:3.14-alpine@sha256:9d944bbbe74e157fd2489f44c5217fdf29c5edde90a11f1a99626570ae0ce193}
  # The time of an event in seconds, with its fraction.
  event_t='def t: .time | capture("^(?<s>[^.Z]+)([.](?<f>[0-9]+))?Z$") | (.s + "Z" | fromdateiso8601) + ("0." + (.f // "0") | tonumber);'

  uid_of() { uid=$(k get session "$1" -o jsonpath='{.metadata.uid}') && [[ -n $uid ]]; }
  history_runs() { # query: the runs, one a line, all pages
    local after='' page
    while :; do
      page=$(curl -fsS --max-time 30 "$API/history?namespace=$NAMESPACE&$1${after:+&after=$after}") || return 1
      jq -c '.runs[]' <<<"$page" || return 1
      after=$(jq -r '.next // "" | @uri' <<<"$page")
      [[ -n $after ]] || return 0
    done
  }
  run_events() { # uid run [view]: its events, one a line
    local after='' page
    while :; do
      page=$(curl -fsS --max-time 60 "$API/history/$1/$2?view=${3:-full}${after:+&after=$after}") || return 1
      jq -c '.events[]' <<<"$page" || return 1
      after=$(jq -r '.next // empty' <<<"$page")
      [[ -n $after ]] || return 0
    done
  }
  past_events() { # query uid: the events of all its runs
    local r runs
    runs=$(history_runs "$1" | jq -r --arg u "$2" 'select(.uid == $u) | .run' | sort -n) && [[ -n $runs ]] || return 1
    for r in $runs; do run_events "$2" "$r" || return 1; done
  }
  # Seconds from the last turn to the idle end, both by the clock of the wrapper.
  turn_to_end() { # events on stdin
    jq -se "$event_t"' first(.[] | select(.type == "run.closing" and .reason == "idle_timeout") | t) as $closed |
      $closed - last(.[] | select(.type == "turn.completed") | t | select(. <= $closed))'
  }
  turn_at() { events | jq -se "$event_t"' last(.[] | select(.type == "turn.completed") | t)'; }

  py_pod() { # name [secret whose key "secret" is HOOK_SECRET]
    local env=
    [[ -z ${2:-} ]] || env="env: [{name: HOOK_SECRET, valueFrom: {secretKeyRef: {name: $2, key: secret}}}]"
    apply <<YAML || fail "pod $1 was not applied"
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {aaso-test: "true"}}
spec:
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  volumes: [{name: scripts, configMap: {name: aaso-test-scripts}}]
  containers:
    - name: python
      image: $PYTHON_IMAGE
      command: [sleep, "3600"]
      $env
      volumeMounts: [{name: scripts, mountPath: /aaso-test}]
      resources: {requests: {cpu: 50m, memory: 64Mi}, limits: {memory: 1Gi}}
YAML
    k wait --for=condition=Ready "pod/$1" --timeout=180s >&2 || fail "pod $1 is not ready"
  }
  sender() { k exec "aaso-test-$case-send" -- python3 -B /aaso-test/sender.py "$@"; }
  reaches() { [[ $(sender send "$WEBHOOK/hooks/aaso-test-tr-none" grafana none reach) == '404 -' ]]; }
  sender_up() {
    check 'the release has no webhook' test -n "$WEBHOOK"
    openssl rand -hex 32 | tr -d '\n' | k create secret generic "aaso-test-$case-hook" --from-file=secret=/dev/stdin --dry-run=client -o json |
      jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'the webhook secret was not applied'
    py_pod "aaso-test-$case-send" "aaso-test-$case-hook"
    wait_for 90 "webhook (does the network policy admit the pod aaso-test-$case-send?)" reaches
  }
  mk_hook() { # name; stdin: the rest of the spec
    {
      cat <<YAML
apiVersion: any-agents.io/v1alpha1
kind: Webhook
metadata: {name: aaso-test-tr-$1, labels: {aaso-test: "true"}}
spec:
  poolRef: $pool
  path: aaso-test-tr-$1
YAML
      sed 's/^/  /'
    } | apply || fail "Webhook $1 was not applied"
    k wait --for=condition=Accepted "webhook/aaso-test-tr-$1" --timeout=120s >&2 || fail "Webhook $1 is not accepted"
  }
  auth_yaml() { echo "auth: {$1: {${2:+header: $2, }secretKeyRef: {name: aaso-test-$case-hook, key: secret}}}"; } # hmac|token [header]

  # --- tr-payloads

  entry_is() { api_call "/triggers/$1" | jq -e "${@:2}" >/dev/null; } # id, jq arguments
  send_event() { # hook shape login title [comment]: code, id
    read -r code id <<<"$(sender send "$WEBHOOK/hooks/aaso-test-tr-$1" "${@:2}")"
  }
  three_events() { # hook shape title: a wrong login, a filtered and a taken event; id is the last
    send_event "$1" "$2" wrong "$3"
    check "$2: a wrong login got $code" test "$code $id" = '401 -'
    send_event "$1" "$2:no" right "$3"
    check "$2: a filtered event got $code" test "$code" = 202
    check "$2: the filter did not say no" entry_is "$id" '.outcome == "filtered"'
    # The first entry of the case, by the server's clock: earlier runs left theirs in the log.
    [[ -n $since ]] || since=$(api_call "/triggers/$id" | jq -r .trigger.at)
    send_event "$1" "$2" right "$3"
    check "$2: an event got $code" test "$code" = 202
    check "$2: the event was not taken" entry_is "$id" --arg h "aaso-test-tr-$1" \
      '.outcome == "started" and .trigger.kind == "webhook" and .trigger.name == $h'
    check "$2: the entry holds a login header" entry_is "$id" \
      '(.event.headers | has("content-type")) and ([.event.headers | keys[] | select(test("authorization|token|signature"))] == [])'
  }
  answered() { # uid words: its first run ended idle and holds an answer with them
    history_runs "pool=$pool" | jq -se --arg u "$1" 'any(.[]; .uid == $u and .run == 1 and .reason == "idle")' >/dev/null &&
      run_events "$1" 1 | jq -se --arg w "$2" 'any(.[]; .type == "turn.completed" and (.text | contains($w)))' >/dev/null
  }
  leads_to_answer() { # trigger words
    wait_for 150 "Session of the trigger $1" entry_is "$1" '.sessionUid != "" and .run != 0'
    wait_for 240 "history that answers '$2'" answered "$(api_call "/triggers/$1" | jq -r .sessionUid)" "$2"
    n=$((n + 1))
  }
  outcomes() { # hook want
    local got
    got=$(api_call "/triggers?namespace=$NAMESPACE&name=aaso-test-tr-$1&since=$since" | jq -r '[.triggers[].outcome] | sort | join(" ")')
    check "the entries of $1: $got" test "$got" = "$2"
  }
  case_tr_payloads() {
    local since='' t="kiwi$RANDOM" comment="plum$RANDOM" code id github gitlab grafana custom followup big
    own_agent pay aaso-test <<<'idleTimeout: 30s'
    k patch sessionpool "$pool" --type=merge -p '{"spec":{"maxSessions":4}}' >&2 || fail 'the pool was not changed'
    sender_up
    mk_hook gh <<YAML
$(auth_yaml hmac)
filter: >-
  header["x-github-event"] == "issues" && body.action == "opened" && body.issue.labels.exists(l, l.name == "agent")
  || header["x-github-event"] == "issue_comment" && body.action == "created"
reuse: true
startPrompt: "triggers say opened {{ .body.issue.title }} milestone={{ .body.issue.milestone.title }}"
followupPrompt: "triggers say comment {{ .body.comment.body }}"
YAML
    mk_hook gl <<YAML
$(auth_yaml token X-Gitlab-Token)
filter: body.object_kind == "issue" && body.object_attributes.action == "open"
startPrompt: "triggers say opened {{ .body.object_attributes.title }}"
YAML
    mk_hook gf <<YAML
$(auth_yaml token)
filter: body.status == "firing"
startPrompt: "triggers say alert {{ .body.title }}"
YAML
    mk_hook own <<YAML
$(auth_yaml hmac X-Signature-256)
filter: body.level == 1
startPrompt: "triggers say custom {{ .body.title }}"
YAML
    three_events gh github-issue "$t-gh"
    github=$id
    wait_for 150 'Session of the issue' entry_is "$github" '.sessionUid != "" and .run != 0'
    session=$(api_call "/triggers/$github" | jq -r .session)
    turn 1
    send_event gh github-comment right "$t-gh" "$comment"
    check "github: a comment got $code" test "$code" = 202
    check 'the comment did not join the Session of the issue' entry_is "$id" --arg s "$session" '.outcome == "sent" and .session == $s'
    followup=$id
    three_events gl gitlab-issue "$t-gl"
    gitlab=$id
    three_events gf grafana "$t-gf"
    grafana=$id
    three_events own custom "$t-own"
    custom=$id
    # 26 MB is over GitHub's limit of 25 MB; 24 MB is taken and, as no alert, filtered.
    big=$(sender big "$WEBHOOK/hooks/aaso-test-tr-gf" bearer $((26 << 20)))
    check "26 MB got $big" test "$big" = '413 -'
    big=$(sender big "$WEBHOOK/hooks/aaso-test-tr-gf" bearer $((24 << 20)))
    check "control: 24 MB got $big" test "${big%% *}" = 202
    leads_to_answer "$github" "opened $t-gh milestone=<no value>"
    leads_to_answer "$followup" "comment $comment"
    leads_to_answer "$gitlab" "opened $t-gl"
    leads_to_answer "$grafana" "alert $t-gf"
    leads_to_answer "$custom" "custom $t-own"
    outcomes gh 'filtered sent started'
    outcomes gl 'filtered started'
    outcomes gf 'filtered filtered started'
    outcomes own 'filtered started'
  }

  # --- tr-background

  case_tr_background() {
    local uid at after
    own_agent bg aaso-test <<<'idleTimeout: 30s'
    start 'triggers background'
    wait_for 30 'uid of the Session' uid_of "$session"
    turn 1
    at=$SECONDS
    sleep 75
    check 'it ended while its background task ran' there "$session"
    wait_for 200 'end of the Session' gone "$session"
    after=$(past_events "pool=$pool" "$uid" | turn_to_end) || fail 'no idle end in the history'
    check "it ended ${after}s after the turn, not 90 s of work and then 30 s idle (seen $((SECONDS - at))s)" \
      jq -en "$after >= 115 and $after <= 170"
  }

  # --- tr-idle-race

  RACE_WORKERS=10
  RACE_MESSAGES=20 # each
  race_session() { # id suffix: a Session that answered; session, uid
    start "triggers say ready-$1" "$1"
    wait_for 30 'uid of the Session' uid_of "$session"
    echo "$session $uid" >>"$tmp/$case.sessions"
    turn 1
  }
  processed_or_gone() { gone "$session" || has ".type == \"turn.completed\" and (.text | contains(\"$1\"))"; } # message
  race_worker() { # number delay
    local i id at='' sent code header body r
    session=
    for ((i = 1; i <= RACE_MESSAGES; i++)); do
      id="m-$1-$i."
      if [[ -z $session ]] || gone "$session" || ! at=$(turn_at 2>/dev/null); then
        race_session "$1-$i"
        at=$(turn_at) || fail 'no turn of the new Session'
      fi
      # Made before the wait: nothing but the send is left after it.
      header=$(auth)
      body=$(jq -nc --arg id "$run-$id" --arg ns "$NAMESPACE" --arg s "$session" --arg t "triggers say $id" \
        '{id: $id, namespace: $ns, session: $s, text: $t}')
      # At the end of the Session, somewhere in the second around it. RANDOM is read here: a
      # command substitution would give the same number every time.
      r=$((RANDOM % 900))
      sleep "$(jq -n --argjson t "$at" --argjson d "$2" --argjson r "$r" '[$t + $d + ($r - 450) / 1000 - now, 0] | max')"
      sent=$(jq -n now)
      code=$(curl -sS --max-time 30 -o /dev/null -w '%{http_code}' -H @<(printf '%s\n' "$header") "$API/messages" -d "$body") || code=000
      jq -nc --arg i "$id" --arg c "$code" --argjson off "$(jq -n "$sent - $at - $2")" '{id: $i, code: $c, off: $off}' >>"$tmp/$case.sent"
      # Refused: that Session is over, the next message aims at the end of another.
      if [[ $code == 202 ]]; then wait_for 120 "turn for $id" processed_or_gone "$id"; else session=; fi
    done
  }
  case_tr_idle_race() {
    local delay w pids=() p s u inside codes bad events
    own_agent race aaso-test <<<'idleTimeout: 5s'
    k patch sessionpool "$pool" --type=merge -p "{\"spec\":{\"maxSessions\":$RACE_WORKERS}}" >&2 || fail 'the pool was not changed'
    race_session first
    wait_for 120 'end of the first Session' gone "$session"
    delay=$(past_events "pool=$pool" "$uid" | turn_to_end) || fail 'the first Session has no idle end in the history'
    echo "$case: a Session ends ${delay}s after its turn" >&2
    for ((w = 1; w <= RACE_WORKERS; w++)); do
      race_worker "$w" "$delay" &
      pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || exit 1; done
    check 'not every message was sent' test "$(wc -l <"$tmp/$case.sent")" -eq $((RACE_WORKERS * RACE_MESSAGES))
    inside=$(jq -s '[.[] | select(.off >= -0.5 and .off <= 0.5)] | length' "$tmp/$case.sent")
    codes=$(jq -rs 'group_by(.code) | map("\(.[0].code): \(length)") | join(", ")' "$tmp/$case.sent")
    echo "$case: $inside messages in the second around the end; answers $codes" >&2
    check "only $inside messages were in the second around the end: the test missed it" test "$inside" -ge 100
    check "not both sides of the end were hit, or another answer: $codes" jq -se 'map(.code) | unique == ["202", "404"]' "$tmp/$case.sent"
    while read -r s u; do
      wait_for 200 "end of $s" gone "$s"
      events=$(past_events "pool=$pool" "$u") || fail "no history of $s"
      jq -c 'select(.type == "user.message" and .source == "user") | .text' <<<"$events" >>"$tmp/$case.delivered"
    done <"$tmp/$case.sessions"
    bad=$(jq -rn --slurpfile sent "$tmp/$case.sent" --slurpfile got "$tmp/$case.delivered" '
      [$sent[] | . as $m | ([$got[] | select(contains($m.id))] | length) as $k |
        select($k != (if $m.code == "202" then 1 else 0 end)) | "\($m.id) \($m.code) processed \($k) times"] | .[:5] | join(", ")')
    check "taken once and refused never: $bad" test -z "$bad"
    # Of the Sessions of this run only: the history also holds those of earlier ones.
    bad=$(history_runs "pool=$pool" | jq -rs --rawfile mine "$tmp/$case.sessions" '($mine | split("\n") | map(split(" ")[1])) as $uids
      | map(select(.uid | IN($uids[]))) | group_by(.uid) | map(max_by(.run) | select(.reason != "idle") | "\(.session) \(.reason)") | join(", ")')
    check "Sessions that did not end idle: $bad" test -z "$bad"
  }

  # --- tr-memory

  case_tr_memory() {
    local size=$(((25 << 20) - 1024)) before i out h
    own_agent mem aaso-test <<<''
    sender_up
    # The filter says no, so nothing starts. One keeps no entry, the other stores each event.
    for h in mem kept; do
      mk_hook "$h" <<YAML
$(auth_yaml hmac)
filter: body.n == 0
historyHours: $([[ $h == mem ]] && echo 0 || echo 1)
startPrompt: never
YAML
    done
    before=$(copies webhook)
    sample webhook
    for i in 1 2 3; do
      out=$(sender flood "$WEBHOOK/hooks/aaso-test-tr-mem" "$size" 16 16)
      check "flood $i: a signed one is neither taken nor told to come again: $out" jq -e '.signed | keys - ["202", "503"] == []' <<<"$out"
      check "flood $i: an unsigned one is not refused: $out" jq -e '.unsigned | keys - ["401", "503"] == []' <<<"$out"
      check "control, flood $i: none was taken: $out" jq -e '.signed["202"] > 0' <<<"$out"
    done
    out=$(sender flood "$WEBHOOK/hooks/aaso-test-tr-kept" "$size" 4 0)
    check "no large event was stored: $out" jq -e '.signed["202"] > 0' <<<"$out"
    sleep 15
    check 'a webhook copy restarted' test "$(copies webhook)" = "$before"
    peak_below webhook
  }

  # --- tr-bad-image

  # A Session object, as a person makes one.
  mk_session() { # name agent prompt
    apply <<YAML || fail "Session $1 was not applied"
apiVersion: any-agents.io/v1alpha1
kind: Session
metadata: {name: $1, labels: {aaso-test: "true"}}
spec: {agentRef: $2, prompt: "$3"}
YAML
    wait_for 60 "uid of $1" uid_of "$1"
  }
  case_tr_bad_image() {
    local uid image good runs from
    own_agent img aaso-test <<<'idleTimeout: 20s'
    own_agent badimg aaso-test <<<''
    image=${WRAPPER_IMAGE%@*}
    [[ ${image##*/} != *:* ]] || image=${image%:*}
    k patch agent aaso-test-badimg --type=merge -p "{\"spec\":{\"harness\":{\"image\":\"$image:aaso-test-nope\"}}}" >&2 ||
      fail 'the image was not changed'
    mk_session aaso-test-good aaso-test-img 'triggers say from-kubectl'
    good=$uid
    wait_for 300 'end of the Session with a good image' gone aaso-test-good
    runs=$(history_runs agent=aaso-test-img | jq -sc --arg u "$good" '[.[] | select(.uid == $u)]')
    check "control: its run: $runs" jq -e 'length == 1 and .[0].trigger.kind == "resource"' <<<"$runs"
    check 'control: it did not answer' grep -q from-kubectl <<<"$(run_events "$good" 1 | jq -r 'select(.type == "turn.completed") | .text')"
    from=$SECONDS
    mk_session aaso-test-bad aaso-test-badimg 'triggers say never'
    wait_for 720 'end of the Session with no image (are the start pauses those of the header?)' gone aaso-test-bad
    echo "$case: given up after $((SECONDS - from))s" >&2
    runs=$(history_runs agent=aaso-test-badimg | jq -sc --arg u "$uid" '[.[] | select(.uid == $u)] | sort_by(.run)')
    check "not 8 tries that never started: $runs" jq -e '[.[].run] == [range(1; 9)] and all(.[]; .reason == "never_started")' <<<"$runs"
    check "the history does not name the image: $runs" jq -e '.[-1].message | contains("aaso-test-nope")' <<<"$runs"
  }
fi
