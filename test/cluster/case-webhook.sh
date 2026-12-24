# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034 # variables shared with claude.sh and run.sh
# The webhook case. In the session pod this is the script of the prompt "webhook <word>"; run.sh
# sources it for the case, which posts from the MCP server's pod through the Service.
if [[ -n ${transcript:-} ]]; then
  answer "webhook: $line"
else
  post() { # path, curl arguments; the status is on the last line
    k exec aaso-test-mcp -- curl -sS --max-time 15 -w '\n%{http_code}' "${@:2}" "$WEBHOOK$1"
  }
  delivered() {
    local body signature out
    body=$(jq -nc --arg w "$run" '{word: $w}')
    signature=$(printf %s "$body" | openssl dgst -sha256 -hmac "$hook_secret" -r | cut -d' ' -f1)
    out=$(post /hooks/aaso-test -H "X-Hub-Signature-256: sha256=$signature" --data-raw "$body") &&
      [[ ${out##*$'\n'} == 202 ]] && trigger=$(jq -er .trigger <<<"${out%$'\n'*}")
  }
  logged() { session=$(api_call "/triggers/$trigger" | jq -er '.session | select(. != "")'); }
  closed() { # path
    local out
    out=$(post "$1") && [[ ${out##*$'\n'} == 404 ]]
  }
  case_webhook() {
    local path
    wait_for 90 'accepted event (does the network policy admit the pod?)' delivered
    wait_for 30 'session in the trigger log' logged
    turn 1
    check 'the prompt of the event did not arrive' says 1 "webhook: webhook $run"
    for path in /v1/history /v1/sessions /healthz; do
      check "the webhook port answers $path" closed "$path"
    done
  }
fi
