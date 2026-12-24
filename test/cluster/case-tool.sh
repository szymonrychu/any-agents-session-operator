# shellcheck shell=bash
# A real command through the proxy sidecar: with a proxy, curl's remote address is the proxy's.
out=$(curl -sS --max-time 20 -o /tmp/history.json -w 'code=%{http_code} via=%{remote_ip}' "$AASO_TEST_API/v1/history?limit=1" 2>&1)
answer "tool: $out runs=$(jq -r '.runs | type' /tmp/history.json 2>&1)"
