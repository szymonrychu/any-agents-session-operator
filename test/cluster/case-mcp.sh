# shellcheck shell=bash
# shellcheck disable=SC2154 # line and mcp are set by claude.sh
# One tool call to the address and with the header claude is given.
read -r url auth < <(jq -r '.mcpServers["aaso-test-mcp"] | "\(.url) \(.headers.Authorization)"' "$mcp")
answer "mcp: $(jq -nc --arg t "$line" '{jsonrpc:"2.0",id:1,method:"tools/call",params:{name:"echo",arguments:{text:$t}}}' |
  curl -sS --max-time 30 -H "Authorization: $auth" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' -d @- "$url" | jq -r '.result.content[0].text' 2>&1)"
