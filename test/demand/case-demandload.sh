# shellcheck shell=bash
# shellcheck disable=SC2154 # variables of claude.sh
# The script of the prompt "demandload <records> <bytes>" in the session pod: a run of that many tool
# results of that size.
read -r _ records size <<<"$line"
head -c "$size" /dev/zero | tr '\0' a >/tmp/load
for ((i = 0; i < records; i++)); do
  jq -nc --arg i "$i" '{type:"assistant",message:{id:("msg_load" + $i),role:"assistant",model:"stand-in",
    content:[{type:"tool_use",id:("toolu_load" + $i),name:"Bash",input:{}}]}}' >>"$transcript"
  jq -nc --arg i "$i" --rawfile t /tmp/load \
    '{type:"user",message:{role:"user",content:[{type:"tool_result",tool_use_id:("toolu_load" + $i),content:$t}]}}' >>"$transcript"
done
answer loaded
