#!/usr/bin/env bash
# Stand-in for the claude TUI that asks no model: the first word of its first prompt picks
# case-<word>.sh, which says what to do for each prompt.
# shellcheck disable=SC2016,SC2034 # jq programs; variables of the case scripts
set -u
resumed=
while (($#)); do
  case $1 in
    --settings) settings=$2 ;;
    --mcp-config) mcp=$2 ;;
    --session-id) sid=$2 ;;
    --resume) sid=$2 resumed=1 ;;
  esac
  shift
done
transcript=$CLAUDE_CONFIG_DIR/projects/$CLAUDE_CODE_PROJECT_DIR_NAME/$sid.jsonl
# As claude: --resume needs a conversation, --session-id refuses one that is there.
if [[ -n $resumed ]]; then [[ -s $transcript ]] || exit 1; else [[ ! -e $transcript ]] || exit 1; fi
mkdir -p "${transcript%/*}"
stty raw -echo
echo '? for shortcuts'

record() { jq -nc --arg t "$2" --arg id "msg_$RANDOM$RANDOM" "$1" >>"$transcript"; }
# input waits for a bracketed paste and its CR; text is what was pasted, line its first line. A
# paste followed by Ctrl-U instead (CSI 117;5u) was never submitted: the wrapper gave it up.
# Not read -d $'\r': bash turns ICRNL on while it reads up to a delimiter.
input() {
  local part key='[117;5'
  while [[ $key == '[117;5' ]]; do
    text=
    until [[ $text == *$'\e[201~' ]]; do
      IFS= read -r -d '~' part || exit 0
      text+=$part~
    done
    IFS= read -r -N 1 key || exit 0
    [[ $key != $'\e' ]] || IFS= read -r -d u key || exit 0
  done
  text=${text#*$'\e[200~'}
  text=${text%$'\e[201~'}
  line=${text%%$'\n'*}
}
prompt() { input; record '{type:"user",message:{role:"user",content:$t}}' "$text"; }
# queued takes a message typed into the running turn.
queued() { input; record '{type:"attachment",attachment:{type:"queued_command",prompt:$t}}' "$text"; }
say() { record '{type:"assistant",message:{id:$id,role:"assistant",model:"stand-in",content:[{type:"text",text:$t}]}}' "$1"; }
# stop is the Stop hook; tasks is its list of unfinished background work, null when unknown.
stop() { # text [tasks]
  local url auth
  read -r url auth < <(jq -r '.hooks.Stop[0].hooks[0] | "\(.url) \(.headers.Authorization)"' "$settings")
  jq -nc --arg s "$sid" --arg t "$1" --argjson b "${2:-null}" '{session_id:$s,last_assistant_message:$t,background_tasks:$b}' |
    curl -sS --noproxy '*' -H "Authorization: $auth" -H 'Content-Type: application/json' -d @- "$url" >/dev/null
}
# status gives a document to the status line command, if the settings have one.
status() {
  local command
  command=$(jq -r '.statusLine.command // empty' "$settings")
  [[ -z $command ]] || sh -c "$command" <<<"$1" >/dev/null 2>&1
}
# answer ends the turn: the record, then the Stop hook.
answer() {
  say "$1"
  stop "$@"
}

# report says what a case found and holds the turn, so that the pod stays, until a message.
report() {
  say "report $1"
  queued
  answer "done"
}
# Whether a TCP connection opens; a refused one, a timeout and an unknown name are blocked.
tcp() { # host port
  timeout 6 bash -c "exec 3<>/dev/tcp/$1/$2" 2>/dev/null
  case $? in 0) echo open ;; 1 | 124) echo blocked ;; *) echo broken ;; esac
}

prompt
# A first prompt that names no script is answered too: the note of a continued run, for one.
script=/aaso-test/case-${line%% *}.sh
if [[ -e $script ]]; then
  # shellcheck source=/dev/null
  . "$script"
else
  answer "done"
fi
while prompt; do answer "done"; done
