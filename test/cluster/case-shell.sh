# shellcheck shell=bash
# shellcheck disable=SC2154,SC2016 # variables shared with claude.sh and run.sh; jq programs
# The shell case. In the session pod this is the script of the prompt "shell"; run.sh sources it
# for the case. The stand-in does what claude does with a "!" text: it runs it and records both.
if [[ -n ${transcript:-} ]]; then
  answer shell
  input
  if [[ $text == '!'* ]]; then
    record '{type:"user",message:{role:"user",content:$t}}' "<bash-input>${text#!}</bash-input>"
    out=$(bash -c "${text#!}" 2>&1)
    record '{type:"user",message:{role:"user",content:$t}}' "<bash-stdout>$out</bash-stdout><bash-stderr></bash-stderr>"
    answer "ran: $out"
  else
    record '{type:"user",message:{role:"user",content:$t}}' "$text"
    answer "not run: $text"
  fi
else
  case_shell() {
    start shell
    turn 1
    check 'the script did not start' says 1 shell
    send '!echo shell-$((40+2))'
    turn 2 60
    check 'the command did not run' says 2 'ran: shell-42'
    check 'the command was not typed as sent' has '.type == "user.message" and .source == "user" and .text == "<bash-input>echo shell-$((40+2))</bash-input>"'
  }
fi
