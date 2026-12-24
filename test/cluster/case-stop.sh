# shellcheck shell=bash
# shellcheck disable=SC2154 # line is set by claude.sh
# Waits for the stop message and answers it.
word=${line##* }
answer "ready $word"
prompt
answer "handover $word: $line"
