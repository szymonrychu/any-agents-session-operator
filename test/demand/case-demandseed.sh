# shellcheck shell=bash
# shellcheck disable=SC2154 # variables of claude.sh
# The script of the prompt "demandseed <word>" in the session pod: a run with a finding for a dream.
read -r _ word <<<"$line"
answer "lesson: run make $word before the tests, they fail without it"
