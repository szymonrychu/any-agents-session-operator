# shellcheck shell=bash
# shellcheck disable=SC2154 # line is set by claude.sh
# Holds the turn open until a second message is typed into it.
first=$line
say waiting
queued
answer "got: $first + $line"
