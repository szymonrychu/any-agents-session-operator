# shellcheck shell=bash
# shellcheck disable=SC2154 # line and transcript are set by claude.sh
# The first run writes a file; the resumed one reads it and finds the first prompt in its transcript.
if [[ $line == 'resume write '* ]]; then
  echo "${line##* }" >aaso-test-file
  answer "wrote on $HOSTNAME"
else
  answer "read=$(cat aaso-test-file) earlier=$(grep -c 'resume write' "$transcript") on $HOSTNAME"
fi
