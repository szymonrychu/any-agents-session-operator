# shellcheck shell=bash
# shellcheck disable=SC2154,SC2016 # variables of claude.sh; scripts that run in a pod
# What a volume has to hold: a file, a git repository and a sqlite database. In the session pod
# this is the script of the prompt "demandvolume <word>"; storage.sh sources it for the definitions.
# Sqlite comes from the tools image, mounted at /tools: the wrapper image has none.
PY_TOOL='PYTHONHOME=/tools/usr/local LD_LIBRARY_PATH=/tools/usr/local/lib:/tools/usr/lib/x86_64-linux-gnu /tools/usr/local/bin/python3'
SQL='import sqlite3,sys; c=sqlite3.connect("/data/db.sqlite"); c.execute("create table if not exists t(v text)"); sys.argv[1:] and c.execute("insert into t values(?)", sys.argv[1:]); c.commit(); print(",".join(r[0] for r in c.execute("select v from t order by rowid")), c.execute("pragma integrity_check").fetchone()[0], sep=" ")'
GIT_E='git -c user.name=e2e -c user.email=e2e@example.invalid'
# What one look at the volume prints, on one line.
LOOK='cd /data && echo "AASO file=$(tr "\n" , <f) git=$(git -C repo log --reverse --format=%s | tr "\n" ,) fsck=$(git -C repo fsck --no-progress >/dev/null 2>&1 && echo ok) db=$('"$PY_TOOL -c '$SQL'"') owners=$(stat -c %u f db.sqlite repo/r | tr "\n" ,)"'
if [[ -n ${transcript:-} ]]; then
  read -r _ word <<<"$line"
  change="cd /data && echo $word >>f && echo $word >>repo/r && $GIT_E -C repo commit -qam $word && $PY_TOOL -c '$SQL' $word >/dev/null && touch new-$word"
  before=$(bash -c "$LOOK" 2>&1)
  bash -c "$change" >&2
  answer "$before
$(bash -c "$LOOK" 2>&1)
AASO new=$(stat -c %u:%g "/data/new-$word")
AASO gvisor=$(dmesg 2>&1 | grep -c 'Starting gVisor')"
fi
