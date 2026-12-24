#!/usr/bin/env bash
# Tests the gVisor image in ordinary containers with the rights a session pod gives it.
# run.sh <gvisor image> <folder with the binaries wrapper and claude (internal/testing/fakeclaude)>
# Single quotes below are meant: the shell inside the container expands them.
# shellcheck disable=SC2016
set -euo pipefail
image=$1 bin=$(cd "$2" && pwd)
base=${BASE_IMAGE:-golang:1.27.4-bookworm} # needs bash and dmesg
name=aaso-gvisor-test-$$ tmp=$(mktemp -d) failed=0
trap 'docker rm -f "$name" >/dev/null 2>&1; rm -rf "$tmp"' EXIT

docker create --name "$name" "$image" /launcher >/dev/null
mkdir "$tmp/gvisor" && docker cp -q "$name:/." "$tmp/gvisor"

open=(--security-opt seccomp=unconfined --security-opt apparmor=unconfined)
create() { # docker arguments... -- command...
  local args=()
  while [[ $1 != -- ]]; do args+=("$1"); shift; done
  shift
  docker rm -f "$name" >/dev/null 2>&1 || true
  : >"$tmp/reason"; chmod 666 "$tmp/reason"
  docker create --name "$name" --user 65532:65531 --cap-drop ALL --security-opt no-new-privileges \
    -v "$tmp/gvisor:/aaso/gvisor:ro" --tmpfs /aaso/run:mode=1777,size=16m \
    -v "$tmp/reason:/dev/termination-log" "${args[@]}" "$base" /aaso/gvisor/launcher "$@" >/dev/null
}
run() { create "$@"; code=0; docker start -a "$name" >"$tmp/out" 2>&1 || code=$?; }
is() { # what, got, want (a pattern)
  # shellcheck disable=SC2053
  if [[ $2 == $3 ]]; then echo "ok $1"; else echo "FAIL $1: got '$2', want '$3'"; cat "$tmp/out"; failed=1; fi
}

# Exit codes of the wrapper come through; 137 is a command killed inside.
for want in 0 1 3 4 5; do run "${open[@]}" -- sh -c "exit $want"; is "exit code $want" "$code" "$want"; done
is 'no reason for an ordinary end' "$(cat "$tmp/reason")" ''

# Mounts: read and write, read-only, nested, one file, a name with a space, below /tmp and /dev/shm; rootfs and /tmp.
mkdir -p "$tmp"/{rw,ro}; echo data >"$tmp/ro/file"; chmod 777 "$tmp/rw"
run "${open[@]}" -w /rw -e 'QUOTED=a "b" $c' -v "$tmp/rw:/rw" -v "$tmp/ro:/rw/nested:ro" -v "$tmp/ro:/with space:ro" \
  -v "$tmp/ro/file:/etc/one:ro" -v "$tmp/rw:/tmp/below" -v "$tmp/ro:/dev/shm/x:ro" -m 256m --memory-swap 256m -- bash -c '
  dmesg | grep -q "Starting gVisor" && echo inside
  [[ $PWD = /rw && $QUOTED = "a \"b\" \$c" && $(id -u):$(id -g) = 65532:65531 ]] && echo same
  echo x >new && cat nested/file "/with space/file" /etc/one /dev/shm/x/file
  for f in nested/no "/with space/no" /etc/one; do (echo x >>"$f") 2>/dev/null && echo "wrote $f"; done
  [[ -f /tmp/below/new ]] && echo below
  head -c 400M /dev/urandom >/tmp/big && echo big
  [[ -z $(ls /aaso) ]] && echo hidden'
is 'mounts, environment, folder, ids' "$(tr '\n' ' ' <"$tmp/out")" 'inside same data data data data below big hidden '
is 'a new file on the volume' "$(cat "$tmp/rw/new")" x

# The memory limit ends the container.
run "${open[@]}" -m 128m --memory-swap 128m -- bash -c 'x=$(head -c 300M /dev/zero | tr "\0" a); echo no'
is 'memory limit' "$code" 137

# A failed start names its cause; the control is every case above.
run --security-opt apparmor=unconfined -- true
is 'seccomp on: exit code' "$code" 128
is 'seccomp on: reason' "$(cat "$tmp/reason")" '*cannot create gofer process*seccomp*'
if docker info -f '{{.SecurityOptions}}' | grep -q apparmor; then
  run --security-opt seccomp=unconfined -- true
  is 'AppArmor on: reason' "$(cat "$tmp/reason")" '*AppArmor profile * is on, gVisor needs appArmorProfile Unconfined*'
fi
run "${open[@]}" --tmpfs /sealed:mode=0700 -- true
is 'unreadable volume: exit code' "$code" 128
is 'unreadable volume: reason' "$(cat "$tmp/reason")" '*opening /sealed*the sandbox exited before the container started (see the sandbox logs)'
run "${open[@]}" -- /not/there
is 'no command: reason' "$(cat "$tmp/reason")" '*failed to load /not/there*'

# The real wrapper in its PTY with the fake claude.
until_ok() { for _ in $(seq 300); do "$@" >/dev/null 2>&1 && return; sleep 0.2; done; docker logs "$name"; exit 1; }
wrapper() { # scenario, docker arguments...; sets api and fills $tmp/events
  create "${open[@]}" -w /work --tmpfs /work:mode=1777 -v "$bin:/bin-test:ro" -p 127.0.0.1::8080 \
    -e HOME=/work -e CLAUDE_CONFIG_DIR=/work/.claude -e WRAPPER_WORKDIR=/work -e WRAPPER_CLAUDE_BIN=/bin-test/claude \
    -e WRAPPER_PROTOCOL=4 -e WRAPPER_RUN_ID=r1 -e "FAKE_CLAUDE_SCENARIO=$1" "${@:2}" -- /bin-test/wrapper
  docker start "$name" >/dev/null
  api=http://$(docker port "$name" 8080)/v1
  until_ok curl -fsS "$api/state"
  curl -fsS "$api/start" -d '{"resume":""}' >/dev/null
  until_ok bash -c "curl -fsS $api/state | grep -q '\"ready_once\":true'"
  : >"$tmp/events"
  curl -sN -m 60 "$api/events" >"$tmp/events" &
}

# SIGTERM during a turn, the stop message is answered.
wrapper '{"turns":[{"match":"long","steps":[{"sleep":3},{"text":"long done"}]}]}' \
  -e WRAPPER_STOP_GRACE=30s -e WRAPPER_STOP_MESSAGE='hand over'
curl -fsS "$api/messages" -d '{"id":"m1","text":"long","lane":"next"}' >/dev/null
start=$SECONDS
docker stop -t 30 "$name" >/dev/null &
until_ok grep -q '"type":"run.ended"' "$tmp/events"
seq=$(sed -n 's/^id: //p' "$tmp/events" | tail -1)
curl -fsS "$api/saved" -d "{\"seq\":$seq}" >/dev/null
code=$(docker wait "$name")
docker logs "$name" >"$tmp/out" 2>&1
is 'stop during a turn: exit code' "$code" 5
is 'stop message typed' "$(grep '"type":"user.message"' "$tmp/events" | grep -c '"source":"stop"')" 1
is 'the turn ended by itself' "$(grep -c '"type":"turn.completed"' "$tmp/events")" 1
is 'within the grace period' "$((SECONDS - start < 25))" 1

# A command of the agent's own session: its MCP server, the command and the next message.
wrapper '{"turns":[{"match":"^go","steps":[{"call":"self_command","input":{"command":"/reload-skills"}},{"text":"called"}]},{"match":"^/reload-skills","local":true}]}' \
  -e 'WRAPPER_SELF_COMMAND=["reload-skills"]'
curl -fsS "$api/messages" -d '{"id":"m1","text":"go","lane":"next"}' >/dev/null
until_ok grep -q '"text":"echo: The command ran. Go on with your task."' "$tmp/events"
docker logs "$name" >"$tmp/out" 2>&1
is 'the command ran' "$(grep -c '"type":"turn.started".*"text":"/reload-skills"' "$tmp/events")" 1
is 'the next message came' "$(grep '"type":"user.message"' "$tmp/events" | grep -c '"source":"self".*"text":"The command ran.')" 1
exit "$failed"
