#!/usr/bin/env bash
# The nightly: a kind cluster (test/cluster/up.sh), the cluster cases in phases and the Go tests
# with the tag nightly. One line for each check and a summary; exit 1 when one failed or was
# skipped. Run in the root of a clone:
#
#   CLUSTER_KUBECONFIG=/path/kubeconfig test/nightly/run.sh [phase...]   # default: all
#   phases: rolling functions load failures gvisor go; set-up, report and clean-up always run
#
# rolling starts from the last released chart (RELEASED, default: the highest final tag of
# REPOSITORY whose chart of CHART can be fetched); without it the set-up installs this tree. gv-long runs beside the later phases in a
# namespace of its own, since run.sh takes one run a namespace, and ends before kill and outage,
# which cut its connection to the API. NIGHTLY_LIMIT (seconds) stops everything, with the last
# NIGHTLY_CLEANUP of it kept for the clean-up.
#
# NIGHTLY_POD=1: in a privileged pod of an image with Docker (EXPECTED_NODE with NODE_NAME refuses
# any other node). The script then enters a cgroup namespace of its own, downloads kind, kubectl
# and helm, starts dockerd, and at its end sets changed kernel settings back and empties Docker's
# folder. The pod needs bash, coreutils, curl, findutils, git, grep, jq, openssl, procps, sed, tar
# and util-linux.
export KUBECONFIG=/dev/null # every cluster access below names the kubeconfig of the kind cluster
unset BASH_ENV OPERATOR_VERSION GVISOR
set -euo pipefail

CG=/sys/fs/cgroup

# A privileged container sees and may write the cgroups of the whole node. Docker would make its
# groups there: outside the limits of the pod, and left behind on the node.
if [[ -n ${NIGHTLY_POD:-} ]]; then
  if [[ ${1:-} != inside ]]; then
    [[ -z ${EXPECTED_NODE:-} || ${NODE_NAME:-} == "$EXPECTED_NODE" ]] ||
      { echo "on ${NODE_NAME:-an unknown node}, not on $EXPECTED_NODE: nothing done"; exit 1; }
    exec unshare --cgroup --mount bash "$0" inside "$@"
  fi
  shift
  # At the end the folder is emptied: only one that was made for this run.
  [[ -z $(ls -A /var/lib/docker 2>/dev/null) ]] || { echo '/var/lib/docker is not empty: nothing done'; exit 1; }
  umount $CG
  mount -t cgroup2 cgroup2 $CG
  if [[ ! -e $CG/memory.max || -e $CG/kubepods.slice || -e $CG/system.slice ]]; then
    echo 'the cgroups of the node are still visible: nothing done'
    exit 1
  fi
  mkdir -p $CG/init
  delegate() { # as the start script of Docker in Docker: a group with children holds no processes
    xargs -rn1 <$CG/cgroup.procs >$CG/init/cgroup.procs 2>/dev/null || true
    sed -e 's/ / +/g' -e 's/^/+/' $CG/cgroup.controllers >$CG/cgroup.subtree_control
  }
  for ((i = 0; ; i++)); do
    delegate && break
    ((i < 20)) || { echo 'the cgroup controllers were not delegated: nothing done'; exit 1; }
    sleep 1
  done
fi

phases=" ${*:-rolling functions load failures gvisor go} "
for p in $phases; do
  [[ " rolling functions load failures gvisor go " == *" $p "* ]] || { echo "no phase $p" >&2; exit 2; }
done
wants() { [[ $phases == *" $1 "* ]]; }

root=$(cd "$(dirname "$0")/../.." && pwd)
up=$root/test/cluster/up.sh
KC=${CLUSTER_KUBECONFIG:?the absolute path of a kubeconfig of this run}
export CLUSTER_KUBECONFIG=$KC CLUSTER_NAME=${CLUSTER_NAME:-aaso-nightly} NAMESPACE=${NAMESPACE:-sessions}
export OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator} RELEASE=${RELEASE:-aaso}
REPOSITORY=${REPOSITORY:-https://github.com/szymonrychu/any-agents-session-operator}
CHART=${CHART:-oci://ghcr.io/szymonrychu/charts/any-agents-session-operator} # that of up.sh
STOP=$((${NIGHTLY_LIMIT:-6600} - ${NIGHTLY_CLEANUP:-240})) # no step runs past this
GRACE=${NIGHTLY_GRACE:-60}                                  # from TERM to KILL, for a case's restore
work=$(mktemp -d)
export EXTRA_VALUES=$work/values.yaml
long=$NAMESPACE-long
passed=0 failed=0 skipped=0 ready=1 cluster='' gv='' dockerd=''
set -m # every step in a process group of its own, which is ended as a whole

result() { # ok|FAIL|skip, check [error]
  case $1 in ok) passed=$((passed + 1)) ;; FAIL) failed=$((failed + 1)) ;; *) skipped=$((skipped + 1)) ;; esac
  echo "$*"
  [[ $1 == ok ]] || echo "$*" >>"$work/bad" # said again before the total
}

# start: a step in the background, with its limit. finish: waits and prints a line for each of the
# checks of the step, those of run.sh and of go test, and for each expected one that has none.
start() { # name seconds expected-checks command...
  local name=$1 limit=$2 left=$((STOP - SECONDS)) pid
  echo "$3" >"$work/$name.expected"
  shift 3
  ((limit <= left)) || limit=$left
  ((limit > 0)) || return 0
  echo "start $name: at $SECONDS s, limit $limit s"
  echo "$SECONDS" >"$work/$name.begin"
  (
    set +m # all of the step stays in its one process group
    # shellcheck disable=SC2064 # the name of now
    trap "echo \$SECONDS >'$work/$name.done'" EXIT # one that ended is not late when it is read later
    "$@"
  ) </dev/null >"$work/$name.out" 2>"$work/$name.err" &
  pid=$!
  echo "$pid" >"$work/$name.pid"
  {
    sleep "$limit"
    [[ ! -e $work/$name.done ]] || exit 0
    echo "not finished after $limit s" >"$work/$name.late"
    kill -TERM -- "-$pid" || true
    sleep "$GRACE"
    kill -KILL -- "-$pid"
  } >/dev/null 2>&1 &
  echo "$!" >"$work/$name.dog"
}

finish() { # name
  local name=$1 pid status=0 error='' checks verdict check rest c expected bad=$((failed + skipped))
  expected=$(cat "$work/$name.expected")
  if [[ ! -e $work/$name.pid ]]; then
    for c in ${expected:-$name}; do result skip "$name/$c: no time left"; done
    return 1
  fi
  pid=$(cat "$work/$name.pid")
  wait "$pid" 2>/dev/null || status=$?
  kill -KILL -- "-$(cat "$work/$name.dog")" 2>/dev/null || true
  wait "$(cat "$work/$name.dog")" 2>/dev/null || true
  kill -KILL -- "-$pid" 2>/dev/null || true # what the step left behind
  rm "$work/$name.pid" "$work/$name.dog"
  if [[ -e $work/$name.late ]]; then
    error=$(cat "$work/$name.late")
    ((status)) || status=1
  elif ((status)); then
    # Not what up.sh prints to diagnose a failure, which follows the error itself.
    error=$({ awk '/^up\.sh failed with exit / {exit} {print} /^not ready within / {exit}' "$work/$name.err"; cat "$work/$name.out"; } | grep -vE '^([[:space:]]*$|\| |ok |FAIL |skip |total )' | tail -1) || true
  fi
  echo "step $name: exit $status; $(($(cat "$work/$name.done" 2>/dev/null || echo $SECONDS) - $(cat "$work/$name.begin"))) s"
  cat "$work/$name.err" "$work/$name.out" | tail -n "$( ((status == 0)) && echo 30 || echo 400)" | sed 's/^/| /'
  # The result lines of run.sh and of go test.
  checks=$(sed -n -e 's/^--- PASS: /ok /p' -e 's/^--- FAIL: /FAIL /p' -e 's/^--- SKIP: /skip /p' \
    -e '/^ok [a-z]/p' -e '/^FAIL [a-z]/p' -e '/^skip [a-z]/p' "$work/$name.out")
  while read -r verdict check rest; do
    [[ -z $verdict ]] || result "$verdict" "$name/$check${rest:+ $rest}"
  done <<<"$checks"
  for c in $expected; do
    grep -qE "^(ok|FAIL|skip) $c(:|\$)" <<<"$checks" || result FAIL "$name/$c: no result${error:+, $error}"
  done
  # A step without checks of its own is one; one that failed with every check ok still failed.
  if ((status)); then
    ((failed + skipped > bad)) || result FAIL "$name: ${error:-exit $status}"
    return 1
  elif [[ -z $expected && -z $checks ]]; then
    result ok "$name"
  fi
}

step() { start "$@" && finish "$1"; }
# A step of the set-up: without it the steps after it are skipped.
setup() { # name seconds command...
  ((!ready)) || step "$1" "$2" '' "${@:3}" || ready=0
}
phase() { # name seconds expected-checks command...
  step "$@" || true
}
# Without the set-up the phases are not begun: one line each, and not again before the total.
give_up() {
  local p
  ((!ready)) || return 0
  for p in rolling functions load failures gvisor go; do
    if wants "$p" && { [[ $p != go ]] || ((!base)); }; then
      skipped=$((skipped + 1))
      echo "skip $p: the set-up failed"
      phases=${phases/ $p / }
    fi
  done
}
cases() { bash "$up" run "$@"; }

# --- the pod: what it can change for the whole node is put back

settings() {
  find /proc/sys/kernel /proc/sys/vm /proc/sys/fs -type f -perm -u=rw \
    ! -path '*/random/*' ! -path '*/binfmt_misc/*' ! -name ns_last_pid ! -name hostname ! -name domainname ! -name tainted \
    2>/dev/null | sort | while read -r f; do
    printf '%s\t%s\n' "$f" "$(tr '\n\t' '  ' <"$f" 2>/dev/null || true)"
  done || true
}
modules() { cut -d' ' -f1 /proc/modules | sort; }

tools() {
  cd "$work"
  get() { curl -fsSL --retry 3 -o "$2" "$1" && echo "$3  $2" | sha256sum -c -; } # url, file, sum
  get https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-linux-amd64 kind \
    aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d
  get https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kubectl kubectl \
    6129359f4e1f3848a5572ccb0b26cf28b8ca08cef38c95a765b2f64a2c961a2f
  get https://get.helm.sh/helm-v4.2.4-linux-amd64.tar.gz helm.tgz \
    c306b46f719b0a4da32d0f78ee21bf90ce8d602f15b22ab753f0674d1670a7f3
  tar -xzf helm.tgz linux-amd64/helm
  install -m 0755 kind kubectl linux-amd64/helm /usr/local/bin/
}

# Not the entrypoint of the image: it mounts securityfs, through which Docker would load an
# AppArmor profile into the kernel of the node.
docker_up() {
  local mtu i
  mtu=$(cat /sys/class/net/eth0/mtu)
  ((mtu < 1500)) || mtu=1500
  setsid dockerd --data-root /var/lib/docker --exec-opt native.cgroupdriver=cgroupfs \
    --default-cgroupns-mode private --mtu "$mtu" \
    --bip 172.28.0.1/24 --default-address-pool base=172.29.0.0/16,size=24 \
    >"$work/dockerd.log" 2>&1 </dev/null &
  for ((i = 0; i < 60; i++)); do
    ! docker info >/dev/null 2>&1 || return 0
    sleep 1
  done
  grep -E 'level=(error|fatal)|failed' "$work/dockerd.log" | tail -5 >&2
  return 1
}

clean_pod() {
  local f value now i
  # shellcheck disable=SC2046 # a list of ids
  timeout 60 docker rm -f -v $(timeout 10 docker ps -aq 2>/dev/null) >/dev/null 2>&1 || true
  pkill dockerd 2>/dev/null || true
  for ((i = 0; i < 30; i++)); do
    pgrep dockerd >/dev/null || break
    sleep 1
  done
  # An ended pod keeps its volume until it is deleted.
  find /var/lib/docker -mindepth 1 -xdev -delete 2>/dev/null || true
  settings >"$work/settings.after"
  while IFS=$'\t' read -r f value; do
    now=$(tr '\n\t' '  ' <"$f")
    if printf '%s\n' "${value% }" >"$f" 2>/dev/null; then
      echo "node: $f was '$value', became '$now', set back"
    else
      result FAIL "node: $f was '$value', is '$now', could not be set back"
    fi
  done < <(comm -23 "$work/settings" "$work/settings.after")
  modules | comm -13 "$work/modules" - | sed 's/^/node: kernel module loaded until the next reboot: /'
  echo "highest memory of the pod with page cache: $(($(cat $CG/memory.peak) / 1048576)) MiB; processes killed for memory: $(sed -n 's/^oom_kill //p' $CG/memory.events)"
}

# --- report and clean-up

# shellcheck disable=SC2329 # trap
report() {
  local f
  trap - EXIT
  trap '' INT TERM
  for f in "$work"/*.pid "$work"/*.dog; do
    [[ ! -e $f ]] || kill -KILL -- "-$(cat "$f")" 2>/dev/null || true
  done
  STOP=$((SECONDS + ${NIGHTLY_CLEANUP:-240})) # the clean-up has its own time
  [[ -z $cluster ]] || step down 180 '' bash "$up" down || true
  docker rm -f aaso-nightly-go >/dev/null 2>&1 || true
  [[ -z $dockerd ]] || clean_pod
  if [[ -e $work/bad ]]; then
    echo 'not ok:'
    cat "$work/bad"
  fi
  rm -rf "$work"
  echo "total $passed ok, $failed failed, $skipped skipped, $SECONDS s"
  ((failed + skipped == 0)) && exit 0
  exit 1
}
trap report EXIT
trap 'result FAIL "nightly: ended from outside after $SECONDS s"; exit 1' TERM INT

# --- set-up

if [[ -n ${NIGHTLY_POD:-} ]]; then
  settings >"$work/settings"
  modules >"$work/modules"
  setup tools 600 tools
  dockerd=1 # from here on there is something to clean away
  setup docker 90 docker_up
fi
base=$ready # what the Go tests need

# A tag is there before its chart is published: the highest one whose chart can be fetched.
released() {
  local v
  if [[ -z ${RELEASED:-} ]]; then
    for v in $(git ls-remote --tags --refs "$REPOSITORY" 'v*' |
      sed -n 's|.*refs/tags/v\([0-9][0-9.]*\)$|\1|p' | sort -Vr); do
      ! helm show chart "$CHART" --version "$v" >/dev/null || { RELEASED=$v && break; }
    done
  fi
  [[ -n ${RELEASED:-} ]] || { echo "no release with a chart found in $REPOSITORY" >&2; return 1; }
  echo "$RELEASED" >"$work/released" # for the lines of the script, which runs this apart
  OPERATOR_VERSION=$RELEASED bash "$up" up
}
# What up.sh does not set for the cases: tr-bad-image's short pauses, the pods of tr-payloads and
# tr-memory at the webhook, and the namespace of gv-long.
values() { # namespace...
  local from="namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $NAMESPACE}}"
  cat >"$EXTRA_VALUES" <<YAML
namespaces: [$(IFS=,; echo "$*")]
controller: {extraArgs: [--start-timeout=60s, --start-backoff=1s, --start-backoff-max=5s]}
networkPolicy:
  webhookIngressFrom:
    - $from
      podSelector: {matchLabels: {aaso-test-app: mcp}}
    - $from
      podSelector: {matchLabels: {aaso-test: "true"}}
YAML
}
long_namespace() { # the release again, to watch it too
  kubectl --kubeconfig "$KC" create namespace "$long"
  values "$NAMESPACE" "$long"
  if wants rolling; then export OPERATOR_VERSION; OPERATOR_VERSION=$(cat "$work/released"); fi
  bash "$up" operator
}
# Built now, so that the upgrade under traffic has them cached.
images() {
  local image
  for image in operator wrapper gvisor; do
    docker build --provenance=false -f "$root/images/$image/Dockerfile" -t "aaso.local/any-agents-session-$image:build" "$root"
  done
}

if wants rolling || wants functions || wants load || wants failures || wants gvisor; then
  if ((ready)) && kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    result FAIL "cluster: $CLUSTER_NAME is there already, not touched"
    ready=0
  fi
  ((!ready)) || cluster=1
  values "$NAMESPACE"
  if wants rolling; then
    setup cluster 1200 released
    [[ ! -s $work/released ]] || echo "release taken: $(cat "$work/released")"
    setup images 900 images
  else
    setup cluster 1200 bash "$up" up
  fi
  ! wants gvisor || setup long-namespace 400 long_namespace
fi
give_up

# --- the phases

upgrade_cases() { UPGRADE="bash $up operator" cases rolling rolling-upgrade; }
long_case() { NAMESPACE=$long GV_LONG_ROUNDS=${GV_LONG_ROUNDS:-12} GV_LONG_EVERY=${GV_LONG_EVERY:-300} cases gv-long; }
load_cases() {
  local s3
  s3=$(kubectl --kubeconfig "$KC" -n "$OPERATOR_NAMESPACE" get secret stores -o jsonpath='{.data.s3}' | base64 --decode)
  PSQL="kubectl --kubeconfig $KC -n $OPERATOR_NAMESPACE exec -i deploy/postgres -- psql -U postgres" \
    S3_URL=http://s3.$OPERATOR_NAMESPACE.svc.cluster.local:7070/sessions S3_USER=aaso:$s3 \
    cases history-load tr-idle-race tr-memory history-expiry tr-bad-image
}
gvisor_cases() { GVISOR=1 cases "$@"; }
# Those of run.sh without a name, and warm, which it runs by name only: named, so all are listed.
defaults='message tool mcp resume stop self shell webhook chat lock usage warm'
# The tests of the mise task test:nightly; in a golang container where there is no Go, with the
# Docker socket and the network of this host, where the tests reach their containers.
go_tests() {
  local body image
  body=$(awk '/^\[tasks\."test:nightly"\]/ {t=1} t && r && /^\047\047\047/ {exit} r {print} t && /^run = \047\047\047/ {r=1}' "$root/mise.toml")
  [[ -n $body ]] || { echo 'no task test:nightly in mise.toml' >&2; return 1; }
  cd "$root"
  if command -v go >/dev/null; then
    CGO_ENABLED=1 bash -c "$body"
    return
  fi
  image=$(sed -n 's/^FROM .* \(golang:[^ ]*\) .*/\1/p' images/operator/Dockerfile)
  mkdir -p "$work/go"
  docker run --rm --name aaso-nightly-go --network host -e CGO_ENABLED=1 -e TMPDIR="$work/go" \
    -v /var/run/docker.sock:/var/run/docker.sock -v "$(command -v docker):/usr/local/bin/docker:ro" \
    -v "$work/go:$work/go" -v "$root:$root" -w "$root" "$image" bash -c "$body"
}

if wants rolling; then
  phase rolling 1500 'rolling rolling-upgrade' upgrade_cases
  # The later phases test this tree, also after a failed upgrade.
  setup install-tree 900 bash "$up" operator
  phases=${phases/ rolling / }
  give_up
fi
if wants gvisor; then
  start gv-long 4500 gv-long long_case
  gv=1
fi
if wants functions; then
  # shellcheck disable=SC2086 # a list of cases
  phase default 900 "$defaults" cases $defaults
  phase session-pod 900 'security wrapper-port containers logs closing endpoint-x-api-key endpoint-bearer hostile auth-missing-secret history-agent-proxy history-agent-direct history-outside history-no-egress' \
    cases security wrapper-port containers logs closing endpoint-x-api-key endpoint-bearer hostile auth-missing-secret \
    history-agent-proxy history-agent-direct history-outside history-no-egress
  phase data-triggers 1500 'data-read-static data-network data-rotate tr-payloads tr-background self-name self-many chat nudge' \
    cases data-read-static data-network data-rotate tr-payloads tr-background self-name self-many chat nudge
fi
if wants load; then
  phase load 1500 'history-load tr-idle-race tr-memory history-expiry tr-bad-image' load_cases
fi
if wants gvisor; then
  # shellcheck disable=SC2086 # a list of cases
  phase gvisor-default 900 "$defaults" gvisor_cases $defaults
  phase gvisor-cases 900 'gv-inside gv-net gv-stop gv-memory gv-image' cases gv-inside gv-net gv-stop gv-memory gv-image
fi
if wants go; then
  step go 1500 '' go_tests || true
fi
# evict disturbs only its own Sessions: beside gv-long. kill and outage take its API away: after it.
failures='kill outage evict'
if [[ -n $gv ]]; then
  if wants failures; then
    phase evict 600 evict cases evict
    failures='kill outage'
  fi
  finish gv-long || true
fi
if wants failures; then
  # shellcheck disable=SC2086 # a list of cases
  phase failures 1800 "$failures" cases $failures
fi
