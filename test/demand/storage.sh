# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with run.sh and case-demandvolume.sh
# A volume of a storage class under gVisor. run.sh sources this. No model is asked.
# shellcheck source=test/demand/case-demandvolume.sh
. "$here/case-demandvolume.sh"
GVISOR=1

looks() { echo "AASO file=$1, git=$1, fsck=ok db=$1 ok owners=65532,65532,65532,"; } # names seen
# An ordinary pod on the volume: the agent's user, and the group every session pod has for volumes.
volume_pod() { # name
  apply <<YAML || fail "pod $1 was not applied"
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {aaso-test: "true"}}
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65531, fsGroup: 65531, seccompProfile: {type: RuntimeDefault}}
  volumes:
    - {name: data, persistentVolumeClaim: {claimName: aaso-test-volume}}
    - {name: tools, image: {reference: "$TOOLS_IMAGE"}}
  containers:
    - name: app
      image: $WRAPPER_IMAGE
      command: [sleep, "900"]
      env: [{name: HOME, value: /tmp}]
      volumeMounts: [{name: data, mountPath: /data}, {name: tools, mountPath: /tools, readOnly: true}]
      resources: {requests: {cpu: 20m, memory: 64Mi}, limits: {memory: 256Mi}}
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
YAML
  k wait --for=condition=Ready "pod/$1" --timeout=300s >&2 || fail "pod $1 is not ready"
}
session_run() { # word seen-before seen-after
  local out
  start "demandvolume $1" "$1"
  turn 1 300
  out=$(answer 1)
  check "$1: the commands did not run in gVisor" grep -qx 'AASO gvisor=[1-9].*' <<<"$out"
  check "$1 does not read what was there: $out" test "$(sed -n 1p <<<"$out")" = "$(looks "$2")"
  check "$1 did not change all three: $out" test "$(sed -n 2p <<<"$out")" = "$(looks "$3")"
  check "$1: a file it makes is not the agent's" test "$(sed -n 3p <<<"$out")" = 'AASO new=65532:65531'
  ended_idle
  wait_for 240 'end of the pod' pods_over
}
check_volume() {
  local out first storage=''
  [[ -z $STORAGE_CLASS ]] || storage="storageClassName: $STORAGE_CLASS"
  apply <<YAML || fail 'the claim was not applied'
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: aaso-test-volume, labels: {aaso-test: "true"}}
spec:
  $storage
  accessModes: [$ACCESS_MODE]
  resources: {requests: {storage: 1Gi}}
YAML
  volume_pod aaso-test-seed
  out=$(k exec aaso-test-seed -- bash -c "cd /data && echo seed >f && git init -q repo && echo seed >repo/r && git -C repo add r && $GIT_E -C repo commit -qm seed && $PY_TOOL -c '$SQL' seed >/dev/null && $LOOK")
  check "an ordinary pod could not put a file, a repository and a database there: $out" test "$out" = "$(looks seed)"
  check 'the seeding pod was not deleted' k delete pod aaso-test-seed --timeout=120s

  VOLUME="{name: tools, image: {reference: '$TOOLS_IMAGE'}}"
  MOUNT='{name: tools, mountPath: /tools, readOnly: true}'
  agent volume aaso-test 1 <<<'idleTimeout: 20s'
  check 'the claim is not mounted' k patch sessionpool "$pool" --type=merge \
    -p '{"spec":{"mounts":[{"name":"data","mountPath":"/data","existingClaim":"aaso-test-volume"}]}}'
  sleep 3 # the operator reads pools from its cache
  session_run run1 seed seed,run1
  first=$session
  session_run run2 seed,run1 seed,run1,run2
  check 'no new Session on the claim' test "$session" != "$first"
  volume_pod aaso-test-look
  check 'control: an ordinary pod does not read the changes' test "$(k exec aaso-test-look -- bash -c "$LOOK")" = "$(looks seed,run1,run2)"
}
