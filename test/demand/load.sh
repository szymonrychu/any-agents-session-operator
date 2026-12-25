# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034,SC2016 # variables shared with run.sh; jq programs
# 8 MCP readers reading two large runs in full and 32 event streams, all on one copy of the API:
# no restart, its working set below 1 GiB. run.sh sources this. No model is asked.

LOAD_RECORDS=${LOAD_RECORDS:-150} # of 700 KB each, per run
LOAD_SECONDS=${LOAD_SECONDS:-180}

api_pods() { op get pod -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=api" -o json; }
restarts() { api_pods | jq -c '[.items[] | [.metadata.uid, ([.status.containerStatuses[]?.restartCount] | add)]] | sort'; }
memory_of() { # node pod: the working set in bytes, as the kubelet reports it
  kubectl get --raw "/api/v1/nodes/$1/proxy/stats/summary" |
    jq -r --arg ns "$OPERATOR_NAMESPACE" --arg p "$2" '.pods[] | select(.podRef.namespace == $ns and .podRef.name == $p) | .containers[] | .memory.workingSetBytes'
}
listed() {
  curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$pool" |
    jq -e --arg s "$session" 'any(.runs[]; .session == $s and .run == 1)' >/dev/null
}
check_data_load() {
  local x static='' sessions=() uids=() tokens=() pod node ip before sampler peak out
  data_server
  for x in a b; do # two pools: a pool's token may hold 16 streams
    agent "big-$x" aaso-test 1 <<<'idleTimeout: 2h'
    start "demandload $LOAD_RECORDS 700000" "$x"
    turn 1 3600
    sessions+=("$session")
    tokens+=("$(token_of)")
    # The streams need living Sessions: the run is ended by a cut, not by the idle end.
    check 'the pod was not deleted' k delete pod "$(session_pod)" --wait=false
    wait_for 240 'second run' session_is '.run == 2 and .phase == "Running"'
    wait_for 3600 'large run in the history' listed
    uids+=("$(curl -fsS --max-time 15 "$API/history?namespace=$NAMESPACE&pool=$pool" |
      jq -r --arg s "$session" 'first(.runs[] | select(.session == $s)) | .uid')")
    check 'the run is smaller than meant' test "$(events | jq -s '[.[] | select(.type == "agent.tool_result" and .run == 1)] | length')" -ge "$LOAD_RECORDS"
  done
  k create configmap aaso-test-load --from-file="$cluster/load.py" --dry-run=client -o json |
    jq '.metadata.labels = {"aaso-test": "true"}' | apply || fail 'load.py was not applied'
  apply <<YAML || fail 'the load pod was not applied'
apiVersion: v1
kind: Pod
metadata: {name: aaso-test-load, labels: {aaso-test: "true"}}
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  terminationGracePeriodSeconds: 1
  imagePullSecrets: $pull
  securityContext: {runAsNonRoot: true, runAsUser: 65532}
  containers:
    - name: app
      image: $TOOLS_IMAGE
      command: [sleep, "3600"]
      resources: {requests: {cpu: 100m, memory: 128Mi}, limits: {memory: 1Gi}}
      volumeMounts: [{name: app, mountPath: /app}]
  volumes: [{name: app, configMap: {name: aaso-test-load}}]
YAML
  # shellcheck disable=SC2086 # a list of labels
  check 'the load pod was not labelled' k label pod aaso-test-load $READER_LABELS "$MCP_CLIENT_LABEL"
  check 'the load pod is not ready' k wait --for=condition=Ready pod/aaso-test-load --timeout=180s
  sleep 5 # the policy learns the labels
  # One copy, by its address: all the load is its own.
  read -r pod node ip < <(api_pods | jq -r '.items[0] | "\(.metadata.name) \(.spec.nodeName) \(.status.podIP)"')
  check 'no API pod' test -n "$ip"
  before=$(restarts)
  memory_of "$node" "$pod" >"$tmp/memory"
  check 'no memory sample of the API: get on nodes/proxy?' test -s "$tmp/memory"
  (while :; do memory_of "$node" "$pod" >>"$tmp/memory" || true; sleep 3; done) 2>/dev/null &
  sampler=$!
  # The tokens go over stdin: in no argument, file or variable of the pod.
  out=$(printf '%s\n' "${tokens[@]}" "$static" | k exec -i aaso-test-load --request-timeout=0 -- python3 /app/load.py \
    "http://$ip:8080" "$NAMESPACE" "$LOAD_SECONDS" "${uids[0]}" "${sessions[0]}" "${uids[1]}" "${sessions[1]}" "http://$ip:8090/mcp") ||
    out=
  kill "$sampler" 2>/dev/null || true
  check 'the load did not finish' test -n "$out"
  echo "load on $pod: $out"
  check '8 readers in full: a request failed' test "$(jq -r .readers.failed <<<"$out")" = 0
  check 'not every reader read each run whole' jq -e --argjson n $((2 * LOAD_RECORDS)) \
    '.readers | .done >= 8 and ([.events[] | length] == [1, 1]) and all(.events[][]; . >= $n)' <<<"$out"
  check '32 streams: one failed' test "$(jq -r .streams.failed <<<"$out")" = 0
  check 'not every stream read each Session whole' jq -e --argjson n $((2 * LOAD_RECORDS)) \
    '.streams | .done >= 32 and ([.events[] | length] == [1, 1]) and all(.events[][]; . >= $n)' <<<"$out"
  check 'the API restarted' test "$(restarts)" = "$before"
  peak=$(sort -n "$tmp/memory" | tail -1)
  echo "peak working set of $pod: $((peak / 1048576)) MiB"
  check 'the memory reached 1 GiB' test "$peak" -lt $((1 << 30))
}
