#!/usr/bin/env bash
# A kind cluster for the tests: Cilium, one volume folder for all nodes, PostgreSQL, S3 and the
# operator with what the cases of run.sh need. Needs docker, kind, helm, kubectl, jq and openssl.
#
#   CLUSTER_KUBECONFIG=/path/kubeconfig test/cluster/up.sh [up]            # all of it
#   CLUSTER_KUBECONFIG=/path/kubeconfig test/cluster/up.sh operator        # install or upgrade the operator only
#   CLUSTER_KUBECONFIG=/path/kubeconfig test/cluster/up.sh run [case...]   # run.sh against it
#   CLUSTER_KUBECONFIG=/path/kubeconfig test/cluster/up.sh down
#
# CLUSTER_KUBECONFIG is a file of this cluster's own, never the user's. OPERATOR_VERSION installs
# that released chart and its images; without it the images are built from this working tree and
# loaded into the nodes. EXTRA_VALUES is a further values file for the chart.
export KUBECONFIG=/dev/null # every cluster access below names the kubeconfig of the kind cluster
# A file of BASH_ENV could set another one for the scripts started from here.
unset BASH_ENV
set -euo pipefail

CLUSTER_NAME=${CLUSTER_NAME:-aaso}
WORKERS=${WORKERS:-2}
POD_SUBNET=${POD_SUBNET:-10.210.0.0/16}
SERVICE_SUBNET=${SERVICE_SUBNET:-10.211.0.0/16}
export NAMESPACE=${NAMESPACE:-sessions}
export OPERATOR_NAMESPACE=${OPERATOR_NAMESPACE:-any-agents-session-operator}
export RELEASE=${RELEASE:-aaso}
REPLICAS=${REPLICAS:-3}
OPERATOR_VERSION=${OPERATOR_VERSION:-}
EXTRA_VALUES=${EXTRA_VALUES:-}

NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
CILIUM=1.20.6
POSTGRES=docker.io/library/postgres:18-alpine@sha256:8b91ad9fee480dd9c050dd82285299bd6922db2a7cf19afb00fdb936ec561ce5
S3=docker.io/versity/versitygw:v1.12.0@sha256:6c597c8e9f7aa4ea25ebc1c414349949d1b385a08eac84705e1ec2a876bb8158
PUBLISHED=ghcr.io/szymonrychu

root=$(cd "$(dirname "$0")/../.." && pwd)
volume=$CLUSTER_NAME-shared

KC=${CLUSTER_KUBECONFIG:-}
if [[ $KC != /* || $KC -ef ${HOME:-}/.kube/config || $KC == "${HOME:-}/.kube/config" ]]; then
  echo "CLUSTER_KUBECONFIG must be the absolute path of a kubeconfig of this cluster's own, it is '$KC'" >&2
  exit 2
fi

# The context of the kind cluster, so that the kubeconfig of another cluster reaches nothing.
context=kind-$CLUSTER_NAME
k() { kubectl --kubeconfig "$KC" --context "$context" --request-timeout=60s "$@"; }
# Without the repositories of the user: helm 4 fails on any of them whose index is not cached.
h() { HELM_REPOSITORY_CONFIG=/dev/null helm --kubeconfig "$KC" --kube-context "$context" "$@"; }
rollout() { # namespace, object, seconds
  k -n "$1" rollout status "$2" --timeout="$3s" --request-timeout=0 || {
    echo "not ready within $3 s: $2 in $1" >&2
    k -n "$1" get pods -o wide >&2 || true
    k -n "$1" describe "$2" >&2 || true
    k -n "$1" logs "$2" --all-containers --tail=30 >&2 || true
    return 1
  }
}

diagnose() {
  local status=$?
  ((status != 0)) || return 0
  echo "up.sh failed with exit $status; the cluster '$CLUSTER_NAME' stays for a look, 'up.sh down' removes it" >&2
  {
    k get nodes -o wide
    k get pods -A -o wide
    k get events -A --field-selector=type=Warning --sort-by=.lastTimestamp | tail -30
  } >&2 || true
}

cluster() {
  local role path nodes='' node
  ! kind get clusters | grep -qx "$CLUSTER_NAME" || { echo "the cluster $CLUSTER_NAME is there already" >&2; return 1; }
  # A Docker volume, so that the folder is on the Docker host wherever that is.
  path=$(docker volume inspect -f '{{.Mountpoint}}' "$(docker volume create "$volume")")
  for role in control-plane $(for ((node = 0; node < WORKERS; node++)); do echo worker; done); do
    nodes+="  - {role: $role, extraMounts: [{hostPath: $path, containerPath: /shared}]}"$'\n'
  done
  kind create cluster --name "$CLUSTER_NAME" --retain --kubeconfig "$KC" --image "$NODE_IMAGE" --config - <<YAML || {
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking: {disableDefaultCNI: true, ipFamily: ipv4, podSubnet: $POD_SUBNET, serviceSubnet: $SERVICE_SUBNET}
nodes:
$nodes
YAML
    docker logs --tail 20 "$CLUSTER_NAME-control-plane" >&2 || true
    docker exec "$CLUSTER_NAME-control-plane" journalctl -u kubelet --no-pager -n 20 >&2 || true
    return 1
  }
  # The node image mounts files over /sys/class/dmi/id in every container through this hook, and
  # gVisor cannot start with such a mount: the hook does nothing from now on.
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    # shellcheck disable=SC2016 # for the shell in the node
    docker exec "$node" sh -c 'f=/kind/bin/mount-product-files.sh
      [ -f "$f" ] || { echo "no $f in the node"; exit 1; }
      printf "#!/bin/sh\nexit 0\n" >"$f"; chmod 0777 /shared'
  done
  # One folder for all nodes, without a node in the volume: a Session can take its volume along.
  k -n local-path-storage get configmap local-path-config -o json |
    jq '.data["config.json"] = "{\"sharedFileSystemPath\": \"/shared\"}"' | k apply -f -
}

cilium() {
  h upgrade --install cilium "https://helm.cilium.io/cilium-$CILIUM.tgz" -n kube-system \
    --set ipam.mode=kubernetes --set kubeProxyReplacement=false --set envoy.enabled=false \
    --set hubble.enabled=false --set operator.replicas=1 >/dev/null
  rollout kube-system daemonset/cilium 480
  k wait node --all --for=condition=Ready --timeout=180s --request-timeout=0
  rollout kube-system deployment/coredns 180
  k -n local-path-storage rollout restart deployment/local-path-provisioner
  rollout local-path-storage deployment/local-path-provisioner 180
}

# PostgreSQL and S3 beside the operator, and every secret of the release, made once: an upgrade of
# the operator keeps them.
services() {
  local pg
  pg=$(openssl rand -hex 16)
  k create namespace "$OPERATOR_NAMESPACE"
  k create namespace "$NAMESPACE"
  k -n "$OPERATOR_NAMESPACE" create -f - <<YAML
apiVersion: v1
kind: Secret
metadata: {name: stores}
stringData:
  pg: $pg
  url: postgres://postgres:$pg@postgres.$OPERATOR_NAMESPACE.svc.cluster.local:5432/postgres?sslmode=disable
  access: aaso
  s3: $(openssl rand -hex 16)
  admin: $(openssl rand -hex 32)
  gateway: $(openssl rand -hex 32)
  mcp: $(openssl rand -hex 32)
YAML
  k -n "$OPERATOR_NAMESPACE" apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: postgres}
spec:
  selector: {matchLabels: {app: postgres}}
  template:
    metadata: {labels: {app: postgres}}
    spec:
      containers:
        - name: postgres
          image: "$POSTGRES"
          env: [{name: POSTGRES_PASSWORD, valueFrom: {secretKeyRef: {name: stores, key: pg}}}]
          readinessProbe: {exec: {command: [pg_isready, -h, 127.0.0.1, -U, postgres]}, periodSeconds: 2}
---
apiVersion: v1
kind: Service
metadata: {name: postgres}
spec: {selector: {app: postgres}, ports: [{port: 5432}]}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: s3}
spec:
  selector: {matchLabels: {app: s3}}
  template:
    metadata: {labels: {app: s3}}
    spec:
      # The bucket: a folder of the posix backend.
      initContainers:
        - {name: bucket, image: "$S3", command: [mkdir, -p, /data/sessions], volumeMounts: [{name: data, mountPath: /data}]}
      containers:
        - name: s3
          image: "$S3"
          args: [posix, /data]
          env:
            - {name: ROOT_ACCESS_KEY, valueFrom: {secretKeyRef: {name: stores, key: access}}}
            - {name: ROOT_SECRET_KEY, valueFrom: {secretKeyRef: {name: stores, key: s3}}}
          readinessProbe: {tcpSocket: {port: 7070}, periodSeconds: 2}
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, emptyDir: {}}]
---
apiVersion: v1
kind: Service
metadata: {name: s3}
spec: {selector: {app: s3}, ports: [{port: 7070}]}
YAML
  rollout "$OPERATOR_NAMESPACE" deployment/postgres 240
  rollout "$OPERATOR_NAMESPACE" deployment/s3 240
}

# Sets repository and tag to images of this working tree that are in every node. The tag follows
# the content, so that an upgrade rolls the pods exactly when an image changed.
build() {
  local image ids=''
  repository=aaso.local/any-agents-session
  for image in operator wrapper gvisor; do
    # Without provenance: kind cannot load an index with an attestation.
    docker build --provenance=false -f "$root/images/$image/Dockerfile" -t "$repository-$image:build" "$root"
    ids+=$(docker image inspect -f '{{.Id}}' "$repository-$image:build")
  done
  tag=dev-$(cksum <<<"$ids" | cut -d' ' -f1)
  for image in operator wrapper gvisor; do
    docker tag "$repository-$image:build" "$repository-$image:$tag"
    kind load docker-image "$repository-$image:$tag" --name "$CLUSTER_NAME"
  done
}

operator() {
  local repository=$PUBLISHED/any-agents-session tag=$OPERATOR_VERSION deployment
  local chart=("oci://$PUBLISHED/charts/any-agents-session-operator" --version "$OPERATOR_VERSION")
  if [[ -z $OPERATOR_VERSION ]]; then
    build
    chart=("$root/charts/any-agents-session-operator")
  fi
  local from_sessions="namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: $NAMESPACE}}"
  # apiIngressFrom, mcpIngressFrom and webhookIngressFrom: the pods of the cases of run.sh.
  h upgrade --install "$RELEASE" "${chart[@]}" -n "$OPERATOR_NAMESPACE" -f - ${EXTRA_VALUES:+-f "$EXTRA_VALUES"} <<YAML
image: {repository: $repository-operator, tag: "$tag"}
namespaces: [$NAMESPACE]
serviceNamespaces: [$OPERATOR_NAMESPACE]
adminToken: {secretFrom: {name: stores, value: admin}}
mcpGatewayKey: {secretFrom: {name: stores, value: gateway}}
database: {url: {secretFrom: {name: stores, value: url}}}
s3:
  endpoint: http://s3.$OPERATOR_NAMESPACE.svc.cluster.local:7070
  bucket: sessions
  accessKey: {secretFrom: {name: stores, value: access}}
  secretKey: {secretFrom: {name: stores, value: s3}}
controller: {replicas: $REPLICAS, gvisorImage: {repository: $repository-gvisor, tag: "$tag"}}
api: {replicas: $REPLICAS}
mcpGateway: {replicas: $REPLICAS}
webhook: {enabled: true, replicas: $REPLICAS}
mcpServer: {enabled: true, auth: {token: {secretFrom: {name: stores, value: mcp}}}}
chat: {enabled: true}
networkPolicy:
  enabled: true
  apiIngressFrom:
    - $from_sessions
      podSelector: {matchLabels: {any-agents.io/role: agent, any-agents.io/history-reader: "true"}}
  mcpIngressFrom:
    - $from_sessions
      podSelector: {matchLabels: {aaso-test-mcp-client: "true"}}
  webhookIngressFrom:
    - $from_sessions
      podSelector: {matchLabels: {aaso-test-app: mcp}}
YAML
  for deployment in $(k -n "$OPERATOR_NAMESPACE" get deployment -l "app.kubernetes.io/instance=$RELEASE" -o name); do
    rollout "$OPERATOR_NAMESPACE" "$deployment" 300
  done
}

case ${1:-up} in
up)
  trap diagnose EXIT
  cluster
  cilium
  services
  operator
  ;;
operator)
  trap diagnose EXIT
  operator
  ;;
run) # run.sh takes the current context
  [[ $(kubectl --kubeconfig "$KC" config current-context) == "$context" ]] ||
    { echo "the current context of $KC is not $context" >&2; exit 2; }
  KUBECONFIG=$KC exec bash "$root/test/cluster/run.sh" "${@:2}"
  ;;
down)
  # The volumes of the Sessions are root's: emptied from a node, then the Docker volume goes.
  docker exec "$CLUSTER_NAME-control-plane" find /shared -mindepth 1 -delete 2>/dev/null || true
  kind delete cluster --name "$CLUSTER_NAME" --kubeconfig "$KC"
  docker volume rm -f "$volume" >/dev/null
  ;;
*)
  echo "up.sh [up|operator|run [case...]|down], not '$1'" >&2
  exit 2
  ;;
esac
