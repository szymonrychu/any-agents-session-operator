#!/usr/bin/env bash
# Writes secrets.yaml for helmfile without a terminal and without showing a value: every value
# goes from openssl or kubectl straight into the file, never through argv or the environment.
set +x
set -euo pipefail
umask 077

die() { echo "make-secrets: $*" >&2; exit 1; }
usage() {
  cat >&2 <<'USAGE'
usage: make-secrets.sh [--pull-secret-from NAMESPACE/SECRET] [--force]
  --pull-secret-from  copy the .dockerconfigjson of an existing Secret
  --force             replace an existing secrets.yaml (all tokens in it are new)
USAGE
  exit 2
}
ref() { [[ "$1" =~ ^[a-z0-9.-]+/[a-z0-9.-]+$ ]] || die "want NAMESPACE/SECRET, got '$1'"; }
token() { openssl rand -hex 32 | tr -d '\n'; }

pull=""
force=0
while [ $# -gt 0 ]; do
  case "$1" in
  --pull-secret-from) [ $# -ge 2 ] || usage; ref "$2"; pull="$2"; shift 2 ;;
  --force) force=1; shift ;;
  *) usage ;;
  esac
done

root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/secrets.yaml"
git -C "$root" check-ignore -q secrets.yaml || die "git does not ignore secrets.yaml here (or it is tracked): not writing it"
[ "$force" = 1 ] || [ ! -e "$out" ] || die "secrets.yaml exists; --force replaces it"

tmp="$(mktemp "$out.tmp.XXXXXX")"
trap 'rm -f "$tmp"' EXIT
{
  printf 'adminToken:\n  value: "'
  token
  printf '"\nmcpGatewayKey:\n  value: "'
  token
  printf '"\n'
  if [ -n "$pull" ]; then
    printf 'imagePullSecret:\n  value: |\n'
    kubectl -n "${pull%/*}" get secret "${pull#*/}" -o 'go-template={{index .data ".dockerconfigjson" | base64decode}}' |
      sed 's/^/    /' || die "cannot read Secret $pull"
    printf '\n'
  fi
} >"$tmp"
[ -z "$pull" ] || grep -q '"auths"' "$tmp" || die "Secret $pull has no .dockerconfigjson"

if [ "$force" = 1 ]; then
  mv -f "$tmp" "$out"
else
  # A link fails on a file made meanwhile.
  ln "$tmp" "$out" || die "secrets.yaml appeared meanwhile"
fi
echo "make-secrets: wrote $out (mode 0600)"
