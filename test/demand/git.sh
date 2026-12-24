# shellcheck shell=bash
# shellcheck disable=SC2154,SC2034 # variables shared with run.sh
# git in a session pod, through the proxy, with a token it never holds. run.sh sources this. No
# model is asked. For each repository: GIT_REPOS its https URL (ending in .git), GIT_OTHERS one
# that exists and no rule names, GIT_SECRETS a Secret of NAMESPACE whose key GIT_SECRET_KEY holds
# the base64 of "<user>:<token>". Space separated.

GIT_SECRET_KEY=${GIT_SECRET_KEY:-token}
read -r -a repos <<<"${GIT_REPOS:-}"
read -r -a others <<<"${GIT_OTHERS:-}"
read -r -a secrets <<<"${GIT_SECRETS:-}"
((${#repos[@]} > 0 && ${#others[@]} == ${#repos[@]} && ${#secrets[@]} == ${#repos[@]})) || {
  echo 'set GIT_REPOS, GIT_OTHERS and GIT_SECRETS, one of each per repository' >&2
  rm -rf "$tmp"
  exit 2
}

egress() { # name with|without: fetch only, so nothing can be pushed
  local i host path inject
  printf 'apiVersion: any-agents.io/v1alpha1\nkind: AgentHttpEgress\nmetadata: {name: %s, labels: {aaso-test: "true"}}\nspec:\n  rules:\n' "$1"
  for i in "${!repos[@]}"; do
    host=${repos[i]#https://} path=/${repos[i]#https://*/} inject=''
    [[ $2 == without ]] || inject=", inject: {name: Authorization, prefix: \"Basic \", secretKeyRef: {name: ${secrets[i]}, key: $GIT_SECRET_KEY}}"
    printf '    - {host: %s, methods: [GET, POST], paths: ["%s/info/refs", "%s/git-upload-pack"]%s}\n' "${host%%/*}" "$path" "$path" "$inject"
  done
}
agit() { in_agent "export GIT_TERMINAL_PROMPT=0; $1" 2>&1; }
# shellcheck disable=SC2016 # run in the agent
new_repo='d=$(mktemp -d) && git init -q $d && git -C $d -c user.name=e2e -c user.email=e2e@example.invalid commit -q --allow-empty -m e2e'
check_git() {
  local i out branch=aaso-test-$RANDOM$RANDOM
  egress aaso-test-git with | apply || fail 'the egress rules were not applied'
  egress aaso-test-nogit without | apply || fail 'the egress rules were not applied'
  agent nogit aaso-test 1 <<<'egressRefs: [aaso-test-nogit]'
  start 'pod hold' nogit
  reported >/dev/null
  for i in "${!repos[@]}"; do
    if out=$(agit "$new_repo && git -C \$d push --dry-run '${repos[i]}' HEAD:refs/heads/$branch"); then
      fail "control: push without the token succeeded to ${repos[i]}"
    fi
    check "control: without the token it failed for another reason: $out" grep -qiE 'could not read Username|Authentication failed|error: 401' <<<"$out"
  done
  agent git aaso-test 1 <<<'egressRefs: [aaso-test-git]'
  start 'pod hold' git
  reported >/dev/null
  outside_pod aaso-test-outside
  for i in "${!repos[@]}"; do
    check "control: ${others[i]} does not exist" outside_gets aaso-test-outside '200 0' "${others[i]}/info/refs?service=git-upload-pack"
    check "ls-remote with the token: ${repos[i]}" agit "git ls-remote '${repos[i]}' HEAD >/dev/null"
    check "shallow clone and push --dry-run: ${repos[i]}" agit "d=\$(mktemp -d) && git clone -q --depth 1 '${repos[i]}' \$d && git -C \$d push --dry-run -q origin HEAD:refs/heads/$branch"
    out=$(agit "git ls-remote '${repos[i]}' refs/heads/$branch") || fail 'the branch cannot be listed'
    check "something was pushed: $out" test -z "$out"
    check 'the proxy does not refuse a repository no rule names' test \
      "$(in_agent "curl -s -o /dev/null -m 20 -w '%{http_code}' '${others[i]}/info/refs?service=git-upload-pack'; true")" = 403
  done
  check 'a token in env, processes or files of the agent' clean dump_agent
}
