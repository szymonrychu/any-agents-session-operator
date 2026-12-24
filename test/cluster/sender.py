"""Events for the Webhooks of tr-payloads and tr-memory, sent from a pod in the cluster: the shapes
GitHub, GitLab, Grafana and a sender with its own signature header send, with HOOK_SECRET. It prints only statuses
and trigger ids, never a header or the secret.

send <url> <shape> <login> <title> [comment]   prints "<status> <trigger id or ->"
big <url> <login> <bytes>                      the same for one large body
flood <url> <bytes> <signed> <unsigned>        all at once; prints the statuses of each kind
"""
import collections
import hashlib
import hmac
import http.client
import json
import os
import sys
import threading
import urllib.parse
import uuid

REPO = {"id": 1, "name": "demo", "full_name": "example/demo", "private": False}
USER = {"login": "someone", "id": 2, "type": "User"}


def issue(title):
    return {"number": 7, "title": title, "body": None, "state": "open", "user": USER,
            "labels": [{"id": 3, "name": "agent"}], "milestone": None, "assignee": None}


def build(shape, title, comment=""):
    """(login, headers, body) of one event; a shape ending in -no is one the filter refuses."""
    kind, _, refused = shape.partition(":")
    no = refused == "no"
    if kind == "github-issue":
        return "hmac", {"X-GitHub-Event": "issues", "X-GitHub-Delivery": str(uuid.uuid4())}, {
            "action": "closed" if no else "opened", "issue": issue(title), "repository": REPO, "sender": USER}
    if kind == "github-comment":
        return "hmac", {"X-GitHub-Event": "issue_comment", "X-GitHub-Delivery": str(uuid.uuid4())}, {
            "action": "deleted" if no else "created", "issue": issue(title),
            "comment": {"id": 4, "body": comment, "user": USER}, "repository": REPO, "sender": USER}
    if kind == "gitlab-issue":
        return "gitlab", {"X-Gitlab-Event": "Issue Hook"}, {
            "object_kind": "issue", "event_type": "issue", "user": {"username": "someone"},
            "project": {"id": 1, "path_with_namespace": "example/demo"},
            "object_attributes": {"iid": 7, "title": title, "description": None, "action": "close" if no else "open"}}
    if kind == "grafana":
        status = "resolved" if no else "firing"
        return "bearer", {}, {
            "receiver": "agents", "status": status, "title": title, "state": "alerting", "version": "1",
            "alerts": [{"status": status, "labels": {"alertname": title}, "annotations": {},
                        "startsAt": "2026-01-01T00:00:00Z", "endsAt": "0001-01-01T00:00:00Z", "values": None}],
            "groupLabels": {}, "commonLabels": {"alertname": title}}
    if kind == "custom":
        return "hmac-custom", {}, {"level": 3 if no else 1, "title": title}
    raise ValueError("unknown shape " + shape)


def login_headers(login, secret, body):
    if login == "none":
        return {}
    if login.startswith("hmac"):
        digest = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
        name = "X-Signature-256" if login == "hmac-custom" else "X-Hub-Signature-256"
        return {name: "sha256=" + digest}
    if login == "gitlab":
        return {"X-Gitlab-Token": secret}
    if login == "bearer":
        return {"Authorization": "Bearer " + secret}
    raise ValueError("unknown login " + login)


def post(url, headers, body):
    """(status, trigger id); 000 when no answer came."""
    parts = urllib.parse.urlsplit(url)
    connection = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=120)
    try:
        try:
            connection.request("POST", parts.path, body, dict(headers, **{"Content-Type": "application/json"}))
        except (BrokenPipeError, ConnectionResetError):
            pass  # a refusal may come before the body was taken
        answer = connection.getresponse()
        data = answer.read()
    except (OSError, http.client.HTTPException):
        return "000", "-"
    finally:
        connection.close()
    try:
        return str(answer.status), json.loads(data)["trigger"] or "-"
    except (ValueError, KeyError, TypeError):
        return str(answer.status), "-"


def event(url, shape, login, secret, title, comment=""):
    """One event; login "right" is that of its shape, "wrong" its scheme with another secret."""
    scheme, headers, body = build(shape, title, comment)
    raw = json.dumps(body).encode()
    if login == "wrong":
        secret = secret + "x"
    if login != "none":
        headers.update(login_headers(scheme, secret, raw))
    return post(url, headers, raw)


def large(size):
    head, tail = b'{"n":1,"pad":"', b'"}'
    return head + b"a" * (size - len(head) - len(tail)) + tail


def flood(url, secret, size, signed, unsigned):
    body = large(size)  # one object for all senders
    signature = login_headers("hmac", secret, body)
    got = {"signed": collections.Counter(), "unsigned": collections.Counter()}
    lock = threading.Lock()

    def one(kind, headers):
        status = post(url, headers, body)[0]
        with lock:
            got[kind][status] += 1

    threads = [threading.Thread(target=one, args=("signed", signature)) for _ in range(signed)]
    threads += [threading.Thread(target=one, args=("unsigned", {})) for _ in range(unsigned)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return got


def main(args):
    secret = os.environ["HOOK_SECRET"]
    command, url = args[0], args[1]
    if command == "send":
        print(*event(url, args[2], args[3], secret, args[4], args[5] if len(args) > 5 else ""))
    elif command == "big":
        body = large(int(args[3]))
        print(*post(url, login_headers(args[2], secret, body) if args[2] != "none" else {}, body))
    elif command == "flood":
        print(json.dumps(flood(url, secret, int(args[2]), int(args[3]), int(args[4]))))
    else:
        sys.exit("unknown command " + command)


if __name__ == "__main__":
    main(sys.argv[1:])
