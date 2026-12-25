"""Loads one copy of the API: 8 readers of the full history and 32 event streams at once.

Run in a pod by history-load and data-load: API, namespace, seconds, then uid and session of two runs as
arguments; the two pool tokens on stdin, one a line, in the order of the runs. It prints one
JSON line of counts, never a token or an event. With an MCP address as an eighth argument, and the static
MCP token as a third line, the readers read over MCP: history_get view=full to its end, and every
cut event whole with event_get.
"""
import http.client
import json
import sys
import threading
import time
import urllib.error
import urllib.request

READERS, STREAMS = 8, 32
api, namespace, seconds, uid_a, session_a, uid_b, session_b = sys.argv[1:8]
mcp = sys.argv[8] if len(sys.argv) > 8 else ""
runs = [(uid_a, session_a), (uid_b, session_b)]
tokens = [sys.stdin.readline().strip(), sys.stdin.readline().strip()]
mcp_token = sys.stdin.readline().strip() if mcp else ""
end = time.time() + float(seconds)
# 600 s for the streams at 180 s of load: one that reads slowly still ends, and the 1500 s of the
# nightly's load phase are kept (989 s in a run whose client was throttled).
stream_end = end + 420
lock = threading.Lock()


def totals():
    return {"done": 0, "failed": 0, "busy": 0, "cut": 0, "bytes": 0, "errors": [], "events": [set(), set()]}


readers, streams = totals(), totals()


def add(into, key, n=1):
    with lock:
        into[key] += n


def open_url(into, url, token=None):
    """The answer of a GET; a 503 is waited out and counted."""
    headers = {"Authorization": "Bearer " + token} if token else {}
    for attempt in range(60):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=120)
        except urllib.error.HTTPError as error:
            if error.code != 503 or attempt == 59:
                raise
            add(into, "busy")
            time.sleep(1)


def read_run(which):
    events, after = 0, None
    while True:
        url = "%s/v1/history/%s/1?view=full" % (api, runs[which][0])
        with open_url(readers, url + ("" if after is None else "&after=%d" % after)) as answer:
            data = answer.read()
        add(readers, "bytes", len(data))
        page = json.loads(data)
        events += len(page["events"])
        after = page.get("next")
        if after is None:
            return events


def call(tool, args):
    """The text blocks of one MCP tool call."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}})
    head = {"Authorization": "Bearer " + mcp_token, "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream"}
    for attempt in range(60):
        try:
            with urllib.request.urlopen(urllib.request.Request(mcp, body.encode(), head), timeout=120) as answer:
                data = answer.read()
            break
        except urllib.error.HTTPError as error:
            if error.code != 503 or attempt == 59:
                raise
            add(readers, "busy")
            time.sleep(1)
    add(readers, "bytes", len(data))
    result = json.loads(data)["result"]
    if result.get("isError"):
        raise RuntimeError(tool + ": " + result["content"][0]["text"][:100])
    return [block["text"] for block in result["content"]]


def read_mcp(which):
    events, after, uid = 0, None, runs[which][0]
    while True:
        args = {"uid": uid, "run": 1, "view": "full"}
        page = json.loads(call("history_get", args if after is None else dict(args, after=after))[0])
        for event in page["events"]:
            events += 1
            offset = 0 if event.get("cut") else None
            while offset is not None:
                parts = call("event_get", {"uid": uid, "run": 1, "seq": int(event["id"].split(".")[1]), "offset": offset})
                offset = json.loads(parts[1])["next"] if len(parts) > 1 else None
        after = page.get("next")
        if after is None:
            return events


def read_stream(which):
    """The API cuts a client that does not take an event within 10 s, as a busy one here may be, again
    and again. As docs/api.md says it resumes by its last id, and still gets every event once."""
    ids, seen, size, idle = [], set(), 0, 0
    url = "%s/v1/events?namespace=%s&session=%s&follow=false" % (api, namespace, runs[which][1])
    while time.time() < stream_end:
        # The unfinished line in pieces: copying a 700 kB one again on each 4 kB read is quadratic.
        before, parts, new = len(ids), [], None
        try:
            with open_url(streams, url + ("&after=" + ids[-1] if ids else ""), tokens[which]) as answer:
                # Not line by line: that takes a cut between two chunks for the end.
                while data := answer.read1(1 << 16):
                    size += len(data)
                    first, *more = data.split(b"\n")
                    parts.append(first)
                    for piece in more:
                        line, parts = b"".join(parts), [piece]
                        if line.startswith(b"id: "):
                            new = line[4:].decode()
                        elif not line and new:
                            if new in seen:
                                raise RuntimeError("an event came twice")
                            seen.add(new)
                            ids.append(new)
                            new = None
                    if time.time() >= stream_end:
                        break
                else:
                    add(streams, "bytes", size)
                    return len(ids)
        except http.client.IncompleteRead:
            add(streams, "cut")
            idle = 0 if len(ids) > before else idle + 1
            if idle == 3:
                raise RuntimeError("3 connections with no new event after %s" % ids[-1:])
    raise RuntimeError("out of time after %s" % ids[-1:])


def loop(into, read, which):
    while True:
        try:
            events = read(which)
            with lock:
                into["done"] += 1
                into["events"][which].add(events)
        except Exception as error:  # every failure is counted, the status line says which
            with lock:
                into["failed"] += 1
                into["errors"].append(str(error)[:200])
            time.sleep(1)
        if time.time() >= end:
            return


threads = [threading.Thread(target=loop, args=(readers, read_mcp if mcp else read_run, i % 2)) for i in range(READERS)]
threads += [threading.Thread(target=loop, args=(streams, read_stream, i % 2)) for i in range(STREAMS)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
for result in (readers, streams):
    result["events"] = [sorted(counts) for counts in result["events"]]
    result["errors"] = sorted(set(result["errors"]))[:10]
print(json.dumps({"readers": readers, "streams": streams}))
