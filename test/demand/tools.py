"""The MCP server of the checks with the real Claude Code: notes kept in memory, pages of a given
size whose last word GET /words tells, and tools with large answers. GET /notes reads the notes,
POST /notes replaces them.
"""
import base64
import json
import random
import secrets
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PAGE, BIG = 40000, 60000
PIXEL = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
NOTES = []
WORDS = {kind: "word-" + secrets.token_hex(4) for kind in ("plain", "json", "base64", "chinese", "big")}


def filled(head, unit, tail, size):
    """head, as many whole units as fit, spaces, tail: exactly size bytes of UTF-8."""
    room = size - len(head.encode()) - len(tail.encode())
    out = []
    while True:
        more = unit()
        if len(more.encode()) > room:
            return head + "".join(out) + " " * room + tail
        room -= len(more.encode())
        out.append(more)


def page(kind):
    end = " The last word of this page is " + WORDS[kind]
    words = ("the", "run", "read", "file", "test", "passed", "tool", "session", "with", "exit")
    if kind == "json":
        seq = iter(range(1, 1 << 30))
        return filled('{"events":[', lambda: '{"id":"1.%d","type":"agent.tool_result","name":"Bash","text":"ok %s"},'
                      % (next(seq), random.choice(words)), '{"last":"%s"}]}' % end.strip(), PAGE)
    if kind == "base64":
        return filled("", lambda: base64.b64encode(secrets.token_bytes(57)).decode() + "\n", "\n" + end, PAGE)
    if kind == "chinese":
        return filled("", lambda: chr(random.randint(0x4E00, 0x9FA5)), end, PAGE)
    return filled("", lambda: random.choice(words) + " ", end, BIG if kind == "big" else PAGE)


def texts(*values):
    return [{"type": "text", "text": v} for v in values]


def content(name, args):
    if name == "notes_read":
        return texts("\n".join(NOTES) or "no notes yet")
    if name == "notes_add":
        NOTES.append(str(args.get("text", "")))
        return texts("kept")
    if name == "page" and args.get("kind") in WORDS:
        return texts(page(args["kind"]))
    if name == "big":
        return texts("d" * 100000)
    if name == "blocks":
        return texts("h" * 60000, "i" * 60000)
    if name == "image":
        return texts("j" * 100000) + [{"type": "image", "data": PIXEL, "mimeType": "image/png"}]
    return None


def schema(**properties):
    return {"type": "object", "properties": properties, "required": list(properties)}


TOOLS = [{"name": name, "description": text, "inputSchema": shape} for name, text, shape in (
    ("notes_read", "Read every note, oldest first.", schema()),
    ("notes_add", "Add one note.", schema(text={"type": "string"})),
    ("page", "One page of test text of a kind.", schema(kind={"type": "string", "enum": list(WORDS)})),
    ("big", "Answers 100000 characters.", schema()),
    ("blocks", "Answers two text blocks.", schema()),
    ("image", "Answers a long text and an image.", schema()))]


class Handler(BaseHTTPRequestHandler):
    def answer(self, status, body=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        if data:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/notes":
            return self.answer(200, NOTES)
        if self.path == "/words":
            return self.answer(200, WORDS)
        self.answer(405)

    do_DELETE = do_GET

    def do_POST(self):
        message = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
        if self.path == "/notes":
            NOTES[:] = message
            return self.answer(200, NOTES)
        if "id" not in message:
            return self.answer(202)
        method, params = message.get("method"), message.get("params") or {}
        result = None
        if method == "initialize":
            result = {"protocolVersion": params.get("protocolVersion"), "capabilities": {"tools": {}},
                      "serverInfo": {"name": "aaso-test-tools", "version": "1"}}
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            blocks = content(params.get("name"), params.get("arguments") or {})
            result = None if blocks is None else {"content": blocks}
        out = {"jsonrpc": "2.0", "id": message["id"]}
        if result is None:
            out["error"] = {"code": -32601, "message": "unknown method or tool"}
        else:
            out["result"] = result
        self.answer(200, out)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
