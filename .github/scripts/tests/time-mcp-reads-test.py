#!/usr/bin/env python3
"""Self-test for Darling/tools/time-mcp-reads.py (#10405). Run: python -I .github/scripts/tests/time-mcp-reads-test.py

A fake MCP server (the standard library's HTTP server) serves tools/list and tools/call over JSON and over an event stream and checks the
bearer token. The script runs as a child process against it, as an operator would run it. The checks: a read tool is timed twice, a write
tool is never called, a tool with an argument nothing fills is listed as not timed, a timeout is recorded as one, the id from an earlier
read reaches get_store_query_history (with 336 hours among its ranges), analyze_server only runs with as_of, the script refuses to start
when no tool carries a hint, and the token appears in no stdout, no stderr and no output file."""
import glob
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "..", "..", "Darling", "tools", "time-mcp-reads.py")
TOKEN = "s3cr3t-token-VALUE-0123456789"
failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def hours_schema(extra=None, required=None):
    props = {"server_name": {"type": "string"}, "hours_back": {"type": "integer", "maximum": 2160}}
    props.update(extra or {})
    return {"type": "object", "properties": props, "required": required or []}


def tool(name, schema=None, read=True, hint=True, destructive=False):
    t = {"name": name, "description": "", "inputSchema": schema or {"type": "object", "properties": {}}}
    if hint:
        t["annotations"] = {"readOnlyHint": read, "destructiveHint": destructive}
    return t


TOOLS = [
    tool("list_servers"),
    tool("get_wait_stats", hours_schema()),
    tool("get_fleet_summary"),
    tool("kill_session", hours_schema(), read=False, destructive=True),
    tool("purge_now", read=False, destructive=True),
    tool("wait_for_investigation_requests"),
    tool("get_unclassified", hint=False),
    tool("get_needs_an_id", {"type": "object", "properties": {"widget_id": {"type": "integer"}}, "required": ["widget_id"]}),
    tool("get_slow_read"),
    tool("get_store_query_stats"),
    tool("get_store_query_history", {"type": "object", "properties": {"query_id": {"type": "string"}, "hours_back": {"type": "integer"}}}),
    tool("analyze_server", hours_schema({"as_of": {"type": "string"}})),
    tool("get_streamed"),
    tool("get_echo"),
]
SERVERS = [{"server_name": "alpha", "status": "Online", "engine_kind": "sqlserver"},
           {"server_name": "beta", "status": "Online", "engine_kind": "sqlserver"},
           {"server_name": "gone", "status": "Disabled", "engine_kind": "sqlserver"}]


def make_server(tools, require_token=True):
    state = {"calls": [], "tokens_seen": set()}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def handle(self):
            try:
                super().handle()
            except OSError:
                pass  # the client gave up on the slow tool, which is the point of that tool

        def _send(self, code, body, content_type="application/json"):
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            state["tokens_seen"].add(self.headers.get("Authorization"))
            if require_token and self.headers.get("Authorization") != "Bearer " + TOKEN:
                self.send_response(401)
                self.send_header("WWW-Authenticate", "Bearer")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method, mid = message.get("method"), message.get("id")
            if mid is None:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if method == "initialize":
                result = {"protocolVersion": "2025-03-26", "capabilities": {}, "serverInfo": {"name": "fake", "version": "1"}}
            elif method == "tools/list":
                result = {"tools": tools}
            else:
                name, arguments = message["params"]["name"], message["params"].get("arguments", {})
                state["calls"].append((name, arguments))
                if name == "get_slow_read":
                    time.sleep(1.2)
                payload = {"status": "ok", "rows": [{"n": 1}, {"n": 2}]}
                if name == "list_servers":
                    payload = {"server_count": len(SERVERS), "servers": SERVERS}
                if name == "get_store_query_stats":
                    payload = {"statements": [{"query_id": "-8123456789012345678", "calls": 3}]}
                if name == "get_unclassified":
                    payload = {"status": "empty"}
                result = {"content": [{"type": "text", "text": json.dumps(payload)}], "isError": False}
                if name == "get_echo":
                    # a server or proxy that reflects the request headers into its error text
                    result = {"content": [{"type": "text", "text": "bad request, headers: Authorization: " + self.headers["Authorization"]}],
                              "isError": True}
                if name == "get_streamed":
                    body = "event: message\ndata: " + json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}) + "\n\n"
                    self._send(200, body, "text/event-stream")
                    return
            self._send(200, json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}))

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd, state


def run_script(url, out_dir, extra=(), env_token=TOKEN, option_token=None):
    env = {k: v for k, v in os.environ.items() if k not in ("PM_MCP_TOKEN", "PM_MCP_URL")}
    if env_token:
        env["PM_MCP_TOKEN"] = env_token
    cmd = [sys.executable, "-I", script, "--url", url, "--out-dir", out_dir, "--pause", "0", "--hours", "1,4"] + list(extra)
    if option_token:
        cmd += ["--token", option_token]
    return subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=120)


def all_text(out_dir, proc):
    parts = [proc.stdout, proc.stderr]
    for f in glob.glob(os.path.join(out_dir, "*")):
        with open(f, encoding="utf-8") as fh:
            parts.append(fh.read())
    return "\n".join(parts)


with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server(TOOLS)
    url = "http://127.0.0.1:%d/" % httpd.server_address[1]
    proc = run_script(url, out, ["--timeout", "0.5"])
    check("exit code", proc.returncode, 0)
    names = [c[0] for c in state["calls"]]
    documents = glob.glob(os.path.join(out, "*.json"))
    check("one json file", len(documents), 1)
    data = json.load(open(documents[0], encoding="utf-8"))
    calls = data["calls"]

    # a read tool is timed twice, for every enabled server and every range
    waits = [c for c in calls if c["tool"] == "get_wait_stats"]
    check("get_wait_stats rows: 2 servers x 2 ranges", sorted((c["server"], c["arguments"]["hours_back"]) for c in waits),
          [("alpha", 1), ("alpha", 4), ("beta", 1), ("beta", 4)])
    check("get_wait_stats server calls: first and repeat", names.count("get_wait_stats"), 8)
    check("every wait row has a first and a repeat", all(c["first_ms"] is not None and c["repeat_ms"] is not None for c in waits), True)
    check("no-server read is called twice", names.count("get_fleet_summary"), 2)
    check("a disabled server is not called", any(c.get("arguments", {}).get("server_name") == "gone" for _, c in state["calls"]), False)

    # a write, a server action, purge_now, a waiting tool and an unhinted tool are never called
    for never in ("kill_session", "purge_now", "wait_for_investigation_requests", "get_unclassified"):
        check("never called: " + never, never in names, False)
    skipped = {s["tool"]: s["reason"] for s in data["skipped"]}
    check("skipped lists the write", "kill_session" in skipped, True)
    check("skipped lists the unhinted tool", "no readOnlyHint" in skipped.get("get_unclassified", ""), True)
    check("skipped lists the waiting tool", "wait_for_investigation_requests" in skipped, True)

    # a tool with an argument nothing fills is listed as not timed with the argument it needed
    needs = [n for n in data["not_timed"] if n["tool"] == "get_needs_an_id"]
    check("not timed lists the unfillable tool", [n["needs"] for n in needs], [["widget_id"]])
    check("unfillable tool is never called", "get_needs_an_id" in names, False)

    # a timeout is recorded as one, and its repeat is not made
    slow = [c for c in calls if c["tool"] == "get_slow_read"]
    check("timeout outcome", [c["outcome"] for c in slow], ["timeout"])
    check("timeout is over the bar", [c["over_bar"] for c in slow], [True])
    check("timeout gets no repeat", names.count("get_slow_read"), 1)

    # the id from an earlier read reaches get_store_query_history, and 336 hours is among its ranges
    history = [c for c in state["calls"] if c[0] == "get_store_query_history"]
    with_id = sorted({c[1]["hours_back"] for c in history if "query_id" in c[1]})
    without_id = sorted({c[1]["hours_back"] for c in history if "query_id" not in c[1]})
    check("history with an id: ranges", with_id, [1, 4, 336])
    check("history without an id: ranges", without_id, [1, 4, 336])
    check("history id is the first row's query_id", {c[1]["query_id"] for c in history if "query_id" in c[1]}, {"-8123456789012345678"})
    check("the source read ran before the history read", names.index("get_store_query_stats") < names.index("get_store_query_history"), True)

    # analyze_server only runs with as_of
    analyze = [c for c in state["calls"] if c[0] == "analyze_server"]
    check("analyze_server is called", len(analyze) > 0, True)
    check("analyze_server always carries as_of", all("as_of" in c[1] for c in analyze), True)

    # an event-stream reply is read
    streamed = [c for c in calls if c["tool"] == "get_streamed"]
    check("event stream reply parsed", [c["outcome"] for c in streamed], ["ok"])

    # a server that echoes the token back in an error: the call is recorded as a tool error, with the token masked
    echo = [c for c in calls if c["tool"] == "get_echo"]
    check("echoing tool is a tool error", [c["outcome"] for c in echo], ["tool_error"])
    check("echoed token is masked in the record", all("***" in (c["detail"] or "") for c in echo), True)

    # the Markdown ranks the slowest first and marks the call over the bar
    md = open(glob.glob(os.path.join(out, "*.md"))[0], encoding="utf-8").read()
    first_row = [l for l in md.splitlines() if l.startswith("| 1 |")]
    check("markdown ranks the timeout first", len(first_row) == 1 and "get_slow_read" in first_row[0] and "**OVER**" in first_row[0], True)

    # the token reaches the server and nowhere else
    check("token sent as a bearer header", state["tokens_seen"], {"Bearer " + TOKEN})
    check("token absent from stdout, stderr and output files", TOKEN in all_text(out, proc), False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # a wrong token: the run stops at the first refusal, calls no tool, and does not print either token
    httpd, state = make_server(TOOLS)
    url = "http://127.0.0.1:%d/" % httpd.server_address[1]
    proc = run_script(url, out, option_token="WRONG-" + TOKEN, env_token=None)
    check("wrong token exits non-zero", proc.returncode != 0, True)
    check("wrong token calls no tool", state["calls"], [])
    check("wrong token not echoed", ("WRONG-" + TOKEN) in all_text(out, proc), False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # a server that stamps no hints: refuse to start, call nothing
    httpd, state = make_server([tool(t["name"], t["inputSchema"], hint=False) for t in TOOLS])
    url = "http://127.0.0.1:%d/" % httpd.server_address[1]
    proc = run_script(url, out)
    check("no hints: refuses to start", proc.returncode, 2)
    check("no hints: nothing called", state["calls"], [])
    check("no hints: says why", "Refusing to start" in proc.stdout, True)
    httpd.shutdown()

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("time-mcp-reads-test: all checks passed")
