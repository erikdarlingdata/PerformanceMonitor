#!/usr/bin/env python3
"""Self-test for Darling/tools/time-mcp-reads.py (#10405). Run: python -I .github/scripts/tests/time-mcp-reads-test.py

A fake MCP server (the standard library's HTTP server) serves tools/list and tools/call over JSON and over an event stream and checks the
bearer token. The script runs as a child process against it, as an operator would run it. The checks: a read tool is timed twice, a write
tool is never called (by hint, by name, or when the hint lies), the run refuses to start when a write tool is served, a tool with an
argument nothing fills is listed as not timed, a timeout is recorded as one (also when an event stream keeps sending, also on the repeat)
and is cancelled with the server, three failures in a row, a 503, a redirect and the time cap each stop the run, an id from an earlier
read reaches only the tools it belongs to, the id sources go through the same gate as every call, a tool that answers either engine is
timed on both, a malformed reply does not lose the run, and the token appears in no stdout, no stderr and no output file."""
import atexit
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
timings = {}  # what the deadline and cooldown checks saw, printed at the end


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def hours_schema(extra=None, required=None):
    props = {"server_name": {"type": "string"}, "hours_back": {"type": "integer", "maximum": 2160}}
    props.update(extra or {})
    return {"type": "object", "properties": props, "required": required or []}


def server_schema(extra=None, required=None):
    props = {"server_name": {"type": "string"}}
    props.update(extra or {})
    return {"type": "object", "properties": props, "required": required or []}


def tool(name, schema=None, read=True, hint=True, destructive=False):
    t = {"name": name, "description": "", "inputSchema": schema or {"type": "object", "properties": {}}}
    if hint:
        t["annotations"] = {"readOnlyHint": read, "destructiveHint": destructive}
    return t


# Every tool a reader token is served in the main run (no write tool among them), plus the odd ones a server could still list.
READS = [
    tool("list_servers"),
    tool("get_wait_stats", hours_schema()),
    tool("get_fleet_summary"),
    tool("wait_for_investigation_requests"),
    tool("get_unclassified", hint=False),
    tool("get_needs_an_id", {"type": "object", "properties": {"widget_id": {"type": "integer"}}, "required": ["widget_id"]}),
    tool("get_slow_read"),
    tool("get_second_slow"),
    tool("get_drip"),
    tool("get_garbage"),
    tool("get_badcontent"),
    tool("get_store_query_stats"),
    tool("get_store_query_history", {"type": "object", "properties": {"query_id": {"type": "string"}, "hours_back": {"type": "integer"}}}),
    tool("analyze_server", hours_schema({"as_of": {"type": "string"}})),
    tool("get_streamed"),
    tool("get_echo"),
    tool("get_leak_" + TOKEN),
    tool("measure_store_table", {"type": "object", "properties": {"table": {"type": "string"}}}),
    tool("get_personal_tokens"),
    tool("get_pg_stats", server_schema()),
    tool("get_sql_only", server_schema()),
    tool("list_query_tag_rules"),
    tool("list_custom_alert_rules"),
    tool("get_custom_alert_rule", {"type": "object", "properties": {"rule_id": {"type": "integer"}}, "required": ["rule_id"]}),
    tool("get_query_store_top", server_schema()),
    tool("get_qs_plan", server_schema({"database_name": {"type": "string"}, "query_id": {"type": "integer"}, "plan_id": {"type": "integer"}},
                                      ["database_name"])),
]
# What a write looks like in tools/list: a hint that says so, an investigation tool (neither read-only nor destructive), and a write
# name whose hint says read-only.
WRITES = [
    tool("kill_session", hours_schema(), read=False, destructive=True),
    tool("purge_now", read=False, destructive=True),
    tool("claim_investigation_request", read=False, destructive=False),
    tool("reload_config", read=True),
]
SERVERS = [{"server_name": "alpha", "status": "Online", "engine_kind": "sqlserver"},
           {"server_name": "beta", "status": "Online", "engine_kind": "sqlserver"},
           {"server_name": "pgone", "status": "Online", "engine_kind": "postgres"},
           {"server_name": "gone", "status": "Disabled", "engine_kind": "sqlserver"}]


# The deadline of a timeout test and the cooldown after one. --timeout bounds every call of a run (initialize, tools/list and the fast
# tools as well), and loopback calls take milliseconds, so the deadline leaves a margin of hundreds of times for a busy runner. A slow tool
# is held until its case ends (the server's release event, set by shutdown), so a deadline that fires is the only way a slow call ends.
TIMEOUT = 1.0
COOLDOWN = 0.5
HOLD_LIMIT = 60  # a held call that is never released still ends, so a broken case fails instead of hanging
POLL = 0.02


def serve(httpd):
    # The loop looks for shutdown every POLL seconds: at the default of 0.5 s each case's shutdown waited about half a second.
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": POLL}, daemon=True).start()


def make_server(tools, token=TOKEN, behave=None, session_id=None, keepalive=False):
    """behave: tool name -> function(handler, message id, arguments, call number for that tool) that sends the reply and returns True.
    session_id: when given, the reply to initialize carries it as Mcp-Session-Id, as a server that keeps sessions does.
    keepalive: speak HTTP/1.1, so a connection stays open after a reply (#10450). Only for replies that carry a Content-Length.
    state["connections"] counts the TCP connections the server accepted."""
    state = {"calls": [], "ids": [], "notes": [], "tokens_seen": set(), "requests": 0, "connections": 0}
    count = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        if keepalive:
            protocol_version = "HTTP/1.1"

        def setup(self):
            state["connections"] += 1
            super().setup()

        def log_message(self, *a):
            pass

        def handle(self):
            try:
                super().handle()
            except OSError:
                pass  # the client gave up on the slow tool, which is the point of that tool

        def _send(self, code, body, content_type="application/json", extra=None):
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            state["requests"] += 1
            state["tokens_seen"].add(self.headers.get("Authorization"))
            if token is not None and self.headers.get("Authorization") != "Bearer " + token:
                self.send_response(401)
                self.send_header("WWW-Authenticate", "Bearer")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method, mid = message.get("method"), message.get("id")
            if mid is None:
                state["notes"].append(message)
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
                state["ids"].append((name, mid))
                count[name] = count.get(name, 0) + 1
                if behave and name in behave and behave[name](self, mid, arguments, count[name]):
                    return
                if name == "get_slow_read":
                    self.server.release.wait(HOLD_LIMIT)
                payload = {"status": "ok", "rows": [{"n": 1}, {"n": 2}]}
                if name == "list_servers":
                    payload = {"server_count": len(SERVERS), "servers": SERVERS}
                if name == "get_store_query_stats":
                    payload = {"statements": [{"query_id": "-8123456789012345678", "calls": 3}]}
                if name == "get_unclassified":
                    payload = {"status": "empty"}
                if name == "list_query_tag_rules":
                    payload = {"rules": [{"id": 7, "pattern": "x"}]}
                if name == "list_custom_alert_rules":
                    payload = {"rules": [{"id": 42, "name": "y"}]}
                if name == "get_query_store_top":
                    payload = {"queries": [{"database_name": "db1", "query_id": "11", "plan_id": "22"}]}
                if name == "get_pg_stats" and arguments.get("server_name") != "pgone":
                    payload = {"status": "invalid", "message": "this tool reads a PostgreSQL server"}
                if name == "get_sql_only" and arguments.get("server_name") == "pgone":
                    payload = {"status": "not_collected", "message": "the collector does not run on PostgreSQL"}
                result = {"content": [{"type": "text", "text": json.dumps(payload)}], "isError": False}
                if name == "get_echo":
                    # a server or proxy that reflects the request headers into its error text
                    result = {"content": [{"type": "text", "text": "bad request, headers: Authorization: " + self.headers["Authorization"]}],
                              "isError": True}
                if name == "get_badcontent":
                    result = {"content": 5}
                if name == "get_garbage":
                    self._send(200, "[1, 2]")
                    return
                if name == "get_streamed":
                    body = "event: message\ndata: " + json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}) + "\n\n"
                    self._send(200, body, "text/event-stream")
                    return
            self._send(200, json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}),
                       extra={"Mcp-Session-Id": session_id} if session_id and method == "initialize" else None)

    httpd = FakeServer(("127.0.0.1", 0), Handler)
    serve(httpd)
    return httpd, state


class FakeServer(http.server.ThreadingHTTPServer):
    """The fake MCP server. Its slow tools wait on release, which shutdown sets, so a held call lasts until its case ends. A server a
    case did not shut down (the case raised) is shut down at exit."""

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.release = threading.Event()
        self.stopped = False
        LIVE.append(self)

    def shutdown(self):
        if self.stopped:
            return
        self.stopped = True
        self.release.set()
        super().shutdown()
        self.server_close()  # joins the handler threads, which the release has let go


LIVE = []
atexit.register(lambda: [server.shutdown() for server in LIVE])


def url_of(httpd, userinfo=""):
    return "http://%s127.0.0.1:%d/" % (userinfo, httpd.server_address[1])


def held(handler, mid, arguments, n):
    # a slow tool: it answers only once the case ends
    handler.server.release.wait(HOLD_LIMIT)
    return False


def held_on_repeat(handler, mid, arguments, n):
    if n == 2:
        handler.server.release.wait(HOLD_LIMIT)
    return False


def drip(handler, mid, arguments, n):
    # an event stream that sends a comment line ten times a deadline until the case ends, so no socket idle timeout ever fires
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.end_headers()
    stop_at = time.monotonic() + HOLD_LIMIT
    while time.monotonic() < stop_at:
        handler.wfile.write(b": keepalive\n\n")
        handler.wfile.flush()
        if handler.server.release.wait(TIMEOUT / 10):
            break
    return True


def answer(code):
    def behave(handler, mid, arguments, n):
        handler.send_response(code)
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        return True
    return behave


def run_script(url, out_dir, extra=(), env_token=TOKEN, option_token=None, env_extra=None):
    env = {k: v for k, v in os.environ.items() if k not in ("PM_MCP_TOKEN", "PM_MCP_URL")}
    if env_token:
        env["PM_MCP_TOKEN"] = env_token
    env.update(env_extra or {})
    cmd = [sys.executable, "-I", script, "--url", url, "--out-dir", out_dir, "--pause", "0", "--cooldown", "0", "--hours", "1,4"] + list(extra)
    if option_token:
        cmd += ["--token", option_token]
    return subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=120)


def all_text(out_dir, proc):
    parts = [proc.stdout, proc.stderr]
    for f in glob.glob(os.path.join(out_dir, "*")):
        with open(f, encoding="utf-8") as fh:
            parts.append(fh.read())
    return "\n".join(parts)


def document(out_dir):
    files = glob.glob(os.path.join(out_dir, "*.json"))
    return json.load(open(files[0], encoding="utf-8")) if len(files) == 1 else None


# ---------------------------------------------------------------------------------------------------------------------------------
# The main run: a reader token's tools, plus the odd ones, with every odd behaviour a server can have.
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server(READS + WRITES, behave={"get_second_slow": held_on_repeat, "get_drip": drip})
    proc = run_script(url_of(httpd), out, ["--timeout", str(TIMEOUT), "--allow-served-writes"])
    check("exit code", proc.returncode, 0)
    if proc.returncode != 0:
        print("main run output tail:\n" + (proc.stdout + proc.stderr)[-1500:])
    names = [c[0] for c in state["calls"]]
    check("one json file", len(glob.glob(os.path.join(out, "*.json"))), 1)
    data = document(out)
    calls = data["calls"]

    # a read tool is timed twice, for every enabled server (both engines) and every range
    waits = [c for c in calls if c["tool"] == "get_wait_stats"]
    check("get_wait_stats rows: 3 servers x 2 ranges", sorted((c["server"], c["arguments"]["hours_back"]) for c in waits),
          [("alpha", 1), ("alpha", 4), ("beta", 1), ("beta", 4), ("pgone", 1), ("pgone", 4)])
    check("get_wait_stats server calls: first and repeat", names.count("get_wait_stats"), 12)
    check("every wait row has a first and a repeat", all(c["first_ms"] is not None and c["repeat_ms"] is not None for c in waits), True)
    check("no-server read is called twice", names.count("get_fleet_summary"), 2)
    check("a disabled server is not called", any(c.get("arguments", {}).get("server_name") == "gone" for _, c in state["calls"]), False)

    # a write, a server action, purge_now, a waiting tool, an unhinted tool, a write whose hint says read and a read that
    # lists tokens are never called
    for never in ("kill_session", "purge_now", "wait_for_investigation_requests", "get_unclassified", "claim_investigation_request",
                  "reload_config", "get_personal_tokens", "measure_store_table"):
        check("never called: " + never, never in names, False)
    skipped = {s["tool"]: s["reason"] for s in data["skipped"]}
    check("skipped lists the write", "kill_session" in skipped, True)
    check("skipped lists the investigation-shaped write", "claim_investigation_request" in skipped, True)
    check("skipped lists the write whose hint lies", "known write" in skipped.get("reload_config", ""), True)
    check("skipped lists the read-looking name on the never list", "get_personal_tokens" in skipped, True)
    check("skipped lists the optional-table tool", "measure_store_table" in skipped, True)
    check("skipped lists the unhinted tool", "no readOnlyHint" in skipped.get("get_unclassified", ""), True)
    check("skipped lists the waiting tool", "wait_for_investigation_requests" in skipped, True)

    # a tool with an argument nothing fills is listed as not timed with the argument it needed
    needs = [n for n in data["not_timed"] if n["tool"] == "get_needs_an_id"]
    check("not timed lists the unfillable tool", [n["needs"] for n in needs], [["widget_id"]])
    check("unfillable tool is never called", "get_needs_an_id" in names, False)

    # a timeout is recorded as one, its repeat is not made, and the server is told to stop the request
    slow_rows = [c for c in calls if c["tool"] == "get_slow_read"]
    check("timeout outcome", [c["outcome"] for c in slow_rows], ["timeout"])
    check("timeout is over the bar", [c["over_bar"] for c in slow_rows], [True])
    check("timeout gets no repeat", names.count("get_slow_read"), 1)
    slow_id = [mid for n, mid in state["ids"] if n == "get_slow_read"][0]
    cancels = [m for m in state["notes"] if m.get("method") == "notifications/cancelled"]
    check("a timed-out request is cancelled with the server", [m["params"]["requestId"] for m in cancels if m["params"]["requestId"] == slow_id],
          [slow_id])

    # a repeat that times out marks the row over the bar
    second = [c for c in calls if c["tool"] == "get_second_slow"]
    check("repeat timeout: first call ok", [c["outcome"] for c in second], ["ok"])
    check("repeat timeout: repeat outcome", [c["repeat_outcome"] for c in second], ["timeout"])
    check("repeat timeout is over the bar", [c["over_bar"] for c in second], [True])

    # a wall-clock deadline: an event stream that never goes idle still times out, although it sends until the case ends
    dripped = [c for c in calls if c["tool"] == "get_drip"]
    check("event stream with keepalives times out", [c["outcome"] for c in dripped], ["timeout"])
    # the deadline fires at TIMEOUT seconds: not early, and not late (the held calls would last until the case ends)
    if not all(TIMEOUT * 1000 * 0.9 <= c["first_ms"] < TIMEOUT * 1000 * 1.75 for c in dripped + slow_rows):
        failures.append("timeouts come at the deadline of %g s: took %s ms (event stream), %s ms (slow read)" % (
            TIMEOUT, [c["first_ms"] for c in dripped], [c["first_ms"] for c in slow_rows]))
    timings["timeouts_ms"] = [c["first_ms"] for c in dripped + slow_rows] + [c.get("repeat_ms") for c in second]
    timings["slowest_answered_ms"] = max([c["first_ms"] for c in calls if c["outcome"] != "timeout" and c["first_ms"] is not None]
                                      + [c["repeat_ms"] for c in calls if c.get("repeat_outcome") not in (None, "timeout")
                                         and c.get("repeat_ms") is not None])

    # a malformed reply is recorded and the run goes on to write its files
    garbage = [c for c in calls if c["tool"] == "get_garbage"]
    check("a reply that is no JSON-RPC object", [c["outcome"] for c in garbage], ["no_response"])
    check("a result with odd content is recorded", len([c for c in calls if c["tool"] == "get_badcontent"]), 1)

    # an id from an earlier read reaches get_store_query_history with and without it, and 336 hours is among its ranges
    history = [c for c in state["calls"] if c[0] == "get_store_query_history"]
    with_id = sorted({c[1]["hours_back"] for c in history if "query_id" in c[1]})
    without_id = sorted({c[1]["hours_back"] for c in history if "query_id" not in c[1]})
    check("history with an id: ranges", with_id, [1, 4, 336])
    check("history without an id: ranges", without_id, [1, 4, 336])
    check("history id is the first row's query_id", {c[1]["query_id"] for c in history if "query_id" in c[1]}, {"-8123456789012345678"})
    check("the source read ran before the history read", names.index("get_store_query_stats") < names.index("get_store_query_history"), True)

    # each id reaches only the tools it belongs to: a query tag rule id is never given to a custom alert rule reader
    rule_calls = [c[1] for c in state["calls"] if c[0] == "get_custom_alert_rule"]
    check("custom alert rule reader gets the custom alert rule id", {c["rule_id"] for c in rule_calls}, {42})

    # a Query Store tool with optional ids is timed without them and with them
    plan_calls = [c[1] for c in state["calls"] if c[0] == "get_qs_plan" and c[1].get("server_name") == "alpha"]
    check("optional ids: without and with", sorted((sorted(c.keys()) for c in plan_calls), key=len),
          [["database_name", "server_name"]] * 2 + [["database_name", "plan_id", "query_id", "server_name"]] * 2)
    check("optional ids: values", {(c["query_id"], c["plan_id"]) for c in plan_calls if "query_id" in c}, {(11, 22)})

    # analyze_server only runs with as_of, and runs on a PostgreSQL server as well
    analyze = [c for c in state["calls"] if c[0] == "analyze_server"]
    check("analyze_server is called", len(analyze) > 0, True)
    check("analyze_server always carries as_of", all("as_of" in c[1] for c in analyze), True)
    check("analyze_server is timed on the PostgreSQL server too", any(c[1].get("server_name") == "pgone" for c in analyze), True)

    # an engine refusal is recorded as not applicable, with no repeat and no further range
    pg_rows = {c["server"]: c for c in calls if c["tool"] == "get_pg_stats"}
    check("get_pg_stats on SQL Server is not applicable", [pg_rows[s]["outcome"] for s in ("alpha", "beta")], ["not_applicable"] * 2)
    check("get_pg_stats on PostgreSQL is timed", pg_rows["pgone"]["outcome"], "ok")
    check("get_pg_stats calls per server", [sum(1 for c in state["calls"] if c[0] == "get_pg_stats" and c[1]["server_name"] == s)
                                            for s in ("alpha", "beta", "pgone")], [1, 1, 2])
    sql_rows = {c["server"]: c for c in calls if c["tool"] == "get_sql_only"}
    check("get_sql_only on PostgreSQL is not applicable", sql_rows["pgone"]["outcome"], "not_applicable")
    check("get_sql_only on SQL Server is timed", [sql_rows[s]["outcome"] for s in ("alpha", "beta")], ["ok", "ok"])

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
    check("markdown ranks an over-the-bar call first", len(first_row) == 1 and "**OVER**" in first_row[0], True)

    # test_output_redaction: the token reaches the server and nowhere else, a tool name the server chose included
    check("token sent as a bearer header", state["tokens_seen"], {"Bearer " + TOKEN})
    check("test_output_redaction: nothing in stdout, stderr or files", TOKEN in all_text(out, proc), False)
    check("test_output_redaction: the named tool is still timed", len([c for c in calls if c["tool"].startswith("get_leak_")]), 1)
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# Starting: a served write, a lying hint, no hints, a wrong token, a bad --hours
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    # a token that is served a write tool: refuse to start, call nothing
    httpd, state = make_server(READS + WRITES)
    proc = run_script(url_of(httpd), out)
    check("served write: refuses to start", proc.returncode, 2)
    check("served write: nothing called", state["calls"], [])
    check("served write: names the write tools", "kill_session" in proc.stdout and "write tool" in proc.stdout, True)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # the same refusal when the hint says read-only and only the name says write
    httpd, state = make_server(READS + [tool("reload_config", read=True)])
    proc = run_script(url_of(httpd), out)
    check("write name with a read-only hint: refuses to start", proc.returncode, 2)
    check("write name with a read-only hint: nothing called", state["calls"], [])
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # a wrong token: the run stops at the first refusal, calls no tool, and does not print either token
    httpd, state = make_server(READS)
    proc = run_script(url_of(httpd), out, option_token="WRONG-" + TOKEN, env_token=None)
    check("wrong token exits non-zero", proc.returncode != 0, True)
    check("wrong token calls no tool", state["calls"], [])
    check("wrong token not echoed", ("WRONG-" + TOKEN) in all_text(out, proc), False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # a server that stamps no hints: refuse to start, call nothing
    httpd, state = make_server([tool(t["name"], t["inputSchema"], hint=False) for t in READS + WRITES])
    proc = run_script(url_of(httpd), out)
    check("no hints: refuses to start", proc.returncode, 2)
    check("no hints: nothing called", state["calls"], [])
    check("no hints: says why", "no tool carries a readOnlyHint" in proc.stdout, True)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server(READS)
    for bad in ("0", "1,-4", ""):
        proc = run_script(url_of(httpd), out, ["--hours", bad])
        check("--hours %r is refused" % bad, proc.returncode, 2)
    check("--hours refused before any call", state["requests"], 0)
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# The token and the URL
# ---------------------------------------------------------------------------------------------------------------------------------
SMALL = [tool("list_servers"), tool("get_fleet_summary")]
with tempfile.TemporaryDirectory() as out:
    # test_output_redaction: a token read from a Windows-format file ends in CR LF. It is cleaned and works, and it is never printed
    httpd, state = make_server(SMALL)
    proc = run_script(url_of(httpd), out, env_token=TOKEN + "\r\n")
    check("trailing line break: runs", proc.returncode, 0)
    check("trailing line break: sent clean", state["tokens_seen"], {"Bearer " + TOKEN})
    check("test_output_redaction: trailing line break not printed", TOKEN in all_text(out, proc), False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # test_output_redaction: a token with a control character inside is refused before any request, and none of it is printed
    httpd, state = make_server(SMALL)
    proc = run_script(url_of(httpd), out, env_token="ZZtokenZZ\x01rest-of-it")
    check("control character: refused", proc.returncode, 2)
    check("control character: no request", state["requests"], 0)
    check("test_output_redaction: control character token not printed", "ZZtokenZZ" in all_text(out, proc), False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # test_output_redaction: a token with characters that JSON and URLs spell differently is masked in every spelling
    odd = 'ab"cd\\ef/gh+ij'
    httpd, state = make_server(SMALL + [tool("get_echo"), tool("get_leak_" + odd)], token=odd)
    proc = run_script(url_of(httpd), out, env_token=odd)
    check("odd characters: runs", proc.returncode, 0)
    text = all_text(out, proc)
    check("test_output_redaction: odd token raw", odd in text, False)
    check("test_output_redaction: odd token JSON-escaped", json.dumps(odd)[1:-1] in text, False)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # user:password in the URL is not sent and not written
    httpd, state = make_server(SMALL)
    proc = run_script(url_of(httpd, "someuser:somepass@"), out)
    check("userinfo: runs", proc.returncode, 0)
    check("userinfo: only the bearer token is sent", state["tokens_seen"], {"Bearer " + TOKEN})
    text = all_text(out, proc)
    check("userinfo: not written", "someuser" in text or "somepass" in text, False)
    check("userinfo: the URL is written without it", document(out)["url"], url_of(httpd))
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# A redirect or a proxy never carries the token anywhere else
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    seen = []

    class Recorder(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            seen.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_POST = do_GET

    elsewhere = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
    serve(elsewhere)
    target = "http://127.0.0.1:%d/" % elsewhere.server_address[1]

    class Redirector(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(302)
            self.send_header("Location", target)
            self.send_header("Content-Length", "0")
            self.end_headers()

    redirector = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Redirector)
    serve(redirector)
    proc = run_script(url_of(redirector), out)
    check("redirect: run does not succeed", proc.returncode != 0, True)
    check("redirect: nothing reached the other host", seen, [])
    check("redirect: says so", "redirect" in proc.stdout, True)
    redirector.shutdown()
    redirector.server_close()

    # an environment proxy is not used: the proxy here sees nothing
    httpd, state = make_server(SMALL)
    proc = run_script(url_of(httpd), out, env_extra={"HTTP_PROXY": target, "http_proxy": target, "NO_PROXY": "", "no_proxy": ""})
    check("proxy: runs", proc.returncode, 0)
    check("proxy: the proxy saw nothing", seen, [])
    check("proxy: the server was reached directly", state["requests"] > 0, True)
    httpd.shutdown()
    elsewhere.shutdown()
    elsewhere.server_close()

# ---------------------------------------------------------------------------------------------------------------------------------
# When to stop: three failures in a row, a 503, the time cap, and a cooldown after a timeout
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    names4 = ["get_t1_slow", "get_t2_slow", "get_t3_slow", "get_t4_slow"]
    httpd, state = make_server([tool(n) for n in names4], behave={n: held for n in names4})
    proc = run_script(url_of(httpd), out, ["--timeout", str(TIMEOUT)])
    check("three failures: exit", proc.returncode, 3)
    check("three failures: the fourth tool is not called", [c[0] for c in state["calls"]], names4[:3])
    check("three failures: says why", "3 calls in a row failed" in (document(out)["aborted"] or ""), True)
    check("three failures: the files hold the three", len(document(out)["calls"]), 3)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server([tool("get_a_503"), tool("get_b_ok")], behave={"get_a_503": answer(503)})
    proc = run_script(url_of(httpd), out)
    check("503: exit", proc.returncode, 3)
    check("503: the next tool is not called", [c[0] for c in state["calls"]], ["get_a_503"])
    check("503: says why", "503" in (document(out)["aborted"] or ""), True)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # The cap is checked before each call, from when the run starts. The first call starts milliseconds in, so the cap (0.6 s) leaves it
    # room even on a busy runner. The next call is checked at least TIMEOUT after the start, since the held call ends only at its
    # deadline, so the cap has passed by then when it is under TIMEOUT: milliseconds < 0.6 s < TIMEOUT.
    httpd, state = make_server([tool("get_a_slow"), tool("get_b_ok")], behave={"get_a_slow": held})
    proc = run_script(url_of(httpd), out, ["--timeout", str(TIMEOUT), "--max-minutes", "0.01"])
    check("time cap: exit", proc.returncode, 3)
    check("time cap: the next tool is not called", [c[0] for c in state["calls"]], ["get_a_slow"])
    check("time cap: says why", "--max-minutes" in (document(out)["aborted"] or ""), True)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server([tool("get_a_slow")], behave={"get_a_slow": held})
    proc = run_script(url_of(httpd), out, ["--timeout", str(TIMEOUT), "--cooldown", str(COOLDOWN)])
    data = document(out)
    from datetime import datetime
    elapsed = (datetime.fromisoformat(data["finished_utc"]) - datetime.fromisoformat(data["started_utc"])).total_seconds()
    timings["cooldown_run_s"] = elapsed
    # the timeout and the cooldown are both waited in full, and the rest of the run takes milliseconds, so a run that skipped the
    # cooldown ends most of a cooldown under this (100 ms is left for the clocks)
    check("cooldown: the run waited after the timeout", elapsed >= TIMEOUT + COOLDOWN - 0.1, True)
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# The id sources and list_servers go through the same gate as every call
# ---------------------------------------------------------------------------------------------------------------------------------
HISTORY = tool("get_store_query_history", {"type": "object", "properties": {"query_id": {"type": "string"}, "hours_back": {"type": "integer"}}})
with tempfile.TemporaryDirectory() as out:
    # a source the check rejects (no hint) and a list_servers it rejects are never called, not even untimed
    httpd, state = make_server([tool("list_servers", hint=False), tool("get_store_query_stats", hint=False), HISTORY,
                                tool("get_wait_stats", hours_schema())])
    proc = run_script(url_of(httpd), out)
    names = [c[0] for c in state["calls"]]
    check("rejected sources: exit", proc.returncode, 0)
    check("rejected sources: list_servers not called", "list_servers" in names, False)
    check("rejected sources: id source not called", "get_store_query_stats" in names, False)
    check("rejected sources: history runs without an id only", {"query_id" in c[1] for c in state["calls"] if c[0] == "get_store_query_history"}, {False})
    check("rejected sources: the per-server tool is listed as not timed", [n["tool"] for n in document(out)["not_timed"] if n["tool"] == "get_wait_stats"],
          ["get_wait_stats"])
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # --exclude-tool removes a source too: it is not called to fill an id
    httpd, state = make_server([tool("list_servers"), tool("get_store_query_stats"), HISTORY])
    proc = run_script(url_of(httpd), out, ["--exclude-tool", "get_store_query_stats"])
    names = [c[0] for c in state["calls"]]
    check("excluded source: exit", proc.returncode, 0)
    check("excluded source: not called", "get_store_query_stats" in names, False)
    check("excluded source: history runs without an id only", {"query_id" in c[1] for c in state["calls"] if c[0] == "get_store_query_history"}, {False})
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # --exclude-tool on list_servers: no server list, no call to it
    httpd, state = make_server([tool("list_servers"), tool("get_wait_stats", hours_schema())])
    proc = run_script(url_of(httpd), out, ["--exclude-tool", "list_servers"])
    check("excluded list_servers: not called", [c[0] for c in state["calls"]], [])
    httpd.shutdown()

# list_servers fails after tools/list worked: the run says so and stops, whatever the failure was
for label, behave in (("tool error", {"list_servers": lambda h, mid, a, n: h._send(200, json.dumps({"jsonrpc": "2.0", "id": mid, "result": {
        "content": [{"type": "text", "text": "store down, token " + TOKEN}], "isError": True}})) or True}),
                      ("http error", {"list_servers": answer(500)}),
                      ("no server list", {"list_servers": lambda h, mid, a, n: h._send(200, json.dumps({"jsonrpc": "2.0", "id": mid, "result": {
                          "content": [{"type": "text", "text": json.dumps({"status": "ok"})}], "isError": False}})) or True})):
    with tempfile.TemporaryDirectory() as out:
        httpd, state = make_server([tool("list_servers"), tool("get_wait_stats", hours_schema()), tool("get_fleet_summary")], behave=behave)
        proc = run_script(url_of(httpd), out)
        names = [c[0] for c in state["calls"]]
        check("list_servers failure (%s): exit" % label, proc.returncode, 3)
        check("list_servers failure (%s): only list_servers was called" % label, set(names), {"list_servers"})
        aborted = (document(out) or {}).get("aborted") or ""
        check("list_servers failure (%s): reported" % label, "list_servers failed" in aborted, True)
        check("list_servers failure (%s): also on screen" % label, "list_servers failed" in proc.stdout, True)
        check("list_servers failure (%s): token not written" % label, TOKEN in all_text(out, proc), False)
        httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# Hints that are not real booleans (#10411): only boolean true is read-only and only boolean false is not destructive
# ---------------------------------------------------------------------------------------------------------------------------------
def raw_tool(name, annotations, schema=None):
    return {"name": name, "description": "", "inputSchema": schema or {"type": "object", "properties": {}}, "annotations": annotations}


ODD_HINTS = [
    raw_tool("get_ro_string_true", {"readOnlyHint": "true", "destructiveHint": False}),
    raw_tool("get_ro_string_false", {"readOnlyHint": "false", "destructiveHint": False}),
    raw_tool("get_destructive_string_true", {"readOnlyHint": True, "destructiveHint": "true"}),
    raw_tool("get_destructive_string_false", {"readOnlyHint": True, "destructiveHint": "false"}),
    raw_tool("get_destructive_null", {"readOnlyHint": True, "destructiveHint": None}),
]
with tempfile.TemporaryDirectory() as out:
    # served with a reader token: the run refuses to start, as it does for a tool whose hint says write
    httpd, state = make_server(SMALL + ODD_HINTS)
    proc = run_script(url_of(httpd), out)
    check("string hints: refuses to start", proc.returncode, 2)
    check("string hints: nothing called", state["calls"], [])
    check("string hints: names every one", all(t["name"] in proc.stdout for t in ODD_HINTS), True)
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # started anyway for a local test: not one of them is called, each is listed with a reason, a real read still is called
    httpd, state = make_server(SMALL + ODD_HINTS)
    proc = run_script(url_of(httpd), out, ["--allow-served-writes"])
    names = {c[0] for c in state["calls"]}
    check("string hints, allowed: exit", proc.returncode, 0)
    check("string hints, allowed: none of them is called", sorted(names & {t["name"] for t in ODD_HINTS}), [])
    check("string hints, allowed: a real read is called", "get_fleet_summary" in names, True)
    check("string hints, allowed: each is skipped", sorted(s["tool"] for s in document(out)["skipped"]), sorted(t["name"] for t in ODD_HINTS))
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# A failure while the tool list is checked still ends in the summary files and exit code 3 (#10411)
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server(SMALL + [raw_tool("get_bad_annotations", 5)])
    proc = run_script(url_of(httpd), out)
    check("setup failure: exit", proc.returncode, 3)
    check("setup failure: nothing called", state["calls"], [])
    doc = document(out)
    check("setup failure: the json is written with the reason", "unexpected" in ((doc or {}).get("aborted") or ""), True)
    check("setup failure: also on screen", "The run stopped early" in proc.stdout, True)
    check("setup failure: no traceback", "Traceback" in proc.stderr, False)
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# A tool whose hours_back schema is no object is timed without hours_back, noted, and the run goes on (#10411)
# ---------------------------------------------------------------------------------------------------------------------------------
with tempfile.TemporaryDirectory() as out:
    odd_hours = [raw_tool("get_odd_hours_" + label, {"readOnlyHint": True, "destructiveHint": False},
                          {"type": "object", "properties": {"hours_back": value}}) for label, value in (("str", "integer"), ("null", None), ("list", [1]))]
    httpd, state = make_server([tool("list_servers")] + odd_hours + [tool("get_wait_stats", hours_schema())])
    proc = run_script(url_of(httpd), out)
    check("odd hours_back: exit", proc.returncode, 0)
    for t in odd_hours:
        sent = [c[1] for c in state["calls"] if c[0] == t["name"]]
        check("odd hours_back: %s is called twice with no hours_back" % t["name"], [("hours_back" in a) for a in sent], [False, False])
    check("odd hours_back: the run went on to the next tool", any(c[0] == "get_wait_stats" for c in state["calls"]), True)
    check("odd hours_back: each is noted", sorted(n["tool"] for n in document(out).get("notes", [])), sorted(t["name"] for t in odd_hours))
    check("odd hours_back: the note is in the Markdown", "## Notes" in open(glob.glob(os.path.join(out, "*.md"))[0], encoding="utf-8").read(), True)
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# A URL with an IPv6 literal, with and without a port (#10411): the connection gets the bare address and the port, whichever the URL had
# ---------------------------------------------------------------------------------------------------------------------------------
import http.client
import importlib.util
import types

spec = importlib.util.spec_from_file_location("time_mcp_reads", script)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
made = []


def recording(real):
    # Builds the real connection, which is what reads the host and the port, then records what it understood and stops. The module
    # under test gets these through a stand-in for its http name, so http.client itself (HTTPSConnection looks itself up there) is untouched.
    def build(*a, **k):
        connection = real(*a, **k)
        made.append((connection.host, connection.port))
        raise OSError("recorded, no connection is made")
    return build


real_module_http = module.http
module.http = types.SimpleNamespace(client=types.SimpleNamespace(HTTPConnection=recording(http.client.HTTPConnection),
                                                                 HTTPSConnection=recording(http.client.HTTPSConnection)))
try:
    for address, host, port in (("http://[::1]/", "::1", 80), ("https://[::1]/", "::1", 443), ("http://[::1]:5152/", "::1", 5152),
                                ("http://[2001:db8::7]/", "2001:db8::7", 80), ("http://127.0.0.1/", "127.0.0.1", 80),
                                ("http://127.0.0.1:5151/", "127.0.0.1", 5151)):
        made.clear()
        try:
            module.McpClient(address, None, 5)._post({})
        except OSError:
            pass
        check("connection for %s" % address, made, [(host, port)])
finally:
    module.http = real_module_http

# ---------------------------------------------------------------------------------------------------------------------------------
# A lost session (#10411): HTTP 400 or 404 on a call after the server set up a session is a failed call, so three of them stop the run
# ---------------------------------------------------------------------------------------------------------------------------------
for code in (404, 400):
    with tempfile.TemporaryDirectory() as out:
        httpd, state = make_server([tool(n) for n in names4], behave={n: answer(code) for n in names4}, session_id="session-one")
        proc = run_script(url_of(httpd), out)
        check("lost session (%d): exit" % code, proc.returncode, 3)
        check("lost session (%d): the fourth tool is not called" % code, [c[0] for c in state["calls"]], names4[:3])
        doc = document(out)
        check("lost session (%d): recorded as a lost session" % code, [c["outcome"] for c in doc["calls"]], ["session_lost"] * 3)
        check("lost session (%d): says why" % code, "3 calls in a row failed" in (doc["aborted"] or ""), True)
        httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    # no session was set up: the same answer is an HTTP answer and not a failed call, so the run goes through every tool
    httpd, state = make_server([tool(n) for n in names4], behave={n: answer(404) for n in names4})
    proc = run_script(url_of(httpd), out)
    check("no session, 404: exit", proc.returncode, 0)
    check("no session, 404: every tool is called", [c[0] for c in state["calls"]], names4)
    check("no session, 404: recorded as an HTTP answer", {c["outcome"] for c in document(out)["calls"]}, {"http_404"})
    httpd.shutdown()

# ---------------------------------------------------------------------------------------------------------------------------------
# One connection for the whole run (#10450): the calls reuse it, a server that closes it or drops it is met with a new one, and a
# call's ms never holds a connect. The fake server speaks HTTP/1.1 here so a connection can stay open.
# ---------------------------------------------------------------------------------------------------------------------------------
def reply_ok(handler, mid, extra=None):
    payload = {"status": "ok", "rows": [{"n": 1}]}
    handler._send(200, json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": json.dumps(payload)}],
                                                                           "isError": False}}), extra=extra)


def closes_after_reply(handler, mid, arguments, n):
    # the reply says Connection: close, so the client must not send its next request on this socket
    reply_ok(handler, mid, {"Connection": "close"})
    return True


def drops_after_reply(handler, mid, arguments, n):
    # a normal keep-alive reply, then the server closes the idle connection without saying so: the client's next request meets a dead socket
    reply_ok(handler, mid)
    handler.close_connection = True
    return True


call_order = [n for n in names4 for _ in (1, 2)]  # each tool is called twice in a row, the first call and the repeat

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server([tool(n) for n in names4], keepalive=True)
    proc = run_script(url_of(httpd), out)
    check("reuse: exit", proc.returncode, 0)
    check("reuse: every call is made", [c[0] for c in state["calls"]], call_order)
    check("reuse: the server saw one TCP connection", state["connections"], 1)
    doc = document(out)
    check("reuse: the summary shows one connect and no reconnect", doc.get("connections", {}).get("connects"), 1)
    check("reuse: no reconnect", doc.get("connections", {}).get("reconnects"), 0)
    check("reuse: no reconnect time", doc.get("connections", {}).get("reconnect_ms"), 0)
    check("reuse: every call answered", {c["outcome"] for c in doc["calls"]}, {"ok"})
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server([tool(n) for n in names4], keepalive=True, behave={names4[1]: closes_after_reply})
    proc = run_script(url_of(httpd), out)
    check("server close: exit", proc.returncode, 0)
    check("server close: every call is made once", [c[0] for c in state["calls"]], call_order)
    # the first call of the second tool closes the connection and so does its repeat: the repeat and the third tool each reconnect
    check("server close: one new connection after each close", state["connections"], 3)
    doc = document(out)
    check("server close: the summary counts the reconnects", doc.get("connections", {}).get("reconnects"), 2)
    check("server close: every call answered", {c["outcome"] for c in doc["calls"]}, {"ok"})
    httpd.shutdown()

with tempfile.TemporaryDirectory() as out:
    httpd, state = make_server([tool(n) for n in names4], keepalive=True, behave={names4[1]: drops_after_reply})
    proc = run_script(url_of(httpd), out)
    check("stale socket: exit", proc.returncode, 0)
    # a request that met the dead socket never reached the server, and the retry is the only one that did: no call is made twice
    check("stale socket: every call is made once", [c[0] for c in state["calls"]], call_order)
    check("stale socket: one new connection after each drop", state["connections"], 3)
    doc = document(out)
    check("stale socket: the summary counts the reconnects", doc.get("connections", {}).get("reconnects"), 2)
    check("stale socket: every call answered", {c["outcome"] for c in doc["calls"]}, {"ok"})
    httpd.shutdown()

import socket

DEADLINE = 0.5
httpd, state = make_server([tool("get_a"), tool("get_slow_read")], keepalive=True)
client = module.McpClient(url_of(httpd), TOKEN, DEADLINE)
try:
    client.initialize()
    client.request("tools/call", {"name": "get_a", "arguments": {}})
    check("deadline on a reused connection: the first calls shared one connection", state["connections"], 1)
    began, timed_out = time.monotonic(), False
    try:
        client.request("tools/call", {"name": "get_slow_read", "arguments": {}})
    except socket.timeout:
        timed_out = True
    waited = time.monotonic() - began
    check("deadline on a reused connection: the slow call timed out", timed_out, True)
    check("deadline on a reused connection: it timed out at the deadline", DEADLINE * 0.8 <= waited <= DEADLINE * 3, True)
    check("deadline on a reused connection: the slow call went out on the reused connection", state["connections"], 1)
    message, _ = client.request("tools/call", {"name": "get_a", "arguments": {}})
    check("deadline on a reused connection: the next call succeeds", bool(message and "result" in message), True)
    check("deadline on a reused connection: it used a new connection", state["connections"], 2)
    check("deadline on a reused connection: the client counts one reconnect", client.connects, 2)
finally:
    client.close()
    httpd.shutdown()

# A slow connect is counted on its own: the call that paid for it records the time of the request and the reply only.
SLOW_CONNECT = 0.3


class SlowConnect(http.client.HTTPConnection):
    def connect(self):
        time.sleep(SLOW_CONNECT)
        super().connect()


httpd, state = make_server([tool("get_a")], keepalive=True)
client = module.McpClient(url_of(httpd), TOKEN, 5)
module.http = types.SimpleNamespace(client=types.SimpleNamespace(HTTPConnection=SlowConnect, HTTPSConnection=http.client.HTTPSConnection))
try:
    first, _ = module.run_call(client, "get_a", {})
    check("connect time: the first call answered", first["outcome"], "ok")
    check("connect time: the first call's ms holds no connect", first["ms"] < SLOW_CONNECT * 1000 * 0.5, True)
    check("connect time: the first connect is not a reconnect", client.reconnect_ms, 0.0)
    client.close()  # the next call has no connection and so reconnects
    again, _ = module.run_call(client, "get_a", {})
    check("connect time: the call after a reconnect answered", again["outcome"], "ok")
    check("connect time: the reconnecting call's ms holds no connect", again["ms"] < SLOW_CONNECT * 1000 * 0.5, True)
    check("connect time: the reconnect's connect time is counted on its own", client.reconnect_ms >= SLOW_CONNECT * 1000 * 0.9, True)
    reused, _ = module.run_call(client, "get_a", {})
    check("connect time: a reused call connects nothing", (reused["outcome"], client.connects), ("ok", 2))
finally:
    module.http = real_module_http
    client.close()
    httpd.shutdown()

# The stale-socket retry connects inside the same per-call deadline (#10453): the connect gets the time left, not the whole limit.
RETRY_DEADLINE = 1.0
DROP_AFTER = 0.5  # how long the server holds the request before it closes the connection with no reply
SLACK = 0.05  # the script's floor on a connect timeout (max(remaining, 0.05)), and so the most the timeout may exceed the time left
hold_connect = threading.Event()  # set once the first connections are made: the next connect records its timeout and fails at once
connect_timeouts = []  # the timeout each held connect was given


class HeldConnect(http.client.HTTPConnection):
    def connect(self):
        if hold_connect.is_set():
            # a route that never completes the connect: record the timeout the retry gave it and fail now, so the check reads the
            # value and not the wall clock
            connect_timeouts.append(self.timeout)
            raise socket.timeout("connect timed out")
        super().connect()


def drops_unanswered(handler, mid, arguments, n):
    # the request reaches the server, which holds it and then closes the connection without a byte of reply: the client reads a stale socket
    handler.server.release.wait(DROP_AFTER)
    handler.close_connection = True
    return True


httpd, state = make_server([tool("get_a"), tool("get_drop")], keepalive=True, behave={"get_drop": drops_unanswered})
client = module.McpClient(url_of(httpd), TOKEN, RETRY_DEADLINE)
module.http = types.SimpleNamespace(client=types.SimpleNamespace(HTTPConnection=HeldConnect, HTTPSConnection=http.client.HTTPSConnection))
try:
    client.initialize()
    client.request("tools/call", {"name": "get_a", "arguments": {}})
    check("retry deadline: the first calls shared one connection", state["connections"], 1)
    hold_connect.set()
    began, timed_out = time.monotonic(), False
    try:
        client.request("tools/call", {"name": "get_drop", "arguments": {}})
    except socket.timeout:
        timed_out = True
    waited = time.monotonic() - began
    check("retry deadline: the retry connect timed out", timed_out, True)
    check("retry deadline: the retry made one connect", len(connect_timeouts), 1)
    given = connect_timeouts[0] if connect_timeouts else None
    # the request was held DROP_AFTER before the drop, so the retry's connect may have at most what is left of the deadline
    check("retry deadline: the retry connect got the time left, not the whole limit",
          given is not None and given <= RETRY_DEADLINE - DROP_AFTER + SLACK and given < RETRY_DEADLINE, True)
    check("retry deadline: the dropped request was held first", waited >= DROP_AFTER, True)
finally:
    module.http = real_module_http
    hold_connect.clear()
    client.close()
    httpd.shutdown()


print("time-mcp-reads-test: deadline %g s, timeouts at %s ms (allowed %g to %g), slowest answered call %s ms, cooldown run %s s "
      "(at least %g)" % (TIMEOUT, timings.get("timeouts_ms"), TIMEOUT * 1000 * 0.9, TIMEOUT * 1000 * 1.75, timings.get("slowest_answered_ms"),
                         round(timings["cooldown_run_s"], 3) if "cooldown_run_s" in timings else None, TIMEOUT + COOLDOWN - 0.1))
if failures:
    print("\n".join(failures))
    sys.exit(1)
print("time-mcp-reads-test: all checks passed")
