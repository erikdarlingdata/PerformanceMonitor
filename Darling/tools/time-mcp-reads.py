#!/usr/bin/env python3
"""Times every read-only MCP tool of a running Darling service or a running Lite against the 5 second bar (#10405).

Python standard library only. Run:
  python -I Darling/tools/time-mcp-reads.py --target darling --url http://HOST:5152/ --out-dir results
  python -I Darling/tools/time-mcp-reads.py --target lite --url http://localhost:5151/ --out-dir results

The token comes from --token or the PM_MCP_TOKEN environment variable (the environment variable is better: an option shows in the
process list). Lite with its tokenless loopback setting needs none. The token is sent only as the Authorization header and is never
printed or written: every string that reaches the screen or a file passes through redact().

How it tells a read from a write: it asks the server for tools/list and calls a tool only when its annotations say readOnlyHint is true
and destructiveHint is not true. Darling and Lite both stamp those hints from their write policy, so a write, a server action
(kill_session, force_query_store_plan, evict_cached_plan, ...), purge_now and an investigation state change all carry readOnlyHint
false. A tool with no hint is skipped and listed. If no tool carries a hint the script refuses to start. A small name list is a second,
stricter gate on top of the hint (it can only remove a tool, never add one).

It calls one tool at a time, with a per-call timeout and a pause between calls, so it never adds load beyond one user.
Each call is made twice in a row, the first call and the repeat. For a cold first call restart the store service (and Lite) just
before the run. The script does not try to clear any cache.

Output: one JSON file with every call and a Markdown table ranked by time, each call over 5 seconds marked.
"""
import argparse
import datetime
import fnmatch
import http.client
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request

BAR_MS = 5000
DEFAULT_HOURS = [1, 4, 24, 168]
# #10097: the field walk never timed get_store_query_history over 336 hours, with or without a query_id.
EXTRA_HOURS = {"get_store_query_history": [336]}
DEFAULT_PORTS = {"darling": 5152, "lite": 5151}
HANDLED_ARGS = {"server_name", "hours_back", "as_of"}

# Called even though the hint says read: never. Each has a reason the hint cannot carry.
NEVER_CALL = {
    "wait_for_investigation_requests": "waits on purpose",
    "call_tool": "a proxy that runs another tool by name, so the script could not tell what it calls",
    "purge_now": "deletes history",
}
# A second gate by name, on top of the hint. A tool whose name starts like this is skipped even if it claims to be read-only.
WRITE_NAME_PREFIXES = (
    "add_", "create_", "update_", "delete_", "remove_", "edit_", "set_", "kill_", "force_", "unforce_", "evict_", "recompile_",
    "drop_", "purge_", "mint_", "revoke_", "rotate_", "reset_", "claim_", "submit_", "post_", "declare_", "clear_", "mute_",
    "unmute_", "merge_", "generate_", "new_", "send_", "enable_", "disable_", "run_collector", "trigger_",
)
# analyze_server saves findings unless it is given as_of (DarlingMcpTools.AnalyzeServer), so it only ever runs with as_of.
AS_OF_TOOLS = {"analyze_server"}

# Ids from earlier reads. A tool's required id argument (or, with optional, an optional one that gets its own timed variant) is
# filled from the first row of an earlier read that has every field named. tools "*" means any tool whose required argument is
# one of the bound ones. per_server False means one read for the whole store, True one read per monitored server.
CHAIN = [
    # The store's own statements: query_id is optional, so the ranking half (no id) and the series half (with an id) are both timed.
    {"tools": {"get_store_query_history"}, "bind": {"query_id": "query_id"},
     "source": "get_store_query_stats", "per_server": False, "optional": True},
    # A Query Store query: one row gives a matching database_name, query_id and plan_id.
    {"tools": "*", "bind": {"database_name": "database_name", "query_id": "query_id", "plan_id": "plan_id"},
     "source": "get_query_store_top", "per_server": True, "optional": False},
    {"tools": "*", "bind": {"query_hash": "query_hash"}, "source": "get_top_queries_by_cpu", "per_server": True, "optional": False},
    {"tools": "*", "bind": {"sql_handle": "sql_handle"}, "source": "get_top_procedures_by_cpu", "per_server": True, "optional": False},
    {"tools": "*", "bind": {"tag_id": "tag_id"}, "source": "list_query_tags", "per_server": False, "optional": False},
    {"tools": "*", "bind": {"rule_id": "id"}, "source": "list_query_tag_rules", "per_server": False, "optional": False},
    {"tools": "*", "bind": {"view_id": "id"}, "source": "list_custom_views", "per_server": False, "optional": False},
]
SOURCE_TOOLS = {c["source"] for c in CHAIN} | {"list_servers"}

_SECRETS = []


def redact(text):
    """Every string that is printed or written goes through here, so a token the server or a library echoes back never leaves."""
    text = str(text)
    for secret in _SECRETS:
        if secret:
            text = text.replace(secret, "***")
    return text


def say(text):
    print(redact(text), flush=True)


class McpClient:
    def __init__(self, url, token, timeout):
        self.url = url
        self.token = token
        self.timeout = timeout
        self.session = None
        self._id = 0

    def _post(self, payload):
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        request = urllib.request.Request(self.url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST")
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            body = response.read()
            return response.status, response.headers, body

    @staticmethod
    def _message(headers, body, want_id):
        text = body.decode("utf-8", "replace")
        if "text/event-stream" in (headers.get("Content-Type") or ""):
            found = None
            for line in text.splitlines():
                if line.startswith("data:"):
                    try:
                        message = json.loads(line[5:].strip())
                    except ValueError:
                        continue
                    if isinstance(message, dict) and message.get("id") == want_id:
                        found = message
            return found
        message = json.loads(text) if text.strip() else None
        return message

    def request(self, method, params=None):
        """One JSON-RPC request. Returns (message, byte_count). Raises on transport trouble."""
        self._id += 1
        want = self._id
        status, headers, body = self._post({"jsonrpc": "2.0", "id": want, "method": method, "params": params or {}})
        if headers.get("Mcp-Session-Id"):
            self.session = headers.get("Mcp-Session-Id")
        return self._message(headers, body, want), len(body)

    def notify(self, method):
        self._post({"jsonrpc": "2.0", "method": method})

    def initialize(self):
        message, _ = self.request("initialize", {
            "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "time-mcp-reads", "version": "1"}})
        if not message or "result" not in message:
            raise RuntimeError("initialize returned no result")
        try:
            self.notify("notifications/initialized")
        except urllib.error.HTTPError:
            pass  # a stateless server may answer the notification oddly, and does not need it

    def list_tools(self):
        tools, cursor = [], None
        while True:
            message, _ = self.request("tools/list", {"cursor": cursor} if cursor else {})
            if not message or "result" not in message:
                raise RuntimeError("tools/list returned no result")
            tools.extend(message["result"].get("tools", []))
            cursor = message["result"].get("nextCursor")
            if not cursor:
                return tools


def classify(tool):
    """Returns (True, "") for a tool the script may call, or (False, reason). The hint decides, the name list only removes."""
    name = tool.get("name", "")
    annotations = tool.get("annotations") or {}
    hint = annotations.get("readOnlyHint")
    if hint is None:
        return False, "no readOnlyHint, so a read cannot be told from a write"
    if hint is not True:
        return False, "readOnlyHint is false (a write, a server action or an investigation state change)"
    if annotations.get("destructiveHint") is True:
        return False, "destructiveHint is true"
    if name in NEVER_CALL:
        return False, NEVER_CALL[name]
    if name.startswith(WRITE_NAME_PREFIXES):
        return False, "the name starts like a write although the hint says read-only"
    return True, ""


def find_row(node, fields):
    """First object, in document order, holding every named field with a non-null scalar value."""
    if isinstance(node, dict):
        if all(f in node and node[f] is not None and not isinstance(node[f], (dict, list)) for f in fields):
            return node
        for value in node.values():
            found = find_row(value, fields)
            if found is not None:
                return found
    elif isinstance(node, list):
        for value in node:
            found = find_row(value, fields)
            if found is not None:
                return found
    return None


def coerce(value, schema):
    kind = (schema or {}).get("type")
    if kind == "integer" and isinstance(value, str) and value.lstrip("-").isdigit():
        return int(value)
    if kind == "string":
        return str(value)
    return value


def count_rows(payload):
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict):
        best = 0
        for value in payload.values():
            if isinstance(value, list):
                best = max(best, len(value))
            elif isinstance(value, dict):
                best = max([best] + [len(v) for v in value.values() if isinstance(v, list)])
        return best
    return None


def run_call(client, name, arguments):
    """One timed call. The clock covers the request and the whole response body."""
    record = {"ms": None, "outcome": None, "status": None, "rows": None, "bytes": None, "detail": None}
    payload = None
    started = time.perf_counter()
    try:
        message, size = client.request("tools/call", {"name": name, "arguments": arguments})
        record["ms"] = round((time.perf_counter() - started) * 1000, 1)
        record["bytes"] = size
        if message is None:
            record["outcome"] = "no_response"
        elif "error" in message:
            record["outcome"] = "rpc_error"
            record["detail"] = redact(json.dumps(message["error"]))[:300]
        else:
            result = message.get("result") or {}
            text = "".join(c.get("text", "") for c in result.get("content", []) if isinstance(c, dict) and c.get("type") == "text")
            try:
                payload = json.loads(text) if text.strip() else None
            except ValueError:
                payload = None
            if isinstance(payload, dict) and isinstance(payload.get("status"), str):
                record["status"] = payload["status"]
            if result.get("isError"):
                record["outcome"] = "tool_error"
                record["detail"] = redact(text)[:300]
            elif record["status"] in ("error", "invalid"):
                record["outcome"] = record["status"]
                record["detail"] = redact(str(payload.get("message", "")))[:300]
            elif record["status"] in ("empty", "unavailable", "not_collected", "precondition"):
                record["outcome"] = record["status"]
            else:
                record["outcome"] = "ok"
            record["rows"] = count_rows(payload)
    except urllib.error.HTTPError as ex:
        record["ms"] = round((time.perf_counter() - started) * 1000, 1)
        record["outcome"] = "http_%d" % ex.code
    except ValueError:
        record["ms"] = round((time.perf_counter() - started) * 1000, 1)
        record["outcome"] = "bad_response"
    except (urllib.error.URLError, http.client.HTTPException, OSError) as ex:
        record["ms"] = round((time.perf_counter() - started) * 1000, 1)
        reason = getattr(ex, "reason", ex)
        timed_out = isinstance(ex, socket.timeout) or isinstance(reason, socket.timeout) or "timed out" in str(reason).lower()
        record["outcome"] = "timeout" if timed_out else "connection_error"
        record["detail"] = redact(reason)[:200]
    return record, payload


class Run:
    def __init__(self, client, args):
        self.client = client
        self.args = args
        self.calls = []
        self.not_timed = []
        self.payloads = {}
        self.aborted = None

    def pause(self):
        if self.args.pause > 0:
            time.sleep(self.args.pause)

    def source_payload(self, source, server):
        key = (source, server if server else None)
        if key in self.payloads:
            return self.payloads[key]
        # The source tool was not part of this run's calls (filtered out, or it failed): read it once, untimed.
        arguments = {"server_name": server} if server else {}
        _, payload = run_call(self.client, source, arguments)
        self.pause()
        self.payloads[key] = payload
        return payload

    def keep_payload(self, tool, server, hours, payload):
        if tool not in SOURCE_TOOLS or payload is None:
            return
        key = (tool, server)
        if key not in self.payloads or hours == 24:
            self.payloads[key] = payload

    def resolve(self, tool_name, props, required, server, optional):
        """Ids for one call: ({arg: value}, [args still unfilled])."""
        filled = {}
        for entry in CHAIN:
            if bool(entry["optional"]) != optional:
                continue
            if entry["tools"] != "*" and tool_name not in entry["tools"]:
                continue
            use = [a for a in entry["bind"] if a in props and a not in filled]
            if not use or (entry["tools"] == "*" and not any(a in required for a in use)):
                continue
            payload = self.source_payload(entry["source"], server if entry["per_server"] else None)
            row = find_row(payload, [entry["bind"][a] for a in use]) if payload is not None else None
            if row is None:
                continue
            for a in use:
                filled[a] = coerce(row[entry["bind"][a]], props[a])
        return filled, [a for a in required if a not in filled]

    def add_not_timed(self, tool, reason, needs=None, server=None):
        self.not_timed.append({"tool": tool, "server": server, "reason": reason, "needs": needs or []})

    def time_tool(self, tool, servers, hours_list):
        name = tool["name"]
        schema = tool.get("inputSchema") or {}
        props = schema.get("properties") or {}
        required = [a for a in (schema.get("required") or []) if a not in HANDLED_ARGS]
        if name in AS_OF_TOOLS and "as_of" not in props:
            self.add_not_timed(name, "analyze_server saves findings unless it is given as_of, and this server takes none", ["as_of"])
            return
        ranges = [None]
        if "hours_back" in props:
            wanted = sorted(set(hours_list) | set(EXTRA_HOURS.get(name, [])))
            low, high = props["hours_back"].get("minimum"), props["hours_back"].get("maximum")
            ranges = [h for h in wanted if (low is None or h >= low) and (high is None or h <= high)]
            if not ranges:
                self.add_not_timed(name, "no wanted time range fits hours_back's minimum and maximum")
                return
        targets = [None]
        if "server_name" in props:
            wants_pg = name.startswith("get_pg_")
            targets = [s["server_name"] for s in servers if s["is_pg"] == wants_pg]
            if not targets:
                self.add_not_timed(name, "no monitored server of the engine this tool reads", ["server_name"])
                return
        variants = [False]
        if any(c["optional"] and (c["tools"] == "*" or name in c["tools"]) and all(a in props for a in c["bind"]) for c in CHAIN):
            variants = [False, True]
        for server in targets:
            for with_optional in variants:
                filled, missing = self.resolve(name, props, required, server, False)
                if with_optional:
                    more, _ = self.resolve(name, props, required, server, True)
                    if not more:
                        self.add_not_timed(name, "optional id from an earlier read: the read returned no row", ["query_id"], server)
                        continue
                    filled.update(more)
                if missing:
                    self.add_not_timed(name, "required argument(s) not filled by any earlier read", missing, server)
                    continue
                for hours in ranges:
                    arguments = dict(filled)
                    if server:
                        arguments["server_name"] = server
                    if hours is not None:
                        arguments["hours_back"] = hours
                    if name in AS_OF_TOOLS:
                        arguments["as_of"] = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1)).strftime(
                            "%Y-%m-%dT%H:%M:%SZ")
                    if not self.time_pair(name, server, arguments, hours):
                        return

    def time_pair(self, name, server, arguments, hours):
        first, payload = run_call(self.client, name, arguments)
        self.pause()
        self.keep_payload(name, server, hours, payload)
        repeat = None
        if first["outcome"] not in ("timeout", "connection_error") and not first["outcome"].startswith("http_"):
            repeat, _ = run_call(self.client, name, arguments)
            self.pause()
        row = {
            "tool": name, "server": server, "arguments": arguments,
            "first_ms": first["ms"], "repeat_ms": repeat["ms"] if repeat else None,
            "outcome": first["outcome"], "repeat_outcome": repeat["outcome"] if repeat else None,
            "status": first["status"], "rows": first["rows"], "bytes": first["bytes"], "detail": first["detail"],
        }
        row["worst_ms"] = max(v for v in (row["first_ms"], row["repeat_ms"]) if v is not None)
        row["over_bar"] = row["worst_ms"] > BAR_MS or first["outcome"] == "timeout"
        self.calls.append(row)
        say("%-44s %-24s first %8.0f ms  repeat %s  %s%s" % (
            name, server or "-", first["ms"] or 0, ("%8.0f ms" % repeat["ms"]) if repeat and repeat["ms"] is not None else "       -",
            first["outcome"], "  OVER 5 s" if row["over_bar"] else ""))
        code = first["outcome"]
        if code in ("http_401", "http_403", "http_429"):
            # A wrong token is throttled by the service after a few tries: stop at the first refusal.
            self.aborted = "the server answered %s to a call, so the run stopped" % code
            return False
        return True


def read_servers(client):
    try:
        message, _ = client.request("tools/call", {"name": "list_servers", "arguments": {}})
    except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError):
        return []
    result = (message or {}).get("result") or {}
    text = "".join(c.get("text", "") for c in result.get("content", []) if isinstance(c, dict))
    try:
        payload = json.loads(text)
    except ValueError:
        return []
    out = []
    for s in (payload.get("servers") if isinstance(payload, dict) else None) or []:
        if not isinstance(s, dict) or not s.get("server_name") or str(s.get("status", "")).lower() == "disabled":
            continue
        out.append({"server_name": s["server_name"], "is_pg": "postgres" in str(s.get("engine_kind") or "").lower()})
    return out


def write_outputs(run, args, tools, skipped, started):
    stamp = started.strftime("%Y%m%dT%H%M%SZ")
    os.makedirs(args.out_dir, exist_ok=True)
    base = os.path.join(args.out_dir, "mcp-read-times-%s-%s" % (args.target, stamp))
    ranked = sorted(run.calls, key=lambda c: c["worst_ms"], reverse=True)
    document = {
        "target": args.target, "url": redact(args.url), "bar_ms": BAR_MS, "started_utc": started.isoformat(),
        "finished_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(), "timeout_seconds": args.timeout,
        "aborted": run.aborted, "tools_listed": len(tools), "calls": run.calls, "not_timed": run.not_timed, "skipped": skipped,
    }
    with open(base + ".json", "w", encoding="utf-8", newline="\n") as fh:
        fh.write(redact(json.dumps(document, indent=2)))
    over = [c for c in ranked if c["over_bar"]]

    def cell(value):
        return redact(str(value)).replace("|", "\\|").replace("\n", " ")

    lines = ["# MCP read times: %s" % args.target, "",
             "%d calls timed, %d over the %d ms bar. %d tools listed, %d skipped as not read-only, %d not timed." % (
                 len(run.calls), len(over), BAR_MS, len(tools), len(skipped), len(run.not_timed)), ""]
    if run.aborted:
        lines += ["**Run stopped early:** " + cell(run.aborted), ""]
    lines += ["| Rank | Tool | Server | Arguments | First ms | Repeat ms | Outcome | Rows | Bytes | Over 5 s |", "|---|---|---|---|---|---|---|---|---|---|"]
    for i, c in enumerate(ranked, 1):
        shown = {k: v for k, v in c["arguments"].items() if k != "server_name"}
        lines.append("| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            i, c["tool"], cell(c["server"] or "-"), cell(json.dumps(shown))[:90], c["first_ms"],
            "-" if c["repeat_ms"] is None else c["repeat_ms"], cell(c["outcome"]),
            "-" if c["rows"] is None else c["rows"], "-" if c["bytes"] is None else c["bytes"], "**OVER**" if c["over_bar"] else ""))
    lines += ["", "## Not timed", "", "| Tool | Server | Needed | Why |", "|---|---|---|---|"]
    for n in run.not_timed:
        lines.append("| %s | %s | %s | %s |" % (n["tool"], cell(n["server"] or "-"), cell(", ".join(n["needs"]) or "-"), cell(n["reason"])))
    lines += ["", "## Skipped, never called", "", "| Tool | Why |", "|---|---|"]
    for s in skipped:
        lines.append("| %s | %s |" % (s["tool"], cell(s["reason"])))
    with open(base + ".md", "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")
    return base


def parse_args(argv):
    p = argparse.ArgumentParser(description="Times every read-only MCP tool of a running Darling service or Lite (#10405).")
    p.add_argument("--target", choices=("darling", "lite"), default="darling", help="picks the default port, 5152 or 5151")
    p.add_argument("--url", default=os.environ.get("PM_MCP_URL"), help="MCP endpoint, default http://localhost:<port>/ (or PM_MCP_URL)")
    p.add_argument("--token", default=None, help="bearer token. Prefer the PM_MCP_TOKEN environment variable: an option shows in the process list")
    p.add_argument("--timeout", type=float, default=120.0, help="per-call timeout in seconds (default 120)")
    p.add_argument("--pause", type=float, default=0.2, help="seconds to wait between calls (default 0.2)")
    p.add_argument("--hours", default=",".join(str(h) for h in DEFAULT_HOURS), help="time ranges for tools that take hours_back")
    p.add_argument("--server", action="append", default=[], help="only this monitored server (repeatable)")
    p.add_argument("--tool", action="append", default=[], help="only tools matching this glob (repeatable)")
    p.add_argument("--exclude-tool", action="append", default=[], help="skip tools matching this glob (repeatable)")
    p.add_argument("--out-dir", default=".", help="where the JSON and Markdown files go")
    p.add_argument("--list", action="store_true", help="list what would be called and what would be skipped, call no tool")
    args = p.parse_args(argv)
    args.token = args.token or os.environ.get("PM_MCP_TOKEN") or None
    args.url = args.url or "http://localhost:%d/" % DEFAULT_PORTS[args.target]
    try:
        args.hours_list = sorted({int(h) for h in args.hours.split(",") if h.strip()})
    except ValueError:
        p.error("--hours takes whole numbers separated by commas")
    return args


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if args.token:
        _SECRETS.append(args.token)
    client = McpClient(args.url, args.token, args.timeout)
    started = datetime.datetime.now(datetime.timezone.utc)
    try:
        client.initialize()
        tools = client.list_tools()
    except urllib.error.HTTPError as ex:
        say("The server refused the first request with HTTP %d. Check the URL and the token." % ex.code)
        return 3
    except (urllib.error.URLError, OSError, RuntimeError, ValueError) as ex:
        say("Could not read the tool list: %s" % getattr(ex, "reason", ex))
        return 3
    if not tools or not any("readOnlyHint" in (t.get("annotations") or {}) for t in tools):
        say("Refusing to start: no tool carries a readOnlyHint, so a read cannot be told from a write.")
        return 2
    callable_tools, skipped = [], []
    for tool in sorted(tools, key=lambda t: t.get("name", "")):
        ok, reason = classify(tool)
        name = tool.get("name", "")
        if ok and args.tool and not any(fnmatch.fnmatch(name, g) for g in args.tool):
            continue
        if ok and any(fnmatch.fnmatch(name, g) for g in args.exclude_tool):
            continue
        (callable_tools if ok else skipped).append(tool if ok else {"tool": name, "reason": reason})
    # Reads that other tools take ids from run first, so a dependent tool finds its row and the source keeps its cold first call.
    callable_tools.sort(key=lambda t: (0 if t["name"] in SOURCE_TOOLS else 1, t["name"]))
    if args.list:
        for t in callable_tools:
            say("would call  " + t["name"])
        for s in skipped:
            say("skipped     %s  (%s)" % (s["tool"], s["reason"]))
        return 0
    servers = read_servers(client)
    if args.server:
        servers = [s for s in servers if s["server_name"] in args.server]
    run = Run(client, args)
    try:
        for tool in callable_tools:
            if tool["name"] == "list_servers":
                if not run.time_pair("list_servers", None, {}, None):
                    break
                continue
            run.time_tool(tool, servers, args.hours_list)
            if run.aborted:
                break
    except KeyboardInterrupt:
        run.aborted = "interrupted, the files hold the calls made so far"
    base = write_outputs(run, args, tools, skipped, started)
    over = sum(1 for c in run.calls if c["over_bar"])
    say("%d calls timed, %d over %d ms, %d not timed, %d skipped. Wrote %s.json and %s.md" % (
        len(run.calls), over, BAR_MS, len(run.not_timed), len(skipped), base, base))
    return 3 if run.aborted else 0


if __name__ == "__main__":
    sys.exit(main())
