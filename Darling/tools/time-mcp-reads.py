#!/usr/bin/env python3
"""Times every read-only MCP tool of a running Darling service or a running Lite against the 5 second bar (#10405).

Python standard library only. Run:
  python -I Darling/tools/time-mcp-reads.py --target darling --url https://HOST:5152/ --out-dir results
  python -I Darling/tools/time-mcp-reads.py --target lite --url http://localhost:5151/ --out-dir results

Use https for any host that is not this machine: a plain http URL sends the token in clear text, and the script warns when it is
given one (user:password in the URL is never sent and never written). The token comes from --token or the PM_MCP_TOKEN environment
variable (the environment variable is better: an option shows in the process list). Lite with its tokenless loopback setting needs
none. The token is sent only as the Authorization header and is never printed or written: every string that reaches the screen or a
file passes through redact(), and no transport error text is printed at all.

Use a token that is served no write tool (a reader token). The script refuses to start when the tool list holds any write tool, even
one it would never call. --allow-served-writes lifts that for a local test.

How it tells a read from a write: it asks the server for tools/list and calls a tool only when its annotations say readOnlyHint is exactly true
and destructiveHint, when given, is exactly false (a string "true" or "false" is neither). Darling and Lite both stamp those hints from their write policy, so a write, a server action
(kill_session, force_query_store_plan, evict_cached_plan, ...), purge_now and an investigation state change all carry readOnlyHint
false. A tool with no hint is skipped and listed. If no tool carries a hint the script refuses to start. A fixed list of every known
write name (WRITE_NAMES) is a second, stricter gate on top of the hint (it can only remove a tool, never add one).

It calls one tool at a time, with a per-call wall-clock deadline and a pause between calls, so it never adds load beyond one user.
After a timeout it sends the server an MCP cancel for that request and waits --cooldown seconds before the next call, because the
server may still be running the abandoned query. It stops after 3 failed calls in a row, at any 503, at any redirect, at the first
401, 403 or 429, and when --max-minutes pass.
It keeps one connection open and reuses it for every call (#10450), so a call's time holds no connect. It opens a new connection only
when the server closed the old one or a call failed, and the run summary gives the reconnects and their connect time.
Each call is made twice in a row, the first call and the repeat. For a cold first call restart the store service (and Lite) just
before the run. The script does not try to clear any cache.

Output: one JSON file with every call and a Markdown table ranked by time, each call over 5 seconds marked.
Exit code: 0 when the run finished, 2 when it refused to start (a write tool served, no hints, a bad option), 3 when the tool list could
not be read or the run stopped early for any reason (a stop rule, an unexpected error). A run that stopped early still writes both files.
A call answered with HTTP 400 or 404 after the server set up a session is recorded as session_lost and counts as a failed call.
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
import urllib.parse

BAR_MS = 5000
DEFAULT_HOURS = [1, 4, 24, 168]
# #10097: the field walk never timed get_store_query_history over 336 hours, with or without a query_id.
EXTRA_HOURS = {"get_store_query_history": [336]}
DEFAULT_PORTS = {"darling": 5152, "lite": 5151}
HANDLED_ARGS = {"server_name", "hours_back", "as_of"}
MAX_FAILURES_IN_A_ROW = 3

# Called even though the hint says read: never. Each has a reason the hint cannot carry.
NEVER_CALL = {
    "wait_for_investigation_requests": "waits on purpose",
    "call_tool": "a proxy that runs another tool by name, so the script could not tell what it calls",
    "purge_now": "deletes history",
    "measure_store_table": "its table argument is optional and a call without one is only safe while the server refuses it before scanning",
    "get_personal_tokens": "lists personal tokens, a server admin read",
    "get_web_access_groups": "reads the web access groups' secrets columns, a server admin read",
}
# A second gate by name, on top of the hint: every write tool either app registers. It is Darling's DarlingMcpWritePolicy.WriteTools and
# Lite's McpWritePolicy.WriteTools (Lite's is a subset of Darling's) plus InvestigationToolNames.StateChanging (the investigation tools
# carry readOnlyHint false and destructiveHint false, so they are in no write list). A name here is never called even if its hint says
# read-only, and a server that lists one fails the start check. A write added to either app later is held back by its hint alone.
WRITE_NAMES = frozenset({
    "add_alert_source", "add_servers", "analyze_now", "approve_investigation_note", "assign_query_tag", "assign_server_tag",
    "claim_investigation_request", "clear_change_window", "clear_quiet_window", "close_investigation_request",
    "correct_investigation_report", "create_custom_alert_rule", "create_custom_view", "create_known_pattern", "create_mute_rule",
    "create_notification_route", "create_plan_guide", "create_query_tag", "create_query_tag_rule", "create_server_tag",
    "create_web_access_group", "declare_change_window", "delete_custom_alert_rule", "delete_custom_view", "delete_known_pattern",
    "delete_mute_rule", "delete_notification_route", "delete_query_tag", "delete_query_tag_rule", "delete_server_tag",
    "delete_web_access_group", "disable_collector", "disable_server", "dismiss_alert_history", "drop_plan_guide", "edit_server",
    "enable_collector", "enable_server", "evict_cached_plan", "force_query_store_plan", "generate_webhook_signing_key",
    "kill_session", "merge_deadlock_signatures", "mint_personal_token", "mute_analysis_finding", "new_password_key",
    "pause_collection", "post_investigation_message", "purge_expired_mute_rules", "purge_now", "recompile_module",
    "record_investigation_feedback", "reject_investigation_note", "reload_config", "remove_alert_source", "remove_server",
    "remove_webhook_signing_key", "reset_collector_schedules", "reset_password_key", "restore_alert_history",
    "resume_collection", "revoke_personal_token", "rotate_alert_source", "rotate_web_access_group_token", "run_collectors_now",
    "save_environment_profile", "send_daily_health_report_now", "send_test_notification", "set_advanced_web_access",
    "set_agent_actions_enabled", "set_alert_threshold_override", "set_collector_databases", "set_collector_frequency",
    "set_collector_retention", "set_collector_run_at", "set_database_state_expected", "set_mute_rule_enabled",
    "set_notification_route_enabled", "set_notification_route_fallback", "set_quiet_window", "set_server_action",
    "set_server_excluded_databases", "set_server_xe_session_databases", "start_practice_request", "submit_investigation_report",
    "test_connection", "unassign_query_tag", "unassign_server_tag", "undo_agent_change", "undo_plan_change",
    "unforce_query_store_plan", "unmute_analysis_finding", "update_alert_settings", "update_custom_alert_rule",
    "update_custom_view", "update_known_pattern", "update_mute_rule", "update_notification_channels",
    "update_notification_route", "update_query_tag", "update_query_tag_rule", "update_server_tag", "update_service_flags",
    "update_web_access_group", "write_investigation_note",
})
# analyze_server saves findings unless it is given as_of (DarlingMcpTools.AnalyzeServer), so it only ever runs with as_of.
AS_OF_TOOLS = {"analyze_server"}

# Ids from earlier reads. Each entry names the tools it feeds ("*" means any tool that REQUIRES one of the bound arguments, as the
# Query Store ids feed every plan tool), so an id of one kind never reaches a tool it does not belong to. A required argument is always
# filled. An optional one narrows the call to one row, so the tool is timed twice over: without it and with it. The values come from the
# first row of the source read that holds every field named. per_server False means one read for the whole store, True one per server.
CHAIN = [
    # The store's own statements: query_id is optional, so the ranking half (no id) and the series half (with an id) are both timed.
    {"tools": {"get_store_query_history"}, "bind": {"query_id": "query_id"}, "source": "get_store_query_stats", "per_server": False},
    # A Query Store query: one row gives a matching database_name, query_id and plan_id (the tools may take query_id and plan_id as optional).
    {"tools": "*", "bind": {"database_name": "database_name", "query_id": "query_id", "plan_id": "plan_id"},
     "source": "get_query_store_top", "per_server": True},
    {"tools": "*", "bind": {"query_hash": "query_hash"}, "source": "get_top_queries_by_cpu", "per_server": True},
    {"tools": "*", "bind": {"sql_handle": "sql_handle"}, "source": "get_top_procedures_by_cpu", "per_server": True},
    # rule_id means a query tag rule for one tool and a custom alert rule for another: each source feeds only its own readers.
    {"tools": {"test_query_tag_rule"}, "bind": {"rule_id": "id"}, "source": "list_query_tag_rules", "per_server": False},
    {"tools": {"get_custom_alert_rule", "test_custom_alert_rule"}, "bind": {"rule_id": "id"}, "source": "list_custom_alert_rules",
     "per_server": False},
    {"tools": {"get_custom_view"}, "bind": {"view_id": "id"}, "source": "list_custom_views", "per_server": False},
]
SOURCE_TOOLS = {c["source"] for c in CHAIN} | {"list_servers"}
# Outcomes that count as a failed call for the stop after MAX_FAILURES_IN_A_ROW. An answer, even an error answer, is not one.
# session_lost: HTTP 400 or 404 on a call after the server gave this client a session id, which is how a server that dropped the session
# answers (every call after it gets the same answer).
FAILED_OUTCOMES = {"timeout", "connection_error", "bad_response", "no_response", "session_lost"}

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


def register_secret(token):
    """The token, and the spellings JSON and a URL give it."""
    for form in (token, json.dumps(token)[1:-1], urllib.parse.quote(token, safe="")):
        if form and form not in _SECRETS:
            _SECRETS.append(form)


def clean_url(url):
    """The URL without user:password, query and fragment, for everything that is shown or written."""
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    if ":" in host:
        host = "[%s]" % host
    if parts.port:
        host += ":%d" % parts.port
    return urllib.parse.urlunsplit((parts.scheme, host, parts.path, "", ""))


class HttpStatus(Exception):
    """A reply with a status of 300 or more. No redirect is followed."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


class McpClient:
    """Plain http.client: it follows no redirect and uses no proxy, so the Authorization header goes only to the host in --url.
    It keeps one connection open and reuses it for every call (#10450)."""

    def __init__(self, url, token, timeout):
        parts = urllib.parse.urlsplit(url)
        # The port is always passed on: http.client reads a bare IPv6 host such as ::1 with no port as host ":" and port 1.
        self.scheme, self.host = parts.scheme, parts.hostname
        self.port = parts.port if parts.port is not None else (443 if parts.scheme == "https" else 80)
        self.path = (parts.path or "/") + ("?" + parts.query if parts.query else "")
        self.token = token
        self.timeout = timeout
        self.session = None
        self._id = 0
        self._conn = None
        self.connects = 0  # connections opened, the first one included
        self.connect_ms_total = 0.0
        self.reconnect_ms = 0.0  # the connect time of every connection after the first

    def close(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()

    def _connect(self, limit):
        """Opens the one connection. Its time goes to connect_ms_total and, after the first connect, to reconnect_ms: run_call leaves
        it out of a call's ms (#10450), so a slow connect on the route never reads as a slow tool."""
        factory = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
        started = time.perf_counter()
        first = self.connects == 0
        self.connects += 1
        try:
            conn = factory(self.host, self.port, timeout=limit)
            try:
                conn.connect()
            except BaseException:
                conn.close()
                raise
            self._conn = conn
        finally:
            ms = (time.perf_counter() - started) * 1000
            self.connect_ms_total += ms
            if not first:
                self.reconnect_ms += ms

    def _post(self, payload, timeout=None):
        """One POST with a wall-clock deadline. The socket timeout is set to the time left before every read, and the deadline is
        checked after every chunk, so a server that keeps sending (an event stream with keepalive lines) cannot keep the call alive
        the way it keeps a plain socket idle timeout from ever firing.
        The connection is kept for the next call (HTTP/1.1 keep-alive, #10450) and closed after any exception, after a reply that
        says close, and at the end of the run. A reused socket the server had dropped fails before any byte of the reply: that
        one case is sent again on a fresh connection. A timeout or a partial reply is never sent again."""
        limit = timeout or self.timeout
        deadline = time.monotonic() + limit
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        body = json.dumps(payload).encode("utf-8")

        def left(sock):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout("per-call deadline")
            sock.settimeout(remaining)

        while True:
            reused = self._conn is not None
            if not reused:
                # the stale-socket retry connects too: it gets the time left, not the whole limit, or the call runs to twice its deadline
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise socket.timeout("per-call deadline")
                self._connect(max(remaining, 0.05))
            conn = self._conn
            try:
                if reused:
                    left(conn.sock)  # the previous call's last read left a timeout that may be a few ms: this call's send gets its own time left
                conn.request("POST", self.path, body=body, headers=headers)
                sock = conn.sock  # kept: a reply that closes the connection hands it to the response and clears conn.sock
                left(sock)
                response = conn.getresponse()
            except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):  # RemoteDisconnected is a ConnectionResetError
                self.close()
                if reused:
                    continue  # the server dropped the idle connection: nothing of the reply came, so one fresh connection is safe
                raise
            except BaseException:
                self.close()
                raise
            break
        try:
            chunks = []
            while not response.isclosed():  # closed once the body is read, and then the socket is gone too
                left(sock)
                chunk = response.read1(65536)
                if not chunk:
                    break
                chunks.append(chunk)
            code, reply_headers = response.status, response.headers
        except BaseException:
            self.close()
            raise
        if code >= 300 or response.will_close or not response.isclosed() or conn.sock is None:
            self.close()
        if code >= 300:
            raise HttpStatus(code)
        return code, reply_headers, b"".join(chunks)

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
        return message if isinstance(message, dict) else None

    def request(self, method, params=None):
        """One JSON-RPC request. Returns (message, byte_count). Raises on transport trouble."""
        self._id += 1
        want = self._id
        status, headers, body = self._post({"jsonrpc": "2.0", "id": want, "method": method, "params": params or {}})
        if headers.get("Mcp-Session-Id"):
            self.session = headers.get("Mcp-Session-Id")
        return self._message(headers, body, want), len(body)

    def notify(self, method, params=None, timeout=None):
        message = {"jsonrpc": "2.0", "method": method}
        if params:
            message["params"] = params
        self._post(message, timeout)

    def cancel_last(self):
        """Tells the server to stop the request it was last sent. Best effort: a server that has dropped the connection or does not
        take the notification is no worse off than before."""
        try:
            self.notify("notifications/cancelled", {"requestId": self._id, "reason": "time-mcp-reads gave up waiting"}, timeout=3)
        except Exception:
            pass

    def initialize(self):
        message, _ = self.request("initialize", {
            "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "time-mcp-reads", "version": "1"}})
        if not message or "result" not in message:
            raise RuntimeError("initialize returned no result")
        try:
            self.notify("notifications/initialized")
        except HttpStatus:
            pass  # a stateless server may answer the notification oddly, and does not need it

    def list_tools(self):
        tools, cursor = [], None
        while True:
            message, _ = self.request("tools/list", {"cursor": cursor} if cursor else {})
            result = message.get("result") if message else None
            if not isinstance(result, dict):
                raise RuntimeError("tools/list returned no result")
            tools.extend(t for t in (result.get("tools") or []) if isinstance(t, dict))
            cursor = result.get("nextCursor")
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
        return False, "readOnlyHint is not true (a write, a server action or an investigation state change)"
    if "destructiveHint" in annotations and annotations["destructiveHint"] is not False:
        return False, "destructiveHint is not false"
    if name in NEVER_CALL:
        return False, NEVER_CALL[name]
    if name in WRITE_NAMES:
        return False, "a known write tool although the hint says read-only"
    return True, ""


def served_writes(tools):
    """Names in the tool list that write: a hint that says so, or a name on the fixed write list. Only a real boolean true is read-only
    and only a real boolean false is not destructive, so a string such as "true" or "false" counts as a write (an absent hint is an
    unhinted tool, which classify skips)."""
    out = []
    for tool in tools:
        annotations = tool.get("annotations") or {}
        read_hint = annotations.get("readOnlyHint")
        if ((read_hint is not None and read_hint is not True)
                or ("destructiveHint" in annotations and annotations["destructiveHint"] is not False)
                or tool.get("name") in WRITE_NAMES):
            out.append(str(tool.get("name", "")))
    return sorted(out)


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
    """One timed call. The clock covers the request and the whole response body, and not a connect the call had to make. No transport error text is kept: a library's
    message can carry the request it failed on, so a failed transport records its class name only."""
    record = {"ms": None, "outcome": None, "status": None, "rows": None, "bytes": None, "detail": None}
    payload = None
    started = time.perf_counter()
    connect_before = client.connect_ms_total

    def elapsed_ms():
        # a connect this call paid for is counted in the run summary and not in the call's ms (#10450)
        return round(max((time.perf_counter() - started) * 1000 - (client.connect_ms_total - connect_before), 0), 1)

    try:
        message, size = client.request("tools/call", {"name": name, "arguments": arguments})
        record["ms"] = elapsed_ms()
        record["bytes"] = size
        if message is None:
            record["outcome"] = "no_response"
        elif "error" in message:
            record["outcome"] = "rpc_error"
            record["detail"] = redact(json.dumps(message["error"]))[:300]
        else:
            result = message.get("result")
            result = result if isinstance(result, dict) else {}
            content = result.get("content")
            text = "".join(c.get("text", "") for c in (content if isinstance(content, list) else [])
                           if isinstance(c, dict) and c.get("type") == "text" and isinstance(c.get("text", ""), str))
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
    except HttpStatus as ex:
        record["ms"] = elapsed_ms()
        if ex.code in (400, 404) and client.session:
            record["outcome"] = "session_lost"
            record["detail"] = "HTTP %d on a call after the session was set up" % ex.code
        else:
            record["outcome"] = "http_%d" % ex.code
    except ValueError:
        record["ms"] = elapsed_ms()
        record["outcome"] = "bad_response"
    except (http.client.HTTPException, OSError) as ex:
        record["ms"] = elapsed_ms()
        if isinstance(ex, socket.timeout):
            record["outcome"] = "timeout"
            client.cancel_last()
        else:
            record["outcome"] = "connection_error"
            record["detail"] = type(ex).__name__
    return record, payload


class Run:
    def __init__(self, client, args, allowed):
        self.client = client
        self.args = args
        self.allowed = allowed  # the tools the check let through, less those --exclude-tool removed: the only ones ever called
        self.calls = []
        self.not_timed = []
        self.notes = []  # a tool timed in a changed way because its schema was malformed
        self.payloads = {}
        self.aborted = None
        self.failures_in_a_row = 0
        self.stop_at = time.monotonic() + args.max_minutes * 60

    def pause(self):
        if self.args.pause > 0:
            time.sleep(self.args.pause)

    def call(self, name, arguments):
        """The one place a tool is called. A tool outside the allowed set is never sent, and no call starts once the run is aborted
        or past --max-minutes. Returns (record, payload), or (None, None) when no call was made."""
        if name not in self.allowed or self.aborted:
            return None, None
        if time.monotonic() > self.stop_at:
            self.aborted = "the --max-minutes cap of %g passed, so the run stopped" % self.args.max_minutes
            return None, None
        record, payload = run_call(self.client, name, arguments)
        outcome = record["outcome"]
        if outcome == "timeout" and self.args.cooldown > 0:
            time.sleep(self.args.cooldown)  # the server may still be running the abandoned query
        self.pause()
        if outcome in ("http_401", "http_403", "http_429"):
            # A wrong token is throttled by the service after a few tries: stop at the first refusal.
            self.aborted = "the server answered %s to a call, so the run stopped" % outcome[5:]
        elif outcome == "http_503":
            self.aborted = "the server answered 503 to a call, so the run stopped"
        elif outcome.startswith("http_3"):
            self.aborted = "the server answered %s (a redirect) to a call and the script follows none, so the run stopped" % outcome[5:]
        if outcome in FAILED_OUTCOMES or (outcome.startswith("http_5")):
            self.failures_in_a_row += 1
            if self.failures_in_a_row >= MAX_FAILURES_IN_A_ROW and not self.aborted:
                self.aborted = "%d calls in a row failed, so the run stopped" % self.failures_in_a_row
        else:
            self.failures_in_a_row = 0
        return record, payload

    def source_payload(self, source, server):
        key = (source, server if server else None)
        if key in self.payloads:
            return self.payloads[key]
        # The source tool was not part of this run's calls (filtered out, or it failed): read it once, untimed, through the same gate.
        arguments = {"server_name": server} if server else {}
        _, payload = self.call(source, arguments)
        self.payloads[key] = payload
        return payload

    def keep_payload(self, tool, server, hours, payload):
        if tool not in SOURCE_TOOLS or payload is None:
            return
        key = (tool, server)
        if key not in self.payloads or hours == 24:
            self.payloads[key] = payload

    def resolve(self, tool_name, props, required, server):
        """Ids for one tool: (filled required, filled optional, optional args wanted, required args still unfilled)."""
        base, narrowed, wanted = {}, {}, []
        for entry in CHAIN:
            if entry["tools"] != "*" and tool_name not in entry["tools"]:
                continue
            req = [a for a in entry["bind"] if a in props and a in required and a not in base]
            opt = [a for a in entry["bind"] if a in props and a not in required and a not in narrowed]
            if entry["tools"] == "*" and not req:
                continue  # a tool that takes the id only as an optional argument is not one of this id's readers
            if not req and not opt:
                continue
            wanted += [a for a in opt if a not in wanted]
            payload = self.source_payload(entry["source"], server if entry["per_server"] else None)
            if payload is None:
                continue
            row = find_row(payload, [entry["bind"][a] for a in req + opt])
            if row is None and req and opt:
                row = find_row(payload, [entry["bind"][a] for a in req])
                opt = []
            if row is None:
                continue
            for a in req:
                base[a] = coerce(row[entry["bind"][a]], props[a])
            for a in opt:
                narrowed[a] = coerce(row[entry["bind"][a]], props[a])
        return base, narrowed, wanted, [a for a in required if a not in base]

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
        if "hours_back" in props and not isinstance(props["hours_back"], dict):
            # A schema that is no object says nothing about the range, so the tool is timed once with no hours_back, and the run goes on.
            self.notes.append({"tool": name, "note": "hours_back has a schema that is not an object, so the tool is timed with no hours_back"})
        elif "hours_back" in props:
            wanted = sorted(set(hours_list) | set(EXTRA_HOURS.get(name, [])))
            low, high = props["hours_back"].get("minimum"), props["hours_back"].get("maximum")
            ranges = [h for h in wanted if (low is None or h >= low) and (high is None or h <= high)]
            if not ranges:
                self.add_not_timed(name, "no wanted time range fits hours_back's minimum and maximum")
                return
        targets = [None]
        if "server_name" in props:
            # Every enabled server, whichever engine: a tool that answers either engine (analyze_server) is timed on both, and a
            # tool that does not answers with a refusal, which is recorded as not applicable and costs one call.
            targets = list(servers)
            if not targets:
                self.add_not_timed(name, "no enabled monitored server (list_servers gave none, or it was not read)", ["server_name"])
                return
        pg_tool = name.startswith("get_pg_")
        for target in targets:
            server = target["server_name"] if target else None
            cross = bool(target) and pg_tool != target["is_pg"]
            base, narrowed, wanted, missing = self.resolve(name, props, required, server)
            if missing:
                self.add_not_timed(name, "required argument(s) not filled by any earlier read", missing, server)
                continue
            variants = [base]
            if wanted:
                if narrowed:
                    variants.append({**base, **narrowed})
                else:
                    self.add_not_timed(name, "optional id from an earlier read: the read returned no row or was not read", wanted, server)
            for filled in variants:
                for hours in ranges:
                    arguments = dict(filled)
                    if server:
                        arguments["server_name"] = server
                    if hours is not None:
                        arguments["hours_back"] = hours
                    if name in AS_OF_TOOLS:
                        arguments["as_of"] = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1)).strftime(
                            "%Y-%m-%dT%H:%M:%SZ")
                    result = self.time_pair(name, server, arguments, hours, cross)
                    if self.aborted:
                        return
                    if result == "not_applicable":
                        break
                if result == "not_applicable":
                    break

    def time_pair(self, name, server, arguments, hours, cross=False):
        first, payload = self.call(name, arguments)
        if first is None:
            return "stopped"
        self.keep_payload(name, server, hours, payload)
        not_applicable = cross and first["outcome"] in ("invalid", "not_collected")
        repeat = None
        if (not self.aborted and not not_applicable and first["outcome"] not in FAILED_OUTCOMES
                and not first["outcome"].startswith("http_")):
            repeat, _ = self.call(name, arguments)
        outcome = "not_applicable" if not_applicable else first["outcome"]
        row = {
            "tool": name, "server": server, "arguments": arguments,
            "first_ms": first["ms"], "repeat_ms": repeat["ms"] if repeat else None,
            "outcome": outcome, "repeat_outcome": repeat["outcome"] if repeat else None,
            "status": first["status"], "rows": first["rows"], "bytes": first["bytes"], "detail": first["detail"],
            "not_applicable": not_applicable,
        }
        row["worst_ms"] = max(v for v in (row["first_ms"], row["repeat_ms"]) if v is not None)
        # A timeout is over the bar whatever --timeout is, on the first call or on the repeat.
        row["over_bar"] = row["worst_ms"] > BAR_MS or first["outcome"] == "timeout" or (repeat is not None and repeat["outcome"] == "timeout")
        self.calls.append(row)
        say("%-44s %-24s first %8.0f ms  repeat %s  %s%s" % (
            name, server or "-", first["ms"] or 0, ("%8.0f ms" % repeat["ms"]) if repeat and repeat["ms"] is not None else "       -",
            outcome, "  OVER 5 s" if row["over_bar"] else ""))
        return "not_applicable" if not_applicable else "ok"


def read_servers(run, payload):
    """The enabled monitored servers from a list_servers answer. The status field is the one both apps write: Darling's
    DarlingMcpDataTools.RenderServerList and Lite's McpDiscoveryTools.ListServers say Disabled for a server whose collection is off."""
    out = []
    for s in (payload.get("servers") if isinstance(payload, dict) else None) or []:
        if not isinstance(s, dict) or not s.get("server_name") or str(s.get("status", "")).lower() == "disabled":
            continue
        out.append({"server_name": s["server_name"], "is_pg": "postgres" in str(s.get("engine_kind") or "").lower()})
    return out


def list_servers_failure(record, payload):
    """None when list_servers answered with a server list (or the empty answer for no servers), else why it did not."""
    if record is None:
        return "it was not called"
    if record["outcome"] == "empty":
        return None
    if record["outcome"] != "ok" or not isinstance(payload, dict) or not isinstance(payload.get("servers"), list):
        detail = (": " + record["detail"]) if record.get("detail") else ""
        return "outcome %s%s" % (record["outcome"], detail)
    return None


def write_outputs(run, args, tools, skipped, started):
    stamp = started.strftime("%Y%m%dT%H%M%SZ")
    os.makedirs(args.out_dir, exist_ok=True)
    base = os.path.join(args.out_dir, "mcp-read-times-%s-%s" % (args.target, stamp))
    ranked = sorted(run.calls, key=lambda c: c["worst_ms"], reverse=True)
    document = {
        "target": args.target, "url": clean_url(args.url), "bar_ms": BAR_MS, "started_utc": started.isoformat(),
        "finished_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(), "timeout_seconds": args.timeout,
        "cooldown_seconds": args.cooldown, "max_minutes": args.max_minutes,
        "connections": {"connects": run.client.connects, "reconnects": max(run.client.connects - 1, 0),
                        "reconnect_ms": round(run.client.reconnect_ms, 1)},
        "aborted": run.aborted, "tools_listed": len(tools), "calls": run.calls, "not_timed": run.not_timed, "notes": run.notes, "skipped": skipped,
    }
    with open(base + ".json", "w", encoding="utf-8", newline="\n") as fh:
        fh.write(redact(json.dumps(document, indent=2)))
    over = [c for c in ranked if c["over_bar"]]
    not_applicable = sum(1 for c in run.calls if c["not_applicable"])

    def cell(value):
        return str(value).replace("|", "\\|").replace("\n", " ")

    lines = ["# MCP read times: %s" % args.target, "",
             "%d calls timed (%d not applicable to the server's engine), %d over the %d ms bar. %d tools listed, %d skipped as not "
             "read-only, %d not timed." % (len(run.calls), not_applicable, len(over), BAR_MS, len(tools), len(skipped), len(run.not_timed)),
             ""]
    lines += ["One connection is kept and reused (#10450): %d opened, %d reconnects costing %.0f ms of connect time, which no call's ms includes."
              % (run.client.connects, max(run.client.connects - 1, 0), run.client.reconnect_ms), ""]
    if run.aborted:
        lines += ["**Run stopped early:** " + cell(run.aborted), ""]
    lines += ["| Rank | Tool | Server | Arguments | First ms | Repeat ms | Outcome | Rows | Bytes | Over 5 s |", "|---|---|---|---|---|---|---|---|---|---|"]
    for i, c in enumerate(ranked, 1):
        shown = {k: v for k, v in c["arguments"].items() if k != "server_name"}
        lines.append("| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            i, cell(c["tool"]), cell(c["server"] or "-"), cell(json.dumps(shown))[:90], c["first_ms"],
            "-" if c["repeat_ms"] is None else c["repeat_ms"], cell(c["outcome"]),
            "-" if c["rows"] is None else c["rows"], "-" if c["bytes"] is None else c["bytes"], "**OVER**" if c["over_bar"] else ""))
    lines += ["", "## Not timed", "", "| Tool | Server | Needed | Why |", "|---|---|---|---|"]
    for n in run.not_timed:
        lines.append("| %s | %s | %s | %s |" % (cell(n["tool"]), cell(n["server"] or "-"), cell(", ".join(n["needs"]) or "-"), cell(n["reason"])))
    if run.notes:
        lines += ["", "## Notes", "", "| Tool | Note |", "|---|---|"] + ["| %s | %s |" % (cell(n["tool"]), cell(n["note"])) for n in run.notes]
    lines += ["", "## Skipped, never called", "", "| Tool | Why |", "|---|---|"]
    for s in skipped:
        lines.append("| %s | %s |" % (cell(s["tool"]), cell(s["reason"])))
    with open(base + ".md", "w", encoding="utf-8", newline="\n") as fh:
        fh.write(redact("\n".join(lines) + "\n"))  # the whole text, so a tool name or a reason the server chose is covered too
    return base


def parse_args(argv):
    p = argparse.ArgumentParser(description="Times every read-only MCP tool of a running Darling service or Lite (#10405).")
    p.add_argument("--target", choices=("darling", "lite"), default="darling", help="picks the default port, 5152 or 5151")
    p.add_argument("--url", default=os.environ.get("PM_MCP_URL"), help="MCP endpoint, default http://localhost:<port>/ (or PM_MCP_URL). "
                   "Use https for any other host")
    p.add_argument("--token", default=None, help="bearer token. Prefer the PM_MCP_TOKEN environment variable: an option shows in the process list")
    p.add_argument("--timeout", type=float, default=120.0, help="per-call wall-clock deadline in seconds (default 120)")
    p.add_argument("--pause", type=float, default=0.2, help="seconds to wait between calls (default 0.2)")
    p.add_argument("--cooldown", type=float, default=10.0, help="seconds to wait after a timed-out call (default 10)")
    p.add_argument("--max-minutes", type=float, default=60.0, help="stop the run after this many minutes (default 60)")
    p.add_argument("--hours", default=",".join(str(h) for h in DEFAULT_HOURS), help="time ranges for tools that take hours_back")
    p.add_argument("--server", action="append", default=[], help="only this monitored server (repeatable)")
    p.add_argument("--tool", action="append", default=[], help="only tools matching this glob (repeatable)")
    p.add_argument("--exclude-tool", action="append", default=[], help="skip tools matching this glob (repeatable). A skipped tool is not "
                   "called as an id source either")
    p.add_argument("--out-dir", default=".", help="where the JSON and Markdown files go")
    p.add_argument("--list", action="store_true", help="list what would be called and what would be skipped, call no tool")
    p.add_argument("--allow-served-writes", action="store_true",
                   help="start although the tool list holds write tools (a local test only: use a reader token for a real run)")
    args = p.parse_args(argv)
    args.token = (args.token or os.environ.get("PM_MCP_TOKEN") or "").strip() or None
    args.url = args.url or "http://localhost:%d/" % DEFAULT_PORTS[args.target]
    try:
        parts = urllib.parse.urlsplit(args.url)
        valid_url = parts.scheme in ("http", "https") and bool(parts.hostname) and (parts.port is None or parts.port > 0)
    except ValueError:
        valid_url = False
    if not valid_url:
        p.error("--url must be an http or https URL with a host")
    try:
        args.hours_list = sorted({int(h) for h in args.hours.split(",") if h.strip()})
    except ValueError:
        p.error("--hours takes whole numbers separated by commas")
    if not args.hours_list or args.hours_list[0] < 1:
        p.error("--hours takes whole numbers of 1 or more")
    if args.timeout <= 0 or args.max_minutes <= 0 or args.pause < 0 or args.cooldown < 0:
        p.error("--timeout and --max-minutes must be above 0, --pause and --cooldown 0 or more")
    return args


def is_header_safe(token):
    return all(0x21 <= ord(c) <= 0x7e for c in token)


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if args.token:
        if not is_header_safe(args.token):
            say("The token holds a character that cannot be sent in a header (a control character, a space or a non-ASCII character). "
                "Check how it was read from its file.")
            return 2
        register_secret(args.token)
    if urllib.parse.urlsplit(args.url).scheme == "http" and args.token and (urllib.parse.urlsplit(args.url).hostname or "") not in (
            "localhost", "127.0.0.1", "::1"):
        say("Warning: the URL is plain http, so the token travels in clear text. Use https.")
    client = McpClient(args.url, args.token, args.timeout)
    try:
        return run_main(args, client)
    finally:
        client.close()


def run_main(args, client):
    started = datetime.datetime.now(datetime.timezone.utc)
    try:
        client.initialize()
        tools = client.list_tools()
    except HttpStatus as ex:
        if ex.code < 400:
            say("The server answered the first request with a redirect (HTTP %d). The script follows none: check --url." % ex.code)
        else:
            say("The server refused the first request with HTTP %d. Check the URL and the token." % ex.code)
        return 3
    except (http.client.HTTPException, OSError, RuntimeError, ValueError) as ex:
        say("Could not read the tool list (%s). Check that the service is up and --url is right." % type(ex).__name__)
        return 3
    callable_tools, skipped, allowed, servers = [], [], set(), []
    run = Run(client, args, allowed)  # allowed is filled below, in place
    # The check of the tool list is inside the try with the calls: a tool entry that breaks it ends the run with the summary and
    # exit code 3, the same as a failure during the calls, not with a traceback and no files.
    try:
        if not tools or not any("readOnlyHint" in (t.get("annotations") or {}) for t in tools):
            say("Refusing to start: no tool carries a readOnlyHint, so a read cannot be told from a write.")
            return 2
        served = served_writes(tools)
        if served and not args.allow_served_writes:
            say("Refusing to start: this token is served %d write tool(s): %s. Use a reader token, one that is served no write tool."
                % (len(served), ", ".join(served[:8]) + (", ..." if len(served) > 8 else "")))
            return 2
        for tool in sorted(tools, key=lambda t: str(t.get("name", ""))):
            ok, reason = classify(tool)
            name = str(tool.get("name", ""))
            if ok and any(fnmatch.fnmatch(name, g) for g in args.exclude_tool):
                continue
            if ok:
                allowed.add(name)
            if ok and args.tool and not any(fnmatch.fnmatch(name, g) for g in args.tool):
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
        if "list_servers" in allowed:
            if any(t["name"] == "list_servers" for t in callable_tools):
                run.time_pair("list_servers", None, {}, None)
                record = run.calls[-1] if run.calls else None
            else:
                # --tool left it out of the timed set, but the server list is still needed
                record, payload = run.call("list_servers", {})
                run.payloads[("list_servers", None)] = payload
            payload = run.payloads.get(("list_servers", None))
            why = list_servers_failure(record, payload)
            if why and not run.aborted:
                # Nothing per server can be timed without the server list: say so, rather than list every such tool as not timed.
                run.aborted = "list_servers failed (%s), so no per-server tool can be timed" % why
            servers = read_servers(run, payload)
        if args.server:
            servers = [s for s in servers if s["server_name"] in args.server]
        for tool in callable_tools:
            if run.aborted:
                break
            if tool["name"] == "list_servers":
                continue
            run.time_tool(tool, servers, args.hours_list)
    except KeyboardInterrupt:
        run.aborted = "interrupted, the files hold the calls made so far"
    except Exception as ex:
        run.aborted = "stopped by an unexpected %s, the files hold the calls made so far" % type(ex).__name__
    base = write_outputs(run, args, tools, skipped, started)
    over = sum(1 for c in run.calls if c["over_bar"])
    say("%d calls timed, %d over %d ms, %d not timed, %d skipped. Wrote %s.json and %s.md" % (
        len(run.calls), over, BAR_MS, len(run.not_timed), len(skipped), base, base))
    say("%d reconnects costing %.0f ms of connect time, counted in no call's ms." % (max(client.connects - 1, 0), client.reconnect_ms))
    if run.aborted:
        say("The run stopped early: " + run.aborted)
    return 3 if run.aborted else 0


if __name__ == "__main__":
    sys.exit(main())
