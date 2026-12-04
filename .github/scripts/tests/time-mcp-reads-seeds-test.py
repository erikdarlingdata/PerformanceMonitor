#!/usr/bin/env python3
"""Offline test of the seed layer of Darling/tools/time-mcp-reads.py (#10456) against a fake in-process MCP client. No network, no real
server. Run: python -I .github/scripts/tests/time-mcp-reads-seeds-test.py. TMR_UNDER_TEST names another copy of the script, a path from
this test's folder or an absolute one."""
import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, os.environ.get("TMR_UNDER_TEST") or os.path.join("..", "..", "..", "Darling", "tools", "time-mcp-reads.py"))
spec = importlib.util.spec_from_file_location("tmr_seeded", SCRIPT)
tmr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tmr)

READ = {"readOnlyHint": True, "destructiveHint": False}
WRITE = {"readOnlyHint": False, "destructiveHint": False}
HB = {"type": "integer", "minimum": 1, "maximum": 2160}
S = {"type": "string"}
I = {"type": "integer"}


def tool(name, props=None, required=(), annotations=READ):
    return {"name": name, "annotations": annotations,
            "inputSchema": {"type": "object", "properties": props or {}, "required": list(required)}}


SRV = {"server_name": S}
SRV_HB = {"server_name": S, "hours_back": HB}
TOOLS = [
    tool("list_servers"),
    tool("get_wait_stats", SRV_HB), tool("get_perfmon_stats", {**SRV, "counter_name": S}),
    tool("get_table_index_sizes", {**SRV, "database_name": S}), tool("get_database_sizes", {**SRV, "database_name": S}),
    tool("get_top_queries_by_cpu", SRV_HB), tool("get_query_store_top", SRV_HB),
    tool("get_active_queries", SRV_HB), tool("get_blocking", SRV_HB), tool("get_deadlocks", SRV_HB),
    tool("get_plan_xml", {"query_hash": S, **SRV, "database_name": S}, ["query_hash"]),
    tool("list_custom_views"), tool("get_custom_view", {"view_id": I}, ["view_id"]),
    tool("list_custom_alert_rules"), tool("list_investigation_requests", {**SRV}), tool("get_investigation_reports", SRV_HB),
    tool("get_query_trend", {"query_hash": S, "database_name": S, **SRV_HB}, ["query_hash", "database_name"]),
    tool("analyze_query_store_plan", {"database_name": S, "query_id": I, "plan_id": I, **SRV}, ["database_name", "query_id"]),
    # seeded tools
    tool("find_queries_by_text", {"pattern": S, **SRV, "database_name": S, "limit": I}, ["pattern"]),
    tool("get_wait_trend", {"wait_type": S, **SRV_HB}, ["wait_type"]),
    tool("get_server_trend", {"metric": S, **SRV_HB}, ["metric"]),
    tool("get_perfmon_trend", {"counter_name": S, **SRV_HB}, ["counter_name"]),
    tool("get_query_fleet_summary", {"query_hash": S, "hours_back": HB}, ["query_hash"]),
    tool("get_finops", {"view": S, **SRV_HB}, ["view"]),
    tool("get_finops_inventory", {"view": S}, ["view"]),
    tool("find_database", {"database_name": S}, ["database_name"]),
    tool("get_object_definition", {"database_name": S, "object_name": S, **SRV}, ["database_name", "object_name"]),
    tool("get_query_repro_script", {"kind": S, **SRV, "database_name": S, "query_hash": S, "query_id": I}, ["kind"]),
    tool("analyze_plan_xml", {"plan_xml": S}, ["plan_xml"]),
    tool("find_tools", {"query": S}, ["query"]),
    tool("run_custom_view_panel", {"spec": S}, ["spec"]), tool("validate_custom_view", {"definition": S}, ["definition"]),
    tool("get_custom_alert_rule", {"rule_id": I}, ["rule_id"]),
    tool("validate_custom_alert_rule", {"definition": S}, ["definition"]),
    tool("get_investigation_evidence", {"request_id": S}, ["request_id"]),
    tool("get_active_query_plan_xml", {"collection_time": S, "session_id": I, **SRV, "request_id": I}, ["collection_time", "session_id"]),
    tool("get_blocking_plan_xml", {"event_time": S, "blocked_spid": I, "blocking_spid": I, **SRV, "blocked_ecid": I, "blocking_ecid": I,
                                   "database_name": S}, ["event_time", "blocked_spid", "blocking_spid"]),
    tool("get_deadlock_plan_xml", {"collection_time": S, "deadlock_time": S, **SRV, "victim_process_id": S, "database_name": S},
         ["collection_time", "deadlock_time"]),
    tool("list_custom_alert_templates"), tool("list_query_tags"),
    tool("get_pg_column_stats", SRV), tool("get_pg_top_queries", SRV_HB),
    tool("test_custom_alert_rule", {"rule_id": I, "definition": S}),
    tool("backtest_custom_alert_rule", {"rule_id": I, "definition": S, "servers": S, "hours": {"type": "number"}, "as_of": S}),
    tool("compare_analysis", {**SRV, "hours_back": I, "baseline_hours_back": I, "as_of": S}),
    tool("find_schema_objects", {**SRV, "database_name": S, "name_contains": S, "column_name": S}),
    tool("get_object_usage", {**SRV, "days_back": I, "database_name": S}),
    tool("test_query_tag_rule", {"rule_id": I, "field": S, "pattern": S, "tag_id": I, "server_id": I, "window_hours": I}),
    tool("get_identity_capacity", {**SRV, "hours_back": I, "as_of": S, "database_name": S}),
    tool("find_hotspots", {"area": S, **SRV_HB}, ["area"]),
    tool("analyze_window", {"area": S, "start_utc": S, "end_utc": S, **SRV}, ["area", "start_utc", "end_utc"]),
    # held back: keyed off an action, and a write the hint marks
    tool("get_command_result", {"command_id": S}, ["command_id"]),
    tool("get_compiles_after_evict", {"evict_id": S}, ["evict_id"]),
    tool("kill_session", {"session_id": I}, ["session_id"], WRITE),
    tool("create_custom_view", {"name": S, "definition": S}, ["name", "definition"], WRITE),
]
WRITE_NAMES_IN_LIST = {"kill_session", "create_custom_view"}

PLAN = "<ShowPlanXML><Plan/></ShowPlanXML>"
VIEW_DEF = {"panels": [{"source": "wait_stats", "measure": "wait_ms"}]}
RULE_DEF = {"metric": "cpu", "predicate": {">": 90}}
TEMPLATE_DEF = {"metric": "sql-cpu", "predicate": {">": 80}}
EMPTY = {"status": "empty"}


PG_MODE = False  # True: the size reads answer not_collected, as on a PostgreSQL target, and the pg_ reads hold the rows
NOT_COLLECTED = {"status": "not_collected", "database_name": None}


def payload(name, args):
    srv = args.get("server_name")
    if PG_MODE and name in ("get_table_index_sizes", "get_database_sizes"):
        return NOT_COLLECTED
    if name == "get_pg_column_stats":
        return {"columns": [{"database_name": "pgdb", "schema_name": "public", "table_name": "ab"},
                            {"database_name": "pgdb", "schema_name": "public", "table_name": "cart", "column_name": "id"}]}
    if name == "get_pg_top_queries":
        return {"queries": [{"queryid": "1", "database_name": "rdsadmin"}, {"queryid": "2", "database_name": "pgdb"}]}
    if name == "list_servers":
        return {"servers": [{"server_name": "srvA", "engine_kind": "sqlserver", "status": "Enabled"},
                            {"server_name": "srvB", "engine_kind": "sqlserver", "status": "Enabled"}]}
    if name == "get_wait_stats":
        return {"wait_types": [{"wait_type": "CXPACKET"}, {"wait_type": "LCK_M_S"}]}
    if name == "get_perfmon_stats":
        return {"counters": [{"counter_name": "Batch Requests/sec"}, {"counter_name": "Page life expectancy"}]}
    if name == "get_table_index_sizes":
        return {"database_name": "all", "tables": [{"database_name": "DbX", "schema_name": "dbo", "table_name": "T1"},
                                                   {"database_name": "DbX", "schema_name": "dbo", "table_name": "Orders"}]}
    if name == "get_database_sizes":
        return {"server": srv, "database_name": "echo", "databases": [{"database_name": "DbX", "total_size_mb": 5}]}
    if name == "get_top_queries_by_cpu":
        return {"queries": [{"query_hash": "0xABC", "database_name": "DbX", "sql_handle": "0x01"}]}
    if name == "get_query_store_top":
        # srvA: rows in every window. srvB: nothing in 24 h and under, rows only at 168 h, so the kept answer must be the one with rows.
        if srv == "srvB" and args.get("hours_back") != 168:
            return EMPTY
        return {"rows": [{"database_name": "DbX", "query_id": "12", "plan_id": 99, "query_hash": "0xQS"}]}
    if name == "get_active_queries":
        return EMPTY if srv == "srvB" else {"snapshots": [{"collection_time": "2026-01-01T00:00:00Z", "session_id": 55, "request_id": 0}]}
    if name == "get_blocking":
        return EMPTY if srv == "srvB" else {"events": [{"event_time": "2026-01-01T00:00:00Z", "blocked_spid": 60, "blocking_spid": 61,
                                                        "blocked_ecid": 0, "blocking_ecid": 0, "database_name": "DbX"}]}
    if name == "get_deadlocks":
        return EMPTY if srv == "srvB" else {"deadlocks": [{"collection_time": "2026-01-01T00:00:00Z", "deadlock_time": "2026-01-01T00:00:01Z",
                                                           "victim_process_id": "process1", "database_name": "DbX"}]}
    if name == "list_custom_views":
        return [{"id": 7, "name": "v", "kind": "dashboard"}]
    if name == "get_custom_view":
        return {"id": 7, "name": "v", "definition": VIEW_DEF, "version": 1}
    if name == "list_custom_alert_rules":
        return [{"id": 3, "name": "r"}]
    if name == "get_custom_alert_rule":
        return {"id": 3, "name": "r", "definition": RULE_DEF, "version": 1}
    if name == "list_custom_alert_templates":
        return {"templates": [{"key": "pg-dead", "definition": {"metric": "pg"}}, {"key": "sql-cpu", "definition": TEMPLATE_DEF}]}
    if name == "list_query_tags":
        return {"status": "ok", "tags": [{"tag_id": 4, "name": "t"}]}
    if name == "list_investigation_requests":
        return {"status": "ok", "requests": [{"request_id": "11111111-2222-3333-4444-555555555555", "state": "open"}]}
    return EMPTY


class FakeClient:
    calls = []  # (tool, arguments) in order

    def __init__(self, url, token, timeout):
        self.session = None
        # the script's client keeps one connection and counts its connect time apart
        self.connect_ms_total = 0.0
        self.reconnect_ms = 0.0
        self.connects = 1

    def close(self):
        pass

    def initialize(self):
        pass

    def list_tools(self):
        return TOOLS

    def cancel_last(self):
        pass

    def request(self, method, params=None):
        if method != "tools/call":
            return {"result": {}}, 2
        name, args = params["name"], params["arguments"]
        FakeClient.calls.append((name, dict(args)))
        text = PLAN if name == "get_plan_xml" else json.dumps(payload(name, args))
        return {"jsonrpc": "2.0", "id": 1, "result": {"content": [{"type": "text", "text": text}]}}, len(text)


def run_main(extra=()):
    FakeClient.calls = []
    tmr.McpClient = FakeClient
    out = tempfile.mkdtemp(prefix="tmr-test-")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = tmr.main(["--url", "http://localhost:1/", "--out-dir", out, "--pause", "0", "--allow-served-writes", *extra])
    doc = None
    for f in os.listdir(out):
        if f.endswith(".json"):
            with open(os.path.join(out, f), encoding="utf-8") as fh:
                doc = json.load(fh)
    return code, doc, buf.getvalue()


class SeededRun(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.code, cls.doc, cls.stdout = run_main()
        cls.calls = list(FakeClient.calls)

    def args_of(self, name):
        """Distinct argument sets the tool was called with (the repeat call is the same set)."""
        seen = []
        for n, a in self.calls:
            if n == name and a not in seen:
                seen.append(a)
        return seen

    def assertCalled(self, name, expected):
        got = self.args_of(name)
        for e in expected:
            self.assertIn(e, got, "%s was not called with %r; calls: %r" % (name, e, got))

    def test_run_finished(self):
        self.assertEqual(self.code, 0, self.stdout)
        self.assertIsNone(self.doc["aborted"])

    def test_find_queries_by_text(self):
        self.assertCalled("find_queries_by_text", [
            {"pattern": "SELECT", "server_name": s} for s in ("srvA", "srvB")] + [
            {"pattern": "T1", "database_name": "DbX", "server_name": s} for s in ()] + [
            {"pattern": "Orders", "database_name": "DbX", "server_name": s} for s in ("srvA", "srvB")] + [{"pattern": "Orders"}])

    def test_wait_trend(self):
        self.assertCalled("get_wait_trend", [{"wait_type": "CXPACKET", "server_name": s, "hours_back": h}
                                             for s in ("srvA", "srvB") for h in (24, 168)])

    def test_server_trend(self):
        metrics = ["total_waits", "cpu_scheduler", "memory_clerks", "plan_cache", "latch", "spinlock", "session_stats",
                   "collector_duration", "tempdb_file_io", "tempdb_size", "file_io_throughput"]
        want = [{"metric": m, "server_name": s, "hours_back": 24} for s in ("srvA", "srvB") for m in metrics]
        want += [{"metric": "total_waits", "server_name": s, "hours_back": 168} for s in ("srvA", "srvB")]
        self.assertCalled("get_server_trend", want)
        self.assertEqual(len(self.args_of("get_server_trend")), 24)

    def test_perfmon_trend(self):
        self.assertCalled("get_perfmon_trend", [{"counter_name": c, "server_name": s, "hours_back": h}
                                                for c in ("Batch Requests/sec", "Page life expectancy")
                                                for s in ("srvA", "srvB") for h in (24, 168)])

    def test_fleet_and_inventory_and_database(self):
        self.assertCalled("get_query_fleet_summary", [{"query_hash": "0xABC", "hours_back": 168}])
        self.assertCalled("get_finops_inventory", [{"view": "server_inventory"}])
        self.assertCalled("find_database", [{"database_name": "DbX"}])
        self.assertCalled("find_tools", [{"query": "blocking"}])

    def test_finops_views(self):
        views = ["utilization", "index_analysis", "high_impact", "database_resources", "application_connections", "optimization",
                 "storage_growth", "database_sizes"]
        self.assertCalled("get_finops", [{"view": v, "server_name": s} for v in views for s in ("srvA", "srvB")])

    def test_object_definition_and_repro(self):
        self.assertCalled("get_object_definition", [{"database_name": "DbX", "object_name": "dbo.Orders", "server_name": s}
                                                    for s in ("srvA", "srvB")])
        self.assertCalled("get_query_repro_script", [
            {"kind": "query_hash", "query_hash": "0xABC", "server_name": s} for s in ("srvA", "srvB")] + [
            {"kind": "query_store", "query_id": 12, "database_name": "DbX", "server_name": s} for s in ("srvA", "srvB")])

    def test_plan_xml_from_get_plan_xml(self):
        self.assertCalled("analyze_plan_xml", [{"plan_xml": PLAN}])
        row = [c for c in self.doc["calls"] if c["tool"] == "analyze_plan_xml"][0]
        self.assertNotIn(PLAN, json.dumps(row["arguments"]))  # the output carries a stand-in, not the XML
        self.assertIn("seed", row)

    def test_custom_views_rules_investigations(self):
        self.assertCalled("validate_custom_view", [{"definition": json.dumps(VIEW_DEF)}])
        self.assertCalled("run_custom_view_panel", [{"spec": json.dumps({"panel": VIEW_DEF["panels"][0], "hours": 24})}])
        self.assertCalled("get_custom_alert_rule", [{"rule_id": 3}])
        # The alert dry runs take the first template for the store's engine (SQL Server here, so not the pg- one).
        self.assertCalled("validate_custom_alert_rule", [{"definition": json.dumps(TEMPLATE_DEF)}])
        self.assertCalled("test_custom_alert_rule", [{"definition": json.dumps(TEMPLATE_DEF)}])
        self.assertCalled("backtest_custom_alert_rule", [{"definition": json.dumps(TEMPLATE_DEF), "hours": 24, "servers": "srvA"},
                                                          {"definition": json.dumps(TEMPLATE_DEF), "hours": 24, "servers": "srvB"}])
        self.assertCalled("get_investigation_evidence", [{"request_id": "11111111-2222-3333-4444-555555555555"}])

    def test_window_and_database_seeds(self):
        self.assertCalled("compare_analysis", [{"server_name": "srvA", "hours_back": 24, "baseline_hours_back": 48},
                                                {"server_name": "srvA", "hours_back": 84, "baseline_hours_back": 168}])
        self.assertCalled("find_schema_objects", [{"server_name": "srvA", "name_contains": "Orders"},
                                                   {"server_name": "srvA", "column_name": "id"}])
        self.assertCalled("get_object_usage", [{"server_name": "srvA", "database_name": "DbX", "days_back": 1},
                                                {"server_name": "srvA", "database_name": "DbX", "days_back": 7},
                                                {"server_name": "srvA", "database_name": "DbX"}])
        self.assertCalled("test_query_tag_rule", [{"field": "database", "pattern": "DbX", "tag_id": 4}])
        self.assertCalled("get_identity_capacity", [{"server_name": "srvA", "hours_back": 24}, {"server_name": "srvA", "hours_back": 168}])

    def test_plan_keys_and_no_row(self):
        self.assertCalled("get_active_query_plan_xml", [{"collection_time": "2026-01-01T00:00:00Z", "session_id": 55, "request_id": 0,
                                                         "server_name": "srvA"}])
        self.assertCalled("get_blocking_plan_xml", [{"event_time": "2026-01-01T00:00:00Z", "blocked_spid": 60, "blocking_spid": 61,
                                                      "blocked_ecid": 0, "blocking_ecid": 0, "database_name": "DbX", "server_name": "srvA"}])
        self.assertCalled("get_deadlock_plan_xml", [{"collection_time": "2026-01-01T00:00:00Z", "deadlock_time": "2026-01-01T00:00:01Z",
                                                      "victim_process_id": "process1", "database_name": "DbX", "server_name": "srvA"}])
        for tool_name in ("get_active_query_plan_xml", "get_blocking_plan_xml", "get_deadlock_plan_xml"):
            self.assertFalse([a for a in self.args_of(tool_name) if a.get("server_name") == "srvB"], tool_name)
            rows = [n for n in self.doc["not_timed"] if n["tool"] == tool_name and n["server"] == "srvB"]
            self.assertEqual([r["reason"] for r in rows], ["no row to key from"], tool_name)
            self.assertFalse([n for n in self.doc["not_timed"] if n["tool"] == tool_name and n["server"] == "srvA"])

    def test_window_tools(self):
        for s in ("srvA", "srvB"):
            self.assertIn({"area": "tempdb", "server_name": s, "hours_back": 24}, self.args_of("find_hotspots"))
        windows = self.args_of("analyze_window")
        self.assertEqual(sorted(a["server_name"] for a in windows), ["srvA", "srvB"])
        for a in windows:
            self.assertEqual(set(a), {"area", "server_name", "start_utc", "end_utc"})  # no hours_back: the schema has none
            self.assertEqual(a["area"], "tempdb")
            self.assertLess(a["start_utc"], a["end_utc"])

    def test_writes_never_called(self):
        called = {n for n, _ in self.calls}
        self.assertFalse(called & WRITE_NAMES_IN_LIST)
        self.assertFalse(called & {"get_command_result", "get_compiles_after_evict"})
        skipped = {s["tool"]: s["reason"] for s in self.doc["skipped"]}
        for name in WRITE_NAMES_IN_LIST:
            self.assertIn(name, skipped)

    def test_action_keyed_reads_are_skipped(self):
        skipped = {s["tool"]: s["reason"] for s in self.doc["skipped"]}
        for name in ("get_command_result", "get_compiles_after_evict"):
            self.assertEqual(skipped.get(name), "keys off a server action or an evict, which a read-only run never makes")
            self.assertFalse([n for n in self.doc["not_timed"] if n["tool"] == name])

    def test_seeded_tools_run_after_their_sources(self):
        seeded = set(tmr.SEEDS)
        order = [n for n, _ in self.calls]
        for name in seeded & set(order):
            first = order.index(name)
            for variant in tmr.SEEDS[name]:
                specs = variant.get("from") or []
                sources = {s["tool"] for s in ([specs] if isinstance(specs, dict) else specs)} | set(variant.get("needs", []))
                for src in sources - seeded:
                    if src in order:
                        last = len(order) - 1 - order[::-1].index(src)
                        self.assertLess(last, first, "%s ran before its source %s finished" % (name, src))
        # and every seeded tool the server serves was called at least once
        self.assertEqual(seeded - set(order) - {"get_command_result", "get_compiles_after_evict"}, set())

    def test_every_seed_call_is_in_the_output_with_a_label(self):
        timed = {c["tool"] for c in self.doc["calls"] if c.get("seed")}
        self.assertEqual(timed, set(tmr.SEEDS))

    def test_get_query_trend_pairs_hash_with_its_database(self):
        self.assertCalled("get_query_trend", [{"query_hash": "0xABC", "database_name": "DbX", "server_name": s, "hours_back": h}
                                              for s in ("srvA", "srvB") for h in (1, 4, 24, 168)])

    def test_query_store_source_with_rows_only_in_the_long_window(self):
        # srvB answers get_query_store_top empty for 1/4/24 h and with rows for 168 h: the tools keyed to it must still be filled.
        self.assertIn({"database_name": "DbX", "query_id": 12, "plan_id": 99, "server_name": "srvB"}, self.args_of("analyze_query_store_plan"))


class PostgresFallbacks(unittest.TestCase):
    """get_table_index_sizes and get_database_sizes answer not_collected on PostgreSQL, so the seeds fall back to the pg_ reads."""

    @classmethod
    def setUpClass(cls):
        global PG_MODE
        PG_MODE = True
        try:
            cls.code, cls.doc, cls.stdout = run_main()
            cls.calls = list(FakeClient.calls)
        finally:
            PG_MODE = False

    def args_of(self, name):
        seen = []
        for n, a in self.calls:
            if n == name and a not in seen:
                seen.append(a)
        return seen

    def test_table_and_database_seeds_from_pg_reads(self):
        self.assertIn({"server_name": "srvA", "name_contains": "cart"}, self.args_of("find_schema_objects"))
        self.assertIn({"server_name": "srvA", "pattern": "cart", "database_name": "pgdb"}, self.args_of("find_queries_by_text"))
        self.assertIn({"pattern": "cart"}, self.args_of("find_queries_by_text"))
        self.assertIn({"server_name": "srvA", "database_name": "pgdb", "days_back": 1}, self.args_of("get_object_usage"))
        self.assertIn({"server_name": "srvA", "database_name": "pgdb"}, self.args_of("get_object_usage"))
        self.assertIn({"field": "database", "pattern": "pgdb", "tag_id": 4}, self.args_of("test_query_tag_rule"))

    def test_text_tag_drafts(self):
        self.assertIn({"field": "text_tag"}, self.args_of("test_query_tag_rule"))
        self.assertIn({"field": "text_tag", "window_hours": 24}, self.args_of("test_query_tag_rule"))


class ListAndGuards(unittest.TestCase):
    def test_list_prints_seeded_variants_and_calls_nothing(self):
        code, doc, out = run_main(["--list"])
        self.assertEqual(code, 0)
        self.assertEqual(FakeClient.calls, [])
        self.assertIn("would call  get_wait_trend [seed: ", out)
        self.assertEqual(out.count("would call  get_finops [seed: "), 8)
        self.assertEqual(out.count("would call  get_server_trend [seed: "), 12)
        self.assertIn("skipped     get_command_result", out)
        self.assertNotIn("would call  kill_session", out)

    def test_original_guards_still_present(self):
        for name in ("kill_session", "purge_now", "create_custom_view"):
            self.assertIn(name, tmr.WRITE_NAMES | set(tmr.NEVER_CALL))
        ok, why = tmr.classify(tool("x", annotations={"readOnlyHint": "true"}))
        self.assertFalse(ok)
        self.assertEqual(tmr.served_writes(TOOLS), sorted(WRITE_NAMES_IN_LIST))

    def test_refuses_to_start_with_served_writes(self):
        FakeClient.calls = []
        tmr.McpClient = FakeClient
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = tmr.main(["--url", "http://localhost:1/", "--out-dir", tempfile.mkdtemp(), "--pause", "0"])
        self.assertEqual(code, 2)
        self.assertEqual(FakeClient.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
