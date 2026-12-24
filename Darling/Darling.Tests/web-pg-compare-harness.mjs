/* #12810: runs the shipped wwwroot/js/pages/pg-compare-model.js, and pg-compare.js on a stand-in DOM with a stand-in fetch, and prints the
   result of one scenario as one line of JSON. PgCompareWebBehaviourTests starts it as
       node web-pg-compare-harness.mjs <path to the js folder> <scenario> */
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this._text = ""; this.className = ""; this.style = {}; this.dataset = {}; this.value = ""; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); return c; }
  addEventListener() {}
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/pg-compare?server=pg" };
globalThis.history = { replaceState() {} };

const root = process.argv[2];
const scenario = process.argv[3];
const model = await import(pathToFileURL(root + "/pages/pg-compare-model.js").href);
const def = (id) => model.SECTIONS.find((s) => s.id === id);
const good = (data) => model.sideOf({ kind: "data", data });
const query = (queryid, calls, ms, text = "select " + queryid) => ({ database_name: "app", queryid, query_text: text, calls, total_exec_time_ms: ms });
const queries = (before, after) => model.buildSection(def("queries"), good({ queries: before }), good({ queries: after }));
const out = {};

if (scenario === "periods") {
  const end = Date.parse("2026-03-10T12:00:00Z");
  for (const pick of ["previous", "yesterday", "lastweek"]) {
    const p = model.periods(end, 6, pick);
    out[pick] = [p.earlier.startMs, p.earlier.endMs, p.later.startMs, p.later.endMs].map((ms) => new Date(ms).toISOString().slice(0, 16));
  }
} else if (scenario === "matching") {
  out.rows = queries([query("1", 10, 100), query("2", 1, 5), query("4", 0, 0)], [query("1", 20, 400), query("3", 2, 8), query("4", 0, 0)]).rows;
  out.zeroThenSome = model.changeWord(0, 5);
  out.words = [model.changeWord(7, 7), model.changeWord(100000, 100001), model.changeWord(60000, 64800)];
} else if (scenario === "sides") {
  const failed = model.buildSection(def("queries"), model.sideOf({ kind: "error", message: "boom" }), good({ queries: [query("1", 1, 1)] }));
  const none = model.buildSection(def("waits"), good({ waits: [] }), model.sideOf({ kind: "empty", status: "unavailable", message: "not collected then" }));
  const partly = model.buildSection(def("queries"), good({ window_truncated: true, queries: [query("1", 1, 1)] }), good({ queries: [query("1", 1, 2)] }));
  out.failed = { notes: failed.notes, rows: failed.rows.length };
  out.none = { notes: none.notes, rows: none.rows.length };
  out.partly = { notes: partly.notes, rows: partly.rows.length };
} else if (scenario === "cut") {
  const lists = (truncated) => model.buildSection(def("queries"), good({ truncated, queries: [] }), good({ queries: [query("1", 2, 8)] })).rows;
  out.whole = lists(false);
  out.cut = lists(true);
} else if (scenario === "databases") {
  const inDb = (database_name, plan_hash) => ({ database_name, queryid: "7", plan_hash, query_text: "q" });
  const mixed = model.sharedQueryIds([{ database_name: "a", queryid: "7" }], [{ database_name: "b", queryid: "7" }]);
  const s = model.buildSection(def("plans"), good({ plans: [inDb("a", "h1")] }), good({ plans: [inDb("a", "h1"), inDb("b", "h2")] }), mixed);
  out.plans = { rows: s.rows.length, notes: s.notes };
} else if (scenario === "plans") {
  const plan = (queryid, plan_hash, plan_source = "auto_explain") => ({ database_name: "a", queryid, plan_hash, plan_source, query_text: "q" + queryid });
  const build = (before, after, more = {}) => model.buildSection(def("plans"), good({ plans: before, ...more }), good({ plans: after }));
  out.rows = build([plan("1", "h1"), plan("2", "h1", "generic")], [plan("1", "h2"), plan("2", "h2")]).rows;
  out.notes = build([plan("1", "h1")], [plan("1", "h2")]).notes.length;
  out.cutNotes = build([plan("1", "h1")], [plan("1", "h2")], { truncated: true }).notes.length;
} else if (scenario === "cap") {
  const before = [], after = [];
  for (let i = 1; i <= 25; i++) { before.push(query(String(i), 1, 1000)); after.push(query(String(i), 1, 1000 + i * (i % 2 ? 1 : -1))); }
  const s = queries(before, after);
  out.labels = s.rows.map((r) => r[0]);
  out.notes = s.notes;
} else if (scenario === "markdown") {
  const section = queries([], [query("1", 1, 1, "select a | b\nfrom t\\ " + "x".repeat(300))]);
  out.md = model.reportMarkdown({ server: "pg|one", earlier: "e1 to e2 (Zone)", later: "l1 to l2 (Zone)", sections: [section] });
} else if (scenario === "readable") {
  const long = "select " + "y".repeat(300);
  const same = (at) => model.sideOf({ kind: "empty", status: "empty", message: "Nothing was captured in the hour ending " + at + ". " + "z".repeat(200) });
  const plans = model.buildSection(def("plans"), same("2026-03-10 03:00"), same("2026-03-10 04:00"));
  const activity = model.buildSection(def("activity"), good({ databases: [{ xact_commit: 62000, temp_bytes: 1048576 }] }), good({ databases: [{ xact_commit: 59000, temp_bytes: 1048576 }] }));
  const top = queries([query("1", 1000, 60000, long)], [query("1", 1000, 64800, long)]);
  out.plans = plans.notes;
  out.activity = { headers: activity.headers, rows: activity.rows };
  out.top = { headers: top.headers, more: top.rows[0][0].more, md: model.reportMarkdown({ server: "s", earlier: "e", later: "l", sections: [activity, top] }) };
} else if (scenario === "address") {
  const state = { server: "a b&c", end: "2026-03-10T12:00:00.000Z", hours: 6, with: "lastweek" };
  out.back = model.compareQueryRoute(model.compareHref(state));
  out.odd = model.compareQueryRoute("#/pg-compare?server=s&hours=99&with=never&end=nonsense");
  out.other = model.compareQueryRoute("#/pg-query?server=s");
} else if (["page", "sampled", "lastweek", "lastweekFailed"].includes(scenario)) {
  const lastWeek = scenario.startsWith("lastweek");
  const asked = [];
  globalThis.fetch = async (path, init) => {
    const u = new URL(path, "http://x");
    const tool = u.pathname.split("/").pop();
    const p = u.searchParams;
    asked.push({ tool, asOf: p.get("as_of"), hours: p.get("hours"), signal: !!(init && init.signal) });
    const later = p.get("as_of") === "2026-03-10T12:00:00.000Z";
    let body = {};
    if (tool === "get_pg_top_queries") body = { queries: [query("1", later ? 4 : 2, later ? 40 : 10, "<b>bold</b>")] };
    if (tool === "get_pg_wait_stats" && scenario === "page" && later) body = { status: "error", message: "wait read broke" };
    if (tool === "get_pg_wait_stats" && scenario === "sampled") body = { status: "not_collected", message: "not this engine" };
    if (tool === "get_pg_wait_sampling") {
      const row = (queryid, ms) => ({ event_type: "IO", wait_event: "DataFileRead", queryid, estimated_wait_ms: ms });
      body = { waits: later ? [row("1", 30), row("2", 20)] : [row("1", 10)] };
    }
    if (tool === "get_pg_server_config_changes" && lastWeek) {
      /* Answers as the server does: at most 168 hours, and the planted changes inside the window. */
      const end = Date.parse(p.get("as_of")), start = end - Number(p.get("hours")) * 3600000;
      const change = (changed_at, name) => ({ changed_at, name, old_value: "1", new_value: "2" });
      const changes = [change("2026-03-10T11:30:00Z", "work_mem"), change("2026-03-03T12:00:00Z", "at_the_seam"), change("2026-03-03T11:30:00Z", "jit")]
        .filter((c) => Date.parse(c.changed_at) >= start && Date.parse(c.changed_at) <= end);
      if (Number(p.get("hours")) > 168) body = { status: "invalid", message: "hours_back value of " + p.get("hours") + " exceeds maximum of 168 hours." };
      else if (scenario === "lastweekFailed" && !later) body = { status: "error", message: "config read broke" };
      else body = { truncated: later, changes };
    } else if (tool === "get_pg_server_config_changes") body = { changes: [{ changed_at: "2026-03-10T10:00:00Z", name: "work_mem", old_value: "4MB", new_value: "8MB" }] };
    return { ok: true, status: 200, url: path, headers: { get: () => null }, text: async () => JSON.stringify(body) };
  };
  const page = await import(pathToFileURL(root + "/pages/pg-compare.js").href);
  const main = new FakeNode("main");
  await page.renderPgCompare(main, { server: "pg", end: "2026-03-10T12:00:00.000Z", hours: 1, with: lastWeek ? "lastweek" : "previous" });
  const all = (n, tag, found = []) => { if (n.tag === tag) found.push(n); n.children.forEach((c) => all(c, tag, found)); return found; };
  out.sections = all(main, "section").map((s) => ({ id: s.attrs["data-section"], text: s.textContent, cells: all(s, "td").map((c) => c.textContent) }));
  out.asked = asked;
}

console.log(JSON.stringify(out));
