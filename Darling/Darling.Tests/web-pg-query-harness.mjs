/* #12273: runs the shipped per-query page pieces (wwwroot/js/pages/pg-query-link.js and pg-query-parts.js, with util.js) on a small fake DOM and
   prints what a scenario did as one line of JSON. PgQueryPageBehaviourTests starts it as
       node web-pg-query-harness.mjs <path to the js folder> <scenario>
   Only the DOM is a stand-in, and in `noStatistics`, which runs the whole page (pages/pg-query.js), the service's answers. The chart and the plan cell are spies, so a part that must draw nothing is shown to call neither. */
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.parent = null; this._text = ""; this.className = ""; this.style = {}; this.dataset = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { c.parent = this; this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener() {}
  all(pred, acc = []) { if (pred(this)) acc.push(this); for (const c of this.children) c.all && c.all(pred, acc); return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/fleet" };
globalThis.fetch = async () => { throw new Error("no fetch expected"); };

const root = process.argv[2];
const link = await import(pathToFileURL(root + "/pages/pg-query-link.js").href);
const parts = await import(pathToFileURL(root + "/pages/pg-query-parts.js").href);
const util = await import(pathToFileURL(root + "/util.js").href);

const BIG_ID = "-8126435036642491494";
const out = {};

const ok = {
  status: "ok", message: null, server: "pg one", queryid: BIG_ID, database: null,
  window: { start: "2026-12-19T00:00:00Z", end: "2026-12-20T00:00:00Z", hours_back: 24, bucket_minutes: 30 },
  query_text: "select 1", statement_fingerprint: "abc", service_statement: false,
  databases: [{ database: "app", calls: 10, total_exec_time_ms: 500, mean_exec_time_ms: 50, max_exec_time_ms: 90, rows_returned: 10 }],
  totals: { calls: 10, total_exec_time_ms: 500, mean_exec_time_ms: 50, pct_of_window_time: 12.5 },
  series_status: "ok", series_message: null,
  series: [
    { collection_time: "2026-12-19T01:00:00Z", calls: 5, total_exec_ms: 250, mean_exec_ms: 50, rows: 5, temp_blks_read: 1, temp_blks_written: 2, wal_bytes: 100 },
    { collection_time: "2026-12-19T01:30:00Z", calls: 5, total_exec_ms: 250, mean_exec_ms: 50, rows: 5, temp_blks_read: 0, temp_blks_written: 0, wal_bytes: 200 },
  ],
  waits: { status: "ok", message: null, samples: 4, events: [{ event_type: "IO", event: "DataFileRead", samples: 4, pct_of_statement_samples: 100 }] },
  insights_waits: { status: "ok", message: null, session_seconds: 300, events: [{ event_type: "CPU", event: "CPU", session_seconds: 300, pct_of_statement_session_seconds: 100 }] },
  kcache: { status: "ok", message: null, user_ms: 1, system_ms: 2, read_bytes: 3, write_bytes: 4 },
  plans: { status: "ok", message: null, shapes: [{ plan_hash: "H1", top_node_type: "Seq Scan", node_count: 1, captures: 2, total_duration_ms: 4, max_duration_ms: 3, avg_duration_ms: 2, first_seen: "2026-12-19T01:00:00Z", last_seen: "2026-12-19T02:00:00Z" }] },
  plan_changes: [],
  regression: { status: "ok", message: null, mean_before_ms: 1, mean_after_ms: 3, ratio: 3, calls_before: 5, calls_after: 5, flip_time: "2026-12-19T01:30:00Z" },
  predicates: { status: "ok", message: null, rows: [{ database: "app", schema: "public", table: "t", column: "c", operator: "=", sample_count: 1, rows_evaluated: 10, rows_filtered: 9, filtered_pct: 90, worst_estimate_error_ratio: 2 }] },
  findings: { status: "ok", message: null, rows: [{ analysis_time: "2026-12-19T03:00:00Z", severity: 50, confidence: 0.5, category: "pg_queries", story_path: "PG_BAD_ACTOR_" + BIG_ID, story_text: "A bad actor", root_fact_key: "PG_BAD_ACTOR_" + BIG_ID, leaf_fact_key: null }] },
};

/* Every part but the header is set to one non-ok status, each with its own message. */
function notOk(status) {
  const say = (part) => "message for " + part + " (" + status + ")";
  return {
    ...ok,
    series_status: status, series_message: say("series"), series: [],
    waits: { status, message: say("waits"), samples: null, events: [] },
    insights_waits: { status, message: say("insights waits"), session_seconds: null, events: [] },
    kcache: { status, message: say("kcache"), user_ms: null, system_ms: null, read_bytes: null, write_bytes: null },
    plans: { status, message: say("plans"), shapes: [] },
    regression: { status, message: say("regression"), mean_before_ms: null },
    predicates: { status, message: say("predicates"), rows: [] },
    findings: { status, message: say("findings"), rows: [] },
  };
}

const spies = () => {
  const calls = { charts: 0, plans: 0 };
  return { calls, deps: { lineChart: () => { calls.charts++; return document.createElement("svg"); }, planCell: () => { calls.plans++; return document.createElement("button"); } } };
};

const sectionsOf = (body) => body.all((n) => n.tag === "section");

const scenarios = {
  /* The id in the address reaches the read as the same text, and the query string the read sends carries it digit for digit. */
  route() {
    const href = link.pgQueryHref("pg one", BIG_ID, "app db");
    const r = link.pgQueryRoute(href);
    out.href = href;
    out.name = r.name;
    out.queryid = r.queryid;
    out.queryidType = typeof r.queryid;
    out.server = r.server;
    out.database = r.database;
    const params = link.pgQueryReadParams(r, { hours: 24, asOf: null });
    out.paramQueryidType = typeof params.queryid;
    out.paramQueryid = params.queryid;
    out.query = util.buildQuery(params);
    out.otherHash = link.pgQueryRoute("#/server/x") === null;
  },
  /* A name with a space and an ampersand cannot end its value early. */
  link() {
    const a = link.pgQueryIdLink("prod & co", BIG_ID, "my db");
    out.tag = a.tag;
    out.href = a.attrs.href;
    out.text = a.textContent;
    const back = link.pgQueryRoute(a.attrs.href);
    out.serverBack = back.server;
    out.databaseBack = back.database;
    out.queryidBack = back.queryid;
    const none = link.pgQueryIdLink("prod", "0", null);
    out.zeroTag = none.tag;
    out.zeroText = none.textContent;
    out.nullTag = link.pgQueryIdLink("prod", null, null).tag;
    const cols = link.withPgQueryLinks([{ key: "queryid", label: "Query ID" }, { key: "calls", label: "Calls" }], "prod & co");
    out.linkedColumn = typeof cols[0].render === "function";
    out.otherColumn = cols[1].render === undefined;
    out.rowHref = cols[0].render({ queryid: BIG_ID, database_name: "d 1" }).attrs.href;
    /* #12273: a row whose database_name is the "database <id>" label (database_name_known false) links without a database filter, and
       a stored name keeps it, even one that reads like the label. */
    out.labelHref = cols[0].render({ queryid: BIG_ID, database_name: "database 16384", database_name_known: false }).attrs.href;
    out.lookalikeHref = cols[0].render({ queryid: BIG_ID, database_name: "database 5", database_name_known: true }).attrs.href;
    out.badActor = link.badActorQueryId("PG_BAD_ACTOR_" + BIG_ID);
    out.badActorOther = link.badActorQueryId("PG_WAIT_PROFILE");
  },
  /* One non-ok status at a time: each part shows its message, and no table, chart or plan cell is drawn for it. */
  parts() {
    out.byStatus = {};
    for (const status of ["empty", "not_collected", "precondition", "unavailable", "unreadable"]) {
      const { calls, deps } = spies();
      const body = parts.buildPgQueryBody(notOk(status), deps);
      const rows = sectionsOf(body).map((s) => ({
        part: s.attrs["data-part"],
        text: s.textContent,
        tables: s.all((n) => n.tag === "table").length,
        strips: s.all((n) => n.attrs && n.attrs["data-part-status"] === status).length,
      }));
      out.byStatus[status] = { rows, charts: calls.charts, plans: calls.plans };
    }
  },
  /* #12364: a shape no execution measured (an estimated plan) has null durations, and its Avg and Max cells read as no value, never 0 ms. */
  estimatedShape() {
    const { deps } = spies();
    const generic = { plan_hash: "G1", plan_source: "generic", top_node_type: "Seq Scan", node_count: 1, captures: 1, total_duration_ms: null, max_duration_ms: null, avg_duration_ms: null, first_seen: "2026-12-19T01:00:00Z", last_seen: "2026-12-19T02:00:00Z" };
    const body = parts.buildPgQueryBody({ ...ok, plans: { status: "ok", message: null, shapes: [generic] } }, deps);
    const plans = sectionsOf(body).find((s) => s.attrs["data-part"] === "Plans");
    out.rows = plans.all((n) => n.tag === "tr").map((r) => r.all((c) => c.tag === "td").map((c) => c.textContent));
  },
  /* #12494: the page is fed the service's own get_pg_query_detail reply (argv[4]), so the waits table shows the scale the service writes. */
  waitsShare() {
    const { deps } = spies();
    const body = parts.buildPgQueryBody(JSON.parse(process.argv[4]), deps);
    const waits = sectionsOf(body).find((s) => s.attrs["data-part"] === "Waits");
    out.rows = waits.all((n) => n.tag === "tr").map((r) => r.all((c) => c.tag === "td").map((c) => c.textContent)).filter((cells) => cells.length > 0);
  },
  /* #12903: the whole page on an answer with no statement statistics. What the parts hold is shown, and `not_collected` shows its one message. */
  async noStatistics() {
    globalThis.window = globalThis;
    globalThis.addEventListener = () => {};
    Object.assign(globalThis.document, { addEventListener() {}, documentElement: new FakeNode("html"), getElementById: () => null, querySelector: () => null, createElementNS: (_, t) => new FakeNode(t) });
    globalThis.location = { hash: "#/pg-query", search: "", pathname: "/" };
    const page = await import(pathToFileURL(root + "/pages/pg-query.js").href);
    const note = { window_truncated: true, truncation_note: "Statistics start late." };
    const answer = (status, more) => ({ ...ok, status, message: "No statistics.", databases: [], totals: null, series_status: status, series_message: "No samples.", series: [], ...more });
    const draw = async (reply) => {
      const asked = [];
      globalThis.fetch = async (url) => {
        const read = String(url).split("?")[0].split("/").pop();
        asked.push(read);
        const body = read === "get_pg_query_detail" ? reply : read === "get_pg_plans" ? { status: "ok", plans: [] } : { tools: [] };
        return { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body) };
      };
      const main = new FakeNode("main");
      page.renderPgQuery(main, { server: "pg one", queryid: BIG_ID, database: null });
      for (let i = 0; i < 500 && main.textContent.includes("Reading this statement"); i++) await new Promise((done) => setTimeout(done, 10));
      const body = main.children[0].children[1];
      const head = body.all((n) => String(n.className).includes("pg-query-head"))[0];
      return {
        head: head ? head.textContent : null,
        parts: Object.fromEntries(sectionsOf(body).map((s) => [s.attrs["data-part"], s.all((n) => n.tag === "table").length])),
        text: body.textContent,
        readPlans: asked.includes("get_pg_plans"),
      };
    };
    out.empty = await draw(answer("empty", note));
    out.unreadable = await draw(answer("unreadable"));
    out.neverCollected = await draw(answer("empty", { ...note, series_status: "unavailable" }));
    out.notCollected = await draw({ ...notOk("not_collected"), status: "not_collected", message: "This engine has no such statistics." });
  },
  /* #12897: an answer whose statement statistics start inside the window says so in the header card only. */
  lateStart() {
    const note = { window_truncated: true, truncation_note: "Statistics start late.", data_start_utc: "2026-12-19T12:00:00Z" };
    const has = (n) => n.textContent.includes("Statistics start late.");
    const page = (d) => parts.buildPgQueryBody(d, spies().deps).children;
    const late = page({ ...ok, ...note });
    out.withNote = late.filter(has).map((n) => n.className);
    out.children = late.length;
    out.coveredWithNote = page(ok).filter(has).length;
  },
  /* The same page with every part ok draws them, so the check above is not vacuous. */
  allOk() {
    const { calls, deps } = spies();
    const body = parts.buildPgQueryBody(ok, deps);
    out.sections = sectionsOf(body).length;
    out.tables = sectionsOf(body).map((s) => s.all((n) => n.tag === "table").length);
    out.charts = calls.charts;
    out.plans = calls.plans;
    out.strips = body.all((n) => n.attrs && n.attrs["data-part-status"] !== undefined).length;
  },
};

await scenarios[process.argv[3]]();
process.stdout.write(JSON.stringify(out) + "\n", () => process.exit(0));
