/* #12277: runs the shipped Index candidates helpers (wwwroot/js/pages/pg-index-candidates.js, with util.js) on a small fake DOM and prints what a
   scenario did as one line of JSON. PgIndexCandidatesPageBehaviourTests starts it as
       node web-pg-index-candidates-harness.mjs <path to the js folder> <scenario>
   Only the DOM is a stand-in. The table drawer is a spy, so the test sees what the page adds around it. */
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
globalThis.location = { hash: "#/server" };
globalThis.fetch = async () => { throw new Error("no fetch expected"); };

const root = process.argv[2];
const scenario = process.argv[3];
const page = await import(pathToFileURL(root + "/pages/pg-index-candidates.js").href);

const full = {
  rank: 1, database: "app", schema: "public", table: "orders", columns: ["customer_id", "created_at"],
  create_statement: "CREATE INDEX ON public.orders (customer_id, created_at);",
  sources: ["qualstats", "fk"], is_partitioned: false, queries_served_total: 12,
  queries_served: [{ queryid: "-8126435036642491494", sampled_executions: 1500 }, { queryid: "42", sampled_executions: 7 }],
  evidence: { rows_filtered: 90000, filtered_pct: 99.5, sample_rate: 0.5, table_bytes: 1048576, constraint: "orders_customer_fk" },
  overlap: { kind: "covered_by", index: "orders_cust_idx" },
  write_cost: { ins_upd_del_per_day: 0, hot_update_share: 0.25, span_seconds: 86400 },
  verification: { status: "not_run" },
};
/* A foreign key candidate no predicate named, on a table with no stored index row and no write counters. */
const bare = {
  rank: 2, database: "app", schema: "public", table: "items", columns: ["order_id"],
  create_statement: "CREATE INDEX ON public.items (order_id);", sources: ["fk"], is_partitioned: null,
  queries_served_total: 0, queries_served: [],
  evidence: { rows_filtered: null, filtered_pct: null, sample_rate: null, table_bytes: 2048, constraint: "items_order_fk" },
  overlap: { kind: "unknown", index: null }, write_cost: null, verification: { status: "not_run" },
};

const out = {};
if (scenario === "rows") {
  out.rows = page.candidateRows([full, bare]);
} else if (scenario === "notes") {
  const note = (state, reason) => page.sourceNotesText({ sources: [{ name: "qualstats", state, reason }, { name: "fk", state: "used", reason: null }], warnings: [] });
  out.used = page.sourceNotesText({ sources: [{ name: "qualstats", state: "used" }, { name: "fk", state: "used" }], warnings: [] });
  for (const state of ["empty", "unavailable", "not_collected", "precondition"]) out[state] = note(state, "reason for " + state);
  out.noReason = note("unavailable", null);
  /* #12934: one source's reason is the engine gate's sentence. What the panel shows is plainText of the whole note. */
  const plain = await import(pathToFileURL(root + "/plain-text.js").href);
  out.engine = plain.plainText(note("not_collected", "This server does not collect it, and never will. This is a permanent engine capability gap, not a collection outage."));
  out.warned = page.sourceNotesText({ sources: [{ name: "fk", state: "used" }], warnings: ["The predicate read was cut."] });
  out.none = page.sourceNotesText({});
} else if (scenario === "render") {
  const spy = { calls: 0 };
  const drawTable = () => { spy.calls++; return document.createElement("table"); };
  const node = page.indexCandidatesRender(drawTable)({ candidates: [full] }, {});
  out.tableCalls = spy.calls;
  out.text = node.textContent;
  out.controls = node.all((n) => ["input", "button", "select", "a"].includes(n.tag)).length;
  out.tablesInside = node.all((n) => n.tag === "table").length;
  out.columns = page.PG_INDEX_CANDIDATE_COLUMNS.map((c) => c.key);
} else if (scenario === "answer") {
  /* #12912: the service answers ok with candidates and a top-level message. The shared reader hands the page the candidates. */
  const body = JSON.stringify({ status: "ok", message: "1 candidate.", candidates: [full] });
  globalThis.fetch = async () => new Response(body, { status: 200, headers: { "Content-Type": "application/json" } });
  const util = await import(pathToFileURL(root + "/util.js").href);
  const res = await util.apiGet("/api/read/get_pg_index_candidates");
  out.kind = res.kind;
  out.rows = page.candidateRows(res.data?.candidates || []).length;
} else if (scenario === "panels") {
  /* #12989: the shipped panels of a PostgreSQL server's tabs, each loaded with one stand-in answer, as the text its body drew. */
  document.createElementNS = (_ns, t) => new FakeNode(t);
  FakeNode.prototype.setAttribute = function (k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); };
  let answer = null;
  globalThis.fetch = async () => new Response(JSON.stringify(answer), { status: 200, headers: { "Content-Type": "application/json" } });
  const { POSTGRES_TABS } = await import(pathToFileURL(root + "/pages/server-tabs.js").href);
  const ctx = { hours: 48, label: "last 48 hours", card: {}, databases: [] };
  const load = async (title, body) => {
    answer = body;
    for (const tab of POSTGRES_TABS) {
      let nodes = [];
      try { nodes = tab.build("s", ctx).flat(Infinity).filter(Boolean); } catch { continue; }
      const panel = nodes.flatMap((n) => (n.all ? n.all((x) => x.attrs["data-title"] === title) : []))[0];
      if (!panel) continue;
      const drawn = panel.children[panel.children.length - 1];
      for (let i = 0; i < 200 && /loading/i.test(drawn.className + " " + drawn.textContent); i++) await new Promise((r) => setImmediate(r));
      return drawn.textContent;
    }
    throw new Error("no panel " + title);
  };
  const engine = "This server does not collect it, and never will. This is a permanent engine capability gap, not a collection outage.";
  const sources = (state, reason) => [{ name: "qualstats", state, reason }, { name: "fk", state: "empty", reason: null }];
  const message = "Service message. Not read clean: qualstats (see sources).";
  out.engine = await load("Index Candidates", { status: "empty", message, sources: sources("not_collected", engine), warnings: [], candidates: [] });
  for (const status of ["unavailable", "precondition"])
    out[status] = await load("Index Candidates", { status, message, sources: sources(status, "Reason for " + status + "."), warnings: [], candidates: [] });
  out.notCollected = await load("Index Candidates", { status: "not_collected", message, sources: [{ name: "qualstats", state: "not_collected", reason: "Reason A." }, { name: "fk", state: "not_collected", reason: "Reason B." }], warnings: [], candidates: [] });
  out.noSources = await load("Index Candidates", { status: "unavailable", message: "The server is offline." });
  out.withCandidates = await load("Index Candidates", { status: "ok", message, sources: [{ name: "qualstats", state: "not_collected", reason: engine }, { name: "fk", state: "used", reason: null }], warnings: [], candidates: [bare] });
  out.other = await load("Checkpoints and WAL", { status: "empty", message: "Nothing was written.", sources: sources("unavailable", "Not for this panel.") });
} else {
  throw new Error("unknown scenario " + scenario);
}
console.log(JSON.stringify(out));
