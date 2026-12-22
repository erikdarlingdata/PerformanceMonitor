/* #12275 part 3: runs the shipped pure functions of wwwroot/js/pages/pg-plan-compare.js (and the address helpers of pg-query-link.js, with util.js on a
   stand-in DOM) over a compare_pg_plans answer and prints the result of one scenario as one line of JSON. PgPlanCompareWebBehaviourTests starts it as
       node web-pg-plan-compare-harness.mjs <path to the js folder> <scenario>
   Only the DOM is a stand-in; nothing here fetches. */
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
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/fleet" };
globalThis.fetch = async () => { throw new Error("no fetch expected"); };

const root = process.argv[2];
const scenario = process.argv[3];
const compare = await import(pathToFileURL(root + "/pages/pg-plan-compare.js").href);
const link = await import(pathToFileURL(root + "/pages/pg-query-link.js").href);

const fig = (a, b) => ({ a, b, difference: typeof a === "number" && typeof b === "number" ? b - a : null });
const node = (status, depth, label, extra = {}) => ({
  status, depth, node_type: label.split(" ")[0], label,
  estimated_rows: fig(null, null), actual_rows: fig(null, null), exclusive_ms: fig(null, null),
  shared_hit_blocks: fig(null, null), shared_read_blocks: fig(null, null), temp_blocks: fig(null, null),
  ...extra,
});

/* A hash join over a seq scan that became an index scan: the join pairs and changed, the scan is removed in A and added in B (one row each), a sort is only in B. */
const answer = {
  status: "ok", plan_hash_a: "a1b2c3d4e5f6", plan_hash_b: "0f9e8d7c6b5a",
  counts: { same: 1, changed: 1, added: 2, removed: 1 },
  nodes: [
    node("changed", 0, "Hash Join (Inner)", { estimated_rows: fig(100, 100), actual_rows: fig(100, 5000), exclusive_ms: fig(1.5, 40) }),
    node("removed", 1, "Seq Scan on orders", { estimated_rows: fig(5000, null), actual_rows: fig(5000, null), exclusive_ms: fig(20, null) }),
    node("added", 1, "Index Scan using ix on orders", { estimated_rows: fig(null, 10), actual_rows: fig(null, 10), exclusive_ms: fig(null, 0.2) }),
    node("same", 1, "Seq Scan on customers", { estimated_rows: fig(50, 50), actual_rows: fig(50, 50), exclusive_ms: fig(2, 2) }),
    node("added", 1, "Sort", { estimated_rows: fig(null, 7) }),
  ],
};

const rowsOf = (t) => t.rows.map((r) => ({ label: r.label, mark: r.mark, note: r.note, planRows: r.planRows, actualRows: r.actualRows, exclusiveMs: r.exclusiveMs, share: r.share, hottest: r.isHottest, depth: r.depth }));
const out = {};

if (scenario === "marks") {
  const a = compare.compareSideTree(answer, "a");
  const b = compare.compareSideTree(answer, "b");
  out.a = rowsOf(a);
  out.b = rowsOf(b);
  out.flags = { aTiming: a.hasTiming, bTiming: b.hasTiming, aActuals: a.hasActuals, bActuals: b.hasActuals, bBuffers: b.hasBuffers, aHot: a.hottestId, bHot: b.hottestId, noLoops: a.noLoops };
  out.counts = compare.compareCountsLine(answer);
  out.empty = compare.compareSideTree({ status: "ok" }, "a").rows.length;
  const f = (n) => n.toLocaleString(undefined, { maximumFractionDigits: 2 });
  out.expectedNote = "actual rows " + f(100) + " to " + f(5000) + " (+" + f(4900) + "), own ms " + f(1.5) + " to " + f(40) + " (+" + f(38.5) + ")";
} else if (scenario === "sentences") {
  out.same = compare.compareStatusSentence({ status: "same_shape" });
  out.expired = compare.compareStatusSentence({ status: "plan_expired", message: "gone", hints: { sides: [{ side: "b", prefix: "abc" }] } });
  out.ambiguous = compare.compareStatusSentence({
    status: "ambiguous_prefix", message: "many",
    hints: { sides: [{ side: "a", prefix: "a1", truncated: false, candidates: [{ plan_hash: "a1aa", last_captured_at: "2026-12-19T10:00:00Z" }, { plan_hash: "a1bb", last_captured_at: "2026-12-19T11:00:00Z" }] }] },
  });
  out.precondition = compare.compareStatusSentence({ status: "precondition", message: "auto_explain.log_format must be json." });
  out.ok = compare.compareStatusSentence({ status: "ok" });
} else if (scenario === "url") {
  const big = "-8126435036642491494";
  const href = link.pgQueryHref("pg one", big, "app db", "a1b2c3d4e5f6", "0f9e8d7c6b5a");
  out.href = href;
  out.hrefNoPair = link.pgQueryHref("pg one", big, null, "a1b2c3d4e5f6", null);
  const q = href.slice(href.indexOf("?") + 1);
  const route = link.pgQueryRoute("#/pg-query?" + q);
  out.route = route;
  out.params = compare.compareReadParams(route);
  out.paramsOneSide = compare.compareReadParams({ ...route, vs: null });
  out.call = link.planCompareCall("The step is 4 ms. compare_pg_plans(query_id: " + big + ", plan_hash_a: 0a1b2c3d4e5f, plan_hash_b: fedcba987654) lines the two plans up. Next.");
  out.noCall = link.planCompareCall("get_pg_plans for queryid 5 shows both plans.");
}

console.log(JSON.stringify(out));
