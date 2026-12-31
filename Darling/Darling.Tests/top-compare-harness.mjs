/* Runs the pure parts of the Compare picker on the Top Queries, Top Procedures and Query Store grids (#6300) under Node and prints one
   line of JSON: how each choice shifts the window, how rows match, the deltas, NEW and GONE, the sort, and what is drawn when the
   earlier window has no data or a read fails. Then it draws three grids on a stand-in page, refreshes them the way a poll does, forces garbage
   collections, and reports which grids are still in memory and which ones a Compare pick or a drag on the time slicer draws again (#13107).
   It also drags the slicer while a refresh's reads are out and after a failed refresh (#13124).
   It runs a live read on Active Queries after a failed refresh and while a refresh waits (#13128).
   Last, it refreshes the panels that draw themselves again from a picker of their own, and reports whether a pick reaches the page.
       node top-compare-harness.mjs <path to wwwroot/js>
   With a second argument, a JSON file of `{ name, kind, reply }`, it only draws the page for each as the earlier window's reply (#13305), see reasons().
   The whole js tree is copied into a scratch folder beside a package.json that marks it as an ES module (#5279). */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import v8 from "node:v8";
import vm from "node:vm";
import { turns } from "./harness-wait.mjs";

const jsDir = process.argv[2];

const observers = new Set();
const changed = () => queueMicrotask(() => [...observers].forEach((o) => o.cb()));
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; }
  observe() { observers.add(this); }
  disconnect() { observers.delete(this); }
};
class FakeNode {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.dataset = {}; this.style = {}; this.parent = null;
    this._text = ""; this.className = ""; this.hidden = false; this.isRoot = false;
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get parentNode() { return this.parent; }
  get firstChild() { return this.children[0] || null; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.children.forEach((c) => (c.parent = null)); this.children = []; this._text = String(v); changed(); }
  closest(tag) { for (let n = this; n; n = n.parent) if (n.tag === tag) return n; return null; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
  getBoundingClientRect() { return { left: 0, top: 0, width: 1000, height: 100 }; }
  appendChild(c) { return this.insertBefore(c, null); }
  insertBefore(c, ref) {
    if (c.parent) c.parent.removeChild(c);
    const i = ref ? this.children.indexOf(ref) : -1;
    this.children.splice(i < 0 ? this.children.length : i, 0, c);
    c.parent = this;
    changed();
    return c;
  }
  replaceWith(n) { if (this.parent) { this.parent.insertBefore(n, this); this.parent.removeChild(this); } }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; changed(); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t) { for (const fn of this.listeners[t] || []) fn({ target: this }); }
  click() {}
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = {
  body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeText(t), querySelectorAll: () => [],
};
globalThis.location = { hash: "#/server/a/queries" };
globalThis.fetch = async () => ({ status: 200, ok: true, text: async () => JSON.stringify({ status: "empty", message: "none" }) });

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "top-compare-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const tc = await import(pathToFileURL(path.join(scratch, "pages", "top-compare.js")).href);
  console.log(JSON.stringify(process.argv[3] ? await reasons(tc, JSON.parse(fs.readFileSync(process.argv[3], "utf8"))) : await whole(tc)));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

async function whole(tc) {
  const DAY = 86400000;
  const end = Date.parse("2026-10-21T12:00:00Z");
  const out = {};

  out.shifts = {
    off: tc.compareShiftMs("off") / DAY,
    yesterday: tc.compareShiftMs("yesterday") / DAY,
    lastweek: tc.compareShiftMs("lastweek") / DAY,
    sameday: tc.compareShiftMs("sameday") / DAY,
    yesterdayAsOf: tc.comparisonAsOf("yesterday", end),
    lastweekAsOf: tc.comparisonAsOf("lastweek", end),
  };

  const q = (hash, db, execs, dur, cpu, extra) => ({ database_name: db, query_hash: hash, execution_count: execs, avg_elapsed_ms: dur, avg_cpu_ms: cpu, query_text: "select " + hash, ...extra });
  const current = [q("0xA", "d", 10, 120, 50), q("0xB", "d", 100, 10, 5), q("0xN", "d", 5, 40, 20), q("0xS", "d", 20, 100, 10)];
  const baseline = [q("0xA", "d", 10, 100, 100), q("0xB", "d", 100, 20, 5), q("0xG", "d", 7, 30, 10), q("0xS", "other", 20, 100, 10)];
  const rows = tc.compareRows("queries", current, baseline);
  out.queries = rows.map((r) => ({ name: r.name, db: r.database_name, status: r.status, execs: r.execution_count, base: r.baseline_execution_count, dur: r.duration_delta_pct, cpu: r.cpu_delta_pct, exec: r.execution_delta_pct, durSev: r.duration_delta_sev, cpuSev: r.cpu_delta_sev }));
  out.noReads = rows.every((r) => !Object.keys(r).some((k) => /read/i.test(k)));

  /* Two rows of one key in a window are one row: executions summed, averages weighted by executions. */
  const dup = tc.compareRows("queries", [q("0xA", "d", 10, 100, 10, { host_object: "p1" }), q("0xA", "d", 30, 200, 30, { host_object: "p2" })], [q("0xA", "d", 40, 100, 10)]);
  out.merged = { count: dup.length, execs: dup[0].execution_count, avg: dup[0].avg_duration_ms, status: dup[0].status };

  const procs = tc.compareRows("procedures",
    [{ database_name: "d", full_name: "dbo.p", execution_count: 4, avg_elapsed_ms: 8, avg_cpu_ms: 2 }],
    [{ database_name: "d", full_name: "dbo.p", execution_count: 2, avg_elapsed_ms: 4, avg_cpu_ms: 4 }, { database_name: "d", full_name: "dbo.gone", execution_count: 1, avg_elapsed_ms: 1, avg_cpu_ms: 1 }]);
  out.procedures = procs.map((r) => ({ name: r.name, status: r.status, dur: r.duration_delta_pct, execSev: r.execution_delta_sev }));

  const qs = tc.compareRows("querystore", [{ database_name: "d", query_hash: "0xQ", execution_count: 3, avg_duration_ms: 30, avg_cpu_ms: 3, query_id: 9, plan_id: 2 }], [{ database_name: "d", query_hash: "0xQ", execution_count: 3, avg_duration_ms: 20, avg_cpu_ms: 3, query_id: 9, plan_id: 1 }]);
  out.querystore = qs.map((r) => ({ status: r.status, dur: r.duration_delta_pct, cpu: r.cpu_delta_pct }));

  /* The earlier window empty, errored or holding no executions is never drawn as every row NEW. */
  const data = (r) => ({ kind: "data", data: { queries: r } });
  const plan = (c, b) => { const p = tc.planComparison("queries", c, b); return { mode: p.mode, notice: p.notice || null, rows: p.rows ? p.rows.length : null }; };
  out.plans = {
    ok: plan(data(current), data(baseline)),
    baselineEmpty: plan(data(current), { kind: "empty", message: "none" }),
    baselineError: plan(data(current), { kind: "error", message: "boom" }),
    baselineNoReason: plan(data(current), { kind: "empty", message: "" }),
    baselineNoExecutions: plan(data(current), data([q("0xA", "d", 0, 0, 0)])),
    baselineNoRows: plan(data(current), data([])),
    currentError: plan({ kind: "error", message: "x" }, data(baseline)),
    currentEmpty: plan({ kind: "empty", message: "x" }, data(baseline)),
    bothEmpty: plan({ kind: "empty", message: "x" }, { kind: "empty", message: "y" }),
  };
  /* #13305: the text behind "More detail" for a reply that says "in the last 24 hours" of the earlier window. */
  out.pinnedDetail = tc.planComparison("queries", data(current), { kind: "empty", status: "empty", message: "No delta was measured in the last 24 hours.", hints: { snapshots_in_window: 3, snapshots_with_measured_delta: 0 } },
    {}, { hours: 24, beforeEnd: "2026-10-20T12:00:00Z" }).detail;
  out.formats = { up: tc.formatDelta(12.34), down: tc.formatDelta(-4), none: tc.formatDelta(null), zeroBase: tc.deltaPct(5, 0) };
  out.lists = await lists(tc, q);
  out.page = await page(tc);
  out.slices = await slices();
  out.live = await liveBars();
  out.pickers = await pickers();
  out.finished = await finished(tc);
  out.watched = await watched(tc, q);
  return out;
}

/* #13633: the plan for two windows of 24 hours that say how much of them was watched. `rows`: name, status and the three changes. The earlier window ran
   0xBoth and 0xBefore, this window 0xBoth and 0xNow. */
async function watched(tc, q) {
  const { localTime } = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const watch = (executions, more = {}) => ({ compare_watch: { whole: executions === "whole", sentence: executions === "whole" ? null : "Only a part was watched.", executions, hours: null, stopped_databases: [], ...more } });
  const plan = (kind, now, before, rowsNow = [q("0xBoth", "d", 120, 10, 5), q("0xNow", "d", 5, 10, 5)], rowsBefore = [q("0xBoth", "d", 240, 10, 5), q("0xBefore", "d", 7, 10, 5)]) => {
    const reply = (rows, more) => ({ kind: "data", data: { queries: rows.map((r) => ({ ...r, avg_duration_ms: r.avg_elapsed_ms })), truncated: false, window_truncated: false, ...more } });
    const p = tc.planComparison(kind, reply(rowsNow, now), reply(rowsBefore, before), {}, { hours: 24, nowEnd: "2026-10-21T12:00:00Z", beforeEnd: "2026-10-20T12:00:00Z" });
    return { note: p.note.trim(), rows: Object.fromEntries(p.rows.map((r) => [r.name.replace("select ", ""), [r.status, tc.formatDelta(r.execution_delta_pct), tc.formatDelta(r.duration_delta_pct)]])) };
  };
  const whole = watch("whole");
  const only = (hash) => [q(hash, "d", 5, 10, 5)];
  const at = "2026-10-21T02:00:00.0000000Z";
  const until = "2026-10-21T04:00:00.0000000Z";
  const stopped = (...more) => watch("whole", { stopped_databases: more.map((d) => ({ state: "READ_ONLY", from: at, until: null, times: 1, counts_compare: false, ...d })) });
  /* The same names in two databases, of which "b" stopped. */
  const two = (...hashes) => hashes.flatMap((h) => ["a", "b"].map((db) => ({ ...q(h, db, 10, 10, 5), query_text: db + " " + h })));
  const mixed = (now, before) => plan("querystore", now, before, two("0xBoth", "0xNow"), two("0xBoth", "0xBefore"));
  const late = { window_truncated: true, effective_start: "2026-10-21T00:00:00Z" };
  return {
    at: localTime(at), until: localTime(until),
    whole: plan("queries", whole, whole),
    endedEarly: plan("queries", watch("per_hour", { hours: 12 }), whole),
    endedEarlyBefore: plan("queries", whole, watch("per_hour", { hours: 12 })),
    gapSmall: plan("queries", watch("counts"), whole),
    gapLarge: plan("queries", watch("blank"), whole),
    gapLargeBefore: plan("queries", whole, watch("blank")),
    unknown: plan("queries", watch("not_judged"), whole),
    unknownBefore: plan("queries", whole, watch("not_judged")),
    onlyGone: plan("queries", watch("blank"), whole, only("0xOther").map((r) => ({ ...r, execution_count: 0 })), only("0xBefore")),
    onlyNew: plan("queries", whole, watch("blank"), only("0xNow"), [q("0xBoth", "d", 1, 1, 1)]),
    lateAndGap: plan("queries", { ...watch("blank"), ...late }, whole),
    lateAndEarlyEnd: plan("queries", { ...watch("per_hour", { hours: 6 }), ...late }, whole),
    lateAndReadOnly: plan("querystore", { ...stopped({ database_name: "d" }), ...late }, whole),
    readOnlyNow: mixed(stopped({ database_name: "b" }), whole),
    readOnlyBefore: mixed(whole, stopped({ database_name: "b" })),
    readOnlyShort: mixed(stopped({ database_name: "b", until, counts_compare: true }), whole),
    offThenReadOnly: mixed(stopped({ database_name: "b", state: null }), whole),
    readOnlyElsewhere: mixed(stopped({ database_name: "idle" }), whole),
    readOnlyMany: mixed(stopped(...["a", "b"].map((database_name) => ({ database_name, from: null })), { database_name: "idle" }), whole),
  };
}

/* #13342: a Query Store comparison whose replies end at the last finished interval. `line`: the text above the grid. `cells`: the first row.
   `asks`: each request's shift and end. `notice`: what stands over the plain grid. */
async function finished(tc) {
  const { VIZ } = await import(pathToFileURL(path.join(scratch, "panels.js")).href);
  const { localTime } = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const find = (n, ok, acc = []) => { if (ok(n)) acc.push(n); n.children.forEach((c) => find(c, ok, acc)); return acc; };
  const answer = globalThis.fetch;
  const picked = Date.parse("2026-10-21T16:54:00Z");
  const reply = (execs, end) => ({ queries: [{ database_name: "d", query_hash: "0xA", query_text: "select 1", execution_count: execs, avg_duration_ms: 1, avg_cpu_ms: 1 }], truncated: false, window_truncated: false, window_end: end });
  const draw = async (kind, replyTo, more = {}) => {
    const asks = [];
    globalThis.fetch = async (url) => {
      const query = new URL(String(url), "http://page").searchParams;
      asks.push([query.get("finished_shift_days"), query.get("as_of")]);
      return { status: 200, ok: true, text: async () => JSON.stringify(replyTo(query.get("finished_shift_days"), query.get("as_of"))) };
    };
    const body = new FakeNode("div");
    const panel = new FakeNode("div");
    panel.appendChild(body);
    const holder = tc.compareCard({ kind, params: { server: "a", hours: 1, top: 100, ...more }, pick: "yesterday", server: "a", endMs: picked, title: "t", shell: () => ({ panel, body }), viz: VIZ, statement: (s) => new FakeText(s), plain: () => new FakeNode("div") });
    await turns(25);
    const strip = find(holder, (n) => /\bstrip notice\b/.test(n.className))[0];
    return { asks, line: body.children[0] ? body.children[0].textContent : "", cells: find(holder, (n) => n.tag === "td").map((n) => n.textContent), notice: strip ? strip.textContent : null };
  };
  const end = "2026-10-21T16:00:00.0000000Z";
  const before = "2026-10-20T16:00:00.0000000Z";
  try {
    return {
      end: localTime(end), before: localTime(before), beforeStart: localTime("2026-10-20T15:00:00Z"),
      moved: await draw("querystore", (days) => (days === "0" ? reply(88, end) : reply(88, before))),
      onBorder: await draw("querystore", (days) => (days === "0" ? reply(88, "2026-10-21T16:54:00Z") : reply(88, "2026-10-20T16:54:00Z"))),
      /* The earlier window's read saw a collection this window's read did not. */
      raced: await draw("querystore", (days, asOf) => (days === "0" ? reply(88, end) : Date.parse(asOf) === Date.parse(before) ? reply(88, before) : reply(44, "2026-10-20T17:00:00Z"))),
      none: await draw("querystore", () => ({ status: "empty", message: "No interval has finished.", hints: { no_finished_interval: true } })),
      emptyUpToThere: await draw("querystore", (days) => (days === "0" ? { status: "empty", message: "Nothing ran.", hints: { compared_through: end } } : reply(88, before))),
      filteredEmpty: await draw("querystore", (days) => (days === "0" ? { status: "empty", message: "Nothing ran.", hints: { compared_through: end } } : reply(88, before)), { tag: "t" }),
      unavailable: await draw("querystore", (days) => (days === "0" ? { status: "unavailable", message: "Nobody watched.", hints: { compared_through: end } } : reply(88, before))),
      /* A second database whose rows are not compared, and an earlier window that is close, not exact. */
      leftOut: await draw("querystore", (days) => {
        const half = days === "0" ? reply(88, end) : { ...reply(88, before), approximation_note: "Close, not exact." };
        const day = { ...half.queries[0], database_name: "day", execution_count: days === "0" ? 10 : 20 };
        return { ...half, queries: [day, ...half.queries], left_out_databases: ["day"], left_out_note: "One is left out." };
      }),
      /* Collection began inside the earlier window: 3 of its 4 hours count, and the store's first row is 1 hour later than the first of them. */
      began: await draw("querystore", (days) => (days === "0" ? reply(88, end)
        : { ...reply(66, before), window_truncated: true, effective_start: "2026-10-20T14:03:00Z", counted_from: "2026-10-20T13:00:00Z" }), { hours: 4 }),
      /* The windows are 24 of the picked 36 hours, and the row's database was read over an earlier window that is held for 12 of them. */
      shorter: await draw("querystore", (days) => {
        const half = { ...reply(days === "0" ? 88 : 44, days === "0" ? end : before), compared_hours: 24 };
        return days === "0" ? half : { ...half, queries: [{ ...half.queries[0], compared_hours: 12 }] };
      }, { hours: 36 }),
      shorterStart: localTime("2026-10-19T16:00:00Z"),
      /* The earlier window has no data of the second database, and this window has rows of it. */
      noDataBefore: await draw("querystore", (days) => {
        const half = reply(88, days === "0" ? end : before);
        return days === "0" ? { ...half, queries: [{ ...half.queries[0], database_name: "off" }, ...half.queries] }
          : { ...half, left_out_databases: ["off"], no_data_note: "One has no data." };
      }),
      othersNoDataBefore: await draw("querystore", (days) => {
        const half = reply(88, days === "0" ? end : before);
        return days === "0" ? { ...half, queries: [{ ...half.queries[0], database_name: "off" }, ...half.queries] }
          : { ...half, compared_databases: ["d"], no_data_note: "One has no data." };
      }),
      failedNow: await draw("querystore", (days) => (days === "0" ? { status: "error", message: "timed out." } : reply(88, before))),
      failedBefore: await draw("querystore", (days) => (days === "0" ? reply(88, end) : { status: "error", message: "timed out." })),
      leftOutOnly: await draw("querystore", (days) => ({ ...reply(88, days === "0" ? end : before), left_out_databases: ["d"], left_out_note: "One is left out." })),
      planCache: await draw("queries", () => reply(88, end)),
    };
  } finally {
    globalThis.fetch = answer;
  }
}

/* #13305: the page for each reply of the earlier window, this window having one row: `notice` (the line above the plain grid, null for none), `more` (what
   its "More detail" opens), `panel` (the line an empty panel draws for the same reply) and `cells` (the drawn cells, none for the plain grid).
   `side: "now"` gives the reply to this window instead, and the row to the earlier one. */
async function reasons(tc, cases) {
  const util = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const { VIZ } = await import(pathToFileURL(path.join(scratch, "panels.js")).href);
  const find = (n, ok, acc = []) => { if (ok(n)) acc.push(n); n.children.forEach((c) => find(c, ok, acc)); return acc; };
  const out = {};
  for (const { name, kind, reply, side } of cases) {
    const row = { database_name: "d", query_hash: "0xA", query_text: "select 1", full_name: "dbo.p", execution_count: 5, avg_elapsed_ms: 1, avg_duration_ms: 1, avg_cpu_ms: 1 };
    const rows = JSON.stringify({ [kind === "procedures" ? "procedures" : "queries"]: [row], truncated: false, window_truncated: false });
    const text = typeof reply === "string" ? reply : JSON.stringify(reply);
    globalThis.fetch = async (url) => ({ status: 200, ok: true, text: async () => (String(url).includes("as_of") === (side !== "now") ? text : rows) });
    const body = new FakeNode("div");
    const panel = new FakeNode("div");
    panel.appendChild(body);
    const holder = tc.compareCard({ kind, params: { server: "a", hours: 1, top: 100 }, pick: "yesterday", server: "a", endMs: Date.parse("2026-10-21T12:00:00Z"), title: "t",
      shell: () => ({ panel, body }), viz: VIZ, statement: (s) => new FakeText(s), plain: () => new FakeNode("div") });
    await turns(25);
    const strip = find(holder, (n) => /\bstrip notice\b/.test(n.className))[0];
    const res = await util.readTool("get_top_queries_by_cpu", { server: "a", hours: 1, ...(side === "now" ? {} : { as_of: "2026-10-20T12:00:00Z" }) });
    const own = res.kind === "empty" && res.message ? util.plainEmptyStrip(res) : null;
    out[name] = {
      notice: strip ? strip.children[0].textContent : null, more: strip && strip.children[1] ? strip.children[1].textContent : null,
      panel: own ? own.children[0].textContent : null, cells: find(holder, (n) => n.tag === "td").map((n) => n.textContent),
    };
  }
  return out;
}

/* #13190: the drawn grid when a row is missing from one window's list: cells as text, for a list that is whole, cut, or of a window the
   store holds in part. The earlier list is cut at 2 rows, so the text must name the rows the reply holds, not the 100 asked for. */
async function lists(tc, q) {
  const { VIZ } = await import(pathToFileURL(path.join(scratch, "panels.js")).href);
  const { compareDrawn, codeDisclosure } = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs", "shared.js")).href);
  const { localTime } = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const both = q("0xBoth", "d", 10, 100, 10);
  const slower = q("0xBoth", "d", 10, 150, 10);
  const only = q("0xOnly", "d", 20, 40, 5);
  const walk = (n, tag, acc = []) => { if (n.tag === tag) acc.push(n); n.children.forEach((c) => walk(c, tag, acc)); return acc; };
  const answer = globalThis.fetch;
  const draw = async (kind, current, baseline, keyed = null) => {
    const reply = (side, url) => (typeof side === "function" ? side(String(url).includes("by_query=true")) : side);
    const urls = [];
    globalThis.fetch = async (url) => {
      urls.push(new URL(String(url), "http://page"));
      const keys = urls.at(-1).searchParams.get("keys");
      const answer = keyed && keys ? keyed(JSON.parse(keys), urls.at(-1).searchParams.get("as_of")) : reply(String(url).includes("as_of") ? baseline : current, url);
      return answer ? { status: 200, ok: true, text: async () => JSON.stringify(answer) } : { status: 500, ok: false, text: async () => '{"error":"boom"}' };
    };
    const body = new FakeNode("div");
    const panel = new FakeNode("div");
    panel.appendChild(body);
    tc.compareCard({ kind, params: { server: "a", hours: 24, top: 100 }, pick: "yesterday", server: "a", endMs: end, title: "t", shell: () => ({ panel, body }), viz: VIZ, statement: codeDisclosure, plain: () => new FakeNode("div") });
    await turns(25);
    const rows = walk(body, "tr").map((tr) => tr.children.filter((c) => c.tag === "td").map((c) => c.textContent)).filter((c) => c.length > 0);
    const asked = urls.filter((u) => u.searchParams.has("keys")).map((u) => u.searchParams.get("as_of") + " " + u.searchParams.get("keys")).sort();
    const execsClass = walk(body, "tr").map((tr) => tr.children.filter((c) => c.tag === "td")).filter((c) => c.length > 0).map((c) => String(c[5].className));
    /* #13800: the lines Export CSV writes. */
    let file = null;
    const { setTimeout: later } = globalThis;
    const createObjectURL = URL.createObjectURL;
    globalThis.setTimeout = () => 0; /* the timer that frees the file would hold this script open */
    URL.createObjectURL = (blob) => { file = blob; return "blob:csv"; };
    walk(body, "button").filter((b) => b.textContent === "Export CSV").forEach((b) => b.fire("click"));
    URL.createObjectURL = createObjectURL;
    globalThis.setTimeout = later;
    const csv = file ? (await file.text()).replace(/^\uFEFF/, "").split("\r\n") : [];
    return { rows, csv, execsClass, requests: urls.length, asked, note: body.children[0].textContent.replace(/^.*? to .*?\./, "").trim() };
  };
  const end = Date.parse("2026-10-21T12:00:00Z");
  const whole = (rows) => ({ queries: rows, truncated: false, window_truncated: false });
  const cut = (rows) => ({ queries: rows, truncated: true, window_truncated: false });
  const part = (rows) => ({ queries: rows, truncated: false, window_truncated: true });
  const procs = (reply) => ({ ...reply, queries: undefined, procedures: reply.queries.map((r) => ({ ...r, full_name: r.query_hash })) });
  const store = (reply) => ({ ...reply, queries: reply.queries.map((r) => ({ ...r, avg_duration_ms: r.avg_elapsed_ms })) });
  const other = q("0xOther", "d", 30, 10, 1);
  const r = {};
  try {
    r.beforeWhole = await draw("queries", whole([only, slower]), whole([both]));
    r.beforeCut = await draw("queries", whole([only, slower, other]), cut([both, other]));
    r.beforePart = await draw("queries", whole([only, slower]), part([both]));
    r.beforeCutAndPart = await draw("queries", whole([only, slower]), { queries: [both], truncated: true, window_truncated: true });
    r.bothCut = await draw("queries", cut([slower]), cut([both]));
    r.bothPart = await draw("queries", part([only, slower]), part([both]));
    r.nowWhole = await draw("queries", whole([slower]), whole([only, both]));
    r.nowCut = await draw("queries", cut([slower]), whole([only, both]));
    r.nowPart = await draw("queries", part([slower]), whole([only, both]));
    r.proceduresCut = await draw("procedures", procs(whole([only, slower])), procs(cut([both])));
    r.storeCut = await draw("querystore", store(whole([only, slower])), store(cut([both])));
    /* #13200: a store of one query with two rows of 10 executions, the second below the earlier list's cut unless the read asks for one row per query. */
    const half = q("0xSplit", "d", 10, 100, 10);
    const sum = q("0xSplit", "d", 20, 100, 10);
    const now = (byQuery) => whole(byQuery ? [sum, other] : [half, half, other]);
    const earlier = (byQuery) => cut(byQuery ? [sum] : [half]);
    r.splitQueries = await draw("queries", now, earlier);
    r.splitStore = await draw("querystore", (byQuery) => store(now(byQuery)), (byQuery) => store(earlier(byQuery)));
    /* #13236: two cut lists. Each window ran one query the other list shows (0xLate, 0xEarly), and one the other window never ran. */
    const late = q("0xLate", "d", 10, 300, 10);
    const early = q("0xEarly", null, 10, 200, 10);
    const nowEnd = "2026-10-21T12:00:00.1234567Z";
    const nowList = { ...cut([slower, late, only]), window_end: nowEnd };
    const beforeList = cut([both, early, other]);
    const below = (keys, asOf) => {
      const held = asOf === nowEnd ? [q("0xEarly", null, 5, 100, 10)] : [q("0xLate", "d", 10, 100, 10)];
      return whole(held.filter((h) => keys.some(([db, ...names]) => db === h.database_name && names.includes(h.query_hash))));
    };
    r.measured = await draw("queries", nowList, beforeList, below);
    r.measuredProcedures = await draw("procedures", procs(nowList), procs(beforeList), (keys, asOf) => procs(below(keys, asOf)));
    r.measuredStore = await draw("querystore", store(nowList), store(beforeList), (keys, asOf) => store(below(keys, asOf)));
    const partStart = "2026-10-20T00:00:00.0000000Z";
    const inPart = { window_truncated: true, effective_start: partStart };
    /* What the second read of the earlier window says of its reach, that of this window being whole. */
    const reaching = (more) => (keys, asOf) => (asOf === nowEnd ? below(keys, asOf) : { ...below(keys, asOf), ...more });
    r.measuredInPart = await draw("queries", nowList, { ...beforeList, ...inPart }, reaching(inPart));
    r.secondReachesLess = await draw("queries", nowList, beforeList, reaching(inPart));
    r.secondReachesMore = await draw("queries", nowList, { ...beforeList, ...inPart }, reaching({}));
    r.secondStartsLater = await draw("queries", nowList, { ...beforeList, ...inPart }, reaching({ ...inPart, effective_start: "2026-10-20T06:00:00.0000000Z" }));
    r.secondCut = await draw("queries", nowList, beforeList, reaching({ truncated: true }));
    r.stopped = await stopped(tc, nowList, beforeList, below);
    r.measureFailed = await draw("queries", nowList, beforeList, () => null);
    r.nothingCut = await draw("queries", { ...whole([slower, late, only]), window_end: nowEnd }, whole([both, early, other]), below);
    /* #13247: 24 hour windows of a query with 10 executions an hour, each held whole or from an instant on. This window's reply names a later end than
       the page's clock, as a live one can. */
    const steady = (execs) => [q("0xSteady", "d", execs, 100, 10)];
    const from = (rows, effective_start, window_end) => ({ ...part(rows), effective_start, window_end });
    const liveEnd = "2026-10-21T14:00:00.0000000Z";
    const beforeEnd = "2026-10-20T12:00:00.0000000Z";
    const starts = { before: "2026-10-20T04:00:00.0000000Z", now: "2026-10-21T06:00:00.0000000Z", later: "2026-10-20T08:00:00.0000000Z", minutes: "2026-10-20T11:54:00.0000000Z" };
    r.starts = Object.fromEntries(Object.entries(starts).map(([name, at]) => [name, localTime(at)]));
    r.heldWhole = await draw("queries", whole(steady(240)), whole(steady(80)));
    r.heldBefore = await draw("queries", whole(steady(240)), from(steady(80), starts.before, beforeEnd));
    r.heldBeforeStore = await draw("querystore", store(whole(steady(240))), store(from(steady(80), starts.before, beforeEnd)));
    r.heldBeforeProcedures = await draw("procedures", procs(whole(steady(240))), procs(from(steady(80), starts.before, beforeEnd)));
    r.heldNow = await draw("queries", from(steady(80), starts.now, liveEnd), whole(steady(240)));
    r.heldBoth = await draw("queries", from(steady(80), starts.now, liveEnd), from(steady(40), starts.later, beforeEnd));
    r.heldMinutes = await draw("queries", whole(steady(240)), from(steady(1), starts.minutes, beforeEnd));
    r.heldNoStart = await draw("queries", whole(steady(240)), from(steady(80), undefined, beforeEnd));
    r.heldNothing = await draw("queries", whole(steady(240)), from(steady(80), beforeEnd, beforeEnd));
    /* A statement of 500 characters, through the card the page draws: the Query cell's one closed line and the text it opens. */
    const statement = "select " + "column_name, ".repeat(40).slice(0, 493);
    const cell = async (kind, row, wrap) => {
      globalThis.fetch = async () => ({ status: 200, ok: true, text: async () => JSON.stringify(wrap(whole([row]))) });
      const cmp = { server: "a", ctx: { hours: 24, label: "last 24 hours", startMs: end - 86400000, endMs: end, rangeKey: "preset:24" } };
      tc.comparePick.value = "yesterday";
      try {
        const card = compareDrawn(kind, cmp, "cpu", "t", null, undefined, () => new FakeNode("div"));
        await turns(25);
        const td = walk(card, "tr").map((tr) => tr.children.filter((c) => c.tag === "td")).find((c) => c.length > 0)[2];
        const closed = walk(td, "summary")[0];
        let copied = "";
        Object.defineProperty(globalThis, "navigator", { configurable: true, value: { clipboard: { writeText: async (text) => void (copied = text) } } });
        walk(card, "button").find((b) => b.textContent === "Copy all").fire("click");
        await turns(5);
        return { closed: closed ? closed.textContent.length : td.textContent.length, whole: walk(td, "pre").some((p) => p.textContent === statement), copied: copied.split("\n")[1].split("\t")[2] === statement };
      } finally {
        tc.comparePick.value = "off";
      }
    };
    const longRow = { ...q("0xLong", "d", 10, 100, 10), query_text: statement };
    r.statement = { queries: await cell("queries", longRow, (reply) => reply), querystore: await cell("querystore", longRow, store) };
    const long = "n".repeat(120);
    const many = Array.from({ length: 100 }, (_, i) => q(long + i, "d" + i, 1, 1, 1));
    r.manyKeys = await draw("procedures", procs({ ...cut(many), window_end: nowEnd }), procs(cut([both])), () => procs(whole([])));
  } finally {
    globalThis.fetch = answer;
  }
  /* A row the cut earlier list lacks, a NEW-free grid, a GONE-free grid: the order of the groups. */
  const order = tc.compareRows("queries", [only, slower, q("0xZero", "d", 0, 0, 0)], [both, q("0xZero", "d", 5, 1, 1), q("0xLeft", "d", 9, 9, 9)], { cut: 3 }, { cut: 3 });
  r.order = order.map((x) => x.query_text.slice(7) + ":" + x.status);
  return r;
}

/* #13236: a Compare grid whose second reads are out when its panel is aborted, or when the pick goes to Off. Each line is the page after they answer. */
async function stopped(tc, nowList, beforeList, below) {
  const load = (...rel) => import(pathToFileURL(path.join(scratch, ...rel)).href);
  const { el, mount } = await load("util.js");
  const { setPanelSignal } = await load("panels.js");
  const { rankedCard } = await load("pages", "server-tabs", "shared.js");
  const end = Date.parse("2026-10-21T12:00:00Z");
  const cmp = { server: "a", ctx: { hours: 24, label: "last 24 hours", startMs: end - 86400000, endMs: end, rangeKey: "preset:24" } };
  const all = (n, acc = []) => { acc.push(n); n.children.forEach((c) => all(c, acc)); return acc; };
  const run = async (stop) => {
    const held = [];
    globalThis.fetch = async (url) => {
      const asked = new URL(String(url), "http://page").searchParams;
      if (asked.has("keys")) await new Promise((go) => held.push(go));
      const reply = asked.has("keys") ? below(JSON.parse(asked.get("keys")), asked.get("as_of")) : asked.has("as_of") ? beforeList : nowList;
      return { status: 200, ok: true, text: async () => JSON.stringify(reply) };
    };
    const live = new FakeNode("main");
    live.isRoot = true;
    const panel = new AbortController();
    setPanelSignal(panel.signal);
    tc.comparePick.value = "yesterday";
    mount(live, [rankedCard("queries", (ranking, picker) => el("div", { class: "panel card" }, [picker, el("p", { text: "plain grid" })]), cmp)]);
    await turns(25);
    const out = held.length;
    stop(panel, live);
    await turns(5);
    held.forEach((go) => go());
    await turns(25);
    panel.abort();
    setPanelSignal();
    const text = live.textContent;
    return { out, compared: text.includes("0xLate"), plain: text.includes("plain grid") };
  };
  try {
    return {
      never: await run(() => {}),
      aborted: await run((panel) => panel.abort()),
      pickedOff: await run((panel, live) => {
        const pick = all(live).find((n) => n.attrs["aria-label"] === "Compare");
        pick.value = "off";
        pick.fire("change");
      }),
    };
  } finally {
    tc.comparePick.value = "off";
  }
}

/* Three grids on one page: `near` (a ranked card) and `store` (a tag card under a slicer) are read again on every refresh, `far` (a ranked card)
   stays as first drawn, as a grid far down the page does. A card's label is its name, the refresh that built it, the Compare pick it shows
   and "narrowed" when it reads the slicer's window. */
async function page(tc) {
  const load = (...rel) => import(pathToFileURL(path.join(scratch, ...rel)).href);
  const { el, mount } = await load("util.js");
  const { setPanelSignal } = await load("panels.js");
  const { refreshUnit } = await load("refresh-in-place.js");
  const { setSlice } = await load("time-slicer.js");
  const { rankedCard } = await load("pages", "server-tabs", "shared.js");
  const { slicedTagCard } = await load("pages", "server-tabs", "sql-queries.js");
  v8.setFlagsFromString("--expose-gc");
  const gc = vm.runInNewContext("gc");
  const flush = async () => { await turns(25); };

  const live = new FakeNode("main");
  live.isRoot = true;
  const made = [];
  const card = (name, refresh, picker, w) => {
    const node = el("div", { class: "panel card" }, [picker]);
    node.label = name + refresh + ":" + tc.comparePick.value + (w.narrowed ? ":narrowed" : "");
    made.push({ name: name + refresh, ref: new WeakRef(node) });
    return node;
  };
  const end = Date.parse("2026-10-21T12:00:00Z");
  const cmp = { server: "a", ctx: { hours: 24, label: "last 24 hours", startMs: end - 86400000, endMs: end, rangeKey: "preset:24" } };
  const near = (n) => rankedCard("queries", (ranking, picker, w) => card("near", n, picker, w), cmp);
  const far = (n) => rankedCard("procedures", (ranking, picker, w) => card("far", n, picker, w), cmp);
  const store = (n) => slicedTagCard("querystore", cmp, (picker, w) => card("store", n, picker, w), true);

  let batch = null;
  const newBatch = () => { if (batch) batch.abort(); batch = new AbortController(); setPanelSignal(batch.signal); };
  const refresh = async (n) => {
    newBatch();
    refreshUnit(live, live.children[0], near(n));
    refreshUnit(live, live.children[2], store(n));
    await flush();
  };
  const all = (n, acc = []) => { acc.push(n); n.children.forEach((c) => all(c, acc)); return acc; };
  const shown = () => all(live).filter((n) => n.label).map((n) => n.label);
  const pick = async (value) => {
    const sel = all(live).find((n) => n.attrs["aria-label"] === "Compare");
    sel.value = value;
    sel.fire("change");
    await flush();
  };
  const dragSlicer = async () => {
    const track = all(live).find((n) => n.className === "slicer-track");
    for (const [type, clientX] of [["pointerdown", 500], ["pointermove", 750], ["pointerup", 750]]) {
      for (const fn of track.listeners[type]) fn({ target: track, button: 0, clientX });
    }
    await flush();
  };
  const inMemory = async () => {
    /* An async collection runs with no script on the stack, which would keep what its frames point at. */
    for (let i = 0; i < 3; i++) { await flush(); await gc({ type: "major", execution: "async" }); }
    return made.filter((m) => m.ref.deref()).map((m) => m.name).sort();
  };

  const r = {};
  newBatch();
  mount(live, [near(0), far(0), store(0)]);
  await flush();
  for (let n = 1; n <= 4; n++) await refresh(n);
  r.shownAfterRefreshes = shown();
  r.keptAfterRefreshes = await inMemory();

  const before = made.length;
  await pick("yesterday");
  r.shownAfterPick = shown();
  r.drawnByPick = made.slice(before).map((m) => m.name).sort();

  for (const v of ["lastweek", "off", "sameday", "off"]) await pick(v);
  r.keptAfterPicks = await inMemory();

  const beforeDrag = made.length;
  await dragSlicer();
  r.shownAfterDrag = shown();
  r.drawnByDrag = made.slice(beforeDrag).map((m) => m.name).sort();

  const beforeOther = made.length;
  setSlice("b", "preset:24", { startMs: end - 7200000, endMs: end - 3600000 });
  await flush();
  r.drawnByOtherServer = made.slice(beforeOther).map((m) => m.name).sort();

  batch.abort();
  setPanelSignal();
  mount(live, []);
  r.keptAfterLeaving = await inMemory();
  return r;
}

/* A ranked card and a tag card under slicers, refreshed as server.js redrawPanels does: cancel the waiting swaps, abort the old signal, build,
   swap when read. A card's label is its name, the refresh that built it and the span it reads. `hold` keeps new reads out until release(). */
async function slices() {
  const load = (...rel) => import(pathToFileURL(path.join(scratch, ...rel)).href);
  const { el, mount } = await load("util.js");
  const { setPanelSignal } = await load("panels.js");
  const { refreshUnit } = await load("refresh-in-place.js");
  const { rankedCard } = await load("pages", "server-tabs", "shared.js");
  const { slicedTagCard } = await load("pages", "server-tabs", "sql-queries.js");
  const flush = async () => { await turns(25); };
  const all = (n, acc = []) => { acc.push(n); n.children.forEach((c) => all(c, acc)); return acc; };
  const answer = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (init && init.signal && init.signal.aborted) throw new DOMException("aborted", "AbortError");
    if (!String(url).includes("get_query_trend")) return answer(url, init);
    const trend = [1, 2, 3].map((h) => ({ collection_time: "2026-10-21T0" + h + ":00:00", avg_cpu_ms: h }));
    return { status: 200, ok: true, text: async () => JSON.stringify({ trend }) };
  };

  const live = new FakeNode("main");
  live.isRoot = true;
  let mode = "ok";
  let drawn = [];
  let out = [];
  const release = () => { out.forEach((s) => s.parentNode && s.parentNode.removeChild(s)); out = []; };
  const card = (name, picker, w, onRow) => {
    const node = el("div", { class: "panel card" }, [picker]);
    node.label = name + ":" + (w.narrowed ? (w.endMs - w.startMs) / 3600000 : w.hours) + "h";
    drawn.push(node.label);
    if (mode === "hold") { const strip = el("div", { class: "strip loading" }); node.appendChild(strip); out.push(strip); }
    if (mode === "fail") node.appendChild(el("div", { class: "strip error", text: "boom" }));
    if (onRow && name.startsWith("ranked")) {
      const row = el("tr", { class: "row" });
      node.appendChild(row);
      onRow({ query_hash: "0x1", database_name: "d", query_text: "select 1" }, row);
    }
    return node;
  };
  const end = Date.parse("2026-10-21T12:00:00Z");
  const cmp = { server: "s", ctx: { hours: 24, label: "last 24 hours", startMs: end - 86400000, endMs: end, rangeKey: "preset:24" } };
  let batch = null;
  let cancels = [];
  let built = 0;
  const refresh = async (how) => {
    mode = how;
    cancels.forEach((c) => c());
    if (batch) batch.abort();
    batch = new AbortController();
    setPanelSignal(batch.signal);
    const n = built++;
    const fresh = [
      rankedCard("queries", (ranking, picker, w, onRow) => card("ranked" + n, picker, w, onRow), cmp),
      slicedTagCard("querystore", cmp, (picker, w) => card("tag" + n, picker, w)),
    ];
    if (live.children.length) cancels = fresh.map((f, i) => refreshUnit(live, live.children[i], f));
    else mount(live, fresh);
    await flush();
  };
  const find = (name) => all(live).find((n) => n.className === name);
  const drag = async (from, to) => {
    drawn = [];
    const track = find("slicer-track");
    for (const [type, clientX] of [["pointerdown", from], ["pointermove", to], ["pointerup", to]]) {
      for (const fn of track.listeners[type]) fn({ target: track, button: 0, clientX });
    }
    await flush();
    return state();
  };
  const state = () => "shown " + all(live).filter((n) => n.label).map((n) => n.label).join(" ") + " | drawn " + drawn.sort().join(" ");
  const land = async () => { mode = "ok"; release(); drawn = []; await flush(); return state(); };

  const r = {};
  await refresh("ok");
  await refresh("hold");
  r.dragDuringRefresh = await drag(500, 750);
  r.afterSwap = await land();
  r.dragAfterSwap = await drag(250, 750);
  await refresh("fail");
  mode = "ok";
  r.dragAfterFailedRefresh = await drag(500, 625);
  find("row").fire("click");
  await flush();
  r.overlayAfterFailedRefresh = find("slicer-overlay-note").textContent;
  for (let i = 0; i < 3; i++) await refresh("ok");
  await refresh("hold");
  await refresh("hold");
  r.dragAfterSupersededRefresh = await drag(500, 750);
  await land();
  r.lastDrag = await drag(250, 750);
  batch.abort();
  setPanelSignal();
  mount(live, []);
  globalThis.fetch = answer;
  return r;
}

/* The Run live now bar beside a card, refreshed as slices() refreshes its cards. Each line is the bar on the page: its button, its status line, its rows.
   Runs before pickers(), whose fetch has no session: a failed session answer is kept for a while. */
async function liveBars() {
  const load = (...rel) => import(pathToFileURL(path.join(scratch, ...rel)).href);
  const { el, mount } = await load("util.js");
  const { setPanelSignal } = await load("panels.js");
  const { refreshUnit } = await load("refresh-in-place.js");
  const { activeQueriesLiveBar } = await load("pages", "active-live.js");
  const gc = vm.runInNewContext("gc");
  const answer = globalThis.fetch;
  const timer = globalThis.setTimeout;
  /* The live read asks again every 1,000 ms. */
  globalThis.setTimeout = (fn, ms, ...rest) => timer(fn, ms === 1000 ? 0 : ms, ...rest);
  const flush = async () => { for (let i = 0; i < 25; i++) await new Promise((r) => timer(r, 0)); };
  const all = (n, acc = []) => { acc.push(n); n.children.forEach((c) => all(c, acc)); return acc; };
  let finished = null;
  globalThis.fetch = async (url, init) => {
    if (init && init.signal && init.signal.aborted) throw new DOMException("aborted", "AbortError");
    const u = String(url);
    const [status, body] = u.includes("/api/session") ? [200, { can_edit: true, managed_store: true }]
      : u.includes("/live/available") ? [200, { can_queue: true, managed_store: true }]
      : init && init.method === "POST" ? [202, { command_id: 1 }]
      : [200, finished ? { finished: true, status: "succeeded", result: { fetchedAtUtc: "2026-10-21T12:00:00Z", rows: [{ QueryText: finished }] } } : { finished: false }];
    return { status, ok: true, text: async () => JSON.stringify(body) };
  };

  const live = new FakeNode("main");
  live.isRoot = true;
  const made = [];
  let batch = null;
  let cancel = () => {};
  let strip = null;
  const refresh = async (how) => {
    cancel();
    if (batch) batch.abort();
    batch = new AbortController();
    setPanelSignal(batch.signal);
    const bar = activeQueriesLiveBar("live", [{ key: "query_text", label: "Query" }]);
    made.push({ name: "bar" + made.length, ref: new WeakRef(bar) });
    strip = how === "hold" ? el("div", { class: "strip loading" }) : how === "fail" ? el("div", { class: "strip error", text: "boom" }) : null;
    const fresh = el("div", {}, [bar, el("div", { class: "panel card" }, [strip])]);
    if (live.children.length) cancel = refreshUnit(live, live.children[0], fresh);
    else mount(live, [fresh]);
    await flush();
  };
  const button = () => all(live).find((n) => n.tag === "button" && n.textContent === "Run live now");
  const click = async () => { finished = null; button().fire("click"); await flush(); };
  const finish = async (text) => { finished = text; await flush(); };
  const state = () => {
    const rows = all(live).filter((n) => n.tag === "td").map((n) => n.textContent).join();
    return "button " + (button().disabled ? "off" : "on") + " | " + all(live).find((n) => n.attrs.role === "status").textContent + " | " + rows;
  };
  const inMemory = async () => {
    for (let i = 0; i < 3; i++) { await flush(); await gc({ type: "major", execution: "async" }); }
    return made.filter((m) => m.ref.deref()).map((m) => m.name).join(" ");
  };

  const r = {};
  await refresh("ok");
  await refresh("fail");
  await click();
  r.clickAfterFailedRefresh = state();
  await finish("select 1");
  r.readAfterFailedRefresh = state();
  await click();
  await refresh("hold");
  await finish("select 2");
  r.readWhileRefreshWaits = state();
  strip.parentNode.removeChild(strip);
  strip = null;
  await flush();
  r.afterSwap = state();
  /* A results grid that is drawn again loses its scroll position, so only a new bar on the page may bring a new grid. */
  const grid = () => all(live).find((n) => n.tag === "table");
  const gridAfter = async (how) => { const before = grid(); await refresh(how); return how + " " + (grid() === before ? "same" : "new"); };
  const grids = [];
  for (const how of ["ok", "fail", "hold", "hold", "ok"]) grids.push(await gridAfter(how));
  r.gridAfterEachRefresh = grids.join(", ");
  r.keptAfterRefreshes = await inMemory();
  batch.abort();
  /* The cancel function holds the panel it refreshed. */
  cancel = null;
  setPanelSignal();
  mount(live, []);
  r.keptAfterLeaving = await inMemory();
  globalThis.fetch = answer;
  globalThis.setTimeout = timer;
  return r;
}

/* The shipped panels that draw themselves again from a picker of their own, each refreshed twice through refreshUnit. For each picker: whether
   the pick put a new card on the page in place of the old one. */
async function pickers() {
  const load = (...rel) => import(pathToFileURL(path.join(scratch, ...rel)).href);
  const { el, mount } = await load("util.js");
  const { setPanelSignal } = await load("panels.js");
  const { refreshUnit, showPage, showRefreshError } = await load("refresh-in-place.js");
  const { activeQueriesPanel, slicedTagCard, tagFilteredCard } = await load("pages", "server-tabs", "sql-queries.js");
  const { waitingTasksPanel } = await load("pages", "server-tabs", "sql-waits.js");
  const { collectionLogPanel, pickCollector } = await load("pages", "server-tabs", "sql-health.js");
  const { pgConnectionBreakdownPanel, pgTopQueryPanels } = await load("pages", "server-tabs", "pg-activity.js");
  const { queryHeatmapCard } = await load("pages", "query-heatmap.js");
  const { SNAPSHOT_ALL } = await load("pages", "active-snapshots.js");
  /* The snapshot lies inside the window page() left the slicer on. */
  const empty = globalThis.fetch;
  const list = { snapshots: [{ collection_time: "2026-10-21T03:00:00", row_count: 1 }], total_snapshot_times: 1 };
  globalThis.fetch = async (url) => (String(url).includes("snapshots_only=true") ? { status: 200, ok: true, text: async () => JSON.stringify(list) } : empty(url));
  const flush = async () => { await turns(25); };
  const all = (n, acc = []) => { acc.push(n); n.children.forEach((c) => all(c, acc)); return acc; };
  const has = (n, name) => (" " + n.className + " ").includes(" " + name + " ");

  const ctx = { hours: 24, label: "last 24 hours" };
  const end = Date.parse("2026-10-21T12:00:00Z");
  const sliced = { ...ctx, startMs: end - 86400000, endMs: end, rangeKey: "preset:24" };
  const build = () => [
    tagFilteredCard("longqueries", (picker) => el("div", { class: "panel card" }, [picker])),
    waitingTasksPanel("a", ctx),
    collectionLogPanel("a", ctx),
    queryHeatmapCard({ server: "a", hours: 24, label: "last 24 hours", columns: [], emptyText: "none" }),
    pgConnectionBreakdownPanel("get_pg_connections", "a", ctx),
    ...pgTopQueryPanels("get_pg_top_queries", "a", ctx),
    activeQueriesPanel("a", sliced),
    slicedTagCard("querystore", { server: "a", ctx: sliced }, (picker) => el("div", {}, [picker, waitingTasksPanel("a", ctx)]), true),
  ];
  const [LONG, WAITING, LOG, HEATMAP, CONNECTIONS, EVICTIONS, SHAPES, ACTIVE, STORE] = [0, 1, 2, 3, 4, 5, 6, 7, 8];
  const main = new FakeNode("main");
  main.isRoot = true;
  const live = new FakeNode("div");
  showPage(main, "server", [el("h1", {}, []), live]);
  let batch = null;
  const refresh = async () => {
    if (batch) batch.abort();
    batch = new AbortController();
    setPanelSignal(batch.signal);
    const fresh = build();
    if (live.children.length) fresh.forEach((n, i) => refreshUnit(live, live.children[i], n));
    else mount(live, fresh);
    await flush();
  };
  const cardOf = (unit) => all(live.children[unit]).find((n) => has(n, "panel"));
  const choose = (unit, label, value) => {
    const sel = all(live.children[unit]).find((n) => n.attrs["aria-label"] === label);
    sel.value = value;
    sel.fire("change");
  };
  const click = (unit, text) => all(live.children[unit]).find((n) => n.tag === "button" && n.textContent.startsWith(text)).fire("click");
  const redrawn = async (units, act) => {
    const before = units.map(cardOf);
    act();
    await flush();
    return units.every((u, i) => cardOf(u) !== before[i] && !before[i].isConnected);
  };

  for (let n = 0; n < 3; n++) await refresh();
  const r = { redrawn: {} };
  r.redrawn["Long Query Completions tag"] = await redrawn([LONG], () => choose(LONG, "Tag", "x"));
  r.redrawn["Waiting Tasks monitor statements"] = await redrawn([WAITING], () => choose(WAITING, "Monitor statements", "show"));
  r.redrawn["Collection Log status"] = await redrawn([LOG], () => click(LOG, "Failures"));
  r.redrawn["Collection Log collector"] = await redrawn([LOG], () => pickCollector("a", "wait_stats"));
  r.redrawn["Query Heatmap metric"] = await redrawn([HEATMAP], () => choose(HEATMAP, "Metric", "cpu"));
  r.redrawn["PostgreSQL connections group"] = await redrawn([CONNECTIONS], () => choose(CONNECTIONS, "Group by", "database"));
  r.redrawn["PostgreSQL top queries group"] = await redrawn([EVICTIONS, SHAPES], () => choose(SHAPES, "Group by", "statement"));

  /* A refresh whose read failed keeps the old card and says so. A pick that draws the card again takes that line away. */
  const failed = (unit = WAITING) => all(live.children[unit]).some((n) => has(n, "refresh-error"));
  const answer = globalThis.fetch;
  const failedRefresh = async () => {
    globalThis.fetch = async () => ({ status: 500, ok: false, text: async () => JSON.stringify({ status: "error", message: "boom" }) });
    await refresh();
    globalThis.fetch = answer;
  };
  await failedRefresh();
  r.errorAfterFailedRefresh = failed();
  choose(WAITING, "Monitor statements", "hide");
  await flush();
  r.errorAfterPick = failed();

  /* The same with slots inside slots, beside a panel that is not drawn again and under the page's own line. */
  const nested = { "Active Queries tag": () => choose(ACTIVE, "Tag", "x"),
    "Active Queries snapshot": () => choose(ACTIVE, "Snapshot", SNAPSHOT_ALL), "Query Store tag": () => choose(STORE, "Tag", "x"),
    "Query Store compare": () => choose(STORE, "Compare", "yesterday") };
  r.nested = {};
  for (const [name, act] of Object.entries(nested)) {
    await failedRefresh();
    showRefreshError(main, "server", "boom");
    const lines = () => [failed(name.startsWith("Active") ? ACTIVE : STORE), failed(WAITING), main.children.some((n) => has(n, "refresh-error"))].join();
    const before = lines();
    act();
    await flush();
    r.nested[name] = before + " > " + lines();
  }
  batch.abort();
  setPanelSignal();
  return r;
}
