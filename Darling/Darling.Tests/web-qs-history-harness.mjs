/* #5234: runs the shipped Query Store history panel (wwwroot/js/pages/query-store-history.js with plan-viewer.js, util.js and grid-tools.js) on a small
   fake DOM and prints what a scenario did as one line of JSON. QueryStoreHistoryBehaviourTests starts it as
       node web-qs-history-harness.mjs <path to the js folder> <scenario>
   Only the DOM, fetch, the clipboard and the download plumbing are stand-ins. */
import { pathToFileURL } from "node:url";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/* isConnected is a plain flag here: true for a node that was built or put under a parent, false once removeChild took it
   out (the page throwing a cell away). */
class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.dataset = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; this.style = {}; this.isConnected = FakeNode.newConnected; this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false }; }
  get firstChild() { return this.children[0] || null; }
  get parentNode() { return this.parent; }
  closest(sel) { for (let n = this; n; n = n.parent) if (n.tag === sel || "." + n.className === sel) return n; return null; }
  bubbleClick() { const e = { preventDefault() {}, stopPropagation() {}, target: this }; for (let n = this; n; n = n.parent) for (const fn of n.listeners.click || []) fn(e); }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); c.isConnected = true; return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; c.isConnected = false; }
  replaceChild(next, old) { const i = this.children.indexOf(old); if (i >= 0) this.children[i] = next; return old; }
  contains(n) { return n === this || this.children.some((c) => c.contains && c.contains(n)); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  removeEventListener() {}
  setPointerCapture() {}
  /* The real charts.js (the hover scenario) maps the pointer through the drawn svg's box: one viewBox unit is one CSS pixel. */
  getBoundingClientRect() { return { left: 0, top: 0, width: Number(this.attrs.width) || 1000, height: Number(this.attrs.height) || 300 }; }
  click() { for (const fn of this.listeners.click || []) fn({ preventDefault() {}, target: this }); }
  all(pred, acc = []) { if (pred(this)) acc.push(this); for (const c of this.children) c.all && c.all(pred, acc); return acc; }
  byText(t) { return this.all((n) => n.tag === "button" && n.textContent === t)[0] || null; }
}
/* A new node starts on the page here. A scenario that builds a grid sets this to false, as a browser would: a node is not on
   the page until something puts it there. */
FakeNode.newConnected = true;
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
const body = new FakeNode("body");
const downloads = [];
globalThis.document = { body, createElement: (t) => new FakeNode(t), createElementNS: (ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t), addEventListener() {}, removeEventListener() {} };
URL.createObjectURL = (blob) => { downloads.push({ blob }); return "blob:fake"; };
URL.revokeObjectURL = () => {};
const origAppend = body.appendChild.bind(body);
body.appendChild = (a) => { if (a.tag === "a") a.click = () => { downloads[downloads.length - 1].name = a.download; }; return origAppend(a); };
const clip = [];
Object.defineProperty(globalThis, "navigator", { value: { clipboard: { writeText: async (t) => { clip.push(t); } } }, configurable: true, writable: true });
globalThis.location = { hash: "#/server/a/queries" };

const fetches = [];
let reply = { status: 200, body: "{}" };
globalThis.fetch = async (url) => {
  fetches.push(String(url));
  return { status: reply.status, ok: reply.status < 400, text: async () => reply.body };
};

/* ResizeObserver stand-in that counts the observers still connected (plan-row.js: a closed panel must leave none). */
const observers = [];
globalThis.ResizeObserver = class { constructor() { this.live = true; observers.push(this); } observe() {} disconnect() { this.live = false; } };
const liveObservers = () => observers.filter((o) => o.live).length;

const root = process.argv[2];
/* charts.js draws SVG, which the stand-in DOM cannot: copy the page scripts and replace it with a recorder, so the
   harness sees exactly the spec the panel hands the chart. */
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "qs-history-"));
fs.cpSync(root, scratch, { recursive: true });
fs.writeFileSync(path.join(scratch, "charts.js"),
  'export const SERIES_COLORS = ["#2eaef1", "#4dd0e1"];\n' +
  'export const chartZoomScope = (h) => "scope|" + h;\n' +
  'export function zoomableLineChart(spec, id, scope) { globalThis.__charts.push({ spec, id, scope, hidden: globalThis.__chartState.get(id + "|" + scope) ?? null }); const d = document.createElement("div"); d.className = "zoomable-chart"; return d; }\n');
globalThis.__charts = [];
/* Stands for the zoom and legend state charts.js keeps per chart id and scope: a scenario writes it as a click on the legend would. */
globalThis.__chartState = new Map();
const mod = await import(pathToFileURL(scratch + "/pages/query-store-history.js").href);
const util = await import(pathToFileURL(scratch + "/util.js").href);
const pv = await import(pathToFileURL(scratch + "/pages/plan-viewer.js").href);
const flush = () => new Promise((r) => setTimeout(r, 5));
const out = {};
const row = { database_name: "Orders", query_id: 42 };
const KEY = "srv-a|Orders|42|||"; // the panel's key for `row` (server|database|query id|plan id|execution type|replica role)
const history = (extra = {}) => ({
  database_name: "Orders", query_id: 42, effective_start: "2026-03-04T00:00:00.0000000Z", window_truncated: false, points_truncated: false,
  plans: [
    { plan_id: 7, execution_count: 40, avg_duration_ms: 175, total_duration_ms: 7000, avg_cpu_ms: 70, total_cpu_ms: 2800, first_execution_time: "2026-03-04T04:00:00", last_execution_time: "2026-03-04T06:00:00", is_forced_plan: true },
    { plan_id: 9, execution_count: 5, avg_duration_ms: 10, total_duration_ms: 50, avg_cpu_ms: 5, total_cpu_ms: 25, first_execution_time: null, last_execution_time: null, is_forced_plan: false },
  ],
  points: [
    { collection_time: "2026-03-04T05:00:00", plan_id: 7, execution_count: 10, avg_duration_ms: 100, avg_cpu_ms: 40 },
    { collection_time: "2026-03-04T06:00:00", plan_id: 9, execution_count: 5, avg_duration_ms: 10, avg_cpu_ms: 5 },
  ],
  ...extra,
});
const respond = (data) => { reply = { status: 200, body: JSON.stringify(data) }; };
const col = () => mod.queryStoreHistoryColumn("srv-a", 24);
const query = (i) => { const u = new URL(fetches[i], "http://viewer.test"); return { path: u.pathname, query: Object.fromEntries(u.searchParams) }; };
const tables = (cell) => cell.all((n) => n.tag === "table");

const scenarios = {
  async open() {
    respond(history());
    const cell = col().render(row);
    out.buttonBefore = cell.byText("History") !== null;
    cell.byText("History").click();
    out.loading = cell.textContent;
    await flush();
    Object.assign(out, query(0));
    out.fetches = fetches.length;
    const t = tables(cell)[0];
    out.dataRows = t.all((n) => n.tag === "tr").length - 1;
    out.rowTexts = t.all((n) => n.tag === "tr").slice(1).map((r) => r.textContent);
    const planButtons = cell.all((n) => n.tag === "button" && n.textContent === "Plan");
    out.planButtons = planButtons.length;
    out.observersOpen = liveObservers();
    planButtons[1].click();
    await flush();
    Object.assign(out, { plan: query(1) });
    out.chart = globalThis.__charts.map((c) => ({ id: c.id, scope: c.scope, series: c.spec.series.map((s) => s.key), points: c.spec.points.length, xKey: c.spec.xKey }));
    cell.byText("Hide plan").click();
    cell.byText("Hide history").click();
    out.closed = tables(cell).length === 0;
    out.observersClosed = liveObservers();
  },
  /* The Forced column's label for a force the store removed and for a state name with underscores. */
  async forcedLabels() {
    const plan = (id, extra) => ({ plan_id: id, execution_count: 1, avg_duration_ms: 1, total_duration_ms: 1, avg_cpu_ms: 1, total_cpu_ms: 1, first_execution_time: null, last_execution_time: null, ...extra });
    respond(history({ plans: [plan(7, { is_forced_plan: false, forced_state: "REMOVED" }), plan(9, { is_forced_plan: false, forced_state: "UNKNOWN_PLAN_NOT_COLLECTED" })], points: [] }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.rowTexts = tables(cell)[0].all((n) => n.tag === "tr").slice(1).map((r) => r.textContent);
  },
  /* #12805: the snapshot grid reads once for the open panel's window, a rebuild keeps its rows, and a failed read is not "no data". */
  async snapshots() {
    const plans = history().plans;
    plans[0].avg_logical_reads = 0.04;
    respond(history({ plans }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    respond({ database_name: "Orders", query_id: 42, truncated: false, snapshots: [
      { collection_time: "2026-03-04T06:00:00", plan_id: 7, execution_count: 20, avg_logical_reads: 0.04, avg_physical_reads: 0.04, avg_num_physical_reads: 0.04 },
      { collection_time: "2026-03-04T05:00:00", plan_id: 7, execution_count: 10 },
    ] });
    cell.byText("Show snapshots").click();
    await flush();
    out.query = query(1).query;
    out.rows = tables(cell)[1].all((n) => n.tag === "tr").length - 1;
    /* #13324: the average reads cells of the plan table and of the snapshot grid. */
    out.fractions = tables(cell).map((t) => t.all((n) => n.tag === "td" && n.textContent === "0.04").length);
    const rebuilt = col().render(row);
    await flush();
    out.fetches = fetches.length;
    out.rebuiltTables = tables(rebuilt).length;
    rebuilt.byText("Hide snapshots").click();
    out.hiddenTables = tables(rebuilt).length;
    reply = { status: 200, body: JSON.stringify({ status: "error", message: "The store read failed." }) };
    rebuilt.byText("Show snapshots").click();
    await flush();
    out.errors = rebuilt.all((n) => n.className === "strip error").map((n) => n.textContent);
    out.errorTables = tables(rebuilt).length;
  },
  async rebuild() {
    respond(history());
    const first = col().render(row);
    first.byText("History").click();
    await flush();
    const before = fetches.length;
    const second = col().render(row);
    out.open = second.byText("Hide history") !== null;
    out.showsTable = tables(second).length === 1;
    out.refetched = fetches.length - before;
  },
  async truncated() {
    respond(history({ window_truncated: true }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
  },
  async notTruncated() {
    respond(history());
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").length;
  },
  async empty() {
    reply = { status: 200, body: JSON.stringify({ status: "empty", message: "No Query Store history for query_id 42." }) };
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.text = cell.textContent;
    out.tables = tables(cell).length;
  },
  /* An empty answer over a window the store does not reach back to carries its note under hints (#5300): the panel shows it
     above the message. Hints that say the window was not cut show no note. */
  async emptyWithHints() {
    const hints = { effective_start: "2026-03-04T00:00:00.0000000Z", window_truncated: true, truncation_note: "The window reaches further back than the store holds, so the older part of it was not read." };
    reply = { status: 200, body: JSON.stringify({ status: "empty", message: "No Query Store history for query_id 42.", hints }) };
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
    out.empties = cell.all((n) => n.className === "strip empty").map((n) => n.textContent);
    out.tables = tables(cell).length;
  },
  async emptyWithUncutHints() {
    const hints = { effective_start: "2026-03-04T00:00:00.0000000Z", window_truncated: false, truncation_note: null };
    reply = { status: 200, body: JSON.stringify({ status: "empty", message: "No Query Store history for query_id 42.", hints }) };
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").length;
    out.text = cell.textContent;
  },
  async customRange() {
    respond(history());
    util.setActiveRange({ server: "srv-a", hours: 24, startMs: Date.parse("2026-03-04T02:00:00Z"), endMs: Date.parse("2026-03-04T06:00:00Z"), asOf: "2026-03-04T06:00:00.000Z" });
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    Object.assign(out, query(0));
  },
  /* #13751: custom ranges read as whole hours: one of 6 h 20 min, one of 6 h. */
  async widenedAfterAnswer() {
    respond(history());
    const noticesFor = async (hours, start) => {
      util.setActiveRange({ server: "srv-a", hours, startMs: Date.parse(start), endMs: Date.parse("2026-03-04T06:00:00Z"), asOf: "2026-03-04T06:00:00.000Z" });
      const cell = mod.queryStoreHistoryColumn("srv-a", hours).render({ ...row, query_id: hours });
      cell.byText("History").click();
      await flush();
      return cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
    };
    out.widened = await noticesFor(7, "2026-03-03T23:40:00Z");
    out.wholeHours = await noticesFor(6, "2026-03-04T00:00:00Z");
  },
  /* #13751: the reply's note about the range arrives with window_truncated false. */
  async rangeNote() {
    respond(history({ truncation_note: "The reply's own note about the range." }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
  },
  async windowChange() {
    respond(history());
    const first = col().render(row);
    first.byText("History").click();
    await flush();
    const before = fetches.length;
    const sameWindow = mod.queryStoreHistoryColumn("srv-a", 24).render(row);
    out.sameWindowRefetched = fetches.length - before;
    const wider = mod.queryStoreHistoryColumn("srv-a", 168).render(row);
    await flush();
    out.hoursRefetched = fetches.length - before;
    out.lastHours = query(fetches.length - 1).query.hours;
    out.stillOpen = wider.byText("Hide history") !== null && tables(wider).length === 1;
    util.setActiveRange({ server: "srv-a", hours: 168, startMs: 0, endMs: 1, asOf: "2026-03-04T06:00:00.000Z" });
    const ranged = mod.queryStoreHistoryColumn("srv-a", 168).render(row);
    await flush();
    out.rangeRefetched = fetches.length - before - 1;
    out.lastAsOf = query(fetches.length - 1).query.as_of;
  },
  /* The page throws a cell away (a grid rebuild, a tab switch) while the read is out. When the answer lands, the cell that
     left is not drawn into and leaves the redraw set, and the cell that replaced it is drawn. */
  async detachedCell() {
    respond(history());
    const gone = body.appendChild(col().render(row));
    gone.byText("History").click();
    body.removeChild(gone);
    const kept = body.appendChild(col().render(row));
    await flush();
    out.goneTables = tables(gone).length;
    out.keptTables = tables(kept).length;
    out.cells = mod.queryStoreHistoryViewCounts()[KEY];
  },
  /* #13120: a read is out while a refresh builds a second grid off the page. The answer must settle that grid, so the page's own
     swap (refreshUnit) puts it on the page, and its button must still work there. */
  async refreshWhileReading() {
    Object.defineProperty(FakeNode.prototype, "isConnected", { get() { let n = this; while (n.parent) n = n.parent; return n === body; }, set() {}, configurable: true });
    document.querySelectorAll = () => [];
    let watchers = [];
    globalThis.MutationObserver = class { constructor(cb) { this.cb = cb; } observe() { watchers.push(this); } disconnect() { watchers = watchers.filter((w) => w !== this); } };
    const { refreshUnit } = await import(pathToFileURL(scratch + "/refresh-in-place.js").href);
    const run = async (column, r, openText, hideText, answer, whileWaiting) => {
      let release;
      const gate = new Promise((done) => { release = done; });
      globalThis.fetch = async () => { await gate; return { status: 200, ok: true, text: async () => JSON.stringify(answer) }; };
      const build = () => { const panel = document.createElement("div"); panel.appendChild(column().render(r)); return panel; };
      const grid = body.appendChild(document.createElement("div"));
      const live = grid.appendChild(build());
      live.byText(openText).click();
      const fresh = build();
      const cell = fresh.firstChild;
      refreshUnit(grid, live, fresh);
      if (whileWaiting) whileWaiting();
      release();
      await flush();
      [...watchers].forEach((w) => w.cb());
      await flush();
      const landed = cell.isConnected;
      const loading = cell.all((n) => n.className === "strip loading").length;
      cell.byText(hideText)?.click();
      return { landed, loading, closes: cell.byText(openText) !== null };
    };
    const plan = (handle) => ({ sql_handle: handle, plan_xml: "<ShowPlanXML/>", truncated: false });
    const procedures = () => pv.procedurePlanColumn("srv-a");
    out.history = await run(col, row, "History", "Hide history", history());
    out.plan = await run(procedures, { sql_handle: "0x01" }, "Plan", "Hide plan", plan("0x01"));
    /* Top Queries starts its own build, off the page too, while the Top Procedures grid waits. */
    out.planBesideAnotherGrid = await run(procedures, { sql_handle: "0x02" }, "Plan", "Hide plan", plan("0x02"),
      () => pv.planColumn("srv-a").render({ query_hash: "0xAA", database_name: "Orders" }));
  },
  /* #13126: a metric pick and Show snapshots draw the History table again with new Plan cells. Each step lists the cells held for each plan
     button on the page, first for a history on the page, then for one whose grid still waits off it. */
  async replacedPlanCells() {
    FakeNode.newConnected = false;
    respond(history());
    const held = () => Object.values(pv.planViewerViewCounts()).join();
    const pick = (cell, value) => {
      const select = cell.all((n) => n.className === "qs-history-metric")[0];
      select.value = value;
      select.listeners.change.forEach((fn) => fn());
    };
    const cell = body.appendChild(col().render(row));
    cell.byText("History").click();
    await flush();
    out.opened = held();
    for (const metric of ["avg_rows", "avg_duration_ms", "execution_count"]) pick(cell, metric);
    out.afterPicks = held();
    respond({ database_name: "Orders", query_id: 42, truncated: false, snapshots: [{ collection_time: "2026-03-04T06:00:00", plan_id: 7, execution_count: 20 }] });
    cell.byText("Show snapshots").click();
    await flush();
    out.afterSnapshots = held();
    cell.byText("Hide history").click();
    out.afterClose = held();
    respond(history());
    const waiting = col().render(row);
    cell.byText("History").click();
    await flush();
    out.withOneWaiting = held();
    pick(cell, "avg_rows");
    out.waitingAfterPick = held();
    out.waitingTables = tables(waiting).length;
  },
  /* The last cell for a key goes: the key itself leaves the redraw map, not an empty set left behind. */
  async lastCellGone() {
    respond(history());
    const only = body.appendChild(col().render(row));
    only.byText("History").click();
    body.removeChild(only);
    await flush();
    out.goneTables = tables(only).length;
    out.keys = Object.keys(mod.queryStoreHistoryViewCounts());
  },
  /* The grid has a row per plan, execution type and replica role of a query, and History opens under the row clicked and no
     other row of the query. Closing one leaves the others as they were. */
  async twoRows() {
    respond(history());
    const c = col();
    const planA = { database_name: "Orders", query_id: 42, plan_id: 7, execution_type_desc: "Regular", replica_role: "PRIMARY" };
    const rows = [planA, { ...planA, plan_id: 9 }, { ...planA, execution_type_desc: "Aborted" }, { ...planA, replica_role: "SECONDARY" }];
    const cells = rows.map((r) => body.appendChild(c.render(r)));
    const shown = () => cells.map((x) => x.byText("Hide history") !== null && tables(x).length === 1);
    cells[0].byText("History").click();
    await flush();
    out.afterFirst = shown();
    out.fetchesAfterFirst = fetches.length;
    out.keysAfterFirst = mod.openQueryStoreHistoryKeys();
    cells[1].byText("History")?.click();
    await flush();
    out.afterSecond = shown();
    cells[0].byText("Hide history")?.click();
    out.afterHide = shown();
    out.keysAfterHide = mod.openQueryStoreHistoryKeys();
  },
  /* The Plan button in a History table opens its own cell: not the grid's Plan cell for that plan, and not the same plan's button
     in the History table under another grid row. */
  async planButtonScope() {
    respond(history());
    const c = col();
    const rowA = { database_name: "Orders", query_id: 42, plan_id: 7, execution_type_desc: "Regular", replica_role: null };
    const rowB = { ...rowA, plan_id: 9 };
    const cellA = body.appendChild(c.render(rowA));
    const cellB = body.appendChild(c.render(rowB));
    const gridPlan = body.appendChild(pv.queryStorePlanColumn("srv-a").render(rowA));
    cellA.byText("History").click();
    cellB.byText("History")?.click();
    await flush();
    const planButtons = (cell) => cell.all((n) => n.tag === "button" && n.textContent === "Plan");
    const openPlans = (cell) => cell.all((n) => n.tag === "button" && n.textContent === "Hide plan").length;
    const before = fetches.length;
    planButtons(cellA)[0].click();
    await flush();
    out.planReads = fetches.length - before;
    out.afterTableButton = { a: openPlans(cellA), b: openPlans(cellB), grid: openPlans(gridPlan) };
    gridPlan.byText("Plan")?.click();
    await flush();
    out.afterGridButton = { a: openPlans(cellA), b: openPlans(cellB), grid: openPlans(gridPlan) };
    planButtons(cellB)[0]?.click();
    await flush();
    out.afterOtherTableButton = { a: openPlans(cellA), b: openPlans(cellB), grid: openPlans(gridPlan) };
    out.planPanels = pv.openPlanKeys().length;
  },
  /* The page rebuilds the grid every minute and throws the old one away. A cell nobody clicked leaves the redraw set once its
     grid is gone, so the set holds about two builds' cells however many builds go by, whether the rows are the same each time or
     new each time. A cell of the build in progress is not on the page yet and stays in the set. */
  async rebuildsBounded() {
    FakeNode.newConnected = false;
    respond(history());
    const total = () => Object.values(mod.queryStoreHistoryViewCounts()).reduce((a, b) => a + b, 0);
    const rows = (build) => [1, 2, 3].map((i) => ({ database_name: "Orders", query_id: build * 10 + i, plan_id: i, execution_type_desc: "Regular", replica_role: null }));
    let page = [];
    out.sameRows = { during: [], after: [] };
    out.newRows = { during: [], after: [] };
    for (let build = 0; build < 12; build++) {
      const phase = build < 6 ? out.sameRows : out.newRows;
      const grid = col();
      const cells = rows(build < 6 ? 0 : build).map((r) => grid.render(r));
      phase.during.push(total());
      cells.forEach((x) => body.appendChild(x));
      page.forEach((x) => body.removeChild(x));
      page = cells;
      phase.after.push(total());
    }
    out.keys = Object.keys(mod.queryStoreHistoryViewCounts()).length;
  },
  /* Under a preset the chart's axis is the window the data was read for, not the clock at each redraw: a rebuild half an hour
     later draws the same axis from the same read, and a read for another window takes that window's axis. */
  async presetWindow() {
    const realNow = Date.now;
    let now = Date.parse("2026-03-04T06:00:00Z");
    Date.now = () => now;
    try {
      respond(history());
      const axis = () => { const spec = globalThis.__charts[globalThis.__charts.length - 1].spec; return { start: spec.windowStart, end: spec.windowEnd }; };
      body.appendChild(mod.queryStoreHistoryColumn("srv-a", 1).render(row)).byText("History").click();
      await flush();
      out.loaded = axis();
      now += 30 * 60000;
      const before = fetches.length;
      body.appendChild(mod.queryStoreHistoryColumn("srv-a", 1).render(row));
      out.rebuilt = axis();
      out.rebuiltRefetched = fetches.length - before;
      body.appendChild(mod.queryStoreHistoryColumn("srv-a", 6).render(row));
      await flush();
      out.widened = axis();
      out.widenedRefetched = fetches.length - before;
      /* #13341: the last interval, collected again five minutes after the window's end. */
      const late = history();
      late.points[1].collection_time = "2026-03-04T06:35:00";
      respond(late);
      body.appendChild(mod.queryStoreHistoryColumn("srv-a", 2).render(row));
      await flush();
      out.reached = axis();
    } finally {
      Date.now = realNow;
    }
  },
  /* Two rows of one query have a History panel each, and a chart's zoom and hidden series belong to the panel they were set in. */
  async panelCharts() {
    respond(history());
    const c = col();
    const rowA = { database_name: "Orders", query_id: 42, plan_id: 7, execution_type_desc: "Regular", replica_role: null };
    const rowB = { ...rowA, plan_id: 9 };
    body.appendChild(c.render(rowA)).byText("History").click();
    await flush();
    const chartA = globalThis.__charts[globalThis.__charts.length - 1];
    body.appendChild(c.render(rowB)).byText("History").click();
    await flush();
    const chartB = globalThis.__charts[globalThis.__charts.length - 1];
    out.ids = [chartA.id, chartB.id];
    globalThis.__chartState.set(chartA.id + "|" + chartA.scope, "hide:p7");
    const redrawn = () => globalThis.__charts[globalThis.__charts.length - 1];
    body.appendChild(c.render(rowA));
    out.hiddenInA = redrawn().hidden;
    body.appendChild(c.render(rowB));
    out.hiddenInB = redrawn().hidden;
  },
  async cutNotice() {
    respond(history({ points_truncated: true }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
  },
  /* #7920: two plans ran in the same snapshot. The chart gets one entry for that time carrying both plans' values, and a hover there
     names both in the tooltip: the real charts.js reads every series from the one entry nearest the pointer. */
  async twoPlansOneTime() {
    respond(history({ points: [
      { collection_time: "2026-03-04T05:00:00", plan_id: 7, execution_count: 10, avg_duration_ms: 100, avg_cpu_ms: 40 },
      { collection_time: "2026-03-04T05:00:00", plan_id: 9, execution_count: 5, avg_duration_ms: 10, avg_cpu_ms: 5 },
      { collection_time: "2026-03-04T06:00:00", plan_id: 7, execution_count: 12, avg_duration_ms: 120, avg_cpu_ms: 50 },
    ] }));
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    const spec = globalThis.__charts[globalThis.__charts.length - 1].spec;
    out.points = spec.points.length;
    out.atShared = spec.points.filter((p) => p.collection_time === "2026-03-04T05:00:00").map((p) => Object.keys(p).filter((k) => k !== "collection_time").sort());
    /* The shipped charts.js, over the panel's own spec, with the axis set to the fixture's hour so the first snapshot sits at the plot's left edge. */
    const charts = await import(pathToFileURL(root + "/charts.js").href);
    const host = charts.renderLineChart({ ...spec, windowStart: Date.parse("2026-03-04T05:00:00Z"), windowEnd: Date.parse("2026-03-04T06:00:00Z") });
    const overlay = host.all((n) => n.listeners.mousemove)[0];
    overlay.listeners.mousemove[0]({ clientX: 58, clientY: 100 });
    out.tooltip = Object.fromEntries(host.all((n) => n.className === "t-row").map((r) => [r.children[1].textContent, r.children[2].textContent]));
  },
  /* #13397: the Query Store grid with the History panel and its snapshots open under two queries. The first query's grids are sorted, then the
     page rebuilds. Then a cell of the outer grid is picked, and the first panel's plan table is clicked, copied from and sorted. */
  async nestedGrids() {
    const { VIZ } = await import(pathToFileURL(scratch + "/panels.js").href);
    const build = () => body.appendChild(VIZ.table({ rows: [row, { ...row, query_id: 43 }] }, { rowsKey: "rows", title: "Outer", columns: [{ key: "query_id", label: "Query ID" }, col()] }));
    const head = (t) => t.children[0].children[0].children;
    const at = (t, label) => head(t).findIndex((th) => th.textContent.startsWith(label));
    const executions = (t) => t.children[1].children.map((tr) => tr.children[at(t, "Executions")].textContent);
    let w = build();
    for (let i = 0; i < 2; i++) {
      respond(history());
      w.byText("History").click();
      await flush();
      respond({ database_name: "Orders", query_id: 42, truncated: false, snapshots: [
        { collection_time: "2026-03-04T06:00:00", plan_id: 7, execution_count: 20 }, { collection_time: "2026-03-04T05:00:00", plan_id: 7, execution_count: 10 } ] });
      w.byText("Show snapshots").click();
      await flush();
    }
    /* tables: the outer grid, then each query's plan table and snapshot grid. */
    out.before = tables(w).slice(1).map(executions);
    for (const i of [1, 2]) { const t = tables(w)[i]; head(t)[at(t, "Executions")].bubbleClick(); }
    w = build();
    out.after = tables(w).slice(1).map(executions);

    const copyCell = (i) => w.all((n) => n.tag === "button" && n.textContent === "Copy cell")[i];
    tables(w)[0].children[1].children[0].children[0].bubbleClick();
    const plans = tables(w)[1];
    plans.children[1].children[0].children[0].bubbleClick();
    copyCell(1).bubbleClick();
    await flush();
    copyCell(0).bubbleClick();
    await flush();
    head(plans)[at(plans, "Plan ID")].bubbleClick();
    copyCell(0).bubbleClick();
    await flush();
    out.copied = clip;
  },
  /* #13856: the service's own answers (stdin: { plans, snapshots, trend }) in the page's grids: "column text" for each number column. */
  async answers() {
    let text = "";
    for await (const chunk of process.stdin) text += chunk;
    const given = JSON.parse(text);
    respond(given.plans);
    const cell = col().render(row);
    cell.byText("History").click();
    await flush();
    respond(given.snapshots);
    cell.byText("Show snapshots").click();
    await flush();
    const cells = (t) => {
      const labels = t.children[0].children[0].children.map((th) => th.textContent.replace(/[^\w)]+$/, "").trim());
      return Object.fromEntries(t.children[1].children[0].children.map((td, i) => [labels[i], td.textContent]));
    };
    [out.plans, out.snapshots] = tables(cell).map(cells);
    const { QUERY_COLUMNS } = await import(pathToFileURL(scratch + "/pages/stats-history.js").href);
    out.trend = Object.fromEntries(QUERY_COLUMNS.map((c) => [c.label, util.applyFormat(c.format, given.trend.trend[0][c.key])]));
  },
  async noKey() {
    out.noDb = col().render({ query_id: 1 }).textContent;
    out.noId = col().render({ database_name: "Orders" }).textContent;
  },
  async flags() {
    const c = col();
    Object.assign(out, { key: c.key, sortable: c.sortable, filter: c.filter, csv: c.csv, copy: c.copy });
  },
};
await scenarios[process.argv[3]]();
console.log(JSON.stringify(out));
