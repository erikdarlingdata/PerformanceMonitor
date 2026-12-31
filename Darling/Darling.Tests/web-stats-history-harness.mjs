/* #6303: runs the shipped stats-history.js (the Top Queries and Top Procedures History button) with util.js on a small
   fake DOM and prints what a scenario did as one line of JSON. StatsHistoryBehaviourTests starts it as
       node web-stats-history-harness.mjs <path to the js folder> <scenario>
   Only the DOM, fetch, the clipboard and the download plumbing are stand-ins. */
import { pathToFileURL } from "node:url";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/* isConnected is a plain flag here: true for a node that was built or put under a parent, false once removeChild took it
   out (the page throwing a cell away). */
class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; this.style = {}; this.isConnected = FakeNode.newConnected; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); c.isConnected = true; return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; c.isConnected = false; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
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
globalThis.document = { body, createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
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
  return { status: reply.status, ok: reply.status < 400, url: new URL(String(url), "http://viewer.test").href, text: async () => reply.body };
};

/* ResizeObserver stand-in that counts the observers still connected (plan-row.js: a closed panel must leave none). */
const observers = [];
globalThis.ResizeObserver = class { constructor() { this.live = true; observers.push(this); } observe() {} disconnect() { this.live = false; } };
const liveObservers = () => observers.filter((o) => o.live).length;

const root = process.argv[2];
/* charts.js draws SVG, which the stand-in DOM cannot: copy the page scripts and replace it with a recorder, so the
   harness sees exactly the spec the panel hands the chart. */
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "stats-history-"));
fs.cpSync(root, scratch, { recursive: true });
fs.writeFileSync(path.join(scratch, "charts.js"),
  'export const SERIES_COLORS = ["#2eaef1", "#4dd0e1"];\n' +
  'export const chartZoomScope = (h) => "scope|" + h;\n' +
  'export function zoomableLineChart(spec, id, scope) { globalThis.__charts.push({ spec, id, scope, hidden: globalThis.__chartState.get(id + "|" + scope) ?? null }); const d = document.createElement("div"); d.className = "zoomable-chart"; return d; }\n');
globalThis.__charts = [];
/* Stands for the zoom and legend state charts.js keeps per chart id and scope: a scenario writes it as a click on the legend would. */
globalThis.__chartState = new Map();
const mod = await import(pathToFileURL(scratch + "/pages/stats-history.js").href);
const flush = () => new Promise((r) => setTimeout(r, 5));
const out = {};
const respond = (data) => { reply = { status: 200, body: JSON.stringify(data) }; };
const query = (i) => { const u = new URL(fetches[i], "http://viewer.test"); return { path: u.pathname, query: Object.fromEntries(u.searchParams) }; };
const chartsNow = () => globalThis.__charts.map((c) => ({ id: c.id, series: c.spec.series.map((s) => s.key), xKey: c.spec.xKey, points: c.spec.points }));
const procRow = { database_name: "Orders", full_name: "dbo.usp_Ship" };
const queryRow = { database_name: "Orders", query_hash: "0xABC" };
const procTrend = () => ({
  server: "srv-a", hours_back: 24, database_name: "Orders", procedure_name: "dbo.usp_Ship", window_truncated: false,
  trend: [
    { time: "2026-03-04T05:00:00Z", elapsed_ms_per_second: 200, executions_per_second: 4, avg_cpu_ms: 12.5 },
    { time: "2026-03-04T06:00:00Z", elapsed_ms_per_second: null, executions_per_second: null, avg_cpu_ms: null },
    { time: "2026-03-04T07:00:00Z", elapsed_ms_per_second: 10, executions_per_second: 0 },
  ],
});

const scenarios = {
  async procOpen() {
    respond(procTrend());
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    out.buttonBefore = cell.byText("History") !== null;
    cell.byText("History").click();
    out.loading = cell.textContent;
    await flush();
    Object.assign(out, query(0));
    out.fetches = fetches.length;
    out.chart = chartsNow();
    const select = cell.all((n) => n.tag === "select")[0];
    out.options = select.all((n) => n.tag === "option").map((o) => o.textContent);
    select.value = "executions_per_second";
    select.listeners.change[0]();
    out.afterPick = chartsNow().slice(-1)[0];
    out.fetchesAfterPick = fetches.length;
    cell.byText("Hide history").click();
    out.closed = cell.all((n) => n.tag === "select").length === 0;
  },
  async queryOpen() {
    respond({ hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40, avg_elapsed_ms: 100 }] });
    const cell = mod.statsHistoryColumn("queries", "srv-a", 24).render(queryRow);
    cell.byText("History").click();
    await flush();
    Object.assign(out, query(0));
    out.chart = chartsNow();
    const select = cell.all((n) => n.tag === "select")[0];
    out.options = select.all((n) => n.tag === "option").map((o) => o.textContent);
    select.value = "execution_count";
    select.listeners.change[0]();
    out.afterPick = chartsNow().at(-1);
    out.redrawnValue = cell.all((n) => n.tag === "select")[0].value;
    out.fetches = fetches.length;
  },
  /* #7586: a page with its own Query picker passes pickRow: the History button hands the row to it, reads nothing and opens no panel. */
  async pickerRoute() {
    respond({ hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40, avg_elapsed_ms: 100 }] });
    const picked = [];
    const cell = mod.statsHistoryColumn("queries", "srv-a", 24, (row) => picked.push(row)).render(queryRow);
    cell.byText("History").click();
    await flush();
    out.picked = picked;
    out.fetches = fetches.length;
    out.charts = chartsNow().length;
    out.hideButton = cell.byText("Hide history") !== null;
    out.panels = cell.all((n) => String(n.className).includes("stats-history")).length;
    const dash = mod.statsHistoryColumn("queries", "srv-a", 24, () => {}).render({ database_name: "Orders" });
    out.noHashStillDash = dash.textContent;
  },
  /* #7586: the per-query history chart prints durations in the grid's format, from the largest tick, with no ms caption. */
  async queryAxis() {
    respond({ hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 33700, avg_elapsed_ms: 31000 }] });
    mod.statsHistoryColumn("queries", "srv-a", 24).render(queryRow).byText("History").click();
    await flush();
    const spec = globalThis.__charts[0].spec;
    const util = await import(pathToFileURL(scratch + "/util.js").href);
    const ticks = [0, 10000, 20000, 30000, 40000];
    out.axisUnit = spec.unit ?? null;
    out.sizeUnit = spec.sizeUnit;
    out.labels = ticks.map((t) => spec.formatValue(t, { step: 10000, axisMax: 40000 }));
    out.perAtTop = util.sizeAxisPer(spec.sizeUnit, 40000);
    out.tooltip = spec.formatValue(33700);
  },
  async rebuild() {
    respond(procTrend());
    mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow).byText("History").click();
    await flush();
    const before = fetches.length;
    const second = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    out.open = second.byText("Hide history") !== null;
    out.refetched = fetches.length - before;
    mod.statsHistoryColumn("procedures", "srv-a", 48).render(procRow);
    await flush();
    out.refetchedForNewWindow = fetches.length - before;
  },
  async empty() {
    reply = { status: 200, body: JSON.stringify({ status: "empty", message: "No stored-procedure samples in the window." }) };
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    cell.byText("History").click();
    await flush();
    out.empty = cell.all((n) => n.className === "strip empty").map((n) => n.textContent);
    out.charts = chartsNow().length;
  },
  async noKey() {
    const p = mod.statsHistoryColumn("procedures", "srv-a", 24);
    const q = mod.statsHistoryColumn("queries", "srv-a", 24);
    out.noName = p.render({ database_name: "Orders" }).textContent;
    out.noDb = p.render({ full_name: "dbo.usp_Ship" }).textContent;
    out.noHash = q.render({ database_name: "Orders" }).textContent;
  },
  /* #6359: the panel's notice states the bucket width and carries none of the read's MCP parameter advice. */
  async mcpAdviceNote() {
    const advice = "Each point summarizes the collections in one 1-hour bucket. The automatic width gives about 24 points; pass bucket_minutes (1-1440) for another width, or narrow hours_back for finer points.";
    respond({ ...procTrend(), bucket: "1 hour", bucket_minutes: 60, aggregate_note: advice });
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    cell.byText("History").click();
    await flush();
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
    out.queryNotices = await (async () => {
      respond({ hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40 }], bucket: "per-collection", bucket_minutes: null, aggregate_note: advice });
      const q = mod.statsHistoryColumn("queries", "srv-a", 24).render(queryRow);
      q.byText("History").click();
      await flush();
      return q.all((n) => n.className === "strip notice").map((n) => n.textContent);
    })();
    const util = await import(pathToFileURL(scratch + "/util.js").href);
    out.widths = [util.bucketWidthText?.({ bucket_minutes: 1 }), util.bucketWidthText?.({ bucket_minutes: 10 }), util.bucketWidthText?.({ bucket_minutes: 60 }), util.bucketWidthText?.({ bucket_minutes: 360 }), util.bucketWidthText?.({ bucket_minutes: 1440 }), util.bucketWidthText?.({ bucket: "per-collection", bucket_minutes: null }), util.bucketWidthText?.({})];
  },
  /* #6359, #8801: a read served from the hourly rollup alone trails the clock, and the panel says so from the read's own `source` field.
     A query's history reads the newest hours from the raw rows, so it carries no such sentence on either tier. */
  async hourlyTierTrail() {
    const notices = async (kind, row, payload) => {
      respond(payload);
      const cell = mod.statsHistoryColumn(kind, "srv-a", 24).render(row);
      cell.byText("History").click();
      await flush();
      return cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
    };
    out.hourly = await notices("procedures", procRow, { ...procTrend(), bucket: "1 hour", bucket_minutes: 60, source: "hourly" });
    out.raw = await notices("queries", queryRow, { hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40 }], bucket: "5 minutes", bucket_minutes: 5, source: "raw" });
    out.hourlyQuery = await notices("queries", { database_name: "Orders", query_hash: "0xDEF" }, { hours_back: 168, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40 }], bucket: "1 hour", bucket_minutes: 60, source: "hourly" });
  },
  /* #6359: "Past 5 minutes" is read over the whole hour the grid ranked over. The row's History must not be cut to the 5 minutes. */
  async fiveMinuteRange() {
    const util = await import(pathToFileURL(scratch + "/util.js").href);
    const endMs = Date.parse("2026-03-04T08:00:00Z");
    util.setActiveRange({ server: "srv-a", hours: 1, startMs: endMs - 5 * 60000, endMs, asOf: "2026-03-04T08:00:00Z" });
    /* Points 40 and 20 minutes before the end: inside the hour the grid ranked over, outside the 5 minutes picked. */
    respond({
      ...procTrend(), hours_back: 1,
      trend: [
        { time: "2026-03-04T07:20:00Z", elapsed_ms_per_second: 200, executions_per_second: 4, avg_cpu_ms: 12.5 },
        { time: "2026-03-04T07:40:00Z", elapsed_ms_per_second: 100, executions_per_second: 2, avg_cpu_ms: 9 },
      ],
    });
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 1).render(procRow);
    cell.byText("History").click();
    await flush();
    Object.assign(out, query(0));
    out.empty = cell.all((n) => n.className === "strip empty").map((n) => n.textContent);
    out.points = chartsNow().slice(-1)[0]?.points.length ?? 0;
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
    /* A range of whole hours is the same window as the grid's: no note. */
    util.setActiveRange({ server: "srv-a", hours: 1, startMs: endMs - 3600000, endMs, asOf: "2026-03-04T08:00:00Z" });
    out.wholeHourNote = (util.widenedWindowNote?.(1) ?? null);
    util.setActiveRange(null);
    out.presetNote = (util.widenedWindowNote?.(1) ?? null);
  },
  /* #7416 item 21: the History panel names a cause for a late first point only when the read says the start is older than the tier keeps. */
  async headNote() {
    const notices = async (kind, row, payload) => {
      respond(payload);
      const cell = mod.statsHistoryColumn(kind, "srv-a", 24).render(row);
      cell.byText("History").click();
      await flush();
      return cell.all((n) => n.className === "strip notice").map((n) => n.textContent + (n.attrs.title ? " | " + n.attrs.title : ""));
    };
    const proc = { ...procTrend(), window_truncated: true, effective_hours_back: 4.9 };
    const qry = { hours_back: 24, window_truncated: true, effective_hours_back: 4.9, trend: [{ collection_time: "2026-03-04T05:00:00", avg_cpu_ms: 40, avg_elapsed_ms: 100 }] };
    const old = { start_older_than_tier: true, tier_keeps_days: 4, hours_back: 168, effective_hours_back: 90 };
    out.lateProcedure = await notices("procedures", procRow, { ...proc, start_older_than_tier: false, tier_keeps_days: 4 });
    out.oldProcedure = await notices("procedures", { ...procRow, full_name: "dbo.usp_Ship2" }, { ...proc, ...old });
    out.lateQuery = await notices("queries", queryRow, { ...qry, start_older_than_tier: false, tier_keeps_days: 90 });
    out.oldQuery = await notices("queries", { ...queryRow, query_hash: "0xDEF" }, { ...qry, ...old, tier_keeps_days: 90 });
    out.oldQueryNoDays = await notices("queries", { ...queryRow, query_hash: "0x123" }, { ...qry, ...old, tier_keeps_days: null });
  },
  /* #13397: two rows' panels under one grid. The first one's table is sorted, then both are drawn again. */
  async ownGridState() {
    const cases = {
      queries: [queryRow, { ...queryRow, query_hash: "0xDEF" }, "Exec Delta", { hours_back: 24, trend: [{ collection_time: "2026-03-04T05:00:00", execution_count: 20 }, { collection_time: "2026-03-04T06:00:00", execution_count: 10 }] }],
      procedures: [procRow, { ...procRow, full_name: "dbo.usp_Ship2" }, "Executions (per second)", { ...procTrend(), trend: [{ time: "2026-03-04T05:00:00Z", executions_per_second: 20 }, { time: "2026-03-04T06:00:00Z", executions_per_second: 10 }] }],
    };
    for (const [kind, [a, b, label, trend]] of Object.entries(cases)) {
      respond(trend);
      const c = mod.statsHistoryColumn(kind, "srv-a", 24);
      const table = (cell) => cell.all((n) => n.tag === "table")[0];
      const at = (t) => t.children[0].children[0].children.findIndex((th) => th.textContent.startsWith(label));
      const values = (t) => t.children[1].children.map((tr) => parseFloat(tr.children[at(t)].textContent));
      const cells = [a, b].map((r) => c.render(r));
      for (const cell of cells) { cell.byText("History").click(); await flush(); }
      const before = cells.map((cell) => values(table(cell)));
      const first = table(cells[0]);
      first.children[0].children[0].children[at(first)].click();
      out[kind] = { before, after: [a, b].map((r) => values(table(c.render(r)))) };
    }
  },
  async points() {
    out.points = mod.procedurePoints(procTrend().trend);
    out.none = mod.procedurePoints(null);
  },
  /* #7945: a failed read whose answer carries no sentence of its own names the path it asked for. */
  async failedReadNamesPath() {
    reply = { status: 500, body: "" };
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    cell.byText("History").click();
    await flush();
    out.error = cell.all((n) => n.className === "strip error").map((n) => n.textContent);
  },
  /* #7933: the rate measures' formatter as a tooltip calls it (the value alone) and as an axis tick calls it (with the tick step). */
  async tooltipRates() {
    respond(procTrend());
    const cell = mod.statsHistoryColumn("procedures", "srv-a", 24).render(procRow);
    cell.byText("History").click();
    await flush();
    const select = cell.all((n) => n.tag === "select")[0];
    const formatterFor = (metric) => {
      select.value = metric;
      select.listeners.change[0]();
      return globalThis.__charts.slice(-1)[0].spec.formatValue;
    };
    const msPerSecond = formatterFor("elapsed_ms_per_second");
    out.msPerSecond = {
      tooltip: [msPerSecond(0.17), msPerSecond(0), msPerSecond(200)],
      ticks: [0, 0.2, 0.4].map((t) => msPerSecond(t, { step: 0.2, axisMax: 0.4 })),
    };
    const perSecond = formatterFor("executions_per_second");
    out.perSecond = {
      tooltip: [perSecond(0.00028), perSecond(0), perSecond(4)],
      ticks: [0, 0.2, 0.4].map((t) => perSecond(t, { step: 0.2, axisMax: 0.4 })),
    };
  },
};
await scenarios[process.argv[3]]();
console.log(JSON.stringify(out));
