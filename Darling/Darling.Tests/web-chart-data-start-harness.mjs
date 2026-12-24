/* Runs the web viewer's shipped charts.js (renderLineChart and applyChartZoom) with util.js's xStartMs / setChartDataStart against a
   stand-in DOM, and prints where the first and last plotted points land on the time axis as one line of JSON (#7386).
   WebChartDataStartBehaviourTests starts it as
       node web-chart-data-start-harness.mjs <path to wwwroot/js>
   A point's place is its fraction of the plot width: 0 is the left edge, 1 the right edge. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[process.argv.length - 1];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.listeners = {};
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() { return this.children[0] || null; }
  appendChild(child) { this.children.push(child); child.parentNode = this; return child; }
  insertBefore(child, before) { this.children.splice(this.children.indexOf(before), 0, child); child.parentNode = this; return child; }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    return child;
  }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
  addEventListener(type, listener) { (this.listeners[type] = this.listeners[type] || []).push(listener); }
  setPointerCapture() {}
  replaceChild(next, old) {
    const i = this.children.indexOf(old);
    if (i >= 0) this.children[i] = next;
    return old;
  }
  getBoundingClientRect() {
    if (this.tag === "svg" && this.attrs.width) return { left: 0, top: 0, width: Number(this.attrs.width), height: Number(this.attrs.height) };
    return { left: 0, top: 0, width: 1000, height: 300 };
  }
  set textContent(value) { this.children = []; this.text = String(value); }
  get textContent() { return (this.text || "") + this.children.map((c) => c.textContent).join(""); }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
};
globalThis.location = { hash: "#/server/A/cpu" };

/* While globalThis.__plotW is set, a watched plot box reports that width as the chart is built, as the browser does once it has laid it out. */
globalThis.ResizeObserver = class {
  constructor(cb) { this.cb = cb; }
  observe(target) {
    if (!globalThis.__plotW) return;
    target.isConnected = true;
    this.cb([{ contentRect: { width: globalThis.__plotW, height: 300 } }]);
  }
  disconnect() {}
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "chart-data-start-"));
let charts;
let util;
let panels;
let shared;
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  charts = await import(pathToFileURL(path.join(scratch, "charts.js")).href);
  util = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  panels = await import(pathToFileURL(path.join(scratch, "panels.js")).href);
  shared = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs", "shared.js")).href);
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const find = (node, pred, out = []) => {
  if (pred(node)) out.push(node);
  node.children.forEach((c) => find(c, pred, out));
  return out;
};

const HOUR = 3600000;
const MIN = 60000;
const END = Date.UTC(2026, 10, 3, 12, 0, 0);
const iso = (ms) => new Date(ms).toISOString().slice(0, 19);

/* A line of one point every 15 minutes from `fromMs` to END. */
const rowsFrom = (fromMs) => {
  const rows = [];
  for (let t = fromMs; t <= END; t += 15 * MIN) rows.push({ t: iso(t), v: ((t - fromMs) / MIN) % 90 });
  return rows;
};
const specFor = (rows, extra = {}) => ({
  points: rows,
  xKey: "t",
  series: [{ key: "v", label: "v", color: "#fff" }],
  windowStart: END - 24 * HOUR,
  windowEnd: END,
  ...extra,
});

/* The plot's inner width is the drawn width less the margins (l=58, r=16). */
const PLOT_L = 58;
const xs = (host, width) => {
  const line = find(host, (n) => n.tag === "polyline" && String(n.attrs.class).includes("series-line"))[0];
  if (!line) return null;
  const px = line.attrs.points.split(" ").map((p) => Number(p.split(",")[0]));
  const plotW = width - PLOT_L - 16;
  return { first: (px[0] - PLOT_L) / plotW, last: (px[px.length - 1] - PLOT_L) / plotW, count: px.length };
};
const draw = (spec, width = 1000) => {
  globalThis.__plotW = width === 1000 ? null : width;
  try {
    return xs(charts.renderLineChart(spec), width);
  } finally {
    globalThis.__plotW = null;
  }
};

const out = {};
const lateRows = rowsFrom(END - 3 * HOUR);

// 1. the xStartMs twin: the later of the picked start and the data start, with the floor, the run-in and the 30 minute shortest span
const S = END - 24 * HOUR;
out.pure = {
  late: (util.xStartMs(S, END, END - 3 * HOUR) - S) / MIN,
  older: util.xStartMs(S, END, S - HOUR) === S,
  none: util.xStartMs(S, END, null) === S,
  atEnd: util.xStartMs(S, END, END) === S,
  aMinuteAgo: util.xStartMs(S, END, END - MIN) === S,
};

// 2. no claim from the server: the picked window, as before (data in the right eighth)
util.setChartDataStart(null);
out.noClaim = draw(specFor(lateRows));

// 3. data that begins three hours ago under a 24 hour window: the line starts at the left edge, at 1000 and at 500 px
util.setChartDataStart(END - 3 * HOUR);
out.late = draw(specFor(lateRows));
out.lateNarrow = draw(specFor(lateRows), 500);

// 4. a server with data for the whole range draws as it did without a claim
const fullRows = rowsFrom(S);
util.setChartDataStart(S);
const fullWith = draw(specFor(fullRows));
util.setChartDataStart(null);
out.fullSame = JSON.stringify(fullWith) === JSON.stringify(draw(specFor(fullRows)));
out.fullFirst = fullWith.first;

// 5. a point older than the server's data start (another relation with its own retention) is plotted, not clipped off the left edge
util.setChartDataStart(END - 3 * HOUR);
out.olderPoint = draw(specFor(rowsFrom(END - 10 * HOUR)));

// 6. a zoomed window is exact: the chart over [4 h ago, 1 h ago] puts a point 3 h ago a third of the way in, not at the edge
const zoomRows = rowsFrom(END - 3 * HOUR);
const zoom = { scope: null, from: END - 4 * HOUR, to: END - 1 * HOUR };
const applied = charts.applyChartZoom(specFor(zoomRows), zoom);
out.zoomApplied = { exact: applied.spec.windowExact === true, zoomed: applied.zoomed };
out.zoomed = draw(applied.spec);

// 7. a zoom's window start with the claim withdrawn is the same exact window (the zoomed chart does not depend on the claim)
util.setChartDataStart(null);
out.zoomedNoClaim = draw(applied.spec);

// 8. another page: the claim is dropped, so a chart there keeps the picked window
util.setChartDataStart(END - 3 * HOUR);
util.setChartDataStart(null);
out.dropped = draw(specFor(lateRows));

// 9. #13035: a bucket that starts before a 24 minute window and reaches into it is drawn at the left edge, and its tooltip names its own time.
// With a later point the line starts at that edge. A zoomed chart keeps the neighbour outside the plot.
const winFrom = END - 24 * MIN;
const early = { t: iso(END - 29 * MIN), v: 5 };
const reach = (rows, extra) => {
  const host = charts.renderLineChart(specFor(rows, { windowStart: winFrom, ...extra }));
  const dots = find(host, (n) => n.tag === "circle" && n.attrs.class !== "hover-dot").map((n) => (Number(n.attrs.cx) - PLOT_L) / (1000 - PLOT_L - 16));
  const overlay = find(host, (n) => n.tag === "rect" && n.listeners.mousemove)[0];
  overlay.listeners.mousemove.forEach((fn) => fn({ clientX: PLOT_L + 5, clientY: 50 }));
  const time = find(host, (n) => n.className === "t-time")[0];
  return { dots, line: xs(host, 1000), time: time ? time.textContent : null };
};
out.reachesIn = reach([early]);
out.reachesInLine = reach([early, { t: iso(END - 12 * MIN), v: 7 }], { bucketMs: HOUR });
out.reachesInZoomed = reach([early, { t: iso(END - 12 * MIN), v: 7 }], { bucketMs: HOUR, windowExact: true });
out.reachesInTime = new Date(END - 29 * MIN).toLocaleString();
// Stacked bars of 5 minute buckets in a 121 minute window, with and without the bucket that starts 4 minutes before it.
const bars = (from) => {
  const rows = [];
  for (let m = from; m > 0; m -= 5) rows.push({ t: iso(END - m * MIN), v: 5 });
  const host = charts.renderLineChart(specFor(rows, { windowStart: END - 121 * MIN, mode: "stacked-bar" }));
  return find(host, (n) => n.attrs.class === "series-bar").map((n) => ({ x: Number(n.attrs.x), width: Number(n.attrs.width) }));
};
out.barsReachIn = bars(125);
out.barsReachInLate = bars(122);
out.barsInside = bars(120);

// 10. #13022: the window note of shipped line panels over a reply that starts three hours back in a 24 hour range (each entry: the notes drawn)
const NOW = Date.now();
const START = NOW - 3 * HOUR;
const noteReply = (extra) => {
  const rows = [];
  for (let t = START; t <= NOW; t += 15 * MIN) rows.push({ t: iso(t), v: 5, w: 6 });
  return { rows, window_truncated: true, effective_start: iso(START), ...extra };
};
const web = noteReply({
  truncation_note: "partial window: this panel's data starts at (UTC)",
  data_start_utc: iso(START) + "Z", window_start_utc: iso(NOW - 24 * HOUR) + "Z", window_end_utc: iso(NOW) + "Z",
});
/* A SQL Server trend's own note, as DarlingMcpWindowNotice.Build writes it. */
const tool = noteReply({ truncation_note: "The window reaches further back than this server's raw cpu_utilization_stats retains (or this server has been monitored for less time than that), so the older part of it was not read." });
let reply = web;
/* The panels notesOf drew last: the notes on screen now, a click on the zoom's reset, and a drag over the first chart. */
let shown;
let resetZoom;
let brush;
globalThis.fetch = async () => ({ status: 200, ok: true, text: async () => JSON.stringify(reply) });
const line = (key, extra = {}) => ({ title: "Line " + key, viz: "line", rowsKey: "rows", xKey: "t", series: [{ key, label: key }], emptyText: "None.", ...extra });
const READ = "get_cpu_utilization";
const PARAMS = { server: "A", hours: 24 };
const notesOf = async (body, claim, build) => {
  reply = body;
  util.setChartDataStart(claim);
  const nodes = [build()].flat();
  for (let i = 0; i < 200 && nodes.some((n) => find(n, (x) => /loading/.test(x.className)).length); i++) await new Promise((r) => setImmediate(r));
  if (nodes.some((n) => !find(n, (x) => x.tag === "svg").length)) throw new Error("a panel drew no chart");
  shown = () => nodes.flatMap((n) => find(n, (x) => /^strip notice/.test(x.className) && x.style.display !== "none")).map((n) => n.textContent);
  resetZoom = () => nodes.flatMap((n) => find(n, (x) => x.attrs["aria-label"] === "Reset zoom"))[0].listeners.click[0]();
  brush = () => {
    const overlay = find(nodes[0], (x) => x.listeners.pointerdown)[0];
    const at = (clientX) => ({ clientX, clientY: 100, button: 0, pointerId: 1, pointerType: "mouse", target: overlay, preventDefault() {}, stopPropagation() {} });
    overlay.listeners.pointerdown[0](at(400));
    overlay.listeners.pointermove.forEach((f) => f(at(700)));
    overlay.listeners.pointerup.forEach((f) => f(at(700)));
  };
  return shown();
};
const panel = (extra) => () => panels.renderPanel({ ...line("v", extra), read: READ, params: PARAMS });
const pair = () => shared.fanout(READ, PARAMS, [line("v"), line("w")]);
out.notes = {
  start: util.localTime(iso(START)),
  trimmed: await notesOf(web, START, panel()),
  tool: await notesOf(tool, START, panel()),
  whole: await notesOf(web, null, panel()),
  olderServer: await notesOf(web, NOW - 48 * HOUR, panel()),
  optedOut: await notesOf(web, START, panel({ windowNote: false })),
  pair: await notesOf(web, START, pair),
  pairWhole: await notesOf(web, null, pair),
};
const zoomKey = ["Line v", READ, "t", "v"].join("|");
charts.setChartZoom(zoomKey, charts.chartZoomScope(24), NOW - 2 * HOUR, NOW - HOUR);
out.notes.zoomed = await notesOf(web, START, panel());
out.notes.zoomHeld = charts.getChartZoom(zoomKey, charts.chartZoomScope(24)) !== null;
out.notes.pairFirstZoomed = await notesOf(web, START, pair);
resetZoom();
out.notes.pairReset = shown();
charts.setChartZoom(zoomKey, charts.chartZoomScope(24), NOW - 2 * HOUR, NOW - HOUR);
await notesOf(web, START, panel());
resetZoom();
out.notes.reset = shown();
brush();
out.notes.brushHeld = charts.getChartZoom(zoomKey, charts.chartZoomScope(24)) !== null;
out.notes.brushed = shown();
resetZoom();
out.notes.resetAgain = shown();
/* The wrapper of a chart with a line under it (`noteKind`) redraws the same way. */
charts.setChartZoom(zoomKey, charts.chartZoomScope(24), NOW - 2 * HOUR, NOW - HOUR);
out.notes.underZoomed = await notesOf(noteReply({ bucket: "5-minute", bucket_minutes: 5 }), START, panel({ noteKind: "level" }));
resetZoom();
out.notes.underReset = shown();
/* A duration trend's reply (TrendDisclosure.WriteTo) has the start and no note, and one with no usable start has nothing to say. */
out.notes.noNote = await notesOf(noteReply({}), START, panel());
out.notes.noNotePair = await notesOf(noteReply({}), START, pair);
out.notes.noStart = await notesOf(noteReply({ effective_start: null }), START, panel());
out.notes.startAtWindow = await notesOf(noteReply({ effective_start: iso(NOW - 25 * HOUR) }), START, panel());
/* The later of two starts: the first plotted point is older than the start the reply names. */
out.notes.laterStart = await notesOf({ ...tool, effective_start: iso(NOW - HOUR) }, START, panel());

console.log(JSON.stringify(out));
