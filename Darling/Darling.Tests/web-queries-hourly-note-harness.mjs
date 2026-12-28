/* Runs the Queries tab's three hourly-rollup trend charts on the web viewer (#8927): pages/server-tabs.js (fanout and linePanel),
   panels.js (the line chart) and util.js (chartNote), with a stand-in DOM and a stub fetch that answers get_query_duration_trend and
   get_procedure_duration_trend with the scenario's `source`. It prints, for every panel on the Queries tab, the metric-note lines drawn.
   WebQueriesHourlyNoteBehaviourTests starts it as
       node web-queries-hourly-note-harness.mjs <path to wwwroot/js> <source> [qs-hourly | qs-partial | qs-partial-unrated | qs-partial-newest | qs-rings | qs-rings-no-note]
   The whole js tree is copied into a scratch folder first, then charts.js is replaced, except for the `qs-rings` replies, which draw the real chart. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];
const source = process.argv[3];
const rings = String(process.argv[4]).startsWith("qs-rings");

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
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
    child.parentNode = this;
    this.children.push(child);
    return child;
  }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    return child;
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener(type, listener) {
    (this.listeners[type] = this.listeners[type] || []).push(listener);
  }
  closest() {
    return null;
  }
  get offsetWidth() {
    return 0;
  }
  getBoundingClientRect() {
    return { left: 0, top: 0, width: 1000, height: 300 };
  }
  set textContent(value) {
    this.children = [];
    this.text = String(value);
  }
  get textContent() {
    return (this.text || "") + this.children.map((c) => c.textContent).join("");
  }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
};
globalThis.location = { hash: "#/server/SRV1" };

const rejections = [];
process.on("unhandledRejection", (e) => rejections.push(String(e && e.stack ? e.stack : e)));


const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "queries-hourly-note-"));
let util;
let panels;
let tabs;
try {
  /* The whole js tree (js/, js/pages/ and every subdirectory) is copied rather than a hand-kept list (#5279); every stand-in
     below is written AFTER the copy, so it still replaces the real file. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  if (!rings) fs.writeFileSync(
    path.join(scratch, "charts.js"),
    "export const SERIES_COLORS = ['#111', '#222', '#333', '#444', '#555', '#666'];\n" +
      "export const CATEGORICAL_COLORS = SERIES_COLORS;\n" +
      "export function normalizeColor(color) { return color; }\n" +
      "export function renderLineChart() { return document.createElement('div'); }\n" +
      "export function zoomableLineChart(spec) { (globalThis.__charts = globalThis.__charts || []).push({ title: spec.title, labels: (spec.series || []).map((x) => x.label), unit: spec.unit, tick: spec.formatValue(1362, { step: 200 }), smallTick: spec.formatValue(0.4, { step: 0.2 }), tooltip: spec.formatValue(1362), points: (spec.points || []).length }); return document.createElement('div'); }\n" +
      "export function chartZoomScope() { return ''; }\n"
  );
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  util = await load("util.js");
  panels = await load("panels.js");
  tabs = await load(path.join("pages", "server-tabs.js"));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}


const hasClass = (node, name) => String(node.className).split(" ").includes(name);
const walk = (node, visit) => {
  visit(node);
  for (const c of node.children) walk(c, visit);
};
const settle = async () => {
  for (let i = 0; i < 200; i++) await new Promise((r) => setImmediate(r));
};

/* Moves the pointer over the whole chart. `tooltipRows` is the number of tooltip lines under the time for each point, left to right, and
   `ringed` holds the positions in that order of the points with a ring. */
const ringsOf = (panel) => {
  const all = (pick) => {
    const nodes = [];
    walk(panel, (n) => { if (pick(n)) nodes.push(n); });
    return nodes;
  };
  const svgClass = (name) => all((n) => n.attrs.class === name);
  const overlay = all((n) => n.listeners.mousemove)[0];
  const rowsAt = new Map();
  for (let x = 0; x <= 1000; x++) {
    overlay.listeners.mousemove.forEach((move) => move({ clientX: x, clientY: 100 }));
    const at = svgClass("hover-line")[0].attrs.x1;
    if (at != null) rowsAt.set(Number(at), all((n) => hasClass(n, "t-row")).length);
  }
  const xs = [...rowsAt.keys()].sort((a, b) => a - b);
  return { tooltipRows: xs.map((x) => rowsAt.get(x)), ringed: svgClass("partial-dot").map((c) => xs.indexOf(Number(c.attrs.cx))) };
};

const ROWS = [0, 1, 2].map((i) => ({ time: "2026-01-01T0" + i + ":00:00.0000000Z", value: 10 + i, executions_per_second: 2 + i }));
const body = { source, bucket: "hourly", bucket_minutes: 60, trend: ROWS };
/* The Query Store trend's real reply (DarlingMcpTrendTools.DescribeQueryStoreTrend): the source is "rollup+raw" or "raw" and never "hourly", the width is
   a sentence and `bucket_minutes` is null, and the seam instant is routing.raw_from. The fourth argument `qs-hourly` makes it a reply that WERE hourly (source "hourly", 60-minute buckets), to prove the panel does not opt in. */
const queryStoreBody = {
  source: process.argv[4] === "qs-hourly" ? "hourly" : "rollup+raw",
  bucket: "1 hour before routing.raw_from, per-interval from it",
  bucket_minutes: process.argv[4] === "qs-hourly" ? 60 : null,
  routing: { raw_from: "2026-01-01T01:30:00.0000000Z" },
  trend: ROWS,
};
/* #13950: hourly intervals of which the newest is partial, and with `qs-partial` the first one too. `qs-partial-unrated` is that without any rate. */
if (String(process.argv[4]).startsWith("qs-partial")) {
  queryStoreBody.partial_note = { one: "1 point was read in part.", many: "{count} points were read in part.", ended_by: ROWS[2].time };
  queryStoreBody.trend = ROWS.map((r, i) => ({
    ...r,
    interval_end: r.time.replace("T0" + i, "T0" + (i + 1)),
    ...(i === 2 || (i === 0 && process.argv[4] !== "qs-partial-newest") ? { partial: true, covered_seconds: 600 } : {}),
    ...(process.argv[4] === "qs-partial-unrated" ? { value: null, executions_per_second: null } : {}),
  }));
}
/* #13975: five hourly intervals of today. The second, the fourth and the newest are partial, and the newest ended after the note's `ended_by`. */
if (rings) {
  const hour = 3600000;
  const first = Math.floor(Date.now() / hour) * hour - 6 * hour;
  const at = (i) => new Date(first + i * hour).toISOString();
  queryStoreBody.routing = { raw_from: at(-1) };
  queryStoreBody.trend = [0, 1, 2, 3, 4].map((i) => ({ time: at(i), interval_end: at(i + 1), value: 10 + i, ...(i === 1 || i === 3 || i === 4 ? { partial: true } : {}) }));
  if (process.argv[4] === "qs-rings") queryStoreBody.partial_note = { one: "1 point was read in part.", many: "{count} points were read in part.", ended_by: at(4) };
}
globalThis.fetch = async (url) => {
  const u = String(url);
  const answer = u.includes("/get_query_store_duration_trend")
    ? queryStoreBody
    : u.includes("/get_query_duration_trend") || u.includes("/get_procedure_duration_trend") ? body : {};
  return { status: 200, ok: true, text: async () => JSON.stringify(answer) };
};

const tab = tabs.SERVER_TABS.find((t) => t.id === "queries");
const holder = new FakeNode("div");
util.mount(holder, tab.build("SRV1", { hours: 168, label: "past week" }));
await settle();
const found = [];
walk(holder, (node) => {
  if (!hasClass(node, "panel")) return;
  const h3 = node.children.find((c) => c.tag === "h3");
  const notes = [];
  walk(node, (x) => {
    if (hasClass(x, "mp-metric-note")) notes.push(x.textContent);
  });
  const title = h3 && h3.children[0] ? h3.children[0].textContent : "";
  found.push({ title, notes, text: node.textContent });
  if (rings && title === "Query Store Duration Trend") (globalThis.__charts = globalThis.__charts || []).push({ title, ...ringsOf(node) });
});
console.log(JSON.stringify({ panels: found, charts: globalThis.__charts || [], rejections }));
