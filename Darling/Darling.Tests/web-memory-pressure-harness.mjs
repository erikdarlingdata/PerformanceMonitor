/* Runs the web viewer's Memory Pressure Events panels (memoryPressurePanels in wwwroot/js/pages/server-tabs.js, with util.js,
   panels.js and charts.js) against a scripted /api/read answer and prints what they drew, as one line of JSON.
   WebMemoryPressureChartBehaviourTests starts it as
       node web-memory-pressure-harness.mjs <path to wwwroot/js> <scenario>
   charts.js is the shipped renderer behind a wrapper that records each chart's spec. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";
import { turns } from "./harness-wait.mjs";

const [jsDir, scenario] = process.argv.slice(-2);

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
  getBoundingClientRect() {
    return { left: 0, top: 0, width: 1000, height: 320 };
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

const fetches = [];
let answer = () => ({ status: 200, body: {} });
globalThis.fetch = async (url) => {
  fetches.push(String(url));
  const reply = answer(new URL(String(url), "http://viewer.test"));
  const raw = reply.body === undefined ? "" : JSON.stringify(reply.body);
  return { status: reply.status, ok: reply.status >= 200 && reply.status < 300, text: async () => raw };
};

const rejections = [];
process.on("unhandledRejection", (e) => rejections.push(String(e && e.stack ? e.stack : e)));

/* The modules, unchanged. charts.js is the shipped renderer (copied as charts-real.js) behind a wrapper that records,
   for each chart, the lines and the unit it was asked to draw, the chart node itself, and the labels it printed
   while drawing: the value axis's tick labels, which are the only values it formats before a pointer arrives. */
/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "pressure-"));
let modules;
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; every stand-in below is
     written AFTER the copy, so it still replaces the real file. */
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  /* The first scenario in a shared copy writes the stand-in, and copying it again would lose the real file. */
  if (!fs.existsSync(path.join(scratch, "charts-real.js"))) {
    fs.copyFileSync(path.join(scratch, "charts.js"), path.join(scratch, "charts-real.js"));
    fs.writeFileSync(
      path.join(scratch, "charts.js"),
      'import { renderLineChart as drawLineChart } from "./charts-real.js";\n' +
        'export * from "./charts-real.js";\n' +
        "export const chartCalls = [];\n" +
        "export function renderLineChart(opts) {\n" +
        "  const axis = [];\n" +
        "  let drawing = true;\n" +
        "  const format = opts.formatValue || ((v) => String(v));\n" +
        "  const node = drawLineChart({ ...opts, formatValue: (v) => { const text = format(v); if (drawing) axis.push(text); return text; } });\n" +
        "  drawing = false;\n" +
        "  chartCalls.push({ series: (opts.series || []).map((s) => ({ key: s.key, label: s.label })), unit: opts.unit == null ? null : opts.unit, mode: opts.mode || null, points: opts.points, windowStart: opts.windowStart, windowEnd: opts.windowEnd, axis, node });\n" +
        "  return node;\n" +
        "}\n" +
        "export function zoomableLineChart(opts) { return renderLineChart(opts); }\n"
    );
  }
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  modules = {
    util: await load("util.js"),
    tabs: await load(path.join("pages", "server-tabs.js")),
    charts: await load("charts.js"),
  };
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}


const data = (body) => ({ status: 200, body });
const tool = (url) => url.pathname.replace("/api/read/", "");
const HOUR = 3600000;
const top = Math.floor(Date.now() / HOUR) * HOUR;
const at = (hoursAgo, minute) => new Date(top - hoursAgo * HOUR + minute * 60000).toISOString().slice(0, 19);
const ev = (t, p, s, n = "RESOURCE_MEMPHYSICAL_LOW") => ({ sample_time: t, memory_notification: n, memory_indicators_process: p, memory_indicators_system: s });

const scenarios = {
  // Four samples in one hour (two SQL medium, one SQL severe + OS medium, one normal that is not drawn), one in an hour 3 back.
  counts: () => {
    answer = () => data({ server: "SRV1", hours_back: 6, events: [ev(at(3, 5), 2, 0), ev(at(1, 5), 2, 1), ev(at(1, 10), 3, 2), ev(at(1, 20), 0, 1), ev(at(1, 30), 1, 3)] });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #7691: one event stored once per memory node, the same stamp and notification on nodes 0 and 1, so the grid shows the Node column.
  twonodes: () => {
    answer = () => data({ server: "SRV1", hours_back: 6, events: [{ ...ev(at(1, 5), 2, 0), memory_node_id: 0 }, { ...ev(at(1, 5), 2, 0), memory_node_id: 1 }] });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #7691: rows that all name one node (a one-node server) show no Node column, and neither do rows stored before the column (no node at all).
  onenode: () => {
    answer = () => data({ server: "SRV1", hours_back: 6, events: [{ ...ev(at(1, 5), 2, 0), memory_node_id: 0 }, { ...ev(at(1, 10), 2, 0), memory_node_id: 0 }, ev(at(2, 5), 2, 0)] });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #7691: one event stored once per memory node. Four hours back, two rows at one second with one notification (1 event);
  // three back, two different notifications at one second (2 events); two back, one notification 1 ms apart in one second (1 event).
  nodes: () => {
    answer = () => data({ server: "SRV1", hours_back: 6, events: [
      ev(at(4, 5), 2, 0), ev(at(4, 5), 2, 0),
      ev(at(3, 5), 2, 0, "RESOURCE_MEMPHYSICAL_LOW"), ev(at(3, 5), 2, 0, "RESOURCE_MEM_STEADY"),
      ev(at(2, 5) + ".000", 2, 0), ev(at(2, 5) + ".001", 2, 0),
    ] });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // Only normal samples: nothing drawn, the table still lists them.
  quiet: () => {
    answer = () => data({ server: "SRV1", hours_back: 6, indicator_note: "NOTE-ON-LOW-ROWS", events: [ev(at(1, 5), 1, 0), ev(at(2, 5), 0, 1)] });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #13021: only normal samples, over a range that was watched in part.
  quietpartly: () => {
    answer = () => data({
      server: "SRV1", hours_back: 6, window_truncated: true, window_state: "partly_watched", effective_start: "2026-01-02T12:30:00Z",
      truncation_note: "Only 2026-01-02 12:30 to 2026-01-02 14:00 was watched.", events: [ev(at(1, 5), 1, 0)],
    });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #13021: nothing stored, over a range nobody watched.
  unwatched: () => {
    const said = "The memory_pressure_events collector did not run in this range, so nothing was watched.";
    answer = () => data({ status: "unavailable", message: "No memory pressure events found in the requested time range. " + said, hints: { window_truncated: true, window_state: "not_watched", truncation_note: said } });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // A data answer the server stamped with a partial-window note (#4966): the grid draws it once, the chart draws none.
  floor: () => {
    answer = () => data({
      server: "SRV1", hours_back: 6, window_truncated: true, effective_start: "2026-01-02T12:30:00Z",
      truncation_note: "partial window: this panel's data starts at 2026-01-02 12:30 UTC, after the window's start at 2026-01-02 06:00 UTC.",
      events: [ev(at(1, 5), 2, 0)],
    });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  // #7578: the Memory tab's two Plan Cache panels, over a read that answers one snapshot.
  plancache: () => {
    answer = (url) => data(tool(url) === "get_memory_pressure_events" ? { events: [] } : {});
    const tab = modules.tabs.SERVER_TABS.find((t) => t.id === "memory");
    return tab.build("SRV1", { hours: 24, label: "last 24 hours" });
  },
  // Nothing was collected for the range: neither panel may say the server had no pressure.
  unavailable: () => {
    answer = () => data({ status: "unavailable", message: "Nothing was collected in this window, so it says nothing about memory pressure." });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
  empty: () => {
    answer = () => data({ status: "empty", message: "No memory pressure events found in the requested time range." });
    return modules.tabs.memoryPressurePanels("SRV1", { hours: 6, label: "last 6 hours" });
  },
};

const chosen = scenarios[scenario];
if (!chosen) throw new Error("unknown scenario " + scenario);

const root = new FakeNode("main");
modules.util.mount(root, chosen());
await turns(200);

const all = (node, tag, found = []) => {
  if (!node || typeof node !== "object") return found;
  if (node.tag === tag) found.push(node);
  node.children.forEach((c) => all(c, tag, found));
  return found;
};
const table = all(root, "table")[0] || null;
const calls = modules.charts.chartCalls;

console.log(JSON.stringify({
  charts: calls.map((c) => ({ series: c.series, unit: c.unit, mode: c.mode, points: c.points.map((p) => [p.time, p.sql_medium, p.sql_severe, p.os_medium, p.os_severe]), windowStart: c.windowStart, windowEnd: c.windowEnd })),
  panelHeads: all(root, "h3").map((h) => h.textContent),
  tableCells: table ? all(table, "tr").map((tr) => all(tr, "td").map((td) => td.textContent)).filter((cells) => cells.length) : [],
  tableHeads: table ? all(table, "th").map((th) => th.textContent) : [],
  tableRows: table ? all(table, "tr").map((tr) => all(tr, "td").map((td) => td.textContent)).filter((cells) => cells.length).length : 0,
  notices: all(root, "div").filter((n) => n.className === "strip notice").map((n) => n.textContent),
  /* #7558: the chart's note on what a 0 hour means only explains the chart, so it is the quiet caption, not the yellow notice. */
  captions: all(root, "div").filter((n) => n.className === "strip source").map((n) => n.textContent),
  empties: all(root, "div").filter((n) => /^strip empty( |$)/.test(n.className || "")).map((n) => n.textContent),
  errors: all(root, "div").filter((n) => n.className === "strip error").map((n) => n.textContent),
  fetches,
  rejections,
}));
