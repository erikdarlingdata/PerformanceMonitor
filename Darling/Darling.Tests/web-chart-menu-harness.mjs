/* Runs the web viewer's shipped charts.js (the chart menu on zoomableLineChart / renderLineChart) against a stand-in DOM,
   opens the menu, clicks its items, and prints what the menu offered as one line of JSON.
   WebChartMenuBehaviourTests starts it as
       node web-chart-menu-harness.mjs <path to wwwroot/js> */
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
  appendChild(child) { this.children.push(child); return child; }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    return child;
  }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
  addEventListener(type, listener) { (this.listeners[type] = this.listeners[type] || []).push(listener); }
  setPointerCapture() {}
  focus() {}
  click() {}
  get offsetWidth() { return this.attrs.role === "menu" ? 176 : 0; }
  get offsetHeight() { return this.attrs.role === "menu" ? 100 : 0; }
  replaceChild(next, old) { const i = this.children.indexOf(old); if (i >= 0) this.children[i] = next; return old; }
  /* The drawn plot svg reports the size it was drawn at (one SVG unit is one CSS pixel, 300 px high). The .chart box is
     taller than its 300 px plot (the legend sits below it) and as wide as the chart was drawn: 1000, or globalThis.__plotW. */
  getBoundingClientRect() {
    if (this.tag === "svg" && this.attrs.width) return { left: 0, top: 0, width: Number(this.attrs.width), height: Number(this.attrs.height) };
    return { left: 0, top: 0, width: globalThis.__plotW || 1000, height: 320 };
  }
  set textContent(value) { this.children = []; this.text = String(value); }
  get textContent() { return (this.text || "") + this.children.map((c) => c.textContent).join(""); }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
  body: new FakeNode("body"),
};

/* A ResizeObserver for the measured-width case only (#5586): while globalThis.__plotW is set, a watched plot box reports that
   width as the chart is built, as the browser does once it has laid the chart out. Every other case runs with no report, so it
   keeps the default width (1000). */
globalThis.ResizeObserver = class {
  constructor(cb) { this.cb = cb; }
  observe(target) {
    if (!globalThis.__plotW) return;
    target.isConnected = true;
    this.cb([{ contentRect: { width: globalThis.__plotW, height: 300 } }]);
  }
  disconnect() {}
};
globalThis.location = { hash: "#/server/A/waits" };
let blobParts = null;
globalThis.Blob = class { constructor(parts) { blobParts = parts; } };
globalThis.URL.createObjectURL = () => "blob:stub";
globalThis.URL.revokeObjectURL = () => {};

const scratch = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "chart-menu-")));
let charts;
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  charts = await import(pathToFileURL(path.join(scratch, "charts.js")).href);
  /* The CSV item loads grid-tools.js on first click; load it now, while the scratch copy exists. */
  await import(pathToFileURL(path.join(scratch, "grid-tools.js")).href);
} catch (e) {
  fs.rmSync(scratch, { recursive: true, force: true });
  throw e;
}

const find = (node, pred, out = []) => {
  if (pred(node)) out.push(node);
  node.children.forEach((c) => find(c, pred, out));
  return out;
};
const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
const MIN = 60000;
const points = Array.from({ length: 11 }, (_, i) => ({ t: new Date(T0 + i * MIN).toISOString().slice(0, 19), a: i, b: i * 2 }));
const series = [{ key: "a", label: "Alpha", color: "#fff" }, { key: "b", label: "Beta, two", color: "#0ff" }];
const spec = (extra) => ({ points, xKey: "t", series, windowStart: T0, windowEnd: T0 + 10 * MIN, ...extra });
const btn = (host) => find(host, (n) => n.tag === "button" && n.attrs["aria-label"] === "Chart menu")[0];
const items = (host) => find(host, (n) => n.attrs.role === "menuitem");
const openMenu = (host) => {
  btn(host).listeners.click[0]();
  return items(host);
};
const labels = (list) => list.map((n) => n.textContent);

const out = {};
const scope = charts.chartZoomScope(4);

const a = charts.zoomableLineChart(spec({ title: "Wait trend", source: { read: "get_wait_stats", params: { hours: 4, server: "A" } } }), "m1", scope);
out.hasButton = !!btn(a);
out.itemsUnzoomed = labels(openMenu(a));
out.expanded = btn(a).attrs["aria-expanded"];
btn(a).listeners.click[0]();
const chartDiv = find(a, (n) => String(n.className) === "chart")[0];
let prevented = false;
chartDiv.listeners.contextmenu[0]({ preventDefault: () => (prevented = true), clientX: 10, clientY: 10 });
out.contextMenuItems = items(a).length;
out.contextMenuPrevented = prevented;
btn(a).listeners.click[0]();

openMenu(a).find((n) => n.textContent === "Show Data Source").listeners.click[0]();
out.sourceText = find(a, (n) => String(n.className) === "chart-source")[0].textContent;

openMenu(a).find((n) => n.textContent.startsWith("Export Data to CSV")).listeners.click[0]();
await new Promise((r) => setTimeout(r, 50));
out.csv = blobParts ? String(blobParts[1]).split("\r\n") : null;

/* A right-click near the bottom-right corner: the menu is placed by left/top alone and kept inside the chart's box. */
const corner = charts.zoomableLineChart(spec({ title: "Wait trend" }), "m6", scope);
const cornerDiv = find(corner, (n) => String(n.className) === "chart")[0];
cornerDiv.listeners.contextmenu[0]({ preventDefault() {}, clientX: 990, clientY: 315 });
const cornerMenu = find(corner, (n) => n.attrs.role === "menu")[0];
out.rightClickStyle = { left: cornerMenu.style.left, top: cornerMenu.style.top, right: cornerMenu.style.right };
cornerMenu.listeners.keydown[0]({ key: "Tab", preventDefault() {} });
out.menuAfterTab = find(corner, (n) => n.attrs.role === "menu").length;

/* A chart drawn at a measured width (1600 px, #5586): a right-click near its right edge keeps the menu inside the wider box. */
globalThis.__plotW = 1600;
const wideChart = charts.zoomableLineChart(spec({ title: "Wait trend" }), "m9", scope);
const wideDiv = find(wideChart, (n) => String(n.className) === "chart")[0];
wideDiv.listeners.contextmenu[0]({ preventDefault() {}, clientX: 1590, clientY: 100 });
const wideMenu = find(wideChart, (n) => n.attrs.role === "menu")[0];
out.measuredMenuStyle = { left: wideMenu.style.left, top: wideMenu.style.top, svgWidth: Number(find(wideChart, (n) => n.tag === "svg")[0].attrs.width) };
wideMenu.listeners.keydown[0]({ key: "Tab", preventDefault() {} });
globalThis.__plotW = null;

/* The menu and the source panel survive a rebuild of the same chart (the 60 s poll). */
const keep1 = charts.zoomableLineChart(spec({ title: "Wait trend", source: { read: "get_wait_stats", params: { hours: 4 } } }), "m7", scope);
openMenu(keep1).find((n) => n.textContent === "Show Data Source").listeners.click[0]();
openMenu(keep1);
const keep2 = charts.zoomableLineChart(spec({ title: "Wait trend", source: { read: "get_wait_stats", params: { hours: 4 } } }), "m7", scope);
out.rebuiltMenuOpen = find(keep2, (n) => n.attrs.role === "menu").length;
out.rebuiltSource = find(keep2, (n) => String(n.className) === "chart-source")[0].textContent;
const other = charts.zoomableLineChart(spec({ title: "Wait trend" }), "m8", scope);
out.otherChartMenuOpen = find(other, (n) => n.attrs.role === "menu").length;

const z = charts.zoomableLineChart(spec({ title: "Wait trend" }), "m2", scope);
out.noSourceItems = labels(openMenu(z));
btn(z).listeners.click[0]();
charts.setChartZoom("m3", scope, T0 + 2 * MIN, T0 + 6 * MIN);
const zz = charts.zoomableLineChart(spec({ title: "Wait trend" }), "m3", scope);
out.zoomedItems = labels(openMenu(zz));
blobParts = null;
items(zz).find((n) => n.textContent.startsWith("Export Data to CSV")).listeners.click[0]();
await new Promise((r) => setTimeout(r, 50));
out.zoomedCsvRows = blobParts ? String(blobParts[1]).split("\r\n").length : null;
/* #14323: the spoken name of each kind of plot picture. */
const pictureName = (host) => find(host, (n) => n.attrs.role === "img")[0].attrs["aria-label"] ?? null;
const ranked = [{ label: "alpha", value: 3 }, { label: "beta", value: 2 }];
out.pictures = {
  line: pictureName(charts.zoomableLineChart(spec({ title: "Wait trend" }), "m14323a", scope)),
  bar: pictureName(charts.renderBarChart({ title: "Top waits", items: ranked })),
  pie: pictureName(charts.renderPieChart({ title: "Wait share", items: ranked })),
  untitledLine: pictureName(charts.zoomableLineChart(spec({}), "m14323b", scope)),
  firstSeries: series[0].label,
};
/* Bars stamped at the middle of their bucket (#13821): the file names the start of the bucket. */
const bars = charts.zoomableLineChart(spec({ title: "Pressure", mode: "stacked-bar", tooltipOffsetMs: 30000 }), "m10", scope);
blobParts = null;
openMenu(bars).find((n) => n.textContent.startsWith("Export Data to CSV")).listeners.click[0]();
await new Promise((r) => setTimeout(r, 50));
out.barsCsv = blobParts ? String(blobParts[1]).split("\r\n") : null;
openMenu(zz);
items(zz).find((n) => n.textContent === "Reset zoom").listeners.click[0]();
out.zoomAfterReset = charts.getChartZoom("m3", scope) !== null;
out.menuAfterReset = labels(openMenu(zz));

fs.rmSync(scratch, { recursive: true, force: true });
console.log(JSON.stringify(out));
process.exit(0);
