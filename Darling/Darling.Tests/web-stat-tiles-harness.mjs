/* Runs the shipped panels.js and refresh-in-place.js on a small fake DOM whose ResizeObserver does not fire until the script says so, as a browser's
   has not when a new grid is first painted (#12839). A grid has the given width once it is on the page. WebStatTilesTests starts it as
       node web-stat-tiles-harness.mjs <path to wwwroot/js>
   and reads one line of JSON: the loading grid and the loaded one for each way a panel reaches the page. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const WIDTH = 1108;
const observed = [];
globalThis.ResizeObserver = class { constructor(cb) { this.cb = cb; } observe() { observed.push(this.cb); } disconnect() {} };
globalThis.MutationObserver = class { observe() {} disconnect() {} };
/* While `ops` is a list, each layout read of a stat grid adds "r" and each column write adds "w". */
let ops = null;
const note = (op) => { if (ops) ops.push(op); };
globalThis.getComputedStyle = () => { note("r"); return { columnGap: "12px" }; };

class FakeNode {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attrs = {}; this.parent = null; this._text = ""; this.className = ""; this.dataset = {}; this.hidden = false; this.isRoot = false;
    this.style = new Proxy({}, { set: (t, k, v) => { if (k === "gridTemplateColumns") note("w"); t[k] = v; return true; } });
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() { return this.children[0] || null; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot; }
  get clientWidth() { if (this.className.includes("stats")) note("r"); return this.isConnected ? WIDTH : 0; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children.forEach((c) => (c.parent = null)); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { if (c.parent) c.parent.removeChild(c); c.parent = this; this.children.push(c); return c; }
  insertBefore(c, ref) { if (c.parent) c.parent.removeChild(c); c.parent = this; const i = ref ? this.children.indexOf(ref) : -1; if (i < 0) this.children.push(c); else this.children.splice(i, 0, c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  remove() { if (this.parent) this.parent.removeChild(this); }
  addEventListener() {}
  every(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.every(pred, acc); } return acc; }
  byClass(cls) { return this.every((n) => (" " + n.className + " ").includes(" " + cls + " ")); }
  querySelectorAll(sel) { return this.byClass(sel.slice(1)); }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (t) => new FakeNode(t), createElementNS: (ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t),
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
};
globalThis.window = globalThis;
globalThis.location = { hash: "#/server/SRV1/overview", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
globalThis.history = { pushState() {}, replaceState() {} };
globalThis.addEventListener = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {} });
const mem = new Map();
globalThis.localStorage = { getItem: (k) => (mem.has(k) ? mem.get(k) : null), setItem: (k, v) => mem.set(k, String(v)), removeItem: (k) => mem.delete(k) };
globalThis.sessionStorage = globalThis.localStorage;

const EDITION = "Enterprise Edition: Core-based Licensing (64-bit)";
const properties = {
  engine_edition: 3, product_version: "16.0.4175.1", edition: EDITION, product_level: "RTM", product_update_level: "CU16", cpu_count: 32, socket_count: 2,
  cores_per_socket: 8, hyperthread_ratio: 16, physical_memory_mb: 262144, is_clustered: false, is_hadr_enabled: true,
  state_note: "This server does not report its memory state.",
};
globalThis.fetch = async () => ({ status: 200, ok: true, text: async () => JSON.stringify(properties) });
const settle = async () => { for (let i = 0; i < 6; i++) await new Promise((r) => setTimeout(r, 10)); };

const jsDir = process.argv.at(-1);
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "stat-tiles-"));
const out = {};
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  const { renderPanel } = await load("panels.js");
  const { PROPERTY_STATS } = await load("pages/server-tabs/shared.js");
  const { showPage, refreshUnit } = await load("refresh-in-place.js");
  const desc = () => ({ title: "Server Properties", read: "get_server_properties", viz: "stat", stats: PROPERTY_STATS, placeholderData: {}, params: { server: "SRV1" } });
  const root = () => { const n = new FakeNode("main"); n.isRoot = true; return n; };
  const look = (n) => {
    const grid = n.byClass("stats")[0];
    const tile = grid.children.find((t) => t.textContent.includes("Edition"));
    const value = tile.byClass("value")[0];
    return { loading: grid.className.includes("loading"), columns: grid.style.gridTemplateColumns || null, tiles: grid.children.length, value: value.textContent, valueClass: value.className, title: value.getAttribute("title") };
  };

  /* A panel on the page: its loading grid after the observer's first call, then its answer with no further call. */
  const main = root();
  observed.length = 0;
  main.appendChild(renderPanel(desc()));
  observed.forEach((cb) => cb());
  out.loading = look(main);
  await settle();
  out.loaded = look(main);

  /* A page drawn off the page, loaded there, then put on it (the first draw of a waiting page). */
  const staged = renderPanel(desc());
  await settle();
  const page = root();
  showPage(page, "k", [staged]);
  out.shown = look(page);

  /* A poll's swap of one panel for its freshly read copy. */
  const live = root();
  const old = renderPanel(desc());
  live.appendChild(old);
  await settle();
  const fresh = renderPanel(desc());
  await settle();
  const before = live.byClass("stats")[0];
  refreshUnit(live, old, fresh);
  await settle();
  out.swapped = { ...look(live), newGrid: live.byClass("stats")[0] !== before };

  /* Two panels swapped in one batch. */
  const pair = root();
  const olds = [renderPanel(desc()), renderPanel(desc())];
  olds.forEach((n) => pair.appendChild(n));
  const freshes = [renderPanel(desc()), renderPanel(desc())];
  await settle();
  const oldGrids = pair.byClass("stats");
  ops = [];
  olds.forEach((old, i) => refreshUnit(pair, old, freshes[i]));
  await settle();
  const grids = pair.byClass("stats");
  out.batch = { ops: ops.join(""), swapped: grids.length === 2 && grids.every((g) => !oldGrids.includes(g)), columns: grids.map((g) => g.style.gridTemplateColumns || null) };
  ops = null;

  /* Text made by display(data) from a small stat. */
  const shownByDisplay = root();
  shownByDisplay.appendChild(renderPanel({ title: "Log", read: "get_server_properties", viz: "stat", stats: [{ key: "state_note", label: "Error log", small: true, display: (d) => "failed: " + d.state_note }], params: { server: "SRV1" } }));
  await settle();
  const made = shownByDisplay.byClass("value")[0];
  out.display = { value: made.textContent, valueClass: made.className };

  /* A tile whose value is missing shows the sentence that says why. */
  const noted = root();
  noted.appendChild(renderPanel({ title: "Memory", read: "get_memory_stats", viz: "stat", stats: [{ key: "state", label: "State", format: "text", small: true, nullKey: "state_note" }], params: { server: "SRV1" } }));
  await settle();
  const sentence = noted.byClass("value")[0];
  out.sentence = { value: sentence.textContent, valueClass: sentence.className };
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
