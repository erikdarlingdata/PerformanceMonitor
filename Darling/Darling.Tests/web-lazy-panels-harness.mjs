/* #11848 part D: the Queries tab starts a panel's read only when the panel comes within a screen height of the viewport. Runs the shipped
   server-tabs.js (the real Queries tab), lazy-panels.js, panels.js and refresh-in-place.js on a small fake DOM with a layout (every grid child
   is 500 px tall on a 600 px pitch, the viewport 800 px) and a fake IntersectionObserver the scenario fires, with fetch as a counter. Prints a
   scenario's result as one line of JSON. WebLazyPanelsTests starts it as
       node web-lazy-panels-harness.mjs <path to wwwroot/js> <scenario> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

/* As in a browser, an observer is told only about the kinds of change it asked for: a child added or removed reaches one that asked for
   `childList`, and `hidden` or `style` set on a node reaches one that asked for `attributes` (with that name in its `attributeFilter`, when
   it gave one). An observer that watches children only never hears of a panel that hides itself. */
const observers = [];
const wants = (init, kind, name) => !!init[kind] && (kind !== "attributes" || !init.attributeFilter || init.attributeFilter.includes(name));
const notify = (kind = "childList", name = null) => queueMicrotask(() => observers.slice().forEach((o) => { if (o.inits.some((i) => wants(i, kind, name))) o.cb(); }));
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.inits = []; }
  observe(target, init) { this.inits.push(init || {}); if (!observers.includes(this)) observers.push(this); }
  disconnect() { const i = observers.indexOf(this); if (i >= 0) observers.splice(i, 1); this.inits = []; }
};

class FakeNode {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = "";
    this.className = ""; this.dataset = {}; this.value = ""; this.checked = false; this.disabled = false; this._hidden = false; this.isRoot = false;
    this.style = { _display: "", get display() { return this._display; }, set display(v) { this._display = String(v); notify("attributes", "style"); } };
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get hidden() { return this._hidden; }
  set hidden(v) { this._hidden = v; notify("attributes", "hidden"); }
  get firstChild() { return this.children[0] || null; }
  get nextSibling() { const i = this.parent ? this.parent.children.indexOf(this) : -1; return i >= 0 ? this.parent.children[i + 1] || null : null; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children.forEach((c) => (c.parent = null)); this.children = []; notify(); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); notify(); return c; }
  insertBefore(c, ref) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(c); else this.children.splice(i, 0, c);
    notify();
    return c;
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; notify(); }
  remove() { if (this.parent) this.parent.removeChild(this); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  every(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.every(pred, acc); } return acc; }
  byClass(cls) { return this.every((n) => (" " + n.className + " ").includes(" " + cls + " ")); }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (t) => new FakeNode(t), createElementNS: (ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t),
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
};
globalThis.window = globalThis;
globalThis.location = { hash: "#/server/SRV1/cpu", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
globalThis.history = { pushState() {}, replaceState() {}, back() {} };
globalThis.addEventListener = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });
const mem = new Map();
globalThis.localStorage = { getItem: (k) => (mem.has(k) ? mem.get(k) : null), setItem: (k, v) => mem.set(k, String(v)), removeItem: (k) => mem.delete(k) };
globalThis.sessionStorage = globalThis.localStorage;
let scrolledTo = null;
globalThis.scrollTo = (x, y) => { scrolledTo = y; };

const [jsDir, scenario] = process.argv.slice(-2);
const SERVER = "SRV1";

/* The page: an 800 px viewport at scroll `vp.scroll`. Each child of the grid is 500 px tall on a 600 px pitch (a wrapper with display: contents
   stands where it sits in the grid). A node is near when it is within one viewport height of the screen, which is what the observer's margin is. */
const vp = { scroll: 0 };
globalThis.innerHeight = 800;
FakeNode.prototype.getBoundingClientRect = function () {
  /* As in a browser, a node with no box of its own (display: none, or display: contents) measures all zeros (#11848). */
  if (this.style.display === "none" || this.style.display === "contents") return { top: 0, bottom: 0, left: 0, right: 0, width: 0, height: 0 };
  let n = this;
  while (n.parent && n.parent.style.display === "contents") n = n.parent;
  const i = n.parent ? n.parent.children.indexOf(n) : 0;
  return { top: i * 600 - vp.scroll, bottom: i * 600 + 500 - vp.scroll, left: 0, right: 800, width: 800, height: 500 };
};
const nearRect = (n) => { const r = n.getBoundingClientRect(); return r.bottom >= -800 && r.top <= 1600; };
const ios = [];
const installObserver = () => {
  globalThis.IntersectionObserver = class {
    constructor(cb, init) { this.cb = cb; this.init = init; this.targets = new Set(); ios.push(this); }
    observe(t) { this.targets.add(t); }
    unobserve(t) { this.targets.delete(t); }
  };
};
const scrollPage = (y) => {
  vp.scroll = y;
  ios.forEach((io) => io.cb(Array.from(io.targets).map((t) => ({ target: t, isIntersecting: nearRect(t) }))));
};
const printListeners = [];
globalThis.addEventListener = (t, f) => { if (t === "beforeprint") printListeners.push(f); };

const reads = [];
let tagListReads = 0;
globalThis.fetch = async (url) => {
  const u = String(url);
  /* The tag list every tag picker shares is not a panel's read: it is read again when a picker comes in after the first answer, where the
     panels of one build that all draw together join one in-flight read. It is counted apart so the panels' reads are what is compared. */
  if (u.startsWith("/api/read/list_query_tags")) tagListReads++;
  else if (u.startsWith("/api/read/")) reads.push(u.slice("/api/read/".length));
  const body = u === "/api/session" ? { can_edit: false } : { status: "unavailable", message: "n/a" };
  return { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(body) };
};
const settle = () => new Promise((r) => setTimeout(r, 120));

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "lazy-panels-"));
const out = {};
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  const { SERVER_TABS } = await load("pages/server-tabs.js");
  const util = await load("util.js");
  const panels = await load("panels.js");
  const lazy = await load("lazy-panels.js");
  const inPlace = await load("refresh-in-place.js");
  const tab = SERVER_TABS.find((t) => t.id === "queries");

  /* What redrawPanels (pages/server.js) does with the tab: abort the last batch, build, then draw it fresh or refresh it in place. */
  const grid = new FakeNode("main");
  grid.isRoot = true;
  let batch = null;
  let cancel = () => {};
  const build = (hours) => {
    cancel();
    if (batch) batch.abort();
    batch = new AbortController();
    panels.setPanelSignal(batch.signal);
    return tab.build(SERVER, { hours, label: "last " + hours + " hours", server: SERVER, offline: false, aurora: false, signal: batch.signal });
  };
  const draw = (hours) => {
    const nodes = build(hours);
    util.mount(grid, nodes);
    cancel = lazy.watchLazyGrid(grid);
  };
  const poll = (hours) => {
    const nodes = build(hours);
    cancel = lazy.hasLazyPanels(nodes) ? lazy.refreshLazyGrid(grid, nodes) : inPlace.refreshGridInPlace(grid, nodes);
  };
  const waiting = () => grid.children.filter((n) => n.getAttribute("data-title") && n.getAttribute("data-panel") === null).length;
  const sent = (from, needle) => reads.slice(from).filter((r) => r.includes(needle)).length;
  const STORE = "get_query_store_top";

  const scenarios = {
    /* Before the change, and with no IntersectionObserver: every panel reads at once. */
    async noObserver() {
      draw(6);
      await settle();
      out.reads = reads.length;
      out.units = grid.children.length;
      out.waiting = waiting();
      out.storeReads = sent(0, STORE);
    },
    /* A panel outside the margin sends no read until it enters it. */
    async open() {
      installObserver();
      draw(6);
      await settle();
      out.readsOnOpen = reads.length;
      out.tagListReadsOnOpen = tagListReads;
      out.units = grid.children.length;
      out.waitingOnOpen = waiting();
      out.storeReadsOnOpen = sent(0, STORE);
      out.margin = ios[0].init.rootMargin;
      const before = reads.length;
      scrollPage(3000);
      await settle();
      out.readsOnScroll = reads.length - before;
      out.storeReadsAfterScroll = sent(0, STORE);
      out.waitingAfterScroll = waiting();
    },
    /* A loaded panel outside the margin sends no read on a poll, and reads once on re-entry. */
    async poll() {
      installObserver();
      draw(6);
      await settle();
      out.readsOnOpen = reads.length;
      let mark = reads.length;
      scrollPage(3000);
      await settle();
      out.readsOnFirstEntry = reads.length - mark;
      const store = grid.children[7];
      scrollPage(0);
      mark = reads.length;
      poll(6);
      await settle();
      out.readsOnPoll = reads.length - mark;
      out.storeReadsOnPoll = sent(mark, STORE);
      out.waitingAfterPoll = waiting();
      mark = reads.length;
      scrollPage(3000);
      await settle();
      out.readsOnReentry = reads.length - mark;
      out.storeReadsOnReentry = sent(mark, STORE);
      out.sameNodeKept = grid.children[7] === store;
      mark = reads.length;
      scrollPage(3000);
      await settle();
      out.readsOnSecondLook = reads.length - mark;
    },
    /* #11848: the time-slicer strip of Top Queries reads the trend the chart above it already read in this pass: it sends no second read while
       the pass lasts, and a new pass (a poll) reads again. */
    async trendJoin() {
      installObserver();
      draw(6);
      await settle();
      out.trendAtOpen = sent(0, "get_query_duration_trend");
      let mark = reads.length;
      scrollPage(3000);
      await settle();
      out.trendOnScroll = sent(mark, "get_query_duration_trend");
      /* A poll with the chart far away and the card near: the card reads on its own, so the strip reads again for the new pass. */
      mark = reads.length;
      poll(6);
      await settle();
      out.trendOnNewPass = sent(mark, "get_query_duration_trend");
    },
    /* #11848: a card whose first child is hidden (the empty slicer panel) or has no box (display: contents) and that is far below the screen is
       not near, so a poll leaves it alone and it reads once when it comes back. Eight cards on a build of their own, the last two the shape of
       Top Procedures and Top Queries. */
    async hiddenFirstChild() {
      installObserver();
      const made = new Array(8).fill(0);
      const card = (i) => util.el("div", { class: "panel card" }, [util.el("p", {}, ["P" + i])]);
      const shape = (i) => {
        if (i === 6) {
          const hidden = util.el("div", { class: "panel card span-2 slicer-panel" }, []);
          hidden.style.display = "none";
          const slot = util.el("div", {}, [hidden, card(i)]);
          slot.style.display = "contents";
          return slot;
        }
        if (i === 7) {
          const inner = util.el("div", {}, [card(i)]);
          inner.style.display = "contents";
          const slot = util.el("div", {}, [inner]);
          slot.style.display = "contents";
          return slot;
        }
        return card(i);
      };
      const nodes = () => made.map((_, i) => lazy.lazyPanel({ title: "P" + i, viz: "table" }, () => { made[i]++; return shape(i); }));
      const grid2 = new FakeNode("main");
      grid2.isRoot = true;
      util.mount(grid2, nodes());
      let stop = lazy.watchLazyGrid(grid2);
      await settle();
      out.madeOnOpen = made.slice();
      scrollPage(3600);
      await settle();
      out.madeAfterScroll = made.slice();
      scrollPage(0);
      const before = made.slice();
      stop();
      stop = lazy.refreshLazyGrid(grid2, nodes());
      await settle();
      out.madeOnPoll = made.map((n, i) => n - before[i]);
      scrollPage(3600);
      await settle();
      out.madeOnReentry = made.map((n, i) => n - before[i] - out.madeOnPoll[i]);
    },
    /* A range change reads the panels in view at once and leaves the rest waiting. */
    async rangeChange() {
      installObserver();
      draw(6);
      await settle();
      out.readsOnOpen = reads.length;
      scrollPage(3000);
      await settle();
      scrollPage(0);
      const mark = reads.length;
      draw(24);
      await settle();
      const after = reads.slice(mark);
      out.readsOnChange = after.length;
      out.allOnNewRange = after.filter((r) => r.includes("hours=24")).length > 0 && after.every((r) => !r.includes("hours=6&") && !r.endsWith("hours=6"));
      out.storeReadsOnChange = sent(mark, STORE);
      out.waitingAfterChange = waiting();
      out.unitsAfterChange = grid.children.length;
    },
    /* Printing, and the UI smoke check, need every panel. */
    async print() {
      installObserver();
      draw(6);
      await settle();
      out.waitingOnOpen = waiting();
      printListeners.forEach((f) => f());
      await settle();
      out.waitingAfterPrint = waiting();
      out.reads = reads.length;
      out.storeReads = sent(0, STORE);
    },
  };
  await scenarios[scenario]();
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
  process.exit(0);
}
