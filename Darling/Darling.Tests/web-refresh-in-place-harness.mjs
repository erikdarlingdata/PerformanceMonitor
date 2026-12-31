/* Runs the shipped Fleet page (pages/fleet.js) and server page (pages/server.js, with the real panels.js and refresh-in-place.js)
   on a small fake DOM and a scripted fetch, and prints a scenario's result as one line of JSON (#6933). WebRefreshInPlaceTests
   starts it as
       node web-refresh-in-place-harness.mjs <path to wwwroot/js> <scenario>
   Only the DOM, fetch, storage, and the tab registry (pages/server-tabs.js: one tab with one real renderPanel panel) are
   stand-ins. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";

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
  get parentNode() { return this.parent; }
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

/* ── the scripted fetch: each route has a version the scenario bumps, and a gate that holds the answer until released ── */
const state = { fleetVersion: 1, readVersion: 1, fleetFail: false, readFail: false, readBody: null, toolBody: null, fleetGate: null, readGate: null, fleetCalls: 0, readCalls: 0, online: true, busyOnce: false, reads: [], held: [], heldGate: null, stubUrls: [], cards: null };
const reply = (status, body) => ({ status, ok: status >= 200 && status < 300, text: async () => JSON.stringify(body) });
/* The service refusing a read as busy: HTTP 429 with a Retry-After header of one second. */
const busyReply = () => ({ ...reply(429, { error: "busy" }), headers: { get: (k) => (String(k).toLowerCase() === "retry-after" ? "1" : null) } });
const card = () => ({ server_id: 7, server_name: "SRV1", display_name: "SRV1", is_postgres: false, band: "Healthy", band_label: "Healthy", is_online: state.online, status: "ok", last_collection: null, tags: [], is_silenced: false, metric_count: 0, measured_metric_count: 0 });
globalThis.fetch = async (url) => {
  const u = String(url);
  if (u === "/api/session") return reply(200, { can_edit: false });
  if (u.startsWith("/api/fleet")) {
    state.fleetCalls++;
    if (state.fleetGate) await state.fleetGate;
    if (state.fleetFail) return reply(500, { error: "fleet down" });
    return reply(200, { total_servers: 1, critical_count: 0, warning_count: 0, offline_count: 0, tags: [], cards: state.cards || [card()], generated_at: "2026-01-01T00:00:00", fleetVersion: state.fleetVersion });
  }
  if (u.startsWith("/api/read/get_stub")) {
    state.readCalls++;
    state.stubUrls.push(u);
    if (state.readGate) await state.readGate;
    if (state.busyOnce) { state.busyOnce = false; return busyReply(); }
    if (state.readFail) return reply(500, { error: "read down" });
    if (state.readBody) return reply(200, state.readBody);
    return reply(200, { value: "value-" + state.readVersion });
  }
  /* #11970: every other tool read is logged by name, and the names in `state.held` wait for `state.heldGate`. */
  const m = /^\/api\/read\/([^?]+)/.exec(u);
  if (m) {
    state.reads.push(m[1]);
    if (state.held.includes(m[1]) && state.heldGate) await state.heldGate;
  }
  /* #11981: `toolBody` is the answer every other tool read gets, when a scenario sets one. */
  return reply(200, state.toolBody || {});
};
/* #11986: ten short waits, not one long one. The page swaps its panels on a timer of its own, and one wait can end ahead of that timer when the
   machine stalls. */
const settle = async () => { for (let i = 0; i < 10; i++) await new Promise((r) => setTimeout(r, 3)); };
const gate = () => { let release; const p = new Promise((r) => { release = r; }); return { p, release }; };

/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "refresh-in-place-"));
const out = {};
try {
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  /* #11930: the real tab registry, kept beside the stub the scenarios below swap in for it, for the one scenario that asks it which tabs carry a note. */
  fs.copyFileSync(path.join(jsDir, "pages", "server-tabs.js"), path.join(scratch, "pages", "server-tabs-real.js"));
  fs.writeFileSync(
    path.join(scratch, "pages", "server-tabs.js"),
    'import { el } from "../util.js";\nimport { renderPanel } from "../panels.js";\n' +
      "const tab = { id: 'cpu', label: 'CPU', build(server) { return [renderPanel({ read: 'get_stub', params: { server }, title: 'Stub panel', render: (d) => el('div', { class: 'stub-result', text: d.value }) })]; } };\n" +
      "export const SERVER_TABS = [tab];\nexport const POSTGRES_TABS = [tab];\n" +
      "export function serverTabsFor(card) { return card && card.is_postgres === true ? POSTGRES_TABS : SERVER_TABS; }\n" +
      "export function isPostgresTarget(card) { return !!card && card.is_postgres === true; }\n" +
      "export function findServerTab(id, tabs) { const r = tabs || SERVER_TABS; return r.find((t) => t.id === id) || r[0]; }\n" +
      "export function tabNote(tab) { return tab.note ? el('div', { class: 'strip source', text: tab.note }) : null; }\n" +
      "export function tabAlwaysHasNote(id) { return id === 'cpu'; }\n"
  );
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  const root = () => { const n = new FakeNode("main"); n.isRoot = true; return n; };
  const text = (n) => n.textContent;
  const loadingStrips = (n) => n.byClass("loading").length;
  const refreshErrors = (n) => n.byClass("refresh-error").map((e) => e.textContent);

  const scenarios = {
    /* The Fleet page: a poll keeps the roll-up on screen while /api/fleet is outstanding, then swaps it in. */
    async fleetPoll() {
      const fleet = await load("pages/fleet.js");
      const main = root();
      await fleet.renderFleet(main, {});
      const first = main.firstChild;
      const before = text(main);
      const g = gate();
      state.fleetGate = g.p;
      state.fleetVersion = 2;
      const polling = fleet.renderFleet(main, { poll: true });
      await settle();
      out.sameHeadWhileReading = main.firstChild === first;
      out.loadingWhileReading = loadingStrips(main);
      out.textUnchangedWhileReading = text(main) === before;
      g.release();
      await polling;
      out.swapped = main.firstChild !== first;
      out.loadingAfter = loadingStrips(main);
      out.hasServerAfter = text(main).includes("SRV1");
    },
    /* A poll whose read failed leaves the page as it was and adds the error. */
    async fleetPollFails() {
      const fleet = await load("pages/fleet.js");
      const main = root();
      await fleet.renderFleet(main, {});
      const first = main.firstChild;
      state.fleetFail = true;
      await fleet.renderFleet(main, { poll: true });
      out.sameHead = main.firstChild === first;
      out.hasServer = text(main).includes("SRV1");
      out.errors = refreshErrors(main);
      out.loading = loadingStrips(main);
      /* the next poll succeeds: the error goes with the swap */
      state.fleetFail = false;
      await fleet.renderFleet(main, { poll: true });
      out.errorsAfterRecovery = refreshErrors(main).length;
    },
    /* The poll lands after the reader went to another page: it must not draw the fleet over that page. */
    async fleetPollAfterNavigation() {
      const fleet = await load("pages/fleet.js");
      const main = root();
      location.hash = "#/fleet";
      await fleet.renderFleet(main, {});
      const g = gate();
      state.fleetGate = g.p;
      const polling = fleet.renderFleet(main, { poll: true });
      await settle();
      /* the reader opens another page while the read is out */
      location.hash = "#/ag";
      const other = new FakeNode("div"); other.className = "other-page"; other.textContent = "OTHER";
      main.children.forEach((c) => (c.parent = null)); main.children = []; main.appendChild(other);
      g.release();
      await polling;
      out.onlyOtherPage = main.children.length === 1 && main.firstChild === other;
      out.hasServer = text(main).includes("SRV1");
    },
    /* A poll whose fresh card says the server went offline repaints the panels, and that repaint reads in place too. */
    async serverPollOfflineFlip() {
      const server = await load("pages/server.js");
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const panel = main.byClass("panel")[0];
      const g = gate();
      state.readGate = g.p;
      state.online = false;
      state.readVersion = 2;
      server.renderServer(main, "SRV1", "cpu", { poll: true });
      await settle();
      out.samePanelWhileReading = main.byClass("panel")[0] === panel;
      out.loadingWhileReading = loadingStrips(main);
      out.textWhileReading = text(panel);
      g.release();
      await settle();
      out.samePanelAfter = main.byClass("panel")[0] === panel;
      out.textAfter = text(panel);
      out.loadingAfter = loadingStrips(main);
    },
    /* A whole-grid swap started against one set of panels must not land after the grid was redrawn with others (a saved view's scope change). */
    async staleGridSwap() {
      const rip = await load("refresh-in-place.js");
      const panel = (title, body, loading) => {
        const p = new FakeNode("div"); p.className = "panel"; p.setAttribute("data-panel", title); p.setAttribute("data-title", title);
        const b = new FakeNode("div"); b.className = "panel-body"; p.appendChild(b);
        const c = new FakeNode("div"); c.className = loading ? "strip loading" : "stub-result"; c.textContent = body; b.appendChild(c);
        return p;
      };
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      live.appendChild(panel("A", "old-scope", true));
      const stagedPanel = panel("A", "stale", true);
      rip.refreshGridInPlace(live, [stagedPanel]);
      /* the scope control redraws the grid with new-scope panels before the staged panel settles */
      const fresh = panel("A", "new-scope", false);
      live.children.forEach((c) => (c.parent = null)); live.children = []; live.appendChild(fresh);
      const strip = stagedPanel.byClass("loading")[0]; strip.className = "stub-result"; strip.textContent = "stale";
      await settle();
      out.keepsNewScope = live.children.length === 1 && live.children[0] === fresh;
      out.text = text(live);
      /* with no redraw in between the swap still lands */
      const live2 = new FakeNode("div"); live2.className = "panel-grid"; live2.isRoot = true;
      live2.appendChild(panel("A", "old", true));
      const staged2 = panel("A", "next", true);
      rip.refreshGridInPlace(live2, [staged2]);
      const s2 = staged2.byClass("loading")[0]; s2.className = "stub-result"; s2.textContent = "next";
      await settle();
      out.swapsWhenUnchanged = live2.children[0] === staged2;
    },
    /* The reader's own navigation still draws fresh: the loading strip shows and the old page goes. */
    async fleetNavigation() {
      const fleet = await load("pages/fleet.js");
      const main = root();
      await fleet.renderFleet(main, {});
      const g = gate();
      state.fleetGate = g.p;
      const opening = fleet.renderFleet(main, {});
      await settle();
      out.loadingWhileReading = loadingStrips(main);
      out.hasServerWhileReading = text(main).includes("SRV1");
      g.release();
      await opening;
      out.loadingAfter = loadingStrips(main);
    },
    /* The server page: a poll keeps the panel element and its content while the read runs again, then fills it in place. */
    async serverPoll() {
      const server = await load("pages/server.js");
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const grid = main.byClass("panel-grid")[0];
      const panel = main.byClass("panel")[0];
      out.firstText = text(panel);
      const g = gate();
      state.readGate = g.p;
      state.readVersion = 2;
      server.renderServer(main, "SRV1", "cpu", { poll: true });
      await settle();
      out.sameGrid = main.byClass("panel-grid")[0] === grid;
      out.samePanel = main.byClass("panel")[0] === panel;
      out.loadingWhileReading = loadingStrips(main);
      out.textWhileReading = text(panel);
      g.release();
      await settle();
      out.samePanelAfter = main.byClass("panel")[0] === panel;
      out.panelCount = main.byClass("panel").length;
      out.textAfter = text(panel);
      out.loadingAfter = loadingStrips(main);
    },
    /* A poll whose panel read failed keeps the old content and shows the error on the panel. */
    async serverPollFails() {
      const server = await load("pages/server.js");
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const panel = main.byClass("panel")[0];
      state.readFail = true;
      server.renderServer(main, "SRV1", "cpu", { poll: true });
      await settle();
      out.samePanel = main.byClass("panel")[0] === panel;
      out.stillShowsOld = text(panel).includes("value-1");
      out.errors = refreshErrors(panel);
      out.loading = loadingStrips(main);
      state.readFail = false;
      state.readVersion = 3;
      server.renderServer(main, "SRV1", "cpu", { poll: true });
      await settle();
      out.errorsAfterRecovery = refreshErrors(main).length;
      out.textAfterRecovery = text(panel);
    },
    /* A panel hidden because it does not apply to this server (hideWhenNotCollected) leaves its loading strip inside the hidden
       element. It must not hold the poll: the other panels still refresh in place. */
    async hiddenPanelPoll() {
      const rip = await load("refresh-in-place.js");
      const panel = (title, body, hidden) => {
        const p = new FakeNode("div"); p.className = "panel"; p.setAttribute("data-panel", title); p.setAttribute("data-title", title); p.hidden = hidden;
        const b = new FakeNode("div"); b.className = "panel-body"; p.appendChild(b);
        const c = new FakeNode("div"); c.className = hidden ? "strip loading" : "stub-result"; c.textContent = body; b.appendChild(c);
        return p;
      };
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      const hiddenLive = panel("Instance CPU", "Loading", true);
      const shownLive = panel("Stats", "old", false);
      live.appendChild(hiddenLive); live.appendChild(shownLive);
      rip.refreshGridInPlace(live, [panel("Instance CPU", "Loading", true), panel("Stats", "new", false)]);
      await settle();
      out.sameShown = live.children[1] === shownLive;
      out.sameHidden = live.children[0] === hiddenLive;
      out.textAfter = text(shownLive);
    },
    /* #7934: the whole-grid swap (a different set of panels) waits for every staged panel to draw. A panel that hides itself
       (hideWhenNotCollected) sets `hidden` and `style.display` and leaves its loading strip, so when it is the last to answer the
       only change is to its attributes. The swap must still land. */
    async hiddenLastPanelSwap() {
      const rip = await load("refresh-in-place.js");
      const panel = (title, body, loading) => {
        const p = new FakeNode("div"); p.className = "panel"; p.setAttribute("data-panel", title); p.setAttribute("data-title", title);
        const b = new FakeNode("div"); b.className = "panel-body"; p.appendChild(b);
        const c = new FakeNode("div"); c.className = loading ? "strip loading" : "stub-result"; c.textContent = body; b.appendChild(c);
        return p;
      };
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      live.appendChild(panel("Stats", "old", false));
      const stats = panel("Stats", "Loading", true);
      const cpu = panel("Instance CPU", "Loading", true);
      let doneRuns = 0;
      rip.whenSettled([stats, cpu], () => { doneRuns++; });
      rip.refreshGridInPlace(live, [stats, cpu]);
      /* the Stats panel answers first and draws */
      const strip = stats.byClass("loading")[0]; strip.className = "stub-result"; strip.textContent = "new";
      await settle();
      out.swappedBeforeHide = live.children[0] === stats;
      /* the Instance CPU panel answers last, as not collected: it hides itself the way panels.js does, and nothing else changes */
      cpu.style.display = "none";
      cpu.hidden = true;
      await settle();
      out.doneRuns = doneRuns;
      out.swapped = live.children.length === 2 && live.children[0] === stats && live.children[1] === cpu;
      out.textAfter = text(live);
    },
    /* #7534: a lone half-width panel carries `span-solo` on the live grid. A poll must still take the per-panel path (the same elements
       stay) and the panel must keep the mark. */
    async soloPanelPoll() {
      const rip = await load("refresh-in-place.js");
      const layout = await load("panel-layout.js");
      const withClasses = (n) => {
        n.classList = {
          toggle(c, force) {
            const set = new Set(n.className.split(/\s+/).filter(Boolean));
            if (force) set.add(c); else set.delete(c);
            n.className = [...set].join(" ");
          },
        };
        return n;
      };
      const panel = (title, body, cls) => {
        const p = withClasses(new FakeNode("div")); p.className = cls; p.setAttribute("data-panel", title); p.setAttribute("data-title", title);
        const b = new FakeNode("div"); b.className = "panel-body"; p.appendChild(b);
        const c = new FakeNode("div"); c.className = "stub-result"; c.textContent = body; b.appendChild(c);
        return p;
      };
      const build = (body) => [panel("Wide", body, "panel card span-2"), panel("Lone", body, "panel card")];
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      const liveUnits = build("old");
      liveUnits.forEach((u) => live.appendChild(u));
      layout.soloPanels(live);
      out.markedBefore = (" " + liveUnits[1].className + " ").includes(" span-solo ");
      rip.refreshGridInPlace(live, build("new"));
      await settle();
      out.sameWide = live.children[0] === liveUnits[0];
      out.sameLone = live.children[1] === liveUnits[1];
      out.loneText = text(liveUnits[1]);
      out.loneClass = liveUnits[1].className;
      out.wideClass = liveUnits[0].className;
    },
    /* The reader's own navigation (the same tab again, as a click or a range change does) draws a fresh grid with a loading strip. */
    async serverNavigation() {
      const server = await load("pages/server.js");
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const panel = main.byClass("panel")[0];
      const g = gate();
      state.readGate = g.p;
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      out.samePanel = main.byClass("panel")[0] === panel;
      out.loadingWhileReading = loadingStrips(main);
      g.release();
      await settle();
      out.loadingAfter = loadingStrips(main);
    },
    /* #7942: a saved view's panel (it reads through a gate, so a busy refusal is sent once more after the Retry-After) polled while the
       service answers 429. During the wait the panel on screen keeps its data: the "Retrying in N seconds" notice is not a drawn panel, so
       the swap waits for the second answer. The wait counts as a read of the page, so the footer is not stamped and the next poll is not
       planned before that answer. */
    async busyRetryPoll() {
      const rip = await load("refresh-in-place.js");
      const panels = await load("panels.js");
      const util = await load("util.js");
      const busyRetryTimers = [];
      util.busyRetryClock.setTimeout = (fn, ms) => { const timer = { fn, ms, cleared: false }; busyRetryTimers.push(timer); return timer; };
      util.busyRetryClock.clearTimeout = (timer) => { if (timer) timer.cleared = true; };
      const gate = (start) => start(); /* a saved view's read gate with every slot free */
      const desc = { read: "get_stub", params: { server: "SRV1" }, title: "Stub panel", render: (d) => util.el("div", { class: "stub-result", text: d.value }) };
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      live.appendChild(panels.renderPanel(desc, undefined, gate));
      await settle();
      const livePanel = live.children[0];
      out.firstText = text(livePanel);
      state.busyOnce = true;
      state.readVersion = 2;
      rip.refreshGridInPlace(live, [panels.renderPanel(desc, undefined, gate)]);
      await settle();
      out.samePanel = live.children[0] === livePanel;
      out.textDuringWait = text(livePanel);
      out.inFlightDuringWait = util.hasInFlightReads();
      /* #8417: the Retry-After wait runs on util's busyRetryClock, which this scenario put its own timer under before the refused read; the
         harness fires it here, in place of waiting on wall-clock time. */
      for (const timer of busyRetryTimers.splice(0)) if (!timer.cleared) timer.fn();
      await settle();
      out.textAfter = text(livePanel);
      out.inFlightAfter = util.hasInFlightReads();
      out.loadingAfter = loadingStrips(live);
      out.readCalls = state.readCalls;
    },
    /* #11848 part B: a panel that is loading holds the height of its viz (a class by kind, which app.css gives a min-height), and drops the class
       the moment it draws, so an empty panel shrinks once. A panel with its own render function has no known height and gets no class. */
    async loadingHeight() {
      const panels = await load("panels.js");
      const util = await load("util.js");
      const bodyOf = (panel) => panel.byClass("panel-body")[0];
      const g = gate();
      state.readGate = g.p;
      const kinds = ["line", "stat", "table", "bandlist"];
      const built = kinds.map((viz) => panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: viz + " panel", viz }));
      built.push(panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "own", render: (d) => util.el("div", { text: d.value }) }));
      out.loading = built.map((p) => bodyOf(p).className);
      g.release();
      await settle();
      out.drawn = built.map((p) => bodyOf(p).className);
      out.stillLoading = built.map((p) => loadingStrips(p));
      /* an empty answer and a failed one drop the class too */
      state.readGate = null;
      state.readFail = true;
      const failed = panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "failed", viz: "line" });
      out.failedLoading = bodyOf(failed).className;
      await settle();
      out.failedAfter = bodyOf(failed).className;
    },
    /* #11848 part C: the panels of one poll that settle within a frame swap in one batch, so the page lays out once, not once per panel
       (keepScroll's forced layout reads offsetHeight). A pass cancelled before its frame paints nothing. */
    async batchedSwap() {
      const rip = await load("refresh-in-place.js");
      const panels = await load("panels.js");
      const util = await load("util.js");
      let layouts = 0;
      globalThis.document.documentElement = { get offsetHeight() { layouts++; return 0; } };
      globalThis.scrollY = 120;
      const frames = [];
      globalThis.requestAnimationFrame = (fn) => frames.push(fn);
      const runFrames = () => frames.splice(0).forEach((f) => f());
      const titles = ["A", "B", "C"];
      const build = () => titles.map((t) => panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: t, render: (d) => util.el("div", { class: "stub-result", text: d.value }) }));
      const live = new FakeNode("div"); live.className = "panel-grid"; live.isRoot = true;
      build().forEach((p) => live.appendChild(p));
      await settle();
      const livePanels = live.children.slice();
      out.liveText = livePanels.map(text);
      /* three panels answer together, the frame has not come yet */
      state.readVersion = 2;
      const g = gate();
      state.readGate = g.p;
      rip.refreshGridInPlace(live, build());
      g.release();
      await settle();
      out.textBeforeFrame = livePanels.map(text);
      out.layoutsBeforeFrame = layouts;
      out.framesRequested = frames.length;
      runFrames();
      out.textAfterFrame = livePanels.map(text);
      out.layoutsAfterFrame = layouts;
      out.sameElements = live.children.every((c, i) => c === livePanels[i]);
      /* a pass cancelled after its panels settled and before the frame paints nothing */
      state.readVersion = 3;
      const g2 = gate();
      state.readGate = g2.p;
      const cancel = rip.refreshGridInPlace(live, build());
      g2.release();
      await settle();
      cancel();
      const layoutsBefore = layouts;
      runFrames();
      out.textAfterCancelled = livePanels.map(text);
      out.layoutsForCancelled = layouts - layoutsBefore;
    },
    /* #11930: a trend chart reserves the height it draws (the plot, the legend and, when it says what a point covers, the note line), and the
       Queries tab's trend panels keep that height when they end empty, so the panels below do not move. A table that opts in keeps its own. */
    async holdHeight() {
      const panels = await load("panels.js");
      const bodyOf = (panel) => panel.byClass("panel-body")[0];
      const line = (extra) => panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "trend", viz: "line", rowsKey: "trend", xKey: "time", series: [{ key: "value", label: "v" }], emptyText: "No points.", ...extra });
      const table = (extra) => panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "grid", viz: "table", rowsKey: "rows", columns: [{ key: "a", label: "A" }], emptyText: "No rows.", ...extra });
      out.loadingNote = bodyOf(line({ noteKind: "summed" })).className;
      out.loadingPlain = bodyOf(line({})).className;
      state.readBody = { status: "empty", message: "Query Store is off." };
      const built = [line({ noteKind: "summed", holdHeight: true }), line({ noteKind: "summed" }), line({ holdHeight: true }), table({ holdHeight: true }), table({})];
      await settle();
      out.emptyEnvelope = built.map((p) => bodyOf(p).className);
      state.readBody = { trend: [] };
      const noPoints = line({ noteKind: "summed", holdHeight: true });
      const noPointsPlain = line({ noteKind: "summed" });
      await settle();
      out.emptyLine = [bodyOf(noPoints).className, bodyOf(noPointsPlain).className];
      state.readBody = null;
      state.readFail = true;
      const failed = line({ noteKind: "summed", holdHeight: true });
      await settle();
      out.failedHeld = bodyOf(failed).className;
    },
    /* #11930: while Active Queries reads its snapshot list the slot holds the placeholder card handed to it, not a loading line, and the grid replaces it. */
    async activeQueriesPlaceholder() {
      const snapshots = await load("pages/active-snapshots.js");
      const util = await load("util.js");
      const placeholder = util.el("div", { class: "panel card", text: "placeholder" });
      const grid = util.el("div", { class: "panel card", text: "grid" });
      const slot = snapshots.activeQueriesSnapshotSlot("SRV1", { hours: 1 }, "", {}, () => grid, () => placeholder);
      /* a second slot with its own grid node, since a node can sit under one parent only */
      out.firstChildIsPlaceholder = slot.children[0].children[0] === placeholder;
      out.loadingLinesBefore = loadingStrips(slot);
      const plain = snapshots.activeQueriesSnapshotSlot("SRV1", { hours: 1 }, "", {}, () => util.el("div", { class: "panel card", text: "grid" }));
      out.plainHasLoadingLine = loadingStrips(plain);
      await settle();
      out.replacedByGrid = slot.children[0].children.length === 1 && slot.children[0].children[0] === grid;
    },
    /* #11930: the Queries tab wraps its panels in lazyPanels, so the box a reader sees first is the placeholder (lazy-panels.js), not the shell
       the panel draws once it comes near. The real tab is built, its placeholders put on a grid that sits in view, and each is swapped for its
       panel through the shipped watchLazyGrid. Each panel's placeholder body must carry the class its realized shell's body carries (the viz
       height and the note line of a trend), and Active Queries' placeholder holds the picker row its card draws under the title. */
    async queriesLazyShells() {
      globalThis.IntersectionObserver = class { observe() {} unobserve() {} disconnect() {} };
      FakeNode.prototype.getBoundingClientRect = () => ({ top: 0, bottom: 100, height: 100 });
      globalThis.innerHeight = 800;
      const real = await load("pages/server-tabs-real.js");
      const lazy = await load("lazy-panels.js");
      const tab = real.findServerTab("queries", real.SERVER_TABS);
      const built = tab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false }).flat();
      const asked = ["Active Queries", "Query Duration Trend", "Executions per Second", "Procedure Duration Trend", "Top Queries"];
      const grid = new FakeNode("div");
      built.forEach((n) => grid.appendChild(n));
      const first = (n, cls) => n.byClass(cls)[0] || null;
      const shellOf = (n) => ({ body: first(n, "panel-body") ? first(n, "panel-body").className : null, picker: !!first(n, "picker-row") });
      const holes = built.map((n, i) => ({ i, title: n.getAttribute("data-title") })).filter((x) => asked.includes(x.title));
      const before = holes.map((h) => ({ title: h.title, ...shellOf(built[h.i]) }));
      lazy.watchLazyGrid(grid);
      out.stillPlaceholders = grid.children.filter((n) => built.includes(n)).length;
      out.panels = holes.map((h, k) => ({ title: h.title, placeholder: before[k], realized: shellOf(grid.children[h.i]) }));
    },
    /* #11970: the Queries tab is built and its panels are all in view. The first two Query Store reads (clutter and regressions) are held and never
       answer. The heatmap's and the plan corrections' reads must still be sent: a panel in view does not wait for another panel's slow read. */
    async queriesFirstOpenReads() {
      globalThis.IntersectionObserver = class { observe() {} unobserve() {} disconnect() {} };
      FakeNode.prototype.getBoundingClientRect = () => ({ top: 0, bottom: 100, height: 100 });
      globalThis.innerHeight = 800;
      const real = await load("pages/server-tabs-real.js");
      const lazy = await load("lazy-panels.js");
      const tab = real.findServerTab("queries", real.SERVER_TABS);
      const built = tab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false }).flat();
      const grid = new FakeNode("div");
      built.forEach((n) => grid.appendChild(n));
      state.held = ["get_query_store_clutter", "get_query_store_regressions"];
      state.heldGate = gate().p;
      lazy.watchLazyGrid(grid);
      await settle();
      out.reads = state.reads.slice();
    },
    /* #11969: a first open of a server whose fleet read is slow. The tab bar of the default set is on the page before the card arrives, and
       the card's arrival leaves it as it was, so the slot is as tall at the first paint as at the last. */
    async subtabStripBeforeCard() {
      const server = await load("pages/server.js");
      const g = gate();
      state.fleetGate = g.p;
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const shape = () => {
        const slot = main.byClass("subtabs-slot")[0];
        return { slotClass: slot.className, bars: slot.byClass("subtabs").length, tabs: slot.byClass("subtab").map((t) => t.textContent), loading: slot.byClass("loading").length };
      };
      out.before = shape();
      out.fleetCallsBefore = state.fleetCalls;
      g.release();
      await settle();
      out.after = shape();
    },
    /* Two servers opened one after the other while the fleet read is out. The first one's card changes its tab set, so its late answer would
       draw its panels under the second server's header if the page did not drop it. */
    async secondServerBeforeFirstCard() {
      const server = await load("pages/server.js");
      state.cards = [{ ...card(), is_postgres: true }, { ...card(), server_id: 8, server_name: "SRV2", display_name: "SRV2" }];
      const g = gate();
      state.fleetGate = g.p;
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      location.hash = "#/server/SRV2/cpu";
      server.renderServer(main, "SRV2", "cpu", {});
      await settle();
      const sent = state.stubUrls.length;
      g.release();
      await settle();
      out.sentBefore = state.stubUrls.slice(0, sent);
      out.sentAfter = state.stubUrls.slice(sent);
    },
    /* #11981: the four Queries panels below the fold (Query Store Clutter, Query Heatmap, Long Query Completions, Plan Corrections) hold a loading height
       near their loaded one, the same on the placeholder and on the panel it becomes, and the heatmap, a chart, keeps it when it ends empty while the
       tables drop it. */
    async queriesLowerPanelHeights() {
      globalThis.IntersectionObserver = class { observe() {} unobserve() {} disconnect() {} };
      FakeNode.prototype.getBoundingClientRect = () => ({ top: 0, bottom: 100, height: 100 });
      globalThis.innerHeight = 800;
      const real = await load("pages/server-tabs-real.js");
      const lazy = await load("lazy-panels.js");
      const tab = real.findServerTab("queries", real.SERVER_TABS);
      const built = tab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false }).flat();
      const asked = ["Query Store Clutter", "Query Heatmap", "Long Query Completions", "Plan Corrections"];
      const grid = new FakeNode("div");
      built.forEach((n) => grid.appendChild(n));
      const first = (n, cls) => n.byClass(cls)[0] || null;
      const shellOf = (n) => ({ body: first(n, "panel-body").className, reserve: !!first(n, "picker-row-reserve"), picker: !!first(n, "picker-row") });
      const holes = built.map((n, i) => ({ i, title: n.getAttribute("data-title") })).filter((x) => asked.includes(x.title));
      const before = holes.map((h) => ({ title: h.title, ...shellOf(built[h.i]) }));
      state.toolBody = { status: "empty", message: "Nothing here." };
      lazy.watchLazyGrid(grid);
      const loading = holes.map((h, k) => ({ title: h.title, placeholder: before[k], realized: shellOf(grid.children[h.i]) }));
      await settle();
      out.panels = loading;
      out.afterEmpty = holes.map((h) => ({ title: h.title, body: first(grid.children[h.i], "panel-body").className }));
    },
    /* #11981: the card's arrival draws the tab bar again over the one drawn before it. A note with the same text stays the node it was. */
    async tabNoteKeptForCard() {
      const tabs = await load("pages/server-tabs.js");
      tabs.SERVER_TABS[0].note = "This tab reads only part of the range.";
      const server = await load("pages/server.js");
      const g = gate();
      state.fleetGate = g.p;
      const main = root();
      server.renderServer(main, "SRV1", "cpu", {});
      await settle();
      const noteOf = () => main.byClass("tab-note-slot")[0].children[0] || null;
      const noteBefore = noteOf();
      out.noteBeforeText = noteBefore ? noteBefore.textContent : null;
      g.release();
      await settle();
      const noteAfter = noteOf();
      out.sameNode = !!noteBefore && noteBefore === noteAfter;
      out.stillOnPage = !!noteAfter && noteAfter.isConnected;
    },
    /* #11930: the slot above the panels holds the tab bar's place before the fleet card arrives, with the note's line for a tab that always has one. */
    async subtabSlot() {
      const real = await load("pages/server-tabs-real.js");
      out.queriesHasNote = real.tabAlwaysHasNote("queries");
      out.overviewHasNote = real.tabAlwaysHasNote("overview");
      out.unknownHasNote = real.tabAlwaysHasNote("no-such-tab");
      out.mixedHasNote = real.tabAlwaysHasNote("activity");
      const server = await load("pages/server.js");
      const noted = root();
      server.renderServer(noted, "SRV1", "cpu", {});
      out.notedSlot = noted.byClass("subtabs-slot")[0].className;
      const plain = root();
      server.renderServer(plain, "SRV1", "other", {});
      out.plainSlot = plain.byClass("subtabs-slot")[0].className;
    },
    /* #12569: a loading stat panel draws a blank tile for each tile the loaded panel draws, in the same grid columns, so the tiles keep their places when
       the answer arrives. The list has a tile whose value is absent (it keeps its slot), one that needs a value the page knows (the engine, so it has no
       tile here) and a page-cut flag (no tile). The grid's width is the stand-in observer's, the same for both states. */
    async statLoadingTiles() {
      globalThis.getComputedStyle = () => ({ columnGap: "12px" });
      globalThis.ResizeObserver = class { constructor(cb) { this.cb = cb; } observe(grid) { grid.clientWidth = 1000; this.cb(); } };
      const panels = await load("panels.js");
      const tile = (key, label, extra) => ({ key, label, format: "int", ...extra });
      const stats = [
        tile("a", "Alpha"), tile("b", "Beta"), tile("c", "Gamma", { format: "text", small: true }), tile("d", "Delta"), tile("e", "Epsilon"), tile("f", "Zeta"),
        tile("absent", "Absent value"),
        tile("g", "Needs the engine", { showWhen: { key: "engine", equals: 5 } }),
        tile("cut", "Page cut", { pageCut: "The window held more than this page." }),
      ];
      const shape = (panel) => {
        const grid = panel.byClass("stats")[0];
        return {
          labels: panel.byClass("stat").map((t) => t.byClass("label")[0].textContent),
          columns: grid && grid.style.gridTemplateColumns ? grid.style.gridTemplateColumns : null,
          loading: loadingStrips(panel),
          body: panel.byClass("panel-body")[0].className,
        };
      };
      const g = gate();
      state.readGate = g.p;
      state.readBody = { a: 1, b: 2, c: "text", d: 4, e: 5, f: 6, absent: null, g: 7, cut: false, engine: 3 };
      const panel = panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "tiles", viz: "stat", stats, placeholderData: { engine: 3 } });
      out.loading = shape(panel);
      g.release();
      await settle();
      out.loaded = shape(panel);
    },
    /* #12569: a stat panel whose tile count the answer decides (a sentence, a drop-when-empty stat, a stat that needs a value the page does not know)
       keeps the plain loading strip. */
    async statLoadingStrips() {
      const panels = await load("panels.js");
      const tile = (key, label, extra) => ({ key, label, format: "int", ...extra });
      const plain = [tile("a", "Alpha"), tile("b", "Beta"), tile("c", "Gamma")];
      state.readGate = gate().p;
      const shape = (extra) => {
        const panel = panels.renderPanel({ read: "get_stub", params: { server: "SRV1" }, title: "tiles", viz: "stat", ...extra });
        return { tiles: panel.byClass("stat").length, loading: loadingStrips(panel), body: panel.byClass("panel-body")[0].className };
      };
      out.sentence = shape({ stats: [...plain, tile("s", "Summary", { format: "text", sentence: true })] });
      out.hideWhenEmpty = shape({ stats: [...plain, tile("e", "Dropped when empty", { hideWhenEmpty: true })] });
      out.unknownEngine = shape({ stats: [...plain, tile("x", "Hidden on an engine", { hideWhen: { key: "engine", equals: 5 } })] });
    },
    /* #12569: the Overview's Server Properties panel on the real tab. Its blank tiles are the tiles the answer draws, in the same columns, and an answer
       with one figure absent keeps that tile. An Azure SQL Database draws its own tiles and a page that knows no edition draws the SQL Server set. The tab's other reads are held. */
    async serverPropertiesTiles() {
      globalThis.getComputedStyle = () => ({ columnGap: "12px" });
      globalThis.ResizeObserver = class { constructor(cb) { this.cb = cb; } observe(grid) { grid.clientWidth = 1000; this.cb(); } };
      const real = await load("pages/server-tabs-real.js");
      const tab = real.findServerTab("overview", real.SERVER_TABS);
      state.held = ["get_server_summary", "get_analysis_findings", "get_daily_summary_range", "get_cpu_utilization", "get_server_trend", "get_blocking_trend", "get_deadlock_trend", "get_memory_trend", "get_file_io_trend", "get_overview_baselines"];
      state.heldGate = gate().p;
      const propertiesOf = (known) => tab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false, placeholderData: known }).flat().find((n) => n.getAttribute("data-title") === "Server Properties");
      const shape = (panel) => {
        const grid = panel.byClass("stats")[0];
        return {
          labels: panel.byClass("stat").map((t) => t.byClass("label")[0].textContent),
          values: panel.byClass("stat").map((t) => t.byClass("value")[0].textContent),
          columns: grid && grid.style.gridTemplateColumns ? grid.style.gridTemplateColumns : null,
          loading: loadingStrips(panel),
          body: panel.byClass("panel-body")[0].className,
        };
      };
      const answer = { product_version: "17.0.1", edition: "Developer", product_level: "RTM", product_update_level: "CU1", cpu_count: 8, socket_count: 1, cores_per_socket: 4, hyperthread_ratio: 8, physical_memory_mb: 16384, is_clustered: false, is_hadr_enabled: false, engine_edition: 3, service_objective: null, vcore_count: null };
      state.toolBody = answer;
      const panel = propertiesOf({ engine_edition: 3 });
      out.loading = shape(panel);
      await settle();
      out.loaded = shape(panel);
      state.toolBody = { ...answer, socket_count: null };
      const absent = propertiesOf({ engine_edition: 3 });
      await settle();
      out.loadedWithAbsent = shape(absent);
      state.toolBody = { ...answer, engine_edition: 5, socket_count: null, cores_per_socket: null, hyperthread_ratio: null, physical_memory_mb: null, service_objective: "S3", vcore_count: 4 };
      const azure = propertiesOf({ engine_edition: 5 });
      out.azureLoading = shape(azure);
      await settle();
      out.azureLoaded = shape(azure);
      state.toolBody = answer;
      out.noCardLoading = shape(propertiesOf(null));
    },
    /* #12569: the Overview timeline and the SQL Server Analysis Findings grid hold a height near the one they draw while they load, the PostgreSQL
       Overview's findings keep the table height, and the stat panels keep the stat height class. The tab's reads are held and never answer. */
    async overviewNeighbourHeights() {
      const real = await load("pages/server-tabs-real.js");
      const tab = real.findServerTab("overview", real.SERVER_TABS);
      state.held = ["get_server_summary", "get_server_properties", "get_analysis_findings", "get_daily_summary_range", "get_cpu_utilization", "get_server_trend", "get_blocking_trend", "get_deadlock_trend", "get_memory_trend", "get_file_io_trend", "get_overview_baselines"];
      state.heldGate = gate().p;
      const built = tab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false }).flat();
      const bodyOf = (title) => built.find((n) => n.getAttribute("data-title") === title).byClass("panel-body")[0].className;
      out.timeline = bodyOf("Overview timeline");
      out.findings = bodyOf("Analysis Findings");
      out.overview = bodyOf("Overview");
      out.properties = bodyOf("Server Properties");
      const pgTab = real.findServerTab("overview", real.POSTGRES_TABS);
      const pgBuilt = pgTab.build("SRV1", { hours: 24, label: "last 24 hours", offline: false, aurora: false }).flat();
      out.pgFindings = pgBuilt.find((n) => n.getAttribute("data-title") === "Analysis Findings").byClass("panel-body")[0].className;
    },
  };
  if (!scenarios[scenario]) throw new Error("unknown scenario " + scenario);
  await scenarios[scenario]();
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}
console.log(JSON.stringify(out));
process.exit(0);
