/* #9960: runs a saved Custom View dashboard and a saved notebook (pages/views.js renderView) with the shipped views.js, compose.js, charts.js,
   panels.js and util.js against a scripted service whose /api/fleet answer is held until the harness releases it, and prints as one line of
   JSON what the page had sent, drawn and settled BEFORE the release and after it. A view whose scope does not come from the fleet's server
   names sends its panel runs while the roll-up is still held, and fills its scope picker when it lands; a view whose scope is worked out
   from those names (a saved server variable, panels all filtered to one server) still waits for it. ViewPanelsStartWithoutFleetBehaviourTests
   starts it as
       node view-panels-fleet-wait-harness.mjs <path to wwwroot/js>
   The whole js tree is copied into a scratch folder first (#5279). Only the DOM and fetch are stand-ins. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { turns } from "./harness-wait.mjs";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.style = {};
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.listeners = {};
    this.parent = null;
    this._text = text == null ? "" : String(text);
    this.className = "";
    this.value = "";
    this.checked = false;
  }
  get parentNode() { return this.parent; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot === true; }
  closest(tag) { for (let n = this; n; n = n.parent) if (n.tag === tag) return n; return null; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    this.children.push(c);
    return c;
  }
  insertBefore(c, ref) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(c);
    else this.children.splice(i, 0, c);
    return c;
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, stopPropagation() {}, target: this, ...e }); }
  setPointerCapture() {}
  focus() {}
  get offsetWidth() { return 1000; }
  get offsetHeight() { return 320; }
  getBoundingClientRect() { return { left: 0, top: 0, width: 1000, height: 320 }; }
}
globalThis.Node = FakeNode;
globalThis.document = {
  body: new FakeNode("body"),
  documentElement: { offsetHeight: 0 },
  querySelectorAll: () => [],
  createElement: (t) => new FakeNode(t),
  createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeNode("#text", t),
  createDocumentFragment: () => new FakeNode("#fragment"),
  addEventListener() {},
  removeEventListener() {},
};
Object.defineProperty(globalThis, "scrollY", { get: () => 0, configurable: true });
globalThis.scrollTo = () => {};
/* The page watches a refreshing panel for its loading strip to go; here the watcher checks on a short timer instead. */
globalThis.MutationObserver = class {
  constructor(fn) { this.fn = fn; this.timer = null; }
  observe() { if (!this.timer) { this.timer = setInterval(() => this.fn(), 5); this.timer.unref(); } }
  disconnect() { clearInterval(this.timer); this.timer = null; }
};
globalThis.location = { hash: "#/view/v" };

/* The scripted service. `views` is the saved views by id; every compose run is answered at once and recorded; /api/fleet is answered only
   when the harness releases the gate the open put in place (with a 200 and two servers, or a 500 for the failing case), and every request
   for it is counted. */
const views = new Map();
const calls = [];
let fleetFetches = 0;
let gate = null;
const reply = (status, body) => ({ status, ok: status >= 200 && status < 300, headers: { get: () => null }, text: async () => JSON.stringify(body) });
const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
const MIN = 60000;
const lineRows = () => Array.from({ length: 5 }, (_, i) => [["AAA", 1000 + i * 100]].map(([w, v]) => ({ bucket: new Date(T0 + i * MIN).toISOString().slice(0, 19), wait: w, value: v }))).flat();
const SOURCES = ["s1", "s2", "s3"];
let CARDS = [{ server_name: "a", display_name: "Server A" }, { server_name: "b", display_name: "Server B" }];
globalThis.fetch = async (url, init) => {
  const u = new URL(String(url), "http://viewer.test");
  if (u.pathname === "/api/session") return reply(200, { can_edit: true });
  if (u.pathname === "/api/catalog") {
    return reply(200, { reads: [], viz: [], compose: { measures: SOURCES.map((s) => ({ source: s, measure: "m", label: s })), dimensions: [], annotationSources: [] } });
  }
  if (u.pathname === "/api/fleet") {
    fleetFetches++;
    const status = await gate.promise;
    return status === 200 ? reply(200, { cards: CARDS }) : reply(status, { error: "the roll-up failed" });
  }
  if (u.pathname.startsWith("/api/views/")) {
    const v = views.get(decodeURIComponent(u.pathname.slice("/api/views/".length)));
    return v ? reply(200, v) : reply(404, { error: "no such view" });
  }
  if (u.pathname === "/api/compose/run") {
    const body = JSON.parse(init.body);
    calls.push({ source: body.panel.source, server: body.server ?? null, values: body.values ?? null, filters: (body.panel.filters || []).length });
    return reply(200, { sql: "select 1", rows: lineRows() });
  }
  return reply(404, { error: "not scripted" });
};
process.on("unhandledRejection", (e) => { if (process.env.HARNESS_DEBUG) console.error(String(e && e.stack)); });

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "view-panels-fleet-wait-"));
let views_js;
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  views_js = await import(pathToFileURL(path.join(scratch, "pages", "views.js")).href);
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const all = (n, out = []) => { out.push(n); for (const c of n.children) all(c, out); return out; };
const flush = async () => { await turns(40); };
const cls = (n) => n.attrs.class || n.className || "";
const dashPanel = (title, source, filters) => ({ title, source, viz: "line", measure: "m", groupBy: ["wait"], ...(filters ? { filters } : {}) });
const cell = (title, source, filters) => ({ type: "panel", ...dashPanel(title, source, filters) });
const serverEq = (v) => [{ dimension: "server", op: "eq", value: v }];
const serverVariable = (v) => [{ name: "server", dimension: "server", default: v }];
const dbVariable = { name: "db", dimension: "database", default: "x" };
const summarize = (list) => list.map((c) => ({ source: c.source, server: c.server, values: c.values, filters: c.filters }));
const pickerRows = (main) => all(main).filter((n) => cls(n) === "scope-item").map((n) => n.textContent);
const pickerChecked = (main) => all(main).filter((n) => cls(n) === "scope-item").filter((n) => n.children[0].checked).map((n) => n.textContent);
const pickerRow = (main, label) => all(main).find((n) => cls(n) === "scope-item" && n.textContent === label);
const noteText = (main) => (all(main).find((n) => cls(n).includes("view-scope-note")) || { textContent: null }).textContent;
const sources = (id) => (views.get(id).definition.panels || views.get(id).definition.cells).map((p) => p.source);

/* Opens `id` (a fresh page, or a poll over the page already in `main`) with the fleet held, and reports what the page had done before the
   release and after it. `release` is the status the held /api/fleet request answers with. */
async function open(id, definition, { release = 200, main = null, opts, whileHeld = null, leaveBeforeRelease = false } = {}) {
  if (definition) views.set(id, { id, name: id, definition });
  location.hash = "#/view/" + id;
  gate = {};
  gate.promise = new Promise((r) => { gate.release = r; });
  fleetFetches = 0;
  calls.length = 0;
  main ||= Object.assign(new FakeNode("main"), { isRoot: true });
  let settled = false;
  const done = views_js.renderView(main, id, opts).then(() => { settled = true; }, (e) => { settled = "threw: " + e; });
  await flush();
  const before = { calls: summarize(calls), settled, fleetFetches, rows: pickerRows(main), note: noteText(main) };
  if (whileHeld) await whileHeld(main);
  const beforeRelease = { ...before, afterWhileHeld: summarize(calls) };
  if (leaveBeforeRelease) location.hash = "#/somewhere-else";
  gate.release(release);
  await done;
  await flush();
  const result = { before: beforeRelease, after: { calls: summarize(calls), settled, fleetFetches, rows: pickerRows(main), checked: pickerChecked(main), note: noteText(main) } };
  Object.defineProperty(result, "main", { value: main, enumerable: false });
  return result;
}

const out = {};

/* A fleet view: no saved server, no panel server filter. Its panels run while the roll-up is held, each under the whole fleet; the picker
   fills when it lands, nothing re-runs, and a pick made after that runs as any scope change does. */
{
  const dash = [dashPanel("One", "s1"), dashPanel("Two", "s2"), dashPanel("Three", "s3")];
  const r = await open("fleet", { panels: dash });
  r.sources = sources("fleet");
  const callsAtRelease = r.after.calls.length;
  calls.length = 0;
  pickerRow(r.main, "Server A").children[0].fire("change");
  await flush();
  r.pick = summarize(calls);
  r.pickNote = noteText(r.main);
  r.fetchesAfterPick = fleetFetches;
  r.callsAtRelease = callsAtRelease;
  out.fleetView = r;
}

/* A scope change made while the roll-up is held (a template variable here) re-runs under the new value, and the release adds nothing. */
{
  const dash = [dashPanel("One", "s1"), dashPanel("Two", "s2")];
  const r = await open("heldChange", { panels: dash, variables: [dbVariable] }, {
    whileHeld: async (main) => {
      /* A page that is still holding its panels has no scope controls to change yet: nothing to do, and the asserts say what it did. */
      const input = all(main).find((n) => n.tag === "input" && n.attrs["aria-label"] === "db");
      if (!input) return;
      input.value = "y";
      input.fire("change");
      await flush();
    },
  });
  out.changeWhileHeld = r;
}

/* The scope a view remembers (a server the reader picked) is the scope it opens on again, so it starts without the roll-up, and the picker
   shows the pick once the roll-up lands. */
{
  const dash = [dashPanel("One", "s1"), dashPanel("Two", "s2")];
  const first = await open("remembered", { panels: dash });
  pickerRow(first.main, "Server B").children[0].fire("change");
  await flush();
  const again = await open("remembered", null);
  out.remembered = again;
}

/* A saved server variable is read against the fleet's names (value or label), so the panels wait for the roll-up and then run under the
   resolved server. A name the fleet does not list keeps the whole fleet. A remembered scope wins over the saved variable and needs no roll-up. */
{
  const dash = [dashPanel("One", "s1"), dashPanel("Two", "s2")];
  out.savedServerByLabel = await open("savedLabel", { panels: dash, variables: serverVariable("Server B") });
  out.savedServerByName = await open("savedName", { panels: dash, variables: serverVariable("a;b") });
  out.savedServerUnknown = await open("savedUnknown", { panels: dash, variables: serverVariable("Nope") });
  out.savedServerAll = await open("savedAll", { panels: dash, variables: serverVariable("All") });
  const first = await open("savedRemembered", { panels: dash, variables: serverVariable("Server B") });
  pickerRow(first.main, "Server A").children[0].fire("change");
  await flush();
  out.savedServerRemembered = await open("savedRemembered", null);
}

/* Panels that are all filtered to one server wait for the roll-up (it decides the scope, the note and how each panel runs under a pick);
   a name the fleet does not list runs them as saved under the whole fleet. */
{
  out.panelServer = await open("panelServer", { panels: [dashPanel("One", "s1", serverEq("Server A")), dashPanel("Two", "s2", serverEq("server a"))] });
  out.panelServerUnknown = await open("panelUnknown", { panels: [dashPanel("One", "s1", serverEq("Nope")), dashPanel("Two", "s2", serverEq("Nope"))] });
  out.panelServerMixed = await open("panelMixed", { panels: [dashPanel("One", "s1", serverEq("Server A")), dashPanel("Two", "s2")] });
}

/* A roll-up that fails: the fleet view's panels already ran, and the picker has only "All servers (fleet)", as it did; a view that waits for
   the names reads the whole fleet. */
{
  out.failedFleetView = await open("failedFleet", { panels: [dashPanel("One", "s1"), dashPanel("Two", "s2")] }, { release: 500 });
  out.failedFleetSaved = await open("failedSaved", { panels: [dashPanel("One", "s1")], variables: serverVariable("Server B") }, { release: 500 });
}

/* The reader leaves while a waiting view holds its panels: nothing starts when the roll-up lands. */
out.leftWhileWaiting = await open("leaver", { panels: [dashPanel("One", "s1")], variables: serverVariable("Server B") }, { leaveBeforeRelease: true });

/* A view with no panels has no scope and does not wait. */
out.noPanels = await open("empty", { panels: [] });

/* A poll over the page on screen asks for the roll-up once, and a fleet view's poll starts its panels without it. */
{
  const dash = [dashPanel("One", "s1"), dashPanel("Two", "s2")];
  const first = await open("polled", { panels: dash });
  out.poll = await open("polled", null, { main: first.main, opts: { poll: true } });
}

/* The same four shapes as a saved notebook. */
{
  const cells = (...filters) => [{ type: "markdown", text: "hello" }, cell("One", "s1", filters[0]), cell("Two", "s2", filters[1])];
  const fleet = await open("nbFleet", { kind: "notebook", cells: cells() });
  pickerRow(fleet.main, "Server A").children[0].fire("change");
  calls.length = 0;
  await flush();
  fleet.pickRuns = summarize(calls);
  out.notebookFleet = fleet;
  out.notebookSaved = await open("nbSaved", { kind: "notebook", cells: cells(), variables: serverVariable("Server B") });
  out.notebookPanelServer = await open("nbPanel", { kind: "notebook", cells: cells(serverEq("Server A"), serverEq("Server A")) });
  out.notebookFailed = await open("nbFailed", { kind: "notebook", cells: cells() }, { release: 500 });
  out.notebookLeft = await open("nbLeft", { kind: "notebook", cells: cells(), variables: serverVariable("Server B") }, { leaveBeforeRelease: true });
}

/* Two servers with one display name: a view saved for that name reads both, and panels filtered to it still name a server. */
CARDS = [{ server_name: "a", display_name: "Twin" }, { server_name: "b", display_name: "Twin" }, { server_name: "c", display_name: "Server C" }];
out.savedSharedName = await open("savedShared", { panels: [dashPanel("One", "s1")], variables: serverVariable("Twin") });
out.panelSharedName = await open("panelShared", { panels: [dashPanel("One", "s1", serverEq("Twin"))] });

console.log(JSON.stringify(out));
process.exit(0);
