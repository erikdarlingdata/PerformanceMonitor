/* #12975: runs the shipped app.js (the real router and the real editors) against a scripted service, a stand-in DOM and a history
   that keeps entries the way a browser does. Prints what one scenario saw as one line of JSON. WebUnsavedEditsBehaviourTests
   starts it as
       node web-unsaved-edits-harness.mjs <path to wwwroot/js> <view|notebook|rule|settings|daily|protection|states|schedules|servers>:<scenario>
   The js tree is copied into a scratch folder first (#5279). */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";
import { turns } from "./harness-wait.mjs";

const [jsDir, job] = process.argv.slice(-2);
const [kind, scenario] = job.split(":");
let body = null;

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
    this.disabled = false;
  }
  get parentNode() { return this.parent; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n === body; }
  closest(tag) { for (let n = this; n; n = n.parent) if (n.tag === tag) return n; return null; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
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
  replaceChildren(...nodes) { for (const c of this.children) c.parent = null; this.children = []; this._text = ""; for (const n of nodes) this.appendChild(n); }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  removeEventListener() {}
  querySelector() { return null; }
  querySelectorAll() { return []; }
  append(...cs) { cs.forEach((c) => this.appendChild(c)); }
  remove() { if (this.parent) this.parent.removeChild(this); }
  focus() { document.activeElement = this; }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, stopPropagation() {}, target: this, ...e }); }
}
body = new FakeNode("body");
const byId = {};
for (const id of ["main", "server-list", "view-list", "statusbar"]) byId[id] = body.appendChild(new FakeNode("div"));
const main = byId.main;
globalThis.Node = FakeNode;
globalThis.window = globalThis;
globalThis.document = {
  body, documentElement: new FakeNode("html"), cookie: "", hidden: false, activeElement: null,
  getElementById: (id) => byId[id] || null,
  querySelectorAll: () => [],
  querySelector: () => null,
  createElement: (t) => new FakeNode(t),
  createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeNode("#text", t),
  createDocumentFragment: () => new FakeNode("#fragment"),
  addEventListener() {},
  removeEventListener() {},
};
globalThis.MutationObserver = class { observe() {} disconnect() {} };
globalThis.scrollTo = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });
globalThis.requestAnimationFrame = () => 0;
globalThis.cancelAnimationFrame = () => {};
const store = () => { const d = {}; return { getItem: (k) => (k in d ? d[k] : null), setItem: (k, v) => { d[k] = String(v); }, removeItem: (k) => { delete d[k]; } }; };
globalThis.localStorage = store();
globalThis.sessionStorage = store();

/* The address and its history: a new hash adds an entry after the current one, Back moves, and both raise hashchange later. */
const winListeners = {};
globalThis.addEventListener = (t, fn) => { (winListeners[t] ||= []).push(fn); };
globalThis.removeEventListener = () => {};
/* #12805: the Admin editors that keep typed work in module drafts. `box` finds the one box a scenario types in. */
const ADMIN = {
  settings: { tab: "settings", action: "save-settings", box: (n) => n.attrs["data-setting"] === "cooldown_minutes" },
  daily: { tab: "settings", action: "save-daily-report", box: (n) => n.attrs["data-field"] === "daily-report-title" },
  protection: { tab: "settings", action: "save-database-protection", box: (n) => n.attrs["data-field"] === "database-protection-backup_overdue" },
  states: { tab: "states", action: "save-states", picker: "Server", box: (n) => n.attrs["aria-label"] === "Expected state of Sales" },
  schedules: { tab: "schedules", action: "save-schedules", picker: "Scope", box: (n) => n.attrs["aria-label"] === "Every (min) of wait_stats" },
  servers: { tab: "servers", box: (n) => n.attrs["data-field"] === "host" },
}[kind];
const EDIT = ADMIN ? "#/admin/" + ADMIN.tab : { view: "#/view/41/edit", notebook: "#/notebook/41/edit", rule: "#/alert-rule/41" }[kind];
const LIST = kind === "rule" ? "#/alert-rules" : "#/views";
const entries = [LIST, EDIT];
let at = 1;
let reloads = 0;
const changed = () => setTimeout(() => { for (const fn of winListeners.hashchange || []) fn({}); }, 0);
const push = (h) => { entries.splice(at + 1); entries.push(h); at++; };
globalThis.location = {
  pathname: "/", search: "", href: "http://viewer.test/", origin: "http://viewer.test",
  get hash() { return entries[at]; },
  set hash(h) { if (h === entries[at]) return; push(h); changed(); },
  reload() { reloads++; },
};
globalThis.history = {
  get length() { return entries.length; },
  pushState: (s, t, h) => push(h),
  replaceState: (s, t, h) => { entries[at] = h; },
  back: () => { const from = entries[at]; at--; if (entries[at] !== from) changed(); },
};

const reply = (status, b) => ({ status, ok: status >= 200 && status < 300, headers: { get: () => null }, text: async () => JSON.stringify(b) });
const METRIC = { source: "wait_stats", measure: "wait_ms", aggregate: "sum" };
const SAVED = {
  view: { id: 41, name: "Saved", description: "", version: 1, definition: { panels: [{ ...METRIC, viz: "line", timeBucket: "auto", span: 1, title: "" }] } },
  notebook: { id: 41, name: "Saved", description: "", version: 1, definition: { kind: "notebook", cells: [{ type: "markdown", text: "hello" }] } },
  rule: { id: 41, name: "Saved", description: "", version: 1, enabled: true, definition: { metric: { ...METRIC, hours: 1 }, predicate: { op: "gt", warnThreshold: 10 }, hysteresis: { breachSamples: 1, clearSamples: 1 }, scope: { mode: "all" } } },
}[kind];
const API = (kind === "rule" ? "/api/alerts" : "/api/views") + "/41";
let gets = 0;
const writes = [];
let putStatus = 200;
let signedOut = false;
let heldPut = null; /* set to an array to hold each save until the scenario releases it */
let heldRead = null; /* the same for each read of the Database States and Collector Schedules tabs */
let expectedState = "ONLINE"; /* what the store answers for Sales */
let everyMinutes = 1; /* and for wait_stats */
let serverList = ["SRV1", "SRV2"]; /* null fails the read of the list */
globalThis.fetch = async (url, init = {}) => {
  const u = new URL(String(url), "http://viewer.test");
  const method = (init.method || "GET").toUpperCase();
  if (signedOut) return reply(401, { error: "Signed out.", login: "/" });
  if (ADMIN && (method === "PUT" || u.pathname.startsWith("/api/collector-schedules/"))) {
    writes.push(JSON.parse(init.body));
    if (heldPut) await new Promise((r) => heldPut.push(r));
    return putStatus === 200 ? reply(200, { status: "changed" }) : reply(putStatus, { error: "refused" });
  }
  if (ADMIN && u.pathname.includes("list_servers")) {
    if (!serverList) return reply(500, { error: "The list could not be read." });
    if (!serverList.length) return reply(200, { status: "empty", message: "None are configured." });
    return reply(200, { servers: serverList.map((s) => ({ server_name: s, display_name: s })) });
  }
  if (ADMIN && ADMIN.picker && heldRead && method === "GET" && /database-states|collector-schedules/.test(u.pathname)) await new Promise((r) => heldRead.push(r));
  if (ADMIN && u.pathname.includes("get_alert_settings")) {
    return reply(200, { cooldown_minutes: 15, backup_overdue: { threshold_hours: 168 }, daily_report: { enabled: false, send_at: "07:00", time_zone: "", title: "Saved" } });
  }
  if (ADMIN && u.pathname === "/api/admin/servers") {
    return reply(200, { servers: [1, 2].map((id) => ({ server_id: id, server_name: "SRV" + id, display_name: "SRV" + id })) });
  }
  if (ADMIN && u.pathname.startsWith("/api/admin/servers/")) {
    return reply(200, { engine: "postgres", host: "host" + u.pathname.slice(-1), port: 0, username: "u", encrypt_mode: "Optional", modified_at: "token" });
  }
  if (ADMIN && method === "PATCH") {
    if (heldPut) await new Promise((r) => heldPut.push(r));
    return reply(400, { error: "refused" });
  }
  if (ADMIN && u.pathname === "/api/service-flags") return reply(200, { flags: null });
  if (ADMIN && u.pathname === "/api/database-states") {
    return reply(200, { can_edit: true, allowed_states: ["ONLINE", "OFFLINE", "RESTORING"], databases: [{ database_name: "Sales", current_state: "ONLINE", expected_state: expectedState, is_user_override: false }] });
  }
  if (ADMIN && u.pathname === "/api/collector-schedules") {
    return reply(200, { can_edit: true, collectors: [{ collector: "wait_stats", enabled: true, frequency_minutes: everyMinutes, run_at: "", retention_days: 30, default_retention_days: 30, databases: "", source: "Default" }] });
  }
  if (u.pathname === "/api/session") return reply(200, { can_edit: true, managed_store: true });
  if (u.pathname === "/api/catalog") {
    return reply(200, {
      reads: [], viz: [],
      compose: {
        measures: [{ source: "wait_stats", key: "wait_ms", measure: "wait_ms", displayName: "Wait time", label: "Wait time", kind: "measure", validAggs: ["sum"], defaultAgg: "sum", unitFamily: "duration", category: "Waits" }],
        dimensions: [], annotationSources: [],
      },
    });
  }
  if (u.pathname === "/api/fleet") return reply(200, { cards: [] });
  if (u.pathname === "/api/views" || u.pathname === "/api/alerts") return reply(200, []);
  if (u.pathname === API && method === "GET") { gets++; return reply(200, SAVED); }
  if (u.pathname === API && method === "PUT") {
    const sent = JSON.parse(init.body);
    writes.push({ name: sent.name, version: sent.version });
    if (heldPut) await new Promise((r) => heldPut.push(r));
    return putStatus === 200 ? reply(200, { ...SAVED, name: sent.name, version: sent.version + 1 }) : reply(putStatus, { error: "refused" });
  }
  return reply(404, { error: "not scripted" });
};
process.on("unhandledRejection", (e) => { if (process.env.HARNESS_DEBUG) console.error(String(e && e.stack)); });
globalThis.setInterval = () => 0;

const all = (n, out = []) => { out.push(n); for (const c of n.children) all(c, out); return out; };
const flush = async () => { await turns(60); };
const button = (text) => all(main).find((n) => n.tag === "button" && n.textContent === text);
const press = async (text) => { const b = button(text); if (!b) throw new Error("no button " + text + " in: " + main.textContent.slice(0, 400)); b.fire("click"); await flush(); };
const box = () => all(main).find((n) => ADMIN ? ADMIN.box(n) : n.tag === "input" && /^(View|Notebook|Rule) name$/.test(n.attrs["aria-label"] || ""));
const type = (text) => { const b = box(); b.value = text; b.fire(b.tag === "select" ? "change" : "input"); };
/* A settings section shows its boxes once Edit is pressed. */
const editRow = async (id) => { all(main).find((n) => n.attrs["data-server-id"] === String(id)).fire("click"); await flush(); };
const openEditor = async () => {
  if (kind === "servers") await editRow(1);
  if (kind === "settings" && button("Edit")) await press("Edit"); };
const save = async () => { all(main).find((n) => n.attrs["data-action"] === ADMIN.action).fire("click"); await flush(); };
const go = async (hash) => { location.hash = hash; await flush(); };
const redraw = async () => { for (const fn of winListeners.hashchange) fn({}); await flush(); };
const picker = () => all(main).find((n) => n.tag === "select" && n.attrs["aria-label"] === ADMIN.picker);
const pick = async (server) => { const p = picker(); p.value = server; p.fire("change"); await flush(); };
const asked = () => all(main).some((n) => n.attrs.role === "alertdialog");
const seen = () => ({ asked: asked(), hash: location.hash, typed: box() ? box().value : null });
/* Closing or reloading the tab: true when the page asks the browser to confirm. */
const tabAsks = () => { let stopped = false; if (window.onbeforeunload) window.onbeforeunload({ preventDefault() { stopped = true; } }); return stopped; };

/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "web-unsaved-edits-"));
try {
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  await import(pathToFileURL(path.join(scratch, "app.js")).href);
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}
await flush();
await openEditor();
if (!box()) throw new Error("the editor did not open: " + main.textContent.slice(0, 400));

const [FIRST, SECOND] = { settings: ["20", "25"], daily: ["First", "Second"], protection: ["200", "300"], states: ["OFFLINE", "RESTORING"], schedules: ["5", "10"] }[kind] || [];

/* Edits SRV2, redraws with `list` as the answer of the server list, and saves. */
const scopeKept = async (list) => {
  await pick("SRV2");
  type(FIRST);
  serverList = list;
  await redraw();
  const out = { server: picker() ? picker().value : null, typed: box() ? box().value : null };
  await save();
  out.sent = writes.map((w) => w.server_name ?? null);
  await redraw();
  out.afterSave = picker() ? picker().value : null;
  return out;
};

const field = (key) => all(main).find((n) => n.attrs["data-field"] === key);
const put = (key, text) => { const b = field(key); b.value = text; b.fire("input"); return b; };

const scenarios = {
  async servers() {
    const out = {};
    await editRow(2);
    out.cleanRow = seen();
    await go("#/admin/pending");
    out.cleanTab = seen();
    await go(EDIT);
    await editRow(1);

    /* Each kind of edit on its own is enough to ask. */
    out.each = {};
    for (const [key, text] of [["host", "typed"], ["port", "abc"], ["monthly_cost_usd", "abc"], ["password", "pw"], ["aws_external_id", "id"]]) {
      const was = field(key).value;
      put(key, text);
      out.each[key] = tabAsks();
      put(key, was);
      out.each[key + " put back"] = tabAsks();
    }

    put("host", "typed");
    let secret = put("password", "pw");
    let external = put("aws_external_id", "id");
    await go("#/admin");
    out.otherAddress = { ...seen(), secret: secret.value };
    await go(EDIT);
    await go("#/admin/pending");
    out.tab = seen();
    await press("Stay");
    out.stayed = { ...seen(), secret: secret.value };
    await editRow(2);
    out.row = seen();
    await press("Stay");
    out.rowStayed = { ...seen(), secret: secret.value };
    await editRow(2);
    await press("Leave without saving");
    out.rowLeft = { ...seen(), secret: secret.value, external: external.value };

    put("host", "typed");
    await go("#/admin/pending");
    await press("Cancel");
    out.cancelled = seen();
    await editRow(1);
    secret = put("password", "pw");
    external = put("aws_external_id", "id");
    await go("#/admin/pending");
    await press("Leave without saving");
    out.tabLeft = { ...seen(), secret: secret.value, external: external.value };

    /* A save that starts while the question is on screen takes it away, and does not ask while it runs. */
    await go(EDIT);
    await editRow(1);
    put("display_name", "typed");
    await editRow(2);
    out.beforeSave = seen();
    heldPut = [];
    await press("Save");
    out.saving = { ...seen(), held: heldPut.length, tabAsks: tabAsks() };
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    out.refused = { ...seen(), tabAsks: tabAsks() };

    secret = put("password", "pw");
    external = put("aws_external_id", "id");
    signedOut = true;
    await redraw();
    out.expired = { ...seen(), secret: secret.value, external: external.value, kept: main.textContent.includes("Your unsaved edits are still on this page"), signIn: main.textContent.includes("Sign in again") };
    return out;
  },
  async adminLeave() {
    const before = box().value;
    const out = { tabClean: tabAsks() };
    type(FIRST);
    type(before);
    await go("#/admin/pending");
    out.clean = { asked: asked(), hash: location.hash };
    await go(EDIT);
    await openEditor();
    type(FIRST);
    await redraw();
    out.redrawn = seen();
    out.tabDirty = tabAsks();
    await go("#/admin/pending");
    out.tab = seen();
    await press("Stay");
    await redraw();
    out.stayed = seen();
    /* The held tab click left an entry that carries the editor address, so the second Back changes the address. */
    history.back();
    history.back();
    await flush();
    out.back = seen();
    await press("Stay");
    await go("#/fleet");
    out.page = seen();
    await press("Leave without saving");
    out.left = { asked: asked(), hash: location.hash };
    await go(EDIT);
    await openEditor();
    return { ...out, before, again: seen(), tabAgain: tabAsks() };
  },
  async adminSave() {
    type(FIRST);
    heldPut = [];
    await save();
    type(SECOND);
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    const out = { during: seen(), tabDuring: tabAsks() };
    await save();
    out.tabSaved = tabAsks();
    await go("#/fleet");
    return { ...out, asked: asked(), hash: location.hash };
  },
  async adminAnswer() {
    const strips = () => all(main).filter((n) => /(^| )strip( |$)/.test(n.className)).map((n) => n.textContent);
    const before = strips();
    type(FIRST);
    await save();
    const answer = strips().filter((t) => !before.includes(t));
    await go("#/fleet");
    await go(EDIT);
    await openEditor();
    return { answers: answer.length, again: strips().filter((t) => answer.includes(t)).length };
  },
  async adminPicker() {
    const before = box().value;
    const own = picker().value;
    type(FIRST);
    await pick("SRV2");
    const out = { ask: seen(), kept: picker().value === own };
    await press("Stay");
    out.stayed = seen();
    await pick("SRV2");
    await press("Leave without saving");
    out.left = seen();
    out.server = picker().value;
    type(FIRST);
    await go("#/fleet");
    return { ...out, before, watched: seen() };
  },
  adminScopeFailed: () => scopeKept(null),
  adminScopeGone: () => scopeKept(["SRV1"]),
  adminScopeEmpty: () => scopeKept([]),
  async adminScopeLate() {
    const before = box().value;
    const scope = () => ({ server: picker().value, typed: box().value });
    const release = async () => { const reads = heldRead; heldRead = null; if (!reads.length) throw new Error("no read was held"); reads.forEach((r) => r()); await flush(); };
    await pick("SRV2");
    /* The person leaves while a redraw that would move the page is reading. */
    serverList = ["SRV1"];
    heldRead = [];
    await redraw();
    await go("#/fleet");
    await release();
    await go("#/views");
    serverList = ["SRV1", "SRV2"];
    await go(EDIT);
    const out = { before, back: scope() };
    /* An edit is made while such a redraw is reading. */
    serverList = ["SRV1"];
    heldRead = [];
    await redraw();
    type(FIRST);
    await release();
    out.typedDuringRead = scope();
    await save();
    out.sentAfterRead = writes.splice(0).map((w) => w.server_name ?? null);
    /* An edit is made in the old rows while the picked server is read. */
    serverList = ["SRV1", "SRV2"];
    await redraw();
    await pick("SRV2");
    heldRead = [];
    await pick("SRV1");
    type(FIRST);
    await release();
    out.picked = scope();
    await save();
    out.sentAfterPick = writes.splice(0).length;
    /* A save of one server is answered while the same edit is open on another. */
    type(FIRST);
    heldPut = [];
    await save();
    await pick("SRV2");
    await press("Leave without saving");
    type(FIRST);
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    out.answered = scope();
    out.stillUnsaved = tabAsks();
    return out;
  },
  async adminReset() {
    window.confirm = () => true;
    const reset = async () => { all(main).find((n) => /^reset-/.test(n.attrs["data-action"] || "")).fire("click"); await flush(); };
    const sent = () => writes.splice(0).map((w) => w.server_name ?? null);
    await pick("SRV2");
    /* Reset is pressed in the old rows while the picked server is read. */
    heldRead = [];
    await pick("SRV1");
    const reads = heldRead;
    if (!reads.length) throw new Error("no read was held");
    await reset();
    const out = { duringRead: sent() };
    heldRead = null;
    reads.forEach((r) => r());
    await flush();
    /* An edit is made while a reset runs. */
    heldPut = [];
    await reset();
    type(FIRST);
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    out.after = sent();
    out.typed = box().value;
    out.unsaved = tabAsks();
    return out;
  },
  /* The value on screen is put back while a reset or a save runs. */
  async adminPutBack() {
    window.confirm = () => true;
    const store = (v) => { if (kind === "states") expectedState = v; else everyMinutes = v; };
    const during = async (start, edit) => {
      heldPut = [];
      await start();
      edit();
      const held = heldPut;
      heldPut = null;
      return async () => { held.forEach((r) => r()); await flush(); };
    };
    const reset = async () => { all(main).find((n) => /^reset-/.test(n.attrs["data-action"] || "")).fire("click"); await flush(); };
    const look = () => ({ typed: box().value, unsaved: tabAsks() });
    const builtIn = box().value;
    store(FIRST);
    await redraw();
    const out = { before: look() };
    let answer = await during(reset, () => { type(SECOND); type(FIRST); });
    store(builtIn);
    await answer();
    out.reset = look();
    writes.length = 0;
    /* This save stores the edit, and the value it replaces is typed again before the answer. */
    answer = await during(save, () => { type(SECOND); type(builtIn); });
    store(FIRST);
    await answer();
    out.save = look();
    /* The edit equals what the store holds once the write is answered. */
    answer = await during(reset, () => { type(SECOND); type(FIRST); });
    await answer();
    out.equal = look();
    type(SECOND);
    type(FIRST);
    out.revert = look();
    return out;
  },
  /* A write of the first server is answered after SRV2 was picked, and then once more with a refusal. */
  async adminAnswerElsewhere() {
    window.confirm = () => true;
    const strips = () => all(main).filter((n) => /(^| )strip( |$)/.test(n.className)).map((n) => n.textContent);
    const own = picker().value;
    const reset = async () => { all(main).find((n) => /^reset-/.test(n.attrs["data-action"] || "")).fire("click"); await flush(); };
    const late = async (start, status) => {
      await pick(own);
      heldPut = [];
      await start();
      await pick("SRV2");
      const before = strips();
      putStatus = status;
      heldPut.forEach((r) => r());
      heldPut = null;
      await flush();
      putStatus = 200;
      return strips().filter((t) => !before.includes(t));
    };
    const saveEdit = async () => { type(FIRST); await save(); };
    const out = { resetDone: await late(reset, 200), resetRefused: await late(reset, 400) };
    /* The edit being saved is still unsaved, so the picker asks. */
    const pickAndLeave = async () => { await saveEdit(); await pick("SRV2"); await press("Leave without saving"); };
    out.saveDone = await late(pickAndLeave, 200);
    out.saveRefused = await late(pickAndLeave, 400);
    out.server = picker().value;
    await pick(own);
    const before = strips();
    await reset();
    out.sameServer = strips().filter((t) => !before.includes(t)).length;
    return out;
  },
  /* SRV2 leaves the server list after its page showed an answer, and the redraw moves the page to another server. */
  async adminAnswerServerGone() {
    window.confirm = () => true;
    const strips = () => all(main).filter((n) => /(^| )strip( |$)/.test(n.className)).map((n) => n.textContent);
    const reset = async () => { all(main).find((n) => /^reset-/.test(n.attrs["data-action"] || "")).fire("click"); await flush(); };
    const gone = async (act, status) => {
      serverList = ["SRV1", "SRV2"];
      await redraw();
      await pick("SRV2");
      const before = strips();
      const added = () => strips().filter((t) => !before.includes(t));
      putStatus = status;
      await act();
      putStatus = 200;
      const own = added();
      serverList = ["SRV1"];
      await redraw();
      return { own, server: picker().value, after: added() };
    };
    return { done: await gone(reset, 200), refused: await gone(reset, 400), noEdits: await gone(save, 200) };
  },
  async adminResetOtherField() {
    window.confirm = () => true;
    type(FIRST);
    heldPut = [];
    all(main).find((n) => n.attrs["data-action"] === "reset-schedules").fire("click");
    await flush();
    const keep = field("retention_days");
    keep.value = "9";
    keep.fire("input");
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    return { every: box().value, keep: field("retention_days").value };
  },
  async adminResetRefused() {
    type(FIRST);
    putStatus = 400;
    all(main).find((n) => n.attrs["data-action"] === "reset-state").fire("click");
    await flush();
    return { typed: box().value, unsaved: tabAsks() };
  },
  async adminExpired() {
    type(FIRST);
    signedOut = true;
    await redraw();
    const out = { ...seen(), says: main.textContent.includes("Your unsaved edits are still on this page"), reloadsBefore: reloads };
    signedOut = false;
    await save();
    return { ...out, reloads };
  },
  async leave() {
    const out = { tabClean: tabAsks() };
    type("Typed");
    out.tabDirty = tabAsks();
    await press("Cancel");
    out.cancel = seen();
    await press("Stay");
    out.stayed = seen();
    location.hash = "#/fleet";
    await flush();
    out.link = seen();
    await press("Stay");
    /* Cancel and the link each left an entry that carries the editor's address, so two Backs stay on the editor. */
    history.back();
    history.back();
    await flush();
    out.firstBack = seen();
    history.back();
    await flush();
    out.back = seen();
    await press("Leave without saving");
    out.left = seen();
    out.tabAfter = window.onbeforeunload === null;
    return out;
  },
  /* Text typed and then put back is not an unsaved edit. */
  async revert() {
    type("Typed");
    type("Saved");
    const out = { tab: tabAsks() };
    location.hash = LIST;
    await flush();
    return { ...out, ...seen() };
  },
  async conflict() {
    type("Typed");
    putStatus = 409;
    await press("Save changes");
    const before = gets;
    await press("Reload latest");
    const out = { ask: seen(), readsBeforeAnswer: gets - before };
    await press("Reload without saving");
    return { ...out, after: seen(), readsAfterAnswer: gets - before };
  },
  async typeDuringSave() {
    type("First");
    heldPut = [];
    const save = button("Save changes");
    await press("Save changes");
    type("Second");
    const out = { saveOff: save.disabled };
    save.fire("click");
    await flush();
    out.writesDuring = writes.length;
    heldPut.forEach((r) => r());
    heldPut = null;
    await flush();
    out.after = seen();
    out.saveOn = !save.disabled;
    out.tabAsks = tabAsks();
    save.fire("click");
    await flush();
    return { ...out, writes, end: location.hash };
  },
  async expired() {
    type("Typed");
    putStatus = 401;
    await press("Save changes");
    const out = { ...seen(), says: main.textContent.includes("Your unsaved edits are still on this page"), saveOn: !button("Save changes").disabled };
    /* Signed in again in another tab: the same page saves, then reloads to leave the expired state. */
    putStatus = 200;
    await press("Save changes");
    return { ...out, writes: writes.length, reloads };
  },
};
console.log(JSON.stringify(await scenarios[scenario]()));
process.exit(0);
