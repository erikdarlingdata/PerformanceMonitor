/* Runs the shipped Admin page (wwwroot/js/pages/admin.js) under Node on a fake DOM with a focus model and a recording
   fetch, and prints the result of a scenario as one line of JSON. AdminServerEditBehaviourTests starts it as
       node admin-server-edit-harness.mjs <path to wwwroot/js> <scenario>[:<param>]
   The WHOLE js folder is copied into a scratch folder and the page is imported from there as the browser would, so the
   real panels.js, charts.js, util.js and views-api.js run; only the DOM, fetch and the window events are stand-ins.
   A scenario named `pure` reads {"fn": "...", "args": [...]} from stdin (JSON, so Windows argument quoting never
   touches it), calls that export of admin.js and prints {"result": ...}; a number that is not finite prints as
   {"$number": "NaN"}. The other scenarios drive the page and print what it drew and asked for.
   Helpers a flow scenario builds on (all defined below): state, requests, removed, main, mountPage, all, byTag,
   buttons, byAttr, fire, clickText, typeInto, settle, leaveHash, text. */
process.env.TZ = "UTC";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";

const [jsDir, scenarioArg] = process.argv.slice(-2);
const [scenario, scenarioParam] = scenarioArg.split(":");

/* ---------------------------------------------------------------- the DOM */

/* The focus model: `focus()` makes a CONNECTED, enabled node document.activeElement; taking a node out of its parent (removeChild,
   remove, replaceChildren, a textContent reset, or moving it with appendChild / insertBefore, which removes it first)
   sets activeElement to null when that node holds it, as a browser blurs it. Putting the same node back does not give the
   focus back. Every node taken out is pushed to `removed`, so a scenario can assert that no call took an ancestor of the
   form. `isConnected` is true only under a node flagged isRoot (document.body is). */
let activeElement = null;
const removed = [];
const windowHandlers = {};
const documentHandlers = {};

function detach(node) {
  const parent = node.parent;
  if (!parent) return;
  parent.children = parent.children.filter((x) => x !== node);
  node.parent = null;
  removed.push(node);
  if (activeElement && node.contains(activeElement)) activeElement = null;
}

function descendants(node, out = []) {
  for (const c of node.children) {
    out.push(c);
    descendants(c, out);
  }
  return out;
}

/* A compound selector made of a tag, #id, .class and [attr] / [attr=value] parts; whitespace is the descendant combinator. */
const selectorParts = (s) => s.match(/[#.]?[\w-]+|\[[^\]]+\]|\*/g) || [];
function matchesCompound(n, s) {
  for (const t of selectorParts(s)) {
    if (t[0] === "#") {
      if (n.attrs.id !== t.slice(1)) return false;
    } else if (t[0] === ".") {
      if (!n.classList.contains(t.slice(1))) return false;
    } else if (t[0] === "[") {
      const m = /^\[([\w-]+)(?:=["']?([^"'\]]*)["']?)?\]$/.exec(t);
      if (!m || !(m[1] in n.attrs) || (m[2] !== undefined && n.attrs[m[1]] !== m[2])) return false;
    } else if (t !== "*" && n.tag !== t) return false;
  }
  return true;
}

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.listeners = {};
    this.parent = null;
    this._text = text == null ? "" : String(text);
    this.className = "";
    this.dataset = {};
    this.style = {};
    this.value = "";
    this.checked = false;
    this.disabled = false;
    this.open = false;
    this.hidden = false;
    this.isRoot = false;
    const self = this;
    this.classList = {
      contains: (c) => self.className.split(/\s+/).includes(c),
      add: (...cs) => { for (const c of cs) if (!self.classList.contains(c)) self.className = (self.className + " " + c).trim(); },
      remove: (...cs) => { self.className = self.className.split(/\s+/).filter((x) => x && !cs.includes(x)).join(" "); },
      toggle: (c, force) => {
        const on = force === undefined ? !self.classList.contains(c) : !!force;
        if (on) self.classList.add(c); else self.classList.remove(c);
        return on;
      },
    };
  }
  get nodeType() { return this.tag === "#text" ? 3 : 1; }
  get parentNode() { return this.parent; }
  get parentElement() { return this.parent; }
  get childNodes() { return this.children; }
  get firstChild() { return this.children[0] || null; }
  get lastChild() { return this.children[this.children.length - 1] || null; }
  get nextSibling() { const i = this.parent ? this.parent.children.indexOf(this) : -1; return i >= 0 ? this.parent.children[i + 1] || null : null; }
  get previousSibling() { const i = this.parent ? this.parent.children.indexOf(this) : -1; return i > 0 ? this.parent.children[i - 1] : null; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { for (const c of [...this.children]) detach(c); this._text = String(v); }
  get id() { return this.attrs.id || ""; }
  get tagName() { return this.tag.toUpperCase(); }
  /* As a browser reflects it: an input's type attribute in lower case, "text" when it has none; another tag's attribute or "". */
  get type() { return this.tag === "input" ? String(this.attrs.type || "text").toLowerCase() : this.attrs.type || ""; }
  set type(v) { this.attrs.type = String(v); }
  contains(n) { for (let x = n; x; x = x.parent) if (x === this) return true; return false; }
  focus() { if (this.isConnected && !this.disabled) activeElement = this; }
  blur() { if (activeElement === this) activeElement = null; }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "value") this.value = String(v);
    if (k === "disabled" || k === "checked" || k === "open" || k === "hidden") this[k] = true;
  }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  hasAttribute(k) { return k in this.attrs; }
  removeAttribute(k) {
    delete this.attrs[k];
    if (k === "disabled" || k === "checked" || k === "open" || k === "hidden") this[k] = false;
  }
  appendChild(c) {
    if (c.tag === "#fragment") { for (const k of [...c.children]) this.appendChild(k); return c; }
    detach(c);
    c.parent = this;
    this.children.push(c);
    return c;
  }
  append(...nodes) { for (const n of nodes) this.appendChild(typeof n === "string" ? new FakeNode("#text", n) : n); }
  insertBefore(c, ref) {
    detach(c);
    c.parent = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(c); else this.children.splice(i, 0, c);
    return c;
  }
  removeChild(c) { if (c.parent === this) detach(c); return c; }
  remove() { detach(this); }
  replaceChildren(...nodes) { for (const c of [...this.children]) detach(c); this.append(...nodes); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  removeEventListener(t, fn) { this.listeners[t] = (this.listeners[t] || []).filter((x) => x !== fn); }
  querySelectorAll(sel) {
    let pool = [this];
    for (const part of sel.trim().split(/\s+/)) {
      const next = [];
      for (const root of pool) for (const d of descendants(root)) if (matchesCompound(d, part) && !next.includes(d)) next.push(d);
      pool = next;
    }
    return pool;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  getBoundingClientRect() { return { top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0 }; }
  scrollIntoView() {}
  select() {}
}

const body = new FakeNode("body");
body.isRoot = true;
const documentElement = new FakeNode("html");
globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (t) => new FakeNode(t),
  createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeNode("#text", t),
  createDocumentFragment: () => new FakeNode("#fragment"),
  get activeElement() { return activeElement; },
  body,
  documentElement,
  getElementById: (id) => body.querySelector("#" + id),
  querySelector: (s) => body.querySelector(s),
  querySelectorAll: (s) => body.querySelectorAll(s),
  addEventListener: (t, fn) => (documentHandlers[t] ||= []).push(fn),
  removeEventListener: (t, fn) => { documentHandlers[t] = (documentHandlers[t] || []).filter((x) => x !== fn); },
  cookie: "",
  hidden: false,
  visibilityState: "visible",
};
globalThis.window = globalThis;
globalThis.addEventListener = (t, fn) => (windowHandlers[t] ||= []).push(fn);
globalThis.removeEventListener = (t, fn) => { windowHandlers[t] = (windowHandlers[t] || []).filter((x) => x !== fn); };
globalThis.location = { hash: "#/admin/servers", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
globalThis.history = { pushState() {}, replaceState() {}, back() {} };
const memory = () => {
  const m = new Map();
  return { getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)), removeItem: (k) => m.delete(k) };
};
globalThis.localStorage = memory();
globalThis.sessionStorage = memory();
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });
globalThis.requestAnimationFrame = (fn) => setTimeout(() => fn(Date.now()), 0);
globalThis.cancelAnimationFrame = (id) => clearTimeout(id);
const confirms = [];
globalThis.confirm = (m) => { confirms.push(String(m)); return state.confirmAnswer; };

/* ---------------------------------------------------------------- the service */

/* What the fake service answers. `servers` is GET /api/admin/servers; `byId` maps a server id to the by-id read
   (GET /api/admin/servers/<id>); `responder(method, url, body)` answers every other request ({ status, body, raw? };
   `raw`, when given, is the response text as it is, a sign-in page or an empty body, instead of JSON). `listReply`,
   `byIdReply` and `sessionReply`, when set to a function, answer that read instead ({ status, body, raw? }); one that
   throws is a transport failure. `gate` holds a write until it resolves, `listGate` holds a list read the same way and
   `byIdGate` holds a by-id read. */
const state = {
  canEdit: true,
  confirmAnswer: true,
  servers: [],
  byId: {},
  listReply: null,
  byIdReply: null,
  sessionReply: null,
  responder: () => ({ status: 200, body: {} }),
  gate: null,
  listGate: null,
  byIdGate: null,
  networkDown: false,
};
/* Every request the page made, reads included, in order: { method, url, body, contentType }. */
const requests = [];
const reply = (status, payload, raw) => ({
  status,
  ok: status >= 200 && status < 300,
  text: async () => (raw !== undefined ? raw : JSON.stringify(payload)),
});
globalThis.fetch = async (url, init = {}) => {
  const method = (init.method || "GET").toUpperCase();
  const u = String(url);
  const sent = init.body ? JSON.parse(init.body) : null;
  requests.push({ method, url: u, body: sent, contentType: (init.headers || {})["Content-Type"] || null });
  if (u === "/api/session") {
    const r = state.sessionReply ? state.sessionReply() : { status: 200, body: { can_edit: state.canEdit, signed_in_admin: state.canEdit && state.signedIn !== false } };
    return reply(r.status, r.body, r.raw);
  }
  if (method === "GET" && u === "/api/admin/servers") {
    if (state.listGate) await state.listGate;
    const r = state.listReply ? state.listReply() : { status: 200, body: { server_count: state.servers.length, servers: state.servers } };
    return reply(r.status, r.body, r.raw);
  }
  const byIdMatch = /^\/api\/admin\/servers\/(\d+)$/.exec(u);
  if (method === "GET" && byIdMatch) {
    if (state.byIdGate) await state.byIdGate;
    const r = state.byIdReply
      ? state.byIdReply(Number(byIdMatch[1]))
      : state.byId[byIdMatch[1]]
        ? { status: 200, body: state.byId[byIdMatch[1]] }
        : { status: 404, body: { error: "This server's definition no longer exists." } };
    return reply(r.status, r.body, r.raw);
  }
  if (state.networkDown) throw new Error("connection refused");
  if (state.gate) await state.gate;
  const r = state.responder(method, u, sent);
  /* An answer carrying `hold` (a promise) is held back until it resolves, so one read can be kept in flight while others answer. */
  if (r.hold) await r.hold;
  return reply(r.status, r.body, r.raw);
};

/* ---------------------------------------------------------------- helpers */

const all = (node, pred, out = []) => {
  if (pred(node)) out.push(node);
  for (const c of node.children) all(c, pred, out);
  return out;
};
const byTag = (root, tag) => all(root, (n) => n.tag === tag);
const buttons = (root, text) => all(root, (n) => n.tag === "button" && (text === undefined || n.textContent === text));
/* A node carrying attribute `name` (a data-* key may be set as an attribute or through dataset); with `value`, equal to it. */
const byAttr = (root, name, value) => all(root, (n) => {
  const camel = name.replace(/^data-/, "").replace(/-([a-z])/g, (_, c) => c.toUpperCase());
  const v = name in n.attrs ? n.attrs[name] : name.startsWith("data-") && camel in n.dataset ? n.dataset[camel] : undefined;
  return v !== undefined && (value === undefined || v === String(value));
});
const text = (node) => node.textContent;
const settle = (ms = 15) => new Promise((r) => setTimeout(r, ms));
/* Fires `type` on the node's own handlers (no bubbling) and waits for them and for what they started. A click on a disabled
   node does nothing, as in a browser. */
const fire = async (node, type, e = {}) => {
  if (type === "click" && node.disabled) return;
  const event = { type, target: node, currentTarget: node, preventDefault() {}, stopPropagation() {}, ...e };
  for (const fn of node.listeners[type] || []) await fn(event);
  await settle();
};
const clickText = async (root, label) => {
  const b = buttons(root, label)[0];
  if (!b) throw new Error("no button " + label);
  await fire(b, "click");
};
/* What a user does: focus the box, change its value, and let the input handlers run. */
const typeInto = async (node, value) => {
  node.focus();
  node.value = value;
  await fire(node, "input");
};
/* Navigate away (or anywhere): sets the hash and runs the window's hashchange handlers. */
const leaveHash = async (hash) => {
  location.hash = hash;
  for (const fn of windowHandlers.hashchange || []) await fn({ type: "hashchange" });
  await settle();
};

/* ---------------------------------------------------------------- the page */

const readStdin = async () => {
  let s = "";
  for await (const chunk of process.stdin) s += chunk;
  return s;
};

/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "admin-server-edit-"));
let output = {};
try {
  /* The whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279); any stand-in written
     below goes AFTER the copy so it still replaces the real file. */
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  const page = await import(pathToFileURL(path.join(scratch, "pages", "admin.js")).href);
  const util = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const actionsPage = await import(pathToFileURL(path.join(scratch, "pages", "admin-server-actions.js")).href);
  const agentSetupPage = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-setup.js")).href);
  const writesPage = await import(pathToFileURL(path.join(scratch, "investigation-writes.js")).href);
  const main = body.appendChild(new FakeNode("main"));
  const mountPage = async (tab = "servers") => {
    page.renderAdmin(main, tab);
    await settle();
  };

  const server = (id, name, over = {}) => ({
    server_id: id, server_name: name.toLowerCase(), display_name: name, engine: "sqlserver", version: "SQL Server 2022",
    freshness: "Online", status: "Enabled", auth: "Windows", monthly_cost: "$1,234", monthly_cost_usd: 1234,
    added: "2025-12-31T00:00:00.0000000", read_only: false, last_collected: "2026-01-01T00:00:00Z", ...over,
  });
  const alpha = server(1, "Alpha");
  const bravo = server(2, "Bravo", {
    engine: "alloydb-postgres", engine_name: "Google AlloyDB for PostgreSQL", version: "PostgreSQL 18", freshness: "AwaitingFirstCollection", status: "Disabled", auth: "SQL Server",
    monthly_cost: "$0", monthly_cost_usd: 0, added: "2026-01-02T00:00:00.0000000", last_collected: null,
  });

  /* The by-id read (GET /api/admin/servers/<id>) as the service answers it: no secret, and modified_at, the opaque token. */
  const TOKEN = "2026-10-05T12:34:56.1234567Z";
  const read = (id, name, over = {}) => ({
    server_id: id, display_name: name, engine: "sqlserver", host: name.toLowerCase(), port: 0, database: null, read_only_intent: false,
    auth: "Windows", username: null, encrypt_mode: "Mandatory", trust_server_certificate: false, multi_subnet_failover: false,
    monthly_cost_usd: 1234, modified_at: TOKEN, ...over,
  });
  const charlie = server(3, "Charlie", { auth: "SQL Server" });
  const reads = {
    alpha: read(1, "Alpha"),
    bravo: read(2, "Bravo", { engine: "postgres", port: 5433, auth: "SQL", username: "pgmon", encrypt_mode: "Optional", monthly_cost_usd: 0 }),
    charlie: read(3, "Charlie", { auth: "SQL", username: "sa", database: "Sales", read_only_intent: true, trust_server_certificate: true }),
  };
  /* The editing seat's Servers tab: Alpha (Windows), Bravo (PostgreSQL) and Charlie (SQL login), each with its by-id read. */
  const seed = () => {
    state.servers = [alpha, bravo, charlie];
    state.byId = { 1: reads.alpha, 2: reads.bravo, 3: reads.charlie };
  };

  /* What the page drew. The three boxes carry data-box, the form data-edit-form, a field data-field (the API key), a row data-row. */
  const box = (name) => byAttr(main, "data-box", name)[0] || null;
  const openForm = () => byAttr(main, "data-edit-form")[0] || null;
  const field = (key) => byAttr(main, "data-field", key).find((n) => n.tag === "input" || n.tag === "select") || null;
  const clickEdit = async (id) => {
    const b = byAttr(main, "data-server-id", id).find((n) => n.tag === "button");
    if (!b) throw new Error("no Edit button for server " + id);
    await fire(b, "click");
  };
  const rowInfo = (key) => {
    const r = all(main, (n) => n.attrs["data-row"] === key)[0];
    return r ? { label: r.children[0] ? text(r.children[0]) : text(r), hidden: r.hidden, display: r.style.display || "" } : null;
  };
  const tableRows = () => {
    const t = byTag(main, "table")[0];
    return t ? t.children[1].children.map((tr) => (tr.children[0] ? text(tr.children[0]) : "")) : [];
  };
  const listGets = () => requests.filter((r) => r.method === "GET" && r.url === "/api/admin/servers").length;
  const byIdGets = () => requests.filter((r) => r.method === "GET" && /^\/api\/admin\/servers\/\d+$/.test(r.url)).map((r) => r.url);
  const strips = (name) => box(name).children.map((c) => ({ text: text(c), cls: c.className, role: c.attrs.role || null }));
  /* The open form as a user sees it: heading, which fields it has, what they hold, the notes, the buttons. */
  const formSnapshot = () => {
    const form = openForm();
    if (!form) return null;
    const heading = byTag(form, "h3")[0];
    const input = (key) => byAttr(form, "data-field", key).find((n) => n.tag === "input" || n.tag === "select") || null;
    const keys = [...new Set(byAttr(form, "data-field").map((n) => n.attrs["data-field"]))];
    const kind = (k) => (input(k) ? input(k).attrs.type : undefined);
    return {
      heading: text(heading),
      headingFocused: activeElement === heading,
      headingTabindex: heading.attrs.tabindex,
      keys,
      values: Object.fromEntries(keys.filter((k) => input(k) && !["checkbox", "radio"].includes(kind(k))).map((k) => [k, input(k).value])),
      checks: Object.fromEntries(keys.filter((k) => kind(k) === "checkbox").map((k) => [k, input(k).checked])),
      auth: byAttr(form, "data-field", "auth").map((r) => ({ value: r.attrs.value, checked: r.checked })),
      encryption: input("encrypt_mode") ? all(input("encrypt_mode"), (n) => n.tag === "option").map((o) => o.attrs.value) : [],
      engine: text(byAttr(form, "data-field", "engine")[0]),
      muted: all(form, (n) => n.className === "muted").map(text),
      buttons: buttons(form).map(text),
      passwordType: input("password").attrs.type,
      passwordValue: input("password").value,
    };
  };

  /* A click that reaches the node's handlers although the node is disabled, as a stale or synthetic event would (a real browser
     sends none to a disabled button): the proof that a guard in the code holds behind the disabled state. */
  const forceClick = async (node) => {
    for (const fn of node.listeners.click || []) await fn({ type: "click", target: node, currentTarget: node, preventDefault() {}, stopPropagation() {} });
    await settle();
  };
  /* Every piece of text the page drew, in document order (a node's own text, so a cell is one piece and a heading another). */
  const textsUnder = (root) => all(root, (n) => n._text !== "").map((n) => n._text);
  const SECRET = "SECRET-PW";
  /* How many nodes under the page hold `secret` in a value, an attribute or their text (an ancestor of one counts too). */
  const leaks = (secret) => all(main, (n) => n.value === secret || n.textContent.includes(secret) || Object.values(n.attrs).some((v) => String(v).includes(secret))).length;
  const secretNodes = () => leaks(SECRET);
  const patches = () => requests.filter((r) => r.method === "PATCH").map((r) => ({ url: r.url, body: r.body, contentType: r.contentType }));
  /* The 409 panel of an open form: the lines naming what the other edit changed (and the field each is about), the "none of the
     fields changed" sentence, and the buttons; null while there is no panel. */
  const conflictPanel = (form) => {
    const b = form ? byAttr(form, "data-box", "conflict")[0] : null;
    if (!b || !b.children.length) return null;
    const none = all(b, (n) => n.attrs["data-role"] === "conflict-none")[0];
    const items = all(b, (n) => n.tag === "li");
    return { lines: items.map(text), fields: items.map((n) => n.attrs["data-conflict-field"]), none: none ? text(none) : null, buttons: buttons(b).map(text) };
  };
  /* The Servers tab as a user sees it now, safe to take when its boxes are gone (another tab is on screen): the open form's
     banner, status line and 409 panel, whether Save and Cancel and each Edit button are disabled, the notice, and what was asked of the service. */
  const view = () => {
    const form = openForm();
    const strip = (key) => {
      const b = form ? byAttr(form, "data-box", key)[0] : null;
      return b ? b.children.map((c) => ({ text: text(c), cls: c.className, role: c.attrs.role || null })) : [];
    };
    const one = (label) => (form ? buttons(form, label)[0] : null);
    return {
      forms: byAttr(main, "data-edit-form").length,
      formBoxChildren: box("form") ? box("form").children.length : null,
      banner: strip("banner"),
      status: strip("status"),
      conflict: conflictPanel(form),
      saveDisabled: one("Save") ? one("Save").disabled : null,
      cancelDisabled: one("Cancel") ? one("Cancel").disabled : null,
      editDisabled: buttons(main, "Edit").map((b) => b.disabled),
      notice: box("notice") ? strips("notice") : [],
      patches: patches(),
      listReads: listGets(),
      byIdGets: byIdGets(),
      rows: tableRows(),
    };
  };
  /* The service's answer to a good save, as the route sends it. */
  const updated = (name, over = {}) => ({
    status: 200,
    body: { status: "updated", display_name: name, server: name.toLowerCase(), note: "Takes effect at the next collection cycle.", tested: false, ...over },
  });
  const renamed = (id, name) => {
    state.servers = state.servers.map((s) => (s.server_id === id ? { ...s, display_name: name, server_name: name.toLowerCase() } : s));
  };
  /* One edit on an open form: text into a box, a checkbox ticked or cleared, or a choice made in a list. */
  const edit = async (key, value) => {
    const node = field(key);
    if (typeof value === "boolean") {
      node.checked = value;
      await fire(node, "change");
    } else if (node.tag === "select") {
      node.value = value;
      await fire(node, "change");
    } else await typeInto(node, value);
  };
  /* Choose one of the four authentication radios, as a click does. */
  const chooseAuth = async (word) => {
    const radio = byAttr(main, "data-field", "auth").find((r) => r.attrs.value === word);
    if (!radio) throw new Error("no authentication choice " + word);
    radio.checked = true;
    await fire(radio, "change");
  };
  /* Save, with the PATCH held back at the service until the snapshot of "during" was taken; resolves to that snapshot. */
  const gatedSave = async () => {
    let release;
    state.gate = new Promise((r) => { release = r; });
    const click = clickText(main, "Save");
    await settle();
    const during = view();
    release();
    await click;
    await settle(30);
    state.gate = null;
    return during;
  };
  /* The modified_at another edit leaves behind, and the 409 conflict answer that carries the values it left (the by-id read's shape). */
  const TOKEN2 = "2026-10-05T13:00:00.7654321Z";
  const conflictAnswer = (current, message = "This server was changed since you read it; nothing was saved.") => ({ status: 409, body: { status: "conflict", message, current } });
  /* The save cases: which server's form, what the user changes, and what the service answers. `answer(body, n)` is called for the
     n-th PATCH (1 first) with the body it was sent; it may also change what the list read answers next. `typed` types SECRET into
     the password box; `down` makes the transport fail; `again` presses Save a second time after the first answer. */
  const AZURE_ID = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/pg1";
  const AZURE_SQL_ID = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.Sql/servers/sql1";
  const SAVES = {
    nochange: { id: 1, edits: {}, answer: () => updated("Alpha") },
    /* #12299: the Azure resource id box on a PostgreSQL server's form. Typed text goes out, and a cleared box over a stored id sends null. */
    azuretyped: { id: 2, edits: { azure_resource_id: "  " + AZURE_ID + " " }, answer: () => updated("Bravo") },
    azuresqltyped: { id: 1, edits: { azure_resource_id: " " + AZURE_SQL_ID + " " }, answer: () => updated("Alpha") },
    azuresqlcleared: { id: 1, read: { azure_resource_id: AZURE_SQL_ID }, edits: { azure_resource_id: "" }, answer: () => updated("Alpha") },
    googletyped: { id: 2, edits: { google_resource_name: "  projects/test-project/instances/pg1 " }, answer: () => updated("Bravo") },
    googlesqltyped: { id: 1, edits: { google_resource_name: " projects/test-project/instances/sql1 " }, answer: () => updated("Alpha") },
    googlesqlcleared: { id: 1, read: { google_resource_name: "projects/test-project/instances/sql1" }, edits: { google_resource_name: "" }, answer: () => updated("Alpha") },
    googlecleared: { id: 2, read: { google_resource_name: "projects/test-project/instances/pg1" }, edits: { google_resource_name: "" }, answer: () => updated("Bravo") },
    azurecleared: { id: 2, read: { azure_resource_id: AZURE_ID }, edits: { azure_resource_id: "" }, answer: () => updated("Bravo") },
    connfail: { id: 3, edits: { host: "charlie-two" }, typed: true, answer: () => ({ status: 200, body: { status: "connection_failed", message: "Could not connect to charlie-two: login failed for user 'sa'." } }) },
    forbidden: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 403, body: { error: "This account has read-only access." } }) },
    gone: {
      id: 1, edits: { display_name: "Alpha Two" },
      answer: () => {
        state.servers = state.servers.filter((s) => s.server_id !== 1);
        return { status: 404, body: { status: "not_found", message: "This server's definition no longer exists (removed since it was looked up); nothing was changed." } };
      },
    },
    updated: { id: 1, edits: { display_name: "Alpha Prime" }, answer: () => { renamed(1, "Alpha Prime"); return updated("Alpha Prime"); } },
    tested: { id: 3, edits: { host: "charlie-two" }, typed: true, answer: () => { renamed(3, "Charlie"); return updated("Charlie", { tested: true }); } },
    unchanged: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 200, body: { status: "unchanged" } }) },
    invalid: { id: 3, edits: { host: "charlie two" }, typed: true, answer: () => ({ status: 400, body: { error: "The host 'charlie two' is not valid: SECRET-PW is not allowed here." } }) },
    clientcheck: { id: 3, edits: { host: "charlie-two", monthly_cost_usd: "abc" }, typed: true, answer: () => updated("Charlie") },
    nopassword: { id: 3, edits: { host: "charlie-two" }, answer: () => updated("Charlie") },
    limited: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 429, body: { error: "Another server change is in progress. Try again in a moment." } }) },
    broken: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 500, body: { error: "admin server edit failed (InvalidOperationException)" } }) },
    timedout: {
      id: 1, edits: { host: "alpha-two" }, again: true,
      answer: (body, n) => (n === 1
        ? { status: 503, body: { error: "The edit did not finish in time. It may still complete; reload to see." } }
        : updated("Alpha")),
    },
    network: { id: 1, edits: { display_name: "Alpha Two" }, down: true, answer: () => updated("Alpha Two") },
    expired: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 200, raw: "<html><body>Sign in</body></html>" }) },
    /* #5356: a 200 whose text IS JSON but not an object is no sign-in page; the form stays open with a sentence. */
    jsonArray: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 200, raw: "[]" }) },
    jsonString: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 200, raw: '"saved"' }) },
    jsonNull: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 200, raw: "null" }) },
    collides: { id: 3, edits: { host: "alpha" }, typed: true, answer: () => ({ status: 409, body: { status: "collides", message: "Another server already uses the address alpha." } }) },
    conflict: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => ({ status: 409, body: { status: "conflict", message: "changed", current: { ...reads.alpha, display_name: "Alpha Elsewhere" } } }) },
    // The answer is read by its status word, never by its message: a collision whose text talks about a change is no conflict, and a
    // conflict whose text talks about a collision still carries its panel.
    collidesTalk: { id: 3, edits: { host: "alpha" }, typed: true, answer: () => ({ status: 409, body: { status: "collides", message: "This server was changed since you opened it: another monitored server already uses the address." } }) },
    conflictTalk: { id: 3, edits: { host: "alpha" }, typed: true, answer: () => conflictAnswer({ ...reads.charlie, host: "charlie-new", modified_at: TOKEN2 }, "Another server already uses the address alpha.") },
    // The status line: which edits make the service test the connection (any connection change, any auth, or a password).
    probeWindowsHost: { id: 1, edits: { host: "alpha-two" }, answer: () => updated("Alpha") },
    probeWindowsTrust: { id: 1, edits: { trust_server_certificate: true }, answer: () => updated("Alpha") },
    probeWindowsEncrypt: { id: 1, edits: { encrypt_mode: "Strict" }, answer: () => updated("Alpha") },
    probeName: { id: 1, edits: { display_name: "Alpha Two" }, answer: () => updated("Alpha Two") },
    probeCost: { id: 1, edits: { monthly_cost_usd: "250" }, answer: () => updated("Alpha") },
    probeRotate: { id: 3, edits: {}, typed: true, answer: () => updated("Charlie") },
    probeSqlHost: { id: 3, edits: { host: "charlie-two" }, typed: true, answer: () => updated("Charlie") },
    probePostgresPort: { id: 2, edits: { port: "5434" }, typed: true, answer: () => updated("Bravo") },
  };
  /* The three tabs' payloads (the old vm harness's, kept as they were): each carries credential-shaped fields no cell may show. */
  const TAB_PAYLOADS = {
    servers: {
      server_count: 2,
      servers: [
        { server_name: "alpha", display_name: "Alpha", engine: "sqlserver", version: "SQL Server 2022", freshness: "Online", status: "Enabled", auth: "Windows",
          monthly_cost: "$1,234", monthly_cost_usd: 1234, added: "2025-12-31T00:00:00.0000000", read_only: false, last_collected: "2026-01-01T00:00:00Z", password: "SECRET-PW", same_machine_as: "Peer-One, Peer-Two" },
        { server_name: "bravo", display_name: "Bravo", engine: "postgres", version: "PostgreSQL 18", freshness: "AwaitingFirstCollection", status: "Disabled", auth: "SQL Server",
          monthly_cost: "$0", monthly_cost_usd: 0, added: "2026-01-02T00:00:00.0000000", read_only: false, last_collected: null },
      ],
    },
    routes: {
      routes: [{
        route_id: 7, metric_match: "Blocking Detected", match_kind: "exact_metric", family: "performance", configured_channels: ["slack", "pagerduty"],
        smtp_recipients: ["ops@example.test"], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z", webhook_url: "https://hooks.example.test/SECRET-HOOK",
        password: "SECRET-PW", routing_key: "SECRET-KEY", slack_url: "https://hooks.example.test/SECRET-SLACKURL", pagerduty_routing_key: "SECRET-PDKEY",
        slack_webhook_url: "https://hooks.example.test/SECRET-SLACK", send_resolutions: true,
      },
      /* #5750: the scope fields the read now carries. A server route, a tag route whose name is markup, an orphaned route that matches
         nothing, an unreadable tag scope, and a disabled orphaned tag route. */
      { route_id: 8, metric_match: "*", match_kind: "wildcard", family: null, configured_channels: ["teams"], smtp_recipients: [], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: 3, scope_server_name: "Alpha", scope_tag_id: null, scope_tag_name: null, expanded_server_count: 1, orphaned: false, scope_unreadable: false,
        send_resolutions: false },
      { route_id: 9, metric_match: "performance", match_kind: "family", family: "performance", configured_channels: ["slack"], smtp_recipients: [], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: null, scope_server_name: null, scope_tag_id: 4, scope_tag_name: "<img src=x onerror=alert(1)>", expanded_server_count: 2, orphaned: false, scope_unreadable: false,
        send_resolutions: null },
      { route_id: 10, metric_match: "agent-jobs", match_kind: "family", family: "agent-jobs", configured_channels: ["email"], smtp_recipients: [], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: 99, scope_server_name: null, scope_tag_id: null, scope_tag_name: null, expanded_server_count: null, orphaned: true, scope_unreadable: false },
      { route_id: 11, metric_match: "reports", match_kind: "family", family: "reports", configured_channels: ["email"], smtp_recipients: [], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: null, scope_server_name: null, scope_tag_id: 5, scope_tag_name: "East", expanded_server_count: null, orphaned: false, scope_unreadable: true },
      { route_id: 12, metric_match: "external", match_kind: "family", family: "external", configured_channels: ["generic"], smtp_recipients: [], enabled: false, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: null, scope_server_name: null, scope_tag_id: 6, scope_tag_name: null, expanded_server_count: null, orphaned: true, scope_unreadable: false },
      /* A server-scoped route whose scope inputs could not be read: the desktop viewer says "scope data unreadable" (not "tag"). */
      { route_id: 13, metric_match: "billing", match_kind: "exact_metric", family: null, configured_channels: ["email"], smtp_recipients: [], enabled: true, modified_at_utc: "2026-01-01T00:00:00Z",
        scope_server_id: 3, scope_server_name: "Alpha", scope_tag_id: null, scope_tag_name: null, expanded_server_count: null, orphaned: false, scope_unreadable: true }],
    },
    settings: {
      alerts_enabled: true, cooldown_minutes: 15,
      cpu: { enabled: true, threshold_percent: 90, webhook_url: "SECRET-HOOK", slack_url: "SECRET-SLACKURL", pagerduty_routing_key: "SECRET-PDKEY", connection_string: "SECRET-CS", auth_token: "SECRET-AUTH", future_knob: "UNLISTED-VALUE" },
      long_running_query: { enabled: true, threshold_minutes: 30, max_results: 10, exclude_backups: true, excluded_logins: ["svc"] },
      health_bands: { deadlock_warn_per_hour: 1, deadlock_critical_per_hour: 5 }, excluded_databases: ["master"],
      /* #5825: the per-channel send-resolutions flags, one object; a non-boolean must never reach the cell. */
      delivery: { mode: "per_event", send_resolutions: { slack: true, teams: false, webhook: false, email: true, future: "UNLISTED-RES" } },
      analysis: { enabled: true, interval_minutes: 60, smtp_password: "SECRET-PW" }, fleet_sweep: { enabled: true, interval_minutes: 60 },
      smtp_password: "SECRET-PW",
    },
  };
  const TAB_READS = { routes: "/api/read/get_notification_routes", settings: "/api/read/get_alert_settings" };
  /* A read-only seat whose tab reads answer those payloads (the Servers list through the list read, the others through the tools' route). */
  const serveTab = () => {
    state.canEdit = false;
    state.servers = TAB_PAYLOADS.servers.servers;
    state.responder = (method, url) => {
      const name = Object.keys(TAB_READS).find((k) => TAB_READS[k] === url);
      return name ? { status: 200, body: TAB_PAYLOADS[name] } : { status: 404, body: { error: "no such read " + url } };
    };
  };

  /* #7949: the scope pickers. The fleet read lists enabled servers only (Alpha 3, tag 2); the Servers read lists every server, so server 7
     is a disabled one only that read knows. "unreadable" fails both reads, as a refused or failed read does as the tab paints. "serversFail" fails only
     the Servers read and "fleetFails" only the fleet read. */
  const scopeSetup = (mode, extra) => {
    const serversFail = mode === "unreadable" || mode === "serversFail";
    const fleetFails = mode === "unreadable" || mode === "fleetFails";
    state.canEdit = true;
    state.servers = [server(3, "Alpha"), server(7, "Bravo", { status: "Disabled" })];
    state.listReply = serversFail ? () => ({ status: 500, body: { error: "read failed" } }) : null;
    state.responder = (method, url, body) => {
      if (method === "GET" && url === "/api/agent-setup/access") return { status: 200, body: { can_edit_routes: true, can_edit_profiles: true } };
      if (method === "GET" && url === "/api/fleet") return fleetFails ? { status: 429, body: { error: "slow down" } } : { status: 200, body: { cards: [{ server_id: 3, display_name: "Alpha" }], tags: [{ id: 2, name: "prod" }] } };
      return extra(method, url, body) || { status: 404, body: { error: "no such request " + url } };
    };
  };
  /* A browser reads a select as "" when its value matches no option; the fake node keeps whatever was assigned, so after the page paints the
     select is read the way the browser would. */
  const asBrowser = (select) => {
    if (!all(select, (n) => n.tag === "option").some((o) => o.attrs.value === select.value)) select.value = "";
    return select;
  };
  const optionValues = (select) => all(select, (n) => n.tag === "option").map((o) => o.attrs.value + "|" + o.textContent);

  const scenarios = {
    /* T1: what a seat sees by what its session probe said: "readonly", "probefailed" (an HTTP error), "probedropped" (a transport
       failure) or "editor". The list carries a row without a server_id, which never gets an Edit button. */
    seat: async (kind) => {
      state.servers = [alpha, bravo, server(4, "Echo", { server_id: null })];
      state.byId = { 1: reads.alpha, 2: reads.bravo };
      if (kind === "readonly") state.canEdit = false;
      if (kind === "probefailed") state.sessionReply = () => ({ status: 500, body: { error: "session probe failed" } });
      if (kind === "probedropped") state.sessionReply = () => { throw new Error("connection refused"); };
      await mountPage("servers");
      const headRow = byTag(main, "table")[0].children[0].children[0];
      const edits = buttons(main, "Edit");
      return {
        editHeaders: headRow.children.filter((th) => (th.children[0] || th).textContent === "Edit").length,
        editButtons: edits.length,
        labels: edits.map((b) => b.attrs["aria-label"]),
        ids: edits.map((b) => b.attrs["data-server-id"]),
        rows: tableRows(),
        /* #7558: the summary under the heading is a quiet caption now, not a yellow strip; it is read from its box, whatever its class. */
        notice: strips("notice").map((s) => s.text),
        requests: requests.map((r) => r.method + " " + r.url),
        form: openForm() !== null,
      };
    },
    /* Edit on one row: "alpha" (Windows), "charlie" (SQL login), "bravo" (PostgreSQL, port 5433) or "bravo0" (PostgreSQL, port 0). */
    open: async (which) => {
      seed();
      if (which === "bravo0") state.byId[2] = { ...reads.bravo, port: 0 };
      await mountPage("servers");
      await clickEdit({ alpha: 1, bravo: 2, bravo0: 2, charlie: 3 }[which]);
      return { form: formSnapshot(), byIdGets: byIdGets(), formBoxChildren: box("form").children.length, requests: requests.length };
    },
    /* The by-id read held back: the box says it is loading, then the form replaces it. */
    loading: async () => {
      seed();
      await mountPage("servers");
      let release;
      state.byIdGate = new Promise((r) => { release = r; });
      const click = clickEdit(1);
      await settle();
      const during = { box: text(box("form")), form: openForm() !== null, strips: strips("form").map((s) => s.cls) };
      release();
      await click;
      await settle();
      return { during, form: formSnapshot() };
    },
    /* T8 and finding 9: the by-id read answers "404" (the server was removed), "403", "500" or "network". */
    byIdFails: async (kind) => {
      seed();
      await mountPage("servers");
      if (kind === "404") {
        state.byId = {};
        state.servers = [bravo, charlie];
      }
      if (kind === "403") state.byIdReply = () => ({ status: 403, body: { error: "This account has read-only access." } });
      if (kind === "500") state.byIdReply = () => ({ status: 500, body: { error: "admin server read failed (InvalidOperationException)" } });
      if (kind === "network") state.byIdReply = () => { throw new Error("connection refused"); };
      const listBefore = listGets();
      await clickEdit(1);
      return {
        notice: strips("notice"),
        form: openForm() !== null,
        formBoxChildren: box("form").children.length,
        listReads: listGets() - listBefore,
        rows: tableRows(),
        byIdGets: byIdGets(),
      };
    },
    /* T10: the 60 s poll runs renderAdmin again while the user types in an open form. "ok" lets the list read land; "listFails"
       makes it answer 500. The list read is held until the focus and the value have been looked at. */
    poll: async (kind) => {
      seed();
      await mountPage("servers");
      await clickEdit(1);
      const host = field("host");
      await typeInto(host, "sql-prod-01");
      const formBox = box("form");
      const removedBefore = removed.length;
      state.servers = [alpha, charlie];
      if (kind === "listFails") state.listReply = () => ({ status: 500, body: { error: "the list could not be read" } });
      let release;
      state.listGate = new Promise((r) => { release = r; });
      page.renderAdmin(main, "servers");
      await settle();
      const during = { active: activeElement === host, value: host.value, rows: tableRows() };
      release();
      await settle(30);
      return {
        during,
        activeIsHost: activeElement === host,
        sameHost: field("host") === host,
        hostValue: host.value,
        hostConnected: host.isConnected,
        sameFormBox: box("form") === formBox,
        ancestorsRemoved: removed.slice(removedBefore).filter((n) => n.contains(formBox)).length,
        formOpen: openForm() !== null,
        rows: tableRows(),
        tableArea: text(box("table")),
        tableAreaStrips: strips("table").map((s) => s.cls),
        notice: strips("notice").map((s) => s.text),
        listReads: listGets(),
      };
    },
    /* Finding 3 and the discard triggers: a password typed into Charlie's form, then the form goes away by "cancel", by Edit
       on "another" row or by a switch to the Routes "tab". The node typed into is kept, so it is read after it is detached. */
    closes: async (path) => {
      seed();
      await mountPage("servers");
      await clickEdit(3);
      const pw = field("password");
      await typeInto(pw, "SECRET-PW");
      const typed = pw.value;
      if (path === "cancel") await clickText(main, "Cancel");
      else if (path === "another") {
        await clickEdit(1);
        await clickText(main, "Leave without saving");
      } else await mountPage("routes");
      await settle();
      const secret = (n) => n.value === "SECRET-PW" || n.textContent.includes("SECRET-PW") || Object.values(n.attrs).some((v) => String(v).includes("SECRET-PW"));
      const open = formSnapshot();
      return {
        typed,
        value: pw.value,
        connected: pw.isConnected,
        forms: byAttr(main, "data-edit-form").length,
        heading: open ? open.heading : null,
        secretNodes: all(main, secret).length,
      };
    },
    /* A by-id read that lands after its form was discarded (by Edit on "another" row, or a switch to the Routes "tab") opens nothing. */
    staleOpen: async (path) => {
      seed();
      await mountPage("servers");
      let release;
      state.byIdGate = new Promise((r) => { release = r; });
      const first = clickEdit(1);
      await settle();
      let second = Promise.resolve();
      if (path === "another") second = clickEdit(2);
      else await mountPage("routes");
      await settle();
      release();
      await Promise.all([first, second]);
      await settle();
      const open = formSnapshot();
      return { forms: byAttr(main, "data-edit-form").length, heading: open ? open.heading : null, byIdGets: byIdGets() };
    },
    /* The authentication choice and the boxes it shows. Alpha is a Windows server; the steps pick each mode in turn, typing a
       username under SQL. Then Charlie (a SQL login) shows when the password becomes required: a changed host. */
    authModes: async () => {
      seed();
      await mountPage("servers");
      await clickEdit(1);
      const snap = (step) => ({
        step,
        checked: byAttr(main, "data-field", "auth").filter((r) => r.checked).map((r) => r.attrs.value),
        username: rowInfo("username"),
        usernameValue: field("username").value,
        password: rowInfo("password"),
        note: rowInfo("managed-identity-note"),
      });
      const choose = async (word) => {
        const radio = byAttr(main, "data-field", "auth").find((r) => r.attrs.value === word);
        radio.checked = true;
        await fire(radio, "change");
      };
      const steps = [snap("opened")];
      await choose("SQL");
      await typeInto(field("username"), "sa-new");
      steps.push(snap("sql"));
      await choose("ServicePrincipal");
      steps.push(snap("serviceprincipal"));
      await choose("SQL");
      steps.push(snap("sql again"));
      await choose("ManagedIdentity");
      steps.push(snap("managed identity"));
      await choose("Windows");
      steps.push(snap("windows"));
      await clickEdit(3);
      const suffixes = [rowInfo("password").label];
      await typeInto(field("host"), "charlie-two");
      suffixes.push(rowInfo("password").label);
      await typeInto(field("host"), "charlie");
      suffixes.push(rowInfo("password").label);
      return { steps, suffixes };
    },
    /* D15: the stored encryption word, in any case or unknown ("none" is a stored null), and the options the form offers. */
    encrypt: async (word) => {
      seed();
      state.byId[1] = { ...reads.alpha, encrypt_mode: word === "none" ? null : word };
      await mountPage("servers");
      await clickEdit(1);
      const select = field("encrypt_mode");
      return { value: select.value, options: all(select, (n) => n.tag === "option").map((o) => o.attrs.value) };
    },
    /* Save, one case of SAVES at a time (T5, T7, T8's PATCH 404, T11, the answer table, and the status line of review finding 5).
       The PATCH is held at the service while "during" is taken, then released. `pw` is the password box typed into, read after
       the answer; `expired` is what the shell was told when the session was gone. */
    save: async (kind) => {
      const c = SAVES[kind];
      if (!c) throw new Error("unknown save case " + kind);
      seed();
      if (c.read) state.byId = { ...state.byId, [c.id]: { ...state.byId[c.id], ...c.read } };
      const expired = [];
      util.onSessionExpired((message, login) => expired.push({ message, login }));
      await mountPage("servers");
      await clickEdit(c.id);
      const pw = field("password");
      for (const [key, value] of Object.entries(c.edits)) await edit(key, value);
      if (c.typed) await typeInto(pw, SECRET);
      const typed = pw.value;
      let n = 0;
      state.responder = (method, url, sent) => c.answer(sent, ++n);
      if (c.down) state.networkDown = true;
      const during = await gatedSave();
      const after = view();
      const result = { typed, during, after, form: formSnapshot() };
      if (c.again) {
        await clickText(main, "Save");
        await settle(30);
        result.second = view();
      }
      result.pw = { value: pw.value, connected: pw.isConnected };
      result.secretNodes = secretNodes();
      result.expired = expired;
      return result;
    },
    /* T9 and review finding 4: a save held at the service, and what the page lets happen meanwhile. "double": a second click on the
       disabled Save and a click forced past it send no second PATCH; "429": the same, and the service then answers 429. "edit": Edit on
       another row (clicked, and forced past the disabled state) opens nothing; after the answer the notice shows the outcome and the
       next row's form saves. "tab" and "hash": the form is discarded mid-save (the Routes tab; another page) and the late answer
       still sets the notice, which shows when the Servers tab is back, and the list is read again. "hash" opens one more page after
       the answer, before the way back. */
    midsave: async (how) => {
      seed();
      await mountPage("servers");
      await clickEdit(1);
      await edit("display_name", "Alpha Two");
      state.responder = (method) => {
        if (method !== "PATCH") return { status: 200, body: TAB_PAYLOADS.routes };
        if (how === "429") return { status: 429, body: { error: "Another server change is in progress. Try again in a moment." } };
        renamed(1, "Alpha Two");
        return updated("Alpha Two");
      };
      let release;
      state.gate = new Promise((r) => { release = r; });
      const first = clickText(main, "Save");
      await settle();
      const during = view();
      if (how === "double" || how === "429") {
        await clickText(main, "Save");
        await forceClick(buttons(openForm(), "Save")[0]);
      }
      if (how === "edit") {
        await clickEdit(2);
        await forceClick(byAttr(main, "data-server-id", 2).find((b) => b.tag === "button"));
      }
      if (how === "tab") await mountPage("routes");
      if (how === "hash") await leaveHash("#/fleet");
      const mid = view();
      release();
      await first;
      await settle(30);
      state.gate = null;
      const result = { during, mid, late: view() };
      if (how === "hash") await leaveHash("#/alerts");
      if (how === "tab" || how === "hash") {
        await mountPage("servers");
        result.back = view();
      }
      if (how === "edit") {
        await clickEdit(3);
        await edit("display_name", "Charlie Two");
        state.responder = () => updated("Charlie Two");
        await clickText(main, "Save");
        await settle(30);
        result.next = view();
      }
      if (how === "429") {
        await settle(30);
        result.settled = view();
      }
      return result;
    },
    /* The hashchange discard (D6): a password typed into Charlie's form and a changed host, then the hash moves to `hash`. The page
       is painted twice first, so the listener count shows it is registered once. `kept` is whether the same form is still open. */
    hash: async (h) => {
      seed();
      await mountPage("servers");
      await clickEdit(3);
      const form = openForm();
      const pw = field("password");
      await typeInto(pw, SECRET);
      await typeInto(field("host"), "charlie-two");
      await mountPage("servers");
      const listeners = (windowHandlers.hashchange || []).length;
      await leaveHash(h);
      return {
        listeners,
        kept: openForm() === form && form.isConnected,
        host: field("host") ? field("host").value : null,
        value: pw.value,
        connected: pw.isConnected,
        forms: byAttr(main, "data-edit-form").length,
        formBoxChildren: box("form").children.length,
        secretNodes: secretNodes(),
      };
    },
    /* A by-id read still in flight when the hash leaves the Servers tab: the form it would have filled never opens. */
    hashOpen: async (h) => {
      seed();
      await mountPage("servers");
      let release;
      state.byIdGate = new Promise((r) => { release = r; });
      const click = clickEdit(1);
      await settle();
      await leaveHash(h);
      release();
      await click;
      await settle();
      return { forms: byAttr(main, "data-edit-form").length, formBoxChildren: box("form").children.length };
    },
    /* T4: a stale edit on Charlie's form. The user changes the host and the display name and types the password; the first save is
       answered 409 conflict with what another edit left (a new host, its own display name, a database, a newer modified_at), or, for
       "none", with nothing of this form changed (another setting did). `how` is what the user does next: "reapply" and "reload" press
       that button; "reloadnone" presses Reload and then Save at once; "again" presses Save without choosing; "none" presses Reapply on
       the answer with nothing changed. Requests are counted around the press; the next Save is the user's own. */
    conflict: async (how) => {
      seed();
      const none = how === "none";
      const other = none ? { ...reads.charlie, modified_at: TOKEN2 } : { ...reads.charlie, host: "charlie-new", display_name: "Charlie Elsewhere", database: "Orders", modified_at: TOKEN2 };
      await mountPage("servers");
      await clickEdit(3);
      if (!none) await edit("host", "charlie-two");
      await edit("display_name", "Charlie Two");
      const pw = field("password");
      await typeInto(pw, SECRET);
      let n = 0;
      state.responder = () => (++n === 1 || (how === "again" && n === 2) ? conflictAnswer(other) : updated("Charlie Two"));
      const take = () => ({ view: view(), form: formSnapshot(), requests: requests.length, secretNodes: secretNodes(), otherNodes: leaks("OTHER-PW") });
      const save = async (name) => {
        await clickText(main, "Save");
        await settle(30);
        result[name] = take();
      };
      const result = {};
      await save("stale");
      result.stale.pw = { value: pw.value, connected: pw.isConnected };
      const before = requests.length;
      if (how === "reapply" || none) await clickText(main, "Reapply my changes");
      if (how === "reload" || how === "reloadnone") await clickText(main, "Reload current values");
      result.pressed = { ...take(), sent: requests.length - before, oldPw: { value: pw.value, connected: pw.isConnected } };
      if (how === "reapply") {
        await save("refused");
        await typeInto(field("password"), "OTHER-PW");
        await save("saved");
      } else if (how === "reload") {
        await edit("monthly_cost_usd", "5");
        await save("saved");
      } else if (how === "again") {
        await typeInto(field("password"), "OTHER-PW");
        await save("saved");
      } else await save("saved");
      return result;
    },
    /* T6 and the password's whole life: "SECRET-PW" typed into Charlie's form, then it leaves by `path`: "cancel"; "saved" (the service
       updates it); "badrequest", "echo" (a 400 whose message repeats the password) and "limited" (429); "conflict" (a 409 whose
       current values carry the password as a display name, so the panel line must show [redacted]); "reapply" and "reload" after
       a plain 409 ("reapplytyped" and "reloadtyped": the password typed again after the 409, before the button); "hash" (the window goes to another page); "listexpired" (the next list read answers 401, so the shell takes
       the page over). The password box typed into is kept, so it is read after it was detached. */
    secret: async (path) => {
      seed();
      await mountPage("servers");
      await clickEdit(3);
      const pw = field("password");
      await typeInto(pw, SECRET);
      const typed = pw.value;
      const stale = { ...reads.charlie, host: "charlie-new", modified_at: TOKEN2 };
      const answers = {
        saved: () => updated("Charlie"),
        badrequest: () => ({ status: 400, body: { error: "The host 'charlie two' is not valid." } }),
        echo: () => ({ status: 400, body: { error: "The host 'charlie two' is not valid: SECRET-PW is not allowed here." } }),
        limited: () => ({ status: 429, body: { error: "Another server change is in progress. Try again in a moment." } }),
        conflict: () => conflictAnswer({ ...stale, display_name: SECRET }),
        reapply: () => conflictAnswer(stale),
        reload: () => conflictAnswer(stale),
        reapplytyped: () => conflictAnswer(stale),
        reloadtyped: () => conflictAnswer(stale),
      };
      if (path in answers) {
        await edit("host", "charlie-two");
        state.responder = answers[path];
        await clickText(main, "Save");
        await settle(30);
        /* #5356: the 409 left the form open with its password box emptied; the user types the password AGAIN before choosing, and
           the box that holds it is then replaced by the redraw, so it must be emptied first (the "...typed" paths). */
        if (path.endsWith("typed")) await typeInto(pw, SECRET);
        if (path.startsWith("reapply")) await clickText(main, "Reapply my changes");
        if (path.startsWith("reload")) await clickText(main, "Reload current values");
      } else if (path === "cancel") await clickText(main, "Cancel");
      else if (path === "hash") await leaveHash("#/fleet");
      else if (path === "listexpired") {
        state.listReply = () => ({ status: 401, body: { error: "Session expired" } });
        page.renderAdmin(main, "servers");
        await settle(30);
      } else throw new Error("unknown secret path " + path);
      const next = field("password");
      return {
        typed,
        value: pw.value,
        connected: pw.isConnected,
        nextValue: next ? next.value : null,
        forms: byAttr(main, "data-edit-form").length,
        secretNodes: secretNodes(),
        view: view(),
      };
    },
    /* T2, T3 and T13, the flow halves: one edit driven through the real form for the by-id read given on stdin
       ({"read": {...}, "edits": {"host": "sql-b"}, "password": "typed"}). The edits are made in the order given, the authentication
       first (the username box belongs to a mode); the password is typed into its box even when the page hides it. The service answers
       "updated". Prints the form as it opened, the label of the password row once the edits were made, and the page after Save. */
    flow: async () => {
      const request = JSON.parse(await readStdin());
      const read = request.read;
      state.servers = [server(read.server_id, read.display_name, { engine: read.engine })];
      state.byId = { [read.server_id]: read };
      state.responder = () => updated(read.display_name);
      await mountPage("servers");
      await clickEdit(read.server_id);
      const opened = formSnapshot();
      const entries = Object.entries(request.edits || {});
      for (const [key, value] of entries.filter(([k]) => k === "auth")) await chooseAuth(value);
      for (const [key, value] of entries.filter(([k]) => k !== "auth")) await edit(key, value);
      if (request.password) await typeInto(field("password"), request.password);
      const label = rowInfo("password").label;
      await clickText(main, "Save");
      await settle(30);
      return { opened, label, after: view(), patches: patches() };
    },
    /* Finding 11: the attributes of the username and password boxes of a SQL Server form and of a PostgreSQL form, and whether either
       sits inside a form element (or the page has one at all). */
    inputs: async () => {
      seed();
      await mountPage("servers");
      const out = {};
      for (const [name, id] of [["sql", 3], ["postgres", 2]]) {
        await clickEdit(id);
        const describe = (key) => {
          const node = field(key);
          let inForm = false;
          for (let a = node.parent; a; a = a.parent) if (a.tag === "form") inForm = true;
          return { type: node.attrs.type, attrs: { ...node.attrs }, inForm };
        };
        out[name] = { username: describe("username"), password: describe("password"), formElements: byTag(main, "form").length };
      }
      return out;
    },
    /* The ported tests of the old vm harness: one tab drawn through the real modules, a read-only seat, every piece of text it drew. */
    tab: async (name) => {
      serveTab();
      await mountPage(name);
      const table = byTag(main, "table")[0];
      const trs = table ? table.children[1].children : [];
      return {
        texts: textsUnder(main),
        reads: requests.filter((r) => r.url !== "/api/session").map((r) => r.method + " " + r.url),
        rowClasses: trs.map((tr) => tr.className),
        cells: trs.map((tr) => tr.children.map(text)),
        addedFormatted: util.localTime("2026-01-02T00:00:00.0000000"),
        utcOffsetMinutes: new Date(2026, 0, 1).getTimezoneOffset(),
      };
    },
    /* The 60 s poll: the tab on screen is rendered again and the page is looked at BEFORE the read lands. */
    repaint: async (name) => {
      serveTab();
      await mountPage(name);
      const before = main.children[2];
      const row = name === "servers" ? "Alpha" : "CPU: threshold (%)";
      let release;
      if (name === "servers") state.listGate = new Promise((r) => { release = r; });
      else state.gate = new Promise((r) => { release = r; });
      page.renderAdmin(main, name);
      await settle();
      const during = textsUnder(main.children[2]);
      const result = {
        sameBody: main.children[2] === before,
        loadingShown: during.some((t) => t.startsWith("Loading")),
        rowsKept: during.length > 1,
        rowShown: during.includes(row),
      };
      release();
      await settle(30);
      result.rowAfter = textsUnder(main).includes(row);
      return result;
    },
    /* The frame's proof: a read-only seat sees the Servers tab drawn by the real grid. */
    frame: async () => {
      state.canEdit = false;
      state.servers = [alpha, bravo];
      await mountPage("servers");
      const table = byTag(main, "table")[0];
      const headRow = table.children[0].children[0];
      const rows = table.children[1].children;
      /* #7558: the summary is a quiet caption now, so it is read from its box, whatever its class. */
      const notice = strips("notice").map((s) => s.text);
      return {
        headers: headRow.children.map((th) => (th.children[0] || th).textContent),
        cells: rows.map((tr) => tr.children.map(text)),
        rowClasses: rows.map((tr) => tr.className),
        notice,
        editHeaders: headRow.children.filter((th) => (th.children[0] || th).textContent === "Edit").length,
        editButtons: buttons(main, "Edit").length,
        requests: requests.map((r) => r.method + " " + r.url),
        removedTotal: removed.length,
        activeElement: activeElement === null,
        utcOffsetMinutes: new Date(2026, 0, 1).getTimezoneOffset(),
      };
    },
    /* The focus model itself, through the real mount(): a focused box survives a repaint that leaves its node attached and
       loses focus when an ancestor is cleared, even if the very same node is put back. */
    focusModel: async () => {
      const form = new FakeNode("form");
      const box = form.appendChild(new FakeNode("input"));
      const area = new FakeNode("div");
      const stage = body.appendChild(new FakeNode("div"));
      util.mount(stage, [form, area]);
      box.focus();
      const afterFocus = activeElement === box;
      util.mount(area, [new FakeNode("span", "list")]);
      const keptWhenSiblingRepaints = activeElement === box;
      const removedBefore = removed.length;
      util.mount(stage, [form, area]);
      const lostWhenAncestorCleared = activeElement === null;
      const sameNodeBack = form.isConnected && box.isConnected;
      const ancestorRecorded = removed.slice(removedBefore).includes(form);
      box.focus();
      stage.textContent = "";
      const lostOnTextReset = activeElement === null;
      const detached = new FakeNode("input");
      detached.focus();
      const detachedCannotFocus = activeElement === null;
      const off = body.appendChild(new FakeNode("input"));
      off.disabled = true;
      off.focus();
      const disabledCannotFocus = activeElement === null;
      return { afterFocus, keptWhenSiblingRepaints, lostWhenAncestorCleared, sameNodeBack, ancestorRecorded, lostOnTextReset, detachedCannotFocus, disabledCannotFocus };
    },
    /* #5913: the Report Feedback tab. `kind` is what the service answers a record with: recorded, refused (403, the store login is
       not an admin one), invalid (400) or gone (404); "listonly" is a seat that cannot make changes (no form at all); "nostore" is a
       seat that can make changes on a store whose login may not record (the list answers can_record false: no form, and the
       page says why). The page
       reads the list again after a record or a 404 (the list is stale) and does NOT after a 403 or a 400 (the list is right and
       the person is told why). */
    feedback: async (kind) => {
      state.canEdit = kind !== "listonly";
      /* #6600: "nostoreoff" is the managed store with web.allowAdminWrites off: the session says so, and the page's note names the switch. */
      if (kind === "nostoreoff") state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: true, admin_writes_off: true } });
      const id = "11111111-1111-1111-1111-111111111111";
      let held = [];
      const report = () => ({
        request_id: id, server_name: "alpha", family: "blocking", first_metric: "Blocking", opened_at_utc: "2026-10-01T00:00:00Z",
        reported_at_utc: "2026-10-01T00:10:00Z", agent_id: "agent-a", report_verdict: "real", root_cause: "the nightly load blocks", summary: null,
        feedback: held,
      });
      const answers = {
        recorded: (sent) => { held = [{ verdict: sent.verdict, corrected_verdict: sent.corrected_verdict, missed_step: sent.missed_step, comment: sent.comment, author: "web", recorded_at_utc: "2026-10-01T01:00:00Z" }]; return { status: 200, body: { status: "recorded", request_id: id, author: "web" } }; },
        refused: () => ({ status: 403, body: { error: "Recording feedback needs a store login with the admin role." } }),
        invalid: () => ({ status: 400, body: { error: "The feedback was not recorded. verdict: 'great' is not right, partly or wrong." } }),
        gone: () => ({ status: 404, body: { error: "No investigation request has that id." } }),
      };
      state.responder = (method, url, sent) => {
        if (method === "GET" && url.split("?")[0] === "/api/investigation-feedback") {
          return { status: 200, body: { hours_back: 168, can_record: !kind.startsWith("nostore"), requests_returned: 1, truncated: false,
            families: [{ family: "blocking", reported: 1, with_feedback: held.length, marked_wrong: 0, agent_false_positives: 0, false_positives: 0 }], requests: [report()] } };
        }
        if (method === "PUT" && url === "/api/investigation-feedback/" + id) return (answers[kind] || answers.recorded)(sent);
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("feedback");
      const field = (name) => byAttr(main, "data-fb-field", name)[0] || null;
      const reads = () => requests.filter((r) => r.method === "GET" && r.url.split("?")[0] === "/api/investigation-feedback").length;
      const formsBefore = byAttr(main, "data-fb-form").length;
      const readsBefore = reads();
      const result = {
        formsBefore, readsBefore, tabs: all(main, (n) => n.tag === "a").map((n) => n.textContent),
        strips: all(main, (n) => n.classList.contains("strip")).map((n) => n.textContent),
        stripClasses: all(main, (n) => n.classList.contains("strip")).map((n) => n.className),
        reported: all(main, (n) => n.tag === "p" && n.textContent.startsWith("Reported ")).map((n) => n.textContent),
        window: byAttr(main, "data-fb-window", "1").map((n) => n.textContent),
      };
      if (formsBefore === 0) return result;
      field("verdict").value = "wrong";
      await fire(field("verdict"), "change");
      field("corrected_verdict").value = "false_positive";
      await fire(field("corrected_verdict"), "change");
      await typeInto(field("comment"), "never a real block");
      await fire(byAttr(main, "data-fb-save", id)[0], "click");
      await settle(30);
      return {
        ...result,
        readsAfter: reads(),
        writes: requests.filter((r) => r.method === "PUT").map((r) => ({ url: r.url, body: r.body, contentType: r.contentType })),
        lines: byAttr(main, "data-fb-line").map((n) => n.textContent),
        status: byAttr(main, "data-fb-status").map((n) => n.textContent),
        familyRow: all(main, (n) => n.tag === "td").map((n) => n.textContent),
      };
    },
    /* #7953: Record feedback with the PUT held, the 60 s poll's render (renderAdmin with { poll: true }) while it is in flight, then the PUT
       answers "recorded" and from then on the list carries the new line. Returns the list reads and lines after the poll and after the
       answer, and the status line, so a test can see the new line is on the page without another poll. */
    feedbackPoll: async () => {
      state.canEdit = true;
      const id = "11111111-1111-1111-1111-111111111111";
      let stored = false;
      const report = () => ({
        request_id: id, server_name: "alpha", family: "blocking", first_metric: "Blocking", opened_at_utc: "2026-10-01T00:00:00Z",
        reported_at_utc: "2026-10-01T00:10:00Z", agent_id: "agent-a", report_verdict: "real", root_cause: "the nightly load blocks", summary: null,
        feedback: stored ? [{ verdict: "wrong", corrected_verdict: null, missed_step: null, comment: "never a real block", author: "web", recorded_at_utc: "2026-10-01T01:00:00Z" }] : [],
      });
      state.responder = (method, url) => {
        if (method === "GET" && url.split("?")[0] === "/api/investigation-feedback") {
          return { status: 200, body: { hours_back: 168, can_record: true, requests_returned: 1, truncated: false,
            families: [{ family: "blocking", reported: 1, with_feedback: stored ? 1 : 0, marked_wrong: 0, agent_false_positives: 0, false_positives: 0 }], requests: [report()] } };
        }
        if (method === "PUT" && url === "/api/investigation-feedback/" + id) { stored = true; return { status: 200, body: { status: "recorded", request_id: id, author: "web" } }; }
        return { status: 404, body: { error: "no such request " + url } };
      };
      const reads = () => requests.filter((r) => r.method === "GET" && r.url.split("?")[0] === "/api/investigation-feedback").length;
      const lines = () => byAttr(main, "data-fb-line").map((n) => n.textContent);
      await mountPage("feedback");
      const field = (name) => byAttr(main, "data-fb-field", name)[0];
      field("verdict").value = "wrong";
      await fire(field("verdict"), "change");
      await typeInto(field("comment"), "never a real block");
      /* Pressing the button moves the focus onto it, as a click does in a browser. */
      const save = byAttr(main, "data-fb-save", id)[0];
      save.focus();
      /* The gate is read at fetch time, so set around the click it holds the PUT alone; the poll's list read, made after it is cleared, answers at once. */
      let release;
      state.gate = new Promise((r) => { release = r; });
      const clicked = fire(save, "click");
      await settle(30);
      state.gate = null;
      page.renderAdmin(main, "feedback", { poll: true });
      await settle(30);
      const afterPoll = { reads: reads(), lines: lines() };
      release();
      await clicked;
      await settle(30);
      return {
        afterPoll,
        afterAnswer: { reads: reads(), lines: lines(), status: byAttr(main, "data-fb-status").map((n) => n.textContent) },
        writes: requests.filter((r) => r.method === "PUT").length,
      };
    },
    /* #12974: the feedback form's start and its limit. "own": another person's answer and this person's own (`mine`) are on the report.
       "other": only the other person's. "long": a comment one character over the limit, then Record. Returns the boxes, the PUTs and the status. */
    feedbackStart: async (kind) => {
      state.canEdit = true;
      const id = "11111111-1111-1111-1111-111111111111";
      const line = (author, mine, verdict, comment) => ({ verdict, corrected_verdict: "false_positive", missed_step: "step of " + author, comment, author, mine, recorded_at_utc: "2026-10-01T01:00:00Z" });
      const held = [line("bob", false, "wrong", "bob says")].concat(kind === "own" ? [line("ann", true, "partly", "ann says")] : []);
      state.responder = (method, url) => {
        if (method === "GET" && url.split("?")[0] === "/api/investigation-feedback") {
          return { status: 200, body: { hours_back: 168, can_record: true, requests_returned: 1, truncated: false, families: [], requests: [{
            request_id: id, server_name: "alpha", family: "blocking", first_metric: "Blocking", opened_at_utc: "2026-10-01T00:00:00Z",
            reported_at_utc: "2026-10-01T00:10:00Z", agent_id: "agent-a", report_verdict: "real", root_cause: "the nightly load blocks", summary: null, feedback: held }] } };
        }
        if (method === "PUT") return { status: 200, body: { status: "recorded", request_id: id, author: "ann" } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("feedback");
      const box = (name) => byAttr(main, "data-fb-field", name)[0];
      const boxes = ["verdict", "corrected_verdict", "missed_step", "comment"].map((n) => box(n).value);
      let count = null;
      if (kind === "long") {
        await typeInto(box("comment"), "x".repeat(4001));
        count = byAttr(main, "data-over-limit").map(text).filter(Boolean);
        await fire(byAttr(main, "data-fb-save", id)[0], "click");
      }
      return { boxes, count, cuts: "maxlength" in box("comment").attrs, typed: box("comment").value.length,
        writes: requests.filter((r) => r.method === "PUT").length, status: byAttr(main, "data-fb-status").map(text) };
    },
    /* #12974: the Write a note form. "removed" and "unreadable": server 5 is picked, the poll redraws with a list that lacks it or cannot be
       read, then Write note, then All servers is picked and Write note again. "slow": the poll redraws while the write is out and the new button is
       pressed. "notNumber": the days box holds text the browser gives as blank, the poll redraws, then Write note. "long": a note over the limit. */
    noteWrite: async (kind) => {
      state.canEdit = true;
      state.servers = [server(1, "Alpha"), server(5, "Echo")];
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/investigation-notes/pending?all=true") return { status: 200, body: { notes_returned: 0, truncated: false, notes: [] } };
        if (method === "PUT" && url === "/api/investigation-notes") return { status: 200, body: { status: "approved", note_id: 9 } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("pending");
      const box = (name) => byAttr(main, "data-note-field", name)[0];
      const save = () => byAttr(main, "data-action", "write-note")[0];
      const status = () => byAttr(main, "data-note-write-status", "1").map(text).join("|");
      const writes = () => requests.filter((r) => r.method === "PUT").map((r) => r.body);
      const redraw = async () => {
        const before = save();
        if (activeElement) activeElement.blur();
        page.renderAdmin(main, "pending", { poll: true });
        await settle(30);
        if (save() === before) throw new Error("the poll did not redraw the form");
      };
      await typeInto(box("note_text"), kind === "long" ? "x".repeat(2001) : "the import runs at night");
      if (kind === "removed" || kind === "unreadable") {
        await typeInto(box("server_id"), "5");
        if (kind === "removed") state.servers = [server(1, "Alpha")];
        else state.listReply = () => ({ status: 500, body: { error: "The store did not answer." } });
        await redraw();
        const choice = box("server_id").children.filter((o) => o.attrs.value === "5").map(text);
        await fire(save(), "click");
        const refused = { choice, picked: box("server_id").value, status: status(), writes: writes(), text: box("note_text").value };
        await typeInto(box("server_id"), "");
        await fire(save(), "click");
        return { refused, writes: writes() };
      }
      if (kind === "slow") {
        let release;
        state.gate = new Promise((r) => { release = r; });
        const first = fire(save(), "click");
        await settle(30);
        state.gate = null;
        await redraw();
        const disabled = save().disabled;
        await forceClick(save());
        await settle(30);
        const during = writes().length;
        release();
        await first;
        await settle(30);
        return { disabled, during, after: writes().length, status: status(), enabled: !save().disabled, text: box("note_text").value };
      }
      if (kind === "notNumber") {
        box("days").validity = { badInput: true };
        await typeInto(box("days"), "");
        await redraw();
      }
      const count = byAttr(main, "data-over-limit").map(text).filter(Boolean);
      await fire(save(), "click");
      return { count, cuts: "maxlength" in box("note_text").attrs, status: status(), writes: writes(), text: box("note_text").value.length };
    },
    /* #12974: the agent changes switch turned off, with the connection lost during the write. Returns the strips and the list reads after it. */
    agentSwitchLost: async () => {
      state.canEdit = true;
      let enabled = true;
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/agent-changes") return { status: 200, body: { enabled, can_decide: true, refusals: [], changes: [] } };
        if (method === "PUT") { enabled = false; throw new Error("connection reset"); }
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("agent-changes");
      await clickText(main, "Turn off agent changes");
      await settle(30);
      return { text: main.textContent, reads: requests.filter((r) => r.method === "GET" && r.url === "/api/agent-changes").length };
    },
    /* #5903: Approve on the Pending Notes tab. The page acts on the answer's reread flag: it reads the list again after an
       approval or a 404 (the list is stale) and does NOT after a 403 refusal or a 500 (the list is right, the person is told why). */
    decide: async (kind) => {
      state.canEdit = true;
      const note = (id) => ({
        note_id: id, server_id: 1, server_name: "alpha", metric_name: "Blocking", family: "blocking", story_path_hash: "ABCDEF0123456789",
        note_text: "note " + id, author: "agent:a", source_request_id: null, proposed_at_utc: "2026-10-01T00:00:00Z", expires_at_utc: "2026-12-30T00:00:00Z",
      });
      let pending = [note(7), note(8), { ...note(9), state: "expired" }];
      const answers = {
        approved: () => { pending = pending.filter((n) => n.note_id !== 7); return { status: 200, body: { status: "approved", note_id: 7 } }; },
        gone: () => { pending = pending.filter((n) => n.note_id !== 7); return { status: 404, body: { error: "That note is not pending: it was already decided, or it is gone." } }; },
        refused: () => ({ status: 403, body: { error: "This dashboard's store login has no write access, so it cannot decide notes. Decide them in the Viewer app.", reason: "store_refused" } }),
        signin: () => ({ status: 403, body: { error: "Sign in to the web as an admin to make this change, or use the Viewer.", reason: "sign_in_required" } }),
        broken: () => ({ status: 500, body: { error: "The store did not answer." } }),
      };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/investigation-notes/pending?all=true") return { status: 200, body: { notes_returned: pending.length, truncated: false, notes: pending } };
        if (method === "PUT" && url === "/api/investigation-notes/7/approve") return answers[kind]();
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("pending");
      const listReads = () => requests.filter((r) => r.method === "GET" && r.url === "/api/investigation-notes/pending?all=true").length;
      const approveIds = () => byAttr(main, "data-note-id").filter((b) => b.textContent === "Approve").map((b) => b.attrs["data-note-id"]);
      const before = listReads();
      const rowsBefore = approveIds();
      const rejectsBefore = byAttr(main, "data-note-id").filter((b) => b.textContent === "Reject").map((b) => b.attrs["data-note-id"]);
      const approve = byAttr(main, "data-note-id", "7").find((b) => b.textContent === "Approve");
      await fire(approve, "click");
      await settle(30);
      return {
        rowsBefore,
        rejectsBefore,
        listReadsBefore: before,
        listReadsAfter: listReads(),
        writes: requests.filter((r) => r.method === "PUT").map((r) => r.url),
        rowsAfter: approveIds(),
        status: byAttr(main, "data-note-status").map((n) => n.textContent),
      };
    },
    /* #7954: the Admin writes that ask before they go. The param is "<target>/<answer>": the target is override (Remove on a threshold
       override), switchOff or switchOn (the service-wide agent switch), undo (a non-plan agent change) or peopleIdentity, peopleGrant,
       peopleDisable (the People tab with Ann's details open) or peopleDelete (the People tab with the details open of Bo, who has no
       sign-in, grant or history); the answer, no or yes, is what window.confirm answers, or for switchOn which
       button of the Turn on panel is pressed. Returns the confirm sentences asked, every PUT sent (url, body), and whether the Turn on panel
       was on the page after the first press and after the answer. */
    confirmWrites: async (param) => {
      const [target, answer] = param.split("/");
      state.canEdit = true;
      state.confirmAnswer = answer === "yes";
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/fleet") return { status: 200, body: { cards: [{ server_id: 1, display_name: "Alpha" }], tags: [] } };
        if (method === "GET" && url === "/api/threshold-overrides") {
          return { status: 200, body: { can_edit: true, servers: [{ server_name: "alpha" }], tags: [], keys: [{ key: "cpu_percent", min: 1, max: 100 }],
            overrides: [{ server_id: 1, server_name: "alpha", tag_id: null, key: "cpu_percent", database: null, value: 95, global_value: 90, set_by: "person:ann", request_id: null, updated_at: "2026-10-01T00:00:00Z" }] } };
        }
        if (method === "GET" && url === "/api/agent-changes") {
          return { status: 200, body: { enabled: target !== "switchOn", can_decide: true, refusals: [], changes: [{
            called_id: "c-1", called_at_utc: "2026-10-01T00:00:00Z", server_name: "alpha", server_id: 1, kind: "module_recompile", tool: "recompile_module", actor: "agent-a",
            reason: "stale plan", result: "done", result_detail: null, undone_at_utc: null, undone_by: null, muted_alerts: 0, force_review: null, can_undo: true }] } };
        }
        if (method === "GET" && url === "/api/people") {
          return { status: 200, body: { can_decide: true, signed_in_admin: true, sign_in_key: "key-of-this-session", people: [{
            person_id: 1, display_name: "Ann", enabled: true, updated_by: "person:bob", updated_at_utc: "2026-10-01T00:00:00Z",
            identities: [{ identity_id: 11, kind: "web", external_id: "abcdefghijklmnop" }],
            grants: [{ grant_id: 21, capability: "approve", kinds: ["kill_session"], scope: "all" }] }, {
            person_id: 2, display_name: "Bo", enabled: true, has_history: false, updated_by: "person:bob", updated_at_utc: "2026-10-01T00:00:00Z",
            identities: [], grants: [] }] } };
        }
        if (method === "PUT") return { status: 200, body: { status: "updated", message: "Done." } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      const tab = target === "override" ? "overrides" : target.startsWith("people") ? "people" : "agent-changes";
      await mountPage(tab);
      if (tab === "people") await fire(buttons(main, "Open")[target === "peopleDelete" ? 1 : 0], "click");
      const confirmsBefore = confirms.length;
      const puts = () => requests.filter((r) => r.method === "PUT").map((r) => ({ url: r.url, body: r.body }));
      const panels = () => byAttr(main, "role", "alertdialog").length;
      const press = async (label) => {
        const b = byAttr(main, "aria-label", label).find((n) => n.tag === "button") || buttons(main, label)[0];
        if (!b) throw new Error("no button " + label);
        await fire(b, "click");
        await settle(30);
      };
      const labels = {
        override: "Remove cpu_percent for alpha", switchOff: "Turn off agent changes", undo: "Undo agent change c-1",
        peopleIdentity: "Remove Web sign-in abcdefgh...", peopleGrant: "Remove grant Approve server actions (Kill sessions), All servers", peopleDisable: "Disable Ann",
        peopleDelete: "Delete Bo", switchOn: "Turn on agent changes",
      };
      await press(labels[target]);
      const panelShown = panels();
      /* With no panel on the page there is nothing to answer; the result then shows the first press alone. */
      if (target === "switchOn" && panelShown) await press(answer === "yes" ? "Turn them on" : "Cancel");
      return { confirms: confirms.slice(confirmsBefore), writes: puts(), panelShown, panelAfter: panels() };
    },
    /* #7558: the Feedback tab with no reports in the window (param is the read's hours_back): returns the text the empty family table draws. */
    feedbackEmpty: async (hours) => {
      state.canEdit = false;
      state.responder = (method, url) => {
        if (method === "GET" && url.split("?")[0] === "/api/investigation-feedback") {
          return { status: 200, body: { hours_back: Number(hours), can_record: false, requests_returned: 0, truncated: false, families: [], requests: [] } };
        }
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("feedback");
      return { text: main.textContent };
    },
    /* #14157: servers 1 and 2 share a display name: the headings of the Feedback tab and the cases the Practice tab offers. */
    feedbackSharedNames: async () => {
      state.canEdit = true;
      const on = (id, server_id, server_name) => ({ request_id: id, server_id, server_name, family: "Blocking", first_metric: "Blocking Detected",
        opened_at_utc: "2026-10-14T10:00:00Z", reported_at_utc: "2026-10-14T10:12:00Z", agent_id: "agent:a", report_verdict: "real", root_cause: "a job",
        summary: null, corrections: [], feedback: [{ verdict: "right", corrected_verdict: null, missed_step: null, comment: null, author: "dana", mine: false, recorded_at_utc: "2026-10-14T11:00:00Z" }] });
      const requests = [on("r1", 1, "Sales Reporting"), on("r2", 2, "Sales Reporting"), on("r3", 3, "Billing")];
      const servers = [
        { server_id: 1, server_name: "sql-a.example.com", display_name: "Sales Reporting" },
        { server_id: 2, server_name: "sql-b.example.com", display_name: "Sales Reporting" },
        { server_id: 3, server_name: "sql-c.example.com", display_name: "Billing" },
      ];
      state.listReply = () => ({ status: 200, body: { server_count: 3, servers } });
      state.responder = (method, url) => {
        const path = url.split("?")[0];
        if (method === "GET" && path === "/api/investigation-feedback") return { status: 200, body: { hours_back: 720, can_record: true, requests_returned: 3, truncated: false, families: [], requests } };
        if (method === "GET" && path === "/api/investigation-practice-scores") return { status: 200, body: { hours_back: 720, agents: [] } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("feedback");
      const headings = all(main, (n) => n.tag === "h4").map((n) => n.textContent);
      await mountPage("practice");
      const cases = all(byAttr(main, "data-practice-case")[0], (n) => n.tag === "option").map((n) => n.textContent);
      return { headings, cases: cases.slice(1) };
    },
    /* #6265: a seat that can edit but holds no sign-in (a dashboard with no web token) sees the Pending Notes and Practice Scores lists,
       the sign-in sentence, and none of the write forms or the Approve and Reject buttons. */
    signedout: async (tab) => {
      state.canEdit = true;
      state.signedIn = false;
      const note = { note_id: 7, server_id: 1, server_name: "alpha", metric_name: "Blocking", family: "blocking", story_path_hash: "ABCDEF0123456789",
        note_text: "note 7", author: "agent:a", source_request_id: null, proposed_at_utc: "2026-10-01T00:00:00Z", expires_at_utc: "2026-12-30T00:00:00Z" };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/investigation-notes/pending?all=true") return { status: 200, body: { notes_returned: 1, truncated: false, notes: [note] } };
        if (method === "GET" && url.split("?")[0] === "/api/investigation-practice-scores") return { status: 200, body: { hours_back: 720, agents: [] } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage(tab);
      return {
        sentence: main.textContent.includes("Sign in to the web as an admin to make this change, or use the Viewer."),
        approveButtons: byAttr(main, "data-note-id").length,
        noteForm: byAttr(main, "data-note-write").length,
        practiceForm: byAttr(main, "data-practice-start").length,
        writes: requests.filter((r) => r.method === "PUT").length,
        practiceWindow: byAttr(main, "data-practice-window", "1").map((n) => n.textContent),
        stripClasses: all(main, (n) => n.classList.contains("strip")).map((n) => n.className + "|" + n.textContent.slice(0, 40)),
      };
    },
    /* #6936: the Routes tab on an editing seat. Edit on route 7 (a stored Critical only route), choose `severity` in the Severity box, Save:
       returns the write the page sent (method, url, body). The service answers 200 so the page repaints; the body is what is under test. */
    routeEdit: async (param) => {
      /* #6979: the param is `severity` or `severity,reportNotice`. The stored route is Critical only with the report notice at needs_person_or_change;
         the result also says what the notice box showed before it was changed. */
      const [severity, notice] = param.split(",");
      state.canEdit = true;
      const route = { route_id: 7, metric_match: "blocking", match_kind: "exact_metric", family: "performance", configured_channels: [], smtp_recipients: [],
        enabled: true, modified_at_utc: "2026-01-01T00:00:00.1234567Z", scope_server_id: null, scope_tag_id: null, agent_level: null, agent_max_per_hour: 10,
        agent_max_per_day: 50, agent_lease_minutes: 30, agent_expiry_minutes: 120, send_resolutions: null, fallback_route_id: null, severities: "critical", report_notice: "needs_person_or_change" };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes: [route] } };
        if (method === "GET" && url === "/api/agent-setup/access") return { status: 200, body: { can_edit_routes: true, can_edit_profiles: true } };
        if (method === "PUT" && url === "/api/notification-routes/7") return { status: 200, body: { status: "updated", route_id: 7 } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("routes");
      await fire(byAttr(main, "data-action", "edit-route")[0], "click");
      await settle(30);
      const reportNoticeShown = field("reportNotice").value;
      /* The hint under the notice box shows while the route has no agent level of its own and is hidden once a level is chosen.
         The level goes back before Save so the write is unchanged. */
      const hintNode = all(main, (n) => n.tag === "span" && (n.textContent || "").startsWith(" Applies once the Agent level"))[0];
      const hintState = () => ({ hidden: hintNode.hidden, disabled: field("reportNotice").disabled });
      const noticeAtInherit = hintState();
      await typeInto(field("level"), "1");
      const noticeAtInvestigate = hintState();
      await typeInto(field("level"), "0");
      const noticeAtOff = hintState();
      await typeInto(field("level"), "");
      await typeInto(field("severities"), severity);
      if (notice) await typeInto(field("reportNotice"), notice);
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      return { reportNoticeShown, noticeAtInherit, noticeAtInvestigate, noticeAtOff, writes: requests.filter((r) => r.method === "PUT").map((r) => ({ method: r.method, url: r.url, body: r.body })) };
    },
    /* #7656: the Bot channel box on the Routes tab. Edit on route 7 (stored with the bot channel C0123ABCDEF), type the param into the box,
       Save: returns what the box showed before, the strips the page drew after, and the writes it sent. A channel id is sent trimmed as
       slack_bot_channel; a channel name is refused by the form with the one sentence and no write goes out. */
    routeBotChannel: async (param) => {
      state.canEdit = true;
      const route = { route_id: 7, metric_match: "blocking", match_kind: "exact_metric", family: "performance", configured_channels: [], smtp_recipients: [],
        enabled: true, modified_at_utc: "2026-01-01T00:00:00.1234567Z", scope_server_id: null, scope_tag_id: null, agent_level: 1, agent_max_per_hour: 10,
        agent_max_per_day: 50, agent_lease_minutes: 30, agent_expiry_minutes: 120, send_resolutions: null, fallback_route_id: null, severities: "both", report_notice: "off",
        action_approval: "required", approval_single_person: false, slack_bot_channel: "C0123ABCDEF" };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes: [route] } };
        if (method === "GET" && url === "/api/agent-setup/access") return { status: 200, body: { can_edit_routes: true, can_edit_profiles: true } };
        if (method === "PUT" && url === "/api/notification-routes/7") return { status: 200, body: { status: "updated", route_id: 7 } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("routes");
      await fire(byAttr(main, "data-action", "edit-route")[0], "click");
      await settle(30);
      const box = field("botChannel");
      const botChannelShown = box ? box.value : null;
      if (box) await typeInto(box, param === undefined ? "" : param);
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      return {
        botChannelShown,
        strips: all(main, (n) => n.classList.contains("strip")).map((n) => n.textContent),
        writes: requests.filter((r) => r.method === "PUT").map((r) => ({ method: r.method, url: r.url, body: r.body })),
      };
    },
    /* #7952: Edit on route 7, Severity changed, Save: the service answers 409 (the route was changed elsewhere) and from then on the routes
       read carries the newer modified_at_utc. Returns, after the refusal, the strips and the Save button's label; after the Save on screen is
       pressed once more, the expected_modified_at of every PUT so far; and after Edit then Save, the PUTs and the strips. A PUT whose
       expected_modified_at is the newer version answers 200. */
    routeConflict: async () => {
      state.canEdit = true;
      const older = "2026-01-01T00:00:00.1234567Z";
      const newer = "2026-02-02T00:00:00.7654321Z";
      let saves = 0;
      const route = () => ({ route_id: 7, metric_match: "blocking", match_kind: "exact_metric", family: "performance", configured_channels: [], smtp_recipients: [],
        enabled: true, modified_at_utc: saves === 0 ? older : newer, scope_server_id: null, scope_tag_id: null, agent_level: null, agent_max_per_hour: 10,
        agent_max_per_day: 50, agent_lease_minutes: 30, agent_expiry_minutes: 120, send_resolutions: null, fallback_route_id: null, severities: "critical", report_notice: "off" });
      state.responder = (method, url, sent) => {
        if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes: [route()] } };
        if (method === "GET" && url === "/api/agent-setup/access") return { status: 200, body: { can_edit_routes: true, can_edit_profiles: true } };
        if (method === "PUT" && url === "/api/notification-routes/7") {
          saves++;
          if (sent.expected_modified_at !== newer) return { status: 409, body: { error: "This route was changed or removed since you opened it. Reload it and make the change again." } };
          return { status: 200, body: { status: "updated", route_id: 7 } };
        }
        return { status: 404, body: { error: "no such request " + url } };
      };
      const strips = () => all(main, (n) => n.classList.contains("strip")).map((n) => n.className + "|" + n.textContent);
      const saveLabel = () => byAttr(main, "data-action", "save-route").map((n) => n.textContent);
      const puts = () => requests.filter((r) => r.method === "PUT").map((r) => r.body.expected_modified_at);
      await mountPage("routes");
      await fire(byAttr(main, "data-action", "edit-route")[0], "click");
      await settle(30);
      await typeInto(field("severities"), "warning");
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      const afterRefusal = { strips: strips(), saveLabel: saveLabel(), puts: puts() };
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      const afterSecondPress = { saveLabel: saveLabel(), puts: puts() };
      await fire(byAttr(main, "data-action", "edit-route")[0], "click");
      await settle(30);
      await typeInto(field("severities"), "warning");
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      return { afterRefusal, afterSecondPress, afterEditAndSave: { strips: strips(), saveLabel: saveLabel(), puts: puts() } };
    },
    /* #7952, #7954: a write whose button is disabled while it is in flight. The param is the button pressed: routeSave (Edit on route 7, Severity
       changed, then Save), routeDelete (Delete on route 7, the confirm answered yes), profileSave (text typed, then Save profile), or on the Agent
       changes tab agentSwitch (Turn off agent changes, the confirm answered yes) and agentUndo (Undo on change c-1, the confirm answered yes). The
       write is held at the service; while it is held the button is pressed again, as a click (which a disabled button never receives) and forced
       past the disabled state; then the answer lands. Returns, during the hold, whether the pressed button is disabled, the writes sent so far and
       `tracked`, the disabled state of the Agent changes tab's switch and Undo buttons (null off that tab); after the second press, the writes; and
       after the answer, the writes, whether the pressed button is disabled, and `tracked` again. */
    inFlight: async (target) => {
      const agent = target.startsWith("agent");
      const route = { route_id: 7, metric_match: "blocking", match_kind: "exact_metric", family: "performance", configured_channels: [], smtp_recipients: [],
        enabled: true, modified_at_utc: "2026-01-01T00:00:00.1234567Z", scope_server_id: null, scope_tag_id: null, agent_level: null, agent_max_per_hour: 10,
        agent_max_per_day: 50, agent_lease_minutes: 30, agent_expiry_minutes: 120, send_resolutions: null, fallback_route_id: null, severities: "critical", report_notice: "off" };
      let routes = [route];
      if (agent) {
        state.canEdit = true;
        state.responder = (method, url) => {
          if (method === "GET" && url === "/api/agent-changes") {
            return { status: 200, body: { enabled: true, can_decide: true, refusals: [], changes: [{
              called_id: "c-1", called_at_utc: "2026-10-01T00:00:00Z", server_name: "alpha", server_id: 1, kind: "module_recompile", tool: "recompile_module", actor: "agent-a",
              reason: "stale plan", result: "done", result_detail: null, undone_at_utc: null, undone_by: null, muted_alerts: 0, force_review: null, can_undo: true }] } };
          }
          if (method === "PUT") return { status: 200, body: { status: "updated" } };
          return { status: 404, body: { error: "no such request " + url } };
        };
      } else {
        scopeSetup("ok", (method, url) => {
          if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes } };
          if (method === "GET" && url === "/api/environment-profiles") return { status: 200, body: { can_edit: true, max_length: 4000, profiles: [] } };
          if (method === "PUT" && url === "/api/notification-routes/7") return { status: 200, body: { status: "updated", route_id: 7 } };
          if (method === "DELETE" && url === "/api/notification-routes/7") { routes = []; return { status: 200, body: { status: "deleted", route_id: 7 } }; }
          if (method === "PUT" && url === "/api/environment-profiles") return { status: 200, body: { status: "updated" } };
          return null;
        });
      }
      await mountPage(agent ? "agent-changes" : target === "profileSave" ? "profiles" : "routes");
      const switchButton = () => buttons(main, "Turn off agent changes")[0] || null;
      const undoButton = () => byAttr(main, "aria-label", "Undo agent change c-1").find((n) => n.tag === "button") || null;
      let pressed;
      if (target === "routeSave") {
        await fire(byAttr(main, "data-action", "edit-route")[0], "click");
        await settle(30);
        await typeInto(field("severities"), "warning");
        pressed = byAttr(main, "data-action", "save-route")[0];
      } else if (target === "routeDelete") pressed = byAttr(main, "data-action", "delete-route")[0];
      else if (target === "profileSave") {
        await typeInto(byAttr(main, "data-field", "profile-text")[0], "Production fleet.");
        pressed = byAttr(main, "data-action", "save-profile")[0];
      } else if (target === "agentSwitch") pressed = switchButton();
      else if (target === "agentUndo") pressed = undoButton();
      if (!pressed) throw new Error("no button for " + target);
      const writes = () => requests.filter((r) => r.method !== "GET").map((r) => r.method + " " + r.url);
      const tracked = () => (agent ? { switch: switchButton() ? switchButton().disabled : null, undo: undoButton() ? undoButton().disabled : null } : null);
      let release;
      state.gate = new Promise((r) => { release = r; });
      const first = fire(pressed, "click");
      await settle(30);
      const during = { disabled: pressed.disabled, writes: writes(), tracked: tracked() };
      /* The second press is not awaited here: a write it wrongly sent would be held at the gate with the first, and lands with it. */
      const again = Promise.all([fire(pressed, "click"), forceClick(pressed)]);
      await settle(30);
      const afterSecondPress = { writes: writes() };
      state.gate = null;
      release();
      await Promise.all([first, again]);
      await settle(30);
      return { during, afterSecondPress, after: { disabled: pressed.disabled, writes: writes(), tracked: tracked() } };
    },
    /* #7611: the Database Protection ages on the Settings tab. The param is "<seat>" or "<seat>/<hours>,<minutes>,<hours>": the seat is
       `editor` or `readonly`, and the boxes are typed over with the values and Save is clicked. The reply says what the rows and boxes
       showed before, what was sent, and what the page said after. A save under the bounds answers 200; the service's own refusal is
       simulated by a 400 for a value the page let through. */
    protectionAges: async (param) => {
      const [seat, typed] = param.split("/");
      state.canEdit = seat === "editor";
      const settings = {
        alerts_enabled: true,
        backup_overdue: { enabled: false, threshold_hours: 168 },
        log_backup_overdue: { enabled: false, threshold_minutes: 60 },
        checkdb_overdue: { enabled: true, threshold_hours: 336 },
      };
      state.responder = (method, url, body) => {
        if (method === "GET" && url === "/api/read/get_alert_settings") return { status: 200, body: settings };
        if (method === "PUT" && url === "/api/alert-settings/database-protection") {
          if (body.checkdb_overdue.threshold_hours === 8760) return { status: 400, body: { error: "The service refused 8760." } };
          return { status: 200, body: { status: "updated" } };
        }
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("settings");
      const boxFor = (g) => field("database-protection-" + g);
      const rowTexts = textsUnder(main).filter((t) => /overdue/i.test(t) && /\(hours\)|\(minutes\)|^(168|60|336)$/.test(t));
      const before = boxFor("backup_overdue") ? ["backup_overdue", "log_backup_overdue", "checkdb_overdue"].map((g) => boxFor(g).value) : null;
      const labels = all(main, (n) => n.tag === "span" && (n.textContent || "").includes("when older than")).map((n) => n.textContent);
      let after = null;
      if (typed && before) {
        const values = typed.split(",");
        await typeInto(boxFor("backup_overdue"), values[0]);
        await typeInto(boxFor("log_backup_overdue"), values[1]);
        await typeInto(boxFor("checkdb_overdue"), values[2]);
        await fire(byAttr(main, "data-action", "save-database-protection")[0], "click");
        await settle(30);
        after = {
          status: all(main, (n) => n.attrs && n.attrs["data-field"] === "database-protection-status").map(text),
          boxes: boxFor("backup_overdue") ? ["backup_overdue", "log_backup_overdue", "checkdb_overdue"].map((g) => boxFor(g).value) : null,
        };
      }
      return { rowTexts, form: before !== null, before, labels, after, writes: requests.filter((r) => r.method === "PUT").map((r) => ({ url: r.url, body: r.body })) };
    },
    /* #12805: editing a settings section in place. Edit, type one value, let the poll repaint, then Save twice: the first answer
       refuses, the second saves. */
    settingsEdit: async () => {
      state.canEdit = true;
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: false, admin_writes_off: false } });
      const settings = { alerts_enabled: true, cpu: { enabled: true, threshold_percent: 80, mode: "sql" } };
      let refuse = true;
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/read/get_alert_settings") return { status: 200, body: settings };
        if (method === "GET" && url === "/api/service-flags") return { status: 200, body: { status: "ok", flags: { paused: false, max_concurrent_sweeps: 4 } } };
        if (method === "PUT" && url === "/api/alert-settings") {
          if (refuse) { refuse = false; return { status: 400, body: { error: "The service refused that." } }; }
          return { status: 200, body: { status: "updated" } };
        }
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("settings");
      const box = () => byAttr(main, "data-setting", "cpu.threshold_percent")[0] || null;
      const press = async (action) => { await fire(byAttr(main, "data-action", action)[0], "click"); await settle(30); };
      await press("edit-settings");
      await typeInto(box(), "90");
      activeElement = null;
      page.renderAdmin(main, "settings", { poll: true });
      await settle(30);
      const afterPoll = box().value;
      await press("save-settings");
      const refused = { box: box() && box().value, status: all(main, (n) => n.attrs && n.attrs["data-field"] === "settings-status").map(text) };
      await press("save-settings");
      return { afterPoll, refused, open: box() !== null, writes: requests.filter((r) => r.method === "PUT").map((r) => ({ url: r.url, body: r.body })) };
    },
    /* #7951: the 60 s poll's render (renderAdmin with { poll: true }) on an Admin tab that holds a form, for a signed-in admin.
       "focus": the Routes tab, the Match box focused, then the poll's render; returns whether that same box is still on the page and still
       focused. "draft": Alert Settings, text typed into the report Title, the poll's render with the focus still in the box, then "200"
       typed into the full-backup age, the focus dropped, and the poll's render again (the tab rebuilds); then Save on the report; returns
       the boxes' values at each step, whether the Title box is the same node, and the PUT bodies. "preview": Preview pressed with its read
       held, the poll's render while it is in flight (no box has the focus, so the tab rebuilds), then the read answers; returns the preview
       box's text while held and after, whether the box is a new node, and what the box taken off the page holds. "switch": text typed into
       the report Title and the full-backup age without Save, then Routes and back to Alert Settings, and again with Admin left for the
       fleet page and come back to; returns the two boxes' values after each return. "servers": the Servers tab, Alpha's form open, the Host
       box typed into and focused, then the poll's render; returns how many list reads the poll made and whether the box kept its node,
       its focus and its text. "checkbox": Alert Settings, the report's enabled checkbox focused, then the poll's render; returns whether
       the tab was redrawn (the Title box is a new node) and how many settings reads were made. */
    adminPoll: async (param) => {
      state.canEdit = true;
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: false, admin_writes_off: false } });
      const settings = {
        alerts_enabled: true,
        backup_overdue: { enabled: true, threshold_hours: 168 },
        log_backup_overdue: { enabled: true, threshold_minutes: 60 },
        checkdb_overdue: { enabled: true, threshold_hours: 336 },
        daily_report: { enabled: true, send_at: "07:30", time_zone: "UTC", title: "Daily" },
      };
      let hold = null;
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/agent-setup/access") return { status: 200, body: { can_edit_routes: true, can_edit_profiles: true } };
        if (method === "GET" && url === "/api/fleet") return { status: 200, body: { cards: [{ server_id: 1, display_name: "Alpha" }], tags: [] } };
        if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes: [] } };
        if (method === "GET" && url === "/api/read/get_alert_settings") return { status: 200, body: settings };
        if (method === "GET" && url === "/api/read/get_daily_health_report") return { status: 200, body: { subject: "Daily Health Report: alpha", text: "PREVIEW BODY 123" }, hold };
        if (method === "PUT" && url === "/api/alert-settings/daily-report") return { status: 200, body: { status: "updated" } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      const poll = async (tab) => { page.renderAdmin(main, tab, { poll: true }); await settle(30); };
      const dailyBox = (name) => byAttr(main, "data-field", "daily-report-" + name).find((n) => n.tag === "input") || null;
      const ageBox = (group) => byAttr(main, "data-field", "database-protection-" + group).find((n) => n.tag === "input") || null;
      if (param === "focus") {
        await mountPage("routes");
        const match = field("match");
        match.focus();
        await poll("routes");
        return { onPage: match.isConnected, focused: activeElement === match, sameNode: field("match") === match };
      }
      if (param === "draft") {
        await mountPage("settings");
        const first = dailyBox("title");
        await typeInto(first, "Typed title");
        await poll("settings");
        const focusKept = { sameNode: dailyBox("title") === first, title: dailyBox("title").value, focused: activeElement === first };
        await typeInto(ageBox("backup_overdue"), "200");
        ageBox("backup_overdue").blur();
        await poll("settings");
        const rebuilt = {
          sameNode: dailyBox("title") === first, title: dailyBox("title").value, sendAt: dailyBox("send-at").value, zone: dailyBox("time-zone").value,
          backup: ageBox("backup_overdue").value, log: ageBox("log_backup_overdue").value, checkdb: ageBox("checkdb_overdue").value,
        };
        await fire(byAttr(main, "data-action", "save-daily-report")[0], "click");
        await settle(30);
        return { focusKept, rebuilt, afterSave: dailyBox("title").value, writes: requests.filter((r) => r.method === "PUT").map((r) => r.body) };
      }
      if (param === "preview") {
        await mountPage("settings");
        let release;
        hold = new Promise((r) => { release = r; });
        const before = byAttr(main, "data-field", "daily-report-preview-box")[0];
        const clicked = fire(byAttr(main, "data-action", "preview-daily-report")[0], "click");
        await settle(30);
        await poll("settings");
        const during = byAttr(main, "data-field", "daily-report-preview-box")[0];
        const whileHeld = text(during);
        release();
        await clicked;
        await settle(30);
        const after = byAttr(main, "data-field", "daily-report-preview-box")[0];
        return { newBox: during !== before, whileHeld, onPage: text(after), offPage: text(before), reads: requests.filter((r) => r.url === "/api/read/get_daily_health_report").length };
      }
      if (param === "switch") {
        const typeBoth = async () => {
          await typeInto(dailyBox("title"), "Typed title");
          await typeInto(ageBox("backup_overdue"), "200");
        };
        const values = () => ({ title: dailyBox("title").value, backup: ageBox("backup_overdue").value });
        await mountPage("settings");
        await typeBoth();
        await mountPage("routes");
        await mountPage("settings");
        const afterTabs = values();
        await typeBoth();
        /* Leaving Admin: the hash moves to another page, which is drawn into main in the tab body's place, and then back. */
        await leaveHash("#/fleet");
        main.replaceChildren(new FakeNode("div"));
        await settle();
        await leaveHash("#/admin/settings");
        await mountPage("settings");
        return { afterTabs, afterLeaving: values() };
      }
      if (param === "servers") {
        seed();
        await mountPage("servers");
        await clickEdit(1);
        const host = field("host");
        await typeInto(host, "sql-prod-01");
        state.servers = [alpha, charlie];
        const listBefore = listGets();
        await poll("servers");
        return { listReads: listGets() - listBefore, activeIsHost: activeElement === host, sameHost: field("host") === host, hostValue: host.value, rows: tableRows() };
      }
      if (param === "checkbox") {
        await mountPage("settings");
        const first = dailyBox("title");
        dailyBox("enabled").focus();
        const focusedType = activeElement ? activeElement.type : null;
        await poll("settings");
        return { focusedType, redrawn: dailyBox("title") !== first, reads: requests.filter((r) => r.url === "/api/read/get_alert_settings").length };
      }
      throw new Error("unknown adminPoll case " + param);
    },
    /* #7700: Alert Settings, Practice Scores and Pending Notes on a signed-in admin's seat. The param is "<tab>/<off|on>": "off" is a managed
       store with web.allowAdminWrites off (the session says so), "on" the same seat with the switch on. Returns the forms and buttons the
       page drew and the strips it showed. */
    writesOff: async (param) => {
      const [tab, mode] = param.split("/");
      state.canEdit = true;
      /* "offSignedOut" is a can-edit seat that is NOT signed in, on the same store: the switch is checked before the sign-in. */
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: mode !== "offSignedOut", managed_store: true, admin_writes_off: mode === "off" || mode === "offSignedOut" } });
      const note = { note_id: 7, server_id: 1, server_name: "alpha", metric_name: "Blocking", family: "blocking", story_path_hash: "ABCDEF0123456789",
        note_text: "note 7", author: "agent:a", source_request_id: null, proposed_at_utc: "2026-10-01T00:00:00Z", expires_at_utc: "2026-12-30T00:00:00Z" };
      const settings = {
        alerts_enabled: true,
        backup_overdue: { enabled: false, threshold_hours: 168 },
        log_backup_overdue: { enabled: false, threshold_minutes: 60 },
        checkdb_overdue: { enabled: true, threshold_hours: 336 },
        daily_report: { enabled: true, send_at: "07:30", time_zone: "UTC", title: "Daily" },
      };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/read/get_alert_settings") return { status: 200, body: settings };
        if (method === "GET" && url === "/api/investigation-notes/pending?all=true") return { status: 200, body: { notes_returned: 1, truncated: false, notes: [note] } };
        if (method === "GET" && url.split("?")[0] === "/api/investigation-practice-scores") return { status: 200, body: { hours_back: 720, agents: [] } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage(tab);
      return {
        saveButtons: byAttr(main, "data-action", "save-database-protection").length + byAttr(main, "data-action", "save-daily-report").length,
        practiceForm: byAttr(main, "data-practice-start").length,
        noteForm: byAttr(main, "data-note-write").length,
        decideButtons: byAttr(main, "data-note-id").length,
        rows: all(main, (n) => n.tag === "td").map((n) => n.textContent).join(" | "),
        strips: all(main, (n) => n.classList.contains("strip")).map((n) => n.textContent),
        text: main.textContent,
      };
    },
    /* #7700: the Daily Health Report's Preview on the Settings tab of a can-edit seat. The param is "off" or "on" (web.allowAdminWrites).
       Preview is a read, so it is drawn either way; Save only with the switch on. Preview is pressed and the box it drew is returned. */
    writesOffPreview: async (param) => {
      state.canEdit = true;
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: true, admin_writes_off: param === "off" } });
      const settings = {
        alerts_enabled: true,
        daily_report: { enabled: true, send_at: "07:30", time_zone: "UTC", title: "Daily" },
      };
      state.responder = (method, url) => {
        if (method === "GET" && url === "/api/read/get_alert_settings") return { status: 200, body: settings };
        if (method === "GET" && url === "/api/read/get_daily_health_report") return { status: 200, body: { subject: "Daily Health Report: alpha", text: "PREVIEW BODY 123" } };
        return { status: 404, body: { error: "no such request " + url } };
      };
      await mountPage("settings");
      const previewButtons = byAttr(main, "data-action", "preview-daily-report");
      const saveButtons = byAttr(main, "data-action", "save-daily-report").length;
      const inputs = all(main, (n) => n.attrs && typeof n.attrs["data-field"] === "string" && n.attrs["data-field"].startsWith("daily-report-") && (n.tag === "input" || n.tag === "select")).length;
      if (previewButtons.length) {
        await fire(previewButtons[0], "click");
        await settle(30);
      }
      const box = byAttr(main, "data-field", "daily-report-preview-box")[0];
      return {
        previewButtons: previewButtons.length,
        saveButtons,
        inputs,
        previewText: box ? box.textContent : null,
        reads: requests.filter((r) => r.url === "/api/read/get_daily_health_report").length,
        writes: requests.filter((r) => r.method !== "GET").length,
      };
    },
    /* #7950: the Servers tab of a can-edit seat on a managed store with web.allowAdminWrites off ("off") or on ("on"). The switch never
       covered adding and editing servers (they follow the edit seat), so Edit is drawn either way; with the switch off the line under the
       Admin heading names the changes that are off and says servers still save. Returns that line (null when none is drawn) and the Edit
       buttons drawn. */
    writesOffServers: async (param) => {
      seed();
      state.canEdit = true;
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: true, admin_writes_off: param === "off" } });
      await mountPage("servers");
      const heading = all(main, (n) => n.classList.contains("admin-writes-off"))[0];
      return { heading: heading && heading.children.length ? text(heading) : null, editButtons: buttons(main, "Edit").length };
    },
    /* One call of an admin.js export, {"fn": "buildEditBody", "args": [...]} on stdin, printed as {"result": ...}; or
       {"calls": [{"fn": ..., "args": [...]}, ...]} for a table of calls in one process, printed as {"results": [...]}.
       An export that is not a function (EDIT_FIELDS) is returned as it is. */
    /* #7558: the strip a panel's note draws. A panel that names `noteQuiet` (its note only explains the table) draws the quiet caption, one
       that does not keeps the yellow strip, with and without a short sentence behind "More detail". Returns each strip's class. */
    noteStrips: async () => {
      const draw = (desc) => util.noteStrip(desc, "A note the read sent.", {}).className;
      return {
        quiet: draw({ noteQuiet: true }),
        loud: draw({}),
        quietWithShort: draw({ noteQuiet: true, noteShort: "Short." }),
        loudWithShort: draw({ noteShort: "Short." }),
      };
    },
    /* #7558: a panel drawn through renderPanel (so loadPanelBody) whose read sends a main note and two more notes. Returns the class of each
       strip the panel drew, main note first: a panel that names `noteQuiet` draws all three as captions, one that does not draws all three
       yellow. */
    panelNotes: async () => {
      const panels = await import(pathToFileURL(path.join(scratch, "panels.js")).href);
      state.responder = (method, url) => (url.startsWith("/api/read/get_panel_notes")
        ? { status: 200, body: { rows: [{ a: 1 }], main_note: "Main note.", extra_one: "First extra note.", extra_two: "Second extra note." } }
        : { status: 404, body: {} });
      const draw = async (extra) => {
        const holder = new FakeNode("div");
        util.mount(holder, panels.renderPanel({
          title: "Notes", read: "get_panel_notes", params: { server: "SRV1" }, viz: "table", rowsKey: "rows", columns: [{ key: "a", label: "A" }],
          noteKey: "main_note", moreNoteKeys: ["extra_one", "extra_two"], ...extra,
        }));
        await settle();
        return all(holder, (n) => n.classList.contains("strip")).map((n) => ({ className: n.className, text: n.textContent }));
      };
      return { quiet: await draw({ noteQuiet: true }), loud: await draw({}) };
    },
    /* #7558: the Servers tab's summary line under a signed-in session. The param is "ok" (a quiet caption) or "probeFailed" (the sign-in
       probe failed: a real warning, the yellow strip). Returns the class of the strip that carries the server count. */
    serversSummary: async (param) => {
      state.canEdit = true;
      state.sessionReply = () => ({ status: 200, body: { can_edit: true, signed_in_admin: true, managed_store: false, admin_writes_off: false, probe_failed: param === "probeFailed" } });
      await mountPage("servers");
      const strip = all(main, (n) => n.classList.contains("strip") && /servers?\. /.test(n.textContent))[0];
      return { className: strip ? strip.className : null, text: strip ? strip.textContent : null };
    },
    /* #7949: Edit then Save on a route scoped to server 7 (disabled, so not in the fleet read). Returns what the Applies to box offered and showed,
       what the tab said about the lists, and the write. Param: "disabled" (both reads work), "unreadable" (both fail), "serversFail" or "fleetFails" (one fails). */
    routeScope: async (param) => {
      const route = { route_id: 7, metric_match: "blocking", match_kind: "exact_metric", family: "performance", configured_channels: [], smtp_recipients: [],
        enabled: true, modified_at_utc: "2026-01-01T00:00:00.1234567Z", scope_server_id: 7, scope_tag_id: null, agent_level: null, agent_max_per_hour: 10,
        agent_max_per_day: 50, agent_lease_minutes: 30, agent_expiry_minutes: 120, send_resolutions: null, fallback_route_id: null, severities: "critical", report_notice: "off" };
      scopeSetup(param, (method, url) => {
        if (method === "GET" && url === "/api/read/get_notification_routes") return { status: 200, body: { routes: [route] } };
        if (method === "PUT" && url === "/api/notification-routes/7") return { status: 200, body: { status: "updated", route_id: 7 } };
        return null;
      });
      await mountPage("routes");
      await fire(byAttr(main, "data-action", "edit-route")[0], "click");
      await settle(30);
      const scope = asBrowser(field("scope"));
      const shown = scope.value;
      const options = optionValues(scope);
      const notes = all(main, (n) => n.classList.contains("strip")).map((n) => n.textContent).filter((t) => /could not be read/.test(t));
      await fire(byAttr(main, "data-action", "save-route")[0], "click");
      await settle(30);
      return { shown, options, notes, writes: requests.filter((r) => r.method === "PUT").map((r) => r.body) };
    },
    /* #7949: the Environment Profiles tab with a profile for server 7. The picker is set to server 7 and Save is pressed with the text cleared
       (a removal). Returns the picker's options, whether it holds server 7, and the write. */
    profileScope: async (param) => {
      scopeSetup(param, (method, url) => {
        if (method === "GET" && url === "/api/environment-profiles") {
          return { status: 200, body: { can_edit: true, max_length: 4000, profiles: [{ scope_server_id: 7, scope_tag_id: null, profile_text: "Retired in March", modified_at_utc: "2026-01-01T00:00:00Z" }] } };
        }
        if (method === "PUT" && url === "/api/environment-profiles") return { status: 200, body: { status: "removed" } };
        return null;
      });
      await mountPage("profiles");
      const scope = field("profile-scope");
      const options = optionValues(scope);
      const hasServer7 = options.some((o) => o.startsWith("s7|"));
      if (hasServer7) {
        await typeInto(scope, "s7");
        await typeInto(byAttr(main, "data-field", "profile-text")[0], "");
        await fire(byAttr(main, "data-action", "save-profile")[0], "click");
        await settle(30);
      }
      const listed = all(main, (n) => n.tag === "td").map((n) => n.textContent).filter((t) => t.startsWith("Server:"));
      const notes = all(main, (n) => n.classList.contains("strip")).map((n) => n.textContent).filter((t) => /could not be read/.test(t));
      return { options, hasServer7, listed, notes, writes: requests.filter((r) => r.method === "PUT").map((r) => r.body) };
    },
    /* #12970: text typed for the fleet and server 7, a refused fleet save, then a second one. */
    profileConflict: async () => {
      let saved = { scope_server_id: null, scope_tag_id: null, profile_text: "first", modified_at_utc: "2026-01-01T00:00:00Z" };
      scopeSetup("disabled", (method, url, sent) => {
        if (method === "GET" && url === "/api/environment-profiles") return { status: 200, body: { can_edit: true, max_length: 4000, profiles: [saved] } };
        if (method === "PUT" && url === "/api/environment-profiles") {
          return sent.expected_modified_at === saved.modified_at_utc
            ? { status: 200, body: { status: "saved" } } : { status: 409, body: { error: "changed" } };
        }
        return null;
      });
      await mountPage("profiles");
      const text = () => byAttr(main, "data-field", "profile-text")[0].value;
      const press = async () => { await fire(byAttr(main, "data-action", "save-profile")[0], "click"); await settle(30); };
      await typeInto(byAttr(main, "data-field", "profile-text")[0], "mine");
      field("profile-scope").value = "s7";
      await fire(field("profile-scope"), "change");
      const otherScope = text();
      field("profile-scope").value = "";
      await fire(field("profile-scope"), "change");
      const back = text();
      saved = { ...saved, profile_text: "theirs", modified_at_utc: "2026-02-02T00:00:00Z" };
      /* A redraw reads the newer version; the typed text still belongs to the older one. */
      await mountPage("profiles");
      await press();
      const kept = text();
      const theirs = byAttr(main, "data-role", "profile-theirs-text").map((n) => n.textContent);
      await press();
      return { otherScope, back, kept, theirs, versions: requests.filter((r) => r.method === "PUT").map((r) => r.body.expected_modified_at) };
    },
    /* #12974: a pasted profile text over the limit, then one at the limit. */
    profileOverLimit: async () => {
      scopeSetup("disabled", (method, url) => {
        if (url !== "/api/environment-profiles") return null;
        return { status: 200, body: method === "GET" ? { can_edit: true, max_length: 4000, profiles: [] } : { status: "saved" } };
      });
      await mountPage("profiles");
      const box = () => byAttr(main, "data-field", "profile-text")[0];
      const count = () => byAttr(main, "data-over-limit").map(text).filter(Boolean);
      const press = async () => { await fire(byAttr(main, "data-action", "save-profile")[0], "click"); await settle(30); };
      await typeInto(box(), "x".repeat(4001));
      const typed = count();
      await press();
      const refused = { cut: "maxlength" in box().attrs, length: box().value.length, count: count(), text: text(main), writes: requests.filter((r) => r.method === "PUT").length };
      await typeInto(box(), "x".repeat(4000));
      const atLimit = count();
      await press();
      return { typed, refused, atLimit, writes: requests.filter((r) => r.method === "PUT").length };
    },
    /* #7949: what the scope pickers (routes, profiles and the People grant box all read it) are built from. */
    scopes: async (param) => {
      scopeSetup(param, (method, url) => (param === "samename" && method === "GET" && url === "/api/investigation-notes/pending?all=true"
        ? { status: 200, body: { notes_returned: 0, truncated: false, notes: [] } } : null));
      if (param !== "samename") return await page.readScopes();
      state.servers = [server(3, "Orders", { server_name: "sql-a" }), server(7, "Orders", { server_name: "sql-b", status: "Disabled" })];
      const scopes = await page.readScopes();
      await mountPage("pending");
      return { ...scopes, note: optionValues(byAttr(main, "data-note-field", "server_id")[0]) };
    },
    pure: async () => {
      const request = JSON.parse(await readStdin());
      const call = ({ fn, args = [] }) => {
        const source = [page, actionsPage, agentSetupPage, writesPage].find((m) => fn in m) || null;
        if (!source) throw new Error("admin.js exports no " + fn);
        return typeof source[fn] === "function" ? source[fn](...args) : source[fn];
      };
      /* A call may be async (writeNote); `writes` counts the changes (not the reads) the calls sent. */
      const out = Array.isArray(request.calls) ? { results: await Promise.all(request.calls.map(call)) } : { result: await call(request) };
      out.writes = requests.filter((r) => r.method !== "GET").length;
      return out;
    },
  };
  if (!(scenario in scenarios)) throw new Error("unknown scenario " + scenario);
  output = await scenarios[scenario](scenarioParam);
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}
const nonFinite = (k, v) => (typeof v === "number" && !Number.isFinite(v) ? { $number: String(v) } : v);
process.stdout.write(JSON.stringify(output, nonFinite) + "\n", () => process.exit(0));
