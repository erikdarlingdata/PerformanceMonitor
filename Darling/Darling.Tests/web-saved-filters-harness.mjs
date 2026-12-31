/* #14308: which column filters the shipped web pages can save, and whether a filter saved by the last release is still on.
       node web-saved-filters-harness.mjs <js folder> collect            prints one JSON line per table: [store key, [column ids]]
       node web-saved-filters-harness.mjs <js folder> check <that file>  prints {"tables":n,"lost":[{"table","column"}]}
   Both draw every route the way a hash change does, on a fake DOM, with every read answered by a made-up reply that has one row
   under any list name and a value in any field. `collect` sets each filter through its own button and text box, and reads the store. */
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";

const [root, mode, fixture, passText] = process.argv.slice(2);
const STORE_KEY = "pm.gridFilters.v1";
const SERVER = "sql1";
const POSTGRES = "pg1";
const verbose = process.env.SAVED_FILTERS_VERBOSE === "1";
/* `route|grid id` of a store key. A label can hold any character, a route and the ids of the grids hold no bar. */
const tableOf = (key) => key.split("|").slice(0, 2).join("|");

/* One browser start per pass: tables that share a route and grid id each get a pass of their own, because the page carries
   an old entry over only when it is the one of its kind. */
if (mode === "check" && passText === undefined) {
  const seen = new Map();
  const entries = readFileSync(fixture, "utf8").split("\n").filter((l) => l.trim()).map((l) => JSON.parse(l));
  const passes = Math.max(0, ...entries.map(([key]) => { seen.set(tableOf(key), (seen.get(tableOf(key)) || 0) + 1); return seen.get(tableOf(key)); }));
  const result = { tables: 0, lost: [] };
  for (let pass = 0; pass < passes; pass++) {
    const run = spawnSync(process.execPath, [fileURLToPath(import.meta.url), root, "check", fixture, String(pass)], { encoding: "utf8", maxBuffer: 1 << 26 });
    if (run.status !== 0) {
      console.error("pass " + pass + " failed: " + run.stderr);
      process.exit(1);
    }
    const one = JSON.parse(run.stdout.trim().split("\n").pop());
    result.tables += one.tables;
    result.lost.push(...one.lost);
  }
  console.log(JSON.stringify(result));
  process.exit(0);
}

/* ── the fake page ── */
const noop = () => {};
let created = []; // every element made since the route changed, attached or not
/* A page that loops over a made-up value (a bucket width, a last page) would never end: it is stopped with an error instead. */
let steps = 0;
const step = () => { if (++steps > 200000) throw new Error("the page never stops reading the made-up reply"); };
class FakeNode {
  constructor(tag) {
    Object.assign(this, { tagName: String(tag).toUpperCase(), attrs: {}, dataset: {}, children: [], listeners: {}, parentNode: null, className: "", value: "", checked: false, disabled: false, hidden: false, own: "", options: [], selectedIndex: -1 });
    this.style = { setProperty: noop, removeProperty: noop, getPropertyValue: () => "" };
    const names = () => this.className.split(/\s+/).filter(Boolean);
    this.classList = {
      add: (...c) => { this.className = [...new Set([...names(), ...c])].join(" "); },
      remove: (...c) => { this.className = names().filter((x) => !c.includes(x)).join(" "); },
      contains: (c) => names().includes(c),
      toggle: (c, on) => { const put = on === undefined ? !names().includes(c) : on; if (put) this.classList.add(c); else this.classList.remove(c); return put; },
    };
    step();
    created.push(this);
  }
  get childNodes() { return this.children; }
  get firstChild() { return this.children[0] || null; }
  get lastChild() { return this.children[this.children.length - 1] || null; }
  get firstElementChild() { return this.firstChild; }
  get childElementCount() { return this.children.length; }
  get parentElement() { return this.parentNode; }
  get nextSibling() { const s = this.parentNode ? this.parentNode.children : []; return s[s.indexOf(this) + 1] || null; }
  get isConnected() { return true; }
  get textContent() { return this.own + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.own = v == null ? "" : String(v); this.children = []; }
  get id() { return this.attrs.id || ""; }
  set id(v) { this.attrs.id = v; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "value") this.value = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  hasAttribute(k) { return k in this.attrs; }
  removeAttribute(k) { delete this.attrs[k]; }
  toggleAttribute(k, on) { if (on) this.attrs[k] = ""; else delete this.attrs[k]; }
  insertBefore(n, before) {
    const node = n instanceof FakeNode ? n : new FakeNode("#text");
    if (node !== n) node.own = String(n);
    if (node.tagName === "#FRAGMENT") { for (const c of [...node.children]) this.insertBefore(c, before); return node; }
    node.remove();
    const at = before ? this.children.indexOf(before) : -1;
    this.children.splice(at < 0 ? this.children.length : at, 0, node);
    node.parentNode = this;
    return node;
  }
  appendChild(c) { return this.insertBefore(c, null); }
  append(...cs) { for (const c of cs) this.appendChild(c); }
  prepend(...cs) { const first = this.firstChild; for (const c of cs) this.insertBefore(c, first); }
  replaceChildren(...cs) { this.textContent = ""; this.append(...cs); }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parentNode = null; return c; }
  replaceChild(n, o) { this.insertBefore(n, o); return this.removeChild(o); }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  replaceWith(...ns) { if (!this.parentNode) return; for (const n of ns) this.parentNode.insertBefore(n, this); this.remove(); }
  before(...ns) { if (this.parentNode) for (const n of ns) this.parentNode.insertBefore(n, this); }
  after(...ns) { const next = this.nextSibling; if (this.parentNode) for (const n of ns) this.parentNode.insertBefore(n, next); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  removeEventListener(t, fn) { this.listeners[t] = (this.listeners[t] || []).filter((x) => x !== fn); }
  dispatchEvent(e) { this.fire(e.type, e); return true; }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ type: t, target: this, currentTarget: this, preventDefault: noop, stopPropagation: noop, ...e }); }
  contains(n) { for (; n; n = n.parentNode) if (n === this) return true; return false; }
  matches(sel) {
    return String(sel).split(",").some((p) => {
      const pieces = p.trim().match(/#[\w-]+|\.[\w-]+|\[[^\]]+\]|^[a-zA-Z][\w-]*/g);
      if (!pieces || pieces.join("") !== p.trim()) return false;
      return pieces.every((x) => {
        if (x[0] === "#") return this.attrs.id === x.slice(1);
        if (x[0] === ".") return this.classList.contains(x.slice(1));
        if (x[0] !== "[") return this.tagName === x.toUpperCase();
        const m = x.slice(1, -1).match(/^([\w-]+)(?:="?([^"]*)"?)?$/);
        return !!m && m[1] in this.attrs && (m[2] === undefined || this.attrs[m[1]] === m[2]);
      });
    });
  }
  closest(sel) { for (let n = this; n; n = n.parentNode) if (n.matches(sel)) return n; return null; }
  querySelectorAll(sel) { return this.children.flatMap((c) => [...(c.matches(sel) ? [c] : []), ...c.querySelectorAll(sel)]); }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  getBoundingClientRect() { return { top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0 }; }
  getContext() { return null; }
  cloneNode() { return new FakeNode(this.tagName); }
  focus() {} blur() {} click() { this.fire("click"); } select() {} scrollIntoView() {} scrollTo() {} setSelectionRange() {} showModal() {} close() {}
}
globalThis.Node = globalThis.Element = globalThis.HTMLElement = FakeNode;
const make = (tag) => new FakeNode(tag || "div");
const byId = new Map();
globalThis.document = {
  createElement: make, createElementNS: (ns, tag) => make(tag), createDocumentFragment: () => make("#fragment"),
  createTextNode: (t) => { const n = make("#text"); n.own = String(t); return n; },
  getElementById: (id) => { if (!byId.has(id)) byId.set(id, make()); return byId.get(id); },
  querySelector: () => null, querySelectorAll: () => [], addEventListener: noop, removeEventListener: noop,
  body: make("body"), head: make("head"), documentElement: make("html"), cookie: "", hidden: false, visibilityState: "visible", activeElement: null, title: "",
};
const listeners = {};
globalThis.window = globalThis;
globalThis.location = { hash: "", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost", reload: noop, replace: noop, assign: noop };
globalThis.history = { pushState: noop, replaceState: noop, back: noop, state: null };
const memoryStore = () => {
  const items = new Map();
  return { getItem: (k) => (items.has(k) ? items.get(k) : null), setItem: (k, v) => { items.set(k, String(v)); }, removeItem: (k) => { items.delete(k); } };
};
globalThis.localStorage = memoryStore();
globalThis.sessionStorage = memoryStore();
globalThis.addEventListener = (t, fn) => { (listeners[t] ||= []).push(fn); };
globalThis.removeEventListener = noop;
globalThis.matchMedia = () => ({ matches: false, addEventListener: noop, removeEventListener: noop });
globalThis.getComputedStyle = () => ({ getPropertyValue: () => "" });
globalThis.requestAnimationFrame = globalThis.cancelAnimationFrame = globalThis.scrollTo = globalThis.clearInterval = globalThis.clearTimeout = noop;
globalThis.setInterval = () => 0;
/* A short timer runs at once, a long one (a poll) never. */
const realSetTimeout = globalThis.setTimeout;
globalThis.setTimeout = (fn, ms) => { if (typeof fn === "function" && !(ms > 1000)) realSetTimeout(fn, 0); return 0; };

const pageErrors = [];
let route = "startup";
const pageError = (e) => pageErrors.push(route + ": " + (e && e.stack ? e.stack.split("\n").filter((l, i) => i === 0 || !l.includes("web-saved-filters-harness")).slice(0, 6).join(" | ") : String(e)));
process.on("unhandledRejection", pageError);
process.on("uncaughtException", pageError);
let finished = false;
process.on("exit", () => {
  if (finished) return;
  console.error("stopped before the end, on " + pageErrors.join(" || "));
  process.exitCode = 1;
});

/* ── the made-up replies ── */
const TIME = new Date(Date.now() - 600000).toISOString();
/* Words that say a reply is not data, or that there is more to fetch: absent. */
const ABSENT = /^(then|toJSON|status|error|message|hints|reason|code)$|cursor|next_|unavailable|not_collected|truncated|partial|disabled|refused|_pending$/i;
function field(k) {
  step();
  if (ABSENT.test(k)) return undefined;
  if (/^(replicas|databases|unread_databases|identities|grants|actions|trend|points|items|findings|samples)$/.test(k)) return list();
  if (/(_utc|_at|time|date|_since|_start|_end|time_bucket)$/i.test(k)) return TIME;
  if (/^(is|has|can|was)_|^valid$/.test(k)) return true;
  if (/(count|_ms|_mb|_gb|_kb|_bytes|_pct|percent|_seconds|_hours|_days|_minutes|total|size|rows|reads|writes|cpu|score|rank|ratio|_id|_us)$/i.test(k)) return 1;
  return "1";
}
const toText = (hint) => (hint === "number" ? 1 : "1");
function row() {
  return new Proxy({}, { get: (t, k) => (k in t ? (k === "toString" ? () => "1" : t[k]) : k === Symbol.toPrimitive ? toText : typeof k === "symbol" ? undefined : field(k)) });
}
/* A list of one row, whose own status is ok, that also answers any other name with such a list, so a path of any depth ends in rows. */
function list() {
  return new Proxy([row()], { get: (t, k) => (k in t ? t[k] : k === Symbol.toPrimitive ? toText : typeof k === "symbol" ? undefined : k === "status" ? "ok" : inReply(k)) });
}
function inReply(k) {
  step();
  if (/^(notes|warnings|caveats)$/.test(k)) return ["1"];
  if (ABSENT.test(k)) return undefined;
  if (/(_utc|_at|_time|_start|_end|_count|_ms|_mb|_pct|_hours|_minutes|_seconds|_id|_name|_note)$/.test(k)) return field(k);
  return list();
}
const reply = () => new Proxy({}, { get: (t, k) => (k in t ? t[k] : typeof k === "symbol" ? undefined : inReply(k)) });

const fleet = {
  window_start: TIME, window_end: new Date().toISOString(), worst_servers: [],
  cards: [[SERVER, false, "SQL Server"], [POSTGRES, true, "PostgreSQL"]].map(([name, pg, engine]) => ({ server_name: name, display_name: name, is_postgres: pg, is_online: true, engine_description: engine })),
};
function answer(path) {
  if (path === "/api/fleet") return fleet;
  if (path === "/api/session") return { front_door: false, can_edit: true };
  if (path === "/api/me") return { method: "oidc", seat: "admin", subject: "a@b.c", personal_tokens: true };
  if (path === "/api/server-data-start") return { data_start_utc: "2026-01-01T00:00:00Z" };
  if (path === "/api/catalog") return { reads: [{ name: "get_made_up", params: [] }], viz: ["table", "stat"], compose: { measures: [], viz: ["stat", "table"] } };
  if (path.startsWith("/api/views")) return [];
  /* A notebook takes its columns from the row's own names, so this read has a plain row. */
  if (path === "/api/alert-notebook") return { status: "ok", notes: [], scope_server: SERVER, template: { id: "made-up", version: 1 }, definition: { kind: "notebook", cells: [{ type: "read", read: "get_made_up", params: {}, viz: "table", title: "Made up" }] } };
  if (path === "/api/read/get_made_up") return { rows: [{ database_name: "1", total_ms: 1 }] };
  if (path === "/api/read/list_servers") return { servers: fleet.cards };
  return reply();
}
/* A reply that makes itself up as it is read has no text, so its text is a ticket that JSON.parse trades for it. */
const tickets = new Map();
const realParse = JSON.parse;
JSON.parse = (text, ...rest) => (tickets.has(text) ? tickets.get(text) : realParse(text, ...rest));
let requests = 0;
globalThis.fetch = async (url) => {
  const ticket = "ticket " + ++requests;
  tickets.set(ticket, answer(String(url).split("?")[0]));
  return { ok: true, status: 200, url: String(url), headers: { get: () => null }, text: async () => ticket, json: async () => tickets.get(ticket) };
};
async function settle() {
  for (let quiet = 0, turns = 0; quiet < 5 && turns < 100; turns++) {
    const before = requests + created.length;
    await new Promise((r) => realSetTimeout(r, 2));
    quiet = requests + created.length === before ? quiet + 1 : 0;
  }
}

/* ── this pass's saved filters, each with a text of its own ── */
const saved = [];
if (mode === "check") {
  const seen = new Map();
  for (const line of readFileSync(fixture, "utf8").split("\n").filter((l) => l.trim())) {
    const [key, columns] = realParse(line);
    const nth = seen.get(tableOf(key)) || 0;
    seen.set(tableOf(key), nth + 1);
    if (nth === Number(passText)) saved.push({ key, columns: columns.map((id, c) => ({ id, text: "f" + saved.length + "c" + c + "x", on: false })) });
  }
}
const routeOf = (key) => key.split("|")[0];

/* ── draw ── */
const load = (file) => import(pathToFileURL(root + "/" + file).href);
const app = await load("app.js");
const [panels, admin, serverTabs, finops] = await Promise.all(["panels.js", "pages/admin.js", "pages/server-tabs.js", "pages/finops.js"].map(load));
await settle();
const routes = [
  "#/fleet", "#/perfcast/" + SERVER, "#/ag", "#/sweeps", "#/store-health", "#/alerts", "#/investigations", "#/investigations?request=1", "#/proposals",
  "#/proposals?proposal=1", "#/alert-rules", "#/triage?server=" + SERVER + "&metric=cpu&at=" + TIME, "#/pg-query?server=" + POSTGRES + "&queryid=-8126435036642491494",
  "#/pg-compare?server=" + POSTGRES + "&end=" + TIME, "#/mute-rules", "#/pg-logs?server=" + POSTGRES + "&hours=1", "#/known-patterns", "#/manage-tags",
  "#/manage-query-tags", "#/query-tag-usage", "#/job-history", "#/mcp-tokens",
  ...serverTabs.SERVER_TABS.map((t) => "#/server/" + SERVER + "/" + t.id), ...serverTabs.POSTGRES_TABS.map((t) => "#/server/" + POSTGRES + "/" + t.id),
  ...finops.FINOPS_TABS.map((t) => "#/finops/" + SERVER + "/" + t.id), ...admin.TABS.map((t) => "#/admin/" + t.id),
];
const collected = new Map();
if (mode === "check") localStorage.setItem(STORE_KEY, JSON.stringify({ v: 1, grids: saved.map((s) => [s.key, Object.fromEntries(s.columns.map((c) => [c.id, { op: "contains", text: c.text }]))]) }));
for (const r of routes) {
  if (mode === "check" && !saved.some((s) => routeOf(s.key) === r.split("?")[0])) continue;
  route = r;
  steps = 0;
  created = [];
  location.hash = r;
  for (const fn of listeners.hashchange || []) fn({});
  await settle();
  const drawn = created;
  const buttons = drawn.filter((n) => n.classList.contains("col-filter-btn"));
  if (mode === "collect") {
    for (const b of buttons) {
      created = [];
      steps = 0;
      try {
        b.click();
      } catch (e) {
        pageError(e);
      }
      const box = created.filter((n) => n.classList.contains("grid-filter-input")).pop();
      if (!box) continue;
      box.value = "x";
      box.fire("input");
    }
    panels.flushGridFilters();
    const grids = realParse(localStorage.getItem(STORE_KEY) || '{"grids":[]}').grids;
    for (const [key, columns] of grids) collected.set(key, Object.keys(columns));
  } else {
    const on = drawn.filter((n) => n.classList.contains("grid-filter-chip")).map((n) => n.textContent);
    for (const s of saved) if (routeOf(s.key) === r.split("?")[0]) for (const c of s.columns) c.on ||= on.some((t) => t.includes(c.text));
  }
  if (verbose) console.error("route " + r + ": " + buttons.length + " filter buttons, tables " + new Set(drawn.filter((n) => n.tagName === "TABLE")).size + (buttons.length ? "" : ", says " + [...new Set(drawn.filter((n) => /strip|error|empty/.test(n.className)).map((n) => n.textContent.slice(0, 160)))].join(" / ").slice(0, 400)));
}
if (verbose) for (const e of pageErrors) console.error("page error " + e);

if (mode === "collect") {
  for (const key of [...collected.keys()].sort()) console.log(JSON.stringify([key, collected.get(key)]));
} else {
  const lost = saved.flatMap((s) => s.columns.filter((c) => !c.on).map((c) => ({ table: tableOf(s.key), column: c.id.split("\u0001")[0] })));
  console.log(JSON.stringify({ tables: saved.length, lost }));
}
finished = true;
process.exit(0);
