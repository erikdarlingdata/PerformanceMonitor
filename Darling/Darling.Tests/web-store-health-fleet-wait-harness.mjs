/* Runs the shipped read layer (wwwroot/js/util.js) and the shell's sidebar refresh (the regions of wwwroot/js/app.js from "let lastStoreFleets"
   to the availability-groups banner, and the status bar's) under Node against a stand-in browser (#11998): six connections to one origin over
   HTTP/1.1, requests sent to a free connection in the order fetch was called, each answered after a fixed time of its own, on a virtual clock.
   It plays a Store Health first open behind a front door with three stores: the page's table, index and readiness reads, the shell's three
   fleet reads (one per store) and the shell's alert badge, store size and ping. It prints as one line of JSON when each of those started, and
   when the page's own reads were all done. WebStoreHealthFleetWaitBehaviourTests starts it as
       node web-store-health-fleet-wait-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];

globalThis.window = globalThis;
globalThis.location = { hash: "", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
const stored = {};
const storage = {
  getItem: (k) => (Object.prototype.hasOwnProperty.call(stored, k) ? stored[k] : null),
  setItem: (k, v) => { stored[k] = String(v); },
  removeItem: (k) => { delete stored[k]; },
};
globalThis.localStorage = storage;
globalThis.sessionStorage = storage;
globalThis.document = { createElement: () => ({ style: {}, dataset: {}, classList: { add() {}, remove() {} }, appendChild() {} }), createTextNode: (t) => ({ text: t }), querySelectorAll: () => [] };

const CONNECTIONS = 6;
const STORES = ["store-a", "store-b", "store-c"];
/* How long each read takes once it has a connection, in ms: made-up round numbers, with one fleet read far longer than the page's own reads. */
const FLEET = { "store-a": 8000, "store-b": 4000, "store-c": 1000 };
const OTHER = { get_store_table_health_tables: 2000, get_store_table_health_indexes: 3000, get_store_maintenance_readiness: 500, get_alert_badge_summary: 100, get_store_host: 200, "/api/ping": 50 };

let now = 0;
const waiting = [];
const active = [];
const log = [];
const keyOf = (url, init) => {
  const u = String(url);
  if (u === "/api/fleet") return "fleet:" + ((init && init.headers && init.headers["X-Darling-Store"]) || "");
  if (u === "/api/ping") return "/api/ping";
  const m = /\/api\/read\/([^?]+)/.exec(u);
  if (m && m[1] === "get_store_table_health") return "get_store_table_health_" + (/section=indexes/.test(u) ? "indexes" : "tables");
  return m ? m[1] : u;
};
const durationOf = (key) => (key.startsWith("fleet:") ? FLEET[key.slice(6)] : OTHER[key] ?? 50);
const dispatch = () => {
  while (active.length < CONNECTIONS && waiting.length > 0) {
    const r = waiting.shift();
    r.started = now;
    r.ends = now + durationOf(r.key);
    active.push(r);
  }
};
globalThis.fetch = (url, init) =>
  new Promise((resolve, reject) => {
    const r = { key: keyOf(url, init), asked: now, resolve, started: -1, ends: -1 };
    log.push(r);
    waiting.push(r);
    dispatch();
    if (init && init.signal) init.signal.addEventListener("abort", () => reject(Object.assign(new Error("aborted"), { name: "AbortError" })), { once: true });
  });
const settle = async () => {
  for (let i = 0; i < 8; i++) await new Promise((r) => setImmediate(r));
};

const util = await import(pathToFileURL(path.join(jsDir, "util.js")).href);
util.setFrontDoor(true);
util.setStore(STORES[0]);

const full = fs.readFileSync(path.join(jsDir, "app.js"), "utf8").replace(/\r\n/g, "\n");
const sidebarStart = full.indexOf("let lastStoreFleets");
const sidebarEnd = full.indexOf("/* ─────────────────────────── availability-groups");
const statusStart = full.indexOf("const STORE_SIZE_TTL_MS");
const statusEnd = full.indexOf("/* ─────────────────────────── refresh loop");
if (sidebarStart < 0 || sidebarEnd < sidebarStart || statusStart < 0 || statusEnd < statusStart) throw new Error("app.js layout changed: the sidebar or status-bar region was not found");

const flat = (x) => (Array.isArray(x) ? x.flatMap(flat) : x == null ? [] : [x]);
const el = (tag, attrs, kids) => ({ tag, cls: (attrs && attrs.class) || "", text: attrs && attrs.text, kids: flat(kids) });
const context = vm.createContext({
  console, Date, Set, Map, Number, isFinite, Promise, JSON, Array,
  el,
  mount: () => {},
  localTime: String,
  updateRefreshHint: () => {},
  statusbar: {},
  serverList: {},
  storeHeaders: util.storeHeaders,
  getSession: () => Promise.resolve({ can_edit: true }),
  readTool: util.readTool,
  apiGetFleetShell: util.apiGetFleetShell,
  frontDoor: util.frontDoor,
  currentStore: util.currentStore,
  frontDoorStores: () => STORES.map((name) => ({ name })),
  refreshAttention: (read) => read("get_alert_badge_summary", {}),
  paintStoreServerLists: () => {},
  paintServerList: () => {},
  currentRoute: () => ({ name: "storeHealth", param: null }),
  sidebarServerName: () => null,
  isSessionExpired: () => false,
  fetch: (u, init) => globalThis.fetch(u, init).then(() => ({ json: async () => ({ status: "ok" }) })),
});
vm.runInContext(full.slice(statusStart, statusEnd) + "\n" + full.slice(sidebarStart, sidebarEnd) + "\nthis.refreshStoreSidebar = refreshStoreSidebar;", context);

/* The page's own reads, asked as the page asks them (Store Health sends three at open), then the shell's refresh. */
const calls = [
  util.readTool("get_store_table_health", { section: "tables", top: 1000 }),
  util.readTool("get_store_table_health", { section: "indexes", top: 1000 }),
  util.readTool("get_store_maintenance_readiness", {}),
];
const shell = context.refreshStoreSidebar();
await settle();

/* Ends the read that ends first, as the stand-in browser would, and lets what it frees run. */
const endNext = async () => {
  active.sort((a, b) => a.ends - b.ends);
  const r = active.shift();
  now = r.ends;
  dispatch();
  r.resolve({
    ok: true,
    status: 200,
    url: "http://localhost/",
    headers: { get: () => null },
    text: async () => JSON.stringify(r.key.startsWith("fleet:") ? { cards: [], total_servers: 0, generated_at: "T" } : { status: "ok", server: "s" }),
  });
  await settle();
};

let pageSettledAt = null;
while (active.length > 0) {
  await endNext();
  if (pageSettledAt === null && !util.hasInFlightReads() && log.some((x) => x.key === "get_store_host")) pageSettledAt = now;
}
await Promise.all(calls);
await shell;

/* #11998, two more plays on the drained page. The sidebar asks for the three stores' fleet reads (two are sent, the third waits for a slot),
   and then the page asks for the third store's roll-up itself: that read must be sent at once, as one request (the page joins the sidebar's),
   and the sidebar's next refresh must still run at most two fleet reads at once. Then the sidebar's refresh runs with the third store the
   current one: its read is the first asked, so it is never the one that waits. */
const fleetOpenAtOnce = (from) => {
  const reads = log.slice(from).filter((r) => r.key.startsWith("fleet:"));
  return Math.max(...reads.map((r) => reads.filter((o) => o.started <= r.started && o.started + durationOf(o.key) > r.started).length));
};
const waitingStore = STORES[2];
let mark = log.length;
const joinAskedAt = now;
const sidebarReads = STORES.map((st) => util.apiGetFleetShell(st));
await settle();
const sentBeforePage = log.slice(mark).filter((r) => r.key.startsWith("fleet:") && r.started >= 0).map((r) => r.key.slice(6));
const pageRead = util.apiGetFleet(waitingStore);
await settle();
const joinReads = log.slice(mark).filter((r) => r.key === "fleet:" + waitingStore);
const join = { sentBeforePage, waitingStoreRequests: joinReads.length, waitingStoreStartedAfterMs: joinReads.length ? joinReads[0].started - joinAskedAt : null };
while (active.length > 0) await endNext();
await Promise.all([pageRead, ...sidebarReads]);
mark = log.length;
const refresh = context.refreshStoreSidebar();
await settle();
while (active.length > 0) await endNext();
await refresh;
join.nextRefreshMaxFleetOpen = fleetOpenAtOnce(mark);

util.setStore(waitingStore);
mark = log.length;
const currentAskedAt = now;
const refreshCurrent = context.refreshStoreSidebar();
await settle();
const currentRead = log.slice(mark).find((r) => r.key === "fleet:" + waitingStore);
const current = { store: waitingStore, startedAfterMs: currentRead ? currentRead.started - currentAskedAt : null };
while (active.length > 0) await endNext();
await refreshCurrent;
current.maxFleetOpen = fleetOpenAtOnce(mark);

const startOf = (key) => { const r = log.find((x) => x.key === key); return r ? r.started : null; };
const fleetStarts = STORES.map((s) => startOf("fleet:" + s));
console.log(JSON.stringify({
  tablesStartMs: startOf("get_store_table_health_tables"),
  indexesStartMs: startOf("get_store_table_health_indexes"),
  badgeStartMs: startOf("get_alert_badge_summary"),
  storeSizeStartMs: startOf("get_store_host"),
  pingStartMs: startOf("/api/ping"),
  fleetStartMs: fleetStarts,
  fleetEndMs: STORES.map((s) => startOf("fleet:" + s) + FLEET[s]),
  pageSettlesMs: pageSettledAt,
  join,
  current,
  maxFleetOpen: Math.max(...fleetStarts.map((st, i) => fleetStarts.filter((o, j) => o <= st && o + FLEET[STORES[j]] > st).length)),
  maxOpen: Math.max(...log.map((r) => log.filter((o) => o.started <= r.started && o.started + durationOf(o.key) > r.started).length)),
}));
