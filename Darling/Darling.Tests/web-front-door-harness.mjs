/* Runs the shipped front-door pages (#6840: util.js, store-picker.js, sidebar.js, pages/fleet.js, pages/mute-rules.js and
   pages/known-patterns.js under wwwroot/js) under Node against a fake DOM and a recording fetch, and prints one scenario's
   result as one line of JSON. FrontDoorWebPagesTests starts it as
       node web-front-door-harness.mjs <path to wwwroot/js> <scenario>
   Each scenario is its own process because the front-door switch and the picked store are module state. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";

const [jsDir, scenario] = process.argv.slice(-2);

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.handlers = {};
    this.isConnected = true;
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() { return this.children[0] || null; }
  appendChild(child) { child.layoutParent = this; this.children.push(child); return child; }
  removeChild(child) { const i = this.children.indexOf(child); if (i >= 0) this.children.splice(i, 1); child.layoutParent = null; return child; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
  addEventListener(type, fn) { (this.handlers[type] ||= []).push(fn); }
  set textContent(value) { this.children = []; this.text = String(value); }
  get textContent() { return (this.text || "") + this.children.map((c) => c.textContent).join(""); }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
  getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
};
globalThis.window = globalThis;
let reloads = 0;
globalThis.location = { hash: "", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost", reload: () => { reloads++; } };
globalThis.history = { pushState() {}, replaceState() {}, back() {} };
const mem = new Map();
globalThis.localStorage = { getItem: (k) => (mem.has(k) ? mem.get(k) : null), setItem: (k, v) => mem.set(k, String(v)), removeItem: (k) => mem.delete(k) };
globalThis.sessionStorage = globalThis.localStorage;
globalThis.addEventListener = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });

const all = (node, pred, out = []) => { if (pred(node)) out.push(node); for (const c of node.children) all(c, pred, out); return out; };
const settle = () => new Promise((r) => setTimeout(r, 25));
const reply = (status, body) => ({ status, ok: status >= 200 && status < 300, text: async () => JSON.stringify(body) });

/* Every request the pages send: url, method and the header names and values. */
const calls = [];
let handler = (url, init) => reply(200, {});
globalThis.fetch = async (url, init = {}) => {
  calls.push({ url, method: init.method || "GET", headers: { ...(init.headers || {}) }, initKeys: Object.keys(init).sort() });
  return handler(url, init);
};
const storeOf = (init) => (init.headers || {})["X-Darling-Store"];

const card = (id, name) => ({
  server_id: id, display_name: name, server_name: name, band: "Healthy", band_label: "Healthy", is_online: true,
  status: "ok", last_collection: null, tags: [], is_silenced: false, metric_count: 0, measured_metric_count: 0,
});
const fleetBody = (names) => ({
  total_servers: names.length, critical_count: 0, warning_count: 0, offline_count: 0, offline_servers: 0, tags: [],
  cards: names.map((n, i) => card(i + 1, n)), generated_at: "2026-10-28T12:00:00Z", worst_servers: [], additional_problem_count: 0,
});

/* #12487: a store's /api/fleet read answers when the test opens its gate, so the test sets the order the stores answer in. */
const gates = new Map();
const gateOf = (store) => {
  if (!gates.has(store)) {
    const gate = {};
    gate.opened = new Promise((r) => { gate.open = r; });
    gates.set(store, gate);
  }
  return gates.get(store);
};
const gatedFleet = (names, servers = 1) => (url, init) => {
  if (url === "/api/front-door") {
    return reply(200, { front_door: true, stores: names.map((name) => ({ name, health: "ok", server_count: servers, last_ok_utc: null })) });
  }
  if (url === "/api/fleet") {
    const store = storeOf(init);
    return gateOf(store).opened.then(() => reply(200, fleetBody(Array.from({ length: servers }, (_, i) => store + "-" + i))));
  }
  return reply(200, {});
};
const sectionsOf = (main) => all(main, (n) => n.tag === "section").map((s) => {
  const body = s.children[1];
  const strip = all(body, (n) => n.className === "strip loading")[0]?.style.minHeight ?? "";
  return { store: s.dataset.store, minHeight: body.style.minHeight ?? "", strip, stripPx: Number.parseInt(strip, 10) || 0, loading: all(body, (n) => n.className === "strip loading").length, text: body.textContent };
});
/* Waits for a condition by letting the queued work run, never for a length of time. */
const until = async (done) => {
  for (let i = 0; i < 1000 && !done(); i++) await new Promise((r) => setImmediate(r));
  if (!done()) throw new Error("the page did not reach the state the scenario waits for");
};
const HEIGHTS_KEY = "darling.fleet.sectionHeights";
/* #12487: no layout is computed here, so a scenario says how wide a store section's body is and how tall each one measures. */
let bodyWidth = 0;
Object.defineProperty(FakeNode.prototype, "clientWidth", { get() { return this.className === "fleet-store-body" ? bodyWidth : undefined; } });
const WIDE = 1200;
const TWO_COLUMNS = 1130;
const NARROW = 700;
const measureBodyHeights = () => Object.defineProperty(FakeNode.prototype, "offsetHeight", {
  get() { return this.className === "fleet-store-body" ? 1000 + 100 * all(this, (n) => String(n.className).startsWith("server-card")).length : undefined; },
});

/* #12567: no layout engine runs here, so these stubs lay out the probe the page measures to size a loading section: a card is as tall as its chip
   rows, three chips to a row as .metric-bands lays them out, and a row as tall as its chip with the most detail lines. Mode "none" measures nothing
   (a page with no layout) and "zero" measures a card of no height. */
const PROBE = { rollup: 100, healthy: 60, updated: 20, cardBase: 90, chipRow: 60, chipLine: 12, chipsPerRow: 3, wrapChars: 20 };
let probeMode = "layout";
const chipLines = (chip) => {
  const detail = all(chip, (d) => String(d.className).startsWith("detail"))[0];
  if (!detail) return 1;
  const spans = detail.children.filter((c) => c.tag === "span").length;
  if (spans) return spans;
  return String(detail.className).includes("wrap") ? Math.max(1, Math.ceil(String(detail.text || "").length / PROBE.wrapChars)) : 1;
};
const cardPx = (n) => {
  const chips = all(n, (c) => String(c.className).startsWith("metric-chip"));
  let px = PROBE.cardBase;
  for (let i = 0; i < chips.length; i += PROBE.chipsPerRow) px += PROBE.chipRow + PROBE.chipLine * (Math.max(...chips.slice(i, i + PROBE.chipsPerRow).map(chipLines)) - 1);
  return px;
};
const bandCardPx = (page, engine) => cardPx(page.probeCardBand(engine));
const probeHeight = (n) => {
  if (probeMode === "none") return undefined;
  if (n.className === "rollup") return PROBE.rollup;
  if (n.className === "all-healthy") return PROBE.healthy;
  if (n.className === "meta fleet-store-updated") return PROBE.updated;
  if (String(n.className).startsWith("server-card")) return probeMode === "zero" ? 0 : cardPx(n);
  if (n.className === "grid server-grid") return n.children.reduce((sum, c) => sum + (probeHeight(c) ?? 0), 0);
  return undefined;
};
const measureSectionProbe = () => {
  Object.defineProperty(FakeNode.prototype, "offsetHeight", { get() { return probeHeight(this); } });
  Object.defineProperty(FakeNode.prototype, "offsetTop", {
    get() {
      const parent = this.layoutParent;
      if (!parent || probeHeight(this) === undefined) return undefined;
      return parent.children.slice(0, parent.children.indexOf(this)).reduce((sum, c) => sum + (probeHeight(c) ?? 0), 0);
    },
  });
};
const probeNode = (n) => ["server-card", "grid server-grid", "all-healthy", "meta fleet-store-updated"].includes(n.className);
/* #12733: a settled card as the service sends it: the six standard chips with a Collectors line that carries counts (it wraps), then the one more
   chip a card usually draws, Protection on SQL Server, and on PostgreSQL the Uptime chip and a Restart pending chip whose advisory wraps. */
const typicalCard = (engine, id, name) => ({
  ...card(id, name),
  metric_count: 6, measured_metric_count: 6, collector_count: 40, healthy_collector_count: 36, failed_collector_count: 0, not_collected_collector_count: 3,
  no_permission_collector_count: 1,
  ...(engine === "postgres"
    ? { is_postgres: true, pg_uptime_seconds: 259200, pg_pending_restart_count: 5, pg_pending_restart_advisory: "5 settings are waiting for a restart: max_connections, max_locks_per_transaction, shared_buffers, shared_preload_libraries, wal_level" }
    : { database_protection_overdue: [{ database: "Sales", text: "full backup overdue" }] }),
});
/* One store of `count` servers that answers with a typical card each when its gate opens. */
const settledFleet = (engine, count) => (url, init) => {
  if (url === "/api/front-door") {
    return reply(200, { front_door: true, stores: [{ name: "use1", health: "ok", last_ok_utc: null, server_count: count, postgres_count: engine === "postgres" ? count : 0 }] });
  }
  if (url === "/api/fleet") {
    const names = Array.from({ length: count }, (_, i) => "srv" + i);
    return gateOf("use1").opened.then(() => reply(200, { ...fleetBody(names), cards: names.map((n, i) => typicalCard(engine, i + 1, n)) }));
  }
  return reply(200, {});
};
/* What a settled section lays out to in the same model: the roll-up, the all-healthy line, each row of cards as tall as its tallest card with the
   grid's gap between rows, and the Updated line. */
const settledPx = (body, columns, gap) => {
  let px = 0;
  for (const part of body.children) {
    if (part.className === "rollup") px += PROBE.rollup;
    else if (part.className === "all-healthy") px += PROBE.healthy;
    else if (part.className === "meta fleet-store-updated") px += PROBE.updated;
    else if (part.className === "grid server-grid") {
      const rows = [];
      for (let i = 0; i < part.children.length; i += columns) rows.push(Math.max(...part.children.slice(i, i + columns).map(cardPx)));
      px += rows.reduce((a, b) => a + b, 0) + gap * (rows.length - 1);
    } else throw new Error("no height is modelled for " + part.className);
  }
  return px;
};
/* A store list that names each store's server count (a store with an undefined count names none) and, for a store `postgres` has, how many of
   those are PostgreSQL, each store answering when its gate opens. */
const countedFleet = (counts, postgres = {}) => (url, init) => {
  if (url === "/api/front-door") {
    const stores = Object.keys(counts).map((name) => ({
      name, health: "ok", last_ok_utc: null,
      ...(counts[name] === undefined ? {} : { server_count: counts[name] }),
      ...(postgres[name] === undefined ? {} : { postgres_count: postgres[name] }),
    }));
    return reply(200, { front_door: true, stores });
  }
  if (url === "/api/fleet") {
    const store = storeOf(init);
    return gateOf(store).opened.then(() => reply(200, fleetBody([store + "-0", store + "-1"])));
  }
  return reply(200, {});
};

/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "front-door-web-"));
const out = {};
try {
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  const util = await load("util.js");
  const picker = await load("store-picker.js");

  const everyHelper = async () => {
    handler = () => reply(200, { ok: true });
    await util.apiGet("/api/a");
    await util.apiGetJoined("/api/read/b");
    await util.apiGetFleet();
    await util.apiSend("POST", "/api/c", { x: 1 });
    await util.apiWrite("PUT", "/api/d", { x: 1 });
    await util.apiSendRead("POST", "/api/e", { x: 1 });
  };

  const scenarios = {
    plain: async () => {
      await everyHelper();
      const mute = await load("pages/mute-rules.js");
      const known = await load("pages/known-patterns.js");
      await mute.createRule({ a: 1 });
      await known.createEntry({ a: 1 });
      return {
        frontDoor: util.frontDoor(), store: util.currentStore(), link: util.storeHash("#/server/x"),
        calls: calls.map((c) => ({ url: c.url, headers: c.headers, initKeys: c.initKeys })),
      };
    },
    headers: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      await everyHelper();
      const mute = await load("pages/mute-rules.js");
      const known = await load("pages/known-patterns.js");
      await mute.createRule({ a: 1 });
      await known.createEntry({ a: 1 });
      await util.apiGetFleet("use2");
      return { calls: calls.map((c) => ({ url: c.url, store: c.headers["X-Darling-Store"] ?? null })) };
    },
    noStore: async () => {
      util.setFrontDoor(true);
      await everyHelper();
      return { calls: calls.map((c) => ({ url: c.url, store: c.headers["X-Darling-Store"] ?? null })) };
    },
    joined: async () => {
      util.setFrontDoor(true);
      handler = async () => { await settle(); return reply(200, { v: 1 }); };
      util.setStore("use1");
      const a = util.apiGetJoined("/api/read/same");
      const b = util.apiGetJoined("/api/read/same");
      util.setStore("use2");
      const c = util.apiGetJoined("/api/read/same");
      await Promise.all([a, b, c]);
      return { calls: calls.map((x) => ({ url: x.url, store: x.headers["X-Darling-Store"] ?? null })) };
    },
    /* #8633: an idle Fleet Overview tick behind three stores. The sidebar reads every store's roll-up through apiGetFleetShell, and
       the page's poll re-render reads each one again a few seconds later, after the first has landed. The shipped util.js is
       driven the way app.js drives it (setPollRender around the page's render), and the /api/fleet requests are counted per store. */
    fleetTick: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      const stores = ["use1", "use2", "use3"];
      handler = async () => reply(200, fleetBody(["a"]));
      let clock = 1_000_000;
      Date.now = () => clock;
      const perStore = () => Object.fromEntries(stores.map((s) => [s, calls.filter((c) => c.url === "/api/fleet" && c.headers["X-Darling-Store"] === s).length]));
      const sidebar = () => Promise.all(stores.map((s) => util.apiGetFleetShell(s)));
      const page = () => Promise.all(stores.map((s) => util.apiGetFleet(s)));
      const poll = async (read) => { util.setPollRender(true); try { return await read(); } finally { util.setPollRender(false); } };

      const result = {};
      // two ticks: the sidebar, then 2 s later the page's poll re-render
      await sidebar(); await settle(); clock += 2000;
      const firstPage = await poll(page);
      result.tick1 = perStore();
      result.pageGotCards = firstPage.every((r) => r.kind === "data" && r.data.cards.length === 1);
      clock += 58000;
      await sidebar(); await settle(); clock += 2000;
      await poll(page);
      result.tick2 = perStore();

      // a navigation after the tick's sidebar read has landed reads for itself
      clock += 58000;
      await sidebar(); await settle(); clock += 2000;
      const before = perStore();
      await page();
      result.navigationAdded = stores.map((s) => perStore()[s] - before[s]);

      // the kept read is taken once: a second poll render (a 15 s page interval) reads again
      clock += 58000;
      await sidebar(); await settle(); clock += 2000;
      await poll(page);
      const afterFirstPoll = perStore();
      clock += 15000;
      await poll(page);
      result.secondPollAdded = stores.map((s) => perStore()[s] - afterFirstPoll[s]);

      // a page poll that trails the sidebar by more than the share window reads for itself
      clock += 45000;
      await sidebar(); await settle(); clock += 30000;
      const beforeLate = perStore();
      await poll(page);
      result.latePollAdded = stores.map((s) => perStore()[s] - beforeLate[s]);

      // a sidebar read that failed is not kept for the page
      handler = async () => reply(500, { error: "down" });
      clock += 60000;
      await sidebar(); await settle(); clock += 2000;
      handler = async () => reply(200, fleetBody(["a"]));
      const beforeFailed = perStore();
      await poll(page);
      result.afterFailedSidebarAdded = stores.map((s) => perStore()[s] - beforeFailed[s]);
      return result;
    },
    address: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      location.hash = "#/s/use2/server/web%2F01/queries";
      return {
        split: [
          util.splitStoreHash("#/s/use1/server/x/queries"),
          util.splitStoreHash("#/s/use1"),
          util.splitStoreHash("#/s/use1/"),
          util.splitStoreHash("#/s/a%20b%2Fc/alerts"),
          util.splitStoreHash("#/server/x"),
          util.splitStoreHash(""),
          util.splitStoreHash("#/s//fleet"),
          util.splitStoreHash("#/s/%E0%A4%A/fleet"),
        ],
        link: util.storeHash("#/server/x"),
        linkOther: util.storeHash("#/server/x", "use9"),
        linkEncoded: util.storeHash("#/fleet", "a b/c"),
        notAHash: util.storeHash("server/x"),
        routeHash: util.routeHash(),
        roundTrip: util.splitStoreHash(util.storeHash("#/finops/web%2F01/io", "a b/c")),
      };
    },
    locate: async () => {
      const answers = {};
      const ask = async (name, status, body) => {
        handler = () => (status === 0 ? Promise.reject(new Error("down")) : reply(status, body));
        answers[name] = await picker.locateServer(name);
      };
      await ask("found", 200, { store: "use1", server_name: "web01" });
      await ask("ambiguous", 409, { status: "ambiguous", message: "web02 is in use1 and use2.", stores: ["use1", "use2"] });
      await ask("missing", 404, { status: "not_found", message: "No store has web03." });
      await ask("broken", 500, {});
      await ask("network", 0, null);
      const url = calls[0].url;
      util.setFrontDoor(true);
      const strip = picker.ambiguousStrip(answers.ambiguous, "#/server/web02/queries");
      const links = all(strip, (n) => n.tag === "a").map((a) => ({ text: a.textContent, href: a.attrs.href }));
      const evil = picker.ambiguousStrip({ message: "<b>x</b>", stores: ["<img src=x>"] }, "#/server/web02");
      const evilLinks = all(evil, (n) => n.tag === "a").map((a) => ({ text: a.textContent, href: a.attrs.href }));
      return { answers, url, headerSent: calls[0].headers["X-Darling-Store"] ?? null, message: strip.textContent, links, evilText: evil.textContent, evilLinks };
    },
    init: async () => {
      handler = (url) => (url === "/api/front-door"
        ? reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 3, last_ok_utc: "2026-10-28T12:00:00Z" },
            { name: "use2", health: "stale", server_count: 2, last_ok_utc: null },
            { name: "<b>use3</b>", health: "unreachable", server_count: 0, last_ok_utc: null }] })
        : reply(200, {}));
      const host = new FakeNode("div");
      const pick = async (hash, remembered) => {
        mem.clear();
        if (remembered) mem.set("darling.frontDoor.store", remembered);
        util.setStore(null);
        await picker.initFrontDoor(host, hash);
        return util.currentStore();
      };
      const fromHash = await pick("#/s/use2/fleet", "use1");
      const fromMemory = await pick("#/fleet", "use2");
      const first = await pick("", null);
      const unknownInHash = await pick("#/s/nope/fleet", null);
      const select = all(host, (n) => n.tag === "select")[0];
      const options = all(select, (n) => n.tag === "option").map((o) => o.textContent);
      util.setStore("use1");
      location.hash = "#/s/use1/server/web01/queries";
      select.value = "use2";
      for (const fn of select.handlers.change || []) fn();
      const notes = all(host, (n) => n.className === "store-picker-note").map((n) => n.textContent);
      const noteIds = all(host, (n) => n.className === "store-picker-note").map((n) => n.attrs.id ?? null);
      const labels = all(host, (n) => n.tag === "label").map((n) => n.textContent);
      return { notes, noteIds, describedBy: select.attrs["aria-describedby"] ?? null, labels, fromHash, fromMemory, first, unknownInHash, frontDoor: util.frontDoor(), options, hashAfter: location.hash, reloads, remembered: mem.get("darling.frontDoor.store"), storeAfter: util.currentStore(), hostHidden: host.hidden === true };
    },
    fleet: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      handler = (url, init) => {
        if (url === "/api/session") return reply(200, { can_edit: true, front_door: true });
        if (url === "/api/fleet") {
          const s = storeOf(init);
          if (s === "use2") return reply(502, { error: "use2 did not answer in time" });
          if (s === "use1") return reply(200, fleetBody(["alpha", "bravo"]));
          if (s === "<i>use3</i>") return reply(200, fleetBody(["charlie"]));
        }
        return reply(200, {});
      };
      /* The picker's own read supplies the store list the page draws sections from. */
      const savedHandler = handler;
      handler = (url, init) => (url === "/api/front-door"
        ? reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 2, last_ok_utc: null },
            { name: "use2", health: "unreachable", server_count: 5, last_ok_utc: null },
            { name: "<i>use3</i>", health: "stale", server_count: 1, last_ok_utc: null }] })
        : savedHandler(url, init));
      await picker.refreshStores();
      calls.length = 0;
      const page = await load("pages/fleet.js");
      const main = new FakeNode("main");
      await page.renderFleet(main);
      await settle();
      const sections = all(main, (n) => n.tag === "section").map((s) => ({
        store: s.dataset.store,
        head: s.children[0].textContent,
        text: s.children[1].textContent,
        titles: all(s, (n) => n.className === "title").map((n) => n.textContent),
        errors: all(s, (n) => n.attrs.role === "alert").map((n) => n.textContent),
        cards: all(s, (n) => String(n.className).startsWith("server-card")).length,
        badges: all(s, (n) => n.className === "silence-btn").length,
      }));
      /* a click on a card of another store opens the server in THAT store */
      const cardsOf = (store) => all(main, (n) => n.tag === "section" && n.dataset.store === store).flatMap((s) => all(s, (n) => String(n.className).startsWith("server-card")));
      const hashes = {};
      for (const store of ["use1", "<i>use3</i>"]) {
        for (const fn of cardsOf(store)[0].handlers.click || []) fn({});
        hashes[store] = location.hash;
      }
      return { sections, fleetCalls: calls.filter((c) => c.url === "/api/fleet").map((c) => c.headers["X-Darling-Store"] ?? null).sort(), hashes };
    },
    /* What the browser keeps, per store (#6840). A tag id is handed out by each store on its own, so the collapsed sidebar groups
       follow the store. A server id is a hash of the server's name, the same in every store, so favourites, acknowledgements and
       database filters follow the server and show in every store. */
    browserState: async () => {
      handler = (url) => (url === "/api/front-door"
        ? reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 1, last_ok_utc: null },
            { name: "use2", health: "ok", server_count: 1, last_ok_utc: null }] })
        : reply(200, {}));
      const local = await load("viewer-local.js");
      mem.clear();
      mem.set("darling.local.sidebar.v1", JSON.stringify({ v: 1, collapsed: false, grouped: true, collapsedGroups: [9] }));
      local.reload();
      await picker.initFrontDoor(new FakeNode("div"), "#/s/use1/fleet");
      const view = () => ({
        store: util.currentStore(),
        favorite: local.isFavorite(3),
        acknowledged: local.isAcknowledged(3),
        dbFilter: local.getDatabaseFilter(3),
        collapsed5: local.isSidebarGroupCollapsed(5),
        collapsed6: local.isSidebarGroupCollapsed(6),
        collapsed9: local.isSidebarGroupCollapsed(9),
        grouped: local.isSidebarGrouped(),
      });
      local.toggleFavorite(3);
      local.acknowledge(3, 1000);
      local.setDatabaseFilter(3, ["db1"]);
      local.toggleSidebarGroup(5);
      const inUse1 = view();
      picker.chooseStore("use2");
      const inUse2 = view();
      local.toggleSidebarGroup(6);
      const inUse2After = view();
      picker.chooseStore("use1");
      const backInUse1 = view();
      const legacy = JSON.parse(mem.get("darling.local.sidebar.v1"));
      return { inUse1, inUse2, inUse2After, backInUse1, legacyGroups: legacy.collapsedGroups, legacyGrouped: legacy.grouped, keys: [...mem.keys()].sort() };
    },
    browserStatePlain: async () => {
      const local = await load("viewer-local.js");
      mem.clear();
      local.reload();
      local.toggleFavorite(3);
      local.acknowledge(3, 1000);
      local.setDatabaseFilter(3, ["db1"]);
      local.toggleSidebarGroup(5);
      return { sidebar: JSON.parse(mem.get("darling.local.sidebar.v1")), keys: [...mem.keys()].sort() };
    },
    sidebar: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      const sidebar = await load("sidebar.js");
      const container = new FakeNode("div");
      const groups = [
        { store: { name: "use1", health: "ok" }, res: { kind: "data", data: fleetBody(["alpha"]) } },
        { store: { name: "use2", health: "unreachable" }, res: { kind: "error", message: "use2 is not answering" } },
        { store: { name: "<i>use3</i>", health: "stale" }, res: { kind: "data", data: fleetBody(["charlie"]) } },
      ];
      sidebar.paintStoreServerLists(container, groups, "alpha", "use1");
      const headers = all(container, (n) => String(n.className).startsWith("sidebar-store-header")).map((n) => n.textContent);
      const items = all(container, (n) => String(n.className).startsWith("server-item")).map((n) => ({ server: n.dataset.server, active: n.className.includes("active") }));
      const errors = all(container, (n) => n.className.includes("sidebar-store-error")).map((n) => n.textContent);
      const itemOf = (name) => all(container, (n) => n.dataset && n.dataset.server === name)[0];
      for (const fn of itemOf("charlie").handlers.click || []) fn({});
      const otherHash = location.hash;
      for (const fn of itemOf("alpha").handlers.click || []) fn({});
      return { headers, items, errors, otherHash, ownHash: location.hash, stars: all(container, (n) => String(n.className).includes("fav")).length };
    },
    /* #6917: two stores, the SECOND one picked. The Fleet page and the sidebar draw it first, mark its header current, and still draw the other. */
    fleetCurrentSecond: async () => {
      util.setFrontDoor(true);
      util.setStore("use2");
      handler = (url, init) => {
        if (url === "/api/front-door") {
          return reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 1, last_ok_utc: null },
            { name: "use2", health: "ok", server_count: 1, last_ok_utc: null }] });
        }
        if (url === "/api/fleet") return reply(200, fleetBody([storeOf(init) === "use1" ? "alpha" : "bravo"]));
        return reply(200, {});
      };
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      const main = new FakeNode("main");
      await page.renderFleet(main);
      await settle();
      const sections = all(main, (n) => n.tag === "section").map((s) => {
        const head = all(s, (n) => String(n.className).includes("fleet-store-head"))[0];
        return {
          store: s.dataset.store,
          headClass: head.className,
          ariaCurrent: head.attrs["aria-current"] ?? null,
          marks: all(head, (n) => n.className === "store-current-mark").map((n) => n.textContent),
          titles: all(s, (n) => n.className === "title").map((n) => n.textContent),
        };
      });
      return { sections };
    },
    /* #9203: two stores on different builds. Each Fleet section shows its own store's build next to the name, and a store that said none shows none. */
    fleetStoreBuilds: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      handler = (url, init) => {
        if (url === "/api/front-door") {
          return reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 1, last_ok_utc: null, service_build: "Version 3.12.0 (commit 111111111)" },
            { name: "use2", health: "ok", server_count: 1, last_ok_utc: null, service_build: "Version 3.13.0 (commit 222222222)" },
            { name: "use3", health: "ok", server_count: 1, last_ok_utc: null }] });
        }
        if (url === "/api/fleet") return reply(200, fleetBody(["alpha"]));
        return reply(200, {});
      };
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      const main = new FakeNode("main");
      await page.renderFleet(main);
      await settle();
      const sections = all(main, (n) => n.tag === "section").map((s) => {
        const head = all(s, (n) => String(n.className).includes("fleet-store-head"))[0];
        return { store: s.dataset.store, builds: all(head, (n) => String(n.className).includes("fleet-store-build")).map((n) => n.textContent) };
      });
      return { sections };
    },
    /* #12487: what a still-loading section is sized from. A store with a kept height holds it, a store with none or a garbage one keeps
       the plain loading strip, a huge kept height is capped, and every section is plain once its own read answers. */
    fleetSectionHeights: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      const names = ["use1", "use2", "use3", "use4", "use5"];
      handler = gatedFleet(names);
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const visit = async (kept) => {
        gates.clear();
        mem.set(HEIGHTS_KEY, kept);
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main);
        names.forEach((n) => gateOf(n).open());
        await done;
        return { loading, answered: sectionsOf(main) };
      };
      const c = page.gridColumns({ clientWidth: WIDE });
      const perStore = await visit(JSON.stringify({ use1: { h: 640, c }, use3: "tall", use4: { h: 1e9, c }, use5: { h: -20, c } }));
      const notJson = await visit("{not json");
      return { cap: page.MAX_SECTION_HEIGHT_PX, perStore, notJson };
    },
    /* #12487: the stores answer one at a time. Whichever answers first, the sections end in the drawn order with the same content, and
       a section still loading holds its kept height while the others answer. */
    fleetAnswerOrder: async () => {
      util.setFrontDoor(true);
      util.setStore("use2");
      const names = ["use1", "use2", "use3"];
      handler = gatedFleet(names);
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const c = page.gridColumns({ clientWidth: WIDE });
      const visit = async (order) => {
        gates.clear();
        mem.set(HEIGHTS_KEY, JSON.stringify({ use1: { h: 500, c }, use2: { h: 800, c }, use3: { h: 300, c } }));
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const steps = [];
        for (const store of order) {
          gateOf(store).open();
          await until(() => sectionsOf(main).find((s) => s.store === store).loading === 0);
          steps.push(sectionsOf(main).map((s) => ({ store: s.store, minHeight: s.minHeight, loading: s.loading })));
        }
        await done;
        return { steps, final: sectionsOf(main) };
      };
      return { drawn: await visit(["use2", "use1", "use3"]), reversed: await visit(["use3", "use1", "use2"]) };
    },
    /* #12487: a section that answers keeps its height for the next visit, capped, and the next visit sizes its loading strip from it. */
    fleetSectionHeightsKept: async () => {
      measureBodyHeights();
      bodyWidth = WIDE;
      util.setFrontDoor(true);
      util.setStore("use1");
      const names = ["use1", "use2"];
      const page = await load("pages/fleet.js");
      mem.delete(HEIGHTS_KEY);
      const visit = async (servers) => {
        gates.clear();
        handler = (url, init) => gatedFleet(names, servers[storeOf(init)] ?? 1)(url, init);
        await picker.refreshStores();
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main);
        names.forEach((n) => gateOf(n).open());
        await done;
        return loading;
      };
      const first = await visit({ use1: 2, use2: 400 });
      const stored = mem.has(HEIGHTS_KEY) ? JSON.parse(mem.get(HEIGHTS_KEY)) : null;
      const second = await visit({ use1: 2, use2: 400 });
      return { cap: page.MAX_SECTION_HEIGHT_PX, columns: page.gridColumns({ clientWidth: WIDE }), first, stored, second };
    },
    /* #12487: a kept height replays only at the column count it was measured at. A height kept at another column count and a value
       with no column count leave the strip plain, and a visit keeps the height at the width it measured. */
    fleetSectionHeightsColumns: async () => {
      measureBodyHeights();
      util.setFrontDoor(true);
      util.setStore("use1");
      const names = ["use1", "use2", "use3", "use4"];
      handler = gatedFleet(names);
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      const wide = page.gridColumns({ clientWidth: WIDE });
      const narrow = page.gridColumns({ clientWidth: NARROW });
      const visit = async (width) => {
        gates.clear();
        bodyWidth = width;
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main).map((s) => s.minHeight);
        names.forEach((n) => gateOf(n).open());
        await done;
        return loading;
      };
      mem.set(HEIGHTS_KEY, JSON.stringify({ use1: { h: 640, c: wide }, use2: { h: 640, c: narrow }, use3: 640, use4: { h: 640 } }));
      const atWide = await visit(WIDE);
      const atNarrow = await visit(NARROW);
      const atNarrowAgain = await visit(NARROW);
      return { wide, narrow, atWide, atNarrow, atNarrowAgain };
    },
    /* #12487: a store whose read fails off a poll ends on its error strip with no held height and its kept height is dropped. The
       store that answers keeps the height it measured. */
    fleetSectionFailure: async () => {
      measureBodyHeights();
      bodyWidth = WIDE;
      util.setFrontDoor(true);
      util.setStore("use1");
      const names = ["use1", "use2"];
      handler = (url, init) => (url === "/api/fleet" && storeOf(init) === "use1"
        ? gateOf("use1").opened.then(() => reply(502, { error: "use1 did not answer in time" }))
        : gatedFleet(names)(url, init));
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      const columns = page.gridColumns({ clientWidth: WIDE });
      mem.set(HEIGHTS_KEY, JSON.stringify({ use1: { h: 900, c: columns }, use2: { h: 700, c: columns } }));
      const main = new FakeNode("main");
      const done = page.renderFleet(main);
      const loading = sectionsOf(main);
      names.forEach((n) => gateOf(n).open());
      await done;
      const answered = all(main, (n) => n.tag === "section").map((s) => ({
        store: s.dataset.store,
        minHeight: s.children[1].style.minHeight ?? "",
        errors: all(s.children[1], (n) => n.attrs.role === "alert").length,
      }));
      return { columns, loading, answered, stored: JSON.parse(mem.get(HEIGHTS_KEY)) };
    },
    /* #12567: a first visit has nothing kept, so a loading section holds what its server count lays out to: the roll-up, then the rows its
       cards fill at the grid's column count. A count that is zero, missing, negative or not a number holds nothing, and a huge one is capped. */
    fleetFirstVisitHolds: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use1");
      const page = await load("pages/fleet.js");
      const columns = page.gridColumns({ clientWidth: WIDE });
      const narrowColumns = page.gridColumns({ clientWidth: NARROW });
      const visit = async (width, counts) => {
        gates.clear();
        bodyWidth = width;
        handler = countedFleet(counts);
        await picker.refreshStores();
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main);
        const probes = all(main, probeNode).length;
        Object.keys(counts).forEach((n) => gateOf(n).open());
        await done;
        return { loading, probes };
      };
      return {
        cap: page.MAX_SECTION_HEIGHT_PX, columns, narrowColumns, gap: page.GRID_GAP_PX,
        top: PROBE.rollup + PROBE.healthy, tail: PROBE.updated, card: bandCardPx(page, "sqlserver"),
        rows: await visit(WIDE, { use1: 1, use2: columns, use3: columns + 1, use4: 2 * columns + 1 }),
        unusable: await visit(WIDE, { use1: 4, use2: 0, use3: undefined, use4: -3, use5: "12", use6: 1e9 }),
        wide: await visit(WIDE, { use1: columns + 1, use2: narrowColumns + 1 }),
        narrow: await visit(NARROW, { use1: columns + 1, use2: narrowColumns + 1 }),
      };
    },
    /* #12567: the probe card draws the band of the store's engine. A store whose list names every server as PostgreSQL holds the PostgreSQL band
       (the taller card), and a mixed store, a store with no PostgreSQL servers and a store that did not say hold the standard SQL Server band. */
    fleetFirstVisitEngine: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use1");
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const columns = page.gridColumns({ clientWidth: WIDE });
      const count = columns + 1;
      handler = countedFleet({ use1: count, use2: count, use3: count, use4: count }, { use1: count, use2: 0, use3: 1 });
      await picker.refreshStores();
      const main = new FakeNode("main");
      const done = page.renderFleet(main);
      const loading = sectionsOf(main);
      ["use1", "use2", "use3", "use4"].forEach((n) => gateOf(n).open());
      await done;
      return {
        rowsHeld: 2, gap: page.GRID_GAP_PX, top: PROBE.rollup + PROBE.healthy, tail: PROBE.updated,
        sqlCard: bandCardPx(page, "sqlserver"), pgCard: bandCardPx(page, "postgres"), loading,
      };
    },
    /* #12733: the section a first visit holds is about as tall as the same section settled with cards that carry data, for each engine, for a
       count that fills one row, several rows and a part of a row, and for a body of narrow tiles and one of wide tiles. */
    fleetFirstVisitMatchesSettled: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use1");
      const page = await load("pages/fleet.js");
      const visit = async (engine, columns, count) => {
        gates.clear();
        mem.delete(HEIGHTS_KEY);
        handler = settledFleet(engine, count);
        await picker.refreshStores();
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const held = sectionsOf(main)[0].stripPx;
        gateOf("use1").open();
        await done;
        const body = all(main, (n) => n.tag === "section")[0].children[1];
        const first = all(body, (n) => String(n.className).startsWith("server-card"))[0];
        const labels = all(first, (n) => n.className === "label").map((n) => n.textContent);
        return { engine, columns, count, held, settled: settledPx(body, columns, page.GRID_GAP_PX), labels };
      };
      const visits = [];
      const usualWrap = PROBE.wrapChars;
      /* Each width with roughly the characters one line of a tile's detail holds there. */
      for (const [width, wrapChars] of [[WIDE, 20], [TWO_COLUMNS, 32]]) {
        bodyWidth = width;
        PROBE.wrapChars = wrapChars;
        const columns = page.gridColumns({ clientWidth: width });
        for (const engine of ["sqlserver", "postgres"]) {
          for (const count of [columns, 4 * columns + 1, 12 * columns]) visits.push(await visit(engine, columns, count));
        }
      }
      PROBE.wrapChars = usualWrap;
      return { visits };
    },
    /* #12567: a page that cannot measure the probe (no layout) or measures a card of no height keeps the plain loading strip, and leaves no probe
       behind. The same visit with a layout holds an estimate. */
    fleetFirstVisitUnmeasured: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use1");
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const visit = async (mode) => {
        probeMode = mode;
        gates.clear();
        mem.delete(HEIGHTS_KEY);
        handler = countedFleet({ use1: 4, use2: 9 });
        await picker.refreshStores();
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main);
        const probes = all(main, probeNode).length;
        ["use1", "use2"].forEach((n) => gateOf(n).open());
        await done;
        return { loading, probes };
      };
      return { laidOut: await visit("layout"), noLayout: await visit("none"), zeroCard: await visit("zero") };
    },
    /* #12567: a kept height still wins over the server count's estimate. A store with nothing kept, or a height kept at another column count,
       holds the estimate. */
    fleetFirstVisitKept: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use1");
      handler = countedFleet({ use1: 4, use2: 4, use3: 4 });
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const columns = page.gridColumns({ clientWidth: WIDE });
      const visit = async (kept) => {
        gates.clear();
        if (kept) mem.set(HEIGHTS_KEY, JSON.stringify(kept));
        else mem.delete(HEIGHTS_KEY);
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const loading = sectionsOf(main);
        ["use1", "use2", "use3"].forEach((n) => gateOf(n).open());
        await done;
        return loading;
      };
      const none = await visit(null);
      const some = await visit({ use1: { h: 640, c: columns }, use3: { h: 500, c: columns + 1 } });
      return { none, some };
    },
    /* #12567: the stores answer one at a time on a first visit. Whichever answers first, the sections end in the drawn order with the same
       content, and a section still loading holds the height its server count sized it to while the others answer. */
    fleetFirstVisitOrder: async () => {
      measureSectionProbe();
      util.setFrontDoor(true);
      util.setStore("use2");
      handler = countedFleet({ use1: 5, use2: 2, use3: 9 });
      await picker.refreshStores();
      const page = await load("pages/fleet.js");
      bodyWidth = WIDE;
      const visit = async (order) => {
        gates.clear();
        mem.delete(HEIGHTS_KEY);
        const main = new FakeNode("main");
        const done = page.renderFleet(main);
        const start = sectionsOf(main);
        const steps = [];
        for (const store of order) {
          gateOf(store).open();
          await until(() => sectionsOf(main).find((s) => s.store === store).loading === 0);
          steps.push(sectionsOf(main));
        }
        await done;
        return { start, steps, final: sectionsOf(main) };
      };
      return { drawn: await visit(["use2", "use1", "use3"]), reversed: await visit(["use3", "use1", "use2"]) };
    },
    sidebarCurrentSecond: async () => {
      util.setFrontDoor(true);
      util.setStore("use2");
      const sidebar = await load("sidebar.js");
      const container = new FakeNode("div");
      const groups = [
        { store: { name: "use1", health: "ok" }, res: { kind: "data", data: fleetBody(["alpha"]) } },
        { store: { name: "use2", health: "ok" }, res: { kind: "data", data: fleetBody(["bravo"]) } },
      ];
      sidebar.paintStoreServerLists(container, groups, null, "use2");
      const headers = all(container, (n) => String(n.className).startsWith("sidebar-store-header")).map((n) => ({
        store: n.dataset.store,
        cls: n.className,
        ariaCurrent: n.attrs["aria-current"] ?? null,
        marks: all(n, (m) => m.className === "store-current-mark").map((m) => m.textContent),
      }));
      const items = all(container, (n) => String(n.className).startsWith("server-item")).map((n) => n.dataset.server);
      return { headers, items, groupOrder: groups.map((g) => g.store.name) };
    },
    /* A front door that lists no stores: the page says so, drawn once and with nothing drawn first and thrown away. */
    fleetNoStores: async () => {
      util.setFrontDoor(true);
      handler = (url) => (url === "/api/front-door" ? reply(200, { front_door: true, stores: [] }) : reply(200, {}));
      await picker.refreshStores();
      calls.length = 0;
      const page = await load("pages/fleet.js");
      const main = new FakeNode("main");
      let removed = 0;
      const removeChild = main.removeChild.bind(main);
      main.removeChild = (child) => { removed++; return removeChild(child); };
      await page.renderFleet(main);
      await settle();
      return { removed, text: main.textContent, sections: all(main, (n) => n.tag === "section").length, fleetCalls: calls.filter((c) => c.url === "/api/fleet").length };
    },
    /* A search that matches nothing: a store whose read failed has already said so on its own line, and is not also "no match". */
    sidebarSearchWithAFailedStore: async () => {
      util.setFrontDoor(true);
      util.setStore("use1");
      const sidebar = await load("sidebar.js");
      const host = new FakeNode("div");
      sidebar.initSidebarSearch(host, () => {});
      const input = all(host, (n) => n.tag === "input")[0];
      input.value = "zzz";
      for (const fn of input.handlers.input || []) fn();
      const failed = { store: { name: "use1", health: "unreachable" }, res: { kind: "error", message: "use1 is not answering" } };
      const readable = { store: { name: "use2", health: "ok" }, res: { kind: "data", data: fleetBody(["alpha"]) } };
      const paint = (groups) => {
        const container = new FakeNode("div");
        sidebar.paintStoreServerLists(container, groups, null, "use1");
        return {
          noMatch: all(container, (n) => String(n.className).includes("sidebar-no-match")).length,
          errors: all(container, (n) => String(n.className).includes("sidebar-store-error")).map((n) => n.textContent),
        };
      };
      return { onlyFailed: paint([failed]), failedAndReadable: paint([failed, readable]), readableOnly: paint([readable]) };
    },
    /* The remembered store is written through store-picker.js alone, and a storage that refuses the write changes nothing else. */
    rememberStore: async () => {
      handler = (url) => (url === "/api/front-door"
        ? reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 1, last_ok_utc: null },
            { name: "use2", health: "ok", server_count: 1, last_ok_utc: null }] })
        : reply(200, {}));
      mem.clear();
      picker.rememberStore("use2");
      const written = [...mem.entries()];
      util.setStore(null);
      await picker.initFrontDoor(new FakeNode("div"), "#/fleet");
      const fromMemory = util.currentStore();
      globalThis.localStorage = { getItem: () => null, setItem: () => { throw new Error("QuotaExceededError"); }, removeItem() {} };
      let threw = null;
      try {
        picker.rememberStore("use1");
        picker.chooseStore("use2");
        util.setStore(null);
        await picker.initFrontDoor(new FakeNode("div"), "#/fleet");
      } catch (e) {
        threw = String(e);
      }
      return { written, fromMemory, threw, storeAfter: util.currentStore() };
    },
    /* A store running with Admin writes off: the page takes its flag from the store in use, not from the front door's own session. */
    adminWrites: async () => {
      handler = (url) => {
        if (url === "/api/session") return reply(200, { can_edit: true, front_door: true, admin_writes_off: false });
        if (url === "/api/front-door") {
          return reply(200, { front_door: true, stores: [
            { name: "use1", health: "ok", server_count: 1, last_ok_utc: null, admin_writes_off: false, managed_store: false },
            { name: "use2", health: "ok", server_count: 1, last_ok_utc: null, admin_writes_off: true, managed_store: true },
            { name: "use3", health: "unreachable", server_count: 0, last_ok_utc: null }] });
        }
        return reply(200, {});
      };
      const views = await load("views-api.js");
      const session = await views.getSession();
      mem.clear();
      const flagIn = async (hash) => {
        util.setStore(null);
        await picker.initFrontDoor(new FakeNode("div"), hash);
        return { off: session.admin_writes_off, managed: session.managed_store };
      };
      const out = { use1: await flagIn("#/s/use1/fleet"), use2: await flagIn("#/s/use2/fleet"), use3: await flagIn("#/s/use3/fleet") };
      out.sameObject = views.peekSession() === session;
      return out;
    },
  };
  if (!scenarios[scenario]) throw new Error("unknown scenario " + scenario);
  Object.assign(out, await scenarios[scenario]());
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}
console.log(JSON.stringify(out));
process.exit(0);
