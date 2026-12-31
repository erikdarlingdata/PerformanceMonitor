/* Dismiss Selected / Dismiss All on the shipped Alert History page; same fake DOM as alert-history-range-harness.mjs.
   Runs the shipped Alert History page (wwwroot/js/pages/alerts.js) with the real shared renderer (panels.js, util.js,
   mute-context.js) on a small fake DOM and a recording fetch, and prints as one line of JSON what the page asked for
   and drew. AlertHistoryDismissBehaviourTests starts it as
       node alert-history-dismiss-harness.mjs <path to wwwroot/js> <scenario>
   Only the DOM, fetch and charts.js are stand-ins. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = "";
    this.className = ""; this.style = {}; this.dataset = {}; this.value = ""; this.checked = false; this.open = false; this.isRoot = false;
  }
  get parentNode() { return this.parent; }
  get firstChild() { return this.children[0] || null; }
  get nextSibling() { const i = this.parent ? this.parent.children.indexOf(this) : -1; return i >= 0 ? this.parent.children[i + 1] || null : null; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children.forEach((c) => (c.parent = null)); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); return c; }
  insertBefore(c, ref) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    const i = ref ? this.children.indexOf(ref) : -1;
    if (i < 0) this.children.push(c); else this.children.splice(i, 0, c);
    return c;
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; }
  remove() { if (this.parent) this.parent.removeChild(this); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, ...e }); }
  querySelector(sel) { const [a, b] = sel.split(" "); const first = this.all(a)[0] || null; return b && first ? first.all(b)[0] || null : first; }
  querySelectorAll(tag) { return this.all(tag); }
  all(tag, acc = []) { for (const c of this.children) { if (c.tag === tag) acc.push(c); c.all(tag, acc); } return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/alerts" };

const jsDir = process.argv[2];
const scenario = process.argv[3];

const urls = [];
let alertsReply = { alerts: [], truncated: false };
let servers = { servers: [{ server_name: "srv-a", display_name: "Server A" }, { server_name: "srv-b" }] };
const posts = [];
let canEdit = true;
let postReply = (req) => ({ status: 200, body: { requested: req.alerts.length, dismissed: req.alerts.length, already_dismissed: 0, unknown: 0 } });
const confirms = [];
globalThis.confirm = (m) => { confirms.push(m); return true; };
let readFails = false;
let postGate = null;
let fleetGate = null;
let fleetReply = {};
let requestsReply = {};
globalThis.fetch = async (url, init) => {
  const u = String(url);
  if (init && init.method === "POST") {
    if (postGate) await postGate;
    const req = JSON.parse(init.body);
    posts.push({ url: u, contentType: init.headers["Content-Type"], req });
    const r = postReply(req);
    return { status: r.status, ok: r.status < 300, text: async () => (r.text !== undefined ? r.text : JSON.stringify(r.body)) };
  }
  urls.push(u);
  if (readFails && u.includes("/get_alert_history")) return { status: 500, ok: false, text: async () => JSON.stringify({ error: "read failed" }) };
  let body = {};
  if (u.startsWith("/api/session")) body = { can_edit: canEdit };
  else if (u.includes("/list_servers")) body = servers;
  else if (u.startsWith("/api/fleet")) {
    await fleetGate;
    if (!fleetReply) return { status: 500, ok: false, text: async () => JSON.stringify({ error: "read failed" }) };
    body = fleetReply;
  }
  else if (u.includes("/list_investigation_requests")) body = requestsReply;
  else if (u.includes("/get_alert_history")) body = typeof alertsReply === "function" ? alertsReply(u) : alertsReply;
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
const readsOf = () => urls.filter((u) => u.includes("/get_alert_history")).map((u) => Object.fromEntries(new URL(u, "http://x").searchParams));

// The page trims a reply to the range start (review r1 H2), so the clock sits just after the fixed alert times.
const T0 = Date.UTC(2026, 0, 1, 12, 0, 0) + 60000;
Date.now = () => T0 + 30000;
const row = (i, over = {}) => ({
  alert_time: new Date(T0 - 60000 - i * 60000).toISOString(),
  server_id: 1, server_name: "srv-a", stored_server_name: "srv-a", metric_name: "High CPU " + i,
  current_value: 90, threshold_value: 80, severity: "warning", severity_source: "fired", dismissed: false, ...over,
});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "alert-range-"));
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; every stand-in below is
     written AFTER the copy, so it still replaces the real file. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport function normalizeColor(c) { return c; }\nexport function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return null; }\n'
  );
  const { renderAlerts } = await import(pathToFileURL(path.join(scratch, "pages", "alerts.js")).href);

  const newMain = () => { const m = new FakeNode("main"); m.isRoot = true; return m; };
  const selects = (main) => main.all("select");
  const byLabel = (main, label) => selects(main).find((s) => s.attrs["aria-label"] === label);
  const checkbox = (main) => main.all("input").find((i) => i.attrs.type === "checkbox");
  const pick = async (sel, value) => { sel.value = String(value); sel.fire("change"); await new Promise((r) => setTimeout(r, 20)); };
  const bodyRows = (main) => { const t = main.all("table")[0]; return t ? t.children[1].children : []; };
  const metrics = (main) => bodyRows(main).map((tr) => tr.children[2].textContent);
  const settle = () => new Promise((r) => setTimeout(r, 20));
  const out = {};

  const boxes = (main) => bodyRows(main).map((tr) => tr.all("input")[0]);
  const button = (main, text) => main.all("button").find((b) => b.textContent.startsWith(text));
  const check = (cb) => { cb.checked = true; cb.fire("change"); };
  const statusOf = (main) => main.all("span").find((s) => s.className.includes("dismiss-status"));
  const tick = () => new Promise((r) => setTimeout(r, 30));
  const scenarios = {
    async readOnly() {
      canEdit = false;
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      out.checkboxes = bodyRows(main).filter((tr) => tr.all("input").length).length;
      out.hasSelected = !!button(main, "Dismiss Selected");
      out.hasAll = !!button(main, "Dismiss All");
    },
    async selected() {
      alertsReply = { alerts: [row(1), row(2), row(3)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      out.boxes = boxes(main).length;
      out.selectedDisabledBefore = button(main, "Dismiss Selected").disabled;
      check(boxes(main)[0]); check(boxes(main)[2]);
      // the reply after the dismiss no longer lists the two rows
      alertsReply = { alerts: [row(2)], truncated: false };
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.posts = posts;
      out.status = statusOf(main).textContent;
      out.rowsAfter = bodyRows(main).length;
      out.reads = readsOf().length;
    },
    async showDismissed() {
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      const cb = main.all("input").find((i) => i.attrs["aria-label"] === "Show dismissed alerts");
      cb.checked = true; cb.fire("change"); await tick();
      check(boxes(main)[0]);
      alertsReply = { alerts: [row(1, { dismissed: true }), row(2)], truncated: false };
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.rows = bodyRows(main).length;
      out.dismissedWord = bodyRows(main)[0].textContent.includes("Dismissed");
      out.firstHasBox = bodyRows(main)[0].all("input").length;
    },
    async all() {
      alertsReply = { alerts: [row(1), row(2), row(3, { dismissed: true }), row(4, { server_name: "srv-b", server_id: 2 })], truncated: false };
      const main = newMain(); await renderAlerts(main);
      // the filter box narrows to srv-b: Dismiss All acts on what is shown
      const f = main.all("input").find((i) => i.attrs.type === "text"); f.value = "srv-b"; f.fire("input");
      button(main, "Dismiss All").fire("click"); await tick();
      out.filtered = posts.map((p) => p.req.alerts.map((a) => a.server_id));
      posts.length = 0;
      f.value = ""; f.fire("input");
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.all = posts.map((p) => ({ url: p.url, contentType: p.contentType, keys: p.req.alerts }));
    },
    async columnFilter() {
      // #7919: a column filter hides rows with display:none; Dismiss All must act on the rows still shown, not the whole window
      alertsReply = { alerts: [row(1, { severity: "info" }), row(2), row(3, { severity: "info" }), row(4), row(5, { dismissed: true, severity: "info" })], truncated: false };
      const main = newMain(); await renderAlerts(main);
      const th = main.all("th").find((t) => t.textContent.includes("Severity"));
      th.all("button")[0].fire("click", { target: th.all("button")[0] });
      const box = main.all("input").find((i) => i.className === "grid-filter-input");
      box.value = "info"; box.fire("input");
      out.shownMetrics = bodyRows(main).filter((tr) => tr.style.display !== "none").map((tr) => (tr.children.find((td) => td.textContent.startsWith("High CPU")) || { textContent: "" }).textContent);
      out.allDisabled = button(main, "Dismiss All").disabled;
      box.value = "no such severity"; box.fire("input");
      out.allDisabledWhenNoneShown = button(main, "Dismiss All").disabled;
      box.value = "info"; box.fire("input");
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.asks = confirms.slice();
      out.posts = posts.map((p) => p.req.alerts.map((a) => a.metric_name));
    },
    async pollTickBehindSavedFilter() {
      // #7919: the Severity filter is already on when the page builds (kept from the last visit), then a poll tick adds alerts.
      const severityFilter = (main, text) => {
        const th = main.all("th").find((t) => t.textContent.includes("Severity"));
        th.all("button")[0].fire("click", { target: th.all("button")[0] });
        const box = main.all("input").find((i) => i.className === "grid-filter-input");
        box.value = text; box.fire("input");
      };
      alertsReply = { alerts: [row(1, { severity: "info" }), row(2)], truncated: false };
      const first = newMain(); await renderAlerts(first);
      severityFilter(first, "info");
      // the page is left and opened again: the filter is on from the first draw
      alertsReply = { alerts: [row(2), row(3, { dismissed: true, severity: "info" })], truncated: false };
      const main = newMain(); await renderAlerts(main);
      const shown = () => bodyRows(main).filter((tr) => tr.style.display !== "none").map((tr) => (tr.children.find((td) => td.textContent.startsWith("High CPU")) || { textContent: "" }).textContent);
      out.shownAtBuild = shown();
      out.allDisabledAtBuild = button(main, "Dismiss All").disabled;
      // the 60 s poll lands on the same page: one new live alert the filter shows, one new live alert it hides
      alertsReply = { alerts: [row(1, { severity: "info" }), row(2), row(3, { dismissed: true, severity: "info" }), row(4)], truncated: false };
      await renderAlerts(main);
      out.shownAfterPoll = shown();
      out.allDisabledAfterPoll = button(main, "Dismiss All").disabled;
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.asks = confirms.slice();
      out.posts = posts.map((p) => p.req.alerts.map((a) => a.metric_name));
    },
    async selectedBehindColumnFilter() {
      // #7919: Dismiss Selected counts and posts only the checked rows the column filters leave showing
      alertsReply = { alerts: [row(1, { severity: "info" }), row(2, { severity: "info" }), row(3)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      for (const cb of boxes(main)) check(cb);
      const label = () => button(main, "Dismiss Selected").textContent;
      out.labelAllChecked = label();
      const th = main.all("th").find((t) => t.textContent.includes("Severity"));
      th.all("button")[0].fire("click", { target: th.all("button")[0] });
      const box = main.all("input").find((i) => i.className === "grid-filter-input");
      box.value = "info"; box.fire("input");
      out.labelFiltered = label();
      out.disabledFiltered = button(main, "Dismiss Selected").disabled;
      box.value = ""; box.fire("input");
      out.labelCleared = label();
      box.value = "info"; box.fire("input");
      alertsReply = { alerts: [row(3)], truncated: false };
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.posts = posts.map((p) => p.req.alerts.map((a) => a.metric_name));
      // the hidden checked row stays checked but is not counted while hidden, and is back, checked, once the filter is cleared
      out.labelAfterPost = label();
      out.disabledAfterPost = button(main, "Dismiss Selected").disabled;
      box.value = ""; box.fire("input");
      out.labelAfterClear = label();
      out.checkedAfterClear = boxes(main).map((b) => b.checked);
    },
    async chunks() {
      const many = Array.from({ length: 1500 }, (_, i) => row(i + 1, { alert_time: new Date(T0 - 60000 - i * 30000).toISOString() })); // 30 s apart so all 1500 sit inside the default day
      alertsReply = { alerts: many, truncated: false };
      const main = newMain(); await renderAlerts(main);
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.sizes = posts.map((p) => p.req.alerts.length);
      out.status = statusOf(main).textContent;
    },
    async survives() {
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      check(boxes(main)[1]);
      // the 60 s poll lands on the same page, then the page is left and re-opened
      alertsReply = { alerts: [row(0), row(1), row(2)], truncated: false };
      await renderAlerts(main);
      out.afterPoll = boxes(main).map((b) => b.checked);
      const second = newMain(); await renderAlerts(second);
      out.afterReopen = boxes(second).map((b) => b.checked);
      out.label = button(second, "Dismiss Selected").textContent;
      // a changed filter clears it
      const sel = byLabel(second, "Row limit"); await pick(sel, 500);
      out.afterFilter = boxes(second).map((b) => b.checked);
    },
    async refused() {
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      check(boxes(main)[0]);
      postReply = () => ({ status: 403, body: { error: "This seat is read-only." } });
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.status = statusOf(main).textContent;
      out.rows = bodyRows(main).length;
      out.stillChecked = boxes(main)[0].checked;
      postReply = () => ({ status: 401, body: { error: "Session expired" } });
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.status401 = statusOf(main).textContent;
      // a 403 that carries no message of its own (a JSON object with no error field, then an empty body) reads as the read-only fallback
      postReply = () => ({ status: 403, body: {} });
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.status403NoError = statusOf(main).textContent;
      postReply = () => ({ status: 403, text: "" });
      button(main, "Dismiss Selected").fire("click"); await tick();
      out.status403NoBody = statusOf(main).textContent;
    },
    async truncatedPrompt() {
      alertsReply = { alerts: [row(1), row(2)], truncated: true };
      const main = newMain(); await renderAlerts(main);
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.truncatedAsk = confirms[0];
      confirms.length = 0;
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const again = newMain(); await renderAlerts(again);
      alertsReply = { alerts: [], truncated: false };
      button(again, "Dismiss All").fire("click"); await tick();
      out.fullAsk = confirms[0];
    },
    async copy() {
      const texts = [];
      Object.defineProperty(globalThis, "navigator", { value: { clipboard: { writeText: async (t) => { texts.push(t); } } }, configurable: true, writable: true });
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      const tr = bodyRows(main)[0];
      const tbody = main.all("table")[0].children[1];
      tbody.fire("click", { target: tr.children[2] });
      button(main, "Copy all").fire("click"); await tick();
      button(main, "Copy row").fire("click"); await tick();
      out.copyAll = texts[0];
      out.copyRow = texts[1];
      out.cells = tr.children.length;
    },
    async failedPoll() {
      alertsReply = { alerts: [row(1), row(2)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      check(boxes(main)[1]);
      readFails = true;
      await renderAlerts(main);
      out.labelAfterFailedRead = button(main, "Dismiss Selected").textContent;
      readFails = false;
      await renderAlerts(main);
      out.afterGoodRead = boxes(main).map((b) => b.checked);
      out.labelAfterGoodRead = button(main, "Dismiss Selected").textContent;
    },
    async tickedInFlight() {
      alertsReply = { alerts: [row(1), row(2), row(3)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      check(boxes(main)[0]);
      let release; postGate = new Promise((res) => { release = res; });
      alertsReply = { alerts: [row(2), row(3)], truncated: false };
      button(main, "Dismiss Selected").fire("click");
      await tick();
      check(boxes(main)[2]); // ticked while the request is in flight
      release(); postGate = null; await tick();
      out.sent = posts.map((p) => p.req.alerts.map((a) => a.metric_name));
      out.label = button(main, "Dismiss Selected").textContent;
      out.checked = boxes(main).map((b) => b.checked);
    },
    /* Two servers with one display name, one with its own, and an alert of a server that is no longer in the list. The fleet cards land after the table is drawn. */
    async sharedNames() {
      canEdit = false;
      const named = [[1, "sql-a.example.com", "Sales Reporting"], [2, "sql-b.example.com", "Sales Reporting"], [3, "sql-c.example.com", "Billing"]];
      servers = { servers: named.map(([, server_name, display_name]) => ({ server_name, display_name })) };
      fleetReply = { cards: named.map(([server_id, server_name, display_name]) => ({ server_id, server_name, display_name })) };
      const of = (i, server_id, name) => row(i, { server_id, server_name: name, stored_server_name: name });
      alertsReply = { alerts: [of(1, 1, "Sales Reporting"), of(2, 2, "Sales Reporting"), of(3, 3, "Billing"), of(4, 9, "Sales Reporting")], truncated: false };
      requestsReply = { requests: named.map(([server_id, instance_name, display_name]) => ({ request_id: "r" + server_id, server_id, server_name: display_name, instance_name, state: "open" }))
        .concat([{ request_id: "r9", server_id: 9, server_name: "Sales Reporting", state: "open" }]) };
      let release;
      fleetGate = new Promise((r) => { release = r; });
      const main = newMain(); await renderAlerts(main);
      const serverCells = () => bodyRows(main).map((tr) => tr.children[2].textContent);
      out.rowsBeforeFleet = serverCells().length;
      const filter = main.all("input").find((i) => i.className === "filter-box");
      const type = async (text) => { filter.value = text; filter.fire("input"); await tick(); };
      await type("sql-b");
      out.typedBeforeFleet = bodyRows(main).length;
      release(); await tick();
      out.typedEarly = serverCells();
      await type("");
      out.servers = serverCells();
      out.triage = bodyRows(main).map((tr) => new URLSearchParams(tr.all("a")[0].attrs.href.split("?")[1]).get("server"));
      let file;
      document.body = { appendChild: (a) => { a.click = () => {}; }, removeChild: () => {} };
      URL.revokeObjectURL = () => {};
      URL.createObjectURL = (blob) => { file = blob; return "blob:fake"; };
      button(main, "Export CSV").fire("click"); await tick();
      out.exported = (await file.text()).split(/\r?\n/).slice(1, 5).map((line) => line.split(",")[1]);
      await type("sql-b");
      out.filtered = serverCells();
      const panel = main.all("details").find((d) => d.className.includes("investigations-panel"));
      panel.open = true; panel.fire("toggle"); await tick();
      out.requests = panel.all("table")[0].children[1].children.map((tr) => tr.children[1].textContent);
    },
    /* One server's display name is another server's connection name, in another case, and two servers share a display name, so the page asks for the fleet cards. That read fails. */
    async nameOfAnotherServer() {
      canEdit = false;
      const named = [[-7, "sql-a.example.com", "SQL-B.example.com"], [2, "sql-b.example.com", "Orders"], [3, "sql-c.example.com", "Orders"]];
      servers = { servers: named.map(([, server_name, display_name]) => ({ server_name, display_name })) };
      fleetReply = null;
      alertsReply = { alerts: named.map(([server_id, , name], i) => row(i + 1, { server_id, server_name: name, stored_server_name: name })), truncated: false };
      let release;
      fleetGate = new Promise((r) => { release = r; });
      const main = newMain(); await renderAlerts(main);
      const ids = () => bodyRows(main).map((tr) => new URLSearchParams(tr.all("a")[0].attrs.href.split("?")[1]).get("sid"));
      out.loading = ids();
      release(); await tick();
      out.failed = ids();
    },
    async counts() {
      alertsReply = { alerts: [row(1), row(2), row(3), row(4)], truncated: false };
      const main = newMain(); await renderAlerts(main);
      postReply = (req) => ({ status: 200, body: { requested: 4, dismissed: 1, already_dismissed: 0, unknown: 3 } });
      alertsReply = { alerts: [], truncated: false };
      button(main, "Dismiss All").fire("click"); await tick();
      out.status = statusOf(main).textContent;
    },
  };
  await scenarios[scenario]();
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
