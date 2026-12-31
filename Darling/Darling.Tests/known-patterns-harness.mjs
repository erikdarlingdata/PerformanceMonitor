/* Runs the shipped Known Patterns page (wwwroot/js/pages/known-patterns.js) with the real shared renderer (util.js, alerts-api.js)
   on a small fake DOM and a recording fetch, and prints as one line of JSON what the page asked for and drew.
   KnownPatternsPageBehaviourTests starts it as
       node known-patterns-harness.mjs <path to wwwroot/js> <scenario>
   Only the DOM and fetch are stand-ins (the same fake DOM as alert-history-dismiss-harness.mjs). */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = "";
    this.className = ""; this.dataset = {}; this.value = ""; this.checked = false; this.open = false; this.isRoot = false;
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
  all(tag, acc = []) { for (const c of this.children) { if (c.tag === tag) acc.push(c); c.all(tag, acc); } return acc; }
  find(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.find(pred, acc); } return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/known-patterns" };
globalThis.window = { confirm: () => true, location: globalThis.location, history: { replaceState() {} } };

const jsDir = process.argv[2];
const scenario = process.argv[3];

const writes = [];
/* How many times the page has read get_known_patterns. */
let listReads = 0;
let canEdit = true;
let entries = [];
/* The registry rows a scenario serves in place of the usual ones. */
let registry = null;
let writeReply = (req) => ({ status: 200, body: { status: "created", id: 1 } });
const confirms = [];
window.confirm = (m) => { confirms.push(m); return true; };
globalThis.fetch = async (url, init) => {
  const u = String(url);
  if (init && init.method && init.method !== "GET") {
    const req = init.body ? JSON.parse(init.body) : null;
    writes.push({ method: init.method, url: u, contentType: init.headers["Content-Type"], req });
    /* A reply may be a promise, so a scenario can hold the service's answer back and look at the page in between. */
    const r = await writeReply(req, init.method);
    return { status: r.status, ok: r.status < 300, text: async () => JSON.stringify(r.body) };
  }
  let body = {};
  if (u.startsWith("/api/session")) body = { can_edit: canEdit };
  else if (u.startsWith("/api/admin/servers")) body = { servers: registry || [{ server_id: 7, server_name: "srv-a", display_name: "Server A" }, { server_id: 9, server_name: "srv-b" }, { server_id: 11, server_name: "10.0.0.1", display_name: "Twin" }, { server_id: 12, server_name: "10.0.0.2", display_name: "Twin" }] };
  else if (u.includes("/get_known_patterns")) { listReads++; body = { entries_returned: entries.length, known_patterns: entries }; }
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};

const entry = (over = {}) => ({
  id: 5, server_id: 7, metric_name: "High CPU", time_of_day: "02:00", time_zone: "America/New_York", window_minutes: 45,
  note: "Nightly backup.", created_by: "web", created_at_utc: "2026-05-01T00:00:00.0000000Z", version: "2026-05-01T00:00:00.123456Z", expires_at_utc: null, expired: false, ...over,
});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "known-patterns-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport function normalizeColor(c) { return c; }\nexport function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return null; }\n'
  );
  const page = await import(pathToFileURL(path.join(scratch, "pages", "known-patterns.js")).href);
  const util = await import(pathToFileURL(path.join(scratch, "util.js")).href);

  const newMain = () => { const m = new FakeNode("main"); m.isRoot = true; return m; };
  const tick = () => new Promise((r) => setTimeout(r, 30));
  const button = (main, text) => main.all("button").find((b) => b.textContent === text);
  const field = (main, key) => main.find((n) => n.attrs["data-field"] === key)[0];
  const role = (main, name) => main.find((n) => n.attrs["data-role"] === name)[0];
  const type = (main, key, value) => { const f = field(main, key); f.value = value; f.fire(f.tag === "select" ? "change" : "input"); };
  const bodyRows = (main) => { const t = main.all("table")[0]; return t ? t.children[1].children : []; };
  const out = {};

  const scenarios = {
    async save() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      out.zoneDefault = field(main, "time_zone").attrs.value;
      out.browserZone = util.browserZoneOrBlank();
      out.serverChoices = field(main, "server_id").children.map((o) => o.attrs.value + "=" + o.textContent);
      type(main, "server_id", "7");
      type(main, "metric_name", " High CPU ");
      type(main, "time_of_day", "02:00");
      type(main, "time_zone", "America/New_York");
      type(main, "window_minutes", "45");
      type(main, "note", "Nightly backup runs here.");
      type(main, "expires_at_utc", "2030-01-02T03:04");
      entries = [entry({ note: "Nightly backup runs here." })];
      button(main, "Save").fire("click"); await tick();
      out.writes = writes;
      out.formClosed = !field(main, "note");
      out.rows = bodyRows(main).length;
      out.expiresIsUtcIso = /^2030-01-0[12]T\d\d:\d\d:00\.000Z$/.test(writes[0].req.expires_at_utc);
    },
    /* #7958: two clicks on Save before the service has answered the first. One POST goes out, the button is disabled while it is
       out, and the form closes on the answer. Then a save the service refuses: the redrawn form's Save is enabled again. */
    async doubleSave() {
      let release;
      const gate = new Promise((r) => (release = r));
      writeReply = async () => { await gate; return { status: 200, body: { status: "created", id: 1 } }; };
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Nightly backup runs here.");
      const save = button(main, "Save");
      save.fire("click");
      save.fire("click");
      await tick();
      out.postsBeforeReply = writes.length;
      out.disabledWhileOut = save.disabled === true;
      entries = [entry({ note: "Nightly backup runs here." })];
      release();
      await tick();
      out.postsAfterReply = writes.length;
      out.formClosed = !field(main, "note");
      out.rows = bodyRows(main).length;
      writeReply = () => ({ status: 400, body: { status: "invalid", error: "A known pattern needs a note: what the operator knows about it." } });
      button(main, "New Known Pattern").fire("click");
      button(main, "Save").fire("click");
      await tick();
      out.refusalShown = !!role(main, "refusal");
      out.enabledAfterRefusal = button(main, "Save").disabled !== true;
      out.writesInAll = writes.length;
    },
    /* #7989: Save, then Cancel while the service has not answered, then New known pattern with its own text. The first save's answer
       belongs to the cancelled form: the new form stays open as drawn, with its text, its Save is enabled, and the list is re-read once. */
    async cancelDuringSave() {
      let release;
      writeReply = async () => { await new Promise((r) => (release = r)); return { status: 200, body: { status: "created", id: 1 } }; };
      const main = newMain(); await page.renderKnownPatterns(main);
      const readsAtStart = listReads;
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "First entry.");
      button(main, "Save").fire("click");
      await tick();
      button(main, "Cancel").fire("click");
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Second entry.");
      const second = field(main, "note");
      entries = [entry({ note: "First entry." })];
      release();
      await tick();
      out.secondFormOpen = !!field(main, "note");
      out.secondFormRedrawn = field(main, "note") !== second;
      out.secondTyped = field(main, "note") ? field(main, "note").value : null;
      out.secondSaveEnabled = !!button(main, "Save") && button(main, "Save").disabled !== true;
      out.listReads = listReads - readsAtStart;
      out.rows = bodyRows(main).length;
      out.writes = writes.length;
    },
    /* #7989: the same sequence with a save the service refuses. The refusal belongs to the cancelled form, so the new form is not
       redrawn and shows no refusal, its Save is enabled, and the list is not re-read. */
    async cancelDuringRefusedSave() {
      let release;
      writeReply = async () => { await new Promise((r) => (release = r)); return { status: 400, body: { status: "invalid", error: "A known pattern needs a note: what the operator knows about it." } }; };
      const main = newMain(); await page.renderKnownPatterns(main);
      const readsAtStart = listReads;
      button(main, "New Known Pattern").fire("click");
      type(main, "metric_name", "High CPU");
      button(main, "Save").fire("click");
      await tick();
      button(main, "Cancel").fire("click");
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Second entry.");
      const second = field(main, "note");
      release();
      await tick();
      out.secondFormRedrawn = field(main, "note") !== second;
      out.secondTyped = field(main, "note") ? field(main, "note").value : null;
      out.refusalShown = !!role(main, "refusal");
      out.secondSaveEnabled = !!button(main, "Save") && button(main, "Save").disabled !== true;
      out.listReads = listReads - readsAtStart;
      out.writes = writes.length;
    },
    async badWindow() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Known quiet.");
      type(main, "time_of_day", "02:00");
      out.refused = [];
      for (const text of ["-5", "1.5", "721"]) {
        type(main, "window_minutes", text);
        button(main, "Save").fire("click"); await tick();
        out.refused.push({ message: role(main, "refusal") ? role(main, "refusal").textContent : null, kept: field(main, "window_minutes").attrs.value });
      }
      out.writesWhileBad = writes.length;
      out.boxType = field(main, "window_minutes").attrs.type;
      type(main, "window_minutes", "");
      button(main, "Save").fire("click"); await tick();
      out.blankBody = writes[writes.length - 1].req;
    },
    async halfTypedTime() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Known quiet.");
      field(main, "time_of_day").validity = { badInput: true };
      button(main, "Save").fire("click"); await tick();
      button(main, "Save").fire("click"); await tick();
      out.writes = writes.length;
      out.message = role(main, "box-refusal").textContent;
    },
    async halfTypedExpiry() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Known quiet.");
      field(main, "expires_at_utc").validity = { badInput: true };
      button(main, "Save").fire("click"); await tick();
      button(main, "Save").fire("click"); await tick();
      out.writes = writes.length;
      out.message = role(main, "box-refusal").textContent;
    },
    async untouchedExpiry() {
      entries = [entry({ expires_at_utc: "2030-01-02T03:04:47.0000000" })];
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "Edit").fire("click");
      type(main, "note", "Nightly backup, moved.");
      button(main, "Save").fire("click"); await tick();
      out.expires = writes[0].req.expires_at_utc;
    },
    async anyScope() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "Known quiet.");
      button(main, "Save").fire("click"); await tick();
      out.body = writes[0].req;
    },
    async refusal() {
      writeReply = () => ({ status: 400, body: { status: "invalid", error: "A known pattern needs a note: what the operator knows about it." } });
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "metric_name", "High CPU");
      button(main, "Save").fire("click"); await tick();
      out.refusal = role(main, "refusal") ? role(main, "refusal").textContent : null;
      out.formStillOpen = !!field(main, "note");
      out.typedKept = field(main, "metric_name").attrs.value;
      out.writes = writes.length;
    },
    async noteIsText() {
      const hostile = "<img src=x onerror=alert(1)> & <b>bold</b>";
      entries = [entry({ note: hostile })];
      const main = newMain(); await page.renderKnownPatterns(main);
      const row = bodyRows(main)[0];
      out.noteCell = row.children[2].textContent;
      out.hostile = hostile;
      out.imgNodes = main.all("img").length;
      out.boldNodes = main.all("b").length;
    },
    async edit() {
      entries = [entry({ expires_at_utc: "2030-01-02T03:04:00.0000000" })];
      writeReply = () => ({ status: 200, body: { status: "updated", id: 5 } });
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "Edit").fire("click");
      out.prefilled = {
        server: field(main, "server_id").value, metric: field(main, "metric_name").attrs.value, time: field(main, "time_of_day").attrs.value,
        zone: field(main, "time_zone").attrs.value, window: field(main, "window_minutes").attrs.value, note: field(main, "note").value,
      };
      type(main, "note", "Nightly backup, moved.");
      button(main, "Save").fire("click"); await tick();
      out.writes = writes.map((w) => ({ method: w.method, url: w.url, req: w.req }));
    },
    /* #12805: the metric box suggests names and takes any text, and a cleared zone box is sent as null. */
    async metricAndZone() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      const listId = field(main, "metric_name").attrs.list;
      out.choices = main.find((n) => n.tag === "datalist" && n.attrs.id === listId).flatMap((d) => d.children.map((o) => o.attrs.value));
      type(main, "metric_name", "Custom:abc");
      type(main, "time_of_day", "02:00");
      type(main, "time_zone", "");
      type(main, "note", "n");
      entries = [entry({ time_zone: null })];
      button(main, "Save").fire("click"); await tick();
      button(main, "Edit").fire("click");
      out.editZone = field(main, "time_zone").attrs.value;
      button(main, "Save").fire("click"); await tick();
      out.sent = writes.map((w) => ({ metric: w.req.metric_name, zone: w.req.time_zone }));
    },
    async remove() {
      entries = [entry()];
      writeReply = () => ({ status: 200, body: { status: "deleted", id: 5 } });
      const main = newMain(); await page.renderKnownPatterns(main);
      entries = [];
      button(main, "Delete").fire("click"); await tick();
      out.writes = writes.map((w) => ({ method: w.method, url: w.url, contentType: w.contentType }));
      out.confirmAsked = confirms.length;
      out.rowsAfter = bodyRows(main).length;
    },
    async disabledServer() {
      registry = [
        { server_id: 1, server_name: "sql-a.example.com", display_name: "Sales Reporting", status: "Enabled" },
        { server_id: 2, server_name: "sql-b.example.com", display_name: "Sales Reporting", status: "Disabled" },
        { server_id: 3, server_name: "sql-c.example.com", display_name: "Billing", status: "Enabled" },
      ];
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      const box = field(main, "server_id");
      const textOf = (value) => box.children.find((o) => o.attrs.value === value).textContent;
      out.texts = ["1", "2", "3"].map(textOf);
      out.openTitleIsPick = box.attrs.title === textOf("");
      type(main, "server_id", "2");
      out.changedTitleIsPick = box.attrs.title === textOf("2");
    },
    async readOnly() {
      canEdit = false;
      entries = [entry()];
      const main = newMain(); await page.renderKnownPatterns(main);
      out.newButton = !!button(main, "New Known Pattern");
      out.editButton = !!button(main, "Edit");
      out.deleteButton = !!button(main, "Delete");
      out.rows = bodyRows(main).length;
    },
    async counter() {
      const main = newMain(); await page.renderKnownPatterns(main);
      button(main, "New Known Pattern").fire("click");
      type(main, "note", "x".repeat(501));
      out.over = role(main, "note-counter").textContent;
      out.overClass = role(main, "note-counter").className;
      type(main, "note", "x".repeat(10));
      out.under = role(main, "note-counter").textContent;
    },
    async pure() {
      out.timeOnlyZone = page.formToBody({ time_of_day: "02:00", time_zone: "", note: "n" });
      out.noTimeNoZone = page.formToBody({ time_zone: "Europe/Paris", window_minutes: "30", note: "n" });
      out.negativeServer = page.formToBody({ server_id: "-1714925380", note: "n" });
      out.interpret400 = page.interpretWrite(400, { status: "invalid", error: "The refusal." });
      out.interpret404 = page.interpretWrite(404, { status: "not_found" }).kind;
      out.interpret403 = page.interpretWrite(403, {}).kind;
      /* A stamp the store returns without a zone suffix is UTC: it reads as the same instant as its suffixed twin, in the expiry box
         and in the expired test, and a blank or unreadable one is no expiry. */
      out.bareLocalInput = page.isoToLocalInput("2030-01-02T03:04:00.0000000");
      out.suffixedLocalInput = page.isoToLocalInput("2030-01-02T03:04:00Z");
      out.unreadableLocalInput = page.isoToLocalInput("not a time");
      const at = Date.UTC(2030, 0, 2, 3, 4, 0);
      out.bareExpired = { atTheInstant: page.isExpired({ expires_at_utc: "2030-01-02T03:04:00" }, at), aMinuteBefore: page.isExpired({ expires_at_utc: "2030-01-02T03:04:00" }, at - 60000), noExpiry: page.isExpired({ expires_at_utc: null }, at), unreadable: page.isExpired({ expires_at_utc: "not a time" }, at) };
    },
  };
  await scenarios[scenario]();
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
