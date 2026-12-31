/* The advice and fix script in an expanded alert on the shipped Alert History page (#5241); same fake DOM as alert-history-range-harness.mjs.
   Runs the shipped Alert History page (wwwroot/js/pages/alerts.js) with the real shared renderer (panels.js, util.js,
   mute-context.js) on a small fake DOM and a recording fetch, and prints as one line of JSON what the page asked for
   and drew. AlertHistoryAdviceTests starts it as
       node alert-history-advice-harness.mjs <path to wwwroot/js> <scenario>
   Only the DOM, fetch and charts.js are stand-ins. */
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
  querySelector(sel) { const [a, b] = sel.split(" "); const first = this.all(a)[0] || null; return b && first ? first.all(b)[0] || null : first; }
  querySelectorAll(tag) { return this.all(tag); }
  all(tag, acc = []) { for (const c of this.children) { if (c.tag === tag) acc.push(c); c.all(tag, acc); } return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
const bodyNode = new FakeNode("body");
globalThis.document = { body: bodyNode, createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
/* The Export CSV button hands a Blob to a download link: keep each blob so a scenario can read the file text. */
const downloads = [];
URL.createObjectURL = (blob) => { downloads.push(blob); return "blob:fake"; };
URL.revokeObjectURL = () => {};
bodyNode.appendChild = (a) => { a.click = () => {}; return FakeNode.prototype.appendChild.call(bodyNode, a); };
globalThis.location = { hash: "#/alerts" };

const jsDir = process.argv[2];
const scenario = process.argv[3];

const urls = [];
let alertsReply = { alerts: [], truncated: false };
const servers = { servers: [{ server_name: "srv-a", display_name: "Server A" }, { server_name: "srv-b" }] };
const posts = [];
let canEdit = true;
let postReply = (req) => ({ status: 200, body: { requested: req.alerts.length, dismissed: req.alerts.length, already_dismissed: 0, unknown: 0 } });
const confirms = [];
globalThis.confirm = (m) => { confirms.push(m); return true; };
let readFails = false;
let postGate = null;
let detailsReply = () => ({ status: 200, body: { details: [] } });
globalThis.fetch = async (url, init) => {
  const u = String(url);
  if (init && init.method === "POST") {
    if (postGate) await postGate;
    const req = JSON.parse(init.body);
    posts.push({ url: u, contentType: init.headers["Content-Type"], req });
    const r = postReply(req);
    return { status: r.status, ok: r.status < 300, text: async () => JSON.stringify(r.body) };
  }
  urls.push(u);
  if (u.includes("/get_alert_details")) {
    const r = detailsReply(Object.fromEntries(new URL(u, "http://x").searchParams));
    return { status: r.status, ok: r.status < 300, text: async () => JSON.stringify(r.body) };
  }
  if (readFails && u.includes("/get_alert_history")) return { status: 500, ok: false, text: async () => JSON.stringify({ error: "read failed" }) };
  let body = {};
  if (u.startsWith("/api/session")) body = { can_edit: canEdit };
  else if (u.includes("/list_servers")) body = servers;
  else if (u.includes("/get_alert_history")) body = typeof alertsReply === "function" ? alertsReply(u) : alertsReply;
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
const detailReadsOf = () => urls.filter((u) => u.includes("/get_alert_details")).map((u) => Object.fromEntries(new URL(u, "http://x").searchParams));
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

  const tick = () => new Promise((r) => setTimeout(r, 30));
  const walk = (n, acc = []) => { acc.push(n); n.children.forEach((c) => walk(c, acc)); return acc; };
  const open = async (main) => {
    const d = main.all("details")[0];
    d.open = true; d.fire("toggle"); await tick();
    return d;
  };
  const copied = [];
  Object.defineProperty(globalThis, "navigator", { value: { clipboard: { writeText: async (t) => { copied.push(t); } } }, configurable: true });
  const advice = {
    heading: "Advice", fields: [], is_code_block: false,
    body: "Investigation: the plan regressed\n\nRemediation: force the better plan",
  };
  const script = { heading: "Remediation T-SQL", fields: [], is_code_block: true, body: "EXEC sys.sp_query_store_force_plan 1, 2;" };
  const diagnosis = { heading: "Diagnosis", fields: [{ label: "Story", value: "PLAN_REGRESSION" }], body: null, is_code_block: false };
  const analysisMetric = "Analysis: plan_regression [524101aa]";
  const analysisRow = (over = {}) => row(1, { metric_name: analysisMetric, detail_text: "Diagnosis\n  Story: PLAN_REGRESSION\n  Severity: 1.20", ...over });
  const shape = (d) => {
    const all = walk(d);
    return {
      paragraphs: all.filter((n) => n.tag === "p").map((n) => n.textContent),
      pres: all.filter((n) => n.tag === "pre").map((n) => n.textContent),
      buttons: all.filter((n) => n.tag === "button").map((n) => n.textContent),
      fields: all.filter((n) => n.className === "detail-field").map((n) => n.textContent),
      headings: all.filter((n) => n.className === "detail-heading").map((n) => n.textContent),
    };
  };
  const scenarios = {
    async withDetails() {
      alertsReply = { alerts: [analysisRow()], truncated: false };
      detailsReply = () => ({ status: 200, body: { details: [diagnosis, advice, script] } });
      const main = newMain(); await renderAlerts(main);
      out.requested = readsOf()[0];
      out.callsBeforeOpen = detailReadsOf().length;
      const d = main.all("details")[0];
      d.open = true; d.fire("toggle");
      out.loadingWhileFetching = walk(d).some((n) => n.className && String(n.className).includes("loading"));
      await tick();
      Object.assign(out, shape(d));
      out.detailRequest = detailReadsOf()[0];
      const copyBtn = walk(d).find((n) => n.tag === "button");
      if (copyBtn) { copyBtn.fire("click"); await tick(); }
      out.copied = copied.slice();
      out.buttonAfter = copyBtn ? copyBtn.textContent : null;
      /* Closing and re-opening the same row, then a fresh render of the same page (the poll rebuild), ask nothing more. */
      d.open = false; d.fire("toggle"); d.open = true; d.fire("toggle"); await tick();
      const again = newMain(); await renderAlerts(again);
      const d2 = await open(again);
      out.callsAfterReopenAndRerender = detailReadsOf().length;
      out.rerenderPres = shape(d2).pres;
    },
    async withoutDetails() {
      alertsReply = { alerts: [analysisRow({ metric_name: "Analysis: other [bbbb]", server_id: 2 })], truncated: false };
      detailsReply = () => ({ status: 200, body: { details: [] } });
      const main = newMain(); await renderAlerts(main);
      const d = await open(main);
      const s = shape(d);
      out.calls = detailReadsOf().length;
      out.paragraphs = s.paragraphs.length; out.pres = s.pres.length; out.buttons = s.buttons.length;
      out.fields = s.fields; out.headings = s.headings;
    },
    async engineAlert() {
      alertsReply = { alerts: [row(1, { detail_text: "Diagnosis\n  Story: x\n  Severity: 1.20" })], truncated: false };
      const main = newMain(); await renderAlerts(main);
      const d = await open(main);
      const s = shape(d);
      out.calls = detailReadsOf().length;
      out.pres = s.pres.length; out.fields = s.fields; out.headings = s.headings;
    },
    /* #7084 part 4: the page keeps no list of attachable metrics. Any non-Analysis row asks once on open, and the findings the
       reply carries in attached_findings are listed; the reply with none (or a failed read) leaves the list off. */
    async attachedFindings() {
      alertsReply = { alerts: [row(1, { metric_name: "Some Future Engine Alert", server_id: 6, detail_text: "It is high.\n  Total CPU: 97%" })], truncated: false };
      detailsReply = () => ({ status: 200, body: { details: [], attached_findings: [
        { alert_time: new Date(T0 - 30000).toISOString(), metric_name: "Analysis: wait_profile [aaaa]", routing_reason: "attached to High CPU fired 11:59" },
      ] } });
      const main = newMain(); await renderAlerts(main);
      const d = await open(main);
      const s = shape(d);
      out.calls = detailReadsOf().length;
      out.request = detailReadsOf()[0];
      out.fields = s.fields;
    },
    /* #7646: a state_only row's stored 0 reads as a dash in the Value and Threshold cells, a nonzero value on such a row and a 0 on a
       measured row stay numbers. */
    async stateOnlyValue() {
      alertsReply = { alerts: [
        row(0, { metric_name: "Database State", current_value: 0, threshold_value: 0, state_only: true }),
        row(1, { metric_name: "Agent Not Running", current_value: 3, threshold_value: 0, state_only: true }),
        row(2, { metric_name: "High CPU", current_value: 0, threshold_value: 0, state_only: false }),
      ], truncated: false };
      const main = newMain(); await renderAlerts(main);
      out.cells = {};
      const heads = main.all("th").map((th) => th.textContent);
      const at = (label) => heads.indexOf(label);
      for (const tr of bodyRows(main)) {
        out.cells[tr.children[at("Alert Type")].textContent] = [tr.children[at("Value")].textContent, tr.children[at("Threshold")].textContent];
      }
      /* #7646: the CSV export writes the same dash for a state-only zero, and the raw stored number on every other row. */
      main.all("button").find((b) => b.textContent === "Export CSV").fire("click");
      const csv = (await downloads[downloads.length - 1].text()).replace(/^﻿/, "");
      const lines = csv.split("\r\n");
      const csvHeads = lines[0].split(",");
      out.csv = {};
      for (const line of lines.slice(1)) {
        const f = line.split(",");
        out.csv[f[csvHeads.indexOf("Alert Type")]] = [f[csvHeads.indexOf("Value")], f[csvHeads.indexOf("Threshold")]];
      }
    },
    async failedFetch() {
      alertsReply = { alerts: [analysisRow({ server_id: 3 })], truncated: false };
      detailsReply = () => ({ status: 500, body: { error: "read failed" } });
      const main = newMain(); await renderAlerts(main);
      const d = await open(main);
      const s = shape(d);
      out.calls = detailReadsOf().length;
      out.pres = s.pres.length; out.buttons = s.buttons.length; out.fields = s.fields; out.headings = s.headings;
    },
    async hostile() {
      const evil = "<img src=x onerror=alert(1)>";
      alertsReply = { alerts: [analysisRow({ server_id: 4, detail_text: "x" })], truncated: false };
      detailsReply = () => ({ status: 200, body: { details: [
        { heading: evil, fields: [{ label: "<b>label</b>", value: "<script>alert(2)</script>" }], is_code_block: false, body: "<svg onload=alert(3)> prose" },
        { heading: "Fix", fields: [], is_code_block: true, body: "<script>alert(1)</script>" },
      ] } });
      const main = newMain(); await renderAlerts(main);
      const d = await open(main);
      const all = walk(d);
      out.pre = all.filter((n) => n.tag === "pre").map((n) => n.textContent);
      out.headings = all.filter((n) => n.className === "detail-heading").map((n) => n.textContent);
      out.fields = all.filter((n) => n.className === "detail-field").map((n) => n.textContent);
      out.paragraphs = all.filter((n) => n.tag === "p").map((n) => n.textContent);
      out.imgs = all.filter((n) => ["img", "script", "svg", "b"].includes(n.tag)).length;
    },
    /* #5825: a resolution row (no detail_text; get_alert_history's three resolution fields set) next to a fire row
       (the three null). Each row's disclosure is opened; its summary and labelled fields are reported by metric. */
    async resolution() {
      const sentAt = new Date(T0 - 90000).toISOString();
      alertsReply = { alerts: [
        row(0, { metric_name: "CPU Resolved", server_id: 5, notification_type: "webhook", detail_text: null,
          resolution_sent_at: sentAt, resolution_channels: "Slack,Email", resolution_outcome: "sent" }),
        row(2, { metric_name: "High CPU", server_id: 5, notification_type: "webhook",
          detail_text: "CPU is high.\n  Database: Sales\n  Total CPU: 97%",
          resolution_sent_at: null, resolution_channels: null, resolution_outcome: null }),
      ], truncated: false };
      const main = newMain(); await renderAlerts(main);
      out.rows = {};
      for (const tr of bodyRows(main)) {
        const d = tr.all("details")[0];
        if (!d) continue;
        d.open = true; d.fire("toggle"); await tick();
        const metric = tr.children.map((c) => c.textContent).find((t) => t === "CPU Resolved" || t === "High CPU");
        out.rows[metric] = {
          summary: d.all("summary")[0].textContent,
          fields: shape(d).fields,
        };
      }
      out.expectedSent = new Date(sentAt).toLocaleString();
    },
  };
  await scenarios[scenario]();
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
