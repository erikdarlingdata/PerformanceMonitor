/* Runs the shipped SQL Server Collection Health tab (wwwroot/js/pages/server-tabs.js) against a scripted /api/read
   answer (#5227): clicking a collector row re-requests get_collection_log for that collector over 168 hours, the pick
   survives a rebuild of the tab, and the chip clears it. Prints one line of JSON.
       node web-collector-run-history-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.handlers = {};
    this.style = {};
    this.className = "";
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get tagName() {
    return this.tag.toUpperCase();
  }
  closest(selector) {
    return this.tag === "button" && selector.includes("button") ? this : null;
  }
  get firstChild() {
    return this.children[0] || null;
  }
  contains(n) {
    return n === this || this.children.some((c) => c.contains(n));
  }
  appendChild(child) {
    this.children.push(child);
    return child;
  }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    return child;
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener(t, fn) {
    (this.handlers[t] = this.handlers[t] || []).push(fn);
  }
  set textContent(value) {
    this.children = [];
    this.text = String(value);
  }
  get textContent() {
    return (this.text || "") + this.children.map((c) => c.textContent).join("");
  }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
};

const fetches = [];
const healthBody = { collectors: [{ collector: "wait_stats", status: "HEALTHY", total_runs: 5 }, { collector: "query_store", status: "HEALTHY", total_runs: 7 }], sweep_pressure: {} };
const healthHangs = false;
const logSignals = [];
/* While true a Collection Log read stays in flight until its signal aborts it (then it rejects with an AbortError, as a real
   fetch does). A read that finished by itself can no longer be aborted, so only an in-flight read shows that a newer pick
   cancels the older one (the shared in-flight reads of util.js cancel the request when the last waiter is gone). */
let holdLogReads = false;
let serveRuns = false;
const STORED_RUNS = [
  { collection_time: "2026-11-01T10:00:00", collector: "wait_stats", status: "SUCCESS", duration_ms: 5, rows_collected: 3 },
  { collection_time: "2026-11-01T09:59:00", collector: "query_store", status: "SUCCESS", duration_ms: 7, rows_collected: 4 },
  { collection_time: "2026-11-01T09:00:00", collector: "query_store", status: "ERROR", duration_ms: 9, rows_collected: 0, error_message: "login failed" },
  { collection_time: "2026-11-01T08:00:00", collector: "wait_stats", status: "SKIPPED", duration_ms: 0, rows_collected: 0 },
];
globalThis.fetch = async (url, opts) => {
  const u = new URL(String(url), "http://viewer.test");
  fetches.push(u.pathname.replace("/api/read/", "") + "?" + u.searchParams.toString());
  if (u.pathname.endsWith("/get_collection_log") && opts && opts.signal) logSignals.push({ collector: u.searchParams.get("collector_name"), signal: opts.signal });
  if (holdLogReads && u.pathname.endsWith("/get_collection_log") && opts && opts.signal) {
    return new Promise((_, reject) => opts.signal.addEventListener("abort", () => reject(Object.assign(new Error("The operation was aborted."), { name: "AbortError" })), { once: true }));
  }
  if (healthHangs && u.pathname.endsWith("/get_collection_health")) return new Promise(() => {});
  /* #7416 item 28: the log read answers like the real one. A status argument filters the stored runs BEFORE the cap, so the scripted answer
     holds only the runs of that status; without it, every run. A page that filtered afterward would send no argument and get the mixed list. */
  const body = u.pathname.endsWith("/get_collection_health")
    ? healthBody
    : serveRuns && u.pathname.endsWith("/get_collection_log")
    ? { runs: STORED_RUNS.filter((x) => !u.searchParams.get("status") || x.status === u.searchParams.get("status")) }
    : {};
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "collector-run-history-"));
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; charts.js is replaced by the
     stub below, which is written AFTER the copy. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport const CATEGORICAL_COLORS = [];\nexport function normalizeColor(c) { return c; }\n' +
      'export function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const tabs = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs.js")).href);
  const collect = (node, pred, out = []) => {
    if (pred(node)) out.push(node);
    node.children.forEach((c) => collect(c, pred, out));
    return out;
  };
  const settle = () => new Promise((r) => setTimeout(r, 50));
  const logReads = () => fetches.filter((f) => f.startsWith("get_collection_log?")).map((f) => Object.fromEntries(new URL("http://x/?" + f.split("?")[1]).searchParams));
  const tab = tabs.SERVER_TABS.find((t) => t.id === "health");
  const build = async () => {
    fetches.length = 0;
    const panels = tab.build("srv-a", { hours: 24, label: "24h" }).flat();
    await settle();
    return panels;
  };
  const row = (panels, name) => collect({ tag: "root", children: panels }, (n) => n.tag === "tr" && n.textContent.startsWith(name))[0];
  const chips = (panels) => collect({ tag: "root", children: panels }, (n) => n.tag === "button" && n.textContent.includes("\u00d7"));

  const panels = await build();
  const before = logReads();
  const r = row(panels, "query_store");
  const clickable = !!r && r.style.cursor === "pointer" && !!r.getAttribute("title");
  fetches.length = 0;
  for (const h of (r && r.handlers.click) || []) h({});
  await settle();
  const afterClick = logReads();
  const chipAfterClick = chips(panels).map((c) => c.textContent);
  // a second pick aborts the first read; the new one stays live
  const other = row(panels, "wait_stats");
  logSignals.length = 0;
  holdLogReads = true;
  globalThis.window = { getSelection: () => ({ isCollapsed: true, toString: () => "" }) };
  for (const h of (r && r.handlers.click) || []) h({ type: "click" });
  await settle();
  for (const h of (other && other.handlers.click) || []) h({ type: "click" });
  await settle();
  const pickSignals = logSignals.map((x) => ({ collector: x.collector, aborted: x.signal.aborted }));
  holdLogReads = false;
  // a click that ends a text selection inside the row picks nothing
  logSignals.length = 0;
  globalThis.window = { getSelection: () => ({ isCollapsed: false, anchorNode: r, toString: () => "query" }) };
  for (const h of (r && r.handlers.click) || []) h({ type: "click" });
  await settle();
  const selectionReads = logSignals.length;
  // Enter on the row's button is a click with detail 0, which bubbles to the row
  globalThis.window = { getSelection: () => ({ isCollapsed: true, toString: () => "" }) };
  const buttons = collect(r, (n) => n.tag === "button");
  const press = (from, detail) => {
    const e = { type: "click", detail, target: from };
    for (const at of [from, from === r ? null : r]) for (const h of (at && at.handlers.click) || []) h(e);
  };
  if (buttons[0]) press(buttons[0], 0);
  await settle();
  const enterPick = logSignals.map((x) => x.collector);
  const rowShape = { role: r.getAttribute("role"), tabindex: r.getAttribute("tabindex"), buttons: buttons.map((b) => [b.getAttribute("type"), b.textContent]) };
  // a click on another button inside the row is that button's own
  logSignals.length = 0;
  const nested = new FakeNode("button", "Run now");
  r.children[1].appendChild(nested);
  press(nested, 1);
  await settle();
  const nestedReads = logSignals.length;
  const chipStyle = chips(panels).map((c) => [c.style.gridColumn, c.style.justifySelf, c.className]);
  // a rebuild (the 60 s poll) keeps the pick
  const rebuilt = await build();
  const afterRebuild = logReads();
  // the chip clears it
  const rebuildChips = chips(rebuilt).length;
  const chip = chips(rebuilt)[0];
  fetches.length = 0;
  for (const h of (chip && chip.handlers.click) || []) h({});
  await settle();
  const afterClear = logReads();
  /* #7416 item 28: the status bar above the log. "Failures" re-reads the log with status=ERROR (the read's own argument, so the filter applies before
     the 200-row cap), the select reaches any other status, the pick survives a rebuild of the tab, and "All runs" clears it. */
  serveRuns = true;
  const statusPanels = await build();
  const statusControls = (ps) => {
    const root = { tag: "root", children: ps };
    return {
      all: collect(root, (n) => n.tag === "button" && n.textContent === "All runs")[0],
      failures: collect(root, (n) => n.tag === "button" && n.textContent === "Failures")[0],
      select: collect(root, (n) => n.tag === "select")[0],
    };
  };
  const logStatuses = (ps) => collect({ tag: "root", children: ps }, (n) => n.tag === "td").map((n) => n.textContent).filter((t) => /^(SUCCESS|ERROR|SKIPPED)$/.test(t));
  const clickAndRead = async (btn) => { fetches.length = 0; for (const h of (btn && btn.handlers.click) || []) h({ type: "click" }); await settle(); return logReads(); };
  const unfiltered = { reads: logReads(), shown: logStatuses(statusPanels) };
  const failuresReads = await clickAndRead(statusControls(statusPanels).failures);
  const failuresShown = logStatuses(statusPanels);
  const failuresPressed = statusControls(statusPanels).failures?.getAttribute("aria-pressed") ?? null;
  const rebuiltStatus = await build();
  const afterStatusRebuild = logReads();
  const picker = statusControls(rebuiltStatus).select;
  fetches.length = 0;
  if (picker) picker.value = "SKIPPED";
  for (const h of (picker && picker.handlers.change) || []) h({});
  await settle();
  const selectReads = logReads();
  const selectShown = logStatuses(rebuiltStatus);
  const allReads = await clickAndRead(statusControls(rebuiltStatus).all);
  const allShown = logStatuses(rebuiltStatus);
  serveRuns = false;
  const statusFlow = {
    options: (picker ? picker.children : []).map((o) => o.attrs.value ?? null),
    unfiltered, failuresReads, failuresShown, failuresPressed, afterStatusRebuild, selectReads, selectShown, allReads, allShown,
  };
  console.log(JSON.stringify({ statusFlow, before, clickable, afterClick, chipAfterClick, afterRebuild, rebuildChips, afterClear, pickSignals, selectionReads, enterPick, rowShape, nestedReads, chipStyle }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
