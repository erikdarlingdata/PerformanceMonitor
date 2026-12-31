/* Runs the web viewer's Blocking tab "Deadlock Graphs" and "Blocked Process Reports" panels (server-tabs.js with util.js,
   panels.js, charts.js and grid-tools.js) against scripted get_deadlock_detail and get_blocked_process_xml answers, clicks a
   row's Save XML button, and prints the headers it drew and the downloads it made (Blob type, text, file name) as one line
   of JSON. WebBlockingSaveXmlBehaviourTests starts it as
       node web-blocking-save-xml-harness.mjs <path to wwwroot/js> <scenario>
   The DOM and fetch are stand-ins; everything else is the shipped code. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { workerData } from "node:worker_threads";
import { turns } from "./harness-wait.mjs";

const [jsDir, scenario] = process.argv.slice(-2);

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.listeners = {};
    this.open = false;
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() {
    return this.children[0] || null;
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
    if (name === "open") this.open = true;
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener(type, listener) {
    (this.listeners[type] = this.listeners[type] || []).push(listener);
  }
  getBoundingClientRect() {
    return { left: 0, top: 0, width: 1000, height: 320 };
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
const downloads = [];
let lastBlob = null;
globalThis.URL.createObjectURL = (blob) => {
  lastBlob = blob;
  return "blob:test";
};
globalThis.URL.revokeObjectURL = () => {};
globalThis.document = {
  body: new FakeNode("body"),
  createElement: (tag) => {
    const n = new FakeNode(tag);
    if (tag === "a") n.click = () => downloads.push({ name: n.download, blob: lastBlob });
    return n;
  },
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
};

const fetches = [];
let answer = () => ({ status: 200, body: {} });
globalThis.fetch = async (url) => {
  fetches.push(String(url));
  const reply = answer(new URL(String(url), "http://viewer.test"));
  const raw = reply.body === undefined ? "" : JSON.stringify(reply.body);
  return { status: reply.status, ok: reply.status >= 200 && reply.status < 300, text: async () => raw };
};

const rejections = [];
process.on("unhandledRejection", (e) => rejections.push(String(e && e.stack ? e.stack : e)));

/* A download revokes its blob URL 10 seconds later. That timer must not keep the finished script alive. */
const realSetTimeout = globalThis.setTimeout;
globalThis.setTimeout = (fn, ms, ...rest) => {
  const t = realSetTimeout(fn, ms, ...rest);
  if (ms >= 10000) t.unref();
  return t;
};

/* run-scenarios.mjs --serve hands every scenario of this harness one shared copy of the js folder. Run alone, the harness makes its own. */
const shared = workerData?.jsCopy;
const scratch = shared ?? fs.mkdtempSync(path.join(os.tmpdir(), "blocking-save-xml-"));
let modules;
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert. */
  if (!shared) {
    fs.cpSync(jsDir, scratch, { recursive: true });
    fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  }
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  modules = { util: await load("util.js"), tabs: await load(path.join("pages", "server-tabs.js")) };
} finally {
  if (!shared) fs.rmSync(scratch, { recursive: true, force: true });
}

const data = (body) => ({ status: 200, body });
const tool = (url) => url.pathname.replace("/api/read/", "");

const deadlock = (over) => ({
  collection_time: "2026-07-01T10:00:06.0000000",
  deadlock_time: "2026-07-01T10:00:05.0000000",
  victim_process_id: "process1",
  dedup_key: "k1",
  processes: [],
  processes_truncated: 0,
  deadlock_graph_xml: "<deadlock-list><deadlock/></deadlock-list>",
  deadlock_graph_xml_truncated: false,
  ...over,
});
const report = { event_time: "2026-07-01T11:02:03.0000000", database_name: "AppDb", blocked_spid: 55, blocking_spid: 60, wait_time_ms: 900, blocked_process_report_xml: "<blocked-process-report/>" };

const all = (node, tag, found = []) => {
  if (!node || typeof node !== "object") return found;
  if (node.tag === tag) found.push(node);
  node.children.forEach((c) => all(c, tag, found));
  return found;
};

async function buildPanels(deadlocks, reports, bprExtra = {}, bprAnswer = null) {
  answer = (url) => {
    const t = tool(url);
    if (t === "get_deadlock_detail") return data({ server: "SRV1", deadlocks });
    if (t === "get_blocked_process_xml") return bprAnswer ? bprAnswer(url) : data({ server: "SRV1", reports, ...bprExtra });
    return data({});
  };
  const tab = modules.tabs.SERVER_TABS.find((t) => t.id === "blocking");
  const root = new FakeNode("main");
  modules.util.mount(root, tab.build("SRV1", { hours: 24, label: "last 24 hours" }).filter((n) => n && typeof n === "object"));
  await turns(200);
  /* A time strip can carry the same heading as a grid below it. */
  const isStrip = (n) => all(n, "div").some((d) => (d.attrs.class || d.className || "").split(" ").includes("slicer-panel"));
  const find = (title) => root.children.find((n) => n.textContent.startsWith(title) && !isStrip(n)) || null;
  return { deadlockPanel: find("Deadlock Graphs"), bprPanel: find("Blocked Process Reports") };
}

const saveButtons = (panel) => all(panel, "button").filter((b) => b.textContent === "Save XML");
const headers = (panel) => all(panel, "th").map((th) => th.textContent);
async function describeDownload(d) {
  return { name: d.name, type: d.blob.type, text: await d.blob.text() };
}

const out = { rejections };
if (scenario === "save") {
  const { deadlockPanel, bprPanel } = await buildPanels([deadlock()], [report]);
  out.bprHeaders = headers(bprPanel);
  out.deadlockHeaders = headers(deadlockPanel);
  const bpr = saveButtons(bprPanel)[0];
  const dl = saveButtons(deadlockPanel)[0];
  out.bprDisabledBefore = !!bpr.disabled;
  bpr.listeners.click[0]();
  dl.listeners.click[0]();
  out.downloads = await Promise.all(downloads.map(describeDownload));
  out.fetches = fetches.filter((f) => f.includes("get_blocked_process_xml") || f.includes("get_deadlock_detail")).length;
} else if (scenario === "truncated") {
  const { deadlockPanel } = await buildPanels([deadlock({ deadlock_graph_xml_truncated: true, deadlock_graph_xml: "<deadlock-list><dead" })], [report]);
  const dl = saveButtons(deadlockPanel)[0];
  out.disabled = !!dl.disabled;
  out.title = dl.getAttribute("title");
  out.hasClick = !!(dl.listeners.click && dl.listeners.click.length);
  out.downloads = downloads.length;
} else if (scenario === "withheld") {
  const marker = "-- statement text withheld (#4348)";
  const { deadlockPanel, bprPanel } = await buildPanels([deadlock({ deadlock_graph_xml: marker })], [{ ...report, blocked_process_report_xml: marker }]);
  const seen = (panel) => ({ opens: all(panel, "pre").length, showsMarker: panel.textContent.includes(marker), saysWithheld: all(panel, "td").some((td) => /withheld/i.test(td.textContent)) });
  out.report = seen(bprPanel);
  out.graph = seen(deadlockPanel);
} else if (scenario === "noxml") {
  const { bprPanel } = await buildPanels([deadlock()], [{ ...report, blocked_process_report_xml: null }]);
  const b = saveButtons(bprPanel)[0];
  out.disabled = !!b.disabled;
  out.hasClick = !!(b.listeners.click && b.listeners.click.length);
} else if (scenario === "leftout" || scenario === "sametime" || scenario === "nomatch" || scenario === "leftagain") {
  /* #7545: the read folded a report it left out for size into the grid: a row with no XML, a Load XML button, and the note why.
     sametime: another report shares the row's event_time and the stub answers with it FIRST (both fit, so the read has nothing to fold and the reply is raw);
     nomatch: only that other report comes back (the row's own is gone, raw reply);
     leftagain: the row's own report is left out again, so the reply is the FOLD's output, which is what the page gets in production: the other
     report with its XML plus the row's own, present with xml_left_out true and no XML, and no left_out_reports key (the fold removes it). */
  const leftOut = { event_time: "2026-07-01T10:40:00.0000000", server: "SRV1", database_name: "AppDb", blocked_spid: 71, blocking_spid: 72, wait_time_ms: 500, blocked_process_report_xml: null, xml_left_out: true };
  const loaded = { ...leftOut, blocked_process_report_xml: "<loaded-report/>", xml_left_out: undefined };
  const other = { ...loaded, blocked_spid: 70, blocked_process_report_xml: "<other-report/>" };
  const left_out_note = "1 of the 2 newest reports have no XML here, because one reply holds about 32 KB.";
  const alone = scenario === "sametime" ? [other, loaded] : scenario === "nomatch" ? [other] : scenario === "leftagain" ? [other, leftOut] : [loaded];
  const { bprPanel } = await buildPanels([deadlock()], [report, leftOut], { left_out_note }, (url) => {
    return url.searchParams.has("as_of") ? data({ server: "SRV1", reports: alone }) : data({ server: "SRV1", reports: [report, leftOut], left_out_note });
  });
  out.rows = all(bprPanel, "tbody").flatMap((tb) => tb.children).length;
  out.noteShown = bprPanel.textContent.includes(left_out_note);
  const load = all(bprPanel, "button").filter((b) => b.textContent === "Load XML");
  out.loadButtons = load.length;
  const before = fetches.length;
  await load[0].listeners.click[0]();
  await turns(50);
  const fetched = fetches.slice(before).filter((f) => f.includes("get_blocked_process_xml"));
  out.loadFetches = fetched.length;
  out.loadUrl = fetched[0] || "";
  out.reportShown = bprPanel.textContent.includes("XML capture (");
  out.otherShown = bprPanel.textContent.includes("other-report");
  out.loadButtonsAfter = all(bprPanel, "button").filter((b) => b.textContent === "Load XML").length;
  out.errorShown = bprPanel.textContent.includes("could not be read");
  out.shareTimeShown = bprPanel.textContent.includes("other reports share its time");
  out.tryAgainShown = bprPanel.textContent.includes("Try again");
  const save = saveButtons(bprPanel);
  out.saveButtons = save.length;
  for (const b of save) if (b.listeners.click) await b.listeners.click[b.listeners.click.length - 1]();
  out.downloads = await Promise.all(downloads.map(describeDownload));
} else {
  throw new Error("unknown scenario " + scenario);
}
console.log(JSON.stringify(out));
