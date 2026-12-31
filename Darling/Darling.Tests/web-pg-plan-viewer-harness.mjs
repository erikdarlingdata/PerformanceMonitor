/* #5229: runs the shipped PostgreSQL plan viewer (wwwroot/js/pages/pg-plan-viewer.js with util.js and grid-tools.js) on a small
   fake DOM and prints what a scenario did as one line of JSON. PgPlanViewerBehaviourTests starts it as
       node web-pg-plan-viewer-harness.mjs <path to the js folder> <scenario>
   Only the DOM, the clipboard and the download plumbing are stand-ins; fetch is a counter that must stay at 0. */
import { pathToFileURL } from "node:url";
import { letLongTimersGo } from "./harness-wait.mjs";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; this.style = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  click() { for (const fn of this.listeners.click || []) fn({ preventDefault() {}, target: this }); }
  all(pred, acc = []) { if (pred(this)) acc.push(this); for (const c of this.children) c.all && c.all(pred, acc); return acc; }
  byText(t) { return this.all((n) => n.tag === "button" && n.textContent === t)[0] || null; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
const body = new FakeNode("body");
const downloads = [];
globalThis.document = { body, createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
URL.createObjectURL = (blob) => { downloads.push({ blob }); return "blob:fake"; };
URL.revokeObjectURL = () => {};
letLongTimersGo();
const origAppend = body.appendChild.bind(body);
body.appendChild = (a) => { if (a.tag === "a") a.click = () => { downloads[downloads.length - 1].name = a.download; }; return origAppend(a); };
const clip = [];
Object.defineProperty(globalThis, "navigator", { value: { clipboard: { writeText: async (t) => { clip.push(t); } } }, configurable: true, writable: true });
globalThis.location = { hash: "#/server/a/queries" };
const fetches = [];
globalThis.fetch = async (url) => { fetches.push(String(url)); throw new Error("no fetch expected"); };

/* ResizeObserver stand-in that counts the observers still connected (plan-row.js: a closed panel must leave none). */
const observers = [];
globalThis.ResizeObserver = class { constructor() { this.live = true; observers.push(this); } observe() {} disconnect() { this.live = false; } };
const liveObservers = () => observers.filter((o) => o.live).length;

const root = process.argv[2];
const viewer = await import(pathToFileURL(root + "/pages/pg-plan-viewer.js").href);
const flush = () => new Promise((r) => setTimeout(r, 5));
const out = {};
const plan = { "Query Identifier": -8126435036642491494, Plan: { "Node Type": "Seq Scan", "Relation Name": "orders", Filter: "(note = '<script>alert(1)</script>')", "Total Cost": 12.5, "Plan Rows": 40 }, "Execution Time": 10.25 };
const row = { queryid: "-8126435036642491494", plan_hash: "ABC123", plan };
const badRow = { queryid: "q/1 x", plan_hash: "h<1>", plan };
const stringRow = { queryid: "7", plan_hash: "S1", plan: '{"Plan": {"Node Ty' };
const noPlanRow = { queryid: "8", plan_hash: "N1", plan: null };
const pre = (cell) => cell.all((n) => n.tag === "pre")[0] || null;
const open = (cell) => cell.all((n) => n.className === "plan-panel").length > 0;
const treeRows = (cell) => cell.all((n) => n.tag === "tr" && n.className.startsWith("plan-tree-row"));
const showJson = (cell) => cell.byText("JSON text").click();
/* #12275: an actual-figures plan (Gather -> Seq Scan, the second child never ran) to draw. */
const timed = { Plan: { "Node Type": "Gather", "Workers Launched": 2, "Total Cost": 90, "Plan Rows": 100, "Actual Rows": 100, "Actual Loops": 1, "Actual Total Time": 100,
  Plans: [{ "Node Type": "Seq Scan", "Relation Name": "<b>big</b>", Alias: "b", "Total Cost": 80, "Plan Rows": 5, "Actual Rows": 100, "Actual Loops": 3, "Actual Total Time": 60, "Shared Hit Blocks": 7 }] } };
const estimateOnly = { Plan: { "Node Type": "Limit", "Total Cost": 20, "Plan Rows": 10, Plans: [{ "Node Type": "Seq Scan", "Relation Name": "t", "Total Cost": 15, "Plan Rows": 1000 }] } };

const scenarios = {
  async open() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", row);
    out.buttonBefore = cell.byText("Plan") !== null;
    out.planButtonClass = cell.byText("Plan").className;
    out.preBefore = pre(cell) !== null;
    cell.byText("Plan").click();
    out.preOnOpen = pre(cell) !== null;
    showJson(cell);
    out.text = pre(cell).textContent;
    out.hasCopy = cell.byText("Copy") !== null;
    out.hasDownload = cell.byText("Download .json") !== null;
    out.copyButtonClass = cell.byText("Copy").className;
    out.downloadButtonClass = cell.byText("Download .json").className;
    out.expanded = cell.byText("Hide plan").attrs["aria-expanded"];
    out.fetches = fetches.length;
    out.openClass = cell.className;
    out.hasSpacer = cell.all((n) => n.className === "plan-spacer").length === 1;
    out.observersOpen = liveObservers();
    cell.byText("Hide plan").click();
    out.observersClosed = liveObservers();
    out.preAfterHide = pre(cell) !== null;
    out.closedClass = cell.className;
  },
  async textOnly() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", row);
    cell.byText("Plan").click();
    showJson(cell);
    const p = pre(cell);
    out.preChildElements = p.children.filter((c) => c.tag !== "#text").length;
    out.scriptNodes = cell.all((n) => n.tag === "script").length;
    out.text = p.textContent;
  },
  async download() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", badRow);
    cell.byText("Plan").click();
    showJson(cell);
    cell.byText("Download .json").click();
    out.name = downloads[0] && downloads[0].name;
    out.type = downloads[0] && downloads[0].blob.type;
    out.body = downloads[0] && await downloads[0].blob.text();
    out.shown = pre(cell).textContent;
    out.fileName = viewer.pgPlanFileName(row);
    out.missing = viewer.pgPlanFileName({});
  },
  async copy() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", row);
    cell.byText("Plan").click();
    showJson(cell);
    cell.byText("Copy").click();
    await flush();
    out.clip = clip[0];
    out.shown = pre(cell).textContent;
  },
  async unparsed() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", stringRow);
    cell.byText("Plan").click();
    out.notice = cell.all((n) => n.className === "strip notice").map((n) => n.textContent)[0] || null;
    const dl = cell.byText("Download .json");
    out.downloadDisabled = dl.disabled === true && "disabled" in dl.attrs;
    dl.click();
    out.downloads = downloads.length;
    out.copyEnabled = cell.byText("Copy").disabled !== true;
    out.shown = pre(cell).textContent;
  },
  async summary() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", row);
    cell.byText("Plan").click();
    out.text = cell.all((n) => n.className === "plan-summary").map((n) => n.textContent)[0] || "";
    out.caveat = cell.textContent.includes("Query ID is exact in the grid");
    const plain = viewer.pgPlanCell("srv-a", { queryid: "1", plan_hash: "P", plan: { Plan: { "Node Type": "Result" } } });
    plain.byText("Plan").click();
    out.plainCaveat = plain.textContent.includes("Query ID is exact in the grid");
    out.expectedCost = (12.5).toLocaleString(undefined, { maximumFractionDigits: 2 });
    out.expectedRows = (40).toLocaleString(undefined, { maximumFractionDigits: 2 });
    out.plainSummary = viewer.pgPlanSummary({ Plan: { "Node Type": "Result" } }).length;
  },
  async noPlan() {
    const a = viewer.pgPlanCell("srv-a", noPlanRow);
    const b = viewer.pgPlanCell("srv-a", { queryid: "9", plan_hash: "E", plan: "" });
    out.text = a.textContent;
    out.emptyText = b.textContent;
    out.hasButton = a.all && a.all((n) => n.tag === "button").length > 0;
  },
  async rebuild() {
    viewer.resetPgPlanViewer();
    viewer.pgPlanCell("srv-a", row).byText("Plan").click();
    const again = viewer.pgPlanCell("srv-a", row);
    out.sameOpen = open(again);
    out.otherOpen = open(viewer.pgPlanCell("srv-b", row));
    const otherHash = viewer.pgPlanCell("srv-a", { queryid: row.queryid, plan_hash: "ZZZ999", plan });
    out.otherHashOpen = open(otherHash);
    showJson(again);
    out.jsonKept = pre(viewer.pgPlanCell("srv-a", row)) !== null;
    out.jsonNotOnOther = pre(viewer.pgPlanCell("srv-a", { queryid: row.queryid, plan_hash: "ZZZ999", plan })) === null;
    out.keys = viewer.openPgPlanKeys();
  },
  async tree() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", { queryid: "1", plan_hash: "T1", plan: timed });
    cell.byText("Plan").click();
    out.preOnOpen = pre(cell) !== null;
    out.rows = treeRows(cell).length;
    out.hotRows = cell.all((n) => n.tag === "tr" && n.className === "plan-tree-row plan-tree-hot").map((n) => n.textContent);
    out.hotLine = cell.all((n) => n.className === "plan-tree-hot-line").map((n) => n.textContent)[0] || null;
    out.headers = cell.all((n) => n.tag === "th").map((n) => n.textContent);
    out.treePressed = cell.byText("Tree").attrs["aria-pressed"];
    out.hasCopy = cell.byText("Copy") !== null;
    out.hasDownload = cell.byText("Download .json") !== null;
    out.markup = cell.all((n) => n.tag === "b").length;
    out.nodeText = cell.all((n) => n.className === "plan-tree-node").map((n) => n.textContent);
    out.indent = cell.all((n) => n.className === "plan-tree-node").map((n) => n.attrs.style);
    showJson(cell);
    out.preAfterToggle = pre(cell) !== null;
    out.rowsAfterToggle = treeRows(cell).length;
    out.jsonPressed = cell.byText("JSON text").attrs["aria-pressed"];
    cell.byText("Tree").click();
    out.rowsBack = treeRows(cell).length;
    out.preBack = pre(cell) !== null;
  },
  async estimateOnly() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", { queryid: "2", plan_hash: "E1", plan: estimateOnly });
    cell.byText("Plan").click();
    out.rows = treeRows(cell).length;
    out.headers = cell.all((n) => n.tag === "th").map((n) => n.textContent);
    out.hot = cell.all((n) => n.className === "plan-tree-hot-line").length + cell.all((n) => n.className.includes("plan-tree-hot")).length;
    out.notices = cell.all((n) => n.className === "strip notice").map((n) => n.textContent);
  },
  async notATree() {
    viewer.resetPgPlanViewer();
    const cell = viewer.pgPlanCell("srv-a", { queryid: "3", plan_hash: "X1", plan: { Foo: 1 } });
    cell.byText("Plan").click();
    out.hasTreeButton = cell.byText("Tree") !== null;
    out.preOnOpen = pre(cell) !== null;
    const bad = viewer.pgPlanCell("srv-a", stringRow);
    bad.byText("Plan").click();
    out.badHasTreeButton = bad.byText("Tree") !== null;
    out.badRows = treeRows(bad).length;
  },
  async column() {
    const c = viewer.pgPlanColumn("s");
    out.key = c.key; out.label = c.label; out.csv = c.csv; out.sortable = c.sortable; out.hideWhenEmpty = c.hideWhenEmpty;
    out.filter = c.filter; out.copy = c.copy;
    out.rendered = c.render(row).byText("Plan") !== null;
  },
};

await scenarios[process.argv[3]]();
console.log(JSON.stringify(out));
