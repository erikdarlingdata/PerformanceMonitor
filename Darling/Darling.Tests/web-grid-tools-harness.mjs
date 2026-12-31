/* #4843: runs the shipped table renderer's Copy and CSV tools (wwwroot/js/panels.js with grid-tools.js) on a small fake DOM
   and prints what a scenario did as one line of JSON. GridToolsBehaviourTests starts it as
       node web-grid-tools-harness.mjs <path to the js folder> <scenario>
   Only the DOM is a stand-in; panels.js and util.js are the shipped modules. */
import { pathToFileURL } from "node:url";
import { letLongTimersGo } from "./harness-wait.mjs";

letLongTimersGo();

class FakeNode {
  constructor(tag) { this.style = {}; this.classList = { add: (c) => { this.className = (this.className + " " + c).trim(); }, remove: (c) => { this.className = this.className.split(" ").filter((x) => x !== c).join(" "); } }; this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; }
  get parentNode() { return this.parent; }
  closest(tag) { for (let n = this; n; n = n.parent) if (n.tag === tag) return n; return null; }
  click() { this.fire("click", { target: this }); }
  get tagName() { return this.tag.toUpperCase(); }
  insertBefore(c, before) { this.appendChild(c); if (before) { this.children.pop(); this.children.splice(this.children.indexOf(before), 0, c); } return c; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, ...e }); }
  find(tag) { for (const c of this.children) { if (c.tag === tag) return c; const f = c.find && c.find(tag); if (f) return f; } return null; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
const body = new FakeNode("body");
let downloads = [];
globalThis.document = { body, createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
const origCreate = URL.createObjectURL;
URL.createObjectURL = (blob) => { downloads.push({ blob }); return "blob:fake"; };
URL.revokeObjectURL = () => {};
const origAppend = body.appendChild.bind(body);
body.appendChild = (a) => { if (a.tag === "a") a.click = () => { downloads[downloads.length - 1].name = a.download; }; return origAppend(a); };
const setNav = (v) => Object.defineProperty(globalThis, "navigator", { value: v, configurable: true, writable: true });
globalThis.location = { hash: "#/server/a/queries" };

const root = process.argv[2];
const { VIZ } = await import(pathToFileURL(root + "/panels.js").href);
const tools = await import(pathToFileURL(root + "/grid-tools.js").href);

const cols = [
  { key: "name", label: "Name" },
  { key: "n", label: "N", format: "int" },
  { key: "t", label: "When", format: "time" },
  { key: "tags", label: "Tags" },
];
const rows = [
  { name: "b, \"quoted\"\nline", n: 1234567, t: "2026-01-02T03:04:05Z", tags: ["x"] },
  { name: "=SUM(A1)", n: 5, t: "2026-01-01T00:00:00Z", tags: ["y"] },
  { name: "naïve — 日本", n: -3, t: null, tags: [] },
  { name: "-cmd", n: 40, t: "2026-01-03T00:00:00Z", tags: [] },
];
const build = (desc = {}) => VIZ.table({ rows }, { rowsKey: "rows", columns: cols, title: "Slow Queries", ...desc });
const strip = (w) => w.children[0];
const btn = (w, label) => strip(w).children.find((c) => c.textContent === label);
const status = (w) => strip(w).children.find((c) => c.className === "grid-tools-status").textContent;
const tbodyOf = (w) => w.find("table").children[1];
const ths = (w) => w.find("table").find("thead").find("tr").children;
const out = {};
const csvOf = async () => { const d = downloads[downloads.length - 1]; out.fileName = d.name; return (await d.blob.text()).replace(/^\uFEFF/, ""); };
const flush = () => new Promise((r) => setTimeout(r, 0));

const scenarios = {
  async csv() {
    const w = build();
    btn(w, "Export CSV").click();
    out.csv = await csvOf();
    out.status = status(w);
  },
  async csvSorted() {
    const w = build();
    ths(w)[1].fire("click"); // N ascending: -3, 5, 40, 1234567
    btn(w, "Export CSV").click();
    out.csv = await csvOf();
    ths(w)[1].fire("click"); // descending
    btn(w, "Export CSV").click();
    out.csvDesc = await csvOf();
  },
  async copy() {
    const texts = [];
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    const w = build();
    ths(w)[1].fire("click"); // sorted ascending, so Copy all must follow it
    btn(w, "Copy cell").click(); await flush();
    out.beforePick = status(w);
    const tb = tbodyOf(w);
    tb.children[1].children[1].fire("click", { target: tb.children[1].children[1] }); // second row after sort: N = 5
    tb.fire("click", { target: tb.children[1].children[1] });
    btn(w, "Copy cell").click(); await flush();
    btn(w, "Copy row").click(); await flush();
    btn(w, "Copy all").click(); await flush();
    out.texts = texts;
    out.status = status(w);
  },
  async noClipboard() {
    setNav({});
    const w = build();
    const tb = tbodyOf(w);
    tb.fire("click", { target: tb.children[0].children[0] });
    btn(w, "Copy all").click(); await flush();
    out.all = status(w);
    btn(w, "Copy cell").click(); await flush();
    out.cell = status(w);
    setNav({ clipboard: { writeText: async () => { throw new Error("denied"); } } });
    btn(w, "Copy row").click(); await flush();
    out.denied = status(w);
  },
  async hook() {
    const seen = [];
    const w = build({ onRow: (row, tr) => { seen.push(row.n); tr.setAttribute("data-n", String(row.n)); }, rowClass: (row) => (row.n > 100 ? "hot" : null) });
    out.seen = seen;
    out.attrs = tbodyOf(w).children.map((tr) => tr.getAttribute("data-n"));
    out.classes = tbodyOf(w).children.map((tr) => tr.className);
    const s = build({ rowClass: "flag", tools: false });
    out.stringClass = tbodyOf(s).children.map((tr) => tr.className);
    out.noTools = s.tag; // the bare table-wrap, no strip
  },
  async pickableRows() {
    /* Row 1 names itself in a plain cell, in row 2 every cell holds a control, so its button stands alone. */
    const { el, makeRowPickable } = await import(pathToFileURL(root + "/util.js").href);
    const texts = [];
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    const prows = [{ id: 2, name: "beta", plain: true }, { id: 1, name: "alpha", plain: false }];
    const word = (key) => (r) => (r.plain ? el("span", { text: String(r[key]) }) : el("button", { type: "button", text: String(r[key]) }));
    const pcols = [{ key: "id", label: "Id", render: word("id") }, { key: "name", label: "Name", pin: true, render: word("name") }];
    const run = async (onRow) => {
      const w = VIZ.table({ rows: prows }, { rowsKey: "rows", columns: pcols, title: "Pick", id: onRow ? "pick" : "plain", onRow });
      btn(w, "Copy all").click(); await flush();
      ths(w)[1].fire("click");
      btn(w, "Copy all").click(); await flush();
      return w;
    };
    await run(undefined);
    const w = await run((row, tr, columns) => { tr.setAttribute("title", "Show " + row.name); makeRowPickable(tr, () => {}, columns); });
    out.plain = texts.slice(0, 2);
    out.pickable = texts.slice(2);
    const picks = (n) => (/(^| )row-pick( |$)/.test(n.className) ? [n] : n.children.flatMap(picks));
    out.picks = tbodyOf(w).children.map((tr) => picks(tr).map((b) => ({ cell: tr.children.indexOf(b.closest("td")), text: b.textContent, label: b.getAttribute("aria-label") ?? null })))
      .sort((a, b) => a[0].cell - b[0].cell);
  },
  async columnOptions() {
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    const texts = [];
    const drows = [{ id: "a", summary: "short…", full: "line one\nline two", link: "x" }, { id: "b", summary: "s2", full: "=cmd", link: "y" }];
    const dcols = [
      { key: "id", label: "Id" },
      { key: "summary", label: "Detail", copyValue: (r) => r.full },
      { key: "link", label: "Open", csv: false, render: (r) => document.createTextNode("Open " + r.link) },
    ];
    const w = VIZ.table({ rows: drows }, { rowsKey: "rows", columns: dcols, title: "Opts" });
    btn(w, "Export CSV").click();
    out.csv = await csvOf();
    const tb = tbodyOf(w);
    tb.fire("click", { target: tb.children[0].children[1] });
    btn(w, "Copy cell").click(); await flush();
    btn(w, "Copy row").click(); await flush();
    out.texts = texts;
  },
  async auditExport() {
    /* #7410: the Logging Settings Audit folds Unit and Source into the Value cell and the cost into the remedy cell. The shipped column list exports them anyway. */
    const { PG_LOGGING_AUDIT_COLUMNS } = await import(pathToFileURL(process.argv[2] + "/pages/server-tabs/pg-activity.js").href);
    const arows = [{ setting: "log_min_duration_statement", verdict: "partial", value: "250", unit: "ms", source: "configuration file", change_needs: "reload", unlocks: "slow statements", recommended: "250", cost_note: "Costs log volume on a busy server.", remedy: "ALTER SYSTEM SET log_min_duration_statement = 250;" }];
    const w = VIZ.table({ facets: arows }, { rowsKey: "facets", columns: PG_LOGGING_AUDIT_COLUMNS, title: "Logging Settings Audit" });
    btn(w, "Export CSV").click();
    out.csv = await csvOf();
    out.headerClasses = ths(w).map((th) => String(th.className));
    out.cellClasses = tbodyOf(w).children[0].children.map((td) => String(td.className));
    out.labels = PG_LOGGING_AUDIT_COLUMNS.map((c) => c.label);
  },
  async schedulerExport() {
    const { SCHEDULER_ISSUE_COLUMNS } = await import(pathToFileURL(process.argv[2] + "/pages/server-tabs/sql-events.js").href);
    const at = "2026-01-02T03:04:05Z";
    const srows = [{ event_time: at, problem: "deadlocked schedulers", opcode: "Begin" }, { event_time: at, problem: "deadlocked schedulers", opcode: "End" }];
    const w = VIZ.table({ rows: srows }, { rowsKey: "rows", columns: SCHEDULER_ISSUE_COLUMNS, title: "Scheduler Issues" });
    btn(w, "Export CSV").click();
    out.csv = await csvOf();
  },
  async statementCells() {
    /* #13252: shipped columns whose cell opens to the text it starts with. */
    const js = (p) => import(pathToFileURL(process.argv[2] + p).href);
    const { codeDisclosure } = await js("/pages/server-tabs/shared.js");
    const { PG_LOGGING_AUDIT_COLUMNS } = await js("/pages/server-tabs/pg-activity.js");
    const { detailColumn, bloatVerdict } = await js("/pg-grid-text.js");
    const texts = [];
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    out.long = "SELECT a.id,\n       a.name\nFROM dbo.t AS a\nWHERE a.note = N'" + "x".repeat(120) + "'\nORDER BY a.tail";
    const srows = [{ id: 1, q: out.long }, { id: 2, q: "SELECT 1" }, { id: 3, q: "-- statement text withheld (#4348)" }, { id: 4, q: null }];
    const scols = [{ key: "id", label: "Id" }, { key: "q", label: "Query", render: (r) => codeDisclosure(r.q) }];
    const make = () => VIZ.table({ rows: srows }, { rowsKey: "rows", columns: scols, title: "Statements" });
    const w = make();
    const tb = tbodyOf(w);
    for (const i of [0, 1, 2]) {
      tb.fire("click", { target: tb.children[i].children[1] });
      btn(w, "Copy cell").click(); await flush();
    }
    tb.fire("click", { target: tb.children[0].children[1] });
    btn(w, "Copy row").click(); await flush();
    btn(w, "Copy all").click(); await flush();
    const again = make(); // the 60 s repaint
    out.marked = tbodyOf(again).children[0].children[1].className;
    btn(again, "Copy cell").click(); await flush();
    const advice = "Set it to 250. Lower values write more lines.";
    const a = VIZ.table({ facets: [{ setting: "s", recommended: advice }] }, { rowsKey: "facets", columns: PG_LOGGING_AUDIT_COLUMNS, title: "Audit" });
    const at = PG_LOGGING_AUDIT_COLUMNS.findIndex((c) => c.key === "recommended");
    tbodyOf(a).fire("click", { target: tbodyOf(a).children[0].children[at] });
    btn(a, "Copy cell").click(); await flush();
    /* A paragraph with a short word of its own keeps the word, one without shows its first sentence. */
    const v = VIZ.table({ rows: [{ f: "Bloat is unusual here. Look again." }, { f: "Low bloat. Nothing to do." }, { f: "1.2 GB. Never scanned." }, { f: "Bloat of this table cannot be estimated at all. Look again." }] }, { rowsKey: "rows", columns: [detailColumn("f", "F", (t) => (t.startsWith("Low") ? "Fine" : t.startsWith("1.2") ? "1.2 GB" : bloatVerdict(t)), "h")], title: "V" });
    btn(v, "Copy all").click(); await flush();
    out.advice = advice;
    out.texts = texts;
  },
  async pickSurvivesRebuild() {
    const texts = [];
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    const w1 = build();
    const tb1 = tbodyOf(w1);
    tb1.fire("click", { target: tb1.children[1].children[1] }); // N = 5
    const w2 = build(); // the 60 s repaint: a new table over the same rows
    out.marked = tbodyOf(w2).children[1].children[1].className;
    btn(w2, "Copy cell").click(); await flush();
    const gone = VIZ.table({ rows: rows.slice(2) }, { rowsKey: "rows", columns: cols, title: "Slow Queries" });
    btn(gone, "Copy cell").click(); await flush();
    out.texts = texts;
    out.goneStatus = status(gone);
  },
  async tsvFormulas() {
    const texts = [];
    setNav({ clipboard: { writeText: async (t) => { texts.push(t); } } });
    const trows = [
      { q: "=cmd", a: "-1,234.5", b: -7 },
      { q: "x\n=HYPERLINK(1)", a: "-2", b: "+3" },
      { q: "+1\t=2", a: "1", b: "2" },
      { q: "@SUM(1)", a: "1", b: "2" },
      { q: "-cmd", a: "1", b: "2" },
    ];
    const tcols = [{ key: "q", label: "Q" }, { key: "a", label: "A" }, { key: "b", label: "B" }];
    const w = VIZ.table({ rows: trows }, { rowsKey: "rows", columns: tcols, title: "Tsv" });
    const tb = tbodyOf(w);
    tb.fire("click", { target: tb.children[0].children[0] });
    btn(w, "Copy cell").click(); await flush();
    btn(w, "Copy row").click(); await flush();
    tb.fire("click", { target: tb.children[1].children[0] });
    btn(w, "Copy row").click(); await flush();
    btn(w, "Copy all").click(); await flush();
    out.texts = texts;
    out.cells = ["=1", "+x", "-x", "@y", "\t=1", "-5", "-1,234.5", "-1e-3", "-5x", "x\n=1", " =1", "\r@SUM(1)", "  -5", "\u00a0=1", " x", "\n\t =1", "-.5", "-1e5", "-.e5", "-1e"].map(tools.tsvCell);
  },
  async pgInsightsLine() {
    /* #12055: the one line under Top Query Shapes when Performance Insights holds the window's waits, and the Top Waits hint worded by the answer's instrument. */
    const { pgTopQueryColumnsFor } = await import(pathToFileURL(process.argv[2] + "/pages/server-tabs/pg-activity.js").href);
    const { pgInsightsNotJoinedLine } = await import(pathToFileURL(process.argv[2] + "/pg-grid-text.js").href);
    const answer = (instrument, insights) => ({ waits_source: { source: "sampler", instrument, performance_insights: insights }, queries: [{ queryid: "1", database_name: "d", waits: [], waits_status: "no_samples" }] });
    const notJoined = answer("extension_sampled", { status: "not_joined", note: "n" });
    out.notJoined = pgInsightsNotJoinedLine(notJoined);
    out.permissions = pgInsightsNotJoinedLine(answer("service_sampled", { status: "permissions", note: "n" }));
    out.none = pgInsightsNotJoinedLine(answer("service_sampled", null));
    out.noSource = pgInsightsNotJoinedLine({ queries: [] });
    const w = VIZ.table(notJoined, { rowsKey: "queries", columns: [], columnsFrom: pgTopQueryColumnsFor, title: "Top Query Shapes" });
    out.extensionHint = ths(w).find((th) => th.textContent === "Top Waits").attrs.title;
    const w2 = VIZ.table(answer("service_sampled", null), { rowsKey: "queries", columns: [], columnsFrom: pgTopQueryColumnsFor, title: "Top Query Shapes" });
    out.serviceHint = ths(w2).find((th) => th.textContent === "Top Waits").attrs.title;
  },
  async helpers() {
    out.field = [tools.csvField("a,b"), tools.csvField('q"q'), tools.csvField("=1+1"), tools.csvField("+x"), tools.csvField("@y"), tools.csvField(-5), tools.csvField("-5"), tools.csvField("+3.5e-2"), tools.csvField("-5x"), tools.csvField(null), tools.csvField("plain"), tools.csvField("a;b"), tools.csvField("a\tb"), tools.csvField("a b"), tools.csvField("  =1")];
    out.name = tools.csvFileName("Wait Stats / Top 10!", new Date("2026-01-05T14:30:07Z"));
    out.nameEmpty = tools.csvFileName("", new Date("2026-01-05T14:30:07Z"));
  },
};
await scenarios[process.argv[3]]();
console.log(JSON.stringify(out));
