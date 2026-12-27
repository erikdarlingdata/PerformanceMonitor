/* Runs the web viewer's real alert-notebook renderer (wwwroot/js/pages/views.js, renderNotebookDoc in alert mode)
   on a scenario and prints what it drew as one line of JSON. AlertNotebookRenderBehaviourTests starts it as
       node alert-notebook-harness.mjs <path to views.js> <scenario>
   views.js is an ES module whose imports are browser pieces, so its import lines become the stand-ins below (a
   tree of plain objects for the DOM, recording stand-ins for the panel renderers) and its `export` keywords are
   dropped. Everything else is views.js as shipped: the catalog check, the cell routing, the in-flight limiter. */
import fs from "node:fs";
import vm from "node:vm";
import { alertValueText, localizeIsoText } from "../PerformanceMonitor.Darling.Service/wwwroot/js/util.js";
import { withEmptyText } from "../PerformanceMonitor.Darling.Service/wwwroot/js/pages/pg-index-candidates.js";
import { turns } from "./harness-wait.mjs";

const [viewsPath, scenario] = process.argv.slice(-2);

const source = fs.readFileSync(viewsPath, "utf8")
  .replace(/^import .*;[ \t]*\r?$/gm, "")
  .replace(/^export /gm, "");
if (/^import /m.test(source)) {
  throw new Error("views.js layout changed: the harness cannot strip a multi-line import");
}

const tablesSource = fs.readFileSync(new URL("../PerformanceMonitor.Darling.Service/wwwroot/js/read-fields.js", import.meta.url), "utf8")
  .replace(/^export /gm, "");

const flat = (x) => (Array.isArray(x) ? x.flatMap(flat) : x == null ? [] : [x]);
const el = (tag, attrs, kids) => ({ tag, cls: (attrs && attrs.class) || "", text: attrs && attrs.text, kids: flat(kids), addEventListener() {} });
const mount = (parent, nodes) => { parent.kids = flat(nodes); };

const calls = { reads: [], composed: [], markdown: [] };
const settleLater = (cb) => { if (cb) Promise.resolve().then(cb); };
const card = (title, cls) => el("div", { class: "panel card " + cls }, [el("h3", {}, [title])]);

const context = vm.createContext({
  console,
  el,
  mount,
  apiGetFleet: async () => ({ kind: "data", data: { cards: [] } }),
  loadingStrip: () => el("div", { class: "strip loading" }),
  errorStrip: (m) => el("div", { class: "strip error", text: m }),
  emptyStrip: (m) => el("div", { class: "strip empty", text: m }),
  noticeStrip: (m) => el("div", { class: "strip notice", text: m }),
  relTime: String,
  localTime: String,
  fmtNum: String,
  // The real shared predicate, so the header's dash rule is the product's and not a stand-in.
  alertValueText,
  localizeIsoText,
  withEmptyText,
  renderPanel: (desc, onSettled) => { calls.reads.push({ read: desc.read, title: desc.title, rowsKey: desc.rowsKey || null, columns: Array.isArray(desc.columns) ? desc.columns.length : 0, stateZeroDash: Array.isArray(desc.columns) ? desc.columns.filter((c) => c.stateZeroDash === true).map((c) => c.key) : [], viz: desc.viz, series: Array.isArray(desc.series) ? desc.series.length : 0, stats: Array.isArray(desc.stats) ? desc.stats.length : 0, xKey: desc.xKey || null }); settleLater(onSettled); return card(desc.title, "read"); },
  setPanelSignal: () => {},
  VIZ: { table: () => null, line: () => null, stat: () => null, bandlist: () => null },
  renderComposedPanelCard: (spec, scope, onSettled) => {
    calls.composed.push({ title: spec.title, server: scope.server, hours: scope.hours, range: spec.range || null });
    settleLater(onSettled);
    return card(spec.title, "composed");
  },
  forgetStoppedCells: () => {},
  renderMarkdown: (text) => { calls.markdown.push(text); return el("div", { class: "md-out", text }); },
  NOTEBOOK_TEMPLATES: [],
  DASHBOARD_TEMPLATES: [],
  isNotebookDefinition: () => false,
  api: {},
  refreshChoiceOf: () => "off",
  buildRefreshControl: () => null,
  location: { hash: "#/triage" },
});
vm.runInContext(tablesSource, context);
vm.runInContext(source, context);

const RANGE = { windowStart: "2026-01-01T00:00:00Z", windowEnd: "2026-01-01T12:00:00Z" };
const header = { type: "header", title: "Alert" };
const read = { type: "read", read: "get_blocking", viz: "table", title: "Blocking chains", params: { server: "SRV1", hours: "24" } };
const storyText = [
  "**Window:** 2026-01-01T08:00:00.0000000 – 2026-01-01T12:00:00.0000000", "**Last analyzed:** 2026-01-01T12:00:05.0000000Z",
  "```text\nFirst seen at 2026-01-01 09:30 UTC, last at 2026-01-01 10:15:20 UTC, from 2026-01-01 07:00 to 2026-01-01 07:45 UTC.\n```",
  /* The "u" format, as the certificate findings write it. */
  "```text\nThe server's TLS certificate has expired (2026-01-01 05:06:07Z)\n```", "```text\nThe certificate expired on 2026-01-01 05:06:08Z (3 day(s) ago). where d = '2026-01-01 05:06:09Z'\n```",
  "```text\nwhere d = '2026-01-01 09:30:00 UTC' and e = '2026-01-01T09:30:00'; open since 2026-01-01 03:00:00 on the server's clock\n```",
].join("\n\n");
const markdown = { type: "markdown", text: "**Category:** blocking" };
const panel = (title, viz) => ({ type: "panel", title, source: "blocked_process_reports", measure: "bpr_wait_time_ms", aggregate: "count", viz, range: RANGE });
const badPanel = (n) => ({ type: "panel", title: "Bad panel " + n, source: "no_such_source", viz: "line" });

const catalog = { reads: [{ name: "get_blocking" }], compose: { measures: [{ source: "blocked_process_reports" }] } };
const alert = { server_name: "SRV1", metric_name: "Blocking Detected", alert_time: "2026-01-01T12:00:00Z" };

const scenarios = {
  // A blocking-shaped notebook: a read the catalog lists, prose, and charts with their own absolute range.
  good: { cells: [header, read, markdown, panel("Blocked-process reports over time", "line"), panel("Lock modes", "pie")], opts: { alert, catalog, scopeServer: "SRV1" } },
  // #13781: a finding's story as the endpoint writes it, with a statement and a server clock that must stay as they are.
  story: { cells: [header, { type: "markdown", text: storyText }], opts: { alert, catalog } },
  // The caller passed no catalog: the empty one stays as the fallback, so the cells fail their own check.
  noCatalog: { cells: [header, read, panel("Lock modes", "pie")], opts: { alert } },
  // No matched alert row: the endpoint resolved the link's server (a display name) to its registry name, SRV9.
  linkServer: { cells: [header, panel("Lock modes", "pie")], opts: { alert: null, catalog, server: "Link display name", scopeServer: "SRV9" } },
  // The alert row and the link carry DISPLAY names; the charts scope by the registry name the endpoint sent.
  displayName: { cells: [header, panel("Lock modes", "pie")], opts: { alert: { ...alert, server_name: "Orders (display name)" }, catalog, server: "Orders (display name)", scopeServer: "registry-key-a" } },
  // The same display names with no scope_server (nothing resolved): the chart is not shown, never scoped by a name.
  displayNameOnly: { cells: [header, panel("Lock modes", "pie")], opts: { alert: { ...alert, server_name: "Orders (display name)" }, catalog, server: "Orders (display name)" } },
  // No alert row and no server on the link: nothing to scope a chart to.
  noServer: { cells: [header, panel("Lock modes", "pie")], opts: { alert: null, catalog } },
  // The link's firing was dismissed: the card says so, beside the alert's own facts.
  dismissed: { cells: [header], opts: { alert: { ...alert, dismissed: true }, catalog, scopeServer: "SRV1" } },
  // A resolution row: state_only, with the stored 0 that is not a reading on both sides, as get_alert_history serves it.
  resolution: { cells: [header], opts: { alert: { ...alert, metric_name: "Client Timeouts Cleared", current_value: 0, threshold_value: 0, state_only: true }, catalog, scopeServer: "SRV1" } },
  // A state-only row whose current value is a real number beside a stored-zero threshold.
  stateMeasured: { cells: [header], opts: { alert: { ...alert, metric_name: "Database State", current_value: 3, threshold_value: 0, state_only: true }, catalog, scopeServer: "SRV1" } },
  // A measured row, and a measured row whose reading really is 0.
  measured: { cells: [header], opts: { alert: { ...alert, current_value: 90, threshold_value: 80, state_only: false }, catalog, scopeServer: "SRV1" } },
  measuredZero: { cells: [header], opts: { alert: { ...alert, current_value: 0, threshold_value: 0, state_only: false }, catalog, scopeServer: "SRV1" } },
  // The notebook's own Alert History table cell: its value columns carry the state-zero dash rule the Alert History page applies.
  historyTable: {
    cells: [header, { type: "read", read: "get_alert_history", viz: "table", title: "Alert history", params: { server: "SRV1", hours: "24" } }],
    opts: { alert, catalog: { reads: [{ name: "get_alert_history" }], compose: { measures: [] } }, scopeServer: "SRV1" },
  },
  // #8555: a report row declares no notebook; its caller shows the note, and the page draws nothing of its own.
  noNotebook: { cells: [], opts: { alert: null, catalog, noNotebook: true } },
  // An ordinary alert with no cells: the notebook header, its buttons and the empty line stay.
  emptyNotebook: { cells: [], opts: { alert: null, catalog } },
  // A cell kind the page has no renderer for must say so.
  unknownKind: { cells: [header, { type: "sparkline", title: "Mystery cell" }], opts: { alert, catalog } },
  // Three panels that cannot start a load, then a read: if a bad panel held its limiter slot the read never draws.
  badPanelsThenRead: { cells: [header, badPanel(1), badPanel(2), badPanel(3), read], opts: { alert, catalog, scopeServer: "SRV1" } },
};

// catalog: the whole field catalog, as plain JSON (what each read gives each viz).
if (scenario === "catalog") {
  const cat = vm.runInContext("READ_FIELDS", context);
  console.log(JSON.stringify({ catalog: JSON.parse(JSON.stringify(cat)) }));
  process.exit(0);
}
// resolve:<viz>/<read>,...: what the page's lookup gives each read cell (a bare name is a table cell).
const splitVizRead = (entry) => { const i = entry.indexOf("/"); return i < 0 ? ["table", entry] : [entry.slice(0, i), entry.slice(i + 1)]; };
const keysOf = (arr) => (Array.isArray(arr) ? arr.map((c) => c.key) : []);
if (scenario.startsWith("resolve:")) {
  const resolved = scenario.slice(8).split(",").map((entry) => {
    const [viz, name] = splitVizRead(entry);
    const d = context.resolveReadTable({ type: "read", read: name, viz, title: name, params: {} });
    return { read: name, viz, rowsKey: d.rowsKey || null, xKey: d.xKey || null, columns: keysOf(d.columns), series: keysOf(d.series), stats: keysOf(d.stats) };
  });
  console.log(JSON.stringify({ resolved }));
  process.exit(0);
}
// draw:<viz>/<read>,...: read cells, as the templates emit them, through the alert notebook page.
if (scenario.startsWith("draw:")) {
  const entries = scenario.slice(5).split(",").map(splitVizRead);
  scenarios[scenario] = {
    cells: [header, ...entries.map(([viz, n]) => ({ type: "read", read: n, viz, title: n, params: { server: "SRV1", hours: "24" } }))],
    opts: { alert, catalog: { reads: entries.map(([, n]) => ({ name: n })), compose: { measures: [] } }, scopeServer: "SRV1" },
  };
}
const chosen = scenarios[scenario];
if (!chosen) throw new Error("unknown scenario " + scenario);

const main = { tag: "main", cls: "", kids: [] };
await context.renderNotebookDoc(main, {
  mode: "alert",
  definition: { kind: "notebook", cells: chosen.cells },
  status: "Unknown",
  notes: [],
  canEdit: false,
  provenance: "from alert template test",
  onOpenLive: () => {},
  ...chosen.opts,
});
// Let the limiter's queued slots run (each grant is a promise hop).
await turns(20);

const strips = (cls) => {
  const found = [];
  const walk = (n) => {
    if (!n || typeof n !== "object") return;
    if (n.tag === "div" && n.cls === "strip " + cls) found.push(n.text);
    n.kids.forEach(walk);
  };
  walk(main);
  return found;
};
const titles = [];
const walkTitles = (n) => {
  if (!n || typeof n !== "object") return;
  if (n.tag === "h3") titles.push(n.kids.join(""));
  n.kids.forEach(walkTitles);
};
walkTitles(main);
// The header card's labelled fields, as [label, value] pairs in the order drawn.
const fields = [];
const walkFields = (n) => {
  if (!n || typeof n !== "object") return;
  if (n.tag === "div" && n.cls === "detail-field") fields.push([n.kids[0] && n.kids[0].text, n.kids[1] && n.kids[1].text]);
  n.kids.forEach(walkFields);
};
walkFields(main);
// The page's own heading and button texts (the notebook header and its Save as notebook / Open live buttons).
const heads = [];
const buttons = [];
const walkChrome = (n) => {
  if (!n || typeof n !== "object") return;
  if (n.tag === "h2") heads.push(n.text);
  if (n.tag === "button") buttons.push(n.text);
  n.kids.forEach(walkChrome);
};
walkChrome(main);

console.log(JSON.stringify({
  errors: strips("error"),
  notices: strips("notice"),
  empties: strips("empty"),
  heads,
  buttons,
  loading: strips("loading").length,
  titles,
  fields,
  reads: calls.reads,
  composed: calls.composed,
  markdown: calls.markdown,
  /* The story's instants as this machine's zone writes them: with seconds, and without. */
  storyLocal: scenario === "story"
    ? [...["08:00:00", "12:00:00", "12:00:05", "10:15:20", "05:06:07", "05:06:08"].map((t) => new Date("2026-01-01T" + t + "Z").toLocaleString()),
       ...["09:30", "07:00", "07:45"].map((t) => new Date("2026-01-01T" + t + ":00Z").toLocaleString(undefined, { year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "2-digit" }))]
    : [],
}));
