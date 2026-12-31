/* Runs the shipped Job History page (wwwroot/js/pages/job-history.js) against a recording fetch and a node-tree DOM, and
   prints as one line of JSON what it asked for and drew: the first build, a status pick, a typed job name, a rebuild
   (the 60 s poll), a one-server pick, the two notices, and the Agent line (stopped, running, unknown, a roll-up).
       node job-history-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { pickRange, pickerText, pickerItems, popupShape, withDocumentListeners } from "./web-picker-driver.mjs";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.value = "";
    this.handlers = {};
    this.focused = false;
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
    child.parent = this;
    this.children.push(child);
    return child;
  }
  // Like the browser, a removed subtree that holds the focused box fires blur DURING the removal, while it is still attached.
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i < 0) return child;
    const focused = [];
    const find = (n) => {
      if (n.focused && n.handlers.blur) focused.push(n);
      n.children.forEach(find);
    };
    find(child);
    for (const n of focused) {
      n.focused = false;
      n.handlers.blur();
    }
    this.children.splice(i, 1);
    child.parent = null;
    return child;
  }
  get isConnected() {
    let n = this;
    while (n.parent) n = n.parent;
    return n.isRoot === true;
  }
  get selectionStart() {
    return this.caret ? this.caret[0] : this.value.length;
  }
  get selectionEnd() {
    return this.caret ? this.caret[1] : this.value.length;
  }
  setSelectionRange(a, b) {
    this.caret = [a, b];
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener(type, fn) {
    this.handlers[type] = fn;
  }
  focus() {
    this.focused = true;
  }
  closest() {
    return null;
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
globalThis.document = withDocumentListeners({
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
});

const fetches = [];
let historyBody = "{}";
let serversBody = JSON.stringify({ servers: [{ server_name: "srv-a", display_name: "Server A", engine_kind: "sqlserver" }, { server_name: "srv-b" }, { server_name: "pg-c", engine_kind: "postgres" }, { server_name: "pg-d", engine_kind: "aurora-postgres" }] });
globalThis.fetch = async (url, init) => {
  fetches.push({ url: String(url), signal: init && init.signal ? true : false });
  const body = String(url).includes("/api/read/list_servers") ? serversBody : historyBody;
  return { status: 200, ok: true, text: async () => body };
};

const all = (node, tag, out = []) => {
  if (node.tag === tag) out.push(node);
  node.children.forEach((c) => all(c, tag, out));
  return out;
};
const byLabel = (root, label) => all(root, "select").concat(all(root, "input")).find((n) => n.attrs["aria-label"] === label);
const settle = () => new Promise((r) => setTimeout(r, 30));
const historyCalls = () =>
  fetches.filter((f) => f.url.includes("/api/read/get_job_history")).map((f) => ({ q: Object.fromEntries(new URL(f.url, "http://viewer.test").searchParams), signal: f.signal }));

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "job-history-"));
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; charts.js is replaced by the
     stub below, which is written AFTER the copy. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport function normalizeColor(c) { return c; }\nexport function renderLineChart() { return el("div", {}); }\n' +
      'export function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const { renderJobHistory, JOB_HISTORY_COLUMNS, limitNote, noAgentLine, trimRunsToStart } = await import(pathToFileURL(path.join(scratch, "pages", "job-history.js")).href);

  const run = {
    runs: [
      { run_time: new Date(Date.now() - 10 * 60000).toISOString(), server: "srv-a", job_name: "Nightly", category: "Maintenance", step: "(Job outcome)", status: "Failed", duration_seconds: 5, duration_formatted: "00:00:05", retries: 0, last_success: null, message: "<b>boom</b>" },
      { run_time: new Date(Date.now() - 20 * 60000).toISOString(), server: "srv-b", job_name: "Backup", category: "Backup", step: "1: Full", status: "Succeeded", duration_seconds: 9, duration_formatted: "00:00:09", retries: 0, last_success: null, message: "" },
    ],
    shown: 2, truncated: false, window_truncated: false,
  };
  historyBody = JSON.stringify(run);

  const main = new FakeNode("div");
  main.isRoot = true;
  const out = {};
  const snapshot = (root) => ({
    calls: historyCalls(),
    selects: Object.fromEntries(["Server", "Status", "Category", "Rows"].map((l) => [l, byLabel(root, l).value])),
    window: pickerText(root, "Time Range"),
    job: byLabel(root, "Job name").value,
    jobFocused: byLabel(root, "Job name").focused,
    categories: byLabel(root, "Category").children.map((o) => o.attrs.value),
    servers: byLabel(root, "Server").children.map((o) => o.attrs.value),
    text: root.textContent,
    headers: all(root, "th").map((t) => t.textContent.replace(/[ ▲▼]+$/, "")),
    bodyRows: all(root, "tr").length - 1,
  });

  fetches.length = 0;
  renderJobHistory(main);
  await settle();
  out.first = snapshot(main);

  fetches.length = 0;
  byLabel(main, "Status").value = "Failed";
  byLabel(main, "Status").handlers.change();
  byLabel(main, "Category").value = "Maintenance";
  byLabel(main, "Category").handlers.change();
  const jobBox = byLabel(main, "Job name");
  jobBox.value = "Nightly";
  jobBox.handlers.input();
  jobBox.handlers.focus();
  await settle();
  out.picked = snapshot(main);

  // The shared time range picker (#5562): a rolling length reads whole hours back, a finished range also sends its end as as_of
  // (the reader bounds the runs by it before the row limit), a length past the reach is refused with the reason, and a sub-hour
  // length is read as the whole hour and trimmed at its start.
  fetches.length = 0;
  out.range = {};
  out.range.past30d = pickRange(main, "Time Range", "30d");
  await settle();
  out.range.past30dCalls = historyCalls().length;
  fetches.length = 0;
  pickRange(main, "Time Range", "2h");
  await settle();
  out.range.twoHours = { calls: historyCalls().map((c) => c.q), text: pickerText(main, "Time Range") };
  fetches.length = 0;
  pickRange(main, "Time Range", "yesterday");
  await settle();
  out.range.yesterday = { calls: historyCalls().map((c) => c.q), text: pickerText(main, "Time Range") };
  fetches.length = 0;
  historyBody = JSON.stringify({ ...run, runs: [{ ...run.runs[0], run_time: new Date(Date.now() - 5 * 60000).toISOString() }, { ...run.runs[1], run_time: new Date(Date.now() - 50 * 60000).toISOString() }] });
  pickRange(main, "Time Range", "30m");
  await settle();
  out.range.thirtyMinutes = { calls: historyCalls().map((c) => c.q), shown: all(main, "div").filter((d) => d.className === "muted").map((d) => d.textContent) };
  /* #7960: a read the row limit cut (truncated) whose oldest run lies before a sub-hour window's start. The runs are newest first, so the
     limit cut runs older still: every run inside the window is on the page, and no limit note is drawn. With every run inside the window
     the note stays, with the runs shown as its N. */
  const strips = (root, cls) => all(root, "div").filter((d) => d.className === cls).map((d) => d.textContent);
  const at = (minutesAgo) => new Date(Date.now() - minutesAgo * 60000).toISOString();
  fetches.length = 0;
  historyBody = JSON.stringify({ ...run, truncated: true, runs: [{ ...run.runs[0], run_time: at(5) }, { ...run.runs[1], run_time: at(50) }] });
  pickRange(main, "Time Range", "45m");
  await settle();
  out.range.cutBeforeStart = { calls: historyCalls().map((c) => c.q), shown: strips(main, "muted"), notices: strips(main, "strip notice") };
  fetches.length = 0;
  historyBody = JSON.stringify({ ...run, truncated: true, runs: [{ ...run.runs[0], run_time: at(5) }, { ...run.runs[1], run_time: at(20) }] });
  pickRange(main, "Time Range", "30m");
  await settle();
  out.range.cutInsideWindow = { calls: historyCalls().map((c) => c.q), shown: strips(main, "muted"), notices: strips(main, "strip notice") };
  /* The trim on the data itself: truncated is cleared only when a run was removed, and never set. */
  const w = { startMs: Date.now() - 30 * 60000 };
  const removedOne = trimRunsToStart({ truncated: true, runs: [{ run_time: at(5) }, { run_time: at(50) }] }, w);
  out.trim = {
    removedOne: { truncated: removedOne.truncated, runs: removedOne.runs.length },
    removedNone: trimRunsToStart({ truncated: true, runs: [{ run_time: at(5) }, { run_time: at(20) }] }, w).truncated,
    notCut: trimRunsToStart({ truncated: false, runs: [{ run_time: at(5) }, { run_time: at(50) }] }, w).truncated,
  };
  historyBody = JSON.stringify(run);
  /* Which periods the popup greys out depends on the date: Month to Date is a real, reachable range for the first 7 days of a month
     (and Year to Date for the first 7 days of January), so on the real clock the list changed with the day the suite ran (#7055).
     The clock is pinned to mid-June so the list is the same on every day. */
  const realNow = Date.now;
  Date.now = () => Date.UTC(2026, 5, 15, 12, 0, 0);
  try {
    out.range.items = pickerItems(main, "Time Range").filter((i) => i.disabled).map((i) => i.name);
  } finally {
    Date.now = realNow;
  }
  out.range.shape = popupShape(main, "Time Range");
  pickRange(main, "Time Range", "1d");
  await settle();

  // The poll rebuilds the page: the same choices, the typed text and the focus come back.
  fetches.length = 0;
  const again = new FakeNode("div");
  again.isRoot = true;
  renderJobHistory(again);
  await settle();
  out.rebuilt = snapshot(again);

  // One server, then back to the fleet.
  fetches.length = 0;
  byLabel(again, "Server").value = "srv-a";
  byLabel(again, "Server").handlers.change();
  await settle();
  out.oneServer = snapshot(again);
  fetches.length = 0;
  byLabel(again, "Server").value = "";
  byLabel(again, "Server").handlers.change();
  await settle();
  out.fleet = snapshot(again);

  // The poll rebuilds the page INTO THE SAME container while text is being typed: the old box leaves (the browser fires
  // blur during that removal), and the new box takes back the text, the focus and the caret, with one read.
  fetches.length = 0;
  const typing = byLabel(again, "Job name");
  typing.value = "Other";
  typing.caret = [2, 3];
  typing.handlers.input();
  typing.handlers.focus();
  typing.focused = true;
  renderJobHistory(again);
  await settle();
  const inPlace = byLabel(again, "Job name");
  out.inPlace = { calls: historyCalls(), job: inPlace.value, focused: inPlace.focused, caret: inPlace.caret || null };

  // The notices.
  historyBody = JSON.stringify({ ...run, truncated: true, window_truncated: true, effective_start: "2026-03-01T08:00:00Z" });
  const noticed = new FakeNode("div");
  noticed.isRoot = true;
  renderJobHistory(noticed);
  await settle();
  out.notices = { text: noticed.textContent, noticeCount: all(noticed, "div").filter((d) => d.className === "strip notice").length };

  // #5703: the limit note offers "pick a server" only while no server is picked, and the rendered page passes its pick to it.
  byLabel(noticed, "Server").value = "srv-a";
  byLabel(noticed, "Server").handlers.change();
  await settle();
  out.noticesOneServer = { text: noticed.textContent };
  byLabel(noticed, "Server").value = "";
  byLabel(noticed, "Server").handlers.change();
  await settle();
  const cut = { ...run, truncated: true };
  out.limitNotes = {
    fleet: limitNote(cut, ""),
    oneServer: limitNote(cut, "srv-a"),
    notCut: limitNote({ ...run, truncated: false }, "") === null,
  };

  // An empty answer carries its window facts under hints.
  historyBody = JSON.stringify({ status: "empty", message: "No job runs matched in the requested time range.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: true } });
  const emptyPartial = new FakeNode("div");
  emptyPartial.isRoot = true;
  renderJobHistory(emptyPartial);
  await settle();
  out.emptyPartial = { text: emptyPartial.textContent, noticeCount: all(emptyPartial, "div").filter((d) => d.className === "strip notice").length };

  // #13018: a range nobody watched is no cut history, so only the answer's own sentence shows.
  historyBody = JSON.stringify({ status: "unavailable", message: "No server was watched.", hints: { effective_start: null, window_truncated: true, window_state: "not_watched" } });
  const unwatched = new FakeNode("div");
  unwatched.isRoot = true;
  renderJobHistory(unwatched);
  await settle();
  out.unwatched = { text: unwatched.textContent, noticeCount: all(unwatched, "div").filter((d) => d.className === "strip notice").length };

  // #13018: a watched range that only the store's retention cut keeps the retention note.
  historyBody = JSON.stringify({ status: "empty", message: "No job runs matched.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: true, window_state: "partly_watched", cut_by_retention: true } });
  const floorCut = new FakeNode("div");
  floorCut.isRoot = true;
  renderJobHistory(floorCut);
  await settle();
  out.floorCut = { text: floorCut.textContent, noticeCount: all(floorCut, "div").filter((d) => d.className === "strip notice").length };

  // #13397: which sentence an empty answer draws: over a watched range, over a partly watched one, and with a filter set.
  const quietBody = { status: "empty", message: "Server sentence.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: false, window_state: "all_clear" } };
  const gapBody = { status: "empty", message: "Server sentence about the gap.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: true, window_state: "partly_watched", truncation_note: "Part of the range was not watched." } };
  const emptyText = async (reply, status) => {
    historyBody = JSON.stringify(reply);
    const root = new FakeNode("div");
    root.isRoot = true;
    renderJobHistory(root);
    byLabel(root, "Job name").value = "";
    byLabel(root, "Job name").handlers.input();
    byLabel(root, "Status").value = status;
    byLabel(root, "Status").handlers.change();
    byLabel(root, "Category").value = "";
    byLabel(root, "Category").handlers.change();
    await settle();
    return all(root, "div").filter((d) => String(d.attrs.class || d.className).split(" ").includes("empty")).map((d) => d.textContent).join("");
  };
  out.emptyStates = { quiet: await emptyText(quietBody, ""), gap: await emptyText(gapBody, ""), filtered: await emptyText(quietBody, "Failed"), filteredGap: await emptyText(gapBody, "Failed") };
  await emptyText(quietBody, "");

  // Row colours, the runs-shown line, and the server choices (SQL Server targets only).
  historyBody = JSON.stringify({ ...run, runs: [
    { ...run.runs[0], status: "Failed" }, { ...run.runs[1], status: "Retry" }, { ...run.runs[1], status: "Canceled" },
    { ...run.runs[1], status: "Succeeded", is_long_running: true }, { ...run.runs[1], status: "Succeeded", is_long_running: false } ] });
  const coloured = new FakeNode("div");
  coloured.isRoot = true;
  renderJobHistory(coloured);
  await settle();
  out.coloured = { rowClasses: all(coloured, "tbody").flatMap((t) => t.children.map((tr) => tr.attrs.class || tr.className || "")), text: coloured.textContent };

  historyBody = JSON.stringify({ ...run, truncated: false, window_truncated: false });
  const quiet = new FakeNode("div");
  quiet.isRoot = true;
  renderJobHistory(quiet);
  await settle();
  out.quiet = { noticeCount: all(quiet, "div").filter((d) => d.className === "strip notice").length };

  // The Agent line: a one-server answer's flat fields, the fleet's agents list, and an empty answer's hints.
  const agentLine = async (body) => {
    historyBody = JSON.stringify(body);
    const root = new FakeNode("div");
    root.isRoot = true;
    renderJobHistory(root);
    await settle();
    const line = all(root, "div").find((d) => String(d.className || "").startsWith("agent-line "));
    return line ? { text: line.textContent, cls: line.className } : null;
  };
  out.agent = {
    stopped: await agentLine({ ...run, server: "srv-a", agent_running: false, agent_status_desc: "Stopped" }),
    running: await agentLine({ ...run, server: "srv-a", agent_running: true, agent_status_desc: "Running" }),
    unknown: await agentLine({ ...run, server: "srv-a", agent_running: null, agent_status_desc: "unknown (no recent status)" }),
    rollup: await agentLine({ ...run, agents_total: 4, agents_running: 2, agents_not_running: [{ server: "srv-b", agent_running: false }, { server: "srv-d", agent_running: null }] }),
    allRunning: await agentLine({ ...run, agents_total: 2, agents_running: 2, agents_not_running: [] }),
    emptyStopped: await agentLine({ status: "empty", message: "No job runs matched in the requested time range.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: false, server: "srv-a", agent_running: false } }),
    emptyFleet: await agentLine({ status: "empty", message: "No job runs matched in the requested time range.", hints: { agents_total: 3, agents_running: 2, agents_not_running: [{ server: "srv-a", agent_running: false }] } }),
    noService: await agentLine({ ...run, server: "srv-x", agent_running: null, agent_status_desc: "no SQL Agent service found" }),
    rollupNoService: await agentLine({ ...run, agents_total: 2, agents_running: 1, agents_not_running: [{ server: "srv-x", agent_running: null, agent_status_desc: "no SQL Agent service found" }] }),
    rollupMixed: await agentLine({ ...run, agents_total: 3, agents_running: 1, agents_not_running: [{ server: "srv-b", agent_running: false, agent_status_desc: "Stopped" }, { server: "srv-x", agent_running: null, agent_status_desc: "no SQL Agent service found" }] }),
    emptyNoService: await agentLine({ status: "empty", message: "No job runs matched in the requested time range.", hints: { effective_start: "2026-03-01T08:00:00Z", window_truncated: false, server: "srv-x", agent_running: null, agent_status_desc: "no SQL Agent service found" } }),
    absent: await agentLine(run),
  };

  // W2: a long message is clamped in its cell and a row click opens the whole text in a detail pane, which Close empties
  // and which survives the 60 s rebuild.
  const longMessage = "Executed as user: NT SERVICE\\SQLSERVERAGENT. " + "The step failed because the target was unreachable. ".repeat(40);
  historyBody = JSON.stringify({ ...run, runs: [{ ...run.runs[0], message: longMessage }, { ...run.runs[1], message: null }] });
  const detail = new FakeNode("div");
  detail.isRoot = true;
  renderJobHistory(detail);
  await settle();
  const msgCells = () => all(detail, "div").filter((d) => d.className === "jh-message");
  const paneText = () => all(detail, "div").filter((d) => d.className === "jh-detail").map((d) => d.textContent).join("");
  const rowsOf = (root) => all(root, "tbody").flatMap((t) => t.children);
  const before = { cellTexts: msgCells().map((c) => c.textContent), pane: paneText(), clickable: rowsOf(detail).map((tr) => typeof tr.handlers.click === "function") };
  rowsOf(detail)[0].handlers.click({ type: "click" });
  const opened = paneText();
  const preText = all(detail, "pre").map((p) => p.textContent);
  const rebuilt2 = new FakeNode("div");
  rebuilt2.isRoot = true;
  renderJobHistory(rebuilt2);
  await settle();
  const reopened = all(rebuilt2, "div").filter((d) => d.className === "jh-detail").map((d) => d.textContent).join("");
  rowsOf(rebuilt2)[1].handlers.click({ type: "click" });
  const noMessagePre = all(rebuilt2, "pre").map((p) => p.textContent);
  all(rebuilt2, "button").find((b) => b.textContent === "Close").handlers.click();
  const closed = all(rebuilt2, "div").filter((d) => d.className === "jh-detail").map((d) => d.textContent).join("");
  out.detail = { longMessage, before, opened, preText, reopened, noMessagePre, closed };

  // #6178: the sentence for a not_collected answer that names Azure SQL Database; every other answer keeps its own.
  const azureMessage = "srv-az runs on Azure SQL Database (EngineEdition 5). The job_history collector does not run there.";
  out.noAgentLines = {
    azure: noAgentLine({ kind: "empty", status: "not_collected", message: azureMessage }),
    otherEngine: noAgentLine({ kind: "empty", status: "not_collected", message: "srv-mi runs on Azure SQL Managed Instance (EngineEdition 8)." }),
    plainEmpty: noAgentLine({ kind: "empty", status: "empty", message: "No job runs matched in the requested time range." }),
    azureButEmpty: noAgentLine({ kind: "empty", status: "empty", message: azureMessage }),
    none: noAgentLine(null),
  };

  // #6439: the Category choices are the selected server's own. A server whose answer has no runs (an Azure SQL Database) lists none,
  // the fleet view keeps the union, and a category picked on one server is not carried to the next.
  const cat = new FakeNode("div");
  cat.isRoot = true;
  historyBody = JSON.stringify(run);
  renderJobHistory(cat);
  await settle();
  const catOptions = () => byLabel(cat, "Category").children.map((o) => o.attrs.value);
  const pickServer = async (name, body) => {
    historyBody = JSON.stringify(body);
    byLabel(cat, "Server").value = name;
    byLabel(cat, "Server").handlers.change();
    await settle();
  };
  await pickServer("", run);
  const fleetCats = catOptions();
  // srv-b has never answered with a run: it lists no category, not the fleet's.
  await pickServer("srv-b", { status: "not_collected", message: "srv-b runs on Azure SQL Database (EngineEdition 5). This is a permanent engine capability gap" });
  const noRunsCats = catOptions();
  // Then it answers with one category: only that one is offered, and picking it sends it.
  await pickServer("srv-b", { ...run, runs: [run.runs[1]] });
  const oneServerCats = catOptions();
  byLabel(cat, "Category").value = "Backup";
  byLabel(cat, "Category").handlers.change();
  await settle();
  const pickedSent = historyCalls().pop().q.category || null;
  // Back to the fleet: the pick is not carried over, and the union is offered again.
  await pickServer("", run);
  out.categoryChoices = { fleet: fleetCats, noRuns: noRunsCats, oneServer: oneServerCats, pickedSent, backToFleet: catOptions(), fleetCategorySent: historyCalls().pop().q.category || null };

  /* #14104: two servers with one display name. */
  serversBody = JSON.stringify({ servers: [{ server_name: "sql-a", display_name: "Orders", engine_kind: "sqlserver" }, { server_name: "sql-b", display_name: "Orders", engine_kind: "sqlserver" }] });
  const twins = new FakeNode("div");
  twins.isRoot = true;
  renderJobHistory(twins);
  await settle();
  out.sameName = byLabel(twins, "Server").children.filter((o) => o.attrs.value.startsWith("sql-")).map((o) => o.textContent);

  out.columns = JOB_HISTORY_COLUMNS.map((c) => c.label);
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
