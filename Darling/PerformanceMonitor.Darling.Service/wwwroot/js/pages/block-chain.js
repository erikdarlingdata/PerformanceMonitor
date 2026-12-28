/* The Block chain action on a blocked-process row (#6292): the lead blocker at the root and the sessions it blocks under it, as
   the desktop viewer's Block Chain window shows them. The service builds the tree (get_block_chain, the viewer's own
   reconstruction); this file only draws what it returns. Every collected value reaches the page as text. */

import { dockPanelUnderRow, undockPanel } from "../plan-row.js";
import { withheldDisplayText } from "../mute-context.js";
import { el, readTool, loadingStrip, errorStrip, emptyStrip, noticeStrip, fmtMs, localTime } from "../util.js";

const NONE_TEXT = "No blocking chain could be rebuilt for this session near this report.";

/** The label line of one node: the SPID (with its ECID when it is not 0) and what the session is in the chain. */
function nodeTitle(n) {
  const id = "SPID " + n.spid + (Number(n.ecid) > 0 ? " (ECID " + n.ecid + ")" : "");
  if (n.is_apex) return id + (n.is_apex_sleeping ? " - lead blocker, sleeping" : " - lead blocker");
  return id;
}

/** The fields a node shows, as [label, text] pairs in a fixed order; a field the report did not carry is left out. */
function nodeFields(n) {
  const fields = [];
  if (!n.is_apex && n.wait_time_ms != null) fields.push(["Waited", fmtMs(n.wait_time_ms)]);
  if (n.lock_mode) fields.push(["Lock mode", n.lock_mode]);
  if (n.database_name) fields.push(["Database", n.database_name]);
  if (n.contentious_object) fields.push(["Object", n.contentious_object]);
  if (n.login_name) fields.push(["Login", n.login_name]);
  if (n.host_name) fields.push(["Host", n.host_name]);
  if (n.client_app) fields.push(["App", n.client_app]);
  if (n.tran_started) fields.push(["Transaction started", localTime(n.tran_started)]);
  return fields;
}

function drawNode(n) {
  const item = el("li", { class: "block-chain-node" + (n.is_apex ? " block-chain-apex" : "") });
  item.appendChild(el("div", { class: "block-chain-title", text: nodeTitle(n) }));
  const fields = nodeFields(n);
  if (fields.length > 0) {
    const list = el("dl", { class: "block-chain-fields" });
    for (const [label, text] of fields) {
      list.appendChild(el("dt", { text: label }));
      list.appendChild(el("dd", { text: String(text) }));
    }
    item.appendChild(list);
  }
  if (n.sql_text) {
    const details = el("details", { class: "block-chain-sql" });
    details.appendChild(el("summary", { text: n.sql_text_truncated ? "SQL (cut)" : "SQL" }));
    details.appendChild(el("pre", { text: withheldDisplayText(n.sql_text) }));
    item.appendChild(details);
  }
  const children = Array.isArray(n.children) ? n.children : [];
  if (children.length > 0) {
    const sub = el("ul", { class: "block-chain-children" });
    for (const child of children) sub.appendChild(drawNode(child));
    item.appendChild(sub);
  }
  return item;
}

/** The tree for one get_block_chain answer, as a `.block-chain` div: a notice for each bound the reconstruction hit, then the
 *  tree. */
export function drawBlockChain(answer) {
  const host = el("div", { class: "block-chain" });
  if (answer.cycle_detected) host.appendChild(noticeStrip("The blockers form a cycle here, so the tree is cut where it loops back."));
  if (answer.depth_capped) host.appendChild(noticeStrip("The chain is deeper than the tree draws, so its lowest levels are left off."));
  if (answer.traversal_truncated) host.appendChild(noticeStrip("The chain is too large to follow completely, so the tree is partial."));
  const root = el("ul", { class: "block-chain-tree" });
  root.appendChild(drawNode(answer.chain));
  host.appendChild(root);
  return host;
}

/* #12276: the PostgreSQL blocking tree, drawn with the same list, title and field markup as the SQL Server tree above so the
   one stylesheet and the one dock panel serve both. get_pg_blocking_tree rebuilds the trees of one stored capture. A node is a
   session or a cycle: a cycle lists its members and is never walked into, and the sessions queued behind it hang under it. */

/** The label line of one PostgreSQL node: the backend pid, or the pids of a cycle. pg_blocking_pids() gives pid 0 for a prepared transaction. */
function pgNodeTitle(n, isRoot) {
  if (n.kind === "cycle") return "Lock cycle - PIDs " + (Array.isArray(n.members) ? n.members.map((m) => m.pid).join(", ") : n.pid);
  return (n.pid === 0 ? "Prepared transaction" : "PID " + n.pid) + (isRoot ? " - lead blocker" : "");
}

/** The fields a PostgreSQL node shows, as [label, text] pairs in a fixed order; a field the capture did not hold is left out. */
function pgNodeFields(n) {
  const fields = [];
  if (n.state) fields.push(["State", n.state]);
  if (n.wait_event) fields.push(["Wait event", n.wait_event]);
  if (n.wait_age_ms != null) fields.push(["Waited", fmtMs(n.wait_age_ms)]);
  if (n.xact_age_ms != null) fields.push(["Transaction age", fmtMs(n.xact_age_ms)]);
  const lock = n.lock || {};
  if (lock.status === "not_captured") fields.push(["Lock", "not captured"]);
  else if (lock.status) {
    const held = [lock.type, lock.mode, lock.relation || (lock.relation_oid != null ? "oid " + lock.relation_oid : null)].filter((v) => v).join(" ");
    fields.push(["Lock", held ? lock.status + ": " + held : lock.status]);
  }
  if (n.backend_id) fields.push(["Backend id", n.backend_id]);
  return fields;
}

function drawFields(item, fields) {
  if (fields.length === 0) return;
  const list = el("dl", { class: "block-chain-fields" });
  for (const [label, text] of fields) {
    list.appendChild(el("dt", { text: label }));
    list.appendChild(el("dd", { text: String(text) }));
  }
  item.appendChild(list);
}

function drawChildren(item, children, draw) {
  if (!Array.isArray(children) || children.length === 0) return;
  const sub = el("ul", { class: "block-chain-children" });
  for (const child of children) sub.appendChild(draw(child));
  item.appendChild(sub);
}

function drawPgNode(n, isRoot) {
  const item = el("li", { class: "block-chain-node" + (isRoot && n.kind !== "cycle" ? " block-chain-apex" : "") });
  item.appendChild(el("div", { class: "block-chain-title", text: pgNodeTitle(n, isRoot) }));
  if (n.kind === "cycle") {
    /* The members are listed, each with its own state and statement, and not walked into. */
    drawChildren(item, n.members, (m) => drawPgSession(m));
    if (Array.isArray(n.children) && n.children.length > 0) {
      item.appendChild(el("div", { class: "block-chain-title", text: "Queued behind the cycle" }));
      drawChildren(item, n.children, (c) => drawPgNode(c, false));
    }
    return item;
  }
  drawPgSession(n, item);
  drawChildren(item, n.children, (c) => drawPgNode(c, false));
  return item;
}

/** The fields and statement of one session. Given an `item` it fills that node; without one it makes a member's own list item. */
function drawPgSession(n, into) {
  const item = into || el("li", { class: "block-chain-node" });
  if (!into) item.appendChild(el("div", { class: "block-chain-title", text: "PID " + n.pid }));
  drawFields(item, pgNodeFields(n));
  if (n.query) {
    const details = el("details", { class: "block-chain-sql" });
    details.appendChild(el("summary", { text: n.query_truncated ? "SQL (cut)" : "SQL" }));
    details.appendChild(el("pre", { text: withheldDisplayText(n.query) }));
    item.appendChild(details);
  }
  return item;
}

/** The trees of one get_pg_blocking_tree answer, as a `.block-chain` div: one list per root, a notice when the depth limit cut one. */
export function drawPgBlockingTree(answer) {
  const host = el("div", { class: "block-chain" });
  if (answer.truncated) host.appendChild(noticeStrip("A chain is deeper than the tree draws, so its lowest levels are left off."));
  const roots = Array.isArray(answer.roots) ? answer.roots : [];
  for (const root of roots) {
    const list = el("ul", { class: "block-chain-tree" });
    list.appendChild(drawPgNode(root, true));
    host.appendChild(list);
  }
  return host;
}

/* What each opened row holds, by the row's own identity (server, event time, blocked session, database), so a grid that draws again
   (the page's refresh redraws every row) finds its chain still open and already read instead of closing it or reading it a
   second time. `body` is the one panel element: the read fills it in, whichever cell currently holds it. Oldest entries are
   dropped past MAX_ENTRIES so a long session does not keep every chain it ever opened. */
const entries = new Map();
const MAX_ENTRIES = 50;

function entryFor(key) {
  let entry = entries.get(key);
  if (!entry) {
    entry = { open: false, loaded: false, pending: false, body: el("div", { class: "block-chain-body plan-panel" }) };
    entries.set(key, entry);
    if (entries.size > MAX_ENTRIES) entries.delete(entries.keys().next().value);
  }
  return entry;
}

/** Reads into the entry's panel (once, until it has loaded). `spec` says what to read and how each answer is drawn:
 *  { loading, tool, params, draws(data) -> bool, drawn(data) -> Element, none, error }. */
async function load(entry, spec) {
  if (entry.loaded || entry.pending) return;
  entry.pending = true;
  const body = entry.body;
  body.textContent = "";
  body.appendChild(loadingStrip(spec.loading));
  let res;
  try {
    res = await readTool(spec.tool, spec.params);
  } catch (e) {
    res = { kind: "error", message: String((e && e.message) || e) };
  }
  entry.pending = false;
  body.textContent = "";
  const data = res && res.kind === "data" ? res.data : null;
  if (data && spec.draws(data)) {
    entry.loaded = true;
    body.appendChild(spec.drawn(data));
  } else if (res.kind === "empty" || (data && (data.status === "empty" || data.status === "unavailable"))) {
    entry.loaded = true;
    body.appendChild(emptyStrip((data && data.message) || res.message || spec.none));
  } else {
    body.appendChild(errorStrip((res && res.message) || spec.error));
  }
}

/** The button cell of one row: it reads once and shows the answer in a panel under the row (the stored-plan panel's placement,
 *  js/plan-row.js, not inside the last column), and hides it again. */
function actionCell(entry, spec, labels) {
  const host = el("div", { class: "plan-cell" });
  const draw = () => {
    while (host.firstChild) host.removeChild(host.firstChild);
    const button = el("button", {
      type: "button",
      class: "btn grid-tool",
      text: entry.open ? labels.hide : labels.show,
      "aria-expanded": entry.open ? "true" : "false",
      title: labels.title,
    });
    button.addEventListener("click", () => {
      entry.open = !entry.open;
      draw();
      if (entry.open) load(entry, spec);
    });
    host.appendChild(button);
    if (entry.open) dockPanelUnderRow(host, entry.body);
    else undockPanel(host);
  };
  draw();
  /* A row drawn again while its answer is open and not yet read (a refresh landed mid-read) joins the read in flight; one that
     is open and read just shows it. Neither starts a second read. */
  if (entry.open) load(entry, spec);
  return host;
}

/** The Block chain cell of one Blocking row. A row without its event time or blocked session has nothing to key the read on, so
 *  it is a dash. */
export function blockChainCell(server, row) {
  if (!row || row.event_time == null || row.event_time === "" || row.blocked_spid == null) return document.createTextNode("—");
  const ecid = row.blocked_ecid == null ? 0 : row.blocked_ecid;
  const entry = entryFor([server, row.event_time, row.blocked_spid, ecid, row.database_name || ""].join("|"));
  const params = { server, event_time: row.event_time, blocked_spid: row.blocked_spid, blocked_ecid: ecid };
  /* On an Azure SQL Database server two databases can hold one session id at one time (#13667). */
  if (row.database_name) params.database = row.database_name;
  return actionCell(entry, {
    loading: "Reading the block chain…",
    tool: "get_block_chain",
    params,
    draws: (data) => !!data.chain,
    drawn: drawBlockChain,
    none: NONE_TEXT,
    error: "The block chain could not be read.",
  }, { show: "Block chain", hide: "Hide block chain", title: "Show the lead blocker and the sessions it blocks, for this report" });
}

/** #12276: the Blocking tree cell of one PostgreSQL Blocking Chains row, keyed on the capture and root the row came from. `tool` is the read
 *  that rebuilds the trees (get_pg_blocking_tree), named by the tab that offers the action so the tab's registry lists it. A row with no
 *  capture time has nothing to key the read on, so it is a dash. */
export function pgBlockingTreeCell(server, row, tool) {
  if (!row || row.captured_at == null || row.captured_at === "") return document.createTextNode("—");
  /* One chain row per root per capture: the root pid keeps rows of one capture from sharing a panel and an open flag (#12309). A Lock
     Cycles row has no root pid, so its member pids tell two cycles of one capture apart (#12328). */
  const rowKey = row.root_pid != null ? row.root_pid : (Array.isArray(row.pids) ? row.pids.join(",") : "");
  const entry = entryFor(["pg", server, row.captured_at, rowKey].join("|"));
  return actionCell(entry, {
    loading: "Reading the blocking tree…",
    tool,
    params: { server, captured_at: row.captured_at },
    draws: (data) => data.status === "tree" && Array.isArray(data.roots),
    drawn: drawPgBlockingTree,
    none: "No blocking tree could be rebuilt for this capture.",
    error: "The blocking tree could not be read.",
  }, { show: "Blocking tree", hide: "Hide blocking tree", title: "Show every blocking tree of the capture this chain was sampled in" });
}

/** The column that carries the cell, in the shape the Blocking grid's other action columns use. */
export function blockChainColumn(server) {
  return {
    key: "block_chain_action",
    label: "Block chain",
    render: (row) => blockChainCell(server, row),
    sortable: false,
    filter: false,
    csv: false,
    copy: false,
  };
}

/** #12276: the column that carries the PostgreSQL cell, in the same shape. */
export function pgBlockingTreeColumn(server, tool) {
  return {
    key: "pg_blocking_tree_action",
    label: "Blocking tree",
    render: (row) => pgBlockingTreeCell(server, row, tool),
    sortable: false,
    filter: false,
    csv: false,
    copy: false,
  };
}
