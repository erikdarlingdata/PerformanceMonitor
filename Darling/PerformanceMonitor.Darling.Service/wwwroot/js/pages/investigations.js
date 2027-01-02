/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The Investigations page (#5904): the agent investigation requests the service opened, newest first, with the state
 * each one is in (open, claimed, reported, closed, expired). Two reads over /api/read, the answers of the MCP tools:
 * list_investigation_requests for the list (filtered by state and family by the read itself), and
 * get_investigation_reports for ONE request when a row is picked: its stored brief, its reports and its journal.
 *
 * Read only, except that a sign-in that can make changes may close an open, claimed or reported request with a reason (#6265, the
 * desktop Viewer's Close). Nothing here claims, releases or reports anything for an agent. The page draws exactly what
 * the read answered: the operator sees the full report and brief, as in the desktop viewer (mcp.dataDetail masks
 * agents over MCP only). A report is an agent's own claim, unreviewed and self-attributed, and the page says so.
 *
 * The list keeps the order the read gave (opened_at DESC, request_id) and the journal keeps its own (event_time
 * DESC, journal_id DESC). The filters, the picked request and the Close reason being typed live at MODULE scope, so the poll's
 * rebuild of the page shows the same choices, the same open request and the same reason (#7956).
 *
 * R4 (XSS): every value, the brief and the report text included, reaches the DOM as text through el()'s text path
 * (a <pre> or a cell), never as HTML.
 */

import { VIZ } from "../panels.js";
import { reportLinksCell } from "./alerts.js";
import { READ_FIELDS } from "../read-fields.js";
import { getSession } from "../views-api.js";
import { serverNamesForRows } from "../server-names.js";
import { canCloseState, closeRequest, writeAccess, limitLine, SIGN_IN_SENTENCE, CLOSE_REASON_MAX_LENGTH } from "../investigation-writes.js";
import { el, mount, onPageLeave, loadingStrip, emptyStrip, replyStrip, noticeStrip, listOnlyNote, errorStrip, readErrorStrip, readTool, apiGet, localTime, fmtHeld, makeRowPickable, rowsUnder } from "../util.js";

/** The states the list read takes; an empty value is every state. */
export const STATES = [
  { value: "", label: "All states" },
  { value: "open", label: "Open" },
  { value: "claimed", label: "Claimed" },
  { value: "reported", label: "Reported" },
  { value: "closed", label: "Closed" },
  { value: "expired", label: "Expired" },
];

/** The alert families the list read takes; an empty value is every family. */
export const FAMILIES = [
  { value: "", label: "All families" },
  { value: "blocking", label: "Blocking" },
  { value: "query_performance", label: "Query performance" },
  { value: "resources", label: "Resources" },
  { value: "availability", label: "Availability" },
  { value: "jobs", label: "Jobs" },
  { value: "self_monitor", label: "Self monitor" },
  { value: "security", label: "Security" },
  { value: "other", label: "Other" },
];

/** The most requests one list read returns (the read takes 1 to 100). */
export const LIST_LIMIT = 100;

/** The list's columns, from READ_FIELDS (once, for the page and for a notebook cell). claimed_by is the agent id; lease_until is when its live lease ends (the claim time itself is in the journal). */
const REQUEST_CATALOG_COLUMNS = READ_FIELDS.list_investigation_requests.table.columns;

/* #14157: (server_id, name) => shown name, set by the page's list read. REQUEST_COLUMNS is a constant, so its cells read it from here. */
let nameOf = (id, name) => name;

/* The registry's display name, or server_name for a row that has none. */
function plainName(row) {
  return (row && (row.display_name || row.server_name)) || "";
}

/** #8578: the name one request's Server cell and pane heading show, with the address when another server has the same name. */
export function serverLabel(row) {
  const name = plainName(row);
  return name && nameOf(row.server_id, name);
}

/** #8578: the host name a request was opened with, when it is not the display name: for the Server cell's title and the pane. Otherwise "". */
export function openedAsName(row) {
  return row && row.server_name && row.server_name !== plainName(row) ? String(row.server_name) : "";
}

/* #8578: the Server cell is one line under the stylesheet's name-cell cap (a 60 character host name made the table 1658 px wide in 978), with the
   host name the request was opened with in its title. Sort, Copy and the CSV read the same label the cell shows. */
const serverColumn = (c) => ({
  ...c,
  sortValue: serverLabel,
  copyValue: serverLabel,
  cellClass: () => "name-cell",
  render: (row) => {
    const label = serverLabel(row);
    const host = openedAsName(row);
    return el("span", { class: "clamp-text", title: label ? (host ? label + " (opened as " + host + ")" : label) : null, text: label || "—" });
  },
});

/* #8578: ten columns did not fit a 1280 px window (the grid was wider than its box by a screenful, so Agent, Lease until, Reported and Route were off
   screen). The grids that outgrow a window keep their less-read columns behind a column group: Lease until and Route sit in "Lease and route", off
   until its toggle is pressed, and Copy and the CSV carry them either way. */
export const LEASE_GROUP = "Lease and route";
const GROUPED = ["lease_until", "route_id", "claim_count", "expires_at"];
const claimsColumn = (c) => ({ ...c, render: (row) => (row.claim_count == null ? "—" : row.claim_count + " of 3") });
const practiceColumn = (c) => ({ ...c, render: (row) => (row.practice_of ? "Practice" : "") });
/* A hold explains a request that waits or expired. One that an agent claimed, or that is reported or closed, needs no such line. */
const heldText = (row) => (row.held_by && !row.held_by.released_at && (row.state === "open" || row.state === "expired") ? fmtHeld(row.held_by) : "");
const heldColumn = (c) => ({ ...c, sortValue: heldText, copyValue: heldText, render: heldText });
export const REQUEST_COLUMNS = REQUEST_CATALOG_COLUMNS.map((c) => {
  const shaped = c.key === "held_by" ? heldColumn(c) : c.key === "display_name" ? serverColumn(c) : c.key === "claim_count" ? claimsColumn(c) : c.key === "practice_of" ? practiceColumn(c) : c;
  return GROUPED.includes(c.key) ? { ...shaped, group: LEASE_GROUP } : shaped;
});

const ALERT_COLUMNS = [
  { key: "alert_time", label: "Time", format: "time" },
  { key: "metric_name", label: "Metric" },
];

/** The journal's columns, in the order the read gave them (newest first): the read's own, then the detail the page draws as text. */
export const JOURNAL_COLUMNS = [...READ_FIELDS.get_investigation_reports.table.columns, { key: "detail_text", label: "Detail", wrap: true }];

/** The text of one value: a string as it is, nothing as "", anything else as indented JSON (a masked field is an object). */
export function valueText(v) {
  if (v == null) return "";
  if (typeof v === "string") return v;
  try {
    return JSON.stringify(v, null, 2);
  } catch {
    return String(v);
  }
}

/**
 * The text of one evidence item. An agent sends key_numbers as a string, and the string is often JSON of its own, so printing the
 * item as JSON shows it with a second layer of escapes ("{\"sql_cpu\":...}", "-\u003E"). A key_numbers string that parses to an
 * object or an array is drawn as that object. One that does not parse is drawn as plain text on its own line, as typed.
 */
export function evidenceText(item) {
  if (item == null || typeof item !== "object" || Array.isArray(item) || typeof item.key_numbers !== "string") return valueText(item);
  let parsed = null;
  try {
    parsed = JSON.parse(item.key_numbers);
  } catch {
    parsed = null;
  }
  if (parsed !== null && typeof parsed === "object") return valueText({ ...item, key_numbers: parsed });
  const { key_numbers: typed, ...rest } = item;
  return valueText(rest) + "\nkey_numbers: " + typed;
}

/** When the request was claimed: the newest "claimed" event of its journal, or null when it was never claimed. */
export function claimedAt(journal, requestId) {
  let best = null;
  for (const j of journal || []) {
    if (!j || j.event !== "claimed") continue;
    if (j.request_id != null && String(j.request_id) !== String(requestId)) continue;
    if (best == null || String(j.event_time || "") > String(best)) best = j.event_time;
  }
  return best;
}

/** The journal rows of one request, each with its detail as text, in the order the read gave them. */
export function journalRows(data, requestId) {
  return rowsUnder(data, "journal")
    .filter((j) => j && (j.request_id == null || String(j.request_id) === String(requestId)))
    .map((j) => ({ ...j, detail_text: j.detail == null ? "" : valueText(j.detail) }));
}

/** The reports of one request, as the read gave them. */
export function reportRows(data, requestId) {
  return rowsUnder(data, "reports").filter((r) => r && String(r.request_id) === String(requestId));
}

/** The list read's parameters for the chosen filters. A blank choice is not sent. */
export function listParams(choices) {
  const p = { limit: LIST_LIMIT };
  if (choices.state) p.state = choices.state;
  if (choices.family) p.family = choices.family;
  return p;
}

const choices = { state: "", family: "", requestId: null };
/* #7956: the Close reason as typed for ONE request, with whether its box has the focus and where the caret is. The poll's rebuild draws
   the form from it, as Job History does for its job box. A successful close of its own request, the pane's Close button, a filter
   change and picking another request drop it. */
let closeDraft = null;
/* #7956: the requests whose close PUT is out. A form the poll draws while one is out has its button disabled, and a press on it sends
   nothing (the pressing set of proposals.js). */
const closing = new Set();
/* The newest Close form's nodes, so an answer that lands after the poll redrew the form reaches the form on the page. */
let closeNodes = null;
let pageSeq = 0;
let detailSeq = 0;
let pageAbort = null;
let detailAbort = null;
/* #6793: leaving the page (route() calls beginPageScope) aborts its reads. #7987: the reason box leaves with the page, so its draft is
   marked unfocused: the form drawn on return keeps the reason and does not take the focus. */
onPageLeave(() => {
  if (pageAbort) pageAbort.abort();
  if (detailAbort) detailAbort.abort();
  if (closeDraft) closeDraft.focused = false;
});

function select(label, options, value, onPick) {
  const sel = el("select", { "aria-label": label, class: "range-select-inline" }, options.map((o) => el("option", { value: String(o.value), text: o.label })));
  sel.value = value;
  sel.addEventListener("change", () => onPick(sel.value));
  return el("label", { class: "range-control" }, [el("span", { text: label }), sel]);
}

/** #7700: the sentence that replaces the Close form when the session's admin writes are off. */
const closeOffNote = (session) => listOnlyNote(!!session && session.managed_store === true, "requests are listed only", "To close one", true);

/* #6265: the Close form of one request, drawn only for a seat that can make changes and a request that can still be closed. The
   service checks the reason and the state again; a refusal's sentence is shown as the service wrote it. */
function closeForm(row, access, offNote) {
  if (access === "no" || !canCloseState(row.state)) return null;
  /* #7700: writes turned off on the store: the service refuses the close, so the form is not drawn and the section says why. */
  if (access === "off") return section("Close this request", [el("div", { class: "muted", "data-close-off": "1", text: offNote })]);
  if (access === "sign-in") return section("Close this request", [el("div", { class: "muted", "data-close-sign-in": "1", text: SIGN_IN_SENTENCE })]);
  const reason = el("input", { type: "text", "aria-label": "Reason for closing this request", "data-close-reason": "1", placeholder: "Why is this request being closed?" });
  if (closeDraft && String(closeDraft.requestId) === String(row.request_id)) reason.value = closeDraft.reason;
  const limit = limitLine(reason, CLOSE_REASON_MAX_LENGTH);
  const remember = (focused) => {
    closeDraft = { requestId: row.request_id, reason: reason.value, focused, caret: [reason.selectionStart, reason.selectionEnd] };
  };
  reason.addEventListener("input", () => { remember(true); limit.sync(); });
  reason.addEventListener("focus", () => remember(true));
  /* The rebuild removes this box, and the browser fires blur during the removal while the box is still connected, so the check waits a
     turn: a removed box leaves the focus to the box that replaces it. */
  reason.addEventListener("blur", () => setTimeout(() => { if (reason.isConnected) remember(false); }, 0));
  const status = el("div", { class: "muted", role: "status", "data-close-status": "1" });
  const button = el("button", { type: "button", class: "btn", "data-close-request": row.request_id, text: "Close request" });
  button.disabled = closing.has(row.request_id);
  button.addEventListener("click", async () => {
    if (closing.has(row.request_id)) return;
    closing.add(row.request_id);
    button.disabled = true;
    let out;
    try {
      out = await closeRequest(row.request_id, reason.value);
    } finally {
      closing.delete(row.request_id);
    }
    const now = closeNodes && String(closeNodes.requestId) === String(row.request_id) ? closeNodes : { button, status };
    now.button.disabled = false;
    if (out.message === null) return;
    now.status.textContent = out.message;
    if (out.ok) {
      /* #7987: only the closed request's own draft is dropped; a reason being typed for another request is kept for the re-read's form. */
      if (closeDraft && String(closeDraft.requestId) === String(row.request_id)) closeDraft = null;
      if (reloadList) await reloadList();
    }
  });
  closeNodes = { requestId: row.request_id, reason, button, status };
  return section("Close this request", [
    el("div", { class: "muted", text: "Closing ends the request for good and is recorded in its journal under your name. Give a reason." }),
    el("div", {}, [reason, button, limit.node]),
    status,
  ]);
}

/* #7956: once the pane is on the page, the reason box that had the focus before the rebuild gets it back, with its caret. */
function focusCloseReason() {
  if (!closeDraft || !closeDraft.focused || !closeNodes || String(closeNodes.requestId) !== String(closeDraft.requestId)) return;
  const box = closeNodes.reason;
  if (!box.isConnected) return;
  box.focus();
  if (closeDraft.caret && typeof box.setSelectionRange === "function") box.setSelectionRange(closeDraft.caret[0], closeDraft.caret[1]);
}

function section(title, children) {
  return el("div", { class: "inv-section" }, [el("strong", { text: title }), ...children]);
}

const feedbackRows = (rep) => (Array.isArray(rep.feedback) ? rep.feedback : []);

/* What one person said about the report (#14654). Feedback the read withheld has no author and says so in its own words. */
function feedbackBlock(f) {
  const said = [
    (f.author != null ? valueText(f.author) : "a person") + (f.verdict != null ? " said " + valueText(f.verdict) : ""),
    f.corrected_verdict != null ? "the verdict should be " + valueText(f.corrected_verdict) : null,
    f.recorded_at ? localTime(f.recorded_at) : null,
  ].filter(Boolean).join(", ");
  const notes = [
    f.missed_step != null ? "Missed step: " + valueText(f.missed_step) : null,
    f.comment != null ? "Comment: " + valueText(f.comment) : null,
    f.withheld != null ? valueText(f.withheld) : null,
  ].filter(Boolean);
  return el("div", {}, [el("strong", { text: "Feedback: " }), el("span", { text: said }), ...notes.map((n) => el("pre", { class: "jh-detail-message", text: n }))]);
}

function reportBlock(rep) {
  const found = rep.root_cause_found === true ? "Root cause found" : rep.root_cause_found === false ? "Root cause not found" : null;
  const head = [rep.agent_id ? "Agent " + rep.agent_id : null, rep.submitted_at ? "reported " + localTime(rep.submitted_at) : null, found]
    .filter(Boolean).join(", ");
  const parts = [el("div", { class: "muted", text: head })];
  if (rep.verdict != null) parts.push(el("div", {}, [el("strong", { text: "Verdict: " }), el("span", { text: valueText(rep.verdict) })]));
  if (rep.summary != null) parts.push(el("div", {}, [el("strong", { text: "Summary: " }), el("pre", { class: "jh-detail-message", text: valueText(rep.summary) })]));
  if (rep.root_cause != null) parts.push(el("div", {}, [el("strong", { text: "Root cause: " }), el("pre", { class: "jh-detail-message", text: valueText(rep.root_cause) })]));
  /* #10245: the submitting agent's dated corrections, oldest first as the read gives them, beside the report they correct. The report
     above is never rewritten. The text reaches the DOM as text, as the report's does; a correction the read withheld says so. */
  const corrections = Array.isArray(rep.corrections) ? rep.corrections : [];
  for (const c of corrections) {
    parts.push(el("div", {}, [
      el("strong", { text: "Correction, " + localTime(c.corrected_at) + ": " }),
      el("pre", { class: "jh-detail-message", text: c.withheld != null ? valueText(c.withheld) : valueText(c.text) }),
    ]));
  }
  for (const f of feedbackRows(rep)) parts.push(feedbackBlock(f));
  /* #6004: the evidence arrives as verified and inferred lists (items stored before the basis was required are unlabelled);
     a store that sends one list keeps the old block. */
  const evidenceLists = [
    ["Evidence, verified", rep.evidence_verified],
    ["Evidence, inferred", rep.evidence_inferred],
    ["Evidence, unlabelled", rep.evidence_unlabelled],
    ["Evidence", rep.evidence],
  ];
  for (const [title, list] of evidenceLists) {
    const items = Array.isArray(list) ? list : [];
    if (items.length) {
      parts.push(el("div", {}, [el("strong", { text: title + " (" + items.length + "): " }), ...items.map((e) => el("pre", { class: "jh-detail-message", text: evidenceText(e) }))]));
    }
  }
  const queries = Array.isArray(rep.queries_run) ? rep.queries_run : [];
  if (queries.length) {
    parts.push(el("div", {}, [el("strong", { text: "Queries run (" + queries.length + "): " }), ...queries.map((q) => el("pre", { class: "jh-detail-message", text: valueText(q) }))]));
  }
  const links = reportLinksCell(rep.links);
  if (links) parts.push(el("div", {}, [el("strong", { text: "Links: " }), links]));
  if (rep.family_of != null) parts.push(el("div", {}, [el("strong", { text: "Family of: " }), el("span", { text: valueText(rep.family_of) })]));
  return el("div", { class: "inv-report" }, parts);
}

/* The pane under the list for one request, from its get_investigation_reports answer. */
function detailPane(row, data, access, single, offNote) {
  const reports = reportRows(data, row.request_id);
  const journal = journalRows(data, row.request_id);
  const claimed = claimedAt(journal, row.request_id);
  const facts = [
    "State " + row.state + (row.closed_reason ? " (" + row.closed_reason + ")" : ""),
    row.claimed_by ? "agent " + row.claimed_by : "no agent",
    claimed ? "claimed " + localTime(claimed) : "never claimed",
    row.reported_at ? "reported " + localTime(row.reported_at) : "not reported",
    heldText(row),
  ].filter(Boolean).join(", ");
  const parts = [
    el("div", { class: "jh-detail-head" }, [
      el("strong", { class: "jh-detail-title", tabindex: "-1", text: "Request on " + (serverLabel(row) || "?") + " (" + (row.family || "?") + ")" }),
      single ? null : el("button", { type: "button", class: "jh-detail-close", text: "Close", onClick: () => { choices.requestId = null; closeDraft = null; mount(slot, []); } }),
    ].filter(Boolean)),
    el("div", { class: "muted", text: facts }),
  ];
  /* #8578: the name the request was opened with, when it is not the name the heading shows (the Server cell keeps it in its title). */
  const opened = openedAsName(row);
  if (opened) parts.push(el("div", { class: "muted", text: "Opened as " + opened }));

  const closer = closeForm(row, access, offNote);
  if (closer) parts.push(closer);

  const alerts = data && Array.isArray(data.alerts) ? data.alerts : [];
  parts.push(section("Alerts", [VIZ.table({ alerts }, { id: "investigation-alerts", rowsKey: "alerts", columns: ALERT_COLUMNS, emptyText: "No alerts on this request." })]));

  if (reports.length) {
    parts.push(noticeStrip("An agent wrote this report" + (reports.some((r) => feedbackRows(r).length) ? ". The feedback people gave it is shown with it." : ", and nobody has reviewed it.")));
    parts.push(section("Report" + (reports.length > 1 ? "s" : ""), reports.map(reportBlock)));
  } else {
    parts.push(section("Report", [emptyStrip("No agent has reported on this request.")]));
  }

  if (data && data.brief != null) {
    const level = data.brief && data.brief.data_detail ? " (data detail: " + data.brief.data_detail + ")" : "";
    parts.push(section("Stored brief" + level, [el("pre", { class: "jh-detail-message", text: valueText(data.brief) })]));
  } else {
    parts.push(section("Stored brief", [emptyStrip("No brief yet: the brief is composed when an agent claims the request.")]));
  }

  const jparts = [];
  if (data && data.journal_truncated && journal.length) jparts.push(noticeStrip("Showing the newest " + journal.length + " journal rows; older ones are not listed."));
  jparts.push(VIZ.table({ journal }, { id: "investigation-journal", rowsKey: "journal", columns: JOURNAL_COLUMNS, emptyText: "No journal rows for this request." }));
  parts.push(section("Journal", jparts));
  return parts;
}

let slot = null;
let reloadList = null;

/* #8578: a picked request's pane sits under a list that can be most of the window tall, so a pick scrolled nothing into view and the pane
   appeared below the fold. After a pick the pane's heading is scrolled to and takes the focus; the poll's rebuild of an open pane does not. */
function revealPane() {
  const heading = slot && typeof slot.querySelector === "function" ? slot.querySelector(".jh-detail-title") : null;
  if (!heading) return;
  heading.focus({ preventScroll: true });
  if (typeof heading.scrollIntoView === "function") heading.scrollIntoView({ block: "start" });
}

async function loadDetail(row, reveal = false) {
  const ticket = ++detailSeq;
  if (detailAbort) detailAbort.abort();
  const signal = (detailAbort = new AbortController()).signal;
  mount(slot, [loadingStrip("Loading this request…")]);
  const [res, session] = await Promise.all([readTool("get_investigation_reports", { request_id: row.request_id }, signal), getSession()]);
  if (ticket !== detailSeq) return;
  if (res.kind === "aborted" || res.kind === "auth") return;
  if (res.kind === "error") return mount(slot, [readErrorStrip(res.message)]);
  if (res.kind === "empty") return mount(slot, [replyStrip(res, "This request has no stored report or journal.")]);
  try {
    mount(slot, detailPane(row, res.data || {}, writeAccess(session), false, closeOffNote(session)));
    focusCloseReason();
    if (reveal) revealPane();
  } catch (e) {
    mount(slot, [errorStrip("Could not draw this request: " + (e && e.message ? e.message : String(e)))]);
  }
}

/** #6979: the request id in the query of #/investigations?request=<id>, trimmed, or "" when there is none (the page is then the list). */
export function requestIdFromQuery(query) {
  const id = new URLSearchParams(query || "").get("request");
  return id ? id.trim() : "";
}

/** The agent changes columns of the one-request page. */
export const REQUEST_CHANGE_COLUMNS = [
  { key: "called_at_utc", label: "Called" },
  { key: "tool", label: "Tool" },
  { key: "kind", label: "Kind" },
  { key: "result", label: "Result" },
  { key: "undone_by", label: "Undone by" },
];

/* The rows are GET /api/agent-changes?request=<id>: the service filters by request_id and lists up to 200 of that request's changes, newest first (AgentChangesLimit), and one request makes far fewer (#6979). */
function changesSection(res) {
  const link = el("a", { href: "#/admin/agent-changes", text: "Open the Agent Changes tab" });
  if (res.kind === "error") return section("Agent Changes", [errorStrip("Could not read the agent changes: " + res.message), link]);
  if (res.kind !== "data") return section("Agent Changes", [replyStrip(res, "The agent changes are not available."), link]);
  const changes = res.data && Array.isArray(res.data.changes) ? res.data.changes : [];
  if (!changes.length) return section("Agent Changes", [emptyStrip("No agent change on this request."), link]);
  return section("Agent Changes (" + changes.length + ")", [
    VIZ.table({ changes }, { id: "request-agent-changes", rowsKey: "changes", columns: REQUEST_CHANGE_COLUMNS, emptyText: "No agent changes." }),
    el("div", { class: "muted", text: "To undo, use the Agent Changes tab." }),
    link,
  ]);
}

/* #6979: #/investigations?request=<id>, the link a report notice carries. One request on its own: its report, brief, journal and
   its agent changes, or one plain line when the id is not a request. It reads only; a change happens after a click on a button. */
function renderOneRequest(main, requestId) {
  if (pageAbort) pageAbort.abort();
  const signal = (pageAbort = new AbortController()).signal;
  ++pageSeq;
  slot = el("div", { class: "jh-detail" });
  mount(main, [
    el("div", { class: "page-head" }, [
      el("h2", { text: "Investigations" }),
      el("div", { class: "spacer" }),
      el("a", { href: "#/investigations", text: "All requests" }),
    ]),
    slot,
  ]);

  async function load() {
    const mine = ++pageSeq;
    mount(slot, [loadingStrip("Loading this request…")]);
    const [res, session, changes, names] = await Promise.all([
      readTool("get_investigation_reports", { request_id: requestId }, signal),
      getSession(),
      apiGet("/api/agent-changes?request=" + encodeURIComponent(requestId), signal),
      serverNamesForRows(),
    ]);
    if (mine !== pageSeq || res.kind === "aborted" || res.kind === "auth") return;
    nameOf = names;
    if (res.kind === "error") return mount(slot, [readErrorStrip(res.message)]);
    /* An id that is not a request: the read answers not_found with a sentence, which is shown as it is. */
    if (res.kind === "empty") return mount(slot, [replyStrip(res, "No investigation request has this id.")]);
    const data = res.data || {};
    const row = rowsUnder(data, "requests").find((r) => r && String(r.request_id).toLowerCase() === requestId.toLowerCase());
    if (!row) return mount(slot, [emptyStrip("No investigation request has the id " + requestId + ".")]);
    if (changes.kind === "aborted" || changes.kind === "auth") return;
    try {
      mount(slot, [...detailPane(row, data, writeAccess(session), true, closeOffNote(session)), changesSection(changes)]);
      focusCloseReason();
    } catch (e) {
      mount(slot, [errorStrip("Could not draw this request: " + (e && e.message ? e.message : String(e)))]);
    }
  }

  reloadList = load;
  load();
}

export function renderInvestigations(main, requestId) {
  if (requestId) return renderOneRequest(main, requestId);
  if (pageAbort) pageAbort.abort();
  const signal = (pageAbort = new AbortController()).signal;
  ++pageSeq;
  const body = el("div", {}, [loadingStrip("Loading investigation requests…")]);
  slot = el("div", { class: "jh-detail" });

  /* #7957: the open request is dropped and its pane emptied when a filter changes and when a re-read's list no longer holds it, as after a
     Close under a State filter: the closed request no longer matches, so a pane still offering its Close form would be for a request
     that is already closed. #8007: a detail read still out for the dropped request is discarded with it, or its answer would draw the pane,
     Close form included, for a request the page no longer has picked. */
  const dropRequest = () => {
    choices.requestId = null;
    closeDraft = null;
    ++detailSeq;
    if (detailAbort) detailAbort.abort();
    mount(slot, []);
  };
  const reload = () => {
    dropRequest();
    load();
  };
  const state = select("State", STATES, choices.state, (v) => { choices.state = v; reload(); });
  const family = select("Family", FAMILIES, choices.family, (v) => { choices.family = v; reload(); });
  mount(main, [
    el("div", { class: "page-head" }, [el("h2", { text: "Investigations" }), el("div", { class: "spacer" }), state, family]),
    el("div", { class: "muted", text: "Requests opened for agents, newest first. Pick one to read its report and journal." }),
    body,
    slot,
  ]);

  async function load() {
    const mine = ++pageSeq;
    mount(body, loadingStrip("Loading investigation requests…"));
    const [res, names] = await Promise.all([readTool("list_investigation_requests", listParams(choices), signal), serverNamesForRows()]);
    if (mine !== pageSeq || res.kind === "aborted" || res.kind === "auth") return;
    nameOf = names;
    if (res.kind === "error") return mount(body, readErrorStrip(res.message));
    if (res.kind === "empty") {
      dropRequest();
      return mount(body, replyStrip(res, "No investigation requests."));
    }
    const data = res.data || {};
    const rows = rowsUnder(data, "requests");
    if (!rows.length) {
      dropRequest();
      return mount(body, emptyStrip("No investigation requests."));
    }
    const onRow = (r, tr, cols) => {
      if (!r) return;
      tr.setAttribute("title", "Show this request's report and journal");
      makeRowPickable(tr, () => {
        if (closeDraft && String(closeDraft.requestId) !== String(r.request_id)) closeDraft = null;
        choices.requestId = r.request_id;
        loadDetail(r, true);
      }, cols);
    };
    const parts = [];
    if (data.truncated) parts.push(noticeStrip("Showing the newest " + rows.length + " requests; older ones are not listed. Narrow the state or family."));
    parts.push(el("div", { class: "muted", text: rows.length + " requests shown" }));
    parts.push(VIZ.table(data, { id: "investigations", rowsKey: "requests", columns: REQUEST_COLUMNS, groups: [LEASE_GROUP], defaultGroups: [], onRow, emptyText: "No investigation requests." }));
    mount(body, parts);
    const keep = choices.requestId ? rows.find((r) => String(r.request_id) === String(choices.requestId)) : null;
    if (keep) loadDetail(keep);
    else dropRequest();
  }

  reloadList = load;
  load();
}
