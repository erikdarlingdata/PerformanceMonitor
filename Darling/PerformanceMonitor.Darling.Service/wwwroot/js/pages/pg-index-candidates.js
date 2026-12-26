/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #12277: the "Index candidates" grid on a PostgreSQL server's Storage tab. It lists what get_pg_index_candidates ranks: the index to build,
 * the statements it serves, where the suggestion came from and the figures the read returns. It is read-only. The hypothetical index check
 * runs SQL on the monitored server, so it stays in the Viewer: this page has no checkbox and no button, only a note that says where it is.
 *
 * Only util.js, plain-text.js, pg-grid-text.js and pg-xmin-text.js are imported, so the helpers run under Node with a small fake DOM. The table drawer is handed in (see indexCandidatesRender).
 */
import { el, captionStrip } from "../util.js";
import { plainText, ENGINE_GATE_MARK } from "../plain-text.js";
import { pgOnlyCyclesText } from "../pg-grid-text.js";
import { pgXminClearedText, pgXminNoRowsText } from "./pg-xmin-text.js";

/** The sentence under the grid. It names the Viewer panel and the button, and offers nothing to click here. It is a caption (what this page leaves to the Viewer), not a caveat about the data. */
export const PG_INDEX_CANDIDATES_VIEWER_NOTE =
  "To check whether the planner would use these indexes, select them in the Viewer's Index candidates panel and choose Check selected.";

/** The label of each source the read names (its `sources[].name`). A name this page does not know is shown as the read wrote it. */
const SOURCE_LABELS = {
  qualstats: "Sampled predicates (pg_qualstats)",
  fk: "Foreign keys without an index",
};

/** What each source state the read can answer with means, in the words of a sentence that follows the source name. "used" says nothing. */
const SOURCE_STATE_TEXT = {
  empty: "was read clean and found nothing",
  unavailable: "gave no answer for this range, so this is not an all-clear",
  not_collected: "is not collected on this server",
  precondition: "is waiting on a setup step on the monitored server",
};

/** The read's reason for a source with no stored samples. It repeats the state's words and names a table and a collector. */
const NO_SAMPLES_REASON = /^No \S+ row in the window and no clean run of the /;

/** Overlap with an index the table already has, as words. `none` and `unknown` are different answers: unknown means the store holds no index row for the table. */
const OVERLAP_TEXT = {
  none: "No existing index overlaps it",
  same: "An existing index has the same columns",
  covered_by: "An existing index already covers it",
  covers: "It would cover an existing index",
  unknown: "Not known: no stored index rows for this table",
};

const sourceLabel = (name) => (typeof name === "string" && SOURCE_LABELS[name]) || String(name ?? "");

/** A figure the read returned as a number, else null. A missing figure stays null so the grid draws a dash, never a 0. */
const figure = (v) => (typeof v === "number" && Number.isFinite(v) ? v : null);

const text = (v) => (typeof v === "string" && v !== "" ? v : null);

/** A reason as a sentence: an engine's own error text often has no period, and the next source's sentence follows it. */
const closed = (t) => (/[.!?]$/.test(t.trimEnd()) ? t : t.trimEnd() + ".");

/** The columns the read named, as one list. */
export function columnsText(columns) {
  return Array.isArray(columns) && columns.length ? columns.join(", ") : null;
}

/** "database.schema.table" from the parts that are present. A predicate with no database name still names its table. */
export function tableText(c) {
  const parts = [c && c.database, c && c.schema, c && c.table].filter((p) => typeof p === "string" && p !== "");
  return parts.length ? parts.join(".") : null;
}

/** The sources of a candidate, in the words of the note above. */
export function sourcesText(sources) {
  return Array.isArray(sources) && sources.length ? sources.map(sourceLabel).join(" and ") : null;
}

/** The statements a candidate serves: each query id with its sampled executions, then how many more the read did not list. Null for none. */
export function servedText(c) {
  const listed = Array.isArray(c && c.queries_served) ? c.queries_served : [];
  if (!listed.length) return null;
  const parts = listed.map((q) => {
    const runs = figure(q.sampled_executions);
    return runs == null ? String(q.queryid) : String(q.queryid) + " (" + runs.toLocaleString("en-US") + " sampled)";
  });
  const total = figure(c.queries_served_total);
  const more = total != null && total > listed.length ? total - listed.length : 0;
  return parts.join(", ") + (more > 0 ? ", and " + more.toLocaleString("en-US") + " more" : "");
}

/** The overlap of a candidate, in words. Null when the read gave none, so a row never claims "no overlap" it was not told. */
export function overlapText(overlap) {
  if (!overlap || typeof overlap.kind !== "string") return null;
  const base = OVERLAP_TEXT[overlap.kind] || overlap.kind;
  return text(overlap.index) ? base + ": " + overlap.index : base;
}

/**
 * One ranked candidate of the read as one grid row. Every figure comes from the read as it is: a missing one is null (the grid draws a dash),
 * a table that takes no writes in the sample is a measured 0 and stays 0, and nothing is computed here.
 */
export function candidateRow(c) {
  const evidence = (c && c.evidence) || {};
  const cost = c && c.write_cost;
  return {
    rank: figure(c && c.rank),
    table: tableText(c),
    columns: columnsText(c && c.columns),
    create_statement: text(c && c.create_statement),
    served: servedText(c),
    sources: sourcesText(c && c.sources),
    rows_filtered: figure(evidence.rows_filtered),
    filtered_pct: figure(evidence.filtered_pct),
    sample_rate: figure(evidence.sample_rate),
    table_bytes: figure(evidence.table_bytes),
    constraint: text(evidence.constraint),
    overlap: overlapText(c && c.overlap),
    writes_per_day: figure(cost && cost.ins_upd_del_per_day),
    hot_update_share: figure(cost && cost.hot_update_share),
  };
}

/** The grid's rows, in the order the read ranks them. */
export function candidateRows(candidates) {
  return Array.isArray(candidates) ? candidates.map(candidateRow) : [];
}

/**
 * The sentence about the sources that did not give a clean answer, shown over the grid when the read carries candidates from the other source.
 * Every state the read can answer with has its words, and a source that was used says nothing. The read's own reason follows the words.
 * Null when every source was used and nothing warned.
 */
export function sourceNotesText(data) {
  const lines = [];
  for (const s of (data && Array.isArray(data.sources) ? data.sources : [])) {
    if (!s || s.state === "used") continue;
    const words = SOURCE_STATE_TEXT[s.state] || "answered " + String(s.state);
    /* #12934: each reason is put into words by itself, so an engine sentence in one cannot replace the whole note. */
    const reason = missReason(s);
    lines.push(sourceLabel(s.name) + " " + words + "." + (reason ? " " + closed(reason) : ""), ...dailyCaptureLines(data, s));
  }
  lines.push(...newWarnings(data, lines));
  return lines.length ? lines.join(" ") : null;
}

/** Why a short range can hold no foreign key capture, as a list of one line, or of none when that does not explain the source's state. */
function dailyCaptureLines(data, s) {
  return s.name === "fk" && s.state === "unavailable" && data.hours_back <= 24 && !String(s.reason).startsWith("The stored read failed")
    ? ["The foreign key capture runs once a day unless its schedule was changed, so a short range can hold none."]
    : [];
}

/** The answer's warnings that the lines above do not say already. */
function newWarnings(data, lines) {
  const said = lines.join(" ");
  return (data && Array.isArray(data.warnings) ? data.warnings : []).filter((w) => text(w) && !said.includes(plainText(w)) && !said.includes(w));
}

/** The reason of a source, on a page with candidates and on one without. The words before it say it is not an all-clear, so a reason does not say it again. */
function missReason(s) {
  const said = text(s.reason);
  /* `empty` needs none: the read filters rows the collector stored, so "stored nothing" in its reason can be untrue. */
  if (!said || s.state === "empty") return null;
  if (NO_SAMPLES_REASON.test(said)) return "Nothing was collected for it in this window. Check the Collectors panel.";
  /* An engine gap's sentence, which plainText reduces to one general line, holds the reason: the extension, or else the text before the mark. */
  const extension = /(does not offer|cannot load) the (.+?) extension/.exec(said);
  if (s.state === "not_collected" && extension) return "This engine " + extension[1] + " the " + extension[2] + " extension, and no setup step adds it.";
  const gap = said.indexOf(ENGINE_GATE_MARK);
  return plainText(gap > 0 ? said.slice(0, gap).trimEnd() : said).split(", so this is not an all-clear").join("");
}

/**
 * #12989: what the page says for an answer with no candidate, in place of the read's message, which points an MCP reader at `sources`. Each source
 * and its reason follow the lead. Null for an answer that names no source, so the read's own message stays.
 */
export function noCandidateText(data) {
  if (!data || !Array.isArray(data.sources) || !data.sources.length) return null;
  const lines = [data.status === "empty" ? "No index candidate in this window." : "No index candidate in this window, and this is not an all-clear."];
  for (const s of data.sources) {
    if (!s || s.state === "used") continue;
    /* `unavailable` covers a range with no capture yet, a failed capture and a failed store read, so the words claim none of them. */
    const words = s.state === "unavailable" ? "gave no answer for this range" : SOURCE_STATE_TEXT[s.state] || "answered " + String(s.state);
    const reason = missReason(s);
    lines.push(sourceLabel(s.name) + " " + words + "." + (reason ? " " + closed(reason) : ""), ...dailyCaptureLines(data, s));
  }
  lines.push(...newWarnings(data, lines));
  return lines.join(" ");
}

/** #12989: a Custom View cell of the index candidates read, saved or in the editor's preview, words an answer with no candidate as the Storage tab does.
    #13180: a cell of the xmin horizon read words an answer with no current holder as the Vacuum tab does. */
export function withEmptyText(cell) {
  if (cell && cell.read === "get_pg_xmin_horizon") return { ...cell, noRowsFrom: cell.viz === "table" ? pgXminNoRowsText : pgXminClearedText };
  if (cell && cell.read === "get_pg_blocking") return { ...cell, noRowsFrom: (data) => pgOnlyCyclesText(data) };
  return cell && cell.read === "get_pg_index_candidates" ? { ...cell, emptyFrom: noCandidateText } : cell;
}

export const PG_INDEX_CANDIDATE_COLUMNS = [
  { key: "rank", label: "Rank", format: "int" },
  { key: "table", label: "Table" },
  { key: "columns", label: "Columns" },
  { key: "create_statement", label: "Index To Build", clamp: true, mono: true },
  { key: "served", label: "Statements It Serves", clamp: true },
  { key: "sources", label: "Source" },
  { key: "rows_filtered", label: "Rows Filtered", format: "int", hint: "Rows the sampled predicates discarded, summed over the statements. A dash means no sampled predicate named this candidate." },
  { key: "filtered_pct", label: "Filtered", format: "pct", hint: "Rows discarded as a share of the rows evaluated. A dash means no predicate named it or no row was evaluated." },
  { key: "sample_rate", label: "Sample Rate", format: "num2", hint: "The lowest sample rate of the predicates behind it. The counts are not scaled up by it." },
  { key: "table_bytes", label: "Table Size", format: "bytes", hint: "The referencing table's size, from the foreign key capture. A dash means no foreign key named this candidate." },
  { key: "constraint", label: "Foreign Key" },
  { key: "overlap", label: "Existing Indexes" },
  { key: "writes_per_day", label: "Writes / Day", format: "int", hint: "Inserts, updates and deletes per day on the table. A dash means the table's write counters could not be read." },
  { key: "hot_update_share", label: "HOT Update Share", format: "pct", hint: "The share of updates that were heap-only tuple updates, which cost an index nothing." },
];

/**
 * The panel's `render`: the shipped table drawer, then the one note that says where the check lives. `drawTable` is the table viz of panels.js
 * (VIZ.table), handed in so this file needs nothing but util.js. The grid has no selection column and no button.
 */
export function indexCandidatesRender(drawTable) {
  return (data, desc) => el("div", {}, [drawTable(data, desc), captionStrip(PG_INDEX_CANDIDATES_VIEWER_NOTE)]);
}
