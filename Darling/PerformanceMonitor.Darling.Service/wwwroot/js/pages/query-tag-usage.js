/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Query Tag Usage page (#5987): resource use rolled up by query tag, read through get_resource_use_by_tag. One table per section (plan cache,
 * Query Store, procedures, blocking reports, blocking snapshots, deadlocks), each with its tag rows, the `untagged` row and the section total.
 * The sections are NEVER added together (the plan cache and Query Store count the same executions, and procedures overlap both), so each table
 * stands alone and the page computes no figure: every number is the read's. The deadlock table says one deadlock counts once for each tag
 * among its processes. A click on a tag sends it back as the read's `tag` parameter, so the server answers with that tag's subtree; the
 * page never trims a list itself. Choosing Fleet omits the server, and the read answers with one block per server and a fleet line.
 * #8083: the page asks list_query_tags first; a store with no tag gets one line pointing at Manage Query Tags, and the by-tag read is not sent,
 * because every row of every section would be untagged. A block whose rows are all untagged is one line with the untagged figures, not a
 * two-row table whose untagged row repeats its total.
 * All server text reaches the DOM through el()/textContent.
 */

import { el, mount, clear, onPageLeave, readTool, readToolWithinKeptHistory, keptWindowStrip, loadingStrip, emptyStrip, claimBlockedBy, claimStrip, dataClaimStrip, noticeStrip, readErrorStrip, makeActivatable, fmtInt, fmtNum, retryOnceWhenBusy, busyRetryStrip, localTime, parseUtc } from "../util.js";

import { pageRangePicker, windowOfSpec } from "../page-range.js";
import { plainText } from "../plain-text.js";
import { relativeSpec } from "../time-range.js";
import { orderServers, displayNameFor } from "../server-order.js";

const DEFAULT_HOURS = 24;
const FLEET = "";

/** The section order and heading, as the read names them. */
export const SECTIONS = [
  { name: "plan_cache", title: "Plan cache" },
  { name: "query_store", title: "Query Store" },
  { name: "procedures", title: "Procedures" },
  { name: "blocking_reports", title: "Blocking reports" },
  { name: "blocking_snapshots", title: "Blocking snapshots" },
  { name: "deadlocks", title: "Deadlocks" },
];

/** #12363: the PostgreSQL section of the read. Its figures are counts of stored session samples, never CPU or time, so it is its own table under
    its own heading and the page adds it to no other section. It is in the read only when the scope holds a PostgreSQL target. */
export const PG_SECTION = { name: "pg_active_sessions", title: "PostgreSQL" };
export const PG_NOTE = "Counts of session samples in the window, not CPU or time.";

export const DEADLOCK_NOTE = "One deadlock counts once for each tag among its processes, so the deadlock rows do not add up to the total.";

/** #8083: the whole page when the store defines no query tag. The link opens Manage Query Tags, which creates one. */
export const NO_TAGS_TEXT = "No query tags are defined. Define one in Manage Query Tags to see resource use by tag.";
export const MANAGE_TAGS_HASH = "#/manage-query-tags";

/** The page's one line for a store with no query tag: the sentence, with the page that defines one as a link. */
export function noTagsStrip() {
  return el("div", { class: "strip empty no-tags" }, [
    "No query tags are defined. Define a tag and a rule in ",
    el("a", { href: MANAGE_TAGS_HASH, text: "Manage Query Tags" }),
    " to see resource use by tag.",
  ]);
}

/** The read's own sentence for a window with nothing to show (no work at all, or none under the tag), or null. Each section says itself when it was not served. */
export function nothingLine(data) {
  const text = String((data && data.message) || "").split("Sections not served:")[0].trim();
  return text ? emptyStrip(plainText(text)) : null;
}

/** #8083: whether list_query_tags answered that the store defines no tag: the empty envelope, or a data answer whose tag list is empty. */
export function storeHasNoTags(res) {
  if (!res) return false;
  if (res.kind === "empty") return true;
  return res.kind === "data" && !!res.data && Array.isArray(res.data.tags) && res.data.tags.length === 0;
}

const MEASURE_LABELS = {
  cpu_ms: "CPU (ms)",
  duration_ms: "Duration (ms)",
  logical_reads: "Logical reads",
  logical_writes: "Logical writes",
  executions: "Executions",
  peak_memory_pages: "Peak memory (pages)",
  blocked_ms: "Blocked (ms)",
  caused_ms: "Caused (ms)",
  blocked_reports: "Blocked reports",
  caused_reports: "Caused reports",
  blocked_snapshots: "Blocked snapshots",
  caused_snapshots: "Caused snapshots",
  deadlocks: "Deadlocks",
  processes: "Processes",
  active_session_samples: "Sampled active sessions",
  waiting_session_samples: "Of which waiting",
};

/** The page's state, kept across the 60 s rebuild. `tag` is the tag id (as text) the page is opened on, or "" for every tag. */
const state = { server: FLEET, spec: relativeSpec(DEFAULT_HOURS * 3600000), tag: "", tagLabel: "" };
let knownServers = [];
let pageSeq = 0;
let loadSeq = 0;
let pageAbort = null;
let loadAbort = null;
/* #6793: leaving the page (route() calls beginPageScope) aborts its reads, so a slow read does not run on after the user went elsewhere. */
onPageLeave(() => {
  if (pageAbort) pageAbort.abort();
  if (loadAbort) loadAbort.abort();
});

/** The label of a measure: its friendly name, or the key itself for one the page does not know. */
export function measureLabel(key) {
  return MEASURE_LABELS[key] || key;
}

/** The measure keys of a section block, in the order the read sent them (from the total, which every block carries). */
export function measureKeys(block) {
  const total = block && block.total && typeof block.total === "object" ? block.total : {};
  return Object.keys(total);
}

/**
 * One section block as table rows: each tag row (its subtree figures, and its tag id so a click can open it), then the `untagged` row when the
 * read sent one, then the section total. Nothing is computed here; a figure the read did not send is null and draws a dash.
 */
export function sectionRows(block) {
  const rows = [];
  for (const t of (block && block.tag_rows) || []) {
    rows.push({ kind: "tag", label: t.path || t.tag, tagId: t.tag_id, figures: t.subtree || {} });
  }
  if (block && block.untagged) rows.push({ kind: "untagged", label: "untagged", tagId: null, figures: block.untagged });
  if (block && block.total) rows.push({ kind: "total", label: block.total_scope === "tag_subtree" ? "Total (this tag)" : "Total", tagId: null, figures: block.total });
  return rows;
}

function fmtFigure(v) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  /* #7945: a figure under 0.1 keeps two significant digits (0.04), as fmtPlain does, so a small share never reads 0.0. */
  if (!Number.isInteger(n) && Math.abs(n) < 0.1) return n.toLocaleString(undefined, { maximumSignificantDigits: 2 });
  return Number.isInteger(n) ? fmtInt(n) : fmtNum(n, 1);
}

/** One section block as a table. A tag name is a button that opens that tag's subtree. */
export function sectionTable(block, onTag) {
  const keys = measureKeys(block);
  const head = el("tr", {}, [el("th", { text: "Tag" }), ...keys.map((k) => el("th", { class: "num", text: measureLabel(k) }))]);
  const body = sectionRows(block).map((r) => {
    const label =
      r.kind === "tag" && r.tagId != null
        ? el("span", { class: "tag-link", title: "Show this tag and its children", text: r.label })
        : el("span", { text: r.label });
    if (r.kind === "tag" && r.tagId != null) makeActivatable(label, () => onTag(r));
    return el(
      "tr",
      { class: r.kind === "total" ? "total-row" : r.kind === "untagged" ? "untagged-row" : null },
      [el("td", {}, [label]), ...keys.map((k) => el("td", { class: "num", text: fmtFigure(r.figures[k]) }))]
    );
  });
  /* #7479: a table with no scroll box of its own ran past the panel at 600 px (653 px of table in a 600 px page); in a .table-wrap it scrolls inside the panel. */
  return el("div", { class: "table-wrap" }, [el("table", { class: "data" }, [el("thead", {}, [head]), el("tbody", {}, body)])]);
}

/**
 * #8083: a block the read answered ok with no tag row, only the `untagged` row and the total: every row in it is untagged, so a table would say
 * the same figures twice. Under a tag filter there is no untagged row, so that block keeps its table.
 */
export function untaggedOnly(block) {
  return !!block && block.status === "ok" && Array.isArray(block.tag_rows) && block.tag_rows.length === 0
    && !!block.untagged && typeof block.untagged === "object" && !!block.total && typeof block.total === "object" && block.total_scope !== "tag_subtree";
}

/** The one line an untagged-only block draws in place of its table: every measure of the total, which can hold more than the untagged row (#13505). */
export function untaggedLine(block) {
  const keys = measureKeys(block);
  const same = keys.every((k) => block.untagged[k] === block.total[k]);
  return el("div", { class: "muted untagged-only", text: "Nothing here is tagged. " + (same ? "The total is all untagged: " : "Total: ") + keys.map((k) => measureLabel(k) + " " + fmtFigure(block.total[k])).join(", ") + "." });
}

/** #13505: the deadlocks read per call; a range with more sends scan_truncated and only the newest are summed. */
const DEADLOCK_SCAN_CEILING = 2000;

/** #13505: what the deadlock figures leave out: the graphs that count in the total only, and a scan that stopped at its ceiling. */
export function deadlockLimits(block, tagPicked) {
  const lines = [];
  const n = Number(block.unparsed_graphs);
  if (n > 0 && !tagPicked) lines.push(fmtInt(n) + (n === 1 ? " deadlock has no readable graph and counts" : " deadlocks have no readable graph and count") + " in the total only.");
  if (block.scan_truncated === true) lines.push("Only the newest " + fmtInt(DEADLOCK_SCAN_CEILING) + " deadlocks in the range were read.");
  return lines.map((text) => el("div", { class: "muted deadlock-limit", text }));
}

/** "the last 24 hours", "the last 7 days", or "this time range" when the window is not a plain preset. */
export function rangeText(hours) {
  const h = Number(hours);
  if (!(h > 0)) return "this time range";
  if (h > 48 && h % 24 === 0) return "the last " + h / 24 + " days";
  return "the last " + (h === 1 ? "hour" : h + " hours");
}

/** The read's own sentence for a section that is not plain data, in plain words: no status word in front of it. */
function statusLine(block) {
  if (!block || block.status === "ok" || block.status === "empty" || !block.message) return null;
  return el("div", { class: "muted", text: plainText(block.message) });
}

/** The section's source in words: the read names the relations it read, which the page has no use for (#6831). */
export function sourceText(source) {
  if (typeof source !== "string" || !source) return "";
  const s = source.trim();
  if (/^collect\.query_store_hash_daily \+ /.test(s)) return "daily and hourly Query Store tables, raw intervals for the edges";
  if (/^collect\.query_store_hash_hourly \+ /.test(s)) return "hourly Query Store table, raw intervals for the edges";
  if (s === "collect.query_store_interval_wide") return "Query Store intervals";
  if (s.endsWith("_io_hourly (hourly rollup)")) return "hourly rollup";
  if (s === "collect.pg_session_states") return "stored session samples";
  if (s === "collect.query_stats" || s === "collect.procedure_stats") return "raw collections";
  return plainText(s.replace(/collect\./g, "").replace(/_/g, " "));
}

/** The gap between two instants in whole minutes, or null when either is unreadable or the second is not later. */
function minutesBetween(fromIso, toIso) {
  const a = parseUtc(fromIso);
  const b = parseUtc(toIso);
  if (!a || !b || b <= a) return null;
  return Math.round((b.getTime() - a.getTime()) / 60000);
}

/**
 * #6831: what the hour buckets moved at a section's edges, said in the page's own clock and words. The read sends the same edges as a note
 * for an MCP caller (raw UTC stamps) and as fields (served_start, window_end, start_dropped_from, materialized_to, end_hour_counted_whole,
 * tier); this is built from the fields. Null when the section is not an hourly read or its edges did not move.
 */
export function edgesText(block) {
  if (!block || !block.window_edges_note || !(typeof block.tier === "string" && block.tier.includes("hourly"))) return null;
  const at = (v) => (typeof v === "string" && parseUtc(v) ? localTime(v) : null);
  const start = at(block.served_start);
  const end = at(block.window_end);
  const lead = (block.tier.includes("daily") ? "Daily and hourly data" : "Hourly data") + (block.tier.endsWith("+tail") ? ", with the raw intervals for the edges," : "");
  const sentences = [];
  if (start) sentences.push(lead + " from " + start + (end ? " to " + end : "") + ".");
  const gap = minutesBetween(block.start_dropped_from, block.served_start);
  const gapFrom = at(block.start_dropped_from);
  if (gap !== null && gap >= 60 && gapFrom && start) {
    /* The first bucket came hours after the window start: that is a span with no data, not a partial first hour. */
    sentences.push("The data from " + gapFrom + " to " + start + " is not included.");
  } else if (gap !== null) {
    sentences.push(gap < 1 ? "Less than a minute before the first full hour is not included." : "The " + gap + (gap === 1 ? " minute before the first full hour is" : " minutes before the first full hour are") + " not included.");
  }
  const built = at(block.materialized_to);
  if (built) sentences.push("The hourly rollup is built only up to " + built + ", so nothing after that is included.");
  else if (block.end_hour_counted_whole && end) sentences.push("The last hour is counted whole, so the data runs to " + end + ", past the end of the window.");
  else if (!end && !block.materialized_to && block.tier === "hourly") sentences.push("How far the hourly rollup is built is not known, so its end is not checked.");
  return sentences.length ? sentences.join(" ") : null;
}

/** #6865: why the section starts later than the window does, in the page's own clock. The same sentence as QueryTagRollupHashRoute.BacklogNote.
    hours_left_out is the size of the gap (whole hours from the window's first hour to the start, among them the hours the interval table's floor cut), backlog_hours_waiting the backlog hours inside it. */
export function backlogText(block) {
  const n = block.backlog_hours_waiting;
  const left = block.hours_left_out;
  const start = typeof block.effective_start === "string" && parseUtc(block.effective_start) ? localTime(block.effective_start) : null;
  return "The figures start " + (start ? "at " + start : "later") + ", which leaves out the first " + left + (left === 1 ? " hour" : " hours") + " of the window, because "
    + n + (n === 1 ? " hour" : " hours") + " in that part " + (n === 1 ? "is" : "are") + " still being built into the hourly Query Store table. The full window answers once they are built.";
}

/** A section with no rows in the window says so in one line; the table of zeros under it is not drawn. */
function isEmptyBlock(block) {
  return !!block && block.status === "empty";
}

/** #7376: a section (or one server's part of it) this server does not collect at all: its message is the whole answer, with no table of zeros under it. */
function isNotCollectedBlock(block) {
  return !!block && block.status === "not_collected";
}

/** #12948: a section whose range was not watched to its end is its sentence alone: a table of zeros would read as "none happened". */
function isUnwatchedBlock(block) {
  return !!block && !!block.window_state && !!block.message;
}

/** One section: its heading, then one table (a server) or one table per server with the fleet line (Fleet). */
export function sectionCard(section, block, onTag, range = "this time range", servers = []) {
  const parts = [el("h3", {}, [section.title, el("span", { class: "panel-sub", text: block && block.source ? " " + sourceText(block.source) : "" })])];
  if (!block) {
    parts.push(emptyStrip("The read sent no " + section.title + " section."));
    return el("div", { class: "panel", "data-section": section.name }, parts);
  }
  if (section.name === "deadlocks") parts.push(el("div", { class: "muted", text: DEADLOCK_NOTE }), ...deadlockLimits(block, !!state.tag));
  const pg = section.name === PG_SECTION.name;
  if (pg) parts.push(el("div", { class: "muted", text: PG_NOTE }));
  /* #12363: the PostgreSQL section's own sentence says why it is empty ("No active session samples in the window."). */
  const emptyText = (b) => (pg && b.message ? plainText(b.message) : "None in " + range + ".");
  /* #6794: an hourly-rollup section says which edges the hour buckets moved (the note names the materialization ceiling). */
  const edges = edgesText(block);
  /* #6865: the fleet read leaves out the hours that wait for the hourly builder, so the section is the newest span that needs none of them. */
  if (block.window_truncated === true && Number.isInteger(block.backlog_hours_waiting) && block.backlog_hours_waiting > 0 && Number.isInteger(block.hours_left_out) && block.hours_left_out > 0) parts.push(el("div", { class: "muted", text: backlogText(block) }));
  if (edges) parts.push(el("div", { class: "muted", text: edges }));
  else if (block.tier === "hourly" && block.window_end && parseUtc(block.window_end)) parts.push(el("div", { class: "muted", text: "Read from the hourly rollup up to " + localTime(block.window_end) + "." }));
  /* #13005: a Query Store window in the past says which interval it does not count, also when it has no rows. */
  if (typeof block.interval_note === "string" && block.interval_note) parts.push(el("div", { class: "muted", text: block.interval_note }));
  if (isUnwatchedBlock(block) && !Array.isArray(block.servers)) {
    parts.push(claimStrip(block.message));
    return el("div", { class: "panel", "data-section": section.name }, parts);
  }
  if (isEmptyBlock(block) && !Array.isArray(block.servers)) {
    parts.push(dataClaimStrip(block) || emptyStrip(emptyText(block)));
    return el("div", { class: "panel", "data-section": section.name }, parts);
  }
  /* An unwatched fleet section names one server; each server says its own sentence below. */
  const note = isUnwatchedBlock(block) ? null : statusLine(block);
  if (note) parts.push(note);
  /* #12363: an unavailable PostgreSQL section is its sentence alone, with no table of zeros and no per-server repeat of it. */
  if (pg && block.status === "unavailable" && !isUnwatchedBlock(block)) return el("div", { class: "panel", "data-section": section.name }, parts);
  if (isNotCollectedBlock(block) && !Array.isArray(block.servers)) return el("div", { class: "panel", "data-section": section.name }, parts);
  if (Array.isArray(block.servers)) {
    /* #7402: the sections run in the sidebar's order (favourites first, then the display name), through the one shared helper, not the connection key's order. */
    const row = (s) => (Array.isArray(servers) ? servers.find((r) => r && r.server_name === s.server) : undefined);
    const named = block.servers.map((s) => ({ s, server_name: s.server, display_name: displayNameFor(servers, s.server), server_id: row(s)?.server_id }));
    for (const { s } of orderServers(named)) {
      /* #6157: the heading is the display name of the server; the read names it by its connection key. */
      parts.push(el("h4", { text: displayNameFor(servers, s.server) }));
      if (isUnwatchedBlock(s)) {
        parts.push(claimStrip(s.message));
        continue;
      }
      if (isEmptyBlock(s)) {
        parts.push(dataClaimStrip(s) || emptyStrip(emptyText(s)));
        continue;
      }
      const sn = statusLine(s);
      if (sn) parts.push(sn);
      if (isNotCollectedBlock(s)) continue;
      parts.push(untaggedOnly(s) ? untaggedLine(s) : sectionTable(s, onTag));
    }
    if (block.fleet_total && !isNotCollectedBlock(block) && !isUnwatchedBlock(block)) {
      const keys = Object.keys(block.fleet_total);
      parts.push(
        el("div", { class: "fleet-total" }, [
          el("strong", { text: "Fleet total " }),
          el("span", { text: keys.map((k) => measureLabel(k) + " " + fmtFigure(block.fleet_total[k])).join(", ") }),
          /* #12948: a server that was not watched adds a zero nobody measured. */
          block.fleet_total_note ? el("span", { class: "muted", text: " (" + block.fleet_total_note + ")" }) : null,
        ])
      );
    }
  } else {
    parts.push(untaggedOnly(block) ? untaggedLine(block) : sectionTable(block, onTag));
  }
  return el("div", { class: "panel", "data-section": section.name }, parts);
}

/**
 * #12363: the page's section cards for one read. A SQL Server only read draws the six SQL Server sections as before. A read that holds the
 * PostgreSQL section draws it last, in its own table and unit, and leaves out a SQL Server section the read did not send (a PostgreSQL only
 * scope sends none, so six "the read sent no section" lines would only be noise).
 */
export function sectionCards(sections, onTag, range, servers) {
  const find = (name) => sections.find((b) => b && b.section === name) || null;
  const pgBlock = find(PG_SECTION.name);
  const cards = [];
  for (const s of SECTIONS) {
    const block = find(s.name);
    if (!block && pgBlock) continue;
    cards.push(sectionCard(s, block, onTag, range, servers));
  }
  if (pgBlock) cards.push(sectionCard(PG_SECTION, pgBlock, onTag, range, servers));
  return cards;
}

function currentWindow() {
  return windowOfSpec(state.spec) || windowOfSpec(relativeSpec(DEFAULT_HOURS * 3600000));
}

/** The read's parameters for the page's choices: no `server` for Fleet, no `tag` for every tag. */
export function readParams(w = currentWindow()) {
  const p = { hours: w.hours };
  if (w.asOf) p.as_of = w.asOf;
  if (state.server !== FLEET) p.server = state.server;
  if (state.tag) p.tag = state.tag;
  return p;
}

function serverRows(data) {
  if (Array.isArray(data)) return data;
  if (data && Array.isArray(data.servers)) return data.servers;
  return [];
}

function fillServers(sel) {
  clear(sel);
  const opts = [{ value: FLEET, label: "Fleet" }, ...knownServers.map((r) => ({ value: r.server_name, label: r.display_name || r.server_name }))];
  if (state.server !== FLEET && !opts.some((o) => o.value === state.server)) opts.push({ value: state.server, label: state.server });
  for (const o of opts) sel.appendChild(el("option", { value: o.value, text: o.label }));
  sel.value = state.server;
}

export function renderQueryTagUsage(main) {
  if (pageAbort) pageAbort.abort();
  if (loadAbort) loadAbort.abort();
  const controller = (pageAbort = new AbortController());
  const mine = ++pageSeq;
  const body = el("div", {}, [loadingStrip("Loading query tag usage…")]);
  const tagSlot = el("div", {});

  const rangePicker = pageRangePicker({
    read: "get_resource_use_by_tag",
    spec: state.spec,
    label: "Range",
    onChange: (spec) => {
      state.spec = spec;
      load();
    },
  }).picker;
  const serverSel = el("select", { class: "range-select-inline", "aria-label": "Server" });
  fillServers(serverSel);
  serverSel.addEventListener("change", () => {
    state.server = serverSel.value;
    load();
  });

  const openTag = (r) => {
    state.tag = String(r.tagId);
    state.tagLabel = r.label;
    load();
  };
  const clearTag = () => {
    state.tag = "";
    state.tagLabel = "";
    load();
  };

  mount(main, [
    el("div", { class: "page-head" }, [
      el("h2", { text: "Query Tag Usage" }),
      el("div", { class: "spacer" }),
      el("label", { class: "range-control" }, [el("span", { text: "Server" }), serverSel]),
      el("div", { class: "range-control" }, [el("span", { text: "Range" }), rangePicker.node]),
    ]),
    tagSlot,
    body,
  ]);

  async function load() {
    const ticket = ++loadSeq;
    if (loadAbort) loadAbort.abort();
    const signal = (loadAbort = new AbortController()).signal;
    const showTag = () =>
      mount(
        tagSlot,
        state.tag
          ? el("div", { class: "strip notice tag-subtree-strip" }, [
              el("span", { text: "Showing " + state.tagLabel + " and its children. " }),
              el("button", { type: "button", class: "btn small", text: "Show all tags", onClick: clearTag }),
            ])
          : []
      );
    showTag();
    mount(body, loadingStrip("Loading query tag usage…"));
    const w = currentWindow();
    /* #8083: the tag list first (a small read). A store with no tag gets the one line and no by-tag read: with nothing to compare, the fleet
       aggregation would only say that every section's untagged figure is its total. A failed list read is not shown; the by-tag read answers on its own. */
    const tagsRes = await readTool("list_query_tags", {}, signal);
    if (ticket !== loadSeq) return;
    if (tagsRes.kind === "aborted" || tagsRes.kind === "auth") return;
    if (storeHasNoTags(tagsRes)) {
      /* A tag the page was opened on is gone with the rest, so its "Showing ..." strip goes too. */
      state.tag = "";
      state.tagLabel = "";
      mount(tagSlot, []);
      return mount(body, noTagsStrip());
    }
    /* #13505: the picked tag is kept by its id, so its strip takes the path the tag has now. */
    const picked = state.tag && tagsRes.kind === "data" && Array.isArray(tagsRes.data && tagsRes.data.tags) ? tagsRes.data.tags.find((t) => String(t.tag_id) === state.tag) : null;
    if (picked && picked.path && picked.path !== state.tagLabel) {
      state.tagLabel = picked.path;
      showTag();
    }
    /* #6800: the fleet read is a long read once its history says so, so it can be refused busy while other long reads hold every
       slot. The page says so and asks once more after the Retry-After, instead of showing the refusal as a failure. */
    const res = await retryOnceWhenBusy(
      () => readToolWithinKeptHistory("get_resource_use_by_tag", readParams(w), signal),
      (seconds) => {
        if (ticket === loadSeq) mount(body, busyRetryStrip(seconds));
      },
      signal
    );
    /* The server list the headings are named from may still be on its way: wait for it so the first paint is not the keys. */
    await serversReady;
    if (ticket !== loadSeq) return;
    if (res.kind === "aborted" || res.kind === "auth") return;
    if (res.kind === "error") return mount(body, readErrorStrip(res.message));
    const data = res.data || {};
    const kept = keptWindowStrip(res);
    const sections = Array.isArray(data.sections) ? data.sections : [];
    const range = rangeText(w.hours);
    if (res.kind === "empty" && sections.length === 0) {
      const claim = claimBlockedBy(res);
      return mount(body, [kept, claim ? claimStrip(claim) : emptyStrip("None in " + range + ".")]);
    }
    const cards = sectionCards(sections, openTag, range, knownServers);
    mount(body, [
      kept,
      nothingLine(data) || noticeStrip("Each table is its own source and is never added to another: the plan cache and Query Store count the same executions."),
      ...cards,
    ]);
  }

  const serversReady = (async () => {
    const res = await readTool("list_servers", {}, controller.signal);
    if (mine !== pageSeq || res.kind !== "data") return;
    knownServers = orderServers(serverRows(res.data));
    fillServers(serverSel);
  })();
  load();
}
