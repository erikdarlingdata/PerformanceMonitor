/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* Short cell values for the PostgreSQL grids whose rows carry a paragraph (#6154).

   The PostgreSQL reads write one explanatory sentence or paragraph per row (bloat_finding, droppability_finding, cost_finding,
   last_scan_note, skipped_reason). An MCP client needs all of it, so the reads keep it. A grid cell cannot hold it: the row grows
   to 300 to 500 px. The grid therefore shows the short word from here and opens the full text on a click (the column's
   `detailKey`); text that is the same for every row sits in the column header's tooltip (`hint`).

   Each rule matches the START of the sentence the read writes. A sentence none of them knows keeps its own first words, so a new
   sentence in the read never shows as a blank cell. */

const RULES = {
  bloat: [
    [/^Estimated bloat is low/i, "Low"],
    [/^Estimated bloat is moderate/i, "Moderate"],
    [/^Estimated bloat is high/i, "High"],
  ],
  droppability: [
    [/^INVALID index/, "Invalid"],
    [/^Backs the PRIMARY KEY/, "No, primary key"],
    [/^Backs a UNIQUE or EXCLUSION/, "No, constraint"],
    [/^This is a UNIQUE index that backs no constraint/, "No, uniqueness"],
    [/^This index is the table's REPLICA/, "No, replica identity"],
    [/^Not enough history/, "Too early"],
    [/^In use/, "No, in use"],
    [/^No scans recorded/, "Candidate"],
  ],
  lastScan: [[/^No last-scan timestamp/, "None recorded"]],
  /* get_pg_database_stats writes the same three paragraphs on every row, so a cell shows the verdict word and the paragraph opens on a click (#7410). */
  spill: [
    [/^No temp files/, "None"],
    [/^This database wrote temp files[\s\S]*?A handful of very large/, "Few, very large files"],
    [/^This database wrote temp files[\s\S]*?Mid-sized spill files/, "Mid-sized files"],
    [/^This database wrote temp files[\s\S]*?Many small spill files/, "Many small files"],
  ],
  cache: [
    [/^No block accesses/, "No accesses"],
    [/^[\d.,]+% of block accesses[\s\S]*?At or above the conventional/, "At target"],
    [/^[\d.,]+% of block accesses[\s\S]*?Below the conventional 99% target but not alarming/, "Slightly below target"],
    [/^[\d.,]+% of block accesses[\s\S]*?Well below/, "Well below target"],
  ],
  rollback: [
    [/^No transactions completed/, "No transactions"],
    [/^[\d.,]+% of completed transactions[\s\S]*?A rollback storm/, "Rollback storm"],
    [/^[\d.,]+% of completed transactions[\s\S]*?Higher than a healthy/, "Higher than usual"],
    [/^[\d.,]+% of completed transactions[\s\S]*?A normal share/, "Normal"],
  ],
  fillfactor: [[/^This table has a non-default fillfactor/, "Reserved space"]],
  toast: [[/^This table has out-of-line TOAST/, "Has TOAST"]],
  indexSkip: [
    [/^partial index/, "Partial index"],
    [/^the parent table has never been analyzed/, "Table not analyzed"],
    [/^a key column is name-typed/, "Name-typed key"],
    [/^column widths are not visible/, "No column widths"],
    [/^the index occupies no pages/, "Empty index"],
    [/^the model predicts more pages/, "Model out of range"],
  ],
};

/** The first sentence of `text`, cut to `max` characters with an ellipsis. */
export function firstSentence(text, max = 40) {
  const t = String(text ?? "").trim();
  if (t === "") return "";
  const m = /^(.+?[.!?])(\s|$)/.exec(t);
  const s = m ? m[1] : t;
  return s.length > max ? s.slice(0, max - 1).trimEnd() + "…" : s;
}

function shortWord(kind, text) {
  if (typeof text !== "string" || text === "") return null;
  for (const [re, word] of RULES[kind]) if (re.test(text)) return word;
  return firstSentence(text);
}

/** "Low", "Moderate" or "High" for a table's bloat_finding; null for no finding (a suppressed estimate has none). */
export const bloatVerdict = (text) => shortWord("bloat", text);

/** "Can It Go?" in a word or two: Candidate, No, primary key, Too early, Invalid... */
export const droppabilityVerdict = (text) => shortWord("droppability", text);

/** What an index costs, in a few words: "1.2 GB, 12% of heap" from "1.2 GB. That is 12% of its table's heap. ...". */
export function costFigure(text) {
  if (typeof text !== "string" || text === "") return null;
  if (/^Index size was not measured/.test(text)) return "Not measured";
  const size = /^(\d[\d.,]* [A-Za-z]+)\./.exec(text);
  if (!size) return firstSentence(text);
  const share = /That is ([\d.]+)% of its table's heap/.exec(text);
  return share ? size[1] + ", " + share[1] + "% of heap" : size[1];
}

export const lastScanNoteWord = (text) => shortWord("lastScan", text);
export const fillfactorNoteWord = (text) => shortWord("fillfactor", text);
export const toastNoteWord = (text) => shortWord("toast", text);
export const indexSkipWord = (text) => shortWord("indexSkip", text);
export const spillWord = (text) => shortWord("spill", text);
export const cacheWord = (text) => shortWord("cache", text);
export const rollbackWord = (text) => shortWord("rollback", text);

const CHANGE_NEEDS = {
  postmaster: "restart",
  backend: "reload, new connections",
  "superuser-backend": "reload, new connections",
  internal: "cannot be changed",
  sighup: "reload",
  superuser: "reload",
  user: "reload",
};

/** What a change of a setting needs, from its pg_settings context. An unknown context shows as it is. */
export const changeNeedsWord = (context) => (Object.hasOwn(CHANGE_NEEDS, context ?? "") ? CHANGE_NEEDS[context] : context || null);

/** A log event family in words: "Lock wait" from "lock_wait". Links and requests keep the code name. */
export function logFamilyWord(family) {
  if (!family) return null;
  const words = String(family).replaceAll("_", " ");
  return words[0].toUpperCase() + words.slice(1);
}

/** A column that shows a short word and opens the field's full paragraph on a click (#6154, #7410). What is true of every row goes in `hint`, the header tooltip.
 *  A short word that is the paragraph's own start is not copied in front of it (`detailRepeats`, #13252). */
export function detailColumn(key, label, word, hint, extra) {
  const short = (row) => word(row[key]);
  const repeats = (row) => {
    const start = short(row);
    const text = String(row[key] ?? "").trim();
    if (!start) return false;
    if (start.endsWith("…")) return text.startsWith(start.slice(0, -1)); // firstSentence cut it, maybe inside a word
    return text.startsWith(start) && !/^\w/.test(text.slice(start.length)); // "No" does not start "Not enough data"
  };
  return { key, label, hint, display: (row) => short(row) ?? "—", sortValue: short, detailKey: key, detailRepeats: repeats, ...extra };
}

/**
 * #7410: the one sentence over Top Query Shapes in place of the eviction note. It is built from the read's own fields (`evictions.known`,
 * `evictions.eviction_passes_in_window`, `evictions.collector_ran` and `evictions.aurora_without_extension`), never from the note's text. Null when the counter was
 * read and no pass happened, so the strip then falls back to the note as given, which is also null.
 * #8075: on an Aurora target whose extension inventory shows pg_stat_statements created in no database, the unknown is the missing
 * extension (Aurora serves the statements without it), not an old major or an old extension version.
 */
export function evictionNoteShort(data) {
  const e = data && typeof data === "object" ? data.evictions : null;
  if (!e || typeof e !== "object") return null;
  if (e.known === false) {
    if (e.collector_ran === false) return "Eviction count unknown: no statement collection succeeded in this window.";
    if (e.aurora_without_extension === true) {
      return "This server does not report how often pg_stat_statements dropped entries. pg_stat_statements is not created in the database the collector connects to: Aurora serves the statements without it, and the eviction counter needs CREATE EXTENSION pg_stat_statements there.";
    }
    return "This server does not report how often pg_stat_statements dropped entries. That needs PostgreSQL 14 or later with the extension at version 1.9 or newer.";
  }
  const n = e.eviction_passes_in_window;
  if (typeof n !== "number" || !(n > 0)) return null;
  return "pg_stat_statements dropped its least-used entries " + n.toLocaleString("en-US") + (n === 1 ? " time" : " times") +
    " in this window, so a rarely run statement may be missing and the totals can read low. A higher pg_stat_statements.max helps, and it needs a restart.";
}

/**
 * #12055: the Top Waits header hint, worded by the answer's `waits_source.instrument` (the pg_wait_sampling extension's samples, or the service's own one-second
 * snapshots), so a reader knows what the sampled waits are. Any other or absent instrument keeps the plain wording.
 */
export function pgTopWaitsHint(data) {
  const base = "Sampled wait events of this statement, each with its share of the statement's samples. Sampled, so a ranking and not a duration.";
  const instrument = data && data.waits_source && typeof data.waits_source === "object" ? data.waits_source.instrument : null;
  if (instrument === "extension_sampled") return base + " Sampled by the pg_wait_sampling extension.";
  if (instrument === "service_sampled") return base + " Sampled by the service's own one-second snapshots of the server's sessions.";
  return base;
}

/**
 * #12055: the one line under Top Query Shapes when Performance Insights holds waits for the window (`waits_source.performance_insights.status` is `not_joined`). It says
 * the rows exist, never that Performance Insights is on. Null for every other status and for an answer with none.
 */
export function pgInsightsNotJoinedLine(data) {
  const insights = data && data.waits_source && typeof data.waits_source === "object" ? data.waits_source.performance_insights : null;
  if (!insights || insights.status !== "not_joined") return null;
  return "Performance Insights has waits for this window, listed with their Query IDs under Sampled Waits. The Top Waits here are the sampler's.";
}

/** Every session of a lock cycle is blocked, so a window with only cycles has blocking and no chain. `where` names the panel that lists them. */
export function pgOnlyCyclesText(data, where = "in a lock cycle") {
  return data && data.status === "cycles_only"
    ? "No chain with a root blocker was sampled. The blocked sessions waited on each other " + where + "." : null;
}

/** A cloud event kind or category list in words: "low_storage" reads "Low storage". Null for none. */
export function eventWords(text) {
  const words = String(text ?? "").replace(/_/g, " ").trim();
  return words ? words[0].toUpperCase() + words.slice(1) : null;
}
