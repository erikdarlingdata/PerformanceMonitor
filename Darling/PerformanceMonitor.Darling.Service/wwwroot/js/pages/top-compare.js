/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #6300: the Compare picker on the Top Queries, Top Procedures and Query Store grids, the web twin of the Viewer's
 * "Compare:" box (ViewerServerTab.QueriesComparison.cs, PerformanceMonitor.Ui/ComparisonItemBase.cs). One pick, shared by
 * the three grids, default Off. A pick turns a grid into a delta grid: the same read is made twice, for the page's window
 * and for the window shifted back (Yesterday -1 day, Last week and Same day last week -7 days, the Viewer's own shifts,
 * named to the read as `as_of`), and the rows are matched here, in the browser. Top Queries and Query Store ask it for
 * `by_query`, one row per database and query hash, so the store sums a query's plans, outcomes, replicas and host objects before it ranks
 * and cuts (#13200).
 *
 * Matching and flags, as the Viewer's: rows match on database plus query hash (Top Queries, Query Store) or database plus
 * procedure name (Top Procedures). NEW is executions in this window and none in the earlier one, GONE is the reverse.
 * A delta is (now - before) / before, nothing when `before` is 0. Deltas are on executions, average duration and average
 * CPU. There is no logical reads column (Erik's ruling). Rows sort NEW first, then by duration delta, biggest first, then the
 * rows one window has no figures for, GONE last.
 *
 * #13236: each read answers with its window's top rows only, so a row missing from a cut list may still have run. The same read is then made
 * once more for that window, for the missing keys alone (`keys`), so a grid makes two requests, or up to four. A key that answer holds gets
 * its figures. One it does not hold shows 0, as a row missing from a list that was not cut does: the store holds no execution of it, as far
 * as the reply can tell (`window_truncated` looks at the window's start only, not at a gap inside). The Viewer and Lite measure every ranked
 * key over both windows too.
 * A row shows "—", never 0 and NEW (or GONE), when that second read failed, could not name it or covered another part of the window than the
 * first ("Not in top 100 before", or "now"), and
 * when the store holds only part of the window ("No full history before") (#13190).
 *
 * #13247: when a window is held in part, the change of executions compares executions per hour over each window's held hours, as the Viewer and Lite
 * do (ComparisonItemBase.ExecutionDeltaPct). The counts stay raw, and the averages are per execution, so they need no hours.
 *
 * #13342: Query Store keeps figures per interval, and the interval that is still open holds only what ran so far. So a Query Store comparison asks both
 * windows for finished intervals only (`finished_shift_days`): this window ends at the end of the newest one, and the earlier window ends exactly the
 * shift before that. The line above the grid names that end when it is not the picked one. A database with one-day intervals beside shorter ones is
 * left out: the reply names it (`left_out_databases`), and the line says so.
 *
 * #13437: both reads name the shift between the windows (`compare_shift_days`), because the interval length can differ between them. When collection began
 * inside a window, `counted_from` is the start of the first interval that counts, and the held hours run from there. `compared_hours` is the length of both
 * windows when whole intervals of both lengths do not fill the picked one, and on a row the length its own database was read over when that is another one.
 *
 * #13633: each reply says how much of its window was collected (`compare_watch`, judged by the service with the rule of the Viewer and Lite). A query
 * without a row in a window that was not watched as a whole, or of a database whose Query Store stored nothing for a part of it, is not GONE or NEW, and
 * its changes are blank. Execs Δ then compares executions per hour, the counts, or nothing. The line above the grid says which.
 *
 * When the earlier window holds nothing, or either read fails, the page says so above the plain
 * grid: it never draws every row as NEW.
 */
import { el, mount, noticeStripWithDetail, readPinWindow, pinnedWindowText, readToolWithinKeptHistory, windowEndMs, localTime, parseUtc, buildQuery, getActiveDatabaseFilter, localizeIsoText } from "../util.js";
import { withheldDisplayText } from "../mute-context.js";
import { plainText, shortEmptyLine, longEmptyLine } from "../plain-text.js";

const DAY_MS = 86400000;

/* The picker's choices, in the Viewer's order. "Last week" and "Same day last week" shift alike there too. */
export const COMPARE_OPTIONS = [
  { value: "off", label: "Off", shiftDays: 0 },
  { value: "yesterday", label: "Yesterday", shiftDays: 1 },
  { value: "lastweek", label: "Last week", shiftDays: 7 },
  { value: "sameday", label: "Same day last week", shiftDays: 7 },
];

/** The pick, at MODULE scope so the 60 s rebuild of a tab keeps it, and the three grids share it. */
export const comparePick = { value: "off" };

/** How many rows each window's read asks for. */
export const COMPARE_TOP = 100;

/* The most keys one read takes (TopKeyFilter.MaxKeys), and the rows asked for with them: a key can have more than one row. */
const MAX_KEYS = 100;
const KEYED_TOP = 1000;

/* The longest query string of a keyed read. The service takes a request line of 8,192 bytes. */
const MAX_QUERY_LENGTH = 7600;

export const NO_COMPARISON_DATA = "No data for the comparison window";

/** The shift in ms for a pick, 0 for Off or an unknown value. */
export function compareShiftMs(pick) {
  const o = COMPARE_OPTIONS.find((x) => x.value === pick);
  return o ? o.shiftDays * DAY_MS : 0;
}

/** The `as_of` (ISO instant) for the earlier window when the current one ends at `endMs`. */
export function comparisonAsOf(pick, endMs) {
  return new Date(endMs - compareShiftMs(pick)).toISOString();
}

/* What each grid is, for matching: its read, the rows' key, and the fields that carry the figures. `byQuery`: the read's plain rows are finer
   than the key, so it is asked for one row per key. */
const KINDS = {
  queries: { read: "get_top_queries_by_cpu", rowsKey: "queries", keyOf: (r) => [r.database_name, r.query_hash], nameOf: (r) => r.query_text, nameLabel: "Query", noun: "query", byQuery: true, duration: "avg_elapsed_ms", cpu: "avg_cpu_ms" },
  procedures: { read: "get_top_procedures_by_cpu", rowsKey: "procedures", keyOf: (r) => [r.database_name, r.full_name], nameOf: (r) => r.full_name, nameLabel: "Procedure", noun: "procedure", duration: "avg_elapsed_ms", cpu: "avg_cpu_ms" },
  querystore: { read: "get_query_store_top", rowsKey: "queries", keyOf: (r) => [r.database_name, r.query_hash], nameOf: (r) => r.query_text, nameLabel: "Query", noun: "query", byQuery: true, finished: true, duration: "avg_duration_ms", cpu: "avg_cpu_ms" },
};

/* A row's key as text: what the rows of the two windows are matched on. */
const idOf = (kind, r) => JSON.stringify(KINDS[kind].keyOf(r).map((v) => (v === undefined ? null : v)));

const num = (v) => (typeof v === "number" && Number.isFinite(v) ? v : null);

/** One row per key: executions summed, each average weighted by executions (a row with no figure adds no weight to it). */
export function aggregateByKey(kind, rows) {
  const k = KINDS[kind];
  const byKey = new Map();
  for (const r of Array.isArray(rows) ? rows : []) {
    if (!r || typeof r !== "object") continue;
    const id = idOf(kind, r);
    const execs = num(r.execution_count) || 0;
    let a = byKey.get(id);
    if (!a) {
      a = { database_name: r.database_name ?? null, name: k.nameOf(r) ?? null, query_text: r.query_text ?? null, module: r.host_object ?? r.module_name ?? null, hours: num(r.compared_hours), execs: 0, dW: 0, dN: 0, cW: 0, cN: 0 };
      byKey.set(id, a);
    }
    if (a.name == null || a.name === "") a.name = k.nameOf(r) ?? a.name;
    a.execs += execs;
    const d = num(r[k.duration]);
    const c = num(r[k.cpu]);
    if (d != null && execs > 0) { a.dW += d * execs; a.dN += execs; }
    if (c != null && execs > 0) { a.cW += c * execs; a.cN += execs; }
  }
  const out = new Map();
  for (const [id, a] of byKey) {
    out.set(id, { ...a, avgDuration: a.dN > 0 ? a.dW / a.dN : 0, avgCpu: a.cN > 0 ? a.cW / a.cN : 0 });
  }
  return out;
}

/** (now - before) / before * 100, or null when `before` is 0 (the Viewer's ComputeDelta). */
export function deltaPct(now, before) {
  if (!before) return null;
  return ((now - before) / before) * 100;
}

/**
 * #13247: the change of an execution count. `hours`: null when both windows are held in full, and the counts compare as they are. Otherwise
 * `{ now, before }`, the held hours of each, and executions per hour compare. A side of unknown length (null) gives no change.
 */
function executionPct(now, before, hours) {
  if (!hours) return deltaPct(now, before);
  return hours.now && hours.before ? deltaPct(now / hours.now, before / hours.before) : null;
}

/** #13247: how a reply's window is held: `{ part, from, hours }`. `from` is where a part starts and `hours` the held length, both null when not known. */
function heldWindow(res, asked, endText) {
  if (!res.data || (res.data.window_truncated !== true && !res.data.counted_from)) return { part: false, from: null, hours: Number((res.data && res.data.compared_hours) || res.keptHours || asked) || null };
  const from = res.data.counted_from || res.data.effective_start;
  const start = parseUtc(from);
  const end = parseUtc(res.data.window_end || endText);
  const hours = start && end ? (end.getTime() - start.getTime()) / 3600000 : 0;
  return hours > 0 ? { part: res.data.window_truncated === true, from, hours } : { part: true, from: null, hours: null };
}

/** "+12.3%" or "-4.0%", a dash for no delta (the Viewer's FormatDelta). */
export function formatDelta(pct) {
  if (pct == null) return "—";
  return (pct >= 0 ? "+" : "") + pct.toFixed(1) + "%";
}

/**
 * #13190: what a row missing from a window's answer means. `null`: the answer is the window's whole list, so the store holds no
 * execution of it (0). `cut`: the list stops at its top `cut` rows, 0 when it does not. `part`: the store holds only part of the
 * window. Both can be true.
 */
export function missingFrom(data, rows) {
  const cut = data && data.truncated === true ? data.listed ?? rows.length : 0;
  const part = !!data && data.window_truncated === true;
  return cut || part ? { cut, part } : null;
}

const missingStatus = (missing, when) => (missing.cut ? "Not in top " + missing.cut + " " + when : "No full history " + when);

/** The keys `rows` lacks and `otherRows` holds, in the order of `otherRows`, without those in the set `measured`. */
function lackedKeys(kind, rows, otherRows, measured) {
  const have = new Set(aggregateByKey(kind, rows).keys());
  return [...aggregateByKey(kind, otherRows).keys()].filter((id) => !have.has(id) && !(measured && measured.has(id)));
}

/* #13633: what a reply says about its own window: `whole`, `sentence`, `executions` (whole, not_judged, per_hour, counts or blank), `hours` (the watched
   ones, for per_hour), and `stopped`, the databases whose Query Store stored nothing for a part of it, by name. */
function watchOf(res) {
  const w = (res && res.data && res.data.compare_watch) || { whole: true, executions: "whole" };
  return {
    whole: w.whole === true, sentence: w.sentence || "", executions: w.executions, hours: num(w.hours),
    stopped: new Map((Array.isArray(w.stopped_databases) ? w.stopped_databases : []).map((d) => [d.database_name, d])),
  };
}

const WHOLE = watchOf(null);

/* Whether nothing shows that a query of `database` without a row in this window did not run. */
const notKnown = (watch, database) => !watch.whole || watch.stopped.has(database);

/* Whether too much of this window is missing to compare the counts of `database`. */
const blankCounts = (watch, database) => watch.executions === "blank" || (watch.stopped.has(database) && watch.stopped.get(database).counts_compare !== true);

const MAX_NAMED = 3;

/* A sentence for each database of `watch` that has a row, up to MAX_NAMED, and one for how many more there are. `name`: the window. */
function stoppedNote(watch, name, rows) {
  const shown = new Set(rows.map((r) => r.database_name));
  const all = [...watch.stopped.values()].filter((d) => shown.has(d.database_name));
  const from = (d) => localTime(d.from);
  const until = (d) => localTime(d.until);
  /* More than one state: the time belongs to the first, so none is named. */
  const unnamed = (d) =>
    d.times > 1 ? d.times + " times" + (d.from ? ", first from " + from(d) : "") + (d.until ? ", last to " + until(d) : "") + "."
    : d.from && d.until ? "from " + from(d) + " to " + until(d) + "."
    : d.from ? "from " + from(d) + " on."
    : d.until ? "until " + until(d) + "."
    : "all the time.";
  const when = (d) =>
    d.times > 1 ? d.times + " times" + (d.from ? ", first from " + from(d) : "") + (d.until ? ", last to " + until(d) : "") + ", and stored nothing then."
    : d.from && d.until ? "from " + from(d) + " to " + until(d) + ", so it stored nothing in that time."
    : d.from ? "from " + from(d) + " on, so it stored nothing from then on."
    : d.until ? "until " + until(d) + ", so it stored nothing before then."
    : "all the time, so it stored nothing.";
  const out = all.slice(0, MAX_NAMED).map((d) => "In " + name + ", the Query Store of " + d.database_name + (d.state ? " was " + d.state + " " + when(d) : " stored nothing " + unnamed(d)));
  const more = all.length - MAX_NAMED;
  if (more > 0) out.push(more + (more === 1 ? " more database" : " more databases") + " stored nothing for a part of " + name + ".");
  return out;
}

/* #13633: the sentences for windows that were not watched as a whole, "" when both were. `rows`: compareRows' answer. `perHourSaid`: listNote says it. */
function watchNote(kind, now, before, rows, perHourSaid) {
  const { noun } = KINDS[kind];
  const sides = [["this window", now], ["the earlier window", before]];
  const out = [];
  for (const [name, watch] of sides) {
    if (!watch.whole && watch.sentence) out.push(startOfSentence(name) + ": " + localizeIsoText(plainText(watch.sentence)));
    out.push(...stoppedNote(watch, name, rows));
  }
  if (rows.some((r) => r.execution_count === 0 && r.baseline_execution_count > 0 && notKnown(now, r.database_name))) out.push("A " + noun + " without executions in this window is not known to be gone, so its changes are blank.");
  if (rows.some((r) => r.baseline_execution_count === 0 && r.execution_count > 0 && notKnown(before, r.database_name))) out.push("A " + noun + " without executions in the earlier window is not known to be new.");
  const both = rows.filter((r) => r.execution_count > 0 && r.baseline_execution_count > 0);
  const blank = both.filter((r) => blankCounts(now, r.database_name) || blankCounts(before, r.database_name));
  const compared = both.filter((r) => !blank.includes(r));
  if (blank.length && !compared.length) out.push("Execs Δ is blank.");
  else if (blank.length) out.push("Execs Δ is blank for a database whose Query Store stored nothing for more than a tenth of a window.");
  if (compared.length) {
    if (!perHourSaid && sides.some(([, watch]) => watch.executions === "per_hour")) out.push("Execs Δ compares executions per hour.");
    const uncounted = sides.filter(([, watch]) => watch.executions === "counts" || compared.some((r) => watch.stopped.has(r.database_name))).map(([name]) => name);
    if (uncounted.length) out.push("Execs Δ does not allow for the part of " + uncounted.join(" and of ") + " that was not " + (sides.some(([, watch]) => watch.executions === "counts") ? "watched." : "stored."));
  }
  return out.map((sentence) => " " + sentence).join("");
}

const startOfSentence = (text) => text.charAt(0).toUpperCase() + text.slice(1);

/* The sentences for what the two lists leave out, "" when both are whole. `dashes`: a cut list still lacks a row. `measured`: a second read answered.
   `heldNow` and `heldBefore`: heldWindow's answers. `blank`: no Execs Δ is drawn, which watchNote says. */
function listNote(kind, noNow, noBefore, dashes, measured, heldNow, heldBefore, blank) {
  const { noun } = KINDS[kind];
  const sides = [["this window", noNow], ["the earlier window", noBefore]].filter(([, missing]) => missing);
  const cuts = sides.filter(([, missing]) => missing.cut);
  const parts = [["this window", heldNow], ["the earlier window", heldBefore]].filter(([, held]) => held.part);
  const out = [];
  if (cuts.length === 2 && noNow.cut === noBefore.cut) out.push("Each window's list stops at its top " + noNow.cut + " rows.");
  else for (const [name, missing] of cuts) out.push("The list of " + name + " stops at its top " + missing.cut + " rows.");
  if (cuts.length && !measured) out.push("A " + noun + " with no row in such a list shows — for that window.");
  else if (cuts.length && dashes) out.push("A " + noun + " that could not be measured in a window shows — for it.");
  else if (cuts.length) out.push("A " + noun + " in only one of the two lists is measured in the other window too.");
  if (parts.length) {
    const two = parts.length === 2;
    const known = parts.every(([, held]) => held.from);
    const starts = parts.map(([name, held]) => (two ? "the data of " + name : "its data") + (held.from ? " starts at " + localTime(held.from) : " starts at a time the reply does not name"));
    out.push("The store holds only part of " + (two ? "each window" : parts[0][0]) + ": " + starts.join(" and ") +
      ", so " + (two ? "each window's figures cover only the part after its start" : "its figures cover only the part after it") +
      (blank ? "." : ", and Execs Δ " + (known ? "compares executions per hour." : "shows —, because the held hours are not known.")));
  }
  return out.map((sentence) => " " + sentence).join("");
}

/* Red above `red`, green below -`green`, else nothing: the Viewer's brushes (duration and CPU 25 / 25, executions 100 / 50). */
function band(pct, red, green) {
  if (pct == null) return null;
  if (pct > red) return "Critical";
  if (pct < -green) return "Healthy";
  return null;
}

/**
 * The delta rows for a grid: the union of the two windows' keys, each with this window's figures, the earlier window's,
 * the deltas, and `status` NEW / GONE / "". Sorted NEW first, then duration delta descending (a row with no duration delta
 * last in its group), then the rows one window has no figures for, GONE last; equal rows keep the order the reads gave.
 * `currentMissing` and `baselineMissing` (missingFrom) say what a row absent from that window means: null is 0, anything else
 * leaves its figures and every delta null. `currentMeasured` and `baselineMeasured`: the keys a second read of that window answered for,
 * so one without a row is 0 there, unless the store holds only part of the window. `hours`: executionPct's.
 * `watchNow` and `watchBefore` (watchOf): a 0 of a window that was not watched as a whole is no NEW and no GONE.
 */
export function compareRows(kind, currentRows, baselineRows, currentMissing = null, baselineMissing = null, currentMeasured = null, baselineMeasured = null, hours = null, watchNow = WHOLE, watchBefore = WHOLE) {
  const lack = (id, missing, measured) => (missing && measured && measured.has(id) ? (missing.part ? { cut: 0, part: true } : null) : missing);
  const cur = aggregateByKey(kind, currentRows);
  const base = aggregateByKey(kind, baselineRows);
  const rows = [];
  const ids = new Set([...cur.keys(), ...base.keys()]);
  for (const id of ids) {
    const c = cur.get(id);
    const b = base.get(id);
    const noNow = !c && lack(id, currentMissing, currentMeasured);
    const noBefore = !b && lack(id, baselineMissing, baselineMeasured);
    const unknown = noNow || noBefore;
    const now = c || (noNow ? { execs: null, avgDuration: null, avgCpu: null } : { execs: 0, avgDuration: 0, avgCpu: 0 });
    const before = b || (noBefore ? { execs: null, avgDuration: null, avgCpu: null } : { execs: 0, avgDuration: 0, avgCpu: 0 });
    /* #13800: a query that did not run in a window has no average there, and shows a dash. A measured 0 stays 0. */
    const ranNow = now.execs > 0;
    const ranBefore = before.execs > 0;
    const src = c || b;
    const onlyNow = !unknown && now.execs > 0 && before.execs === 0;
    const onlyBefore = !unknown && now.execs === 0 && before.execs > 0;
    const isNew = onlyNow && !notKnown(watchBefore, src.database_name);
    const isGone = onlyBefore && !notKnown(watchNow, src.database_name);
    const noChange = unknown || (onlyBefore && !isGone);
    const durationPct = noChange ? null : deltaPct(now.avgDuration, before.avgDuration);
    const cpuPct = noChange ? null : deltaPct(now.avgCpu, before.avgCpu);
    const own = hours && { now: (c && c.hours) || hours.now, before: (b && b.hours) || hours.before };
    const execPct = noChange || blankCounts(watchNow, src.database_name) || blankCounts(watchBefore, src.database_name) ? null : executionPct(now.execs, before.execs, own);
    rows.push({
      database_name: src.database_name,
      name: src.name,
      query_text: src.query_text,
      module: src.module,
      status: noBefore ? missingStatus(noBefore, "before") : noNow ? missingStatus(noNow, "now") : isNew ? "NEW" : isGone ? "GONE" : "",
      execution_count: now.execs,
      baseline_execution_count: before.execs,
      execution_delta_pct: execPct,
      avg_duration_ms: ranNow ? now.avgDuration : null,
      baseline_avg_duration_ms: ranBefore ? before.avgDuration : null,
      duration_delta_pct: durationPct,
      avg_cpu_ms: ranNow ? now.avgCpu : null,
      baseline_avg_cpu_ms: ranBefore ? before.avgCpu : null,
      cpu_delta_pct: cpuPct,
      duration_delta_sev: band(durationPct, 25, 25),
      cpu_delta_sev: band(cpuPct, 25, 25),
      execution_delta_sev: band(execPct, 100, 50),
      _group: isNew ? 0 : noBefore || onlyNow ? 2 : noNow ? 3 : onlyBefore ? 4 : 1,
      _sort: durationPct != null ? durationPct : isNew ? Infinity : -Infinity,
    });
  }
  const indexed = rows.map((r, i) => [r, i]);
  indexed.sort((x, y) => x[0]._group - y[0]._group || (y[0]._sort === x[0]._sort ? 0 : y[0]._sort > x[0]._sort ? 1 : -1) || x[1] - y[1]);
  return indexed.map(([r]) => r);
}

/** True when the rows hold at least one execution (the Viewer's "no baseline data" is the opposite). */
export function hasExecutions(kind, rows) {
  const aggregated = aggregateByKey(kind, rows);
  for (const a of aggregated.values()) if (a.execs > 0) return true;
  return false;
}

/**
 * #13305: the notice over the plain grid when the earlier window has nothing to compare: `{ notice, detail }`. An empty answer's reason is the line an
 * empty panel shows for it (plainEmptyStrip), and `detail` is its whole text, null when the notice says it all. An answer with no reason gets the fixed
 * sentence. The note of an answer that names no reason goes into `detail` only: it proves no outage. `win`: the earlier window
 * (readPinWindow), which "in the last 24 hours" would misname.
 */
function noComparison(res, win) {
  const say = (reason) => NO_COMPARISON_DATA + (reason ? ": " + reason.replace(/\.$/, "") : "") + ".";
  if (res && res.kind === "error") return { notice: say(res.message || "the read failed"), detail: null };
  if (!res || res.kind !== "empty" || !res.message) return { notice: say(""), detail: null };
  const hints = res.hints || {};
  const own = { ...res, message: pinnedWindowText(res.message, win) };
  /* A `notHeld` answer has its note in the message already. */
  const note = !res.notHeld && res.status === "unavailable" && hints.window_truncated === true && !hints.effective_start && !(res.data && res.data.collected_through) &&
    typeof hints.truncation_note === "string" ? plainText(hints.truncation_note) : "";
  const whole = note && !own.message.includes(note) ? own.message + " " + note : own.message;
  const line = shortEmptyLine(own) || longEmptyLine(own) || own.message;
  return { notice: say(line), detail: line === whole ? null : whole };
}

/**
 * What to draw for the two answers. `{ mode: "delta", rows, note }` (`note`: what the lists leave out, "" for two whole lists) when
 * both reads answered with rows and the earlier window ran something. Otherwise `{ mode: "plain", notice, detail }`: the plain grid under a
 * sentence saying why there is no comparison (noComparison). The earlier window's answer being empty or an error is "no data for the comparison
 * window" with the answer's reason, never every row NEW. `more`: what the second reads answered, `{ now, before }`, each null or measureKeys' answer. `asked`: the
 * windows asked for, `{ hours, nowEnd, beforeEnd, through, filtered }`, the ends for a reply that names none. `through` (#13342): where a Query Store comparison
 * ends when that is before the picked end. `filtered`: the reads ask for some of the queries only.
 */
export function planComparison(kind, currentRes, baselineRes, more = {}, asked = {}) {
  const rowsOf = (res) => rowsIn(kind, res);
  /* #6353: when the page's own window is the empty one (nothing there, or unread) its card already says so, and "no data for the
     comparison window" would blame the wrong window, so the plain grid is drawn with no notice. */
  if (currentRes && currentRes.kind === "empty" && currentRes.hints && currentRes.hints.no_finished_interval) return { mode: "plain", notice: currentRes.message, detail: null };
  const leftOut = sentences(leftOutOf(currentRes).note, leftOutOf(currentRes).noData, leftOutOf(baselineRes).noData);
  /* The plain grid reads for itself and can succeed, so it does not say that this read failed. */
  if (currentRes && currentRes.kind === "error" && KINDS[kind].finished) {
    return { mode: "plain", notice: "This window could not be read for the comparison: " + (currentRes.message || "the read failed").replace(/\.$/, "") + ".", detail: null };
  }
  if (currentRes && currentRes.kind === "empty" && asked.through) {
    /* Only an unfiltered "empty" says that nothing ran. Any other reply has its own reason. */
    const looked = currentRes.status === "empty" && !currentRes.notHeld;
    const reason = looked && !asked.filtered ? "No query ran in the range up to then." : currentRes.message;
    return { mode: "plain", notice: sentences(looked ? comparedThrough(asked.through) : "", reason, leftOut) || null, detail: null };
  }
  const currentHasRows = !!currentRes && currentRes.kind === "data" && rowsOf(currentRes).length > 0;
  if (!baselineRes || baselineRes.kind !== "data" || !hasExecutions(kind, rowsOf(baselineRes))) {
    const win = readPinWindow({ as_of: asked.beforeEnd, hours: asked.hours }, baselineRes && baselineRes.keptHours);
    if (!currentHasRows) return { mode: "plain", notice: leftOut || null };
    const none = noComparison(baselineRes, win);
    return { mode: "plain", ...none, notice: sentences(none.notice, leftOut) };
  }
  if (!currentRes || currentRes.kind !== "data") return { mode: "plain", notice: null };
  const now = rowsOf(currentRes);
  const before = rowsOf(baselineRes);
  const noNow = missingFrom(currentRes.data, now);
  const noBefore = missingFrom(baselineRes.data, before);
  const nowMeasured = more.now ? more.now.ids : null;
  const beforeMeasured = more.before ? more.before.ids : null;
  /* In a window held in part, a key the second read has no row for is a dash too. */
  const dashed = (rows, other, missing, answer) => !!missing && missing.cut > 0 &&
    lackedKeys(kind, answer ? rows.concat(answer.rows) : rows, other, answer && !missing.part ? answer.ids : null).length > 0;
  const dashes = dashed(now, before, noNow, more.now) || dashed(before, now, noBefore, more.before);
  const heldNow = heldWindow(currentRes, asked.hours, asked.nowEnd);
  const heldBefore = heldWindow(baselineRes, asked.hours, asked.beforeEnd);
  const counted = [currentRes, baselineRes].some((res) => res.data.counted_from);
  const ownHours = [...now, ...before].some((r) => r.compared_hours);
  const watchNow = watchOf(currentRes);
  const watchBefore = watchOf(baselineRes);
  const perHour = [watchNow, watchBefore].some((watch) => watch.executions === "per_hour");
  const hours = heldNow.part || heldBefore.part || counted || ownHours || perHour ? { now: watchNow.hours || heldNow.hours, before: watchBefore.hours || heldBefore.hours } : null;
  const rows = compareRows(kind, more.now ? now.concat(more.now.rows) : now, more.before ? before.concat(more.before.rows) : before, noNow, noBefore, nowMeasured, beforeMeasured, hours, watchNow, watchBefore);
  const both = rows.filter((r) => r.execution_count > 0 && r.baseline_execution_count > 0);
  const blank = watchNow.executions === "blank" || watchBefore.executions === "blank" ||
    (both.length > 0 && both.every((r) => blankCounts(watchNow, r.database_name) || blankCounts(watchBefore, r.database_name)));
  return {
    mode: "delta",
    rows,
    note: [asked.through ? comparedThrough(asked.through) : "", leftOut, ...new Set([currentRes, baselineRes].map((res) => res.data.approximation_note || ""))]
      .filter(Boolean).map((sentence) => " " + sentence).join("") + listNote(kind, noNow, noBefore, dashes, !!(more.now || more.before), heldNow, heldBefore, blank) +
      watchNote(kind, watchNow, watchBefore, rows, heldNow.part || heldBefore.part),
  };
}

const sentences = (...parts) => parts.filter(Boolean).join(" ");

/* #13342: the databases a reply says are not compared, and its sentences about them. `only`: the compared ones, null when the reply does not name them. */
function leftOutOf(res) {
  const from = (res && (res.kind === "data" ? res.data : res.hints)) || {};
  return { databases: Array.isArray(from.left_out_databases) ? from.left_out_databases : [], only: Array.isArray(from.compared_databases) ? from.compared_databases : null, note: from.left_out_note || "", noData: from.no_data_note || "" };
}

/* The reply without the rows of the databases that one of the `halves` leaves out. `listed`: how many rows its list had, which is where a cut list stops. */
function withoutDatabases(kind, res, halves) {
  const rows = rowsIn(kind, res);
  const left = halves.map(leftOutOf);
  const kept = rows.filter((r) => left.every((half) => !half.databases.includes(r.database_name) && (!half.only || half.only.includes(r.database_name))));
  if (kept.length === rows.length) return res;
  return { ...res, data: { ...res.data, listed: rows.length, [KINDS[kind].rowsKey]: kept } };
}

const comparedThrough = (end) => "Compared up to " + localTime(end) + ", the end of the last finished Query Store interval that was collected.";

/* The end a reply of finished intervals names, in ms, or null for any other reply. */
function finishedEnd(res) {
  const named = res && (res.kind === "data" ? res.data && res.data.window_end : res.kind === "empty" && res.hints ? res.hints.compared_through : null);
  const end = named ? parseUtc(named) : null;
  return end ? end.getTime() : null;
}

const rowsIn = (kind, res) => {
  const rows = res && res.kind === "data" && res.data ? res.data[KINDS[kind].rowsKey] : null;
  return Array.isArray(rows) ? rows : [];
};

/**
 * #13236: asks a window whose list was cut for the keys only the other window's list holds, or null when there is nothing to ask or no answer
 * to trust. `res` and `otherRes` are the two first answers, `params` the first read's, `asOf` the instant its window ended at, so both reads
 * cover one window. `{ ids, rows }`: the keys the answer speaks for, and their rows. Keys that do not fit the request line are left out.
 */
async function measureKeys(kind, params, asOf, res, otherRes, signal) {
  if (!asOf || !res.data || res.data.truncated !== true) return null;
  const { with_window_end: _, ...same } = params;
  const base = { ...same, hours: res.keptHours || params.hours, top: KEYED_TOP, as_of: asOf };
  const filter = getActiveDatabaseFilter();
  const sent = filter && Array.isArray(filter.databases) ? { ...base, database_name: filter.databases } : base;
  const ids = [];
  const groups = new Map();
  for (const id of lackedKeys(kind, rowsIn(kind, res), rowsIn(kind, otherRes)).slice(0, MAX_KEYS)) {
    const [database, name] = JSON.parse(id);
    if (!groups.has(database)) groups.set(database, [database]);
    groups.get(database).push(name);
    if (buildQuery({ ...sent, keys: JSON.stringify([...groups.values()]) }).length > MAX_QUERY_LENGTH) {
      groups.get(database).pop();
      if (groups.get(database).length === 1) groups.delete(database);
      break;
    }
    ids.push(id);
  }
  if (!ids.length) return null;
  const answer = await readToolWithinKeptHistory(KINDS[kind].read, { ...base, keys: JSON.stringify([...groups.values()]) }, signal);
  if (answer.kind !== "data" || !answer.data || !Array.isArray(answer.data[KINDS[kind].rowsKey])) return null;
  /* A read can change its source after a fault and then start later (or earlier) than the first one did: its figures and its zeros are for other hours. */
  if (answer.data.window_truncated !== res.data.window_truncated || answer.data.effective_start !== res.data.effective_start || answer.data.counted_from !== res.data.counted_from) return null;
  /* A store on an older version answers its whole list: only the rows asked for are taken. */
  const asked = new Set(ids);
  const rows = rowsIn(kind, answer).filter((r) => asked.has(idOf(kind, r)));
  const held = new Set(rows.map((r) => idOf(kind, r)));
  return { rows, ids: new Set(answer.data.truncated === true ? ids.filter((id) => held.has(id)) : ids) };
}

/* ─────────── the picker ─────────── */

/* Every grid that offers the picker, one draw per slot: a pick redraws all of those still on the page. Slots are held weakly, not dropped on
   the panel signal, because a poll aborts that signal while a grid far down the page stays on screen (#13107). */
const slots = new Set();
const drawOf = new WeakMap();

/** The Compare select. `draw` redraws the grid it sits in. `slot` is the node that grid is mounted in. It must move with the grid when a poll
 *  swaps it in, so it cannot be the outermost node of a panel (refresh-in-place.js swapUnit moves only that node's children). */
export function compareControl(draw, slot) {
  for (const ref of slots) if (!ref.deref()) slots.delete(ref);
  if (!drawOf.has(slot)) slots.add(new WeakRef(slot));
  drawOf.set(slot, draw);
  const sel = el("select", { class: "range-select-inline", "aria-label": "Compare" }, COMPARE_OPTIONS.map((o) => el("option", { value: o.value, text: o.label })));
  sel.value = comparePick.value;
  sel.addEventListener("change", () => {
    comparePick.value = sel.value;
    for (const ref of [...slots]) {
      const s = ref.deref();
      if (s && s.isConnected !== false) drawOf.get(s)();
    }
  });
  return el("label", { class: "range-control" }, [el("span", { text: "Compare" }), sel]);
}

/* ─────────── the card ─────────── */

const pctCell = (key, sevKey) => ({
  key,
  label: null,
  align: "right",
  sevKey,
  nullDash: true,
  render: (r) => document.createTextNode(formatDelta(r[key])),
  sortValue: (r) => r[key],
});

function deltaColumns(kind, statement) {
  const k = KINDS[kind];
  const col = (c, label) => ({ ...c, label });
  /* #13305: every heading wraps and the text columns are narrow, so the last change column ends inside the 1,108 px box of a 1440 px window. */
  return [
    {
      key: "status",
      label: "Status",
      render: (r) => (r.status ? el("span", { class: "badge band-" + (r.status === "NEW" ? "Warning" : r.status === "GONE" ? "Offline" : "Unknown"), text: r.status }) : document.createTextNode("")),
      sortValue: (r) => r._group,
      cellClass: () => "compare-status",
    },
    { key: "database_name", label: "Database", name: true, cellClass: () => "compare-db" },
    { key: "name", label: k.nameLabel, valueList: false, cellClass: () => "compare-name", ...(kind === "procedures" ? { name: true } : { wrap: true, render: (r) => statement(r.name), copyValue: (r) => withheldDisplayText(r.name) }) },
    { key: "execution_count", label: "Execs", format: "int", nullDash: true },
    { key: "baseline_execution_count", label: "Before Execs", format: "int", nullDash: true },
    col(pctCell("execution_delta_pct", "execution_delta_sev"), "Execs Δ"),
    { key: "avg_duration_ms", label: "Avg Duration", format: "ms", nullDash: true },
    { key: "baseline_avg_duration_ms", label: "Before Avg Duration", format: "ms", nullDash: true },
    col(pctCell("duration_delta_pct", "duration_delta_sev"), "Duration Δ"),
    { key: "avg_cpu_ms", label: "Avg CPU", format: "ms", nullDash: true },
    { key: "baseline_avg_cpu_ms", label: "Before Avg CPU", format: "ms", nullDash: true },
    col(pctCell("cpu_delta_pct", "cpu_delta_sev"), "CPU Δ"),
  ].map((c) => ({ ...c, wrapHead: true }));
}

/** The table of one comparison: `viz` is VIZ, `rows` the matched rows, `statement` draws a query's text.
 *  `sharedId`: Top Queries and Top Procedures draw it on one page with one id and the same column keys. */
export function compareTable(viz, kind, rows, statement) {
  return viz.table({ rows }, { rowsKey: "rows", sharedId: true, columns: deltaColumns(kind, statement), emptyText: NO_COMPARISON_DATA + "." });
}

/**
 * The card for a grid with Compare on. `o`: `kind`, `params` (the read's params for the current window, `top` already
 * COMPARE_TOP), `pick`, `server`, `title`, `subtitle`, `picker`, `signal`, `shell` (panelShell), `viz` (VIZ), `statement` (codeDisclosure), and `plain()`, which
 * draws the grid as it is with Compare off. A read that fails, or an earlier window with nothing in it, puts the notice
 * inside `plain()`'s card (none when the page's own window is the empty one).
 */
export function compareCard(o) {
  const { panel, body } = o.shell(o.title, o.subtitle, 2, KINDS[o.kind].read, null, o.picker);
  const holder = el("div", { style: "grid-column: 1 / -1" }, [panel]);
  (async () => {
    /* #6301: a narrowed window names its own end (`endMs`); otherwise the page's window ends where windowEndMs says. */
    const windowEnd = Number.isFinite(o.endMs) ? o.endMs : windowEndMs(o.server);
    const asOf = comparisonAsOf(o.pick, windowEnd);
    const params = { ...o.params, with_window_end: true, ...(KINDS[o.kind].byQuery ? { by_query: true } : {}) };
    const shift = compareShiftMs(o.pick);
    const finished = KINDS[o.kind].finished === true;
    const half = (days) => (finished ? { ...params, finished_shift_days: days, compare_shift_days: shift / DAY_MS } : params);
    const answers = await Promise.all([
      readToolWithinKeptHistory(KINDS[o.kind].read, half(0), o.signal),
      readToolWithinKeptHistory(KINDS[o.kind].read, { ...half(shift / DAY_MS), as_of: asOf }, o.signal),
    ]);
    if (o.signal && o.signal.aborted) return;
    let baselineRes = answers[1];
    const through = finished ? finishedEnd(answers[0]) : null;
    /* A collection between the two reads can finish one more interval for one of them: the earlier window then follows this one. */
    if (through != null && finishedEnd(baselineRes) != null && finishedEnd(baselineRes) !== through - shift) {
      baselineRes = await readToolWithinKeptHistory(KINDS[o.kind].read, { ...half(shift / DAY_MS), as_of: new Date(through - shift).toISOString() }, o.signal);
      if (o.signal && o.signal.aborted) return;
    }
    /* A database that one of the two windows has no data of is left out of both. */
    const halves = [answers[0], baselineRes];
    const currentRes = withoutDatabases(o.kind, answers[0], halves);
    baselineRes = withoutDatabases(o.kind, baselineRes, halves);
    const hours = (currentRes.kind === "data" && currentRes.data && currentRes.data.compared_hours) || o.params.hours;
    const asked = {
      filtered: !!(params.tag || params.module_name || params.execution_type || params.database_name || getActiveDatabaseFilter()),
      hours,
      nowEnd: through != null ? new Date(through).toISOString() : o.params.as_of || new Date(windowEnd).toISOString(),
      beforeEnd: through != null ? new Date(through - shift).toISOString() : asOf,
      through: through != null && through < windowEnd ? new Date(through).toISOString() : null,
    };
    let plan = planComparison(o.kind, currentRes, baselineRes, {}, asked);
    if (plan.mode === "delta") {
      /* The grid waits for these, so it is drawn once and a sort the person sets is not lost. A live window's end is the one the first reply names. */
      const [now, before] = await Promise.all([
        measureKeys(o.kind, half(0), currentRes.data.window_end || o.params.as_of, currentRes, baselineRes, o.signal),
        measureKeys(o.kind, half(shift / DAY_MS), baselineRes.data.window_end || asOf, baselineRes, currentRes, o.signal),
      ]);
      if (o.signal && o.signal.aborted) return;
      if (now || before) plan = planComparison(o.kind, currentRes, baselineRes, { now, before }, asked);
    }
    if (plan.mode === "plain") {
      const card = o.plain();
      /* #6353: the notice sits INSIDE the card, between its heading and its body, not above it. The body is what the card's own read
         replaces, so a sibling of it outlives that. A card with no body to find keeps the old place above it. */
      const bodyOf = (n) => {
        if (!n) return null;
        if (typeof n.className === "string" && /\bpanel-body\b/.test(n.className)) return n;
        for (const c of Array.from(n.children || [])) { const f = bodyOf(c); if (f) return f; }
        return null;
      };
      const strip = plan.notice ? noticeStripWithDetail(plan.notice, plan.detail) : null;
      const inner = strip ? bodyOf(card) : null;
      if (inner && inner.parentNode) {
        inner.parentNode.insertBefore(strip, inner);
        mount(holder, [card]);
      } else {
        mount(holder, strip ? [strip, card] : [card]);
      }
      return;
    }
    const end = (through != null ? through : windowEnd) - shift;
    const grid = compareTable(o.viz, o.kind, plan.rows, o.statement);
    mount(body, [
      el("div", { class: "mp-metric-note", text: "Comparing against " + localTime(new Date(end - (Number(hours) || 0) * 3600000).toISOString()) + " to " + localTime(new Date(end).toISOString()) + "." + plan.note }),
      grid,
    ]);
  })();
  return holder;
}
