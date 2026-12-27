/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12810: the pure half of #/pg-compare, without page code so a test can run it. The page (pg-compare.js) makes the reads,
   and it and the Markdown show the same section objects, so both have the same rows in the same order.
   A note is a string, or {text, detail, quiet} (a reason with the whole of it, `quiet` when it is no warning).
   A cell is a string, {v, from, change} (a later value and the earlier one) or {v, more} (cut text and the whole of it). */
import { fmtBytes, fmtInt, fmtMs, fmtNum, localTime, localizeIsoText, parseUtc } from "../util.js";
import { plainText } from "../plain-text.js";

const HOUR = 3600000;

export const WITH_OPTIONS = [
  { value: "previous", label: "Previous period", shiftHours: 0 },
  { value: "yesterday", label: "Yesterday", shiftHours: 24 },
  { value: "lastweek", label: "Last week", shiftHours: 168 },
];

export const ROW_CAP = 20;
export const QUERY_TEXT_CAP = 200;

export function clampHours(h) {
  const n = Math.round(Number(h));
  return Number.isFinite(n) ? Math.min(24, Math.max(1, n)) : 1;
}

/** The address's query string, as the page's state. `end` is null when the address names none. */
export function parseCompareQuery(query) {
  const p = new URLSearchParams(String(query || ""));
  const end = Date.parse(p.get("end") || "");
  const w = p.get("with");
  return {
    server: p.get("server") || "",
    end: Number.isFinite(end) ? new Date(end).toISOString() : null,
    hours: clampHours(p.get("hours") || 1),
    with: WITH_OPTIONS.some((o) => o.value === w) ? w : "previous",
  };
}

export function compareQueryRoute(hash) {
  const h = String(hash == null ? "" : hash);
  if (h !== "#/pg-compare" && !h.startsWith("#/pg-compare?")) return null;
  const q = h.indexOf("?");
  return { name: "pgCompare", ...parseCompareQuery(q >= 0 ? h.slice(q + 1) : "") };
}

export function compareHref(state) {
  const p = new URLSearchParams({ server: state.server });
  if (state.end) p.set("end", state.end);
  p.set("hours", String(clampHours(state.hours)));
  p.set("with", state.with || "previous");
  return "#/pg-compare?" + p.toString();
}

/** The two periods, equal in length and disjoint: "previous" ends where the later one starts. */
export function periods(endMs, hours, withPick) {
  const span = clampHours(hours) * HOUR;
  const option = WITH_OPTIONS.find((o) => o.value === withPick) || WITH_OPTIONS[0];
  const shift = option.shiftHours ? option.shiftHours * HOUR : span;
  return {
    later: { startMs: endMs - span, endMs },
    earlier: { startMs: endMs - span - shift, endMs: endMs - shift },
  };
}

/* get_pg_io_stats answers "nothing found" and "not measured" without a message, so the page's fetch layer hands them over as data. */
function asEmpty(res) {
  const d = res && res.kind === "data" ? res.data : null;
  const nothing = d && (d.status === "empty" || d.status === "unavailable") && typeof d.finding === "string";
  return nothing ? { ...res, kind: "empty", status: d.status, message: d.finding, hints: d.hints } : res;
}

/* #13250: how much of `period` ({startMs, endMs}) a reply's figures cover: `{partial, from, until, hours}`. `from` is where the data of a period held
   in part starts late, `until` where it ends early (#13575), and `hours` the held length. get_pg_write_stats ends at its last sample, `window_end`. */
function heldOf(res, period) {
  const asked = period ? (period.endMs - period.startMs) / HOUR : null;
  const d = res.data;
  const last = parseUtc(d.last_sample_utc);
  const until = last ? last.toISOString() : null;
  if (d.window_truncated !== true) {
    if (res.keptHours) return { partial: true, from: null, hours: null };
    /* #13455: a gap at the period's start that is too short for the window note. The web read names the first sample after it. */
    const late = parseUtc(d.first_sample_utc);
    const first = parseUtc(d.window_start);
    if ((late || last) && period) {
      const ends = last || parseUtc(d.window_end || d.window_end_utc);
      /* A reply with no first sample starts at the period's start, measured back from the end the service answered for. */
      const asksTo = parseUtc(d.window_end_utc);
      const starts = late || first;
      const startMs = starts ? starts.getTime() : (asksTo ? asksTo.getTime() : period.endMs) - (period.endMs - period.startMs);
      const held = ((ends ? ends.getTime() : period.endMs) - startMs) / HOUR;
      return { partial: true, from: late ? late.toISOString() : null, until, hours: held > 0 ? held : null };
    }
    const newest = parseUtc(d.window_end);
    const sampled = first && newest ? (newest.getTime() - first.getTime()) / HOUR : 0;
    return { partial: false, from: null, hours: sampled > 0 ? sampled : asked };
  }
  const start = parseUtc(d.effective_start);
  const end = last || parseUtc(d.effective_end || d.window_end || d.window_end_utc);
  const endMs = end ? end.getTime() : period ? period.endMs : null;
  const hours = start && endMs != null ? (endMs - start.getTime()) / HOUR : 0;
  return hours > 0 ? { partial: true, from: start.toISOString(), until, hours } : { partial: true, from: null, until, hours: null };
}

/* One side of a section: the read's result as ok / partly / why not. `period` is the one it was asked for. */
export function sideOf(reply, period) {
  const res = asEmpty(reply);
  if (res && res.kind === "data" && res.data) {
    const d = res.data;
    /* #13244: the web read sends range_start_held only when its coverage check ran and the data starts at or before the period's start. It is absent for
       90 minutes or less and after a failed check. A cut list may hide a row. #13575: last_sample_utc says that the data ends early, for the five reads
       of samples and runs only. Gaps inside a period are not checked. */
    return { ok: true, data: d, ...heldOf(res, period), whole: d.range_start_held === true && !d.last_sample_utc && !res.keptHours && d.truncated !== true };
  }
  const why = res && res.message ? String(res.message).replace(/\s+/g, " ").trim() : "no data";
  const watched = watchedAndEmpty(res);
  const line = res && res.hints && res.hints.range_line;
  const rangeLine = typeof line === "string" && line ? localizeIsoText(plainText(line)) : null;
  const hours = period ? (period.endMs - period.startMs) / HOUR : null;
  return { ok: false, why, rangeLine, hours, body: res && res.data, status: res && res.kind === "empty" ? res.status : "error", watched, whole: watched && (res.hints || {}).window_state === "all_clear" };
}

/* An empty get_pg_autovacuum_workers reply says only in its text that the login could not read some samples. */
const UNREADABLE_TEXT = /\bsamples were unreadable\b/;
const autovacuumOff = (side) => (side.ok ? (side.data.workers || {}).autovacuum : side.status === "empty" ? (side.body || {}).autovacuum_newest_sample : null) === "off";

/* True only when the reply itself says that the whole window was collected, so its "nothing found" is a measured zero. */
function watchedAndEmpty(res) {
  if (!res || res.kind !== "empty" || res.status !== "empty" || res.notHeld || res.keptHours) return false;
  if (res.data && res.data.collected_through_note) return false;
  if (UNREADABLE_TEXT.test(res.message || "")) return false;
  const hints = res.hints || {};
  return hints.window_truncated === false && (hints.window_state == null || hints.window_state === "all_clear");
}

function cut(s, max) {
  const t = String(s ?? "");
  return t.length > max ? t.slice(0, max) + "..." : t;
}

const num = (v) => (typeof v === "number" && Number.isFinite(v) ? v : null);
const add = (a, b) => (b == null ? a : (a == null ? 0 : a) + b);
const dash = "—";

const percent = (v) => (v == null ? dash : fmtNum(v, 1) + "%");
const seconds = (v) => fmtMs(v == null ? null : v * 1000);

/** The change in words: "same", "about the same" (rounds to 0.0), "new" (from zero, unless a status says so) or a percent. */
export function changeWord(from, to, sayNew = true) {
  if (from == null || to == null) return "";
  if (from === to) return "same";
  if (from === 0) return sayNew ? "new" : "";
  const pct = ((to - from) / Math.abs(from)) * 100;
  if (Number(pct.toFixed(1)) === 0) return "about the same";
  return (pct > 0 ? "+" : "") + pct.toLocaleString(undefined, { maximumFractionDigits: 1 }) + "%";
}

/* #13250: the held hours of the two periods, or null when both are held in full and totals compare as they are. */
const heldHours = (e, l) => (e.partial || l.partial ? { earlier: e.hours, later: l.hours } : null);

/* A total's two values per held hour, null where the hours are not known. */
function perHour(p, held) {
  if (!held) return p;
  const rate = (v, hours) => (v == null || !held.earlier || !held.later ? null : v / hours);
  return { from: rate(p.from, held.earlier), to: rate(p.to, held.later) };
}

/* The change of a total. Equal rates are only "about the same" when the totals beside them differ. */
function totalChange(p, held, sayNew) {
  const r = perHour(p, held);
  const word = changeWord(r.from, r.to, sayNew);
  return word === "same" && p.from !== p.to ? "about the same" : word;
}

const emptyPair = (p) => !p.from && !p.to;
const size = (p) => (p ? Math.abs((p.to ?? 0) - (p.from ?? 0)) : 0);

/* Matches the two periods' rows on `keyOf`. `sums` are added per key, and a column with `of` is made from the sums. A row missing
   from a whole list is 0, but unknown where `cutList` says the list was cut or `part` that the period is held in part, in a made column, or in
   one that period did not measure. A row with nothing in both periods is left out. Biggest difference first, per held hour when `held` is given. */
export function matchRows(earlierRows, laterRows, spec, cutList = {}, part = {}, held = null) {
  const gather = (rows) => {
    const map = new Map();
    for (const r of Array.isArray(rows) ? rows : []) {
      if (!r || typeof r !== "object") continue;
      const id = JSON.stringify(spec.keyOf(r).map((v) => v ?? null));
      let a = map.get(id);
      if (!a) map.set(id, (a = { label: spec.labelOf(r), totals: {} }));
      for (const s of spec.sums) a.totals[s] = add(a.totals[s] ?? null, num(r[s]));
    }
    return map;
  };
  const before = gather(earlierRows);
  const after = gather(laterRows);
  const valueOf = (side, c) => (c.of ? c.of(side.totals) : side.totals[c.id] ?? null);
  const measuredIn = (map) => spec.columns.map((c) => map.size === 0 || [...map.values()].some((r) => valueOf(r, c) != null));
  const measured = { before: measuredIn(before), after: measuredIn(after) };
  const out = [];
  for (const id of new Set([...after.keys(), ...before.keys()])) {
    const b = before.get(id);
    const a = after.get(id);
    const figures = spec.columns.map((c, i) => {
      const read = (side, other, wasCut, known) => {
        if (side) return valueOf(side, c);
        return c.of || wasCut || !known || valueOf(other, c) == null ? null : 0;
      };
      return { from: read(b, a, cutList.earlier || part.earlier, measured.before[i]), to: read(a, b, cutList.later || part.later, measured.after[i]) };
    });
    if (figures.every(emptyPair)) continue;
    const below = "below top " + spec.limit;
    const mark = !b ? (cutList.earlier ? below : part.earlier ? "no full history before" : "new")
      : !a ? (cutList.later ? below : part.later ? "no full history now" : "gone") : "";
    out.push({ label: (a || b).label, mark, figures });
  }
  const known = held && held.earlier && held.later ? held : null;
  const difference = (r) => size(perHour(r.figures[0], known));
  return out.sort((x, y) => difference(y) - difference(x));
}

/* A section of metric rows: each measure's two values, the biggest percent change first ("new" before every percent). A measure with `total` is a
   total over the period. A 0 in an earlier period held in part does not make a later figure "new". */
export function measureRows(measures, e = {}, l = {}) {
  const held = heldHours(e, l);
  const compared = (m) => (m.total ? perHour(m, held) : m);
  const weightOf = ({ from, to }) => (from === 0 ? (to ? Infinity : 0) : from == null || to == null ? -1 : Math.abs((to - from) / from));
  const weight = (m) => weightOf(compared(m));
  return measures
    .filter((m) => !emptyPair(m))
    .sort((x, y) => (weight(x) === weight(y) ? 0 : weight(y) > weight(x) ? 1 : -1))
    .map((m) => {
      const format = m.format || fmtInt;
      return [m.label, format(m.from), format(m.to), (m.total ? totalChange(m, held, !e.partial) : changeWord(m.from, m.to, !e.partial)) || dash];
    });
}

function sumOf(rows, field) {
  let t = null;
  for (const r of rows || []) t = add(t, num(r && r[field]));
  return t;
}

function activityTotals(d) {
  const rows = d.databases || [];
  const commit = sumOf(rows, "xact_commit");
  const rollback = sumOf(rows, "xact_rollback");
  const hit = sumOf(rows, "blks_hit");
  const read = sumOf(rows, "blks_read");
  return {
    "Transactions": add(commit, rollback),
    "Rows returned": sumOf(rows, "tup_returned"),
    "Rows fetched": sumOf(rows, "tup_fetched"),
    "Rows inserted": sumOf(rows, "tup_inserted"),
    "Rows updated": sumOf(rows, "tup_updated"),
    "Rows deleted": sumOf(rows, "tup_deleted"),
    "Temp files written": num(d.total_temp_bytes) ?? sumOf(rows, "temp_bytes"),
    "Cache hit": hit + read > 0 ? Math.round((hit / (hit + read)) * 1000) / 10 : null,
    "Deadlocks": num(d.total_deadlocks) ?? sumOf(rows, "deadlocks"),
  };
}

/* A sentence for what `test` finds: said once when it is true of both periods, else with the period's name. */
const sideNote = (e, l, test, text) => periodNote(test(e.data), test(l.data), text);
function periodNote(before, after, text) {
  if (before && after) return text;
  return before || after ? (before ? "Earlier" : "Later") + " period: " + text : null;
}

/* Why an Activity row has a dash on one side. */
const ROW_COUNTS = ["tup_returned", "tup_fetched", "tup_inserted", "tup_updated", "tup_deleted"];
function activityGaps(e, l) {
  const counted = (d) => ROW_COUNTS.some((f) => sumOf(d.databases, f) != null);
  const noBlocks = (d) => sumOf(d.databases, "blks_hit") === 0 && sumOf(d.databases, "blks_read") === 0;
  const out = [];
  if (counted(e.data) !== counted(l.data)) {
    const gap = counted(e.data) ? l : e;
    out.push((gap === e ? "Earlier" : "Later") + " period: " + (gap.zeroed ? "the read gives no row counts." : "row counts were not collected."));
  }
  if (noBlocks(e.data) !== noBlocks(l.data)) out.push(sideNote(e, l, noBlocks, "No blocks were read, so there is no cache hit figure."));
  return out;
}

/* Without the collected setting the reply infers io_timing_tracked from the rows, so nothing is said of the setting then. */
const timingGuessed = (d) => String(d.io_timing_source || "").startsWith("inferred");
const ioGaps = (e, l) => [
  sideNote(e, l, (d) => d.io_timing_tracked === false && !timingGuessed(d), "Read time was not measured. It needs track_io_timing."),
  sideNote(e, l, (d) => d.io_timing_tracked === false && timingGuessed(d), "No read time was recorded."),
  sideNote(e, l, (d) => d.write_counters_tracked_anywhere === false, "Writes were not counted."),
].filter(Boolean).map((text) => ({ text, quiet: true }));

const WRITE_FIELDS = [
  ["Timed checkpoints", "checkpoints_timed"],
  ["Requested checkpoints", "checkpoints_requested"],
  ["Restart points", "restartpoints_done"],
  ["Checkpoint write time", "checkpoint_write_time_ms", fmtMs],
  ["Checkpoint sync time", "checkpoint_sync_time_ms", fmtMs],
  ["Checkpoint buffers", "buffers_written_checkpoint"],
  ["Background writer buffers", "buffers_clean"],
  ["WAL written", "wal_bytes", fmtBytes],
  ["WAL records", "wal_records"],
  ["WAL full page images", "wal_fpi"],
];

const CHECKPOINT_FIELDS = new Set(["checkpoints_timed", "checkpoints_requested", "restartpoints_done", "checkpoint_write_time_ms", "checkpoint_sync_time_ms", "buffers_written_checkpoint"]);

/* Only an Aurora reply has a checkpoint_note: its checkpoint figures say nothing about the write load. */
const auroraNote = (e, l) => l.data.checkpoint_note || e.data.checkpoint_note || null;
const noWal = (d) => typeof d.wal_availability === "string" && d.wal_availability.startsWith("not_collected");
const walReason = (e, l) => String((noWal(l.data) ? l : e).data.wal_availability).replace(/^not_collected:?\s*/, "");

/* Only a standby makes restart points. */
const madeRestartpoints = (e, l) => e.data.restartpoints_done > 0 || l.data.restartpoints_done > 0;
const drawnFields = (e, l) => WRITE_FIELDS.filter(([, f]) => !(auroraNote(e, l) && CHECKPOINT_FIELDS.has(f)) && (f !== "restartpoints_done" || madeRestartpoints(e, l)));

function writeRows(e, l) {
  return measureRows(drawnFields(e, l).map(([label, f, format]) => ({ label, from: num(e.data[f]), to: num(l.data[f]), format, total: true })), e, l);
}

/* Why figures of the section are left out or a dash. */
function writeNotes(e, l) {
  const aurora = auroraNote(e, l);
  const walGone = noWal(e.data) || noWal(l.data);
  const wal = walGone ? walReason(e, l) : null;
  const reset = (d) => d.counter_reset === true && drawnFields(e, l).some(([, f]) => num(d[f]) == null && !(noWal(d) && f.startsWith("wal_")));
  const out = [];
  if (aurora) {
    out.push({
      text: "On Aurora, checkpoints run on a fixed clock whatever the write load, so they are left out." + (walGone ? " WAL figures do not exist there." : ""),
      detail: [aurora, wal].filter(Boolean).join(" "),
      quiet: true,
    });
  } else {
    if (walGone) out.push({ text: sideNote(e, l, noWal, "WAL figures are not collected on this server."), detail: wal, quiet: true });
    out.push(sideNote(e, l, (d) => d.postmaster_restarted === true, "PostgreSQL restarted, so requested checkpoints and the checkpoint times and buffers have no figure."));
  }
  out.push(sideNote(e, l, reset, "Statistics were reset, so some figures are missing."));
  return out;
}

/* A reply with rows does not prove that the period was watched to its end, so these say "recorded". A null is no zero, so each sentence needs its own counters measured in both periods. */
function quietWrites(e, l) {
  if (!e.ok || !l.ok) return null;
  const zero = (...fields) => fields.every((f) => e.data[f] === 0 && l.data[f] === 0);
  if (auroraNote(e, l)) return zero("buffers_clean") ? "No buffers written by the background writer were recorded in either period." : null;
  return zero("checkpoints_timed", "checkpoints_requested") && !madeRestartpoints(e, l) ? "No checkpoint was recorded in either period." : null;
}

/* The most runs get_pg_autovacuum_workers returns in longest_runs. */
const LONGEST_RUNS = 5;
const longestRuns = (side) => side.data.window?.longest_runs || [];
const runsMayBeCut = (side) => longestRuns(side).length >= LONGEST_RUNS;
const runLabel = (r) => "Longest run: " + (r.database ?? "?") + "." + (r.relation ?? "?");

/* One line per period where a run of the other period may rank below the ones read, or lie in the part that is not held. */
function runNotes(e, l) {
  const lacks = (side, other) => {
    const listed = new Set(longestRuns(side).map(runLabel));
    return longestRuns(other).some((r) => !listed.has(runLabel(r)));
  };
  return [["Earlier", e, l], ["Later", l, e]].map(([name, side, other]) => {
    if (!(runsMayBeCut(side) || side.partial) || !lacks(side, other)) return null;
    return name + " period: " + (runsMayBeCut(side) ? "only the " + LONGEST_RUNS + " longest runs are read, a dash is a run not among them." : "a dash is a run that its held part does not show.");
  });
}

const unreadNotes = (e, l) => [["Earlier", e], ["Later", l]].map(([name, side]) => {
  const w = side.data.window || {};
  return w.unreadable_samples > 0 ? name + " period: " + fmtInt(w.unreadable_samples) + " of " + fmtInt(w.samples) + " samples could not be read, so workers can be missing." : null;
});

function vacuumTotals(d) {
  const w = d.window || {};
  const share = num(w.saturated_share);
  const out = {
    "Peak workers": num(w.peak_workers),
    "All workers busy, share of samples": share == null ? null : Math.round(share * 1000) / 10,
  };
  for (const r of w.longest_runs || []) {
    const label = runLabel(r);
    const ran = num(r.running_seconds);
    out[label] = ran == null ? out[label] ?? null : Math.max(out[label] ?? 0, ran);
  }
  return out;
}

const FORMATS = { "Temp files written": fmtBytes, "Cache hit": percent, "All workers busy, share of samples": percent };
const formatOf = (label) => (label.startsWith("Longest run") ? seconds : FORMATS[label] || fmtInt);

/* A share, a peak or a longest run is no total over the period (#13250). */
const NO_TOTAL = new Set(["Cache hit", "Peak workers", "All workers busy, share of samples"]);
const isTotal = (label) => !NO_TOTAL.has(label) && !label.startsWith("Longest run");

/* Two {label: value} objects as measures. A label that only one side has is `absent.earlier` or `absent.later` on the other. */
function pair(before, after, absent = {}) {
  const gap = (side, label, none) => (label in side ? side[label] : none ?? null);
  return [...new Set([...Object.keys(after), ...Object.keys(before)])]
    .map((label) => ({ label, from: gap(before, label, absent.earlier), to: gap(after, label, absent.later), format: formatOf(label), total: isTotal(label) }));
}

/* One line per period whose list was cut, so the row count under the table does not read as every row. */
const cutNotes = (limit) => (e, l) => [["Earlier", e], ["Later", l]]
  .map(([name, side]) => (side.data.truncated === true ? name + " period: only the top " + limit + " rows were read." : null));

const wasReset = (side) => ((side.data || {}).databases || []).some((r) => r && r.counters_were_reset === true);
const resetNotes = (e, l) => [["Earlier", e], ["Later", l]]
  .map(([name, side]) => (wasReset(side)
    ? name + " period: statistics were reset, so its totals are lower bounds." : null));

/* A statement cut for its cell keeps the whole text in `more`. */
function queryCell(r, prefix = "") {
  const text = r.query_text || "queryid " + r.queryid;
  const v = prefix + cut(text, QUERY_TEXT_CAP);
  return text.length > QUERY_TEXT_CAP ? { v, more: prefix + text } : v;
}
const queryLabel = (r) => queryCell(r, (r.database_name ?? "") + ": ");

/* A matched figure: the later value, and the earlier one with the change. A total whose held hours are not known has a dash for its change. */
function figureCell(f, column, held) {
  if (f.from == null && f.to == null) return dash;
  const format = column.format || fmtInt;
  const total = !column.of;
  const unknown = total && held && !(held.earlier && held.later) && f.from != null && f.to != null;
  return { v: format(f.to), from: format(f.from), change: unknown ? dash : total ? totalChange(f, held, false) : changeWord(f.from, f.to, false) };
}

function matched(earlierRows, laterRows, earlier, later, spec) {
  const cutList = { earlier: earlier.data.truncated === true, later: later.data.truncated === true };
  const held = heldHours(earlier, later);
  return matchRows(earlierRows, laterRows, spec, cutList, { earlier: earlier.partial, later: later.partial }, held)
    .map((r) => [r.label, r.mark, ...r.figures.map((f, i) => figureCell(f, spec.columns[i], held))]);
}

/* The queryids the top query lists hold under more than one database. A captured plan carries no database, so these mix. */
export function sharedQueryIds(...lists) {
  const seen = new Map();
  for (const r of lists.flatMap((l) => l || [])) {
    const id = String(r.queryid);
    if (!seen.has(id)) seen.set(id, new Set());
    seen.get(id).add(r.database_name);
  }
  return new Set([...seen].filter(([, databases]) => databases.size > 1).map(([id]) => id));
}

/* Queries that ran under a plan shape in the later period which the earlier one did not hold. A generic plan is an estimate that never ran. */
export function planChanges(earlierPlans, laterPlans, mixed = new Set()) {
  const byQuery = (rows) => {
    const map = new Map();
    for (const r of rows || []) {
      if (!r || r.plan_hash == null || r.plan_source === "generic") continue;
      const id = String(r.queryid);
      let q = map.get(id);
      if (!q) map.set(id, (q = { label: queryCell(r), hashes: new Set(), ms: 0 }));
      q.hashes.add(String(r.plan_hash));
      q.ms += num(r.total_duration_ms) || 0;
    }
    return map;
  };
  const before = byQuery(earlierPlans);
  const changed = [];
  for (const [id, q] of byQuery(laterPlans)) {
    const b = before.get(id);
    if (!mixed.has(id) && b && [...q.hashes].some((h) => !b.hashes.has(h))) {
      changed.push({ ms: q.ms, row: [q.label, [...b.hashes].join(" "), [...q.hashes].join(" ")] });
    }
  }
  return changed.sort((x, y) => y.ms - x.ms).map((c) => c.row);
}

const count = (id) => ({ id });
const duration = (id) => ({ id, format: fmtMs });
const MEASURE_HEADERS = ["Measure", "Earlier", "Later", "Change"];

/* The two-sided sections: the read each makes, and the table made from two good sides. `zero` is the reply that a watched
   period with nothing in it stands for. A read whose empty reply measures nothing has none. `quiet` is said when both periods were
   watched and nothing happened: words that "in either period." or "." ends, or a function of the two sides that gives the sentence.
   `emptyText` gives the words for an empty table when that is not proven, null for none. It is asked only with two good sides.
   `unsure` is true when the replies themselves say that a zero may hide activity, so nothing is called quiet.
   `totals` is false where no measure is a total over the period.
   `finding` is a warning read from the two replies as they came, with or without rows. `none` stands for a long reason of a period without an answer. */
export const SECTIONS = [
  {
    id: "activity", title: "Activity", read: "get_pg_database_stats", limit: 1000, quiet: "No database activity was recorded", unsure: (e, l) => wasReset(e) || wasReset(l),
    headers: MEASURE_HEADERS, textColumns: 1,
    zero: { databases: [{ xact_commit: 0, xact_rollback: 0, blks_hit: 0, blks_read: 0 }], total_temp_bytes: 0, total_deadlocks: 0 },
    rows: (e, l) => measureRows(pair(activityTotals(e.data), activityTotals(l.data)), e, l),
    note: (e, l) => [...cutNotes(1000)(e, l), ...resetNotes(e, l), ...activityGaps(e, l)],
  },
  {
    id: "queries", title: "Top queries", read: "get_pg_top_queries", limit: 100, quiet: "No statement was recorded",
    headers: ["Query", "Status", "Total time", "Calls", "Time per call"], textColumns: 2, note: cutNotes(100),
    rows: (e, l) => matched(e.data.queries, l.data.queries, e, l, {
      limit: 100, keyOf: (r) => [r.database_name, r.queryid], labelOf: queryLabel, sums: ["total_exec_time_ms", "calls"],
      columns: [duration("total_exec_time_ms"), count("calls"), { of: (t) => (t.calls > 0 && t.total_exec_time_ms != null ? t.total_exec_time_ms / t.calls : null), format: fmtMs }],
    }),
  },
  {
    id: "waits", title: "Waits", read: "get_pg_wait_stats", limit: 100, quiet: "No waits were recorded",
    headers: ["Wait", "Status", "Wait time", "Waits"], textColumns: 2, note: cutNotes(100),
    rows: (e, l) => matched(e.data.waits, l.data.waits, e, l, {
      limit: 100, keyOf: (r) => [r.wait_type, r.wait_event], labelOf: (r) => r.wait_type + ": " + r.wait_event,
      sums: ["total_wait_time_ms", "waits"], columns: [duration("total_wait_time_ms"), count("waits")],
    }),
  },
  {
    id: "io", title: "I/O", read: "get_pg_io_stats", limit: 100, quiet: "No reads from storage were recorded", none: "I/O was not measured in full",
    headers: ["Source", "Status", "Reads", "Read time", "Writes"], textColumns: 2, zero: { combinations: [] }, note: (e, l) => [...cutNotes(100)(e, l), ...ioGaps(e, l)],
    rows: (e, l) => matched(e.data.combinations, l.data.combinations, e, l, {
      limit: 100, keyOf: (r) => [r.backend_type, r.object_type, r.context], labelOf: (r) => [r.backend_type, r.object_type, r.context].join(", "),
      sums: ["reads", "read_time_ms", "writes"], columns: [count("reads"), duration("read_time_ms"), count("writes")],
    }),
  },
  {
    id: "writes", title: "Checkpoints and WAL", read: "get_pg_write_stats", quiet: quietWrites,
    headers: MEASURE_HEADERS, textColumns: 1,
    rows: writeRows, note: writeNotes, emptyText: (e, l) => (auroraNote(e, l) ? null : NO_FIGURES),
  },
  {
    id: "vacuum", title: "Autovacuum", read: "get_pg_autovacuum_workers", totals: false, quiet: "No autovacuum worker ran", none: "The workers were not watched in full",
    headers: MEASURE_HEADERS, textColumns: 1,
    zero: { window: { peak_workers: 0, saturated_share: 0, longest_runs: [] } },
    rows: (e, l) => measureRows(pair(vacuumTotals(e.data), vacuumTotals(l.data), { earlier: runsMayBeCut(e) || e.partial ? null : 0, later: runsMayBeCut(l) || l.partial ? null : 0 }), e, l),
    note: (e, l) => [...runNotes(e, l), ...unreadNotes(e, l)],
    finding: (e, l) => periodNote(autovacuumOff(e), autovacuumOff(l), "Autovacuum was off in the newest sample. Workers then start only to prevent wraparound."),
  },
  {
    id: "plans", title: "Changed plans", read: "get_pg_plans", limit: 100, totals: false, none: "No plan was captured",
    quiet: (e, l, mixed) => (!e.ok && !l.ok ? "No plan was captured in either period." : mixed && mixed.size ? null : "No changed plan was captured."),
    headers: ["Query", "Earlier plans", "Later plans"],
    rows: (e, l, mixed) => planChanges(e.data.plans, l.data.plans, mixed), emptyText: () => "No changed plan was found among the plans that were read.",
    note: (e, l, mixed) => [
      mixed && mixed.size ? "Queries in more than one database are left out." : null,
      e.data.truncated ? "Earlier period: only the top 100 plans were read, so a later plan may not be new." : null,
      l.data.truncated ? "Later period: only the top 100 plans were read, so a changed plan can be missing." : null,
      e.partial ? "Earlier period: held in part, so a later plan may not be new." : null,
      l.partial ? "Later period: held in part, so a changed plan can be missing." : null,
    ],
  },
];

/* The waits of a server without measured wait totals: the sampled read, one row per wait and query, added up per wait. */
const sampledMs = (rows) => (rows || []).filter(Boolean).map((r) => {
  const s = num(r.session_seconds);
  return { ...r, ms: num(r.estimated_wait_ms) ?? (s == null ? null : s * 1000) };
});

export const SAMPLED_WAITS = {
  id: "waits", title: "Waits", read: "get_pg_wait_sampling", limit: 1000, quiet: "No sampled waits were recorded",
  headers: ["Wait", "Status", "Sampled wait time (estimate)"], textColumns: 2, zero: { waits: [] },
  rows: (e, l) => matched(sampledMs(e.data.waits), sampledMs(l.data.waits), e, l, {
    limit: 1000, keyOf: (r) => [r.event_type, r.wait_event], labelOf: (r) => r.event_type + ": " + r.wait_event,
    sums: ["ms"], columns: [duration("ms")],
  }),
  note: (e, l) => (e.data.truncated || l.data.truncated ? "Totals cover the top 1000 wait and query rows." : null),
};

/* The most hours get_pg_server_config_changes takes. */
const CONFIG_MAX_HOURS = 168;

export const CONFIG_SECTION = { id: "config", title: "Configuration changes", read: "get_pg_server_config_changes", none: "This span was not watched in full", quiet: "No setting changed", headers: ["Changed at", "Setting", "Old", "New", "Unit"] };

/* One two-sided section as drawn and as printed. A side that answered no data or an error is named and nothing is compared,
   but a watched period with nothing in it is compared as zero when the other one has rows. */
export function buildSection(def, earlierSide, laterSide, mixed) {
  const found = def.finding && def.finding(earlierSide, laterSide);
  const notes = found ? [found] : [];
  const orZero = (name, side, other) => {
    if (!side.watched || !other.ok || !def.zero) return side;
    notes.push({ text: name + " period: watched, with nothing recorded.", detail: side.why, quiet: true });
    return { ok: true, data: def.zero, partial: false, hours: side.hours, whole: side.whole, zeroed: true };
  };
  const earlier = orZero("Earlier", earlierSide, laterSide);
  const later = orZero("Later", laterSide, earlierSide);
  const quiet = quietText(def, earlier, later, mixed);
  const rows = earlier.ok && later.ok ? def.rows(earlier, later, mixed) : null;
  if (!earlier.ok && !later.ok && quiet) {
    notes.push({ text: quiet, detail: earlier.why === later.why ? later.why : "Earlier period: " + earlier.why + " Later period: " + later.why, quiet: true });
  } else if (sameReason(earlier, later) && earlier.rangeLine === later.rangeLine) {
    notes.push({
      text: earlier.status === "error" ? "Neither period could be read." : earlier.rangeLine ? "Both periods: " + earlier.rangeLine : shortReason(def, earlier) + " in either period.",
      detail: earlier.why === later.why ? later.why : "Earlier period: " + earlier.why + " Later period: " + later.why,
    });
  } else {
    for (const [name, side] of [["Earlier", earlier], ["Later", later]]) {
      if (!side.ok && side.whole && typeof def.quiet === "string") notes.push({ text: name + " period: " + def.quiet + ".", detail: side.why, quiet: true });
      else if (!side.ok) notes.push(whyNote(name + " period: ", def, side));
    }
    const part = partNote(earlier, later, rows, def.totals !== false && !!rows && rows.length > 0);
    if (part) notes.push(part);
  }
  if (rows && def.note) notes.push(...[def.note(earlier, later, mixed)].flat().filter(Boolean));
  return finish(def, notes, rows, quiet, rows && def.emptyText ? def.emptyText(earlier, later) : NO_FIGURES);
}

/* #13244: for two replies that hold no figure to show, where nothing proves that both periods were watched. It speaks of the figures only. */
const NO_FIGURES = "Every figure is 0 or missing in both periods.";

/* #13250: the sentence for a period held in part, or null. `compares`: the section shows the change of a total in `rows`. The words are those of the SQL Server
   Compare grids (top-compare.js). */
function partNote(earlier, later, rows, compares) {
  const parts = [["the earlier period", earlier], ["the later period", later]].filter(([, side]) => side.ok && side.partial);
  if (!parts.length) return null;
  const two = parts.length === 2;
  const spans = parts.map(([name, side]) => {
    const late = side.from || !side.until ? "starts at " + (side.from ? localTime(side.from) : "a time the reply does not name") : null;
    const early = side.until ? "ends at " + localTime(side.until) : null;
    return (two ? "the data of " + name : "its data") + " " + [late, early].filter(Boolean).join(" and ");
  });
  const covered = (side) => (!side.until ? "after its start" : side.from ? "between its start and its end" : "before its end");
  const [a, b] = parts.map(([, side]) => covered(side));
  const cover = two
    ? (a === b ? "each period's figures cover only the part " + a : "the figures of " + parts[0][0] + " cover only the part " + a + " and those of " + parts[1][0] + " the part " + b)
    : "its figures cover only the part " + (a === "after its start" ? "after it" : a === "before its end" ? "before it" : "between the two");
  const fromZero = earlier.partial && (rows || []).some((r) => r.length === 4 && r[3] === dash && r[1] !== dash && r[2] !== dash);
  const change = !compares ? "" : ", and the change of a total " +
    (heldHoursKnown(earlier, later) ? "compares hourly rates" + (fromZero ? " (" + dash + " from 0, which may not be new)" : "") : "shows " + dash + ", because the held hours are not known");
  return "The store holds only part of " + (two ? "each period" : parts[0][0]) + ": " + spans.join(parts.some(([, side]) => side.from && side.until) ? ", and " : " and ") +
    ", so " + cover + change + ".";
}
const heldHoursKnown = (e, l) => !!(e.hours && l.hours);

/* The section's sentence for two periods that were both watched whole, or null. */
function quietText(def, earlier, later, mixed) {
  if (!earlier.whole || !later.whole || !def.quiet || (def.unsure && def.unsure(earlier, later))) return null;
  if (typeof def.quiet === "string") return def.quiet + " in either period.";
  return def.quiet(earlier, later, mixed);
}

/* The few words for a reason that is too long to show. */
function shortReason(def, side) {
  if (side.status === "not_collected") return "Not collected on this server";
  return def.none || "Nothing to compare";
}

/* Both periods failed for one reason: their sentences differ only in figures and times. */
function sameReason(a, b) {
  const shape = (s) => s.status + " " + s.why.replace(/\d+/g, "#");
  return !a.ok && !b.ok && shape(a) === shape(b);
}

/* The sentence that places the period in time comes first (#13244). A short reason is shown whole. A long one is a plain sentence with the whole of it behind "More detail". */
function whyNote(prefix, def, side) {
  if (side.rangeLine) return side.why === side.rangeLine ? prefix + side.why : { text: prefix + side.rangeLine, detail: side.why };
  if (side.why.length <= 160) return prefix + side.why;
  const text = side.status === "error" ? "The read failed." : shortReason(def, side) + ".";
  return { text: prefix + text, detail: side.why };
}

/* The reads the configuration section makes, newest first. One covers both periods. When they reach back further than the read
   does, a second one covers the earlier period, and `name` tells the two apart in a note. */
export function configReads(p) {
  const hoursOf = (w) => Math.round((w.endMs - w.startMs) / HOUR);
  const span = hoursOf({ startMs: p.earlier.startMs, endMs: p.later.endMs });
  if (span <= CONFIG_MAX_HOURS) return [{ name: "", window: p.later, hours: span }];
  return [
    { name: "After the earlier period", window: p.later, hours: CONFIG_MAX_HOURS },
    { name: "Earlier period", window: p.earlier, hours: hoursOf(p.earlier) },
  ];
}

/* `parts` holds {name, side} per read of configReads, in its order. An empty side is no finding unless its span was watched. */
export function buildConfigSection(parts, timeText) {
  const notes = [];
  const say = (name, text) => notes.push(name ? name + ": " + text : text[0].toUpperCase() + text.slice(1));
  const missing = parts.filter(({ side }) => !side.ok && !side.watched);
  if (missing.length === 2 && sameReason(missing[0].side, missing[1].side)) {
    notes.push(whyNote("", CONFIG_SECTION, missing[0].side));
  } else {
    for (const { name, side } of missing) notes.push(whyNote(name ? name + ": " : "", CONFIG_SECTION, side));
  }
  /* A change at the instant where the two reads meet is in both answers. */
  const changes = new Map();
  for (const { name, side } of parts.filter((x) => x.side.ok)) {
    const list = side.data.changes || [];
    if (side.partial) say(name, "partly collected.");
    if (side.data.truncated) say(name, "only the newest " + list.length + " changes were read.");
    for (const c of list) changes.set(JSON.stringify(c), c);
  }
  const rows = [...changes.values()].map((c) => [
    timeText(c.changed_at),
    [c.database_name, c.role_name, c.name].filter(Boolean).join(" "),
    c.old_value ?? dash,
    c.new_value ?? dash,
    c.unit || dash,
  ]);
  const whole = parts.every(({ side }) => side.whole);
  if (missing.length && !rows.length) {
    /* Two reads: the one that was watched and found nothing is named beside the one without an answer. */
    for (const { name, side } of parts) if (name && !side.ok && side.whole) notes.push({ text: name + ": " + CONFIG_SECTION.quiet + ".", quiet: true });
  }
  return finish(CONFIG_SECTION, notes, missing.length && !rows.length ? null : rows, whole ? CONFIG_SECTION.quiet + "." : null);
}

/* `quiet` is the sentence for an empty list of two watched periods. Without it `emptyText` is said, or nothing when that is null. */
function finish(def, notes, rows, quiet, emptyText = "No rows.") {
  if (rows && rows.length === 0 && (quiet || emptyText)) notes.push(quiet ? { text: quiet, quiet: true } : emptyText);
  if (rows && rows.length > ROW_CAP) notes.push(ROW_CAP + " of " + rows.length + " rows.");
  let shown = rows ? rows.slice(0, ROW_CAP) : [];
  let headers = def.headers;
  let textColumns = def.textColumns ?? headers.length;
  /* The status column shows only when a row has a status. */
  if (headers[1] === "Status" && shown.every((r) => !r[1])) {
    headers = headers.filter((h, i) => i !== 1);
    shown = shown.map((r) => r.filter((c, i) => i !== 1));
    textColumns -= 1;
  }
  return { id: def.id, title: def.title, headers, textColumns, notes, rows: shown };
}

export function periodText(p, timeText, zone) {
  return timeText(new Date(p.startMs).toISOString()) + " to " + timeText(new Date(p.endMs).toISOString()) + " (" + zone + ")";
}

/* The line under a later value: "was 60,000 (+8%)". */
export const wasText = (c) => "was " + c.from + (c.change ? " (" + c.change + ")" : "");

function cellMarkdown(c) {
  if (c == null || typeof c !== "object") return c;
  return c.from === undefined ? c.v : c.v + " (was " + c.from + (c.change ? ", " + c.change : "") + ")";
}

const md = (v) => String(v ?? "").replace(/\\/g, "\\\\").replace(/\|/g, "\\|").replace(/</g, "\\<").replace(/\r\n|\r|\n/g, " ");

export function reportMarkdown(report) {
  const out = ["# " + md(report.server), "", "Earlier: " + md(report.earlier), "Later: " + md(report.later)];
  for (const s of report.sections) {
    out.push("", "## " + s.title, "");
    for (const n of s.notes) {
      if (typeof n === "string") out.push(md(n), "");
      else out.push(md(n.text), "", ...(n.detail ? [md(n.detail), ""] : []));
    }
    if (!s.rows.length) continue;
    out.push("| " + s.headers.map(md).join(" | ") + " |", "|" + s.headers.map(() => "---|").join(""));
    for (const r of s.rows) out.push("| " + r.map((c) => md(cellMarkdown(c))).join(" | ") + " |");
  }
  return out.join("\n") + "\n";
}
