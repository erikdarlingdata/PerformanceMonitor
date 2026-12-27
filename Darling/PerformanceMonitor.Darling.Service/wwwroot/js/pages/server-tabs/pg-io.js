/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { fmtBytes, fmtNum, localTime, trendSubject } from "../../util.js";


/* `total_reads` / `total_read_time_ms` are the WINDOW's (#3613); the combination count is the PAGE's and is
   labelled as such - the read spells it `combinations_returned` since #3653, the same `<noun>s_returned` key
   every other paged tool uses, so a bare "Combinations" tile beside two window totals cannot be read as the
   window's third. */
export const PG_IO_SUMMARY_STATS = [
  { key: "total_reads", label: "Reads", format: "int" },
  { key: "total_read_time_ms", label: "Read time", format: "ms" },
  { key: "busiest_by_read_time", label: "Busiest", format: "text", small: true, wrap: true, appendKey: "busiest_rank_note" },
  { key: "write_counters_tracked_anywhere", label: "Write counters tracked", format: "bool" },
];

/* ─────────────────────────── PostgreSQL column descriptors ─────────────────────────── */

/* #2629: the stock-PostgreSQL wait grid. Samples FIRST and the estimate beside it, deliberately the
   opposite emphasis from PG_WAIT_COLUMNS above — that one reports measured time, this one reports how many
   times a periodic profiler caught a backend in a state. Leading with the estimate would present a derived
   number as the observation and hide that its error grows as the event gets rarer. */
/* #2629 column sets for the eight reads that reached the web only now. */

/* Rates lead, counts do not appear: the interval lengths are not uniform, so two raw counts side by side
   are not comparable and the per-second figures are. Avg read ms renders blank rather than 0.00 wherever
   track_io_timing is off - which is the DEFAULT - because a zero there is a fact about the configuration
   and, printed as a latency, the most reassuring wrong number on the page. */
/* The bucket's single worst interval is drawn in the ramp's light grey: beside its pooled twin in the ramp's second blue, two lines of one hue cannot be told apart in the legend. */
const PEAK_COLOR = "#e0e0e0";
/* #13450: when track_io_timing changed, and null when it did not. The setting is read from snapshots, so a change lies between two of them. */
function ioTimingChangeText(data) {
  const changes = (data && data.io_timing_changes) || [];
  if (!changes.length) return null;
  return "track_io_timing was " + changes.slice(-3).map((c) => (c.other_node || c.other_node === null
    ? (c.switched_on ? "off" : "on") + " at " + localTime(c.after) + " and " + (c.switched_on ? "on" : "off") + " at " + localTime(c.seen_at)
      + (c.other_node === null ? ", and it is not known whether another node took over between them" : ", with a step to another node between them")
    : "switched " + (c.switched_on ? "on" : "off") + " between " + localTime(c.after) + " and " + localTime(c.seen_at))).join(", then ") + "."
    + (changes.length > 3 ? " It also changed before that." : "");
}
/* The part of the range whose setting is not known, or null. */
function ioTimingUnknownText(data) {
  if (data && data.io_timing_read_failed) return "The settings history could not be read, so it is not known whether track_io_timing was on.";
  if (data && String(data.io_timing_source || "").startsWith("inferred")) return "It is not known whether track_io_timing was on.";
  const before = data && data.io_timing_unknown_before;
  const after = data && data.io_timing_unknown_after;
  const bounds = [before ? "before " + localTime(before) : null, after ? "after " + localTime(after) : null].filter(Boolean).join(" or ");
  return bounds ? "The track_io_timing setting is not known " + bounds + "." : null;
}
/* The I/O trend's note: a change, and the part of the range whose setting is not known. */
function ioTrendTimingNote(data) {
  const change = ioTimingChangeText(data);
  const unknown = ioTimingUnknownText(data);
  const walOnly = data && data.io_timing_tracked === false && (data.points || []).some((p) => p.avg_read_ms !== null && p.avg_read_ms !== undefined);
  return [
    change ? change + " Data file read latency is drawn only where it was on." : null,
    unknown ? unknown + " Read latency is drawn there only where a time was recorded." : null,
    walOnly ? "Read latency here is of WAL only, which track_wal_io_timing times." : null,
  ].filter(Boolean).join(" ") || null;
}
/* The I/O grid's note: its rows sum the whole range, so a setting that held for a part of it leaves no time to show. WAL has a setting of its own. */
export function pgIoTimingNote(data) {
  if (!data) return null;
  const change = ioTimingChangeText(data);
  const unknown = ioTimingUnknownText(data);
  const timed = data.io_timing_tracked !== false;
  const untimed = (r) => (r.reads > 0 && r.read_time_ms === null) || (r.writes > 0 && r.write_time_ms === null);
  const wal = (data.combinations || []).some((r) => r.object_type === "wal" && (!timed || untimed(r)))
    ? "WAL rows follow track_wal_io_timing instead, and show a time only when one was recorded." : null;
  const partly = (data.combinations || []).some((r) => r.read_time_ms > 0 && r.timed_reads < r.reads)
    ? "Avg Read counts only the reads with a recorded time. An hour in which timing was switched can count all of its reads." : null;
  const guessed = String(data.io_timing_source || "").startsWith("inferred");
  const parts = data.io_timing_part_only
    ? [change || unknown + " It was off in the rest, and times were recorded all the same.", "These rows cover both sides of that, so no time is shown.", wal, partly]
    : timed ? [unknown, wal, partly]
    : guessed ? ["No data file time was recorded.", unknown, wal, partly]
    : ["No read, write or extend time is shown because track_io_timing is off.", unknown, wal, partly];
  return parts.filter(Boolean).join(" ") || null;
}
/* #7394: avg_read_ms is null on every point for two different reasons, and the page says only the one the payload proves. The server's
   track_io_timing setting is stated only when get_pg_io_trend reports it as the target's own collected setting (io_timing_tracked false and an
   io_timing_source that is not "inferred"). With timing on, null means that the pair did no reads, or that none
   was timed (WAL reads have a setting of their own). Otherwise the page cannot tell which, so it says so. */
function noReadLatencyText(data) {
  const prefix = "No read latency in this window: ";
  if (data && data.io_timing_tracked === true && data.total_reads > 0) return prefix + "no read here has a recorded time that counts. WAL I/O follows track_wal_io_timing, not track_io_timing.";
  if (data && data.io_timing_tracked === true && ((data.io_timing_changes || []).length || data.io_timing_unknown_before || data.io_timing_unknown_after)) return prefix + "this backend and context did no reads while the server is known to have timed them.";
  if (data && data.io_timing_tracked === true) return prefix + "this backend and context did no reads here, so there is no read time to average.";
  if (data && data.io_timing_tracked === false && !String(data.io_timing_source || "inferred").startsWith("inferred")) {
    return prefix + "the server has track_io_timing off (the default), so PostgreSQL does not time reads and there is no latency to chart.";
  }
  return prefix + "either this backend and context did no reads here, or the server is not timing reads (track_io_timing off, the default), and this page cannot tell which.";
}
/* read_bytes_per_second is null when the pair has no byte counters and no block size to estimate from (bytes_source "unavailable"),
   and also when the pair did no reads. */
function noReadBytesText(data) {
  const prefix = "No read bytes in this window: ";
  const source = data && data.bytes_source;
  if (source === "unavailable") return prefix + "this pair has no byte counters and no operation size to estimate them from.";
  if (source === "measured" || source === "estimated_from_block_size") return prefix + "this backend and context did no reads here.";
  return prefix + "this pair did no reads here, or has no byte counters and no operation size to estimate them from.";
}
export function pgIoTrendSpecs(ctx) {
  const common = { viz: "line", rowsKey: "points", xKey: "collection_time", span: 2, hideEmptySeries: true, resetKey: "counter_reset", resetLabel: "Stats reset" };
  const empty = "No I/O samples for this combination in the window. A trend needs at least two snapshots to difference, so a short window is legitimately empty here even while the combination is being collected.";
  return [
    {
      ...common,
      title: "I/O Trend",
      subtitle: "busiest backend and context, per second",
      /* #7428: names the backend and context the read followed. */
      subtitleFrom: (data) => {
        const subject = trendSubject(data && data.backend_type && data.context ? data.backend_type + " in the " + data.context + " context" : null, data && data.subject_source);
        return subject ? subject + ", per second" + (data.write_counters_tracked === false ? ". No Writes/sec on Amazon Aurora" : "") : null;
      },
      series: [
        { key: "reads_per_second", label: "Reads/sec" },
        /* #3897: a point is a bucket of intervals, so its busiest single interval rides beside the pooled rate. */
        { key: "peak_reads_per_second", label: "Peak Reads/sec", color: PEAK_COLOR },
        { key: "writes_per_second", label: "Writes/sec" },
        { key: "evictions_per_second", label: "Evictions/sec" },
      ],
      format: "num2",
      unit: "ops/sec",
      emptyText: empty,
    },
    { ...common, hideWhenNoRows: true, title: "I/O Hit %", subtitle: "", series: [{ key: "cache_hit_pct", label: "Hit %" }], format: "pct", unit: "%", emptyText: empty },
    {
      ...common,
      hideWhenNoRows: true,
      title: "I/O Avg Read (ms)",
      subtitle: "needs track_io_timing, which is off by default",
      series: [{ key: "avg_read_ms", label: "Avg Read (ms)" }],
      format: "num2",
      unit: "ms",
      emptyText: empty,
      noSeriesText: noReadLatencyText,
      noteFrom: ioTrendTimingNote,
      noteQuiet: true,
    },
    {
      ...common,
      hideWhenNoRows: true,
      title: "I/O Read Bytes per Second",
      series: [{ key: "read_bytes_per_second", label: "Read Bytes/sec" }],
      format: "bytes",
      /* #7555: the tick labels print their own unit (KB, MB), so the caption says only that the axis is per second. */
      unit: "/s",
      emptyText: empty,
      noSeriesText: noReadBytesText,
    },
  ];
}

/* #12393: the first clause of a not_collected reason, without the status word or the detail after the clause that is written for the MCP reader. */
function walBlankReason(availability) {
  const reason = availability.replace(/^not_collected:?\s*/, "");
  const end = reason.search(/, | - |\. |\.$/);
  return (end < 0 ? reason : reason.slice(0, end)).trim();
}

/* #7428, #12148: the Checkpoints and WAL tab's note, from the reply's own fields. An Aurora target's checkpoint_note comes first, then why a tile is
   blank, and a tile can have several reasons: a restart inside the window blanks the checkpoint tiles (#3955), PostgreSQL 17 removed buffers_backend
   from pg_stat_bgwriter (buffers_backend_availability says so), and a reset of the background writer's counters blanks buffers_backend on an older
   server too. wal_availability gives why the WAL tiles are blank (#12393). Null when there is neither a checkpoint note nor a blank tile this knows. */
export function pgWriteStatsBlankNote(data) {
  if (!data || typeof data !== "object") return null;
  const parts = [];
  const aurora = typeof data.checkpoint_note === "string" && data.checkpoint_note !== "";
  if (aurora) {
    parts.push(data.checkpoint_note);
  }
  if (data.postmaster_restarted === true) {
    /* #12169: on Aurora the checkpoint figures are no write signal, so the restart sentence gives only why they are blank. */
    parts.push("PostgreSQL restarted in this window, so Requested, % Requested, Checkpoint write and Buffers (checkpoint) are blank: "
      + (aurora ? "a checkpoint figure is not stated across a restart." : "the shutdown checkpoint is counted as requested and its write work lands in the same counters."));
  }
  if (typeof data.wal_availability === "string" && data.wal_availability.startsWith("not_collected")) {
    const reason = walBlankReason(data.wal_availability);
    parts.push("The WAL tiles are blank because " + (reason || "the read marks them not collected") + ".");
  }
  if (typeof data.buffers_backend_availability === "string" && data.buffers_backend_availability.startsWith("not_collected")) {
    parts.push((data.postmaster_restarted === true ? "Buffers (backend) is blank for a different reason: " : "Buffers (backend) is blank because ") + "PostgreSQL 17 removed that counter from pg_stat_bgwriter. Whether backends write their own buffers is in pg_stat_io, on the By Backend, Object and Context panel.");
  } else if (data.buffers_backend == null && data.counter_reset === true) {
    parts.push("Buffers (backend) is blank because the background writer's counters were reset inside this window.");
  }
  return parts.length ? parts.join(" ") : null;
}

export const PG_WRITE_STATS = [
  { key: "checkpoints_timed", label: "Timed", format: "int" },
  { key: "checkpoints_requested", label: "Requested", format: "int" },
  { key: "pct_checkpoints_requested", label: "% Requested", format: "num1" },
  { key: "restartpoints_done", label: "Restart points", format: "int", hint: "What a standby makes in place of a checkpoint. PostgreSQL 17 and later. Zero on a primary." },
  { key: "checkpoint_write_time_ms", label: "Checkpoint write", format: "ms" },
  { key: "buffers_written_checkpoint", label: "Buffers (checkpoint)", format: "int" },
  { key: "buffers_clean", label: "Buffers (bgwriter)", format: "int" },
  { key: "buffers_backend", label: "Buffers (backend)", format: "int" },
  { key: "wal_records", label: "WAL records", format: "int" },
  { key: "wal_fpi", label: "WAL full-page images", format: "int" },
  { key: "counter_reset", label: "Counters reset", format: "bool", small: true },
  /* #3955: a restart inside the window is why Requested, % Requested, Checkpoint write and Buffers (checkpoint)
     render blank: the shutdown checkpoint is counted as requested and its own write work lands in the same counters. */
  { key: "postmaster_restarted", label: "Restarted in window", format: "bool", small: true },
];

/* #13379: the panel's one line for a status with no rows to show. The Viewer holds the same words (PgSlruText.EmptyLine). */
const PG_SLRU_EMPTY_LINES = {
  not_collected: "SLRU cache counters need PostgreSQL 13 or later, so this server has none.",
  no_change: "No SLRU cache counter moved while this window was collected.",
  no_sample_yet: "No SLRU cache figures in this window, because there are not two collections to compare.",
};

const pgSlruPartial = (data) => (data.slru || []).some((r) => r.counter_reset === true || r.interval_left_out === true);

function pgSlruShortNote(data) {
  if (!data) return null;
  const empty = PG_SLRU_EMPTY_LINES[data.slru_status];
  if (empty) return empty;
  if (pgSlruPartial(data)) return "A counter reset or a missed collection is left out, so these figures can be low.";
  return data.slru_engine_note ? "Aurora keeps almost nothing in these counters, so a quiet cache here says little." : null;
}

/* The read's own text behind the short line, without the status word it starts with and with the time in place of its field name. */
function pgSlruFullNote(data) {
  if (!pgSlruShortNote(data)) return null;
  const note = String(data.slru_note || "").replace(/^(not_collected|no_change|no_sample_yet): /, "");
  const dated = data.slru_observed_from ? note.replaceAll("slru_observed_from", localTime(data.slru_observed_from)) : note;
  return [dated, data.slru_engine_note].filter(Boolean).join(" ");
}

const pgSlruTooFew = (r) => r.read_pct != null && r.meets_block_floor === false;

/** The SLRU Caches panel of get_pg_write_stats (#13379). Its rows are drawn only when the read says a counter moved, so zeros never stand in for a missing sample. */
export const PG_SLRU_PANEL = {
  title: "SLRU Caches",
  subtitle: "",
  viz: "table",
  rowsKey: "slru",
  span: 2,
  rowsFrom: (data) => (data.slru_status === "ok" ? data.slru || [] : []),
  noteFrom: pgSlruFullNote,
  noteShort: pgSlruShortNote,
  noteQuiet: true,
  noteForEmpty: true,
  /* The reply's data start is the checkpoint counters', which another collector stores. */
  windowNote: false,
  emptyText: "No SLRU cache figures in this window.",
  columns: [
    { key: "name", label: "Cache" },
    { key: "blocks_hit", label: "Hit", format: "int" },
    { key: "blocks_read", label: "Read", format: "int" },
    {
      key: "read_pct",
      label: "Read %",
      format: "num1",
      hint: "Blocks read from disk as a share of hit plus read. Under 10,000 blocks is too few to judge.",
      display: (r) => (pgSlruTooFew(r) ? "too few to judge" : r.read_pct == null ? "--" : fmtNum(r.read_pct, 1)),
      sortValue: (r) => (pgSlruTooFew(r) ? null : r.read_pct),
    },
    { key: "blocks_zeroed", label: "Zeroed", format: "int" },
    { key: "blocks_written", label: "Written", format: "int" },
    { key: "flushes", label: "Flushes", format: "int" },
    { key: "old_segment_removals", label: "Old Segments Removed", format: "int" },
  ],
};

/* The catalog's one-letter relation kind (pg_class.relkind), in words. A letter not listed here is shown as it came. */
const PG_RELATION_KIND_WORDS = {
  r: "Table", i: "Index", t: "TOAST", m: "Materialized view", p: "Partitioned table", I: "Partitioned index", S: "Sequence", v: "View", f: "Foreign table", c: "Composite type",
};
export function pgRelationKindWord(kind) {
  if (kind == null || kind === "") return "—";
  const k = String(kind).trim();
  return PG_RELATION_KIND_WORDS[k] || k;
}

/** Why a snapshot lists no relation (#13294): the pool was over the scan limit, so only its totals were read. */
export function pgBufferScanSkippedText(data) {
  const skipped = data && data.relation_breakdown;
  if (skipped !== "skipped_over_cap" && skipped !== "precondition") return null;
  return "The pool is " + fmtBytes(data.pool_buffers_total * 8192) + ", over the " + fmtBytes(data.cap_buffers * 8192) + " limit for listing relations. "
    + (skipped === "precondition"
      ? "Version 1.4 of the pg_buffercache extension (PostgreSQL 16) would show how much of it is in use."
      : fmtBytes(data.pool_buffers_used * 8192) + " of it is in use.");
}

export const PG_BUFFER_USAGE_COLUMNS = [
  /* #7455: relation_display is the name, or a word for a buffer that has none (another database, shared catalogs). */
  { key: "relation_display", label: "Relation" },
  { key: "relation_kind", label: "Kind", display: (r) => pgRelationKindWord(r.relation_kind) },
  { key: "buffer_bytes", label: "Resident", format: "bytes" },
  { key: "pct_of_pool", label: "% of Pool", format: "num1" },
  { key: "dirty_buffers", label: "Dirty", format: "int" },
  { key: "pct_dirty", label: "% Dirty", format: "num1" },
  { key: "avg_usage_count", label: "Avg Usage", format: "num2" },
];

export const PG_IO_COLUMNS = [
  { key: "backend_type", label: "Backend" },
  { key: "object_type", label: "Object" },
  { key: "context", label: "Context", hint: "Where the I/O came from, such as normal reads or vacuum. Click a context for what it covers.", detailKey: "context_meaning" },
  { key: "reads", label: "Reads", format: "int" },
  { key: "read_time_ms", label: "Read Time", format: "ms" },
  { key: "avg_read_ms", label: "Avg Read (ms)", format: "num2" },
  { key: "pct_of_total_read_time", label: "% of Read Time", format: "num1" },
  { key: "hits", label: "Hits", format: "int" },
  { key: "hit_pct", label: "Hit %", format: "num1" },
  { key: "extends", label: "Extends", format: "int" },
  { key: "evictions", label: "Evictions", format: "int" },
  { key: "reuses", label: "Reuses", format: "int" },
  /* Blank rather than zero on Aurora, where backends do not write data files and pg_stat_io's whole write side
     is NULL. The read preserves the NULL and the "bool" beside it says which it is, so a blank cell here is
     "not measured" and never "measured zero". */
  { key: "writes", label: "Writes", format: "int" },
  { key: "write_time_ms", label: "Write Time", format: "ms" },
  { key: "write_counters_tracked", label: "Writes Tracked", format: "bool" },
  { key: "stats_reset", label: "Stats Reset", format: "time" },
];

