/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { trendSubject } from "../../util.js";
import { codeDisclosure, pgQueryIdText } from "./shared.js";

/* Density leads, not size: a huge index at 90% density is fine and a small one at 40% is the finding.
   skipped_reason is last and always present — a blank there is a measurement, a value there is an index
   nobody looked at, and the two must never be confused for one another. */
/* The checkpoint story in reading order: how many, how many were FORCED, and who paid for the writes.
   pct_checkpoints_requested leads the pair because the raw counts mean little apart — twenty checkpoints is
   healthy or alarming entirely depending on how many of them the server asked for.

   buffers_backend is here rather than buried with the other buffer counters because it is the one that
   lands on a user query: a backend writing its own dirty buffer is a query paying for the write. */
/* #7394: the Wait Trend as a chart, the one series of the desktop viewer's PgWaitTrendHost. `counter_reset` is a profile reset
   (pg_wait_sampling_reset_profile() or a restart): the interval reports everything since it, so it is marked rather than read as a spike. */
export function pgWaitTrendSpecs(ctx) {
  /* #8074: what the figures are, by the instrument the answer names: measured wait time on the engine's cumulative counters
     (engine_cumulative, an Aurora target), estimates from a sampling profiler on the sampled arms. The sampler's tail stands
     until an answer arrives. */
  const tail = (data) => data && data.instrument === "engine_cumulative"
    ? "; measured wait time from the engine's cumulative counters, per second of each interval"
    : "; estimates from a sampling profiler, so the shape is the finding";
  return [
    {
      viz: "line",
      title: "Wait Trend",
      subtitle: ctx.label + ", the event that dominates this window, over time" + tail(null),
      /* #7428: names the event the read followed. */
      subtitleFrom: (data) => {
        const subject = trendSubject(data && data.wait_event, data && data.wait_event_source);
        return subject ? ctx.label + ", " + subject + ", over time" + tail(data) : null;
      },
      rowsKey: "points",
      xKey: "collection_time",
      series: [{ key: "estimated_wait_ms_per_second", label: "Est. wait ms/sec" }],
      format: "num2",
      unit: "ms/s",
      span: 2,
      hideEmptySeries: true,
      /* #7409: a target with no PostgreSQL wait history answers "not collected" here, so the chart is not drawn there. #8074: an
         Aurora target is served from its own instrument and draws. */
      hideWhenNotCollected: true,
      resetKey: "counter_reset",
      resetLabel: "Profile reset",
      emptyText: "No samples for this wait event in the window. A trend needs at least two snapshots to difference, so a short window is legitimately empty here even while the event is being sampled.",
      /* #7410: the plain sentence for a true negative; the tool's text, which names the instrument, is behind "More detail". */
      emptyLine: "No samples for this wait event in this window. A trend needs at least two snapshots, so a short window shows nothing.",
    },
  ];
}

/* #12276: the server's wait load as one line, the classes' rates added up (the tool's total_wait_ms_per_second). The split by class is the
   tool's classes array, which a flat chart cannot draw, so the subtitle says where it is. `counter_reset` marks a sampler profile reset. */
export function pgWaitLoadTrendSpecs(ctx) {
  const tail = (data) => data && data.instrument === "measured"
    ? "; measured wait time from the engine's cumulative counters, per second"
    : "; estimates from a sampling profiler, so the shape is the finding";
  return [
    {
      viz: "line",
      title: "Wait Load",
      subtitle: ctx.label + ", all wait classes added up, over time" + tail(null) + ". get_pg_wait_load_trend gives each class.",
      subtitleFrom: (data) => ctx.label + ", all wait classes added up, over time" + tail(data) + ". get_pg_wait_load_trend gives each class.",
      rowsKey: "points",
      xKey: "collection_time",
      series: [{ key: "total_wait_ms_per_second", label: "Wait ms/sec" }],
      format: "num2",
      unit: "ms/s",
      span: 2,
      hideEmptySeries: true,
      hideWhenNotCollected: true,
      resetKey: "counter_reset",
      resetLabel: "Profile reset",
      emptyText: "No wait load in the window. A bucket needs a collection after the first, so a short window is legitimately empty here.",
      emptyLine: "No wait load in this window. A bucket needs two collections, so a short window shows nothing.",
    },
  ];
}

/* #7428: what the Backends Seen column counts, by the instrument the answer names. Null where the answer does not say, so no claim is made. */
export function pgWaitSamplingBackendsNote(data) {
  if (!data || typeof data !== "object") return null;
  /* #12055, #12179 review: an Aurora answer from Performance Insights has no Backends Seen column, so it says what its columns are instead. */
  if (data.source === "performance_insights") {
    return "These rows are AWS Performance Insights' load by statement and wait, which samples the instance's active sessions every second. Session-seconds is average active sessions times the seconds covered, summed over the window, and % of Load is of the window's whole load. The statement is Performance Insights' tokenized text (literals removed). Query ID is the engine's statement id and joins the other grids, with Calls and Total Exec from the statement stats of the same window. A synthetic Performance Insights id has none, and a statement the statement stats did not hold in the window shows none either.";
  }
  if (data.instrument === "extension_sampled") {
    return "Backends Seen is the number of distinct backends pg_wait_sampling has recorded for that wait since its profile last started, a running total that only rises until a restart or a reset. It is not how many were waiting in this window or at once.";
  }
  if (data.instrument === "service_sampled") {
    return "Backends Seen is the peak in one capture of the window: the most distinct backends any one capture of this service saw in that wait, not a total since the service started.";
  }
  return null;
}

export const PG_WAIT_SAMPLING_COLUMNS = [
  { key: "event_type", label: "Type" },
  { key: "wait_event", label: "Event" },
  { key: "queryid", label: "Query ID", mono: true, display: pgQueryIdText() },
  { key: "samples", label: "Samples", format: "int" },
  { key: "estimated_wait_ms", label: "Est. Wait", format: "ms" },
  /* #7428: not a count of backends waiting. On the extension it is the distinct backends the profile has recorded for the wait since it
     started, so it only rises until a reset, and on the service sampler it is the peak in one capture of the window (#12245). Hence "Seen", and the
     note above the grid (pgWaitSamplingBackendsNote) says which. */
  { key: "backends", label: "Backends Seen", format: "int" },
  { key: "pct_of_samples", label: "% of Samples", format: "num1" },
  /* #7428: the statement behind the id, last like Top Query Shapes, so the numbers stay on the page. Null until the
     hourly capture reaches the id, and always null for "no statement". */
  { key: "query_text", label: "Query", wrap: true, valueList: false, render: (row) => codeDisclosure(row.query_text) },
];

/* #12055, #12179 review: the columns of the answer get_pg_wait_sampling gives from AWS Performance Insights (source "performance_insights"), which
   an Aurora target answers with whenever that collector has rows in the window. Its rows carry the statement and the load in session-seconds, and none of
   the sampler's queryid, samples, estimated wait or backends, so drawing PG_WAIT_SAMPLING_COLUMNS over them left six of its eight columns blank. */
export const PG_WAIT_INSIGHTS_COLUMNS = [
  { key: "statement", label: "Statement", wrap: true, valueList: false, render: (row) => codeDisclosure(row.statement) },
  /* #12055: the engine's statement id, null for a synthetic Performance Insights id. Calls and Total Exec come from the statement stats of the same window and are
     null (blank) for a statement they did not hold, never 0. */
  { key: "queryid", label: "Query ID", mono: true, display: pgQueryIdText() },
  { key: "event_type", label: "Type" },
  { key: "wait_event", label: "Event" },
  { key: "session_seconds", label: "Session-Seconds", format: "num2" },
  { key: "pct_of_load", label: "% of Load", format: "num1" },
  { key: "calls", label: "Calls", format: "int" },
  { key: "total_exec_ms", label: "Total Exec", format: "ms" },
];

/* The columns to draw for an answer: the Performance Insights set when it says that is its source, else null (the panel's own sampler columns). */
export function pgWaitSamplingColumnsFor(data) {
  return data && typeof data === "object" && data.source === "performance_insights" ? PG_WAIT_INSIGHTS_COLUMNS : null;
}

/* #2629: OS CPU per query shape. Total first because it is the ranking, then the user/system split, because
   system time dominated by kernel work is a different finding from user time dominated by the planner.
   Device bytes are labelled "Device" rather than "Read"/"Write" — they are not logical I/O, and a zero here
   means the page cache served it. */
export const PG_KERNEL_COLUMNS = [
  { key: "queryid", label: "Query ID", mono: true, display: pgQueryIdText() },
  { key: "database_name", label: "Database" },
  { key: "cpu_ms", label: "CPU", format: "ms" },
  { key: "user_cpu_ms", label: "User CPU", format: "ms" },
  { key: "system_cpu_ms", label: "System CPU", format: "ms" },
  { key: "pct_of_total_cpu", label: "% of CPU", format: "num1" },
  /* #7556: the exact byte counts the tool emits beside its rounded _mb fields, shown with the "bytes" format. */
  { key: "device_read_bytes", label: "Device Read", format: "bytes" },
  { key: "device_write_bytes", label: "Device Write", format: "bytes" },
  { key: "major_faults", label: "Major Faults", format: "int" },
  /* #7428: see PG_WAIT_SAMPLING_COLUMNS. */
  { key: "query_text", label: "Query", wrap: true, valueList: false, render: (row) => codeDisclosure(row.query_text) },
];

export const PG_WAIT_COLUMNS = [
  { key: "wait_type", label: "Type" },
  { key: "wait_event", label: "Event" },
  { key: "total_wait_time_ms", label: "Total Wait", format: "ms" },
  { key: "waits", label: "Waits", format: "int" },
  /* num2 rather than ms: the average is routinely well under a millisecond, and fmtMs rounds those to "0 ms",
     which reads as "no wait" rather than as the small number it is. */
  { key: "avg_wait_time_ms", label: "Avg Wait (ms)", format: "num2" },
  { key: "pct_of_total_wait", label: "% of Wait", format: "num1" },
];

