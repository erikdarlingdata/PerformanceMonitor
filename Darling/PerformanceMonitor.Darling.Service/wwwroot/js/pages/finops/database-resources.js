/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "Database Resources" tab: per-database CPU, reads, writes, executions and file I/O from get_finops
   (view database_resources) over a window picked on the shared time range picker (#5562: a rolling length of at least an hour, within the read's reach), with each database's share of the server's CPU and I/O. */

import { VIZ } from "../../panels.js";
import { el, mount, loadingStrip, captionStrip, readErrorStrip, errorStrip, readTool, localTime } from "../../util.js";
import { gatedEmptyStrip } from "./gate.js";
import { finopsWindowControl } from "./window.js";

// The default window.
const HOURS = 24;

// #7922: the chosen window per server, kept here so the 60 s rebuild of the tab does not put it back to 24 hours.
const chosenHours = new Map();

const COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "cpu_time_ms", label: "CPU Time", format: "ms" },
  { key: "cpu_share_pct", label: "CPU %", format: "num2" },
  { key: "logical_reads", label: "Logical Reads", format: "int" },
  { key: "physical_reads", label: "Physical Reads", format: "int" },
  { key: "logical_writes", label: "Logical Writes", format: "int" },
  { key: "execution_count", label: "Executions", format: "int" },
  { key: "io_read_mb", label: "I/O Read MB", format: "num2" },
  { key: "io_write_mb", label: "I/O Write MB", format: "num2" },
  { key: "io_share_pct", label: "I/O %", format: "num2" },
  { key: "io_stall_ms", label: "I/O Stall", format: "ms" },
];

// The count, the window and the truncation all come from the answer.
function noticeText(data) {
  const n = (data.rows || []).length;
  let text = (n === 1 ? "1 database" : n + " databases") + ", last " + (data.hours_back ?? HOURS) + " hours";
  text += data.truncated ? "; the top " + n + " of " + data.database_count + " databases by CPU, then I/O." : ".";
  return text;
}

// #13381: what the CPU columns leave out, from the answer's edge fields. Null when they cover the window.
function edgesText(data) {
  if (!data.window_edges_note) return null;
  const ends = [
    data.start_dropped_from ? "start at " + localTime(data.served_start) : null,
    data.materialized_to ? "end at " + localTime(data.materialized_to) : null,
  ].filter(Boolean);
  const text = ends.length ? "CPU, reads and writes " + ends.join(" and ") + "." : "";
  return [
    text,
    data.end_unknown ? "The newest hours of CPU, reads and writes can be missing." : "",
    data.materialized_to ? "The I/O columns run up to now." : "",
  ].filter(Boolean).join(" ") || null;
}

export const tab = {
  id: "database-resources",
  label: "Database Resources",
  build(server, ctx) {
    const body = el("div", {}, [loadingStrip()]);
    let seq = 0;
    const load = async (hours) => {
      const mine = ++seq;
      chosenHours.set(server, hours);
      mount(body, loadingStrip());
      try {
        const res = await readTool("get_finops", { server, view: "database_resources", hours }, ctx && ctx.signal);
        if (mine !== seq) return;
        if (res.kind === "aborted" || res.kind === "auth") return;
        if (res.kind === "error") return mount(body, readErrorStrip(res.message));
        if (res.kind === "empty") return mount(body, gatedEmptyStrip(res, ctx));
        const data = res.data || {};
        mount(body, [
          captionStrip(noticeText(data), data.truncated === true),
          edgesText(data) ? captionStrip(edgesText(data), true) : null,
          VIZ.table(data, { rowsKey: "rows", columns: COLUMNS, emptyText: "No database resource data yet." }),
        ]);
      } catch (e) {
        if (mine === seq && e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
      }
    };
    const start = chosenHours.get(server) ?? HOURS;
    const win = finopsWindowControl({ hours: start, onChange: (hours) => load(hours) });
    const root = el("div", {}, [el("h3", { text: "Database Resource Usage" }), win.node, body]);
    load(start);
    return root;
  },
};
