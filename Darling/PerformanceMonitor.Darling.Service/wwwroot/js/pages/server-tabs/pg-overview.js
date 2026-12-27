/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { renderPanel } from "../../panels.js";

/**
 * stat() for a tile that shows the newest values a windowed read holds and none of its window figures (#4966): the read's
 * partial-window note belongs to the panels that draw the figures, so this tile draws none. The freeze headroom and xmin
 * horizon tiles on the PostgreSQL Overview are the cases: the worst database and the winning holder are the latest reading,
 * and the window peaks and win shares sit in the grids beside the same tiles on the Vacuum tab.
 */
export function momentStat(title, read, params, stats, subtitle, span = 1, emptyText, noRowsFrom = null) {
  return renderPanel({ title, subtitle, read, params, viz: "stat", stats, span, emptyText, noRowsFrom, windowNote: false });
}

/* Stays local: the PostgreSQL CPU read draws one series, where the catalog entry for the SQL Server read draws three. */
/* Only an Azure or Cloud SQL server has memory as a percent. The panel leaves the line out where no point has it. */
export const PG_CPU_SERIES = [{ key: "cpu_percent", label: "CPU %" }, { key: "memory_percent", label: "Memory %" }];

/* #12100: the host of a self-hosted server, read through the optional system_stats extension. The tiles are the newest snapshot (latest.*), the
   chart is the thinned series of the window. A figure the host does not report is null and draws as a dash, never zero: load is null on Windows and
   data_dir is null when the login cannot read data_directory. */
export const PG_HOST_STATS = [
  { key: "latest.cpu.busy_percent", label: "CPU busy", format: "pct", hint: "A sample of a fraction of a second taken when the collector ran, with I/O wait counted as idle. Read the trend in the chart, not one tile." },
  { key: "latest.memory.used_percent", label: "Memory used", format: "pct" },
  { key: "latest.memory.used_bytes", label: "Memory in use", format: "bytes" },
  { key: "latest.memory.total_bytes", label: "Memory total", format: "bytes" },
  { key: "latest.load.avg_1m", label: "Load 1 min", format: "num2", hint: "Not reported on Windows." },
  { key: "latest.load.avg_5m", label: "Load 5 min", format: "num2" },
  { key: "latest.load.avg_15m", label: "Load 15 min", format: "num2" },
  { key: "latest.load.load_per_cpu", label: "Load per CPU", format: "num2" },
  { key: "latest.data_dir.free_bytes", label: "Data directory free", format: "bytes", hint: "Free space on the mount that holds data_directory." },
  { key: "latest.data_dir.free_percent", label: "Data directory free %", format: "pct" },
];

export const PG_HOST_SERIES = [
  { key: "cpu_busy_percent", label: "CPU busy %" },
  { key: "memory_used_percent", label: "Memory used %" },
];

/* State first: it is the only column anyone scans for, and "available" is the one that means a one-line fix
   is waiting. */
/* The install census (#3425), which is why this panel exists beside the row list rather than instead of it:
   the rows are the PRODUCT of databases and extension names, so a multi-database host outgrows any row cap
   and the ordering takes the CREATED rows first - precisely the population a census needs. This is one row
   per extension, aggregated server-side, so no limit can reach it.

   databases_installed and databases_outdated are reported apart and never summed into one column: both mean
   the extension exists in that database and only one of them means it is current. databases_reporting is
   below databases_total only when collection was uneven, which is a fact about the monitoring rather than
   about the server, so it is shown rather than assumed away. */
export const PG_EXTENSION_CENSUS_COLUMNS = [
  { key: "extension_name", label: "Extension" },
  { key: "databases_created", label: "Created In", format: "int", align: "right" },
  { key: "databases_installed", label: "At Default", format: "int", align: "right" },
  { key: "databases_outdated", label: "Outdated", format: "int", align: "right" },
  { key: "databases_reporting", label: "Reported", format: "int", align: "right" },
  { key: "databases_total", label: "Databases", format: "int", align: "right" },
];

export const PG_EXTENSION_COLUMNS = [
  { key: "state", label: "State", cellClass: (r) => (r.state === "outdated" ? "sev-Warning" : null) },
  { key: "extension_name", label: "Extension" },
  { key: "database_name", label: "Database" },
  { key: "installed_version", label: "Installed" },
  { key: "default_version", label: "Default" },
  { key: "monitoring_relevant", label: "We Use It", format: "bool" },
];

