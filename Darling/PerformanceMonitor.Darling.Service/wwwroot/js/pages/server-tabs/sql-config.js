/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { el, readTool, readToolWithinKeptHistory, mount, errorStrip, readErrorStrip, noticeStrip, localTime, serverClockTime, dbFilteredEmptyText, fmtStatusWord, plainEmptyStrip, parseUtc, snapshotAgeSubtitle } from "../../util.js";
import { getPanelSignal, VIZ } from "../../panels.js";
import { panelShell } from "./shared.js";

export const SERVER_CONFIG_COLUMNS = [
  { key: "name", label: "Setting" },
  { key: "value_configured", label: "Configured" },
  { key: "value_in_use", label: "In use" },
  { key: "values_match", label: "Match", format: "bool" },
  { key: "is_dynamic", label: "Dynamic", format: "bool" },
  { key: "is_advanced", label: "Advanced", format: "bool" },
];

/* By default the service checks hourly and stores a new copy once the last one is a day old: at most 25 hours, plus an hour for a slow check. */
const SETTINGS_COPY_LATE_MS = 26 * 3600 * 1000;

/** #13188: the Server Configuration heading: the copy's age and when a new copy is stored. The reply does not carry the time of the last check
    or the schedule, so the text says "by default" and never that the settings were checked. Null when the reply has no readable `captured_at`. */
export function settingsCopySubtitle(data) {
  const aged = snapshotAgeSubtitle("latest snapshot", data);
  if (!aged) return null;
  return aged + (Date.now() - parseUtc(data.captured_at).getTime() > SETTINGS_COPY_LATE_MS
    ? ". By default a new copy is stored at least once a day. This one is older, so a setting may have changed since."
    : ". By default a new copy is stored within about an hour of a setting change, and at least once a day.");
}

/* The WPF Database Configuration grid's columns in its order and wording, less its per-row Collected column:
   the read stamps one captured_at on the whole snapshot, so the panel subtitle carries it instead. */
export const DB_CONFIG_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "state", label: "State" },
  { key: "compatibility_level", label: "Compat Level", format: "int" },
  { key: "collation", label: "Collation" },
  { key: "recovery_model", label: "Recovery Model" },
  { key: "read_only", label: "Read Only", format: "bool" },
  { key: "rcsi", label: "RCSI", format: "bool" },
  { key: "snapshot_isolation", label: "Snapshot Isolation" },
  { key: "auto_create_stats", label: "Auto Create Stats", format: "bool" },
  { key: "auto_update_stats", label: "Auto Update Stats", format: "bool" },
  { key: "auto_update_stats_async", label: "Async Stats Update", format: "bool" },
  { key: "parameterization_forced", label: "Forced Parameterization", format: "bool" },
  { key: "query_store", label: "Query Store", format: "bool" },
  { key: "encrypted", label: "Encrypted", format: "bool" },
  { key: "trustworthy", label: "Trustworthy", format: "bool" },
  { key: "db_chaining", label: "DB Chaining", format: "bool" },
  { key: "broker_enabled", label: "Broker", format: "bool" },
  { key: "cdc_enabled", label: "CDC", format: "bool" },
  { key: "mixed_page_allocation", label: "Mixed Pages", format: "bool" },
  { key: "log_reuse_wait", label: "Log Reuse Wait" },
  { key: "auto_close", label: "Auto Close", format: "bool" },
  { key: "auto_shrink", label: "Auto Shrink", format: "bool" },
  { key: "page_verify", label: "Page Verify" },
  { key: "target_recovery_time_seconds", label: "Target Recovery (s)", format: "int" },
  { key: "delayed_durability", label: "Delayed Durability" },
  { key: "accelerated_database_recovery", label: "ADR", format: "bool" },
  { key: "memory_optimized", label: "Memory Optimized", format: "bool" },
  { key: "optimized_locking", label: "Optimized Locking", format: "bool" },
];

/* The WPF Scoped Configuration grid: one row per database setting; Collected is the snapshot's captured_at. */
const SCOPED_CONFIG_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  { key: "name", label: "Setting" },
  { key: "value", label: "Value" },
  { key: "value_for_secondary", label: "Value for Secondary" },
  { key: "captured_at", label: "Collected", format: "time" },
];

/* The scoped-configuration read groups settings under each database; the grid wants one row per setting. The
   rows live in the panel's closure, not module state, so the 60 s repaint rebuilds them from the read. */
export function scopedConfigPanel(server) {
  const { panel, body } = panelShell("Database Scoped Configuration", "Latest snapshot, taken when the service connected", 2, "get_database_scoped_config");
  const signal = getPanelSignal();
  (async () => {
    const res = await readTool("get_database_scoped_config", { server }, signal);
    if (res.kind === "aborted") return;
    if (res.kind === "error") return mount(body, readErrorStrip(res.message));
    if (res.kind === "empty") return mount(body, plainEmptyStrip(res));
    const rows = [];
    for (const db of res.data.databases || [])
      for (const st of db.settings || [])
        rows.push({ database_name: db.database_name, ...st, captured_at: res.data.captured_at });
    mount(body, VIZ.table({ rows }, { rowsKey: "rows", columns: SCOPED_CONFIG_COLUMNS, emptyText: dbFilteredEmptyText("get_database_scoped_config", "No database-scoped configuration snapshot yet.") }));
  })();
  return panel;
}

export function isQsErrorState(state) {
  return typeof state === "string" && state.trim().toUpperCase() === "ERROR";
}
export function qsActualStateText(r) {
  const state = r.actual_state == null ? "" : String(r.actual_state);
  return isQsErrorState(state) ? "! " + state : state;
}

export const QS_HEALTH_COLUMNS = [
  { key: "database_name", label: "Database", name: true },
  /* #7675: a store in ERROR has stopped on an internal error, so its row is marked here. The one-line meaning rides in the Read-only reason cell
     (the service words it in readonly_reason_decoded). The mark is a "! " in the text and the high band's colour, so it shows without the colour too. */
  { key: "actual_state", label: "Actual", display: (r) => qsActualStateText(r), cellClass: (r) => (isQsErrorState(r.actual_state) ? "sev-High" : null) },
  { key: "desired_state", label: "Desired" },
  { key: "state_matches_desired", label: "Match", format: "bool" },
  { key: "readonly_reason_decoded", label: "Read-only reason", wrap: true },
  { key: "current_storage_size_mb", label: "Used", format: "mbfit" },
  { key: "max_storage_size_mb", label: "Cap", format: "mb" },
  { key: "pct_of_cap", label: "% of cap", format: "num1" },
  { key: "size_based_cleanup_mode", label: "Cleanup" },
  { key: "stale_query_threshold_days", label: "Stale (days)", format: "int" },
  /* V137 (#3796): the payload's two trailing fields. Formatless on purpose: the renderer prints a null as the
     page's "—", which is the right cell for a pre-rung row (or, for wait stats, a 2016 engine) — an absence,
     never OFF. ALL is the plan-churn factory the tool's description names; the verdict is #3797's, not this tile's. */
  { key: "query_capture_mode", label: "Capture mode" },
  { key: "wait_stats_capture_mode", label: "Wait stats capture" },
];

export const TRACE_FLAG_COLUMNS = [
  { key: "trace_flag", label: "Flag", format: "id" },
  { key: "enabled", label: "Enabled", format: "bool" },
  { key: "is_global", label: "Global", format: "bool" },
  { key: "is_session", label: "Session", format: "bool" },
];

/** An audit figure as the Why column prints its own: a whole number is grouped (92,160), and any other value (ON, a name, a fraction) is shown as it came. */
export function auditFigureText(v) {
  if (v == null || v === "") return "—";
  const s = String(v).trim();
  return /^-?\d+$/.test(s) ? Number(s).toLocaleString(undefined, { maximumFractionDigits: 0 }) : s;
}

export const AUDIT_COLUMNS = [
  { key: "setting", label: "Setting" },
  { key: "status", label: "Status", statusSev: true },
  { key: "current_value", label: "Current", display: (r) => auditFigureText(r.current_value) },
  { key: "suggested_value", label: "Suggested", display: (r) => auditFigureText(r.suggested_value) },
  /* #7557: the sentence is worded for an MCP client and names the reads that carry the number. plain says the tab that shows each. */
  { key: "recommendation", label: "Why", wrap: true, plain: true },
];

/* #6875: the identity column capacity panels on the Configuration tab. The band, the percent, the values left and the days to
   exhaustion are the service's (IdentityCapacityMath through get_identity_capacity), the same figures the Viewer shows. values_remaining
   and the other bigint and decimal values arrive as text, so the figure is formatted from the digits and never through a JS number. */
function identityDigits(value) {
  if (value == null || value === "") return "—";
  try {
    return BigInt(value).toLocaleString();
  } catch (e) {
    return String(value);
  }
}
function identityTable(r) {
  return [r.schema, r.table].filter((x) => x != null && x !== "").join(".");
}
function identityType(r) {
  return (r.data_type === "decimal" || r.data_type === "numeric") && r.type_precision > 0 ? r.data_type + "(" + r.type_precision + ")" : r.data_type || "—";
}
function identityScanState(r) {
  if (!r || r.scanned !== true) return r && r.scan_note ? r.scan_note.charAt(0).toUpperCase() + r.scan_note.slice(1) : "Not yet scanned";
  const n = r.columns_above_10_percent;
  return n > 0 ? "Scanned, " + n + (n === 1 ? " column" : " columns") + " above 10 percent" : "Scanned, clean";
}
function identityLastScanned(r) {
  const at = r.scanned_at || r.last_scanned_at;
  return at ? localTime(at) : "—";
}
/* #10154: a column an Identity Capacity exclusion covers keeps its figures, says Excluded instead of its band and shows why. The service
   does not count it toward the server's band. The row's band stays the column's own grade, so the Band column names the excluded word for
   every path that reads it: the sort and the value list read the lower-case word beside critical, warning and ok, and Copy and Export CSV
   read the word the cell shows. */
function identityBandValue(r) {
  return r.excluded === true ? "excluded" : r.band;
}
function identityBandText(r) {
  return r.excluded === true ? "Excluded" : fmtStatusWord(r.band);
}
export const IDENTITY_COLUMNS = [
  { key: "database", label: "Database", name: true },
  { key: "table", label: "Table", render: (r) => el("span", { text: identityTable(r) }), sortValue: identityTable },
  { key: "column", label: "Column" },
  { key: "data_type", label: "Type", render: (r) => el("span", { text: identityType(r) }), sortValue: identityType },
  { key: "percent_used", label: "Percent used", format: "num1" },
  { key: "values_remaining", label: "Values remaining", align: "right", render: (r) => el("span", { text: identityDigits(r.values_remaining) }), sortValue: (r) => (r.values_remaining == null ? -1 : Number(r.values_remaining)) },
  { key: "rate_per_day", label: "Rate per day", format: "num1" },
  { key: "days_to_exhaustion", label: "Days to exhaustion", format: "num1" },
  { key: "band", label: "Band", format: "status", small: true, display: identityBandText, sortValue: identityBandValue, copyValue: identityBandText },
  { key: "exclusion_reason", label: "Excluded because", hideWhenEmpty: true },
];
const IDENTITY_SCAN_COLUMNS = [
  { key: "database", label: "Database", name: true },
  { key: "scan_state", label: "Scan state", render: (r) => el("span", { text: identityScanState(r) }), sortValue: identityScanState },
  /* A database not yet scanned has no scan in the window: its last scan before the window (if any) is shown instead. */
  { key: "scanned_at", label: "Last scanned", format: "time", small: true, render: (r) => el("span", { text: identityLastScanned(r) }), sortValue: (r) => r.scanned_at || r.last_scanned_at || "" },
];
/* #12805: the Viewer's status line and band rule (ViewerIdentityCapacityText). */
const IDENTITY_BANDS_NOTE = "Bands: warning from 70% used or under 30 days left, critical from 90% used or under 7 days left, the worse of the two (the shipped bars, the alert's own percent bars may differ)";
export function identitySummary(data) {
  /* The read lists only its fullest columns, so every count comes from its summary, which covers the whole scan. */
  const s = data && data.summary;
  if (!s || s.databases_scanned == null) return [];
  const line = ["Critical: " + (s.critical || 0), "Warning: " + (s.warning || 0), s.excluded ? "Excluded: " + s.excluded : null,
    "Columns above 10 percent: " + (s.columns_above_10_percent || 0), "Databases scanned: " + s.databases_scanned,
    "Not yet scanned: " + (s.databases_not_yet_scanned || 0), "Skipped: " + (s.databases_skipped || 0)].filter(Boolean).join("   ");
  return [el("div", { class: "muted", text: line }), el("div", { class: "muted", text: IDENTITY_BANDS_NOTE })];
}
export function identityCapacityPanels(server) {
  const columnsShell = panelShell("Identity Capacity", "Identity columns, every 6 hours", 2, "get_identity_capacity");
  const scanShell = panelShell("Identity Scan State", "per database, newest scan", 2, "get_identity_capacity");
  const signal = getPanelSignal();
  (async () => {
    const res = await readToolWithinKeptHistory("get_identity_capacity", { server }, signal);
    if (res.kind === "aborted") return;
    if (res.kind === "error") {
      mount(columnsShell.body, readErrorStrip(res.message));
      mount(scanShell.body, readErrorStrip(res.message));
      return;
    }
    const data = res.data;
    try {
      /* "empty" is the one true negative: databases were scanned and none has a column above 10 percent, so the scan list still draws.
         unavailable, precondition and not_collected carry the read's own sentence in both panels. */
      if (res.kind === "empty" && res.status !== "empty") {
        mount(columnsShell.body, [plainEmptyStrip(res)]);
        mount(scanShell.body, [plainEmptyStrip(res)]);
        return;
      }
      const spec = { read: "get_identity_capacity" };
      const truncated = data && data.truncated === true ? noticeStrip("Showing the " + data.columns_returned + " fullest columns. Pick a database to narrow the list.") : null;
      mount(columnsShell.body, [
        ...identitySummary(data),
        truncated,
        res.kind === "empty"
          ? plainEmptyStrip(res)
          : VIZ.table(data, { ...spec, rowsKey: "columns", columns: IDENTITY_COLUMNS, emptyText: "No identity column is above 10 percent used." }),
      ]);
      mount(scanShell.body, [VIZ.table(data, { ...spec, rowsKey: "databases", columns: IDENTITY_SCAN_COLUMNS, emptyText: "No database has been scanned yet." })]);
    } catch (e) {
      const message = "Could not render this panel: " + (e && e.message ? e.message : String(e));
      mount(columnsShell.body, errorStrip(message));
      mount(scanShell.body, errorStrip(message));
    }
  })();
  return [columnsShell.panel, scanShell.panel];
}
/* #6874: the Agent alert panels on the Configuration tab. The status words and the gap sentences are the service's (AgentAlertStatus),
   the same ones the Viewer shows. A gap names either the alerts it is about or the severities and errors that have no alert. */
function agentAlertGapWhich(r) {
  const alerts = Array.isArray(r && r.alerts) ? r.alerts : [];
  return alerts.join(", ");
}
/* #7416: the Alerts column names the alerts a gap is about. A gap about missing severities or errors lists them in its own sentence, so a
   second column repeating the numbers said nothing new, and the first gap (no alert defined at all) had a blank cell. The column is drawn
   only when some gap names an alert. */
export function withAgentAlertNames(rows) {
  return (rows || []).map((r) => ({ ...r, alert_names: agentAlertGapWhich(r) }));
}
export function alertSetupText(data) {
  const status = data && data.instance_status;
  if (typeof status !== "string" || !status) return null;
  if (status.toLowerCase() !== "gaps") return fmtStatusWord(status);
  const n = Array.isArray(data.gaps) ? data.gaps.length : 0;
  return n > 0 ? n + (n === 1 ? " gap" : " gaps") : fmtStatusWord(status);
}
/* #11361, #14043: what Darling's own alerts report in place of an Agent alert or its operator. Null when nothing is covered or the reply lacks the fields. */
export function agentAlertCoveredNote(data) {
  const list = (key) => (data && Array.isArray(data[key]) ? data[key] : []);
  const required = [["severity", list("covered_severities")], ["error", list("covered_errors")]]
    .filter(([, items]) => items.length)
    .map(([word, items]) => word + " " + items.join(", "));
  const names = [...new Set([...list("covered_alerts_without_operator"), ...list("covered_fired_unnotified")])];
  const said = [];
  if (required.length) said.push("Covered by the Severe Error alert: " + required.join(" and ") + ".");
  if (names.length) said.push("The Agent Alert Fired alert reports new firings of alerts without an operator: " + names.join(", ") + ".");
  return said.length ? said.join(" ") : null;
}
export function agentAlertNoGapsText(data) {
  if (!agentAlertCoveredNote(data)) return null;
  const fired = ["covered_alerts_without_operator", "covered_fired_unnotified"].some((key) => Array.isArray(data[key]) && data[key].length);
  return fired
    ? "No gaps beside what Darling's own alerts cover."
    : "No gaps. Every other required severity and error has an enabled alert that tells an operator.";
}
const AGENT_ALERT_STAT_COLUMNS = [
  /* #7416: "gaps" alone said nothing about how many. The tile counts the rows of the gap grid below it, and the word has the casing the other
     status tiles use. */
  { key: "instance_status", label: "Alert setup", format: "status", small: true, display: alertSetupText },
  { key: "alert_count", label: "Alerts defined", format: "int" },
  { key: "captured_at", label: "Captured", format: "time", small: true },
];
const AGENT_ALERT_GAP_COLUMNS = [
  { key: "message", label: "What is wrong" },
  { key: "alert_names", label: "Alerts", hideWhenEmpty: true },
];
const AGENT_ALERT_COLUMNS = [
  { key: "name", label: "Alert" },
  { key: "enabled", label: "Enabled", format: "bool" },
  { key: "severity", label: "Severity", format: "int" },
  { key: "message_id", label: "Error", format: "int" },
  { key: "database_name", label: "Database", name: true },
  { key: "operator_count", label: "Operators", format: "int" },
  { key: "fired_in_window", label: "Fired in the window", format: "bool" },
  { key: "occurrence_count", label: "Times fired", format: "int" },
  /* #7243: the monitored server's own clock, shown in the grids' date-time format with no zone shift. The column sorts on the raw stamp (panels.js columnValue), which orders by time as written. */
  { key: "last_occurrence", label: "Last fired (server clock)", display: (r) => serverClockTime(r.last_occurrence) },
];
export const AGENT_ALERT_SPECS = [
  {
    title: "Agent Alerts",
    subtitle: "SQL Server Agent alerts, every 15 minutes",
    span: 2,
    viz: "stat",
    stats: AGENT_ALERT_STAT_COLUMNS,
    emptyText: "No SQL Server Agent alert capture yet.",
  },
  {
    title: "Alert Setup Gaps",
    subtitle: "severities 19 to 25, errors 823 to 825, operators",
    span: 2,
    viz: "table",
    rowsKey: "gaps",
    columns: AGENT_ALERT_GAP_COLUMNS,
    orderRows: withAgentAlertNames,
    noteFrom: agentAlertCoveredNote,
    noRowsFrom: agentAlertNoGapsText,
    emptyText: "No gaps. Every severity from 19 to 25 and every error from 823 to 825 has an enabled alert that tells an operator.",
  },
  {
    title: "Alert Definitions",
    subtitle: "newest capture, fired judged over the last 24 hours",
    span: 2,
    viz: "table",
    rowsKey: "alerts",
    columns: AGENT_ALERT_COLUMNS,
    emptyText: "No SQL Server Agent alert is defined on this instance.",
  },
];

/* #6873: the Health Checks panels on the Configuration tab. One fact is the age and the state word the service gives it. A platform-managed
   target (and a native-only target's two backup facts) shows the platform's label beside the age and is never overdue. Overdue databases sort first. */
function protectionFactText(f) {
  if (!f) return "-";
  /* #8865: an errors_found CHECKDB says how many errors the check reported, next to its age. */
  const errors = f.state === "errors_found" && f.errors != null ? ", " + f.errors + (f.errors === 1 ? " error" : " errors") : "";
  const state = f.state === "overdue" || f.state === "ok" ? "" : f.state === "new_database" ? "created or renamed recently" : String(f.state).replace(/_/g, " ") + errors;
  const overdue = f.overdue ? " - overdue" : "";
  if (f.age) return f.age + (state ? " (" + state + ")" : "") + overdue;
  return (state || "-") + overdue;
}
function protectionFact(key, label) {
  return {
    key,
    label,
    display: (r) => protectionFactText(r[key]),
    copyValue: (r) => protectionFactText(r[key]),
    sortValue: (r) => (r[key] && r[key].overdue ? 0 : 1),
    cellClass: (r) => (r[key] && r[key].overdue ? "sev-High" : null),
  };
}
/* #8865: the CHECKDB cell carries the service's own sentence as its tooltip (a backfill still running, a replica that is not readable), so a
   `pending` or an unreadable replica explains itself where it shows. A replica that refuses connections says so even when its CHECKDB reads ok. */
function checkDbCell(r) {
  const f = r.checkdb;
  const text = protectionFactText(f);
  const tip = f && f.detail ? f.detail : r.replica_readable === false ? "This replica is not readable, so CHECKDB cannot run on it." : null;
  return el("span", { text, title: tip });
}
/* #9376: the log backup cell carries the service's sentence as its tooltip, so a system database that expects no log backup says why. */
function logBackupCell(r) {
  const f = r.log_backup;
  return el("span", { text: protectionFactText(f), title: f && f.detail ? f.detail : null });
}
const sourceLabel = (f) => (!f || !f.source ? "" : f.source === "error_log" ? "Error log" : "Boot page");
const DATABASE_PROTECTION_COLUMNS = [
  { key: "database", label: "Database", name: true },
  { key: "state", label: "State", small: true },
  protectionFact("full_backup", "Last full backup"),
  { ...protectionFact("log_backup", "Last log backup"), render: logBackupCell },
  { ...protectionFact("checkdb", "Last good CHECKDB"), render: checkDbCell },
  /* #8865: where the CHECKDB time came from (the replica's own error log, or the boot page) and the options its line named. */
  { key: "checkdb_source", label: "CHECKDB source", small: true, hint: "Error log: the replica's own SQL Server error log. Boot page: the database boot page, which every replica of an Availability Group shares." },
  { key: "checkdb_options", label: "CHECKDB options", small: true, hideWhenEmpty: true },
  /* #7416: the column reads "native" on a boxed server, which draws as nothing, so it is dropped when no row names a platform. */
  { key: "platform_label", label: "Platform", hideWhenEmpty: true, small: true },
  { key: "excluded_reason", label: "Not judged because", small: true },
];
/* #8865 (R12): a server-level note only when there is something to act on: a refused or failed read, skipped archives or unparsed lines, so a CHECKDB
   judged on the boot page or on a partial log is not read as a clean one. A healthy read, an old capture and a platform that is not read say nothing (null). */
export function errorLogNote(data) {
  const e = data && data.error_log;
  if (!e) return null;
  const parts = [];
  if (e.status === "precondition") parts.push("refused" + (e.grant ? ", grant " + e.grant : ""));
  else if (e.status === "failed") parts.push("failed" + (e.message ? ": " + e.message : ""));

  if (e.skipped_archives) parts.push("skipped archives " + e.skipped_archives);
  if (e.unparsed_lines) parts.push(e.unparsed_lines + " unparsed " + (e.unparsed_lines === 1 ? "line" : "lines"));
  return parts.length ? parts.join("; ") : null;
}
const DATABASE_PROTECTION_STATS = [
  { key: "summary.text", label: "Overdue", format: "text", small: true, sentence: true },
  { key: "error_log.status", label: "Error log", display: errorLogNote, hideWhenDisplayEmpty: true, small: true, hint: "How the read of each replica's SQL Server error log went. CHECKDB is judged from it for an Availability Group database." },
  { key: "captured_at", label: "Captured", format: "time", small: true },
];
export const platformLabel = (r) => (r && r.platform && r.platform !== "native" ? String(r.platform).replace(/_/g, " ") : "");
const overdueFirst = (rows) => [...rows].map((r) => ({ ...r, platform_label: platformLabel(r), checkdb_source: sourceLabel(r.checkdb), checkdb_options: r.checkdb && r.checkdb.options ? r.checkdb.options : "" })).sort((a, b) => {
  const score = (r) => ["full_backup", "log_backup", "checkdb"].filter((k) => r[k] && r[k].overdue).length;
  return score(b) - score(a);
});
export const DATABASE_PROTECTION_SPECS = [
  {
    title: "Database Protection",
    subtitle: "collected hourly",
    span: 2,
    viz: "stat",
    stats: DATABASE_PROTECTION_STATS,
    emptyText: "No database protection capture yet.",
  },
  {
    title: "Backups and CHECKDB by Database",
    subtitle: "newest capture, overdue first",
    span: 2,
    viz: "table",
    rowsKey: "databases",
    columns: DATABASE_PROTECTION_COLUMNS,
    orderRows: overdueFirst,
    emptyText: "No databases in the newest capture.",
  },
];

