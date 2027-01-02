/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * What "Mute this alert" pre-fills into the Mute Rules form from an Alert History row. Pure functions, no DOM
 * and no imports, so MuteRulesBehaviourTests runs them under Node.
 *
 * The rule has to match the alert it came from. The row's server_name is the registry DISPLAY name, which can
 * differ from the spelling the producer's mute context carries, so a by-name rule built from it can miss:
 *   - a row with a store id (server_id != 0) is keyed on that id, which the producer's context carries, and the
 *     stored spelling rides along as the label (the Viewer does the same);
 *   - a row with no id (the self-alert family, written under server_id 0) matches by name against its own stored
 *     spelling, so that is what is pre-filled (stored_server_name, falling back to server_name on an old payload).
 * The database, wait type, job and query dimensions come from the row's detail text, the same parse the Viewer's
 * AlertMuteContext.PopulateFromDetailText applies.
 */

const QUERY_PREFIXES = ["Query: ", "Blocked Query: ", "Blocking Query: ", "Victim SQL: "];
const QUERY_MAX = 200;
/* What a collector stores for a statement it withheld (SensitiveStatements.PlaceholderText, #4348). A mute rule on
 * it would match every withheld statement and nothing else, so no query pattern is seeded from it. */
const WITHHELD_MARKER = "-- statement text withheld (#4348)";

/** True when the text is the withheld marker, ignoring surrounding whitespace the way the C# check does
 *  (WithheldStatementMarker.IsMarker and AlertMuteContext.SeedQueryTextPattern trim before comparing). */
export function isWithheldMarker(text) {
  return typeof text === "string" && text.trim() === WITHHELD_MARKER;
}

/** #7548: what the page says in place of the withheld marker. The stored text keeps its issue number because rows are matched by the exact
 *  text, so the page maps it at display time, and only the exact marker: a statement that merely contains "(#4348)" shows as written. */
export const WITHHELD_STATEMENT_WORDS = "Statement text withheld by the statement filter.";
export const WITHHELD_PLAN_WORDS = "This plan was withheld by the statement filter.";

/** The one place a statement or plan cell turns the stored marker into words (codeDisclosure, the block chain and deadlock graph SQL,
 *  the generic grid cell). Anything else, a comment holding "(#123)" included, comes back untouched. */
export function withheldDisplayText(text) {
  return isWithheldMarker(text) ? WITHHELD_STATEMENT_WORDS : text;
}

/* #14637: the alerts whose mute check holds their slot, holder or job as the database. */
const SUBJECT_IS_DATABASE = ["PostgreSQL Replication Slot Retention", "PostgreSQL Vacuum Horizon Blocked", "PostgreSQL pg_cron Job Failed"];

/** Parses an alert's detail text into the mute-context dimensions. Mirrors AlertMuteContext.PopulateFromDetailText:
 *  indented "Label: value" lines, a multi-line query value, and no parse at all for a custom alert.
 *  All values come from the first item that has any of them. */
export function parseDetailContext(detailText, metricName) {
  const none = { database: null, waitType: null, jobName: null, clientApp: null, queryText: null };
  if (!detailText) return none;
  if (typeof metricName === "string" && metricName.startsWith("Custom:")) return none;
  /* #5654: an external alert carries another service's text; no dimension is pre-filled from it. */
  if (typeof metricName === "string" && metricName.startsWith("External:")) return none;

  const items = [[]];
  let blankBefore = false;
  for (const line of String(detailText).split("\n")) {
    if (line.trim() === "") blankBefore = true;
    else if (blankBefore && !line.startsWith("  ")) {
      items.push([]);
      blankBefore = false;
    }
    items[items.length - 1].push(line);
  }

  const ctx = items.map((lines) => parseItem(lines, metricName)).find((item) => Object.values(item).some((v) => v !== null)) ?? none;
  /* A running query's wait type is what it waited on at that moment, so its text alone names it. */
  if (metricName === "Long-Running Query" && ctx.queryText !== null && !isWithheldMarker(ctx.queryText)) ctx.waitType = null;
  return ctx;
}

/* One item of the detail text: a heading line and its "  Label: value" lines. */
function parseItem(lines, metricName) {
  const ctx = { database: null, waitType: null, jobName: null, clientApp: null, queryText: null };
  const heading = lines[0].trim();
  let query = null;
  const longJob = metricName == null || metricName === "Long-Running Job";
  const flush = () => {
    if (query !== null && ctx.queryText === null) ctx.queryText = query;
    query = null;
  };

  for (const line of lines) {
    const trimmed = line.trimStart();
    const prefix = QUERY_PREFIXES.find((p) => trimmed.startsWith(p));
    if (ctx.database === null && trimmed.startsWith("Database: ")) {
      flush();
      ctx.database = trimmed.substring("Database: ".length).trim();
    } else if (ctx.database === null && SUBJECT_IS_DATABASE.includes(metricName) && trimmed.startsWith("Subject: ")) {
      flush();
      ctx.database = trimmed.substring("Subject: ".length).trim();
    } else if (ctx.waitType === null && trimmed.startsWith("Wait Type: ")) {
      flush();
      ctx.waitType = trimmed.substring("Wait Type: ".length).trim();
    } else if (ctx.jobName === null && (trimmed.startsWith("Job: ") || trimmed.startsWith("Job Name: "))) {
      flush();
      ctx.jobName = trimmed.substring(trimmed.indexOf(": ") + 2).trim();
    } else if (ctx.jobName === null && longJob && trimmed.startsWith("Current Duration: ")) {
      /* The Long-Running Job item names its job in the heading only. */
      flush();
      ctx.jobName = heading;
    } else if (ctx.clientApp === null && trimmed.startsWith("Client Application: ")) {
      flush();
      ctx.clientApp = trimmed.substring("Client Application: ".length).trim();
    } else if (ctx.queryText === null && query === null && prefix) {
      query = trimmed.substring(prefix.length).trim();
    } else if (query !== null) {
      if (trimmed.trim() === "" || line.startsWith("  ")) flush();
      else query += " " + trimmed.trim();
    }
  }
  flush();
  return ctx;
}

/* #12952: the pattern fields each alert carries, as MuteRulePatternFields holds them on the server, which refuses a pattern the alert never
 * carries. A metric in neither list (a custom, external or analysis alert) can use every field. */
const DB = "database_pattern", QUERY = "query_text_pattern", WAIT = "wait_type_pattern", JOB = "job_name_pattern", APP = "client_app_pattern";
const CARRIED = new Map([
  ["Blocking Detected", [DB, QUERY]],
  ["Blocking Wait Time", [DB, QUERY]],
  ["Deadlocks Detected", [DB, QUERY]],
  ["Poison Wait", [WAIT]],
  ["Wait Pile-up", [WAIT]],
  ["Client Timeouts", [DB, APP]],
  ["Long-Running Query", [DB, QUERY, WAIT]],
  ["Version Store (PVS)", [DB]],
  ["Database File Growth", [DB]],
  ["Database State", [DB]],
  ["Forced Plan Failing", [DB]],
  ["Severe Error", [DB]],
  ["Report Failure", [DB, QUERY]],
  ["PostgreSQL Wraparound Risk", [DB]],
  ["PostgreSQL Vacuum Horizon Blocked", [DB]],
  ["PostgreSQL Replication Slot Retention", [DB]],
  ["PostgreSQL Sequence Exhaustion", [DB]],
  ["PostgreSQL WAL Archiving Failing", [DB]],
  ["PostgreSQL Idle In Transaction", [DB]],
  ["PostgreSQL pg_cron Job Failed", [DB]],
  ["Failed Agent Job", [JOB]],
  ["Long-Running Job", [JOB]],
]);
const CARRIES_NONE = new Set([
  "High CPU", "Capacity at ceiling", "Runnable Queue", "tempdb Space", "tempdb Log Space", "tempdb Growth Fit", "Volume Free Space",
  "Backup Overdue", "Log Backup Overdue", "CHECKDB Overdue", "Identity Capacity", "Agent Permission Escalation", "Agent Administrative Grant", "Agent Identity Changed", "Agent Activity Capture Stopped", "Instance Restarted", "Memory Dumps",
  "PostgreSQL Connection Saturation", "PostgreSQL Replication Lag", "PostgreSQL Low Storage", "AG Failover", "AG Replica Disconnected",
  "PostgreSQL Cluster No Leader", "PostgreSQL Cluster Member Down", "PgBouncer Clients Waiting",
  "AG Replica Reconnected", "AG Sync Fell Behind", "AG Database Suspended", "Distributed AG Link Disconnected",
  "Distributed AG Link Not Healthy", "Distributed AG Lag", "Server Unreachable", "Server Restored", "Agent Not Running",
  "Agent Alert Gaps", "Agent Alert Fired", "Collection Stopped", "Capture Down", "Compression Job Stuck", "Store Disk Pressure", "Store Autovacuum Behind",
  "Store Vacuum Stalled", "Store Growth", "Store Runtime Upgrade", "Collection Gap At Start", "Collection Gaps In History",
  "Store Job Over Cadence", "Retention Held", "Custom Alert Rules Unhealthy", "External Alerts Undelivered", "Investigation Not Picked Up",
  "Stale Mute Rules", "Web TLS Certificate Expiring", "MCP TLS Certificate Expiring", "Collection Falling Behind",
  "Store Settings Need Attention", "Collector Cost Regression", "Raw Purge Over Horizon", "Compose Rollup Hours Stuck",
  "Notification Channel Failing", "Store TOAST Slack", "Store Checkpointer Pressure", "Store Plan Content Default Rows",
  "Store Plan Content Expiry Held", "Store Plan Content Dangling Stamps", "Refresh Job Stuck", "Retention Job Stuck", "Daily Rollup Stale",
  "Store Job Failing", "Collector Cost Digest", "Fleet Sweep Rollup", "Analysis Singles Digest", "Daily Health Report",
]);

function carries(metricName, field) {
  if (CARRIES_NONE.has(metricName)) return false;
  const fields = CARRIED.get(metricName);
  return !fields || fields.includes(field);
}

/** The query-string parameters "Mute this alert" opens the create form with: only patterns the metric can use. Empty values are dropped by buildQuery. */
export function mutePrefillParams(a) {
  const stored = a.stored_server_name || a.server_name;
  const id = Number(a.server_id);
  /* #14614: an ended alert's row is stored under its closing title, which no alert has. */
  const metric = a.resolves_metric_name || a.metric_name;
  const d = parseDetailContext(a.detail_text, metric);
  /* Without a database the rule mutes every database of the server. */
  d.database ??= a.resolves_database ?? null;
  const params = {
    server_id: Number.isInteger(id) && id !== 0 ? id : null,
    server_name: stored,
    metric_name: metric,
    database_pattern: d.database,
    wait_type_pattern: d.waitType,
    query_text_pattern: isWithheldMarker(d.queryText) ? null
      : d.queryText && d.queryText.length > QUERY_MAX ? d.queryText.substring(0, QUERY_MAX) : d.queryText,
    job_name_pattern: d.jobName,
    client_app_pattern: d.clientApp,
  };
  for (const field of [DB, QUERY, WAIT, JOB, APP]) {
    if (!carries(metric, field)) params[field] = null;
  }
  return params;
}
