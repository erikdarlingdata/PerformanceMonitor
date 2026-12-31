/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { pgSeverityWord } from "./shared.js";
import { pgSeverityClass } from "./pg-vacuum.js";
import { fmtBytes, localTime } from "../../util.js";

/* #12875: the Patroni cluster, both panels over one get_pg_patroni reply. */
const patroniHealthyStates = ["running", "streaming", "in archive recovery"];
const patroniLeads = (r) => r.role === "leader" || r.role === "standby_leader" || r.role === "promoted";

export const PG_PATRONI_MEMBER_COLUMNS = [
  { key: "name", label: "Member" },
  { key: "role", label: "Role" },
  { key: "state", label: "State", cellClass: (r) => (r.state && !patroniHealthyStates.includes(r.state) ? "sev-Warning" : null) },
  { key: "lag_bytes", label: "Lag", align: "right", display: (r) => (patroniLeads(r) ? "\u2014" : r.lag_bytes == null ? "unknown" : fmtBytes(r.lag_bytes)) },
  { key: "timeline", label: "Timeline", align: "right" },
];

export const PG_PATRONI_PROMOTION_COLUMNS = [
  { key: "event_time", label: "Time", format: "time" },
  { key: "new_leader", label: "New leader" },
  { key: "timeline", label: "Timeline ended", align: "right" },
];

/* The one line over the cluster table, or null when there is nothing to say. */
export function pgPatroniNote(data) {
  if (!data) return null;
  const lines = [];
  if (data.paused === true) lines.push("Failover is paused.");
  if (data.stale === true) lines.push("Last read " + localTime(data.collected_at) + ", more than 5 minutes ago.");
  else if (data.collected_at) lines.push("Read at " + localTime(data.collected_at) + ".");
  if (data.last_error) lines.push(data.last_error);
  if (data.last_error_read_failed === true) lines.push("The newest run could not be read, so its error is not known.");
  return lines.length ? lines.join(" ") : null;
}

const patroniOlderHidden = "Older promotions are not shown.";
const patroniHistoryFailed = "The newest read of the promotion history failed.";
const patroniHistoryUnread = "The newest history run could not be read, so promotions can be missing.";
const patroniPromotionsUnread = "The promotion history could not be read.";

export const PG_PATRONI_PANELS = [
  {
    title: "Patroni Cluster",
    viz: "table",
    rowsKey: "members",
    columns: PG_PATRONI_MEMBER_COLUMNS,
    /* Leader first. The read orders the members by name. */
    orderRows: (rows) => [...rows.filter(patroniLeads), ...rows.filter((r) => !patroniLeads(r))],
    noteFrom: pgPatroniNote,
    noteQuiet: true,
    hideWhenNotCollected: true,
    emptyText: "No Patroni member is stored.",
    span: 2,
  },
  {
    title: "Promotions",
    subtitle: "one row per switchover or failover",
    viz: "table",
    rowsKey: "promotions",
    columns: PG_PATRONI_PROMOTION_COLUMNS,
    noteFrom: (data) => {
      if (!data) return null;
      if (data.history_error) return data.history_error;
      const lines = [];
      if (data.promotions_read_failed === true) lines.push(patroniPromotionsUnread);
      else if (data.history_error_read_failed === true) lines.push(patroniHistoryUnread);
      if (data.promotions_truncated === true) lines.push(patroniOlderHidden);
      return lines.join(" ") || null;
    },
    noteShort: (data) => (!data || !data.history_error ? null
      : data.promotions_truncated === true ? patroniHistoryFailed + " " + patroniOlderHidden : patroniHistoryFailed),
    noteQuiet: true,
    hideWhenNotCollected: true,
    emptyText: "No promotion is stored.",
    noRowsFrom: (data) => (data && (data.history_error || data.history_error_read_failed === true || data.promotions_read_failed === true) ? "The promotion history is unknown." : null),
    span: 2,
  },
];

/* worst_* beside latest on every lag measure. Lag is spiky, a sample catches one instant, and a grid showing
   only the latest value reports a replica that fell an hour behind and caught up as perfectly healthy. */
/* #12101: the logical replication subscribers, stalled ones first as the read returns them. */
/* The replay lag at which a standby counts as stalled (PostgresOutagePredictorThresholds.StandbyReplayLagSeconds). */
const SUBSCRIPTION_LONG_LAG_SECONDS = 300;

export const PG_SUBSCRIPTION_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "subscription", label: "Subscription" },
  { key: "state", label: "State", display: (r) => (r.state === "no_worker" ? "no worker" : r.state), cellClass: (r) => (r.state === "no_worker" ? "sev-Warning" : null) },
  { key: "lag_seconds", label: "Lag (s)", format: "num1", cellClass: (r) => (r.lag_seconds >= SUBSCRIPTION_LONG_LAG_SECONDS ? "sev-Warning" : null) },
  { key: "sync_workers", label: "Sync Workers", format: "int" },
  { key: "apply_errors_in_window", label: "Apply Errors", format: "int", cellClass: (r) => (r.apply_errors_in_window > 0 ? "sev-Warning" : null) },
  { key: "sync_errors_in_window", label: "Sync Errors", format: "int", cellClass: (r) => (r.sync_errors_in_window > 0 ? "sev-Warning" : null) },
  { key: "sync_seq_errors_in_window", label: "Sequence Sync Errors", format: "int", cellClass: (r) => (r.sync_seq_errors_in_window > 0 ? "sev-Warning" : null) },
];

export const PG_REPLICATION_STATS_COLUMNS = [
  { key: "application_name", label: "Replica" },
  { key: "state", label: "State" },
  { key: "sync_state", label: "Sync" },
  { key: "replay_lag_ms", label: "Replay Lag", format: "ms" },
  { key: "worst_replay_lag_ms", label: "Worst Lag", format: "ms" },
  { key: "replay_bytes_behind", label: "Bytes Behind", format: "bytes" },
  { key: "worst_replay_bytes_behind", label: "Worst Behind", format: "bytes" },
  { key: "samples", label: "Samples", format: "int" },
];

export const PG_SLOT_COLUMNS = [
  { key: "slot_name", label: "Slot" },
  /* #7655: the read's token, printed as the word the Slot Summary tile prints for it (pgSeverityWord). */
  { key: "severity", label: "Severity", display: (r) => pgSeverityWord(r.severity), cellClass: (r) => pgSeverityClass(r.severity) },
  { key: "slot_type", label: "Type" },
  { key: "plugin", label: "Plugin" },
  { key: "database_name", label: "Database" },
  { key: "is_active", label: "Active", format: "bool" },
  { key: "wal_status", label: "WAL Status" },
  { key: "retained_wal_gb", label: "Retained WAL (GB)", format: "num2" },
  { key: "retained_wal_growth_gb_per_hour", label: "Growth (GB/h)", format: "num2" },
  { key: "safe_wal_size_bytes", label: "Safe WAL", format: "bytes" },
  { key: "xmin_age", label: "xmin Age", format: "int" },
  { key: "catalog_xmin_age", label: "Catalog xmin Age", format: "int" },
  { key: "inactive_since", label: "Inactive Since", format: "time" },
  { key: "invalidation_reason", label: "Invalidated", clamp: true },
  { key: "conflicting", label: "Conflicting", format: "bool" },
  /* #12755: what decoding cost each logical slot in the window. A slot with no figures shows a dash, and the note column says why. */
  { key: "decoding.decoded_bytes", label: "Decoded", format: "bytes" },
  { key: "decoding.spilled_bytes", label: "Spilled", format: "bytes" },
  { key: "decoding.spilled_share_pct", label: "Spilled Share", format: "pct" },
  { key: "decoding.streamed_bytes", label: "Streamed", format: "bytes" },
  { key: "decoding.spill_txns", label: "Spilled Txns", format: "int" },
  { key: "decoding.counter_resets", label: "Counter Restarts", align: "right", display: (r) => (r.decoding && r.decoding.counter_resets ? String(r.decoding.counter_resets) : "—"), hideWhenZero: true },
  { key: "decoding_note", label: "Decoding Note", clamp: true, hideWhenEmpty: true },
];
