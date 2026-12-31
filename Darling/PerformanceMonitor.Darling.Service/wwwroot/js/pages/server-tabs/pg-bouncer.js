/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { localTime, noteStrip } from "../../util.js";

/* #12844: the PgBouncer in front of a PostgreSQL server, six panels over one get_pg_bouncer reply. */
const DASH = "\u2014";
const waitingLong = (r) => (r.clients_waiting > 0 && r.max_wait_ms >= 10000 ? "sev-Warning" : null);

export const PG_BOUNCER_POOL_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "user_name", label: "User" },
  { key: "pool_mode", label: "Mode", display: (r) => [r.pool_mode, r.paused ? "paused" : null].filter(Boolean).join(", ") || DASH },
  { key: "clients_active", label: "Active", format: "int" },
  { key: "clients_waiting", label: "Waiting", format: "int", cellClass: waitingLong },
  { key: "max_wait_ms", label: "Longest", format: "ms", cellClass: waitingLong },
  { key: "servers_active", label: "Servers", format: "int" },
  { key: "servers_idle", label: "Idle", format: "int" },
  { key: "pool_size", label: "Size", format: "int" },
  { key: "backend", label: "Host" },
];

export const PG_BOUNCER_TRAFFIC_COLUMNS = [
  { key: "database", label: "Database" },
  { key: "queries_per_second", label: "Queries/s", format: "num2" },
  { key: "transactions_per_second", label: "Transactions/s", format: "num2" },
  { key: "avg_query_ms", label: "Query ms", format: "num1" },
  { key: "avg_wait_ms", label: "Wait ms", format: "num1" },
  { key: "received_bytes", label: "Received", format: "bytes" },
  { key: "sent_bytes", label: "Sent", format: "bytes" },
];

export const PG_BOUNCER_CLIENT_COLUMNS = [
  { key: "state", label: "State", display: (r) => (r.is_other ? "All other groups" : r.state || DASH) },
  { key: "database", label: "Database" },
  { key: "user_name", label: "User" },
  { key: "application", label: "Application" },
  { key: "client_addr", label: "Address" },
  { key: "clients", label: "Clients", format: "int" },
  { key: "max_wait_ms", label: "Longest", format: "ms" },
];

export const PG_BOUNCER_CONSOLE_COLUMNS = [
  { key: "address", label: "Address" },
  { key: "status", label: "Status", display: (r) => (r.status === "ok" ? "OK" : r.message || r.status || DASH) },
  { key: "version", label: "Version" },
  { key: "clients", label: "Clients", format: "int" },
  { key: "max_client_conn", label: "Limit", format: "int" },
  { key: "seen_at", label: "Seen", format: "time" },
];

/* A first "PgBouncer" column, only when the answer holds more than one address. */
function byAddress(columns) {
  return (data) => (new Set(((data && data.consoles) || []).map((c) => c.address)).size > 1 ? [{ key: "address", label: "PgBouncer" }, ...columns] : columns);
}

const joined = (...notes) => notes.filter(Boolean).join(" ") || null;
const cutNote = (data, rowsKey, totalKey, what) => (data && data[totalKey] > (data[rowsKey] || []).length ? "Showing " + data[rowsKey].length + " of " + data[totalKey] + " " + what + "." : null);

const poolsNote = (data) => joined(
  data && data.stale === true ? "Last read " + localTime(data.collected_at) + ", more than 5 minutes ago." : data && data.newest_failure ? "Read " + localTime(data.collected_at) + "." : null,
  cutNote(data, "pools", "pools_total", "pools, the most waiting first"));

const trafficNote = (data) => joined(data && data.traffic_omitted && data.traffic_omitted.note, cutNote(data, "traffic", "traffic_total", "databases, the busiest first"));

const clientsNote = (data) => (data && data.clients_collected_at ? joined(
  (data.clients || []).length ? "Read " + localTime(data.clients_collected_at) + "." : null,
  cutNote(data, "clients", "clients_total", "groups, the largest first"),
  data.clients_truncated === true ? "Client counts are too low: PgBouncer has more clients than one read holds." : null) : null);

/* The line above the panels: the newest run failed and the panels show older data, or the figures are of one process of a shared port. */
const introNotes = (data) => [data && data.newest_failure, data && data.one_process_only].filter(Boolean);
export const pgBouncerIntro = {
  when: (data) => introNotes(data).length > 0,
  strip: (data) => noteStrip({ noteShort: joined(...introNotes(data).map((n) => n.note)) }, joined(...introNotes(data).map((n) => n.message))),
};

export function pgBouncerSpecs(ctx) {
  const chart = { viz: "line", rowsKey: "waiting", xKey: "time", span: 2, dataStartNote: true, subtitle: ctx.label, hideWhenNotCollected: true, emptyText: "No PgBouncer sample was stored in this window." };
  const table = (title, rowsKey, columns, emptyText, extra) => ({ title, viz: "table", rowsKey, columns, emptyText, span: 2, hideWhenNotCollected: true, ...(extra || {}) });
  return [
    { ...chart, title: "PgBouncer Clients Waiting", series: [{ key: "clients_waiting", label: "Clients waiting" }], format: "int", unit: "clients" },
    { ...chart, title: "PgBouncer Longest Wait", series: [{ key: "max_wait_ms", label: "Longest wait" }], format: "ms", unit: "ms" },
    table("PgBouncer Pools", "pools", PG_BOUNCER_POOL_COLUMNS, "No PgBouncer pool is stored.", {
      subtitle: "Waiting clients have sent a query and have no server connection yet.",
      columnsFrom: byAddress(PG_BOUNCER_POOL_COLUMNS),
      noteFrom: poolsNote,
      noteQuiet: true,
    }),
    table("PgBouncer Traffic", "traffic", PG_BOUNCER_TRAFFIC_COLUMNS, "No PgBouncer traffic sample is stored.", {
      columnsFrom: byAddress(PG_BOUNCER_TRAFFIC_COLUMNS),
      noteFrom: trafficNote,
      noteQuiet: true,
      noRowsFrom: (data) => (data && data.traffic_omitted && data.traffic_omitted.message) || null,
    }),
    table("PgBouncer Clients", "clients", PG_BOUNCER_CLIENT_COLUMNS, "No PgBouncer client list is stored.", {
      columnsFrom: byAddress(PG_BOUNCER_CLIENT_COLUMNS),
      noteFrom: clientsNote,
      noteQuiet: true,
      noRowsFrom: (data) => (data && data.clients_collected_at ? "No client was connected at " + localTime(data.clients_collected_at) + "." : null),
    }),
    table("PgBouncer Console", "consoles", PG_BOUNCER_CONSOLE_COLUMNS, "No PgBouncer console is stored.", { noteFrom: (data) => (data && (data.last_error || (data.last_error_read_failed ? "The newest run could not be read, so it is not known whether it failed." : null))) || null, noteQuiet: true }),
  ];
}
