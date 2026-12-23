/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { configValueCell } from "./config-values.js";
import { fmtBytes } from "../../util.js";


export const PG_SERVER_CONFIG_COLUMNS = [
  { key: "name", label: "Setting" },
  { key: "setting", label: "Value" },
  { key: "unit", label: "Unit", small: true },
  { key: "default_value", label: "Default", small: true },
  { key: "source", label: "Source", small: true },
  { key: "context", label: "Change needs", small: true },
  { key: "pending_restart", label: "Pending restart", format: "bool", small: true },
  { key: "category", label: "Category", small: true },
];

export const PG_CONFIG_CHANGE_COLUMNS = [
  { key: "changed_at", label: "Seen at", format: "time" },
  { key: "name", label: "Setting" },
  /* #7416 item 3: a value that only gained or lost whitespace shows it (log_line_prefix), so From and To never read the same. */
  { key: "old_value", label: "From", display: (r) => configValueCell(r, "old_value", "new_value") },
  { key: "new_value", label: "To", display: (r) => configValueCell(r, "new_value", "old_value") },
  { key: "unit", label: "Unit", small: true },
  { key: "source", label: "Source", small: true },
  /* #9500: a serverless target's platform resizes shared_buffers with capacity and no restart. The row stays, labelled. */
  { key: "resized_by_platform", label: "Note", small: true, display: (r) => (r.resized_by_platform ? "resized by the platform" : "") },
];

/* #12809: get_schema_changes on a PostgreSQL target. The words for one stored change, shared with the Timeline tab. */
const SCHEMA_CHANGE_KINDS = {
  created: "Created", altered: "Altered", renamed: "Renamed", dropped: "Dropped",
  partitions_changed: "Partitions changed", size_jump: "Size jump", truncated_list: "Not all listed",
};
const SCHEMA_COLUMN_FIELDS = { type: "type", nullable: "nullable", default: "default", identity: "identity", generated: "generated", collation: "collation" };

export function pgSchemaChangeKind(r) {
  return SCHEMA_CHANGE_KINDS[r.change_kind] || r.change_kind || "";
}

/** The kind in words and the name: `index public.orders_pkey on public.orders`. A role or a database has no schema. */
export function pgSchemaObject(r) {
  if (!r.object_name) return "";
  const kind = String(r.object_kind || "").replace(/_/g, " ");
  const name = r.schema_name ? r.schema_name + "." + r.object_name : r.object_name;
  return (kind ? kind + " " : "") + name + (r.parent_name ? " on " + r.parent_name : "");
}

const counted = (n, one, many) => n + " " + (n === 1 ? one : many);
const orNone = (v) => (v == null ? "none" : v);
/* Both sides null: the values are not stored (a generated expression), so only the fact of the change is written. */
const change = (c) => (c.from == null && c.to == null ? "changed" : orNone(c.from) + " to " + orNone(c.to));

/** One line for a change's `detail`, each part left out when the row does not hold it. */
export function pgSchemaWhatChanged(r) {
  const d = (r && r.detail) || {};
  const parts = [];
  if (r.previous_name) parts.push("was " + r.previous_name);
  if (d.recreated) parts.push("dropped and created again");
  if (d.columns_added && d.columns_added.length) parts.push("added " + d.columns_added.join(", "));
  if (d.columns_removed && d.columns_removed.length) parts.push("removed " + d.columns_removed.join(", "));
  for (const c of d.columns_changed || []) {
    parts.push(c.field === "name"
      ? "column " + orNone(c.from) + " renamed to " + orNone(c.to)
      : c.name + " " + (SCHEMA_COLUMN_FIELDS[c.field] || c.field) + " " + change(c));
  }
  for (const p of d.properties_changed || []) {
    parts.push(String(p.name).replace(/_/g, " ") + " " + change(p));
  }
  if (d.body_changed) parts.push("body changed");
  if (d.indexes) parts.push(counted(d.indexes, "index", "indexes"));
  if (d.constraints) parts.push(counted(d.constraints, "constraint", "constraints"));
  if (d.triggers) parts.push(counted(d.triggers, "trigger", "triggers"));
  /* The stored names are one list: the added partitions first, then the dropped ones, cut at a cap. */
  let names = d.partition_names || [];
  for (const [count, verb] of [[d.partitions_added, "added"], [d.partitions_dropped, "dropped"]]) {
    if (!count) continue;
    const shown = names.slice(0, count);
    names = names.slice(count);
    const more = count > shown.length ? " and " + (count - shown.length) + " more" : "";
    parts.push(counted(count, "partition", "partitions") + " " + verb + (shown.length ? " (" + shown.join(", ") + more + ")" : ""));
  }
  if (d.bytes_before != null && d.bytes_after != null) parts.push(fmtBytes(d.bytes_before) + " to " + fmtBytes(d.bytes_after));
  if (d.not_listed) parts.push(counted(d.not_listed, "more change", "more changes"));
  return parts.join(", ");
}

export const PG_SCHEMA_CHANGE_COLUMNS = [
  { key: "detected_at", label: "Seen at", format: "time" },
  { key: "change_kind", label: "Change", display: pgSchemaChangeKind },
  { key: "object_name", label: "Object", wrap: true, display: pgSchemaObject },
  { key: "database_name", label: "Database", small: true },
  { key: "detail", label: "What changed", wrap: true, display: pgSchemaWhatChanged },
];

/* #7447: audit_config's PostgreSQL rows. The SQL Server grid (AUDIT_COLUMNS) carries a Suggested column, but a PostgreSQL row
   has no suggested_value: the recommendation sentence carries the evidence. object_name is set only on the per-table autovacuum
   row and is blank for the server-level settings. */
export const PG_AUDIT_COLUMNS = [
  { key: "setting", label: "Setting" },
  { key: "status", label: "Status", statusSev: true },
  { key: "current_value", label: "Current" },
  { key: "object_name", label: "Table", small: true },
  /* #7557: the sentence is worded for an MCP client and names the reads that carry the number. plain says the tab that shows each. */
  { key: "recommendation", label: "Why", wrap: true, plain: true },
];

