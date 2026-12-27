/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { configValueCell } from "./config-values.js";
import { statusToSev } from "../../panels.js";
import { changeNeedsWord } from "../../pg-grid-text.js";
import { el, fmtBytes, sevClass } from "../../util.js";


/* #13184: a long value (ssl_ciphers) is one line that opens on a click, under the narrower name-cell cap, and the short columns wrap, so all eight fit at 1440 px.
   The query-cell floor keeps an opened value from shrinking to a few characters a line. */
const valueCap = (key) => (r) => (String(r[key] ?? "").length > 60 ? "name-cell query-cell" : "name-cell");

/* #13246: a setting name offers a break after each dot and underscore, so a long one (apg_shared_plan_cache...) wraps and Category stays in view. */
const settingName = {
  key: "name",
  label: "Setting",
  wrap: true,
  cellClass: () => "flow-cell flow-narrow",
  render: (r) => el("span", {}, String(r.name ?? "").split(/(?<=[._])/).flatMap((part, i) => (i ? [el("wbr"), part] : [part]))),
};

export const PG_SERVER_CONFIG_COLUMNS = [
  settingName,
  { key: "setting", label: "Value", clamp: true, clampMin: 20, cellClass: valueCap("setting") },
  { key: "unit", label: "Unit", small: true },
  { key: "default_value", label: "Default", small: true, clamp: true, clampMin: 20, cellClass: valueCap("default_value") },
  { key: "source", label: "Source", small: true, cellClass: () => "change-cell" },
  { key: "context", label: "Change needs", small: true, wrapHead: true, cellClass: () => "change-cell", display: (r) => changeNeedsWord(r.context) ?? "—", sortValue: (r) => changeNeedsWord(r.context) },
  { key: "pending_restart", label: "Pending restart", format: "bool", small: true, wrapHead: true },
  { key: "category", label: "Category", small: true, wrap: true, cellClass: () => "flow-cell flow-narrow" },
];

export const PG_CONFIG_CHANGE_COLUMNS = [
  { key: "changed_at", label: "Seen at", format: "time" },
  settingName,
  /* #7416 item 3: a value that only gained or lost whitespace shows it (log_line_prefix), so From and To never read the same. */
  { key: "old_value", label: "From", clamp: true, clampMin: 20, cellClass: valueCap("old_value"), display: (r) => configValueCell(r, "old_value", "new_value") },
  { key: "new_value", label: "To", clamp: true, clampMin: 20, cellClass: valueCap("new_value"), display: (r) => configValueCell(r, "new_value", "old_value") },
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
  { key: "object_name", label: "Object", wrap: true, cellClass: () => "flow-cell", display: pgSchemaObject },
  { key: "database_name", label: "Database", small: true },
  { key: "detail", label: "What changed", wrap: true, display: pgSchemaWhatChanged },
];

/* #12816: get_pg_security_checks, the words of the Security list. The Viewer writes the same ones. */
const SECURITY_CHECKS = {
  hba_no_password: "No password rules", hba_clear_password: "Clear text password rules", hba_md5: "MD5 password rules",
  hba_errors: "pg_hba.conf errors", password_encryption: "Password storage", unencrypted_sessions: "Unencrypted sessions",
  superuser_logins: "Superuser logins", server_access_logins: "Server file access logins", public_schema_create: "Public schema CREATE",
};
const SECURITY_STATES = { ok: "OK", review: "Review", warning: "Warning", not_visible: "Not visible", not_applicable: "Does not apply" };

export function pgSecurityCheck(r) {
  return SECURITY_CHECKS[r.check_name] || r.check_name || "";
}

export function pgSecurityState(r) {
  return (SECURITY_STATES[r.state] || r.state || "") + (r.old ? " (old)" : "");
}

/** An old OK is no all-clear, so it is not drawn green. */
export function pgSecuritySev(r) {
  return statusToSev(r.old && r.state === "ok" ? "" : r.state);
}

/** The first names; the reply's own note, with every name, is behind "More detail". Null for none. */
export function pgSecurityNotReadShort(data) {
  const names = (data && data.databases_not_read) || [];
  if (!names.length) return null;
  return "Not read by the newest check: " + names.slice(0, 3).join(", ") + (names.length > 3 ? " and " + (names.length - 3) + " more." : ".");
}

/** The count of everything found; a check that could not be read or does not apply has none. */
export function pgSecurityFound(r) {
  return r.state === "not_visible" || r.state === "not_applicable" || r.item_count == null ? "" : String(r.item_count);
}

/* A database or user of a rule is a list. */
const named = (v) => (Array.isArray(v) ? v.join(",") : v || "");

function securityItem(check, i) {
  if (check === "hba_errors") return "line " + i.line;
  if (check === "unencrypted_sessions") return i.user + " from " + i.client_address + " (" + i.sessions + ")";
  if (check === "superuser_logins") return i.role;
  if (check === "server_access_logins") return i.role + " has " + i.granted;
  const database = named(i.database);
  const user = named(i.user);
  const who = database === user ? database : database + " " + user;
  return "line " + i.line + " " + i.type + " " + who + (i.address ? " from " + i.address : "");
}

/** Warning and review: what it means, the first 3 items and how many more, then the fix (#13184). Else the stored reason, and for ok what it leaves open. */
export function pgSecurityDetails(r) {
  if (r.state === "not_visible" || r.state === "not_applicable") return r.reason || "";
  if (r.state !== "warning" && r.state !== "review") return r.when_ok || "";
  const shown = (r.items || []).slice(0, 3);
  const more = (r.item_count || 0) - shown.length;
  const found = shown.map((i) => securityItem(r.check_name, i)).join(", ") + (more > 0 ? " and " + more + " more" : "");
  return [r.what_it_means, shown.length ? "Found: " + found + "." : "", r.how_to_fix ? "To fix: " + r.how_to_fix : ""].filter(Boolean).join(" ");
}

export const PG_SECURITY_COLUMNS = [
  { key: "check_name", label: "Check", display: pgSecurityCheck },
  { key: "state", label: "State", cellClass: (r) => sevClass(pgSecuritySev(r)), display: pgSecurityState },
  { key: "database", label: "Database", small: true },
  { key: "item_count", label: "Found", align: "right", display: pgSecurityFound },
  { key: "details", label: "Details", wrap: true, cellClass: () => "flow-cell", display: pgSecurityDetails, copyValue: pgSecurityDetails },
  { key: "captured_at", label: "Collected", format: "time", small: true },
];

/* #7447: audit_config's PostgreSQL rows. object_name is set only on the per-table autovacuum row and is blank for the
   server-level settings. */
export const PG_AUDIT_COLUMNS = [
  { key: "setting", label: "Setting" },
  { key: "status", label: "Status", format: "status", statusSev: true },
  { key: "current_value", label: "Current" },
  { key: "suggested_value", label: "Suggested" },
  { key: "object_name", label: "Table", small: true },
  /* #7557: the sentence is worded for an MCP client and names the reads that carry the number. plain says the tab that shows each. */
  { key: "recommendation", label: "Why", wrap: true, plain: true },
];

