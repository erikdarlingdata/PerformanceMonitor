/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* FinOps "Server Inventory" tab: one row per configured server from get_finops_inventory (view server_inventory).
   A server removed from the configuration is not listed, and is not in the count, unless "Show removed servers" is
   ticked (off by default; the choice survives the tab's periodic rebuild).
   The view is fleet-wide: the page's server choice is shown but not used. Uptime is not shown: the start time is
   each server's own clock, and the browser's clock cannot be subtracted from it. */

import { VIZ } from "../../panels.js";
import { PG_NOT_COLLECTED } from "./gate.js";
import { el, mount, loadingStrip, emptyStrip, captionStrip, readErrorStrip, errorStrip, readTool } from "../../util.js";

const LIMIT = 200;
// The "Show removed servers" choice, kept here so the tab's periodic rebuild does not untick it.
let showRemoved = false;
const BAND_SEV = { good: "Healthy", fair: "Warning", poor: "Critical" };
const PROVISIONING = {
  RIGHT_SIZED: ["Right sized", "Healthy"],
  OVER_PROVISIONED: ["Over provisioned", "Warning"],
  UNDER_PROVISIONED: ["Under provisioned", "Critical"],
  NOT_APPLICABLE: ["N/A", null],
  /* ProvisioningVerdict.NotJudgedSecondaryLabel (#7705): a secondary replica's own load does not size it. */
  NOT_JUDGED_SECONDARY: ["Not judged (secondary replica)", null],
  /* The Viewer's grid words (ProvisioningVerdict.NotEnoughDataShortLabel): too few CPU samples in the window for a verdict. */
  NOT_ENOUGH_DATA: ["not enough data yet", null],
};

const COLUMNS = [
  { key: "server", label: "Server" },
  { key: "edition", label: "Edition" },
  { key: "product_version", label: "Version" },
  { key: "host_os_version", label: "Host OS" },
  { key: "cpu_count", label: "Logical CPUs", format: "int" },
  { key: "physical_memory_mb", label: "Memory MB", format: "int" },
  { key: "socket_count", label: "Sockets", format: "int" },
  { key: "cores_per_socket", label: "Cores/Socket", format: "int" },
  { key: "hardware_note", label: "Hardware note", wrap: true },
  { key: "provisioning_status", label: "Status", sevKey: "provisioning_sev" },
  { key: "avg_cpu_pct", label: "Avg SQL Server CPU %", format: "num1" },
  { key: "storage_total_gb", label: "Storage GB", format: "num1" },
  { key: "idle_db_count", label: "Idle DBs", format: "int" },
  { key: "sqlserver_start_time_local", label: "Start time (server clock)" },
  { key: "inventory_as_of", label: "Inventory as of", format: "time" },
  { key: "last_collected", label: "Last collected", format: "time" },
  { key: "monitoring", label: "Monitoring" },
  { key: "monthly_cost_usd", label: "Monthly ($)", format: "int" },
  { key: "annual_cost_usd", label: "Annual ($)", format: "int" },
  { key: "health_score", label: "Health", format: "int", sevKey: "health_sev" },
  { key: "health_band", label: "Band", sevKey: "health_sev" },
  { key: "license_warning", label: "License warning", wrap: true, sevKey: "license_sev" },
  { key: "is_hadr_enabled", label: "HADR", format: "bool" },
  { key: "ag_replica_role", label: "AG role" },
  { key: "is_clustered", label: "Clustered", format: "bool" },
];

// The row as shown: a hardware-note code becomes the legend's text, the verdict token becomes its label, and the
// severity names come from the payload's own band and verdict. A key the read omitted stays missing and shows "—".
/* #7562: where the host info view does not exist the collector falls back to the end of @@VERSION, "Windows Server 2016 Datacenter 10.0 <X64> (Build 14393: ) (Hypervisor)".
   The name is what comes before the version number and the platform tag. */
export function shortHostOs(text) {
  if (typeof text !== "string") return text;
  /* #7699: the same cut as HostOsText.Clean, which the read applies first: at the architecture mark, the kernel version number before it
     dropped, and a "Windows NT 6.3" value keeps its number (it is all the name there is). */
  const arch = text.indexOf(" <");
  if (arch < 0) return text;
  const head = text.slice(0, arch).trimEnd();
  return head.startsWith("Windows NT") ? head : head.replace(/(?<=\S)\s+\d+\.\d+$/, "");
}

function displayRow(r, legend) {
  return {
    ...r,
    host_os_version: shortHostOs(r.host_os_version),
    hardware_note: r.hardware_note == null ? null : (legend[r.hardware_note] ?? r.hardware_note),
    provisioning_status: r.provisioning_status == null ? null : (PROVISIONING[r.provisioning_status]?.[0] ?? r.provisioning_status.replace(/_/g, " ")),
    provisioning_sev: PROVISIONING[r.provisioning_status]?.[1] ?? null,
    health_sev: BAND_SEV[r.health_band] ?? null,
    license_sev: r.license_warning ? "Critical" : null,
    sqlserver_start_time_local: r.sqlserver_start_time_local ? r.sqlserver_start_time_local.slice(0, 16).replace("T", " ") : null,
    monitoring: r.monitoring === "active" ? "Active" : r.monitoring === "stopped" ? "Stopped" : r.monitoring ?? null,
    ag_replica_role: String(r.ag_replica_role ?? "").toLowerCase() === "standalone" ? null : r.ag_replica_role ?? null,
  };
}

function noticeText(data, n) {
  return n + (n === 1 ? " server" : " servers") + (showRemoved ? " (removed servers included)" : "")
    + (data.truncated ? " (the first " + n + " of " + data.total_servers + ")" : "")
    + ". Fleet-wide: the server picked above does not filter this list. CPU over the last " + (data.cpu_window_hours ?? 24)
    + " hours, idle databases over the last " + (data.idle_window_days ?? 7)
    + " days. Times are local except Start time, which is each server's own clock.";
}

export const tab = {
  id: "server-inventory",
  label: "Server Inventory",
  build(server, ctx) {
    const body = el("div", {}, [loadingStrip()]);
    let seq = 0;
    const load = async () => {
      const mine = ++seq;
      mount(body, loadingStrip());
      try {
        const res = await readTool("get_finops_inventory", { view: "server_inventory", limit: LIMIT, include_removed: showRemoved ? "true" : null }, ctx && ctx.signal);
        if (mine !== seq) return;
        if (res.kind === "aborted" || res.kind === "auth") return;
        if (res.kind === "error") return mount(body, readErrorStrip(res.message));
        /* #8555: a store with only PostgreSQL targets never collects server properties, so "yet" would promise something that never comes. */
        if (res.kind === "empty") return mount(body, emptyStrip(ctx && ctx.onlyPostgres ? PG_NOT_COLLECTED : res.message));
        const data = res.data || {};
        const legend = data.hardware_note_legend || {};
        const rows = (data.servers || []).map((r) => displayRow(r, legend));
        mount(body, [
          captionStrip(noticeText(data, rows.length), data.truncated === true),
          VIZ.table({ servers: rows }, { rowsKey: "servers", columns: COLUMNS, emptyText: "No server property data collected yet." }),
        ]);
      } catch (e) {
        if (mine === seq && e?.name !== "AbortError") mount(body, errorStrip("Could not render this tab: " + (e && e.message ? e.message : String(e))));
      }
    };
    const box = el("input", { type: "checkbox", "aria-label": "Show removed servers" });
    box.checked = showRemoved;
    box.addEventListener("change", () => {
      showRemoved = box.checked;
      load();
    });
    const root = el("div", {}, [el("h3", { text: "Server Inventory (All Servers)" }), el("label", { class: "range-control" }, [box, el("span", { text: "Show removed servers" })]), body]);
    load();
    return root;
  },
};
