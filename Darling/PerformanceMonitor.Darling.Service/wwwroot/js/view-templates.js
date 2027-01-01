/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Starter DASHBOARD templates (#2476) — the dashboard twin of notebook.js's NOTEBOOK_TEMPLATES.
 *
 * No custom view ships seeded, so a new user's Custom Views page is empty and the composer is a blank canvas
 * over a 82-read catalog. These are ready-made dashboards a reader can create in one click, pointed at a
 * server they pick. `engine` says which servers a template fits: "sqlserver" or "postgres" (every PostgreSQL kind).
 *
 * They are TEMPLATES, not seeded rows. A seeded row would need a migration rung, a StorageVersion bump, four
 * pinned test files and a viewer probe sentinel — for content that is not schema — and it would resurrect itself
 * on the next upgrade after the user deleted it. A template is created only when someone asks for it, and what
 * they get is an ordinary view they own, can edit, and can delete for good.
 *
 * A fresh install has nothing collected for its first cycles, so every table and chart panel here carries its
 * own `emptyText` and every read it names has an honest {status,message} envelope behind it. That matters more
 * for a STARTER dashboard than for anything else in the product: it is the first screen a UAT tester opens, on
 * the store with the least data it will ever have, and a wall of unexplained blank rectangles on day one is a
 * worse first impression than the feature not existing. Two reads are deliberately ABSENT for the same reason:
 * analysis findings (the pass needs 24 hours of history before it writes any) and Query Store (a target with it
 * switched off has nothing, ever) — both are on the built-in server page, where the reader arrived looking for
 * that specific thing rather than for a first impression.
 *
 * The panels here are v1 READ descriptors: `{title, read, params, viz, span, ...vizcfg}`, exactly the shape
 * renderPanel and the server's ValidateDefinition already take. The column and series sets come from READ_FIELDS
 * (read-fields.js), the one place a read's fields live, and are SPREAD into each panel here. They deliberately do
 * NOT share the built-in server page's descriptors: a template is JSON-serialized when a view is created, so a saved
 * view keeps its own copy from that moment on, and a template that shared arrays with a shipped page would
 * silently rewrite the dashboards people had already saved every time the page changed.
 */

import { READ_FIELDS } from "./read-fields.js";

/** The templates, SQL Server first. Each `make(server, label)` returns a {name, description, definition} ready to POST to /api/views:
 * `server` is the address the reads take, `label` the display name the texts show. */
export const DASHBOARD_TEMPLATES = [
  {
    key: "server-health",
    engine: "sqlserver",
    label: "Server health at a glance",
    description: "Load, memory, waits and collection health.",
    make: (server, label = server) => ({
      name: "Server health — " + label,
      description: "Load, memory, waits and collection health for " + label + ".",
      definition: {
        panels: [
          {
            title: "Overview",
            read: "get_server_summary",
            params: { server },
            viz: "stat",
            span: 2,
            ...READ_FIELDS.get_server_summary.stat,
          },
          {
            title: "CPU Utilization",
            read: "get_cpu_utilization",
            params: { server, hours: 24 },
            viz: "line",
            rowsKey: "samples",
            xKey: "sample_time",
            format: "pct",
            unit: "%",
            emptyText: "No CPU samples in this window.",
            series: [
              { key: "sql_server_cpu", label: "SQL CPU %" },
              { key: "other_process_cpu", label: "Other %" },
              { key: "total_cpu", label: "Total %" },
            ],
          },
          {
            title: "Memory",
            read: "get_memory_trend",
            params: { server, hours: 24 },
            viz: "line",
            rowsKey: "trend",
            xKey: "time",
            format: "mb",
            emptyText: "No memory samples in this window.",
            series: [
              { key: "total_server_memory_mb", label: "Total Server" },
              { key: "target_server_memory_mb", label: "Target" },
              { key: "buffer_pool_mb", label: "Buffer Pool" },
            ],
          },
          {
            title: "Wait Stats",
            read: "get_wait_stats",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_wait_stats.table,
          },
          {
            title: "Collection Health",
            read: "get_collection_health",
            /* #4198: errors, avg_duration_ms etc. are omitted by default on a boring-healthy collector row, and
               this template reads them - but the web read forces full detail itself (DarlingWebEndpoints'
               get_collection_health entry), and the read catalog lists no full_detail parameter, so sending one
               makes POST /api/views refuse the whole dashboard. The panel sends only the server. */
            params: { server },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_collection_health.table,
          },
        ],
      },
    }),
  },

  {
    key: "cpu-investigation",
    engine: "sqlserver",
    label: "CPU investigation",
    description: "CPU use, scheduler pressure and the top queries and procedures by CPU.",
    make: (server, label = server) => ({
      name: "CPU investigation — " + label,
      description: "Utilization, scheduler pressure and the top CPU consumers on " + label + ".",
      definition: {
        panels: [
          {
            title: "CPU Utilization",
            read: "get_cpu_utilization",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            rowsKey: "samples",
            xKey: "sample_time",
            format: "pct",
            unit: "%",
            emptyText: "No CPU samples in this window.",
            series: [
              { key: "sql_server_cpu", label: "SQL CPU %" },
              { key: "other_process_cpu", label: "Other %" },
              { key: "total_cpu", label: "Total %" },
            ],
          },
          {
            title: "Scheduler Pressure",
            read: "get_cpu_scheduler_pressure",
            params: { server },
            viz: "stat",
            span: 2,
            ...READ_FIELDS.get_cpu_scheduler_pressure.stat,
          },
          {
            title: "Top Queries by CPU",
            read: "get_top_queries_by_cpu",
            params: { server, hours: 24, top: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_top_queries_by_cpu.table,
          },
          {
            title: "Top Procedures by CPU",
            read: "get_top_procedures_by_cpu",
            params: { server, hours: 24, top: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_top_procedures_by_cpu.table,
          },
        ],
      },
    }),
  },

  {
    key: "blocking-deadlocks",
    engine: "sqlserver",
    label: "Blocking and deadlocks",
    description: "Blocking and deadlock trends, chains and victims.",
    make: (server, label = server) => ({
      name: "Blocking and deadlocks — " + label,
      description: "Contention trends, blocking chains and deadlocks on " + label + ".",
      definition: {
        panels: [
          {
            /* #5644 W16: a Custom View panel has no collector tag, and get_blocking_trend falls back from blocked process
               reports to the blocked sessions of each DMV snapshot, so the title, legend and axis caption are true for both. */
            title: "Blocking trend (reports or blocked sessions)",
            read: "get_blocking_trend",
            params: { server, hours: 24 },
            viz: "line",
            rowsKey: "trend",
            xKey: "time",
            emptyText: "No blocked process reports were recorded in this window.",
            series: [{ key: "count", label: "Reports or blocked sessions" }],
            format: "int",
            unit: "reports or blocked sessions",
          },
          {
            title: "Deadlocks",
            read: "get_deadlock_trend",
            params: { server, hours: 24 },
            viz: "line",
            ...READ_FIELDS.get_deadlock_trend.line,
          },
          {
            title: "Blocking",
            read: "get_blocking",
            params: { server, hours: 24, limit: 30 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_blocking.table,
          },
          {
            title: "Deadlocks",
            read: "get_deadlocks",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            rowsKey: "deadlocks",
            emptyText: "No deadlocks in this window.",
            columns: [
              { key: "deadlock_time", label: "Deadlock Time", format: "time" },
              { key: "victim_sql_text", label: "Victim SQL", wrap: true },
              { key: "process_summary", label: "Processes", wrap: true },
            ],
          },
        ],
      },
    }),
  },

  {
    key: "memory-pressure",
    engine: "sqlserver",
    label: "Memory pressure",
    description: "Target and total memory, clerks, grants and plan cache size.",
    make: (server, label = server) => ({
      name: "Memory pressure — " + label,
      description: "Memory split, clerks, grants and plan-cache bloat on " + label + ".",
      definition: {
        panels: [
          {
            title: "Memory",
            read: "get_memory_stats",
            params: { server },
            viz: "stat",
            span: 2,
            stats: [
              /* On an Azure SQL Database (engine_edition 5) the memory figures are the database's memory limit and the room left
                 under it, so those tiles are captioned that way; panels.js reads `hideWhen` and `showWhen`. The condition is written
                 out in each tile because this file is a literal that the template tests read without running it. */
              { key: "total_physical_memory_mb", label: "Physical", format: "mb", hideWhen: { key: "engine_edition", equals: 5 } },
              { key: "total_physical_memory_mb", label: "Memory limit", format: "mb", showWhen: { key: "engine_edition", equals: 5 } },
              { key: "available_physical_memory_mb", label: "Available", format: "mbfit", hideWhen: { key: "engine_edition", equals: 5 } },
              { key: "available_physical_memory_mb", label: "Available under limit", format: "mbfit", showWhen: { key: "engine_edition", equals: 5 } },
              { key: "memory_utilization_pct", label: "Utilization", format: "pct" },
              { key: "total_server_memory_mb", label: "Total server", format: "mb" },
              { key: "target_server_memory_mb", label: "Target server", format: "mb" },
              { key: "buffer_pool_mb", label: "Buffer pool", format: "mb" },
              { key: "plan_cache_mb", label: "Plan cache", format: "mb" },
              { key: "system_memory_state", label: "System state", format: "text", small: true, wrap: true, nullKey: "system_memory_state_note" },
            ],
          },
          {
            title: "Memory Trend",
            read: "get_memory_trend",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            rowsKey: "trend",
            xKey: "time",
            format: "mb",
            emptyText: "No memory samples in this window.",
            series: [
              { key: "total_server_memory_mb", label: "Total Server" },
              { key: "target_server_memory_mb", label: "Target" },
              { key: "buffer_pool_mb", label: "Buffer Pool" },
              { key: "plan_cache_mb", label: "Plan Cache" },
            ],
          },
          {
            title: "Memory Clerks",
            read: "get_memory_clerks",
            params: { server },
            viz: "table",
            rowsKey: "clerks",
            emptyText: "No memory clerks in the latest snapshot. The clerk collector may not have run yet.",
            columns: [
              { key: "clerk_type", label: "Clerk" },
              { key: "memory_mb", label: "Memory", format: "mbfit" },
            ],
          },
          {
            title: "Memory Grants",
            read: "get_memory_grants",
            params: { server, hours: 24 },
            viz: "line",
            rowsKey: "grants",
            xKey: "collection_time",
            format: "mb",
            emptyText: "No memory grant samples in this window.",
            series: [
              { key: "granted_memory_mb", label: "Granted" },
              { key: "used_memory_mb", label: "Used" },
              { key: "available_memory_mb", label: "Available" },
            ],
          },
          {
            title: "Plan Cache",
            read: "get_plan_cache_bloat",
            params: { server, hours: 24 },
            viz: "stat",
            span: 2,
            stats: [
              { key: "summary.bloat_level", label: "Bloat", format: "text", small: true },
              { key: "summary.total_plans", label: "Plans", format: "int" },
              { key: "summary.single_use_plans", label: "Single-use", format: "int" },
              { key: "summary.single_use_percent", label: "Single-use %", format: "num1" },
              { key: "summary.compiled_single_use_percent", label: "Compiled single-use %", format: "num1" },
              { key: "summary.total_size_mb", label: "Cache size", format: "mb" },
              { key: "summary.wasted_percent", label: "Wasted %", format: "num1" },
            ],
          },
        ],
      },
    }),
  },

  {
    key: "configuration-review",
    engine: "sqlserver",
    label: "Configuration review",
    description: "Server and database settings, audit results, trace flags and recent changes.",
    make: (server, label = server) => ({
      name: "Configuration review — " + label,
      description: "Audit findings, server and database configuration, trace flags and recent changes on " + label + ".",
      definition: {
        panels: [
          {
            title: "Configuration Audit",
            read: "audit_config",
            params: { server },
            viz: "table",
            span: 2,
            rowsKey: "recommendations",
            emptyText: "The audit found nothing to flag.",
            columns: [
              { key: "setting", label: "Setting" },
              { key: "status", label: "Status", format: "status", statusSev: true },
              { key: "current_value", label: "Current" },
              { key: "suggested_value", label: "Suggested" },
              { key: "recommendation", label: "Why", wrap: true },
            ],
          },
          {
            title: "Server Configuration",
            read: "get_server_config",
            params: { server },
            viz: "table",
            span: 2,
            rowsKey: "settings",
            emptyText: "No sp_configure snapshot yet.",
            columns: [
              { key: "name", label: "Setting" },
              { key: "value_configured", label: "Configured" },
              { key: "value_in_use", label: "In use" },
              { key: "values_match", label: "Match", format: "bool" },
              { key: "is_advanced", label: "Advanced", format: "bool" },
            ],
          },
          {
            title: "Database Configuration",
            read: "get_database_config",
            params: { server },
            viz: "table",
            span: 2,
            rowsKey: "databases",
            emptyText: "No database configuration snapshot yet.",
            columns: [
              { key: "database_name", label: "Database" },
              { key: "state", label: "State" },
              { key: "compatibility_level", label: "Compat", format: "int" },
              { key: "recovery_model", label: "Recovery" },
              { key: "rcsi", label: "RCSI", format: "bool" },
              { key: "auto_shrink", label: "Auto shrink", format: "bool" },
              { key: "query_store", label: "Query Store" },
              { key: "page_verify", label: "Page verify" },
            ],
          },
          {
            title: "Trace Flags",
            read: "get_trace_flags",
            params: { server },
            viz: "table",
            rowsKey: "trace_flags",
            emptyText: "No trace flags are enabled on this server.",
            columns: [
              { key: "trace_flag", label: "Flag", format: "id" },
              { key: "enabled", label: "Enabled", format: "bool" },
              { key: "is_global", label: "Global", format: "bool" },
            ],
          },
          {
            title: "Server Configuration Changes",
            read: "get_server_config_changes",
            params: { server, hours: 168 },
            viz: "table",
            span: 2,
            rowsKey: "changes",
            emptyText: "No server configuration changed in the last week.",
            columns: [
              { key: "change_time", label: "First seen", format: "time" },
              { key: "configuration_name", label: "Setting" },
              { key: "old_value_configured", label: "Old" },
              { key: "new_value_configured", label: "New" },
            ],
          },
        ],
      },
    }),
  },

  {
    key: "pg-server-health",
    engine: "postgres",
    label: "Server health at a glance",
    description: "Transactions, CPU, waits and collection health.",
    make: (server, label = server) => ({
      name: "Server health at a glance — " + label,
      description: "Transactions, CPU, waits and collection health for " + label + ".",
      definition: {
        panels: [
          {
            title: "Transactions per Second",
            read: "get_pg_server_trend",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            rowsKey: "points",
            xKey: "collection_time",
            format: "num1",
            unit: "tx/sec",
            emptyText: "No transaction samples in this window. A rate needs two collections.",
            series: [
              { key: "transactions_per_second", label: "Transactions" },
            ],
          },
          {
            title: "Instance CPU",
            read: "get_pg_cpu_utilization",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            ...READ_FIELDS.get_pg_cpu_utilization.line,
            /* Only a cloud provider reports this figure, so a self-hosted server draws no panel. */
            hideWhenNotCollected: true,
            hideEmptySeries: true,
          },
          {
            title: "Wait Stats",
            read: "get_pg_wait_stats",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_wait_stats.table,
            /* Only Aurora has these counters. The sampled waits below answer for every PostgreSQL server. */
            hideWhenNotCollected: true,
          },
          {
            title: "Sampled Waits",
            read: "get_pg_wait_sampling",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            rowsKey: "waits",
            emptyText: "No sampled waits in this window.",
            /* Aurora answers in session seconds and the samplers in sample counts, so each figure is a column only where it has a value. */
            columns: [
              { key: "event_type", label: "Type" },
              { key: "wait_event", label: "Event" },
              { key: "samples", label: "Samples", format: "int", hideWhenEmpty: true },
              { key: "estimated_wait_ms", label: "Est. Wait", format: "ms", hideWhenEmpty: true },
              { key: "pct_of_samples", label: "% of Samples", format: "num1", hideWhenEmpty: true },
              { key: "session_seconds", label: "Session Seconds", format: "num1", hideWhenEmpty: true },
              { key: "pct_of_load", label: "% of Load", format: "num1", hideWhenEmpty: true },
              { key: "query_text", label: "Query", wrap: true, hideWhenEmpty: true },
              { key: "statement", label: "Query", wrap: true, hideWhenEmpty: true },
            ],
          },
          {
            title: "Collection Health",
            read: "get_collection_health",
            params: { server },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_collection_health.table,
          },
        ],
      },
    }),
  },

  {
    key: "pg-query-load",
    engine: "postgres",
    label: "Query load",
    description: "Wait load, top queries and top functions.",
    make: (server, label = server) => ({
      name: "Query load — " + label,
      description: "Wait load, top queries and top functions on " + label + ".",
      definition: {
        panels: [
          {
            title: "Wait Load",
            read: "get_pg_wait_load_trend",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            rowsKey: "points",
            xKey: "collection_time",
            format: "num2",
            unit: "ms/sec",
            emptyText: "No wait load in this window. A rate needs two collections.",
            series: [
              { key: "total_wait_ms_per_second", label: "Wait ms/sec" },
            ],
          },
          {
            title: "Top Queries",
            read: "get_pg_top_queries",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_top_queries.table,
          },
          {
            title: "Top Functions",
            read: "get_pg_top_functions",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_top_functions.table,
          },
        ],
      },
    }),
  },

  {
    key: "pg-blocking-and-deadlocks",
    engine: "postgres",
    label: "Blocking and deadlocks",
    description: "Sessions, blocking chains and deadlocks.",
    make: (server, label = server) => ({
      name: "Blocking and deadlocks — " + label,
      description: "Sessions, blocking chains and deadlocks on " + label + ".",
      definition: {
        panels: [
          {
            title: "Sessions",
            read: "get_pg_session_states",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_session_states.table,
          },
          {
            title: "Blocking",
            read: "get_pg_blocking",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_blocking.table,
          },
          {
            title: "Deadlocks",
            read: "get_pg_deadlocks",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_deadlocks.table,
          },
        ],
      },
    }),
  },

  {
    key: "pg-vacuum",
    engine: "postgres",
    label: "Vacuum and transaction IDs",
    description: "Tables due for vacuum, wraparound risk, xmin holders and running workers.",
    make: (server, label = server) => ({
      name: "Vacuum and transaction IDs — " + label,
      description: "Autovacuum health, wraparound risk, xmin holders and running workers on " + label + ".",
      definition: {
        panels: [
          {
            title: "Autovacuum Health",
            read: "get_pg_autovacuum_health",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_autovacuum_health.table,
          },
          {
            title: "Wraparound Risk",
            read: "get_pg_wraparound_risk",
            params: { server, hours: 24 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_wraparound_risk.table,
          },
          {
            title: "xmin Horizon",
            read: "get_pg_xmin_horizon",
            params: { server, hours: 24 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_xmin_horizon.table,
          },
          {
            title: "Autovacuum Workers",
            read: "get_pg_autovacuum_workers",
            params: { server, hours: 24 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_autovacuum_workers.table,
          },
        ],
      },
    }),
  },

  {
    key: "pg-storage-and-replication",
    engine: "postgres",
    label: "Storage and replication",
    description: "Disk use, capacity forecast, checkpoints, replication slots and replicas.",
    make: (server, label = server) => ({
      name: "Storage and replication — " + label,
      description: "Disk use, capacity forecast, checkpoints, replication slots and replicas for " + label + ".",
      definition: {
        panels: [
          {
            title: "Disk Usage",
            read: "get_pg_disk_usage",
            params: { server, hours: 24 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_disk_usage.table,
            /* Aurora has no local disk to read. */
            hideWhenNotCollected: true,
          },
          {
            title: "Capacity Forecast",
            read: "get_pg_capacity_forecast",
            params: { server },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_capacity_forecast.table,
          },
          {
            title: "Checkpoints",
            read: "get_pg_checkpoint_trend",
            params: { server, hours: 24 },
            viz: "line",
            span: 2,
            rowsKey: "points",
            xKey: "collection_time",
            format: "int",
            unit: "checkpoints",
            emptyText: "No checkpoint samples in this window. A count needs two collections.",
            series: [
              { key: "checkpoints_timed", label: "Timed" },
              { key: "checkpoints_requested", label: "Requested" },
              { key: "restartpoints", label: "Restart points" },
            ],
            hideEmptySeries: true,
          },
          {
            title: "Replication Slots",
            read: "get_pg_replication_slots",
            params: { server, hours: 24 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_replication_slots.table,
          },
          {
            title: "Replicas",
            read: "get_pg_replication_stats",
            params: { server, hours: 24, limit: 20 },
            viz: "table",
            span: 2,
            ...READ_FIELDS.get_pg_replication_stats.table,
          },
        ],
      },
    }),
  },
];

/** A template by key, or null. */
export function findTemplate(key) {
  return DASHBOARD_TEMPLATES.find((t) => t.key === key) || null;
}
