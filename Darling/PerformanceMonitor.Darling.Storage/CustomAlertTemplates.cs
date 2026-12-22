/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One starter custom-alert-rule template (#3285, #3282 Q2): a curated {metric + predicate + hysteresis} an operator can browse
/// (<c>list_custom_alert_templates</c>) and create a rule from (<c>create_custom_alert_rule</c>). <see cref="DefinitionJson"/> is a
/// <see cref="CustomAlertRuleDefinition"/> body that the drift-guard re-validates against the live catalog on every build, so a measure
/// that drifts out of the catalog fails the build.</summary>
public sealed record CustomAlertTemplate(string Key, string Name, string Description, string DefinitionJson);

/// <summary>
/// The starter custom-alert templates (#3282): templates over new hardcoded evaluators, so the set generalizes to signals nobody has
/// named yet. Each maps to a real <see cref="MeasureCatalog"/> measure with a conservative starter threshold and hysteresis the operator
/// tunes. Scope defaults to all servers.
/// <para>Thresholds sit where a value is unambiguous trouble on most fleets (a 30s+ block, a 40%+ signal wait). A "stays high" template
/// has an evaluation interval longer than its window, so no capture is read by two checks and its 3 breaching checks come from 3 separate
/// captures. The blocking and long-running query templates catch one event and page on it.</para>
/// <para>No PostgreSQL "storage growth" template: the catalog has no database-size gauge for PostgreSQL (<c>pg_database_stats</c> holds
/// counters), so there is nothing to threshold on. The replication-slot-WAL-retention template covers the disk-fill risk, and SQL Server
/// storage has the built-in low-disk and file-growth alerts.</para>
/// </summary>
public static class CustomAlertTemplates
{
    /// <summary>The curated set. Ordered PostgreSQL-first (the signals #3282 flagged as unalerted), then the
    /// obvious SQL Server ones.</summary>
    public static readonly IReadOnlyList<CustomAlertTemplate> All = new[]
    {
        /* ── PostgreSQL (the #3282 collected-but-unalerted signals) ── */

        new CustomAlertTemplate(
            "pg-autovacuum-dead-tuples",
            "PostgreSQL: dead tuples piling up",
            "Fires when a table's estimated dead-tuple count stays high, the tell that autovacuum is falling "
            + "behind the write rate (bloat and plan drift follow). Table statistics are collected hourly, so it checks "
            + "every 61 minutes and pages after three checks in a row, about two hours. Starter: warn at 1,000,000 dead "
            + "tuples, critical at 10,000,000: table-grain, so each check reads the worst table. Tune to your "
            + "largest hot table. A small database should lower both.",
            "{\"metric\":{\"source\":\"pg_autovacuum_stats\",\"measure\":\"pg_av_dead_tuples\",\"aggregate\":\"max\",\"unit\":\"count\",\"hours\":1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000000,\"criticalThreshold\":10000000}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":3660}"),

        new CustomAlertTemplate(
            "pg-replication-lag",
            "PostgreSQL: replica replay lag high",
            "Fires when a standby's replay lag stays high: the replica is falling behind the primary, so a "
            + "failover would lose more, and read replicas serve staler data. It checks the last 6 minutes every 7 "
            + "minutes and pages after three checks in a row, so one high capture does not page. Starter: warn at 30s "
            + "of replay lag, critical at 5 minutes. Lower it if your RPO is tight.",
            "{\"metric\":{\"source\":\"pg_replication_stats\",\"measure\":\"pg_repl_replay_lag_ms\",\"aggregate\":\"max\",\"unit\":\"ms\",\"hours\":0.1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":30000,\"criticalThreshold\":300000}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":420}"),

        new CustomAlertTemplate(
            "pg-connection-saturation",
            "PostgreSQL: connection count high",
            "Fires when the connected backend count stays high: approaching max_connections means new connections "
            + "start failing. It adds up the backends connected to every database at each capture, so it reads on "
            + "every capture, not only when a session holds an old transaction. It takes the lowest count of the last "
            + "6 minutes every 7 minutes and pages after three checks in a row, so a short burst does not page. "
            + "Starter: warn at 200 backends, critical at 500 (absolute, since the catalog does not carry "
            + "max_connections). Set both to a fraction of your configured max_connections.",
            "{\"metric\":{\"source\":\"pg_database_stats\",\"measure\":\"pg_db_connected_backends\",\"aggregate\":\"min\",\"unit\":\"count\",\"hours\":0.1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":200,\"criticalThreshold\":500}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":420}"),

        new CustomAlertTemplate(
            "pg-table-bloat",
            "PostgreSQL: table bloat high",
            "Fires when a table's estimated bloat percentage stays high: wasted space and slower scans that a "
            + "VACUUM FULL / pg_repack would reclaim. Starter: warn at 40% bloat, critical at 70%. Bloat is "
            + "collected hourly, so it checks every 61 minutes and pages after three checks in a row, about two hours.",
            "{\"metric\":{\"source\":\"pg_table_bloat_stats\",\"measure\":\"pg_tbl_bloat_pct\",\"aggregate\":\"max\",\"unit\":\"percent\",\"hours\":1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":40,\"criticalThreshold\":70}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":3660}"),

        new CustomAlertTemplate(
            "pg-replication-slot-wal",
            "PostgreSQL: replication slot retaining WAL",
            "Fires when a replication slot's retained WAL stays large: a disconnected or slow consumer holds "
            + "WAL that cannot be recycled, and the disk fills for the WHOLE instance. This is the storage risk "
            + "this alert guards (PostgreSQL has no database-size gauge to threshold directly). It checks the last 6 "
            + "minutes every 7 minutes and pages after three checks in a row. Starter: warn at ~10 GB "
            + "retained, critical at ~50 GB. Set below your free disk headroom.",
            "{\"metric\":{\"source\":\"pg_replication_slot_stats\",\"measure\":\"pg_slot_retained_wal_bytes\",\"aggregate\":\"max\",\"unit\":\"mb\",\"hours\":0.1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":10240,\"criticalThreshold\":51200}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":420}"),

        /* ── SQL Server (the obvious ones) ── */

        new CustomAlertTemplate(
            "sqlserver-signal-wait-pct",
            "SQL Server: high signal wait %",
            "Fires when signal wait % stays high: threads are ready but waiting for a scheduler, the classic "
            + "sign of CPU pressure / scheduler contention. It reads the last 6 minutes of waits every 7 minutes and "
            + "pages after three checks in a row, so one bad capture does not page. Starter: warn at 25%, critical at "
            + "40% (the widely-used rule-of-thumb bars).",
            "{\"metric\":{\"source\":\"wait_stats\",\"ratio\":\"signal_wait_pct\",\"unit\":\"percent\",\"hours\":0.1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":420}"),

        new CustomAlertTemplate(
            "sqlserver-sustained-blocking",
            "SQL Server: sustained blocking",
            "Fires when the longest blocked-process report in the window crosses a duration bar: a session was "
            + "blocked that long, not just momentary contention. Starter: warn at 30s blocked, critical at 2 "
            + "minutes. Fires after 2 breaching evaluations (blocking is more urgent than the slow-moving "
            + "signals). This rule catches one event: a single report over the bar is enough to page. "
            + "Requires the blocked-process report threshold to be configured on the instance. "
            + "On an Azure SQL Database master target it sees every database's blocking, so filter "
            + "database_name or scope it by tag.",
            "{\"metric\":{\"source\":\"blocked_process_reports\",\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"max\",\"unit\":\"ms\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":30000,\"criticalThreshold\":120000}," +
            "\"hysteresis\":{\"breachSamples\":2,\"clearSamples\":2}}"),

        new CustomAlertTemplate(
            "sqlserver-long-running-query",
            "SQL Server: long-running query",
            "Fires when one execution of a query runs long: the peak duration Query Store recorded for any query in "
            + "the last 15 minutes. This rule catches one event, so a single slow execution pages. It needs Query Store "
            + "turned on in the monitored database. Starter: warn at 5 minutes, critical at 30 minutes. Tune to your "
            + "longest normal query.",
            "{\"metric\":{\"source\":\"query_store_stats\",\"measure\":\"qs_max_duration_us\",\"aggregate\":\"max\",\"unit\":\"ms\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":300000,\"criticalThreshold\":1800000}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}}"),

        new CustomAlertTemplate(
            "sqlserver-tempdb-pressure",
            "SQL Server: tempdb space growth",
            "Fires when total tempdb reserved space stays high: spills, version store, or a runaway object "
            + "eating tempdb, which can stall the whole instance if it runs out. It takes the lowest reading of the "
            + "last 6 minutes every 7 minutes and pages after three checks in a row, so a short spike does not page. "
            + "Starter: warn at ~50 GB reserved, critical at ~100 GB (absolute). Set both relative to your tempdb "
            + "file sizes.",
            "{\"metric\":{\"source\":\"tempdb_stats\",\"measure\":\"tempdb_total_reserved_mb\",\"aggregate\":\"min\",\"unit\":\"mb\",\"hours\":0.1}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":51200,\"criticalThreshold\":102400}," +
            "\"hysteresis\":{\"breachSamples\":3,\"clearSamples\":2}," +
            "\"evaluationIntervalSeconds\":420}"),
    };
}
