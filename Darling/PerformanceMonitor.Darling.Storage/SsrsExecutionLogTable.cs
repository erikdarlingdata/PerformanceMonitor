/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V361 (#1119): <c>collect.ssrs_execution_log</c>, one row per report server execution, written by <see cref="SsrsExecutionLogCollector"/>,
/// and the Report Failure alert's two settings on <c>config.config_alert_settings</c>.
///
/// <para><b>The table</b> is generated from the definition's payload columns by <see cref="PgSchemaGenerator"/>, so a store upgraded by this
/// rung and a fresh store (V1 creates every catalog table) share one column order. <c>CREATE TABLE IF NOT EXISTS</c> makes it a no-op on a
/// fresh store. It is a plain table on every store (<see cref="SsrsExecutionLogCollector.StaysPlainTable"/>), so the hypertable grid does not
/// move. The retention purge is a time-sliced DELETE through the <c>(server_id, collection_time)</c> index.</para>
///
/// <para><b>Two more indexes serve the two reads that run every pass.</b> The alert's read takes the failed executions of one server after a
/// collection time (<see cref="FailedIndexName"/>, <c>(server_id, collection_time) WHERE status &lt;&gt; 'rsSuccess'</c>), so a server whose
/// executions nearly all succeed reads only the failures instead of every row of the lookback. The collector's watermark read takes the newest
/// <c>time_end</c> of one catalog of one server, bounded to the last 6 hours, then the last 7 days, then not at all
/// (<see cref="CatalogEndIndexName"/>, <c>(server_id, database_name, time_end) INCLUDE (collection_time)</c>), so a catalog that stored nothing
/// in a week ends in the index's catalog prefix and not in the server's 90 days of rows. Both are built on the empty table of a store this rung
/// creates and on a store whose V1 created the table, where it holds no rows either (the collector is off by default).</para>
///
/// <para><b>The settings</b>: the switch <c>report_failure_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>, so an existing store keeps the
/// alert off, like the other alerts that can fire on upgrade) and the lookback <c>report_failure_lookback_minutes</c> (default 60). Catalog-only
/// adds, idempotent, no backfill (the DEFAULTs fill the singleton row). The switch is the viewer probe's sentinel.</para>
///
/// <para><b>Rolling back.</b> A new table, two indexes and two new columns. An older build never reads or writes them and has no Report Failure
/// alert, so rolling back past this rung loses the alert and nothing else, and needs no README line beyond the one in docs/darling/admin.md.</para>
/// </summary>
public static class SsrsExecutionLogTable
{
    /// <summary>The rung that creates the table and the settings.</summary>
    public const int Version = 361;

    /// <summary>The switch column, and the viewer probe's sentinel.</summary>
    public const string EnabledColumn = "report_failure_enabled";

    /// <summary>The partial index the alert's failed-execution read goes through.</summary>
    public const string FailedIndexName = "idx_ssrs_execution_log_failed";

    /// <summary>The index the collector's per-catalog watermark read goes through.</summary>
    public const string CatalogEndIndexName = "idx_ssrs_execution_log_catalog_end";

    /// <summary>The table and its three indexes, resolved in <c>collect</c> through the migration's search path, then the settings.</summary>
    public static readonly string MigrationSql =
        "/* V361: ssrs_execution_log collector and the Report Failure alert's settings (#1119). The table is generated from the collector definition. */\n"
        + PgSchemaGenerator.CreateTable(SsrsExecutionLogCollector.Instance) + "\n"
        + (PgSchemaGenerator.CreateIndex(SsrsExecutionLogCollector.Instance) ?? string.Empty) + "\n"
        + $"CREATE INDEX IF NOT EXISTS {FailedIndexName} ON ssrs_execution_log (server_id, collection_time) WHERE status <> '{SsrsExecutionLogCollector.SuccessStatus}';\n"
        + $"CREATE INDEX IF NOT EXISTS {CatalogEndIndexName} ON ssrs_execution_log (server_id, database_name, time_end) INCLUDE (collection_time);\n"
        + """
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS report_failure_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS report_failure_lookback_minutes integer NOT NULL DEFAULT 60;
""";
}
