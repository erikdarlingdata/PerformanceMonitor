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
/// V363 (#1119): <c>collect.ssrs_execution_log</c>, one row per report server execution, written by
/// <see cref="SsrsExecutionLogCollector"/>, and the Report Failure alert's two settings on <c>config.config_alert_settings</c>.
///
/// <para>The table is generated from the payload columns by <see cref="PgSchemaGenerator"/>, so an upgraded store and a fresh one
/// share a column order. A plain table on every store (<see cref="SsrsExecutionLogCollector.StaysPlainTable"/>), purged by a
/// time-sliced DELETE through the <c>(server_id, collection_time)</c> index.</para>
///
/// <para>Two more indexes serve the reads that run every pass. The alert's read takes one server's failed executions after a
/// collection time (<see cref="FailedIndexName"/>, <c>(server_id, collection_time) WHERE status &lt;&gt; 'rsSuccess'</c>), so a
/// mostly succeeding server reads only the failures. The collector's watermark read takes the newest <c>time_end</c> of one
/// catalog of one server, bounded to 6 hours, then 7 days, then not at all (<see cref="CatalogEndIndexName"/>,
/// <c>(server_id, database_name, time_end) INCLUDE (collection_time)</c>), so a catalog that stored nothing in a week ends in the
/// index's catalog prefix, not in 90 days of the server's rows. Both are built on an empty table (the collector is off by default).</para>
///
/// <para>The settings: <c>report_failure_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>, so an existing store keeps the alert
/// off) and the lookback <c>report_failure_lookback_minutes</c> (default 60). Catalog-only, idempotent, no backfill. The switch is the
/// viewer probe's sentinel.</para>
///
/// <para>Rolling back past this rung loses the Report Failure alert and nothing else. An older build never reads these objects.
/// docs/darling/admin.md carries the README line.</para>
/// </summary>
public static class SsrsExecutionLogTable
{
    /// <summary>The rung that creates the table and the settings.</summary>
    public const int Version = 363;

    /// <summary>The switch column, and the viewer probe's sentinel.</summary>
    public const string EnabledColumn = "report_failure_enabled";

    /// <summary>The partial index the alert's failed-execution read goes through.</summary>
    public const string FailedIndexName = "idx_ssrs_execution_log_failed";

    /// <summary>The index the collector's per-catalog watermark read goes through.</summary>
    public const string CatalogEndIndexName = "idx_ssrs_execution_log_catalog_end";

    /// <summary>The table and its three indexes, resolved in <c>collect</c> through the migration's search path, then the settings.</summary>
    public static readonly string MigrationSql =
        "/* V363: ssrs_execution_log collector and the Report Failure alert's settings (#1119). The table is generated from the collector definition. */\n"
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
