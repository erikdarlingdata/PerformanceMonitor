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
/// V363 (#1119): <c>collect.ssrs_execution_log</c> and the Report Failure alert's settings. The table is generated so upgraded
/// and fresh stores share a column order. The indexes serve the alert's failed-rows read and the collector's watermark read.
/// The alert defaults off. Rolling back past this rung loses only that alert.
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
