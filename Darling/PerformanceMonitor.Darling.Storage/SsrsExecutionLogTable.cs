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
/// V358 (#1119): <c>collect.ssrs_execution_log</c>, one row per report server execution, written by <see cref="SsrsExecutionLogCollector"/>,
/// and the Report Failure alert's two settings on <c>config.config_alert_settings</c>.
///
/// <para><b>The table</b> is generated from the definition's payload columns by <see cref="PgSchemaGenerator"/>, so a store upgraded by this
/// rung and a fresh store (V1 creates every catalog table) share one column order. <c>CREATE TABLE IF NOT EXISTS</c> makes it a no-op on a
/// fresh store. It is a plain table on every store (<see cref="SsrsExecutionLogCollector.StaysPlainTable"/>), so the hypertable grid does not
/// move. The retention purge is a time-sliced DELETE through the <c>(server_id, collection_time)</c> index, which is also the index the alert's
/// read and the collector's watermark read go through.</para>
///
/// <para><b>The settings</b>: the switch <c>report_failure_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>, so an existing store keeps the
/// alert off, like the other alerts that can fire on upgrade) and the lookback <c>report_failure_lookback_minutes</c> (default 60). Catalog-only
/// adds, idempotent, no backfill (the DEFAULTs fill the singleton row). The switch is the viewer probe's sentinel.</para>
///
/// <para><b>Rolling back.</b> A new table and two new columns. An older build never reads or writes them and has no Report Failure alert, so
/// rolling back past this rung loses the alert and nothing else, and needs no README line.</para>
/// </summary>
public static class SsrsExecutionLogTable
{
    /// <summary>The rung that creates the table and the settings.</summary>
    public const int Version = 358;

    /// <summary>The switch column, and the viewer probe's sentinel.</summary>
    public const string EnabledColumn = "report_failure_enabled";

    /// <summary>The table and its <c>(server_id, collection_time)</c> index, resolved in <c>collect</c> through the migration's search path, then the settings.</summary>
    public static readonly string MigrationSql =
        "/* V358: ssrs_execution_log collector and the Report Failure alert's settings (#1119). The table is generated from the collector definition. */\n"
        + PgSchemaGenerator.CreateTable(SsrsExecutionLogCollector.Instance) + "\n"
        + (PgSchemaGenerator.CreateIndex(SsrsExecutionLogCollector.Instance) ?? string.Empty) + "\n"
        + """
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS report_failure_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS report_failure_lookback_minutes integer NOT NULL DEFAULT 60;
""";
}
