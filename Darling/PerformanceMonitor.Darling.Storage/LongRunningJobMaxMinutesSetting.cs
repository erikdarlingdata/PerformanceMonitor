/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V352 (#10165): <c>config.config_alert_settings.long_running_job_max_minutes</c>, the Long-Running Job alert's absolute limit. A running job with a
/// successful run in the last 30 days fires once its current run reaches this many minutes. 0 (the default) turns the limit off.
///
/// <para><b>Rolling back.</b> One column with a DEFAULT. An older build names its own columns, never sees it, and needs no step and no README line.</para>
/// </summary>
public static class LongRunningJobMaxMinutesSetting
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 352;

    /// <summary>The column, and the viewer probe's sentinel.</summary>
    public const string Column = "long_running_job_max_minutes";

    public const string MigrationSql = @"ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_job_max_minutes integer NOT NULL DEFAULT 0;";
}
