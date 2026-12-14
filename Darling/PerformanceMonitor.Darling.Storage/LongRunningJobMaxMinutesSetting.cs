/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V352 (#10165): <c>config.config_alert_settings.long_running_job_max_minutes</c>, the Long-Running Job alert's absolute limit. A running job
/// whose current run has lasted at least this many minutes fires the alert when it has at least one successful run in the last 30 days, whatever
/// its multiple of its own average. 0 turns the limit off, and 0 is the default, so a store at this rung alerts exactly as it did before until
/// someone sets the limit.
///
/// <para><b>Rolling back.</b> One column with a DEFAULT on the alert settings table. An older build's reads and writes name their own columns, so
/// they never see it and it keeps its value, and a rollback needs no step and no README line.</para>
/// </summary>
public static class LongRunningJobMaxMinutesSetting
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 352;

    /// <summary>The column, and the viewer probe's sentinel.</summary>
    public const string Column = "long_running_job_max_minutes";

    public const string MigrationSql = @"ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_job_max_minutes integer NOT NULL DEFAULT 0;";
}
