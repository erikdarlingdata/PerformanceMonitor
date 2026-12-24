/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// A running SQL Agent job whose duration exceeds the anomaly threshold (Nx its historical average), used by the
/// long-running-job alert. Shared by Lite and the Dashboard through a global using.
/// </summary>
public class AnomalousJobInfo
{
    public string JobName { get; set; } = "";
    public string JobId { get; set; } = "";
    public long CurrentDurationSeconds { get; set; }
    public long AvgDurationSeconds { get; set; }
    public long P95DurationSeconds { get; set; }
    public decimal? PercentOfAverage { get; set; }

    /// <summary>The instant this row's source data was last collected (UTC), or null when the host does not
    /// have a UTC instant for it (#5642). Feeds the alert's newest-sample age line
    /// (<c>AlertContext.NewestSample</c>). Read from the same <c>MAX(collection_time)</c> the check already
    /// reads; a pre-UTC local stamp is never put here, so null means "no age line", not "unknown age".</summary>
    public DateTime? NewestSampleUtc { get; set; }

    /// <summary>
    /// When the run started, on the MONITORED SERVER's own clock. <c>running_jobs.start_time</c> is
    /// <c>ja.start_execution_date</c>, stored unconverted by <c>RunningJobsCollector</c>.
    /// </summary>
    public DateTime StartTime { get; set; }

    /// <summary>
    /// The monitored server's collected UTC offset in minutes (negative west of UTC), so <see cref="StartTimeUtc"/>
    /// can state <see cref="StartTime"/> in the frame the alert body and <c>alert_time</c> share. Null when the
    /// store holds no offset, which leaves the instant unconvertible rather than assumed.
    /// <para>Carried rather than de-skewed in SQL: <c>COALESCE(utc_offset_minutes, 0)</c> would hand back an unknown
    /// offset as UTC, and a notification has no neighbouring column to catch that.</para>
    /// </summary>
    public int? UtcOffsetMinutes { get; set; }

    /// <summary>
    /// <see cref="StartTime"/> in naive UTC, or null when <see cref="UtcOffsetMinutes"/> is absent.
    /// </summary>
    public DateTime? StartTimeUtc => AlertTimestamp.ToUtc(StartTime, UtcOffsetMinutes);
}

/// <summary>
/// The anomalous-jobs read with its evidence quality attached (#1812). <paramref name="SnapshotIsFresh"/> is FALSE
/// when the newest running_jobs snapshot is older than the freshness bound or absent: the rows describe what WAS
/// running, so the engine treats the read as no evidence. It neither fires (a historical run would re-alert every
/// cooldown) nor fabricates a "jobs cleared" resolution. <paramref name="Jobs"/> is empty whenever the snapshot is stale.
/// </summary>
public sealed record AnomalousJobsResult(bool SnapshotIsFresh, List<AnomalousJobInfo> Jobs)
{
    /// <summary>The no-evidence result: stale (or absent) snapshot, no rows.</summary>
    public static readonly AnomalousJobsResult Stale = new(false, new List<AnomalousJobInfo>());

    /// <summary>
    /// How old the newest running_jobs snapshot may be and still count as CURRENT: three missed collection cycles at
    /// the server's effective cadence, floored at 10 minutes. Derived from the cadence because the shipped profiles
    /// span 2 to 30 minutes. Adapters fall back to the shared default when a server has no entry.
    /// </summary>
    public static TimeSpan MaxSnapshotAge(int cadenceMinutes)
        => TimeSpan.FromMinutes(Math.Max(cadenceMinutes * 3, 10));
}
