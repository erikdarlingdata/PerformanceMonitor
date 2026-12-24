/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// When the Running Jobs surfaces (Lite and Darling Viewer tabs, the MCP tool and the web page) may still call a
/// stored snapshot "running now". A snapshot older than <see cref="AnomalousJobsResult.MaxSnapshotAge"/> at the
/// effective running_jobs cadence is no evidence of anything current (#1812). The snapshot is written only while a
/// job runs, so after a server goes offline, the msdb login is lost or the collector is switched off, the newest
/// snapshot stays newest forever and a long-ended job reads as running.
/// </summary>
public static class RunningJobsCurrency
{
    /// <summary>
    /// The oldest collection time still counted as current: <see cref="AnomalousJobsResult.MaxSnapshotAge"/>
    /// (three missed cycles at <paramref name="cadenceMinutes"/>, floored at 10 minutes) before <paramref name="nowUtc"/>.
    /// A snapshot AT the cutoff is still current.
    /// </summary>
    public static DateTime Cutoff(DateTime nowUtc, int cadenceMinutes)
        => nowUtc - AnomalousJobsResult.MaxSnapshotAge(cadenceMinutes);

    /// <summary>
    /// The last good collection when it is older than <paramref name="cutoffUtc"/>, otherwise null.
    /// A store with no collection (<paramref name="lastGoodCollectionUtc"/> null) has nothing to call stale.
    /// </summary>
    public static DateTime? NotCurrentSince(DateTime? lastGoodCollectionUtc, DateTime cutoffUtc)
        => lastGoodCollectionUtc is DateTime last && last < cutoffUtc ? last : null;

    /// <summary>
    /// The note shown where the jobs would be when collection is not current. <paramref name="formatTime"/> words the
    /// last good collection's instant like the page's other times (#8307). Without it the note names the UTC instant.
    /// </summary>
    public static string NotCurrentNote(DateTime lastGoodCollectionUtc, Func<DateTime, string>? formatTime = null)
    {
        var when = formatTime is null
            ? string.Create(CultureInfo.InvariantCulture, $"{lastGoodCollectionUtc:yyyy-MM-dd HH:mm} UTC")
            : formatTime(lastGoodCollectionUtc);
        return $"Collection is not current. The last good collection was at {when}, so no running jobs are shown.";
    }
}
