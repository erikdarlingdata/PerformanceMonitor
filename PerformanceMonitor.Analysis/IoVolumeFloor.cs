/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #7417: the I/O volume a SQL Server target's latency card needs behind it before it may fire, since an average of
/// stall over a handful of I/Os is noise. Darling (<c>PgFactCollector</c>, <c>PgAnomalyDetector</c>) and Lite
/// (<c>DuckDbFactCollector</c>, <c>AnomalyDetector</c>) both call these members.
/// <para>The figure counts I/O OPERATIONS (<c>delta_reads</c>, <c>delta_writes</c> over the latency window), not
/// file-stats samples: one sample row can hold one I/O or ten thousand.</para>
/// <para>250 is the PostgreSQL path's floor (<see cref="PgTargetScorer.IoBaselineBucketMinimumReads"/>). It is not
/// scaled: no SQL Server fleet measurement of window I/O counts exists to size another number from.</para>
/// </summary>
public static class IoVolumeFloor
{
    /// <summary>The fewest reads (<c>SUM(delta_reads)</c> over the window) behind an <c>IO_READ_LATENCY_MS</c>
    /// fact or an <c>ANOMALY_READ_LATENCY</c> anomaly. Below it the average is a few I/Os and does not fire.</summary>
    public const long MinimumReads = 250;

    /// <summary>The fewest writes behind an <c>IO_WRITE_LATENCY_MS</c> fact or an <c>ANOMALY_WRITE_LATENCY</c>
    /// anomaly. Counted over the files the write latency is scored on (log files and tempdb), so a busy user data
    /// file's checkpoint writes cannot lend volume to a quiet log. Equal to <see cref="MinimumReads"/>, the PostgreSQL
    /// path's one number.</summary>
    public const long MinimumWrites = 250;

    /// <summary>True when the window holds enough reads for a read latency card to fire.</summary>
    public static bool ReadsClearFloor(double reads) => reads >= MinimumReads;

    /// <summary>True when the window holds enough writes for a write latency card to fire.</summary>
    public static bool WritesClearFloor(double writes) => writes >= MinimumWrites;
}
