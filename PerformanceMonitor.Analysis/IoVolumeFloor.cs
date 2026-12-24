/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #7417: the I/O volume a SQL Server latency card needs before it fires, since an average over a few I/Os is noise. Shared by
/// Darling (<c>PgFactCollector</c>, <c>PgAnomalyDetector</c>) and Lite (<c>DuckDbFactCollector</c>, <c>AnomalyDetector</c>).
/// <para>Counts I/O operations (<c>delta_reads</c>, <c>delta_writes</c>), not samples. The floor is the PostgreSQL path's
/// (<see cref="PgTargetScorer.IoBaselineBucketMinimumReads"/>), unscaled for lack of a SQL Server fleet measurement.</para>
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
