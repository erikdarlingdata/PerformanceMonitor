/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The partition-column floor a read windowed on an event's own timestamp carries beside that window (#3895).
///
/// <para><c>blocked_process_reports</c>, <c>dmv_blocking_snapshots</c> and <c>deadlocks</c> are hypertables partitioned on
/// <c>collection_time</c>. A count bounded only on <c>event_time</c> or <c>deadlock_time</c> gives TimescaleDB nothing to exclude a
/// chunk on, so it opens every retained chunk. On DARLING01 (18 daily chunks) the fleet deadlock count took 10.4 ms to plan and
/// 30.2 ms to run against 4,124 rows, and 0.2 ms and 0.02 ms with this floor.</para>
///
/// <para>It cannot drop a qualifying row: a row is collected after its event, so <c>collection_time</c> is at or after the event
/// stamp except for clock skew between the monitored server and the collector host. Measured: blocked-process reports land 4.8 s to
/// 62 s after their <c>event_time</c>, a DMV blocking snapshot's <c>event_time</c> is its <c>collection_time</c>, and the worst
/// deadlock sat 27 ms after its collection. <see cref="SkewAllowance"/> is one day.</para>
///
/// <para>No upper bound on <c>collection_time</c>: an event collected late, such as the catch-up after an outage, is still inside
/// the window and an upper bound would lose it.</para>
/// </summary>
public static class EventWindowFloor
{
    /// <summary>How far before an event's own timestamp its <c>collection_time</c> may fall and still be read. A clock-skew
    /// tolerance, not the store's chunk width (#4211): a heavy raw hypertable's <c>chunk_time_interval</c> can be narrower than a day
    /// (<see cref="RawChunkIntervalPlanner"/>), but the three tables this floor serves stay at the 24-hour
    /// <see cref="TimescaleSupport.ChunkIntervalDays"/> ceiling, so a day of allowance costs at most one of their chunks.</summary>
    public static readonly TimeSpan SkewAllowance = TimeSpan.FromDays(1);

    /// <summary>The <c>collection_time</c> floor for an event window starting at
    /// <paramref name="eventWindowStartUtc"/>, as naive UTC — the store's timestamp convention, so the bind
    /// compares like with like instead of Npgsql inferring <c>timestamptz</c> from a Kind=Utc value.</summary>
    public static DateTime For(DateTime eventWindowStartUtc) =>
        DateTime.SpecifyKind(eventWindowStartUtc - SkewAllowance, DateTimeKind.Unspecified);
}
