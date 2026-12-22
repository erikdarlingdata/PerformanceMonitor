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
/// The partition-column floor carried beside an event-timestamp window (#3895): <c>blocked_process_reports</c>,
/// <c>dmv_blocking_snapshots</c> and <c>deadlocks</c> are hypertables on <c>collection_time</c>, so bounding only
/// <c>event_time</c> or <c>deadlock_time</c> opens every chunk.
/// <para>It drops no qualifying row: <c>collection_time</c> is at or after the event stamp except for clock skew, which
/// <see cref="SkewAllowance"/> (one day) covers.</para>
/// <para>No upper bound on <c>collection_time</c>: an event collected late, such as catch-up after an outage, would be lost.</para>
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
