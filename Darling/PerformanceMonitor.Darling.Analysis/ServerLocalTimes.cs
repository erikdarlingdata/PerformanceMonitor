/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Row conversions for analysis and alert reads of a SQL Server's local wall-clock columns (#4821): Default Trace event time,
/// plan creation time, job start time. Other store timestamps are naive UTC.
/// <para>One SQL offset (newest <c>server_properties.utc_offset_minutes</c>) is an hour off for values before the last DST change.
/// Reads return the raw local column with the newest zone id and offset, and convert here via <see cref="ClockFrom"/>.
/// A server reporting its zone (SQL Server 2022+) follows it, an older one keeps its fixed offset, one with neither is UTC.</para>
/// <para>A read filtering on converted time uses the newest offset in SQL only as a rough first filter, widened by an hour on
/// the side that matters, and tests exactly here.</para>
/// </summary>
internal static class ServerLocalTimes
{
    /// <summary>The clock for a newest snapshot's zone id and offset: the zone where it resolves, else the offset, else UTC.</summary>
    public static ServerClock ClockFrom(string? timeZoneId, int? utcOffsetMinutes) =>
        ServerClock.Resolve(timeZoneId, utcOffsetMinutes);

    /// <summary>
    /// Whether a plan whose <c>creation_time</c> is <paramref name="creationTimeLocal"/> (server wall clock) was compiled at or
    /// before <paramref name="windowStartUtc"/> (naive UTC), the "compiled before the window" test of the parameter-sensitivity
    /// detectors. A plan with no creation time is not.
    /// </summary>
    public static bool CreatedByWindowStart(ServerClock clock, DateTime? creationTimeLocal, DateTime windowStartUtc)
    {
        if (!creationTimeLocal.HasValue)
        {
            return false;
        }

        return clock.ToUtc(creationTimeLocal.Value) <= windowStartUtc;
    }

    /// <summary>
    /// The default trace's sp_configure lines with event times converted to naive UTC through <paramref name="clock"/>, kept when
    /// in (<paramref name="windowStartExclusiveUtc"/>, <paramref name="windowEndInclusiveUtc"/>], the window the SQL pre-filter
    /// only approximates. A row with no event time is outside. Ordered by converted time, stable so lines at one instant keep the
    /// read's order.
    /// </summary>
    public static List<ConfigChangeAttribution.TraceLine> TraceLinesInWindow(
        IEnumerable<(DateTime? EventTimeLocal, string? TextData)> rows,
        ServerClock clock,
        DateTime windowStartExclusiveUtc,
        DateTime windowEndInclusiveUtc)
    {
        var lines = new List<ConfigChangeAttribution.TraceLine>();
        foreach (var (eventTimeLocal, textData) in rows)
        {
            if (eventTimeLocal is not { } local)
            {
                continue;
            }

            var utc = clock.ToUtc(local);
            if (utc > windowStartExclusiveUtc && utc <= windowEndInclusiveUtc)
            {
                lines.Add(new ConfigChangeAttribution.TraceLine(utc, textData));
            }
        }

        return lines.OrderBy(static l => l.EventTimeUtc).ToList();
    }

    /// <summary>
    /// The offset in force at a running job's <paramref name="startTime"/> (server wall clock), carried by
    /// <c>AnomalousJobInfo.UtcOffsetMinutes</c> so <c>StartTimeUtc</c> and the alert's "Started" label are right across a DST change.
    /// No collected offset stays null (shown as unconverted server time). An unknown start (<see cref="DateTime.MinValue"/>)
    /// keeps the snapshot's offset.
    /// </summary>
    public static int? JobStartOffsetMinutes(ServerClock clock, DateTime startTime, int? snapshotOffsetMinutes)
    {
        if (snapshotOffsetMinutes is null || startTime == DateTime.MinValue)
        {
            return snapshotOffsetMinutes;
        }

        return (int)Math.Round((startTime - clock.ToUtc(startTime)).TotalMinutes);
    }
}
