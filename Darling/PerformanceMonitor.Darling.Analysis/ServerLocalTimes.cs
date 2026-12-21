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
/// Row conversions for the analysis and alert reads of a SQL Server's local wall-clock columns (#4821): a Default Trace event
/// time, a plan's creation time, a running job's start time. Every other store timestamp is naive UTC, so these are converted to
/// compare with a window.
///
/// <para>One SQL offset (the newest <c>server_properties.utc_offset_minutes</c>) is an hour off for values from before the
/// zone's last daylight saving change. Each read returns the raw local column with the newest snapshot's zone id and offset (one
/// row, one snapshot), builds the <see cref="ServerClock"/> with <see cref="ClockFrom"/> and converts here. A server that
/// reports its zone (SQL Server 2022+) follows it, an older one keeps its fixed offset, one with neither is UTC. The methods are
/// pure so tests reach them without a database.</para>
///
/// <para>A read that filters on the converted time keeps the newest offset in SQL only as a rough first filter widened by an hour
/// on the side that matters, and the exact test happens here.</para>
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
    /// <c>AnomalousJobInfo.UtcOffsetMinutes</c> so <c>StartTimeUtc</c> and the alert's "Started" label are right for a job that
    /// started across a daylight saving change from the newest snapshot. A server with no offset collected stays null (the alert
    /// shows an unconverted server-clock instant). An unknown start (<see cref="DateTime.MinValue"/>, a NULL <c>start_time</c>)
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
