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
/// #6794: when the tag roll-up's plan-cache and procedures sections read the hourly io rollup for a window still inside raw
/// retention. The service's <c>get_resource_use_by_tag</c> routing and the Viewer's "Resource use by tag" view both call
/// <see cref="ReadsHourlyInsideRaw"/>, so the two cannot drift apart (#3684).
/// </summary>
public static class QueryTagFleetRoute
{
    /// <summary>
    /// The least share of the asked window the hourly rollup must serve before it may replace raw inside raw
    /// retention. The rollup loses up to about three hours at its edges (it materializes to <c>now - 1 hour</c>,
    /// hourly, and an unaligned start drops up to one more hour). Short windows lose mostly their newest rows, and
    /// raw is cheap there.
    /// </summary>
    public const double MinimumServedShare = 0.75;

    /// <summary>
    /// True when a read takes the hourly io rollup although raw still holds the window. It needs more than one server
    /// (one server's raw read is cheap and exact), a materialization ceiling (<paramref name="ceiling"/>, null:
    /// nothing materialized), a served span (<see cref="HourlyWindowEdges.ServedSpan"/>) of at least
    /// <see cref="MinimumServedShare"/> of the window, and <paramref name="ioFloor"/> (null: rollup empty) at or before
    /// the window start. Both callers pass the floor, so they make one decision: a floor inside the window keeps raw,
    /// though the service's route table would answer <c>Io</c>.
    /// </summary>
    public static bool ReadsHourlyInsideRaw(
        int serverCount, DateTime windowStart, DateTime windowEnd, DateTime? ceiling, DateTime? ioFloor)
    {
        if (serverCount < 2 || ceiling is null || ioFloor is not DateTime floor || floor > windowStart || windowEnd <= windowStart)
        {
            return false;
        }

        var (servedStart, servedEnd) = HourlyWindowEdges.ServedSpan(windowStart, null, windowEnd, ceiling);
        var end = servedEnd is DateTime e && e < windowEnd ? e : windowEnd;
        var served = end - servedStart;
        return served > TimeSpan.Zero && served.Ticks >= MinimumServedShare * (windowEnd - windowStart).Ticks;
    }
}
