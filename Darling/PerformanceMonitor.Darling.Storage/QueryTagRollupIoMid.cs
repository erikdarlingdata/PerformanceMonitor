/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The whole hours <c>[MidStart, MidEnd)</c> a raw tag roll-up window reads from the io rollup (#11982).</summary>
public sealed record QueryTagIoMid(DateTime MidStart, DateTime MidEnd);

/// <summary>
/// #11982: the whole hours of a window the io rollup answers for <c>get_resource_use_by_tag</c> and the Viewer's tag view, where the route
/// kept raw. The window arithmetic is the top-procedures mid route's (<c>DarlingDataReader.PlanProceduresHourlyMid</c>): raw is
/// <c>($start, $end]</c> on <c>collection_time</c> and a bucket is <c>[hour, hour + 1)</c>, so the first whole hour is the one that starts
/// after the window start (a bucket stamped at the start would hold a collection raw leaves out) and the mid ends at the last whole hour at or
/// before the window end and the rollup's ceiling (the collection at that instant belongs to the raw tail). The edges stay raw.
/// </summary>
public static class QueryTagRollupIoMid
{
    /// <summary>The fewest whole hours worth reading from the rollup. A shorter mid saves little.</summary>
    public static readonly TimeSpan MinMid = TimeSpan.FromHours(2);

    /// <summary>
    /// The mid for the window, or null to read raw alone: the io rollup has no floor or no ceiling, its first bucket is after the mid's start,
    /// or the mid is shorter than <see cref="MinMid"/>. The ceiling is <see cref="RollupCoverage.HourlyEndCeiling"/>, the one the hourly routes bind.
    /// </summary>
    public static QueryTagIoMid? Plan(RollupCoverage coverage, string ioView, DateTime startUtc, DateTime endUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        if (coverage.FloorOf(ioView) is not DateTime floor || coverage.HourlyEndCeiling(ioView, startUtc) is not DateTime ceiling)
        {
            return null;
        }

        var midStart = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);
        var limit = endUtc < ceiling ? endUtc : ceiling;
        var midEnd = new DateTime(limit.Year, limit.Month, limit.Day, limit.Hour, 0, 0, DateTimeKind.Unspecified);
        return floor > midStart || midEnd - midStart < MinMid ? null : new QueryTagIoMid(midStart, midEnd);
    }
}
