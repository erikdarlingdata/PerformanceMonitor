/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>The daily rate of a growth measured between two snapshots (#13890). Every daily rate in Storage Growth and Table &amp; Index Sizes uses it, in both products.</summary>
public static class SnapshotGrowthRate
{
    /// <summary>The shortest span a daily rate is given for. A shorter one would blow a small change up to a day's worth.</summary>
    public static readonly TimeSpan ShortestSpan = TimeSpan.FromHours(12);

    /// <summary><paramref name="growth"/> per day of the time between the two snapshots. Null without a growth or under <see cref="ShortestSpan"/>.</summary>
    public static decimal? PerDay(decimal? growth, DateTime earliestSnapshot, DateTime latestSnapshot)
    {
        var span = latestSnapshot - earliestSnapshot;
        return span < ShortestSpan ? null : growth * TimeSpan.TicksPerDay / span.Ticks;
    }

    /// <summary><see cref="PerDay(decimal?, DateTime, DateTime)"/> for a growth held as a double.</summary>
    public static double? PerDay(double? growth, DateTime earliestSnapshot, DateTime latestSnapshot)
    {
        var span = latestSnapshot - earliestSnapshot;
        return span < ShortestSpan ? null : growth / span.TotalDays;
    }
}
