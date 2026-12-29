/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13613: when the stored top query lists are due (<see cref="QueryStatsTopLists.IsDue"/>), with a clock.</summary>
public sealed class QueryStatsTopListsDueTests
{
    [Theory]
    [InlineData(10, "05:20", false)] // right after the build
    [InlineData(10, "06:28", false)]
    [InlineData(10, "06:29", true)]  // the io hourly holds hour 5
    [InlineData(10, "07:14", false)]
    [InlineData(10, "07:15", true)]  // two hours behind, at any minute
    [InlineData(11, "01:33", false)]
    [InlineData(11, "01:34", true)]  // the 10th is finished and has no list
    [InlineData(12, "01:48", false)]
    [InlineData(12, "01:49", true)]  // the 11th's list is from before the refresh
    public void TheListsAreDue_WhenAnHourOrADayIsMissing_OrTheDailyRefreshHasRunSince(int day, string time, bool due)
    {
        static DateTime At(int d, int hour, int minute = 0) => new(2026, 3, d, hour, minute, 0, DateTimeKind.Utc);
        var now = At(day, 0) + TimeSpan.Parse(time, System.Globalization.CultureInfo.InvariantCulture);
        List<QueryStatsTopLists.StoredList> stored = day switch
        {
            10 => [new(true, At(10, 0), At(10, 5), At(10, 5, 20)), new(false, At(9, 0), At(10, 0), At(10, 2))],
            11 => [new(true, At(10, 0), At(11, 1), At(11, 1, 29)), new(false, At(9, 0), At(10, 0), At(10, 2))],
            _ => [new(true, At(12, 0), At(12, 1), At(12, 1, 40)), new(false, At(11, 0), At(12, 0), At(12, 1, 40))],
        };

        Assert.Equal(due, QueryStatsTopLists.IsDue(stored, now));
    }
}
