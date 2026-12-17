/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11995: Exec Delta compares executions per hour when the baseline and the window differ in length, so a steady query
/// compared Yesterday against Past week reads 0% instead of +600%.
/// </summary>
public sealed class ViewerExecutionDeltaRateTests
{
    private static readonly DateTime End = new(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public void ShorterBaseline_ComparesExecutionsPerHour_AndKeepsRawCounts()
    {
        var item = new QueryStatsComparisonItem
        {
            ExecutionCount = 7000,
            BaselineExecutionCount = 1000,
            WindowHours = 168,
            BaselineWindowHours = 24,
        };

        Assert.Equal(0.0, item.ExecutionDeltaPct!.Value, 6);
        Assert.Equal(7000, item.ExecutionCount);
        Assert.Equal(1000, item.BaselineExecutionCount);
    }

    [Fact]
    public void EqualWindows_KeepTheRawCountDelta()
    {
        var item = new QueryStatsComparisonItem
        {
            ExecutionCount = 300,
            BaselineExecutionCount = 100,
            WindowHours = 24,
            BaselineWindowHours = 24,
        };

        Assert.Equal(200.0, item.ExecutionDeltaPct!.Value, 6);
        Assert.Equal(200.0, new QueryStatsComparisonItem { ExecutionCount = 300, BaselineExecutionCount = 100 }.ExecutionDeltaPct!.Value, 6);
    }

    [Fact]
    public async Task PastWeekAgainstYesterday_ReadsTheRealRangeLengthsIntoTheItems()
    {
        var start = End.AddDays(-7);
        var baseline = ViewerServerTab.ShiftComparisonRange(1, start, End);
        Assert.NotNull(baseline);

        var read = Task.FromResult(new List<QueryStatsComparisonItem>
        {
            new() { ExecutionCount = 7000, BaselineExecutionCount = 1000 },
        });
        var items = await ViewerServerTab.WithWindowLengths(start, End, baseline!.Value, read);

        var item = Assert.Single(items);
        Assert.Equal(168, item.WindowHours, 6);
        Assert.Equal(24, item.BaselineWindowHours, 6);
        Assert.Equal(0.0, item.ExecutionDeltaPct!.Value, 6);
    }
}
