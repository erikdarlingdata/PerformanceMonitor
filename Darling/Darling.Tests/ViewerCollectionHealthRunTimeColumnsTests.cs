/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the viewer grid's Run at and Next run values come from the run-time reading of each row.</summary>
public sealed class ViewerCollectionHealthRunTimeColumnsTests
{
    [Fact]
    public void ViewerRowWithARunTime_ShowsRunAtAndNextRun_AndOneWithoutDoesNot()
    {
        var withTime = new CollectorHealthRow { CollectorName = "index_object_stats" };
        var without = new CollectorHealthRow { CollectorName = "wait_stats" };
        var readings = CollectorRunTimeReads.Compute(
            1, [new ScheduleOverride(1, "index_object_stats", 1440, null, true, null, 120)],
            [new CollectorLastRunRow(withTime.CollectorName, null, 1440), new CollectorLastRunRow(without.CollectorName, null, 1)],
            CollectorRunTime.LocalIsUtc, new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc), CollectorRunTimeReads.LastRunLookback);

        ViewerDataService.ApplyRunTimes([withTime, without], readings);

        Assert.Equal("02:00", withTime.RunAt);
        Assert.NotEmpty(withTime.NextRunFormatted);
        Assert.Null(without.RunAt);
        Assert.Empty(without.NextRunFormatted);
    }
}
