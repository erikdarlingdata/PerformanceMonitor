/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: the Collection Health grid's Run at and Next run values come from the run-time reading of each row.</summary>
public sealed class CollectionHealthRunTimeColumnsTests
{
    [Fact]
    public void RowWithARunTime_ShowsRunAtAndNextRun_AndOneWithoutDoesNot()
    {
        var withTime = new CollectorHealthRow { CollectorName = "index_object_stats" };
        var without = new CollectorHealthRow { CollectorName = "wait_stats" };
        ScheduleManager.RunTimeSetting[] settings = [new("index_object_stats", 120, 1440, Enabled: true)];
        var readings = McpCollectorRunTimes.Compute(
            1, settings, new[] { withTime, without }, clock: null, new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc));

        McpCollectorRunTimes.Apply(new[] { withTime, without }, readings);

        Assert.Equal("02:00", withTime.RunAt);
        Assert.NotEmpty(withTime.NextRunFormatted);
        Assert.Null(without.RunAt);
        Assert.Empty(without.NextRunFormatted);
    }
}
