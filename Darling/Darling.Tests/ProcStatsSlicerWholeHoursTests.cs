/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the whole hours the Top Procedures slicer reads from the hourly rollup. They begin at the first hour boundary after the
/// window's start (a start on the hour gives its first hour to the raw edge, which leaves out a row stamped on the start), end at
/// the last boundary at or before the window's end, and stop at the hour the rollup's ceiling falls in.
/// </summary>
public sealed class ProcStatsSlicerWholeHoursTests
{
    [Theory]
    [InlineData("2026-01-06T02:00", "2026-01-07T20:00", "", "2026-01-06T03:00|2026-01-07T20:00")]
    [InlineData("2026-01-06T02:20", "2026-01-07T20:40", "", "2026-01-06T03:00|2026-01-07T20:00")]
    [InlineData("2026-01-06T02:00", "2026-01-07T20:40", "", "2026-01-06T03:00|2026-01-07T20:00")]
    [InlineData("2026-01-06T02:20", "2026-01-07T20:40", "2026-01-07T12:00", "2026-01-06T03:00|2026-01-07T12:00")]
    [InlineData("2026-01-06T02:20", "2026-01-07T20:40", "2026-01-07T12:30", "2026-01-06T03:00|2026-01-07T12:00")]
    [InlineData("2026-01-06T02:20", "2026-01-07T20:40", "2026-01-08T00:00", "2026-01-06T03:00|2026-01-07T20:00")]
    [InlineData("2026-01-06T05:10", "2026-01-06T07:50", "", "2026-01-06T06:00|2026-01-06T07:00")]
    [InlineData("2026-01-06T05:00", "2026-01-06T06:20", "", "none")]
    [InlineData("2026-01-06T05:10", "2026-01-06T05:50", "", "none")]
    [InlineData("2026-01-06T05:30", "2026-01-06T08:20", "2026-01-06T06:00", "none")]
    [InlineData("2026-01-06T05:30", "2026-01-06T08:20", "2026-01-06T06:45", "none")]
    public void WholeHours_AreTheHoursTheRollupAnswersAsTheRawReadDoes(string start, string end, string ceiling, string expected)
    {
        DateTime? ceil = ceiling.Length == 0 ? null : DateTime.Parse(ceiling, CultureInfo.InvariantCulture);
        var whole = ViewerDataService.ProcSlicerWholeHours(
            DateTime.Parse(start, CultureInfo.InvariantCulture), DateTime.Parse(end, CultureInfo.InvariantCulture), ceil);

        if (expected == "none")
        {
            Assert.Null(whole);
            return;
        }

        var parts = expected.Split('|');
        Assert.Equal(DateTime.Parse(parts[0], CultureInfo.InvariantCulture), whole!.Value.Start);
        Assert.Equal(DateTime.Parse(parts[1], CultureInfo.InvariantCulture), whole.Value.End);
    }

    /// <summary>
    /// What the banner is told about each strip's source, from the grid's read of the same window: the rollup only when the grid's
    /// tier is hourly, the io rollup covers the window, and a whole hour is in it, which can be the one that begins at the start (#13633).
    /// </summary>
    [Theory]
    [InlineData("hourly", true, "2026-01-06T02:00", "2026-01-08T02:00", true, true)]
    [InlineData("hourly", true, "2026-01-06T05:30", "2026-01-06T08:20", true, true)]
    [InlineData("raw", true, "2026-01-06T02:00", "2026-01-08T02:00", false, false)]
    [InlineData("hourly", false, "2026-01-06T02:00", "2026-01-08T02:00", false, false)]
    [InlineData("hourly", true, "2026-01-06T05:10", "2026-01-06T05:50", false, false)]
    [InlineData("hourly", true, "2026-01-06T05:30", "2026-01-06T07:10", true, true)]
    [InlineData("hourly", true, "2026-01-06T05:00", "2026-01-06T06:00", true, true)]
    public void SlicerReadsRollup_IsToldFromTheGridsRead(string tier, bool ioRoute, string start, string end, bool procedures, bool queries)
    {
        var from = DateTime.Parse(start, CultureInfo.InvariantCulture);
        var to = DateTime.Parse(end, CultureInfo.InvariantCulture);

        Assert.Equal(procedures, ViewerDataService.ProcStatsSlicerReadsRollup(tier, ioRoute, from, to));
        Assert.Equal(queries, ViewerDataService.QueryStatsSlicerReadsRollup(tier, ioRoute, from, to));
    }
}
