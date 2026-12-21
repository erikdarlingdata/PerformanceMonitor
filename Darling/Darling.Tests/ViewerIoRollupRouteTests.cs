/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5329 lane C: the viewer's hourly route for Top Queries and Top Procedures reads the io hourly rollup, and
/// fills reads, physical reads and writes from its three sums, only when the store has the view and its first
/// bucket is at or before the window's start. These are the no-database pins of that decision and of the SQL it
/// produces; <c>ViewerIoRollupRouteLiveTests</c> pins the behavior against real rollups.
/// </summary>
public sealed class ViewerIoRollupRouteTests
{
    private static readonly DateTime Start = new(2026, 1, 5, 1, 0, 0, DateTimeKind.Utc);

    private static RollupCoverage CoverageWithIoFloor(string view, DateTime? floor)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (floor is { } f)
        {
            floors[view] = f;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All);
    }

    [Theory]
    [InlineData(TimescaleSupport.QueryStatsIoHourlyView)]
    [InlineData(TimescaleSupport.ProcedureStatsIoHourlyView)]
    public void IoHourlyCoversWindow_IsTrueOnlyWhenTheViewExistsAndItsFloorIsAtOrBeforeTheStart(string view)
    {
        /* Covering: the floor is the window start, or earlier. */
        Assert.True(ViewerDataService.IoHourlyCoversWindow(RollupAvailability.All, CoverageWithIoFloor(view, Start), view, Start));
        Assert.True(ViewerDataService.IoHourlyCoversWindow(RollupAvailability.All, CoverageWithIoFloor(view, Start.AddDays(-3)), view, Start));

        /* Starting after the window start: the early part of the window is not in the view, so reads would be short. */
        Assert.False(ViewerDataService.IoHourlyCoversWindow(RollupAvailability.All, CoverageWithIoFloor(view, Start.AddHours(1)), view, Start));

        /* Built but empty (no floor), and a store that does not have the view at all: both today's route, no error. */
        Assert.False(ViewerDataService.IoHourlyCoversWindow(RollupAvailability.All, CoverageWithIoFloor(view, null), view, Start));
        Assert.False(ViewerDataService.IoHourlyCoversWindow(
            RollupAvailability.WithoutIoHourlies, CoverageWithIoFloor(view, Start.AddDays(-3)), view, Start));
        Assert.False(ViewerDataService.IoHourlyCoversWindow(RollupAvailability.None, RollupCoverage.Unknown, view, Start));
    }

    [Fact]
    public void HourlySql_CarriesTheThreeIoSumsOnlyWhenTheIoViewIsTheRelation()
    {
        const string From = "collect.query_stats_io_hourly AS f";
        /* The Top Queries grid adds its sums as double precision (#10111), the Top Procedures grid as numeric. Both hand back bigint. */
        foreach (var (without, with, sumOf) in new (string, string, Func<string, string>)[]
        {
            (ViewerDataService.BuildTopQueriesHourlySql(From), ViewerDataService.BuildTopQueriesHourlySql(From, withIo: true),
                column => "CAST(SUM(CAST(" + column + " AS double precision)) AS bigint)"),
            (ViewerDataService.BuildTopProceduresHourlySql(From), ViewerDataService.BuildTopProceduresHourlySql(From, withIo: true),
                column => "CAST(SUM(" + column + ") AS bigint)"),
        })
        {
            Assert.DoesNotContain("logical_reads_sum", without, StringComparison.Ordinal);
            Assert.DoesNotContain("physical_reads_sum", without, StringComparison.Ordinal);
            Assert.DoesNotContain("logical_writes_sum", without, StringComparison.Ordinal);

            /* Positions 5, 6 and 7 for queries (3, 4, 5 are executions and the two times); the reader reads them by position. */
            Assert.Contains(sumOf("logical_reads_sum"), with, StringComparison.Ordinal);
            Assert.Contains(sumOf("physical_reads_sum"), with, StringComparison.Ordinal);
            Assert.Contains(sumOf("logical_writes_sum"), with, StringComparison.Ordinal);
            Assert.True(
                with.IndexOf("logical_reads_sum", StringComparison.Ordinal) < with.IndexOf("physical_reads_sum", StringComparison.Ordinal)
                && with.IndexOf("physical_reads_sum", StringComparison.Ordinal) < with.IndexOf("logical_writes_sum", StringComparison.Ordinal));

            /* The ranking, the window bounds and the grouping are the same text either way. */
            Assert.Contains("bucket >= $2", with, StringComparison.Ordinal);
            Assert.Contains("bucket < $3", with, StringComparison.Ordinal);
            Assert.Contains("HAVING", with, StringComparison.Ordinal);
        }

        /* No new ranking: the ORDER BY is untouched (both grids are "by Duration", so both arms rank by elapsed). */
        Assert.Contains("ORDER BY SUM(CAST(elapsed_time_sum AS double precision)) DESC", ViewerDataService.BuildTopQueriesHourlySql(From, withIo: true), StringComparison.Ordinal);
        Assert.Contains("ORDER BY SUM(elapsed_time_sum) DESC", ViewerDataService.BuildTopProceduresHourlySql(From, withIo: true), StringComparison.Ordinal);
    }
}
