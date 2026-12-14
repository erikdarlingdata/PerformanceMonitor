/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the "Showing since" banner on the Top Queries and Top Procedures grids, from the two places that draw it: a load, and a slicer
/// range change after it. When the strip above the grid reads the hourly rollup it starts where the grid starts, so the banner names no
/// slicer start of its own (it must not name raw's floor as the slicer's start, which is what the banner did before the strip read the
/// rollup). The load decides the strip's source from the window it loaded; a slicer change carries that decision.
///
/// <para>Each case runs the step each call site makes (<see cref="ViewerServerTab.QueryStatsHourlyServedOnLoad"/> and
/// <see cref="ViewerServerTab.QueryStatsHourlyServedOnSlicerChange"/>, and the Top Procedures pair) and draws the banner on a real
/// <see cref="TextBlock"/>. The grid's first bucket is a day after the window's start and raw's floor is four days in.</para>
///
/// <para>Settings and the value pairs covered: io rollup (served the grid, did not), strip width (hour, a window too short for one), grid
/// (Top Queries, Top Procedures), draw (load, slicer change, two selections).</para>
/// </summary>
[Collection("gap-cache-serial")]
public sealed class ViewerHourlyServedBannerCallSiteTests
{
    private static readonly DateTime WindowStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime WindowEnd = WindowStart.AddDays(7);
    private static readonly DateTime FirstBucket = WindowStart.AddDays(1);
    private static readonly DateTime RawFloor = WindowStart.AddDays(4);
    private const string Suffix = " - aggregated hourly";
    private const string SlicerStart = " · slicer since ";

    /// <summary>The banner each draw gives for the grid: the load's, then the slicer changes' (the whole window, then a selection that starts later).</summary>
    private sealed record Draws(string Load, string SlicerChangeWholeWindow, string SlicerChangeLaterSelection, bool LoadDecidedRollup);

    private static Draws QueryStatsDraws(bool ioRoute, DateTime start, DateTime end)
    {
        var read = new ViewerRoutedRead<ViewerQueryStatsRow>(new List<ViewerQueryStatsRow>(), "hourly", null, ioRoute, FirstBucket);
        var load = ViewerServerTab.QueryStatsHourlyServedOnLoad(read, start, end, out var rollup);
        var change = ViewerServerTab.QueryStatsHourlyServedOnSlicerChange(read, rollup);
        return Render(rollup, start, load, change);
    }

    private static Draws ProcStatsDraws(bool ioRoute, DateTime start, DateTime end)
    {
        var read = new ViewerRoutedRead<ViewerProcedureStatsRow>(new List<ViewerProcedureStatsRow>(), "hourly", null, ioRoute, FirstBucket);
        var load = ViewerServerTab.ProcStatsHourlyServedOnLoad(read, start, end, out var rollup);
        var change = ViewerServerTab.ProcStatsHourlyServedOnSlicerChange(read, rollup);
        return Render(rollup, start, load, change);
    }

    private static Draws Render(bool rollup, DateTime start, ViewerServerTab.HourlyServed? load, ViewerServerTab.HourlyServed? change)
    {
        Draws? drawn = null;
        StaTestThread.Run(() =>
        {
            var loadBanner = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(loadBanner, RawFloor, start, Suffix, hourly: load);
            var wholeBanner = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(wholeBanner, RawFloor, start, Suffix, hourly: change);
            /* A selection that starts later asks the same probe about its own start: raw's floor is still four days in. */
            var laterBanner = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(laterBanner, RawFloor, start.AddHours(6), Suffix, hourly: change);
            drawn = new Draws(loadBanner.Text, wholeBanner.Text, laterBanner.Text, rollup);
        });
        return drawn!;
    }

    [Fact]
    public void TopQueries_WhenTheStripReadsTheRollup_NeitherALoadNorASlicerChangeNamesRawsFloorAsTheSlicersStart()
    {
        Assert.True(ViewerDataService.QueryStatsSlicerReadsRollup("hourly", true, WindowStart, WindowEnd));

        var draws = QueryStatsDraws(ioRoute: true, WindowStart, WindowEnd);

        AssertNamesNoSlicerStart(draws);
        Assert.True(draws.LoadDecidedRollup);
    }

    [Fact]
    public void TopProcedures_WhenTheStripReadsTheRollup_NeitherALoadNorASlicerChangeNamesRawsFloorAsTheSlicersStart()
    {
        Assert.True(ViewerDataService.ProcStatsSlicerReadsRollup("hourly", true, WindowStart, WindowEnd));

        var draws = ProcStatsDraws(ioRoute: true, WindowStart, WindowEnd);

        AssertNamesNoSlicerStart(draws);
        Assert.True(draws.LoadDecidedRollup);
    }

    /// <summary>The other value of each setting: a grid the io rollup did not serve leaves the strip on raw, so every draw names raw's floor as the slicer's start.</summary>
    [Fact]
    public void TopQueries_WhenTheStripReadsRaw_EveryDrawNamesRawsFloorAsTheSlicersStart()
    {
        Assert.False(ViewerDataService.QueryStatsSlicerReadsRollup("hourly", false, WindowStart, WindowEnd));

        var draws = QueryStatsDraws(ioRoute: false, WindowStart, WindowEnd);

        Assert.False(draws.LoadDecidedRollup);
        AssertNamesSlicerStart(draws);
    }

    [Fact]
    public void TopProcedures_WhenTheStripReadsRaw_EveryDrawNamesRawsFloorAsTheSlicersStart()
    {
        Assert.False(ViewerDataService.ProcStatsSlicerReadsRollup("hourly", false, WindowStart, WindowEnd));

        var draws = ProcStatsDraws(ioRoute: false, WindowStart, WindowEnd);

        Assert.False(draws.LoadDecidedRollup);
        AssertNamesSlicerStart(draws);
    }

    /// <summary>A window too short for a whole hour (Top Queries) or drawn by the minute (Top Procedures) leaves the strip on raw whatever the grid read.</summary>
    [Fact]
    public void AWindowTooShortForTheHourlyStrip_LeavesTheStripOnRaw_ForBothGrids()
    {
        var shortEnd = WindowStart.AddMinutes(40);
        Assert.False(ViewerDataService.QueryStatsSlicerReadsRollup("hourly", true, WindowStart, shortEnd));
        Assert.False(ViewerDataService.ProcStatsSlicerReadsRollup("hourly", true, WindowStart, shortEnd));

        Assert.False(QueryStatsDraws(ioRoute: true, WindowStart, shortEnd).LoadDecidedRollup);
        Assert.False(ProcStatsDraws(ioRoute: true, WindowStart, shortEnd).LoadDecidedRollup);
    }

    private static void AssertNamesNoSlicerStart(Draws draws)
    {
        foreach (var text in new[] { draws.Load, draws.SlicerChangeWholeWindow, draws.SlicerChangeLaterSelection })
        {
            Assert.StartsWith("Showing since ", text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", text, StringComparison.OrdinalIgnoreCase);
            Assert.EndsWith(Suffix, text, StringComparison.Ordinal);
        }
    }

    private static void AssertNamesSlicerStart(Draws draws)
    {
        foreach (var text in new[] { draws.Load, draws.SlicerChangeWholeWindow, draws.SlicerChangeLaterSelection })
        {
            Assert.Contains(SlicerStart, text, StringComparison.Ordinal);
        }
    }
}
