/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Analysis.Baselines;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5329 lane C2: the viewer's hourly Top Queries and Top Procedures reads bound each read at the materialization
/// ceiling of the relation that answers the window's END (the service's rule, now one method on
/// <see cref="RollupCoverage"/>) and show the window's real edges (<see cref="HourlyWindowEdges.Describe"/>) beside the tier disclosure on the grid's banner. These are the no-database pins;
/// <c>ViewerHourlyWindowEdgesLiveTests</c> pins the behavior against real rollups.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerHourlyWindowEdgesTests
{
    private static readonly DateTime Aligned = new(2026, 1, 5, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Unaligned = new(2026, 1, 5, 10, 30, 0, DateTimeKind.Utc);

    private static RollupCoverage Coverage(
        IReadOnlyDictionary<string, DateTime>? floors = null, IReadOnlyDictionary<string, DateTime>? ceilings = null) =>
        new(floors ?? new Dictionary<string, DateTime>(StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            ceilings ?? new Dictionary<string, DateTime>(StringComparer.Ordinal));


    [Fact]
    public void HourlyCeilingSql_IsEmptyWithoutACeiling_AndBoundsTheBucketWithOne()
    {
        Assert.Equal("", ViewerDataService.HourlyCeilingSql(null));
        Assert.Contains("bucket < $6", ViewerDataService.HourlyCeilingSql(Aligned), StringComparison.Ordinal);
    }

    [Fact]
    public void HourlySql_BindsTheCeilingOnlyWhenOneIsKnown_OnBothGrids()
    {
        const string From = "collect.query_stats_io_hourly AS f";
        /* Both grids bind the dropped-database exclusion at $6 (#6651, #7725), so the ceiling is the seventh parameter. */
        foreach (var (build, slot) in new (Func<DateTime?, string>, int)[]
        {
            (ceiling => ViewerDataService.BuildTopQueriesHourlySql(From, withIo: true, ceiling: ceiling), 7),
            (ceiling => ViewerDataService.BuildTopQueriesHourlySql(From, withIo: false, ceiling: ceiling), 7),
            (ceiling => ViewerDataService.BuildTopProceduresHourlySql(From, withIo: true, ceiling: ceiling), 7),
            (ceiling => ViewerDataService.BuildTopProceduresHourlySql(From, withIo: false, ceiling: ceiling), 7),
        })
        {
            var ceilingSlot = "bucket < $" + slot;
            var bounded = build(Aligned);
            Assert.Contains(ceilingSlot, bounded, StringComparison.Ordinal);
            /* The ceiling rides beside the window end, ahead of the grouping. */
            Assert.True(
                bounded.IndexOf("bucket < $3", StringComparison.Ordinal) < bounded.IndexOf(ceilingSlot, StringComparison.Ordinal)
                && bounded.IndexOf(ceilingSlot, StringComparison.Ordinal) < bounded.IndexOf("GROUP BY", StringComparison.Ordinal));

            /* A null ceiling means no bound: today's text, with no ceiling parameter. */
            var open = build(null);
            Assert.DoesNotContain(ceilingSlot, open, StringComparison.Ordinal);
            Assert.Contains("bucket < $3", open, StringComparison.Ordinal);
        }
    }

    /// <summary>The ceiling is that of the relation that answers the window's END: the io view's own, and for the interval
    /// rollup the successor's when the successor serves the window and the legacy's when it does not.</summary>
    [Fact]
    public void HourlyEndCeiling_IsTheCeilingOfTheRelationThatAnswersTheEnd()
    {
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIoHourlyView] = Aligned.AddHours(5),
            [TimescaleSupport.QueryStatsHourlyView] = Aligned.AddHours(2),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = Aligned.AddHours(3),
        };

        /* The io view has no successor: its own ceiling. */
        Assert.Equal(Aligned.AddHours(5),
            Coverage(ceilings: ceilings).HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, Aligned));

        /* The successor reaches the window's start as far back as the legacy does: it answers, and its ceiling bounds. */
        var successorServes = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = Aligned.AddDays(-1),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = Aligned.AddDays(-1),
        };
        Assert.Equal(Aligned.AddHours(3),
            Coverage(successorServes, ceilings).HourlyEndCeiling(TimescaleSupport.QueryStatsHourlyView, Aligned));

        /* The successor holds nothing and the legacy covers the window: the legacy answers, its ceiling bounds. */
        var legacyServes = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = Aligned.AddDays(-1),
        };
        Assert.Equal(Aligned.AddHours(2),
            Coverage(legacyServes, ceilings).HourlyEndCeiling(TimescaleSupport.QueryStatsHourlyView, Aligned));

        /* The successor starts after the window's start while the legacy covers it: a stitched read, whose END is served by the
           successor, so the successor's ceiling bounds. */
        var stitched = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = Aligned.AddDays(-1),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = Aligned.AddHours(1),
        };
        Assert.Equal(Aligned.AddHours(3),
            Coverage(stitched, ceilings).HourlyEndCeiling(TimescaleSupport.QueryStatsHourlyView, Aligned));

        /* No measured ceiling: no bound. */
        Assert.Null(Coverage().HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, Aligned));
    }

    /// <summary>#13522: past raw retention a comparison window takes each hour that starts in it, the last one whole, up to the rollup's ceiling. Raw rows
    /// follow only from there on. Hours count from the aligned one.</summary>
    [Theory]
    [InlineData(0.0, 1.0, 9, 0, 1, false)]
    [InlineData(0.5, 1.5, 9, 1, 2, false)]
    [InlineData(0.0, 2.0, 9, 0, 2, false)]
    [InlineData(0.5, 8.5, 6, 1, 6, true)]
    public void AComparisonWindowPastRaw_TakesTheHoursTheGridTakes(double from, double to, int ceiling, int first, int end, bool rawAfter)
    {
        const string View = TimescaleSupport.QueryStatsIoHourlyView;
        var coverage = Coverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [View] = Aligned.AddDays(-1) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [View] = Aligned.AddHours(ceiling) });

        var window = ViewerDataService.PlanComparisonWindow(
            RollupAvailability.All, coverage, RetentionTier.Hourly, View, TimescaleSupport.QueryStatsHourlyView, Aligned.AddHours(from), Aligned.AddHours(to));

        Assert.Equal((Aligned.AddHours(first), Aligned.AddHours(end)), window.Whole);
        Assert.Equal((false, rawAfter), (window.RawBefore, window.RawAfter));
    }

    [Fact]
    public void HourlyEdges_CarryEachEdgeThatMoved_AndAreNullWhenNoneDid()
    {
        var end = new DateTime(2026, 1, 5, 12, 15, 0, DateTimeKind.Utc);
        var ceiling = new DateTime(2026, 1, 5, 11, 0, 0, DateTimeKind.Utc);
        Assert.Equal(ceiling, ViewerDataService.HourlyEdges(Aligned, end, null, ceiling)?.MaterializedTo);

        var unknown = ViewerDataService.HourlyEdges(Aligned, end, null, null);
        Assert.NotNull(unknown);
        Assert.Null(unknown.Value.ServedEnd);

        Assert.True(ViewerDataService.HourlyEdges(Aligned, end, null, end.AddHours(3))?.EndCountedWhole);

        var floor = new DateTime(2026, 1, 5, 12, 0, 0, DateTimeKind.Utc);
        var late = ViewerDataService.HourlyEdges(Unaligned, end, floor, end.AddHours(3));
        Assert.Equal(Unaligned, late?.StartDroppedFrom);
        Assert.Equal(floor, late?.ServedStart);

        /* An aligned window with a known ceiling past an aligned end moves no edge, with or without a first bucket at its start. */
        Assert.Null(ViewerDataService.HourlyEdges(Aligned, floor, null, floor.AddHours(3)));
        Assert.Null(ViewerDataService.HourlyEdges(Aligned, floor, Aligned, floor.AddHours(3)));
    }

    /// <summary>#13906: the banner names its hours in the clock picked when it is drawn, never as the MCP note's UTC stamps.</summary>
    [Fact]
    public void HourlyBannerSuffix_NamesTheEdgesInTheClockPickedWhenItIsDrawn()
    {
        var (mode, clock) = (ViewerTimeHelper.CurrentDisplayMode, ViewerTimeHelper.ActiveServerClock);
        try
        {
            ViewerTimeHelper.ActiveServerClock = ServerClock.FixedOffset(-300);
            var end = new DateTime(2026, 1, 5, 14, 20, 0, DateTimeKind.Utc);
            var whole = ViewerDataService.HourlyEdges(Unaligned, end, null, end.AddHours(3));
            var cut = ViewerDataService.HourlyEdges(Unaligned, end, null, new DateTime(2026, 1, 5, 13, 0, 0, DateTimeKind.Utc));

            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            var server = ViewerServerTab.HourlyBannerSuffix("hourly", false, whole)!;
            Assert.Contains("2026-01-05 06:00", server, StringComparison.Ordinal);
            Assert.Contains("2026-01-05 10:00", server, StringComparison.Ordinal);
            Assert.DoesNotMatch(@"\dT\d|\dZ", server);
            Assert.Contains("30 minutes", server, StringComparison.Ordinal);
            Assert.Contains("2026-01-05 08:00", ViewerServerTab.HourlyBannerSuffix("hourly", false, cut)!, StringComparison.Ordinal);

            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            Assert.Contains("2026-01-05 11:00", ViewerServerTab.HourlyBannerSuffix("hourly", false, whole)!, StringComparison.Ordinal);
        }
        finally
        {
            (ViewerTimeHelper.CurrentDisplayMode, ViewerTimeHelper.ActiveServerClock) = (mode, clock);
        }
    }

    [Fact]
    public void HourlyBannerSuffix_IsNullForRaw_AndTheTierSuffixAloneForHourlyWithoutAnEdge()
    {
        var edges = ViewerDataService.HourlyEdges(Aligned, Unaligned, null, null);
        Assert.Null(ViewerServerTab.HourlyBannerSuffix("raw", false, null));
        Assert.Null(ViewerServerTab.HourlyBannerSuffix("raw", true, edges));

        var bare = ViewerServerTab.HourlyBannerSuffix("hourly", false, null)!;
        var withEdges = ViewerServerTab.HourlyBannerSuffix("hourly", false, edges)!;
        Assert.StartsWith(bare, withEdges, StringComparison.Ordinal);
        Assert.True(withEdges.Length > bare.Length);
    }

    /// <summary>#5329: on the io route the grid FILLS reads, physical reads and writes, so the banner must not call them
    /// blank; the stitched route's text still does. Both keep what the rollup lacks (per-caller detail, spills, min/max).</summary>
    [Fact]
    public void HourlyBannerSuffix_OnTheIoRoute_DoesNotCallReadsAndWritesBlank_AndTheStitchedRouteStill_Does()
    {
        var stitched = ViewerServerTab.HourlyBannerSuffix("hourly", false, null)!;
        var io = ViewerServerTab.HourlyBannerSuffix("hourly", true, null)!;

        Assert.Contains("reads, writes, spills", stitched, StringComparison.Ordinal);
        Assert.DoesNotContain("reads, writes", io, StringComparison.Ordinal);
        Assert.Contains("per-caller detail, spills and min/max CPU and duration are not kept", io, StringComparison.Ordinal);
    }


    [Fact]
    public async Task ObserveAsync_SwallowsTheProbesFault_SoOnlyTheGridReadsExceptionPropagates()
    {
        var faulted = Task.FromException(new TimeoutException("probe"));
        await ViewerDataService.ObserveAsync(faulted);   // must not throw
        Assert.True(faulted.IsFaulted);

        var cancelled = Task.FromCanceled(new CancellationToken(canceled: true));
        await ViewerDataService.ObserveAsync(cancelled);

        await ViewerDataService.ObserveAsync(Task.CompletedTask);
    }


}
