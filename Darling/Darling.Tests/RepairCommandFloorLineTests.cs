/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10692 round two: the lines the slice repair command and the hole repair print for a refresh the floor skipped or clamped. The
/// reason names what the view holds per view (the interval daily and the day-grain daily were never copied from the legacy daily), the
/// refreshed line prints the bounds that ran, and a source that holds no rows is said so, not printed as 9999-12-31.
/// </summary>
public sealed class RepairCommandFloorLineTests
{
    private static readonly DateTime From = new(2026, 5, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime To = new(2026, 5, 8, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Floor = new(2026, 5, 9, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void TheSkipLine_ForTheCorrectedDaily_NamesTheLegacyDailyCopy()
    {
        var line = DarlingCliCommands.RepairSkipLine(TimescaleSupport.QueryStoreStatsCorrectedDailyView, From, To, Floor);

        Assert.Contains("[SKIP]", line);
        Assert.Contains("2026-05-09", line);
        Assert.Contains("legacy daily", line);
    }

    [Theory]
    [InlineData(TimescaleSupport.QueryStoreStatsIntervalDailyView)]
    [InlineData(TimescaleSupport.QueryStoreStatsDayGrainDailyView)]
    public void TheSkipLine_ForTheIntervalAndDayGrainDailies_DoesNotClaimALegacyDailyCopy(string view)
    {
        var line = DarlingCliCommands.RepairSkipLine(view, From, To, Floor);

        Assert.Contains("[SKIP]", line);
        Assert.Contains("2026-05-09", line);
        Assert.DoesNotContain("legacy daily", line);
        Assert.Contains("retention", line);
    }

    [Fact]
    public void TheSkipLine_WhenTheSourceHoldsNoRows_SaysSoAndPrintsNoFloorDate()
    {
        var line = DarlingCliCommands.RepairSkipLine(TimescaleSupport.QueryStoreStatsIntervalDailyView, From, To, DateTime.MaxValue);

        Assert.Contains("source holds no rows", line);
        Assert.DoesNotContain("9999", line);
        Assert.DoesNotContain("refresh floor of", line);
    }

    [Fact]
    public void TheOkLine_WhenTheFloorMovedTheStart_PrintsTheBoundsThatWereRefreshed()
    {
        var clampedStart = From.AddDays(3);
        var line = DarlingCliCommands.RepairOkLine(TimescaleSupport.QueryStoreStatsIntervalDailyView, From, To, clampedStart);

        Assert.Contains("re-materialized 2026-05-04 00:00 .. 2026-05-08 00:00 UTC", line);
        Assert.DoesNotContain("re-materialized 2026-05-01", line);
        Assert.Contains("2026-05-01 00:00 .. 2026-05-04 00:00 UTC lies below its refresh floor", line);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheOkLine_WhenNothingWasClamped_PrintsTheWholeRange(bool startKnown)
    {
        var line = DarlingCliCommands.RepairOkLine(TimescaleSupport.QueryStoreStatsIntervalDailyView, From, To, startKnown ? From : null);

        Assert.Equal("  [OK]   query_store_stats_interval_daily: re-materialized 2026-05-01 00:00 .. 2026-05-08 00:00 UTC", line);
    }

    [Fact]
    public void TheSliceAndHoleRepairText_ForASourceThatHoldsNoRows_PrintsNoFloorDate()
    {
        Assert.DoesNotContain("9999", DarlingCliCommands.SliceSkipText(DateTime.MaxValue));
        Assert.Contains("source holds no rows", DarlingCliCommands.SliceSkipText(DateTime.MaxValue));
        Assert.Contains("2026-05-09", DarlingCliCommands.SliceSkipText(Floor));

        Assert.DoesNotContain("9999", RollupBackfill.FloorSkipReason(DateTime.MaxValue));
        Assert.Contains("source holds no rows", RollupBackfill.FloorSkipReason(DateTime.MaxValue));
        Assert.Contains("2026-05-09", RollupBackfill.FloorSkipReason(Floor));
    }
}
