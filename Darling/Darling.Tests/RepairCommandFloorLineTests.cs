/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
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

    private static readonly DateTime PartialDay = new(2026, 5, 4, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>#10809: a window the day-grain split ran around the partial day. The line names the day it left as it was, and does not
    /// say it re-materialized the whole window.</summary>
    [Fact]
    public void TheOkLine_AfterASplitAroundThePartialDay_NamesTheDayLeftAsItWas()
    {
        var result = new RefreshResult(null, null, From, new[] { PartialDay });

        var line = DarlingCliCommands.RepairOkLine(TimescaleSupport.QueryStoreStatsDayGrainDailyView, From, To, result.RefreshedFrom, result.LeftAloneDays);

        Assert.Contains("re-materialized 2026-05-01 00:00 .. 2026-05-08 00:00 UTC", line);
        Assert.Contains("left as it was: 2026-05-04", line);
    }

    [Fact]
    public void TheOkLine_WhenTheWholeWindowRan_NamesNothingAsLeftAlone()
    {
        var line = DarlingCliCommands.RepairOkLine(TimescaleSupport.QueryStoreStatsDayGrainDailyView, From, To, From, new RefreshResult(null, null, From).LeftAloneDays);

        Assert.DoesNotContain("left as it was", line);
    }

    /// <summary>#10809: a partial day below the refresh's start is already said by the floor clause, and a day at or past the end is not in
    /// the window, so only the days inside the bounds that ran are named.</summary>
    [Fact]
    public void TheOkLine_NamesOnlyTheLeftAloneDaysInsideTheBoundsThatRan()
    {
        var days = new[] { From.AddDays(1), PartialDay, To };

        var line = DarlingCliCommands.RepairOkLine(TimescaleSupport.QueryStoreStatsDayGrainDailyView, From, To, From.AddDays(2), days);

        Assert.Contains("left as it was: 2026-05-04)", line);
        Assert.DoesNotContain("2026-05-02", line.Substring(line.IndexOf("left as it was", StringComparison.Ordinal)));
        Assert.DoesNotContain("2026-05-08)", line);
    }

    /// <summary>#10809: a range that was only the partial day is blamed on the partial day, not on the refresh floor the skip's date
    /// happens to equal and not on the view's retention.</summary>
    [Fact]
    public void TheRepairSkipLine_ForARangeInsideThePartialDay_GivesThePartialDayAsTheReason()
    {
        var skipped = new RefreshResult(null, PartialDay.AddDays(1), null, new[] { PartialDay });

        var line = DarlingCliCommands.RepairSkipLine(
            TimescaleSupport.QueryStoreStatsDayGrainDailyView, PartialDay, PartialDay.AddDays(1), skipped.SkippedBelowFloor!.Value, DarlingCliCommands.PartialDayReason(skipped));

        Assert.Contains("holds only part of 2026-05-04", line);
        Assert.DoesNotContain("refresh floor", line);
        Assert.DoesNotContain("retention", line);
    }

    [Fact]
    public void ASkipAtTheRefreshFloor_HasNoPartialDayReason_AndTheLineNamesTheFloor()
    {
        var skipped = new RefreshResult(null, Floor, null, new[] { PartialDay });

        Assert.Null(DarlingCliCommands.PartialDayReason(skipped));
        Assert.Contains("refresh floor of 2026-05-09", DarlingCliCommands.RepairSkipLine(TimescaleSupport.QueryStoreStatsDayGrainDailyView, From, To, Floor, DarlingCliCommands.PartialDayReason(skipped)));
        Assert.Contains("refresh floor of 2026-05-09", DarlingCliCommands.SliceSkipText(Floor, DarlingCliCommands.PartialDayReason(skipped)));
    }

    /// <summary>#10809: the corrected hourly's floor is an hour, and a date alone put it up to 23 hours early.</summary>
    [Fact]
    public void TheSkipAndEscalationLines_ForAnHourlyFloor_PrintTheHour()
    {
        var hourlyFloor = new DateTime(2026, 5, 9, 13, 0, 0, DateTimeKind.Utc);

        Assert.Contains("refresh floor of 2026-05-09 13:00", DarlingCliCommands.RepairSkipLine(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, From, To, hourlyFloor));
        Assert.Contains("refresh floor of 2026-05-09 13:00", DarlingCliCommands.SliceSkipText(hourlyFloor));
        Assert.Contains("refresh floor of 2026-05-09 13:00", DarlingCliCommands.EscalationSkipLine(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, hourlyFloor));
    }

    /// <summary>#10809: the forced refresh's skip line, which no test drove. The line says the refresh did not run and why, for each of
    /// the three reasons a skip carries.</summary>
    [Fact]
    public void TheEscalationSkipLine_SaysTheForcedRefreshDidNotRun_AndWhy()
    {
        var view = TimescaleSupport.QueryStoreStatsDayGrainDailyView;

        Assert.Equal("    query_store_stats_daygrain_daily: the forced refresh did not run, it lies below its refresh floor of 2026-05-09.", DarlingCliCommands.EscalationSkipLine(view, Floor));
        Assert.Contains("its source holds no rows", DarlingCliCommands.EscalationSkipLine(view, DateTime.MaxValue));
        Assert.DoesNotContain("9999", DarlingCliCommands.EscalationSkipLine(view, DateTime.MaxValue));

        var partial = new RefreshResult(null, PartialDay.AddDays(1), null, new[] { PartialDay });
        var line = DarlingCliCommands.EscalationSkipLine(view, partial.SkippedBelowFloor!.Value, DarlingCliCommands.PartialDayReason(partial));
        Assert.Contains("holds only part of 2026-05-04", line);
        Assert.DoesNotContain("refresh floor", line);
    }

    [Fact]
    public void TheSliceSkipText_ForARangeThatWasOnlyThePartialDay_GivesThePartialDayAsTheReason()
    {
        var partial = new RefreshResult(null, PartialDay.AddDays(1), null, new[] { PartialDay });

        var text = DarlingCliCommands.SliceSkipText(partial.SkippedBelowFloor!.Value, DarlingCliCommands.PartialDayReason(partial));

        Assert.Contains("holds only part of 2026-05-04", text);
        Assert.DoesNotContain("refresh floor", text);
    }

    /// <summary>#10809: a rollup that stays short after slices the refresh floor skipped does not say every slice reported success.</summary>
    [Fact]
    public void TheShortCause_WhenSlicesWereSkippedByTheFloor_CountsThemApartFromTheBatchCap()
    {
        var some = DarlingCliCommands.SliceShortCause(false, 6, 2, new List<string> { "it lies below its refresh floor of 2026-05-09" });

        Assert.Contains("2 of 6 slices were skipped", some);
        Assert.Contains("it lies below its refresh floor of 2026-05-09", some);
        Assert.DoesNotContain("every slice reported success", some);
        Assert.Contains("batch cap", some);

        var all = DarlingCliCommands.SliceShortCause(false, 3, 3, new List<string> { "its source holds no rows" });

        Assert.Contains("3 of 3 slices were skipped", all);
        Assert.DoesNotContain("batch cap", all);
        Assert.DoesNotContain("every slice reported success", all);
    }

    [Fact]
    public void TheShortCause_WithNoSkippedSlice_StillSuspectsTheBatchCap_AndAFailedSliceIsNamedFirst()
    {
        Assert.Contains("every slice reported success", DarlingCliCommands.SliceShortCause(false, 6, 0, new List<string>()));
        Assert.Equal(" (a slice failed above).", DarlingCliCommands.SliceShortCause(true, 6, 2, new List<string> { "x" }));
    }

    /// <summary>#10809 review: the corrected hourly's floor can fall on any hour. The reason a floor-skipped slice adds to the SHORT line names
    /// that hour, as the slice line does, and does not round the floor down to its day.</summary>
    [Fact]
    public void TheSliceSkipReason_ForAnHourlyFloor_NamesTheHour_AndSoDoesTheShortCause()
    {
        var hourlyFloor = new DateTime(2026, 5, 9, 13, 0, 0, DateTimeKind.Utc);
        var skipped = new RefreshResult(null, hourlyFloor, null);

        var reason = DarlingCliCommands.SliceSkipReason(skipped);

        Assert.Contains("2026-05-09 13:00", reason);
        Assert.Contains("2026-05-09 13:00", DarlingCliCommands.SliceShortCause(false, 4, 2, new List<string> { reason }));
        Assert.Contains("2026-05-09 13:00", DarlingCliCommands.SliceSkipText(hourlyFloor, DarlingCliCommands.PartialDayReason(skipped)));
    }

    [Fact]
    public void TheSliceSkipReason_ForADailyFloorAnEmptySourceAndThePartialDay_KeepsEachCause()
    {
        Assert.Contains("refresh floor of 2026-05-09", DarlingCliCommands.SliceSkipReason(new RefreshResult(null, Floor, null)));
        Assert.Contains("source holds no rows", DarlingCliCommands.SliceSkipReason(new RefreshResult(null, DateTime.MaxValue, null)));
        Assert.Contains("holds only part of 2026-05-04", DarlingCliCommands.SliceSkipReason(new RefreshResult(null, PartialDay.AddDays(1), null, new[] { PartialDay })));
    }
}
