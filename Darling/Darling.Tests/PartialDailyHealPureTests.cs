/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4716: the pure halves of the daily-after-hole-repair fix and of the one-time heal, with no store. The first
/// three groups pin what the fix that stops new partial days is built from (<c>CompleteDaysTouched</c> and
/// <c>DependentDailiesOf</c>, which the fix's live test proves only end to end); the rest pin the heal's order,
/// its decision, and both edges of the day window it walks.
/// </summary>
public sealed class PartialDailyHealPureTests
{
    private static readonly DateTime Day = new(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);

    /* ─────────────── CompleteDaysTouched ─────────────── */

    [Fact]
    public void CompleteDaysTouched_AnEmptyOrInvertedRange_TouchesNoDay()
    {
        var now = Day.AddDays(10);

        Assert.Empty(TimescaleSupport.CompleteDaysTouched(Day.AddHours(5), Day.AddHours(5), now));
        Assert.Empty(TimescaleSupport.CompleteDaysTouched(Day.AddHours(9), Day.AddHours(5), now));
        Assert.Empty(TimescaleSupport.CompleteDaysTouched(Day.AddDays(2), Day, now));
    }

    [Fact]
    public void CompleteDaysTouched_ARangeInsideOneCompleteDay_IsThatDay()
    {
        var days = TimescaleSupport.CompleteDaysTouched(Day.AddHours(9), Day.AddHours(11), Day.AddDays(10));

        Assert.Equal(new[] { Day }, days);
    }

    [Fact]
    public void CompleteDaysTouched_ARangeAcrossMidnight_IsBothDays_OldestFirst()
    {
        var days = TimescaleSupport.CompleteDaysTouched(Day.AddHours(22), Day.AddDays(1).AddHours(2), Day.AddDays(10));

        Assert.Equal(new[] { Day, Day.AddDays(1) }, days);
    }

    [Fact]
    public void CompleteDaysTouched_ARangeReachingTodaysFillingDay_LeavesThatDayOut()
    {
        /* Now is mid-afternoon on Day+3: Day+2 is the newest complete day, Day+3 is still filling. */
        var now = Day.AddDays(3).AddHours(15);

        var days = TimescaleSupport.CompleteDaysTouched(Day.AddDays(2).AddHours(22), Day.AddDays(3).AddHours(2), now);

        Assert.Equal(new[] { Day.AddDays(2) }, days);

        /* A range wholly inside the filling day touches no complete day. */
        Assert.Empty(TimescaleSupport.CompleteDaysTouched(Day.AddDays(3).AddHours(1), Day.AddDays(3).AddHours(3), now));

        /* The day that ended exactly at the start of today is complete. */
        Assert.Equal(new[] { Day.AddDays(2) },
            TimescaleSupport.CompleteDaysTouched(Day.AddDays(2), Day.AddDays(3), Day.AddDays(3)));
    }

    [Fact]
    public void CompleteDaysTouched_ARangeEndingExactlyAtMidnight_DoesNotTouchTheDayAfter()
    {
        var days = TimescaleSupport.CompleteDaysTouched(Day.AddHours(20), Day.AddDays(1), Day.AddDays(10));

        Assert.Equal(new[] { Day }, days);

        /* One tick past midnight does touch it. */
        Assert.Equal(new[] { Day, Day.AddDays(1) },
            TimescaleSupport.CompleteDaysTouched(Day.AddHours(20), Day.AddDays(1).AddTicks(1), Day.AddDays(10)));
    }

    /* ─────────────── DependentDailiesOf ─────────────── */

    [Fact]
    public void DependentDailiesOf_TheIntervalQueryStoreHourly_GivesBothOfItsDailies_AndNotTheCorrectedHourly()
    {
        var dependents = TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStoreStatsIntervalHourlyView);

        Assert.Equal(
            new[] { TimescaleSupport.QueryStoreStatsCorrectedDailyView, TimescaleSupport.QueryStoreStatsIntervalDailyView }.OrderBy(v => v, StringComparer.Ordinal),
            dependents.OrderBy(v => v, StringComparer.Ordinal));
        Assert.DoesNotContain(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, dependents);
    }

    [Fact]
    public void DependentDailiesOf_TheIntervalQueryStoreDaily_GivesTheDayGrainDaily()
    {
        var dependents = TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStoreStatsIntervalDailyView);

        Assert.Equal(new[] { TimescaleSupport.QueryStoreStatsDayGrainDailyView }, dependents);
    }

    [Fact]
    public void DependentDailiesOf_AViewNoDailyReads_GivesNone()
    {
        Assert.Empty(TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStoreStatsDayGrainDailyView));
        Assert.Empty(TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStoreStatsCorrectedHourlyView));
        Assert.Empty(TimescaleSupport.DependentDailiesOf("query_stats"));
        Assert.Empty(TimescaleSupport.DependentDailiesOf("no_such_view"));
    }

    [Fact]
    public void DependentDailiesOf_NeverNamesAFrozenLegacyDaily()
    {
        var frozen = TimescaleSupport.FrozenRollupAggregates.Select(a => a.View).ToHashSet(StringComparer.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsDailyView, frozen);

        foreach (var view in TimescaleSupport.RollupViews.Select(r => r.View).Concat(TimescaleSupport.RollupViews.Select(r => r.Source)).Distinct())
        {
            Assert.DoesNotContain(TimescaleSupport.DependentDailiesOf(view), dependent => frozen.Contains(dependent));
        }

        /* The legacy hourly's only daily is frozen, so it has none. */
        Assert.Empty(TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStatsHourlyView));
    }

    /// <summary>
    /// #10226: each io hourly's dependent daily is the io daily built from it, off the grid but live, so a repaired range
    /// on the io hourly refreshes the io daily's days the way a repaired interval hourly refreshed its interval daily. The
    /// frozen interval hourly has none: its interval daily is frozen with it.
    /// </summary>
    [Fact]
    public void DependentDailiesOf_EachIoHourly_GivesItsIoDaily_AndTheFrozenIntervalHourlyGivesNone()
    {
        Assert.Equal(new[] { TimescaleSupport.QueryStatsIoDailyView }, TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStatsIoHourlyView));
        Assert.Equal(new[] { TimescaleSupport.ProcedureStatsIoDailyView }, TimescaleSupport.DependentDailiesOf(TimescaleSupport.ProcedureStatsIoHourlyView));
        Assert.Empty(TimescaleSupport.DependentDailiesOf(TimescaleSupport.QueryStatsIntervalHourlyView));
        Assert.Empty(TimescaleSupport.DependentDailiesOf(TimescaleSupport.ProcedureStatsIntervalHourlyView));
    }

    /// <summary>
    /// #10226: the seam repair's daily chase names each io hourly's io daily, the daily its retention is armed against, so a
    /// seam fill on the io hourly is chained into the io daily below the daily's own policy window.
    /// </summary>
    [Fact]
    public void SuccessorDailyOf_EachIoHourly_GivesItsIoDaily()
    {
        Assert.Equal(TimescaleSupport.QueryStatsIoDailyView, TimescaleSupport.SuccessorDailyOf(TimescaleSupport.QueryStatsIoHourlyView));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoDailyView, TimescaleSupport.SuccessorDailyOf(TimescaleSupport.ProcedureStatsIoHourlyView));
        Assert.Equal(TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.SuccessorDailyOf(TimescaleSupport.QueryStatsIntervalHourlyView));
        Assert.Null(TimescaleSupport.SuccessorDailyOf(TimescaleSupport.QueryStoreStatsIntervalHourlyView));
    }

    /* ─────────────── the heal's order ─────────────── */

    [Fact]
    public void PartialDailyHealOrder_IsEveryNonFrozenDailyWithItsSource_AndADailyOnADailyComesAfterIt()
    {
        var order = TimescaleSupport.PartialDailyHealOrder();

        Assert.Equal(
            TimescaleSupport.DailyAggregates.Select(a => a.View).OrderBy(v => v, StringComparer.Ordinal),
            order.Select(p => p.Daily).OrderBy(v => v, StringComparer.Ordinal));

        foreach (var (daily, source) in order)
        {
            Assert.Equal(TimescaleSupport.RollupViews.Single(r => r.View == daily).Source, source);
            Assert.DoesNotContain(TimescaleSupport.FrozenRollupAggregates, f => f.View == daily);
        }

        var names = order.Select(p => p.Daily).ToList();
        Assert.Contains((TimescaleSupport.QueryStoreStatsDayGrainDailyView, TimescaleSupport.QueryStoreStatsIntervalDailyView), order);
        Assert.True(
            names.IndexOf(TimescaleSupport.QueryStoreStatsIntervalDailyView) < names.IndexOf(TimescaleSupport.QueryStoreStatsDayGrainDailyView),
            "the interval daily must be healed before the day-grain daily built on it");

        /* Structurally: every daily whose source is itself a daily sits after every daily whose source is not. */
        var dailyNames = order.Select(p => p.Daily).ToHashSet(StringComparer.Ordinal);
        var lastOnHourly = order.Select((p, i) => (p, i)).Where(x => !dailyNames.Contains(x.p.Source)).Max(x => x.i);
        var firstOnDaily = order.Select((p, i) => (p, i)).Where(x => dailyNames.Contains(x.p.Source)).Min(x => x.i);
        Assert.True(lastOnHourly < firstOnDaily);
    }

    /* ─────────────── the decision ─────────────── */

    [Theory]
    [InlineData(50L, 48L, true)]     // both hold rows, the daily is short: rebuild it
    [InlineData(50L, null, false)]   // source rows, no daily row: the hole scan owns it
    [InlineData(null, 48L, false)]   // daily row, no source rows: the daily may be the only copy left
    [InlineData(50L, 50L, false)]    // equal: nothing to do
    [InlineData(48L, 50L, false)]    // the daily holds MORE than its source: never shrunk
    [InlineData(null, null, false)]
    public void PartialDayNeedsRefresh_RefreshesOnlyADailyThatHoldsFewerSamplesThanItsSource(long? source, long? daily, bool expected)
    {
        Assert.Equal(expected, TimescaleSupport.PartialDayNeedsRefresh(source, daily));
    }

    /* ─────────────── the day window ─────────────── */

    [Fact]
    public void PartialDailyHealDays_StartsTheDayAfterTheSourcesOldestBucket_WhereverInThatDayItSits()
    {
        var now = Day.AddDays(20);
        var expectedFirst = Day.AddDays(1);

        /* Mid-day, and exactly at midnight: both start the day after. */
        Assert.Equal(expectedFirst, TimescaleSupport.PartialDailyHealDays(Day.AddHours(13), now)[0]);
        Assert.Equal(expectedFirst, TimescaleSupport.PartialDailyHealDays(Day, now)[0]);
        Assert.Equal(expectedFirst, TimescaleSupport.PartialDailyHealDays(Day.AddHours(23).AddMinutes(59), now)[0]);

        /* The next hour past the boundary is the next day's, so the window moves with it. */
        Assert.Equal(Day.AddDays(2), TimescaleSupport.PartialDailyHealDays(Day.AddDays(1).AddHours(1), now)[0]);
    }

    [Fact]
    public void PartialDailyHealDays_StopsBeforeTheDailyPolicysOwnWindow_ExclusiveOfItsFirstDay()
    {
        var oldest = Day;
        var now = Day.AddDays(12).AddHours(15);

        /* Today is Day+12; its policy window starts at Day+8; the last day the heal may compare is Day+7. */
        var days = TimescaleSupport.PartialDailyHealDays(oldest, now);
        Assert.Equal(Day.AddDays(7), days[^1]);
        Assert.Equal(Enumerable.Range(1, 7).Select(i => Day.AddDays(i)), days);
        Assert.DoesNotContain(Day.AddDays(8), days);

        /* One tick before midnight it is still the previous day's window: one fewer day. */
        var justBeforeMidnight = TimescaleSupport.PartialDailyHealDays(oldest, Day.AddDays(12).AddTicks(-1));
        Assert.Equal(Day.AddDays(6), justBeforeMidnight[^1]);

        /* At midnight exactly it is the new day's window: one more. */
        var atMidnight = TimescaleSupport.PartialDailyHealDays(oldest, Day.AddDays(13));
        Assert.Equal(Day.AddDays(8), atMidnight[^1]);
    }

    [Fact]
    public void PartialDailyHealDays_HasNothingToWalk_WhenTheSourceIsEmptyOrTheOldestBucketIsInsideTheWindow()
    {
        var now = Day.AddDays(12).AddHours(15);

        Assert.Empty(TimescaleSupport.PartialDailyHealDays(null, now));
        Assert.Empty(TimescaleSupport.PartialDailyHealDays(now.AddHours(-1), now));

        /* Oldest bucket on Day+7: the day after it, Day+8, is the first day of the policy window, so nothing is left. */
        Assert.Empty(TimescaleSupport.PartialDailyHealDays(Day.AddDays(7).AddHours(6), now));

        /* One day earlier leaves exactly one day to walk: Day+7. */
        Assert.Equal(new[] { Day.AddDays(7) }, TimescaleSupport.PartialDailyHealDays(Day.AddDays(6).AddHours(6), now));
    }

    /* ─────────────── the comparison statement ─────────────── */

    [Fact]
    public void PartialDailyDaySamplesSql_ReadsTheMaterializations_BehindAnOffsetZeroFence_AndSumsSampleCount()
    {
        var sql = TimescaleSupport.PartialDailyDaySamplesSql(("_timescaledb_internal", "_materialized_hypertable_11"), ("_timescaledb_internal", "_materialized_hypertable_22"));

        Assert.Contains("\"_timescaledb_internal\".\"_materialized_hypertable_11\"", sql, StringComparison.Ordinal);
        Assert.Contains("\"_timescaledb_internal\".\"_materialized_hypertable_22\"", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("collect.", sql, StringComparison.Ordinal);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(sql, "OFFSET 0").Count);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(sql, @"sum\(\w\.sample_count\)").Count);

        /* The daily side is read first and gates the source side, so a day with no daily row costs one probe. */
        Assert.True(sql.IndexOf("_materialized_hypertable_22", StringComparison.Ordinal) < sql.IndexOf("_materialized_hypertable_11", StringComparison.Ordinal));
        Assert.Contains("CASE WHEN d.samples IS NULL THEN NULL", sql, StringComparison.Ordinal);
    }

    /* ─────────────── the seam chase after the dependent refresh ─────────────── */

    private static readonly string SuccessorDaily = TimescaleSupport.QueryStatsIntervalDailyView;

    /* The chase range a closed seam range [seamStart, seamEnd) gets at `now`, exactly as the seam loop asks for it. */
    private static (DateTime Start, DateTime End) ChaseRange(DateTime seamStart, DateTime seamEnd, DateTime now) =>
        TimescaleSupport.ChainedDailyRange(
            seamStart, seamEnd, now - TimescaleSupport.DailyRefreshStartSpan,
            TimescaleSupport.MaterializationHoleRepairCapBuckets(TimescaleSupport.DailyBucket))!.Value;

    private static int DaysIn(System.Collections.Generic.IEnumerable<(DateTime Start, DateTime End)> ranges) =>
        ranges.Sum(r => (int)((r.End - r.Start).Ticks / TimescaleSupport.DailyBucket.Ticks));

    [Fact]
    public void ChaseRangesAfterRefresh_DaysTheDependentRefreshAlreadyRefreshed_AreNotChasedAgain_AndEveryDayIsCountedOnce()
    {
        /* A closed seam range over four old days, Day to Day+3. The chase is capped to one policy window of buckets,
           four, so it holds all of them. The daily held a bucket for Day, Day+1 and Day+3 but not Day+2, so the
           dependent refresh forced those three; only the chase can materialize Day+2. */
        var now = Day.AddDays(30);
        var chase = ChaseRange(Day.AddHours(5), Day.AddDays(3).AddHours(7), now);
        Assert.Equal((Day, Day.AddDays(4)), chase);

        var refreshed = new[]
        {
            (SuccessorDaily, Day),
            (SuccessorDaily, Day.AddDays(1)),
            (SuccessorDaily, Day.AddDays(3)),
            /* The daily chained behind it refreshed the same days; the chase never reads those pairs. */
            (TimescaleSupport.QueryStoreStatsDayGrainDailyView, Day),
            (TimescaleSupport.QueryStoreStatsDayGrainDailyView, Day.AddDays(1)),
            (TimescaleSupport.QueryStoreStatsDayGrainDailyView, Day.AddDays(2)),
            (TimescaleSupport.QueryStoreStatsDayGrainDailyView, Day.AddDays(3)),
        };

        var left = TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, refreshed);

        /* Only the one day the refresh did not reach is left to the chase. */
        Assert.Equal(new[] { (Day.AddDays(2), Day.AddDays(3)) }, left);

        /* No day the refresh forced is chased a second time... */
        var chasedDays = left.SelectMany(r => Enumerable.Range(0, (int)((r.End - r.Start).Ticks / TimescaleSupport.DailyBucket.Ticks)).Select(i => r.Start.AddDays(i))).ToArray();
        var refreshedDays = refreshed.Where(p => p.Item1 == SuccessorDaily).Select(p => p.Item2).ToArray();
        Assert.Empty(chasedDays.Intersect(refreshedDays));

        /* ...and the days counted for the successor daily (the days the refresh forced plus the days the chase
           runs) are its distinct days, each once. Before the fix the chase ran all three of its days again. */
        var counted = refreshedDays.Length + DaysIn(left);
        var distinct = refreshedDays.Union(chasedDays).Distinct().Count();
        Assert.Equal(4, distinct);
        Assert.Equal(distinct, counted);
    }

    [Fact]
    public void ChaseRangesAfterRefresh_EveryDayRefreshed_LeavesNothingToChase()
    {
        var now = Day.AddDays(30);
        var chase = ChaseRange(Day.AddHours(5), Day.AddDays(2).AddHours(7), now);
        var refreshed = new[] { (SuccessorDaily, Day), (SuccessorDaily, Day.AddDays(1)), (SuccessorDaily, Day.AddDays(2)) };

        Assert.Empty(TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, refreshed));
    }

    [Fact]
    public void ChaseRangesAfterRefresh_NothingRefreshed_LeavesTheWholeChaseRange()
    {
        var now = Day.AddDays(30);
        var chase = ChaseRange(Day.AddHours(5), Day.AddDays(2).AddHours(7), now);

        /* The catch-up chase and a range the refresh found no bucket for both take this shape: nothing skipped. */
        Assert.Equal(new[] { chase }, TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, Array.Empty<(string, DateTime)>()));
    }

    [Fact]
    public void ChaseRangesAfterRefresh_APairForAnotherDailyOrADayOutsideTheChase_ChangesNothing()
    {
        /* The refresh has no clip to the daily policy's 4-day window, the chase does: a refreshed day newer than
           the window is not in the chase range at all, and a pair for another daily is not this daily's day. */
        var now = Day.AddDays(30);
        var chase = ChaseRange(Day.AddDays(23).AddHours(5), Day.AddDays(28).AddHours(7), now);
        Assert.Equal((Day.AddDays(23), Day.AddDays(26)), chase);

        var refreshed = new[]
        {
            (SuccessorDaily, Day.AddDays(27)),
            (SuccessorDaily, Day.AddDays(28)),
            (TimescaleSupport.QueryStoreStatsCorrectedDailyView, Day.AddDays(25)),
        };

        var left = TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, refreshed);

        Assert.Equal(new[] { chase }, left);
        Assert.Equal(3, DaysIn(left));
    }

    [Fact]
    public void ChaseRangesAfterRefresh_AnEdgeDayRefreshed_ShrinksTheRangeFromThatEnd()
    {
        var now = Day.AddDays(30);
        var chase = ChaseRange(Day.AddHours(5), Day.AddDays(2).AddHours(7), now);

        var firstDone = TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, new[] { (SuccessorDaily, Day) });
        Assert.Equal(new[] { (Day.AddDays(1), Day.AddDays(3)) }, firstDone);

        var lastDone = TimescaleSupport.ChaseRangesAfterRefresh(chase, SuccessorDaily, new[] { (SuccessorDaily, Day.AddDays(2)) });
        Assert.Equal(new[] { (Day, Day.AddDays(2)) }, lastDone);
    }
}
