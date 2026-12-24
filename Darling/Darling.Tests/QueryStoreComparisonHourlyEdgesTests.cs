/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static PerformanceMonitor.Darling.Viewer.QueryStoreComparisonHourlyEdges;

namespace Darling.Tests;

/// <summary>
/// #11493: how a comparison window <c>(lo, hi]</c> splits into the whole hours the hourly rollup answers and the ranges the wide table answers.
/// An off-by-one hour here double-counts or drops a row silently, so each boundary rule has its own case.
/// </summary>
public sealed class QueryStoreComparisonHourlyEdgesTests
{
    private static DateTime At(int day, int hour, int minute = 0) => new(2026, 9, day, hour, minute, 0, DateTimeKind.Unspecified);

    private static DateTime[] Hours(int day, int from, int through) =>
        Enumerable.Range(from, through - from + 1).Select(h => At(day, h)).ToArray();

    [Fact]
    public void AnOnTheHourLo_StartsTheRollupAtTheNextHour_AndLeavesTheWholeHourItStartsToTheWideTable()
    {
        /* A wide row stamped exactly at lo is outside (lo, hi], and the hour that starts at lo holds it: that hour must not come from the rollup (a ceil(lo) start would read it). */
        var plan = Segment(At(20, 10), At(20, 14, 30), Hours(20, 10, 14));

        Assert.NotNull(plan);
        Assert.Equal(new[] { At(20, 11), At(20, 12), At(20, 13) }, plan!.SummaryHours);
        Assert.Equal(
            new[]
            {
                new WideRange(At(20, 10), StartInclusive: false, At(20, 11), EndInclusive: false),
                new WideRange(At(20, 14), StartInclusive: true, At(20, 14, 30), EndInclusive: true),
            },
            plan.WideRanges);
    }

    [Fact]
    public void AnOffTheHourLo_StartsTheRollupAtTheNextWholeHour()
    {
        var plan = Segment(At(20, 10, 20), At(20, 14, 30), Hours(20, 10, 14));

        Assert.Equal(new[] { At(20, 11), At(20, 12), At(20, 13) }, plan!.SummaryHours);
        Assert.Equal(new WideRange(At(20, 10, 20), false, At(20, 11), false), plan.WideRanges[0]);
    }

    [Fact]
    public void AnOnTheHourHi_EndsTheRollupAtThatHour_AndReadsTheRowsAtExactlyHiFromTheWideTable()
    {
        /* The window includes collection_time = hi, and that row is in the hour that starts at hi: the rollup stops one hour short and the wide table reads [hi, hi]. */
        var plan = Segment(At(20, 10, 20), At(20, 14), Hours(20, 10, 14));

        Assert.Equal(new[] { At(20, 11), At(20, 12), At(20, 13) }, plan!.SummaryHours);
        Assert.Equal(new WideRange(At(20, 14), StartInclusive: true, At(20, 14), EndInclusive: true), plan.WideRanges.Last());
    }

    [Fact]
    public void AStaleMiddleHour_IsReadFromTheWideTable_BetweenTwoRollupStretches()
    {
        var valid = new[] { At(20, 11), At(20, 12), At(20, 14) };
        var plan = Segment(At(20, 10, 20), At(20, 15, 10), valid);

        Assert.Equal(valid, plan!.SummaryHours);
        Assert.Equal(
            new[]
            {
                new WideRange(At(20, 10, 20), false, At(20, 11), false),
                new WideRange(At(20, 13), true, At(20, 14), false),
                new WideRange(At(20, 15), true, At(20, 15, 10), true),
            },
            plan.WideRanges);
    }

    [Fact]
    public void AStaleLastCandidateHour_AndAStaleFirstOne_MergeIntoTheEdgeRanges()
    {
        var plan = Segment(At(20, 10, 20), At(20, 15, 10), new[] { At(20, 12), At(20, 13) });

        Assert.Equal(new[] { At(20, 12), At(20, 13) }, plan!.SummaryHours);
        Assert.Equal(
            new[]
            {
                new WideRange(At(20, 10, 20), false, At(20, 12), false),
                new WideRange(At(20, 14), true, At(20, 15, 10), true),
            },
            plan.WideRanges);
    }

    [Fact]
    public void WithNoValidHourInTheWindow_ThereIsNoPlan_AndTheStatementStaysToday()
    {
        /* Nothing valid, a window inside one hour, a window with no whole hour, and valid hours that lie outside [floor(lo)+1h, floor(hi)) all answer null. */
        Assert.Null(Segment(At(20, 10, 20), At(20, 15, 10), Array.Empty<DateTime>()));
        Assert.Null(Segment(At(20, 10, 20), At(20, 10, 40), Hours(20, 9, 11)));
        Assert.Null(Segment(At(20, 10, 20), At(20, 11, 40), Hours(20, 10, 12)));
        Assert.Null(Segment(At(20, 10, 20), At(20, 15, 10), new[] { At(20, 10), At(20, 15), At(20, 16) }));
    }

    [Fact]
    public void ThePlansParameters_MatchTheStatementsPlaceholders_ForEachMixOfWindows()
    {
        var current = Segment(At(20, 10, 20), At(20, 15, 10), new[] { At(20, 11), At(20, 12), At(20, 14) });
        var baseline = Segment(At(19, 10), At(19, 14), Hours(19, 11, 13));
        var margin = TimeSpan.FromHours(3);

        foreach (var (currentPlan, baselinePlan) in new[] { (current, baseline), (current, null), (null, baseline) })
        {
            var (sql, parameters) = ViewerDataService.QueryStoreComparisonHourlySql(
                true, margin, currentPlan, true, margin, baselinePlan);

            /* Every supplied parameter is referenced, and every placeholder past $6 has a value: PostgreSQL refuses a statement otherwise. */
            var highest = Regex.Matches(sql, @"\$(\d+)").Select(m => int.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture)).Max();
            Assert.Equal(6 + parameters.Count, highest);
        }
    }
}
