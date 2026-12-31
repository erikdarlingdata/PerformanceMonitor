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
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static PerformanceMonitor.Darling.Viewer.QueryStoreComparisonHourlyEdges;

namespace Darling.Tests;

/// <summary>
/// #11493: how a comparison window <c>[lo, hi)</c> splits into the whole hours the hourly rollup answers and the ranges the wide table answers.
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
        /* The hour that starts at lo holds the last snapshots of the interval before the window: that hour must not come from the rollup (a ceil(lo) start would read it). */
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

    /// <summary>#13853: a slow comparison's log line times the window's read and the rows' read apart, and a range with no finished interval reads no rows.</summary>
    [Fact]
    public async Task ASlowComparison_NamesBothOfItsReads()
    {
        async Task<string> LineAsync(DateTime windowEnd)
        {
            var timer = new ViewerLoadTimer(0);
            QueryStoreFinishedIntervals.Window? seen = null;
            await ViewerServerTab.ReadFinishedComparisonAsync(
                timer, () => Task.FromResult(new QueryStoreFinishedIntervals.Window(At(20, 10), windowEnd, false)), window => seen = window,
                _ => Task.FromResult(new List<PerformanceMonitor.Ui.QueryStatsComparisonItem>()));
            Assert.Equal(windowEnd, seen?.End);
            return timer.Finish("Queries")!;
        }

        var both = await LineAsync(At(20, 12));
        Assert.Contains("comparison window read ", both, StringComparison.Ordinal);
        Assert.Contains("comparison read ", both, StringComparison.Ordinal);
        Assert.DoesNotContain("comparison read ", await LineAsync(At(20, 10)), StringComparison.Ordinal);
    }

    /// <summary>
    /// #13342: a compared window ends at the last border that a collection ran after, and starts the picked length before it, on a border too.
    /// Times are minutes of one day. <paramref name="intervalStart"/> is where the newest collection saw an interval start, -1 for not known.
    /// <paramref name="other"/> is the length of a second database, and <paramref name="leftOut"/> the databases that are not compared.
    /// </summary>
    [Theory]
    [InlineData(60, 1, -1, 954, 1014, 1012, 900, 960, "")] // 15:54 to 16:54, collected at 16:52
    [InlineData(60, 1, -1, 954, 1014, 958, 840, 900, "")] // the last collection was at 15:58: the 15:00 interval was still open then
    [InlineData(60, 1, -1, 900, 960, 1012, 900, 960, "")] // ends on a border in the past
    [InlineData(60, 1, -1, 900, 960, 958, 840, 900, "")] // the same end, with no collection after it yet
    [InlineData(60, 1, 990, 954, 1014, 1012, 930, 990, "")] // borders on the half hour
    [InlineData(15, 1, -1, 954, 1014, 1012, 945, 1005, "")]
    [InlineData(10, 15, -1, 917, 977, 977, 900, 960, "")] // 16:15 is no border of the 10-minute intervals
    [InlineData(10, 15, 970, 917, 977, 977, 900, 960, "")] // the same with both borders seen
    [InlineData(37, 60, -1, 954, 1014, 1012, 900, 960, "")] // an interval that was cut short
    [InlineData(60, 1440, -1, 954, 1014, 1012, 900, 960, "other")] // a day beside an hour is left out
    [InlineData(1440, 1, -1, 954, 1014, 1012, 952, 1012, "d")]
    [InlineData(1440, 1440, -1, 954, 1014, 1012, 0, 0, "")] // days only: none starts in the hour before midnight
    [InlineData(1440, 1440, -1, -1146, 1014, 1012, -1440, 0, "")] // 36 hours hold one whole day
    [InlineData(60, 1, -1, 954, 1014, 840, 840, 840, "")] // the collector stopped at 14:00: its last interval is not of the picked range
    [InlineData(60, 1, -1, -426, 1014, 300, -1140, 300, "")] // a day, and the collector stopped inside it
    [InlineData(60, 1, -1, -426, 1014, -440, -480, -480, "")] // a day, and the collector stopped before it
    [InlineData(0, 0, -1, 954, 1014, 1012, 900, 960, "")] // no length stored: Query Store's default of an hour
    public void AComparedWindow_HoldsFinishedIntervalsOnly(
        int length, int other, int intervalStart, int start, int end, int collected, int expectedStart, int expectedEnd, string leftOut)
    {
        DateTime Minute(int minute) => At(20, 0).AddMinutes(minute);
        DateTime? seen = intervalStart < 0 ? null : Minute(intervalStart);
        var known = length > 0;
        var lengths = known ? new Dictionary<string, long> { ["d"] = length, ["other"] = other } : [];
        QueryStoreFinishedIntervals.Sample[] samples = known ? [new("d", seen, null), new("other", Minute(collected - collected % other), null)] : [new("d", seen, null)];
        /* The run's rows carry its exact start, and the one from the log can be seconds late. */
        var newest = QueryStoreFinishedIntervals.NewestCollection(Minute(collected).AddSeconds(5), Minute(collected));
        Assert.Equal(Minute(collected), newest);
        var window = QueryStoreFinishedIntervals.Resolve(Minute(start), Minute(end), newest, lengths, samples);

        Assert.Equal((Minute(expectedStart), Minute(expectedEnd)), (window.Start, window.End));
        Assert.Equal(expectedEnd > expectedStart, window.HasInterval);
        Assert.Equal(expectedEnd < end, window.Moved);
        Assert.Equal(leftOut, string.Join(",", window.LeftOut));
        Assert.Equal(leftOut, string.Join(",", window.Excluded));
    }

    /// <summary>
    /// #13437: the interval length is each period's own, and the window has the borders of both. A database that the newest run failed to read ends at the last
    /// border before its own last read. Times are minutes of one day, and the newest run is at 16:52.
    /// </summary>
    [Theory]
    [InlineData(15, 60, 954, 1014, 900, 960, null, 0, "")] // 15:54 to 16:54 against a day with intervals of an hour
    [InlineData(15, 60, 615, 645, 600, 600, null, 0, "changed")] // 10:15 to 10:45: no whole hour is in it
    [InlineData(60, 15, 615, 645, 600, 600, null, 0, "")] // no interval of the range's own length either
    [InlineData(60, 60, 954, 1014, 900, 960, 950, 900, "own last")] // read at 15:50, before the border at 16:00
    [InlineData(60, 60, 954, 1014, 900, 960, 965, 0, "")] // read at 16:05, after it
    [InlineData(60, 60, 954, 1014, 900, 960, -1, 0, "read late enough")] // never read
    public void AComparedWindow_HasTheBordersOfBothPeriods_AndOfEachDatabasesOwnLastRead(
        int now, int before, int start, int end, int expectedStart, int expectedEnd, int? lateRead, int lateEnd, string note)
    {
        DateTime Minute(int minute) => At(20, 0).AddMinutes(minute);
        static QueryStoreFinishedIntervals.Period Of(int length) => new(new Dictionary<string, long> { ["d"] = length, ["late"] = length }, []);
        var lastReads = new Dictionary<string, DateTime?>();
        if (lateRead is { } read)
        {
            lastReads["late"] = read < 0 ? null : Minute(read);
        }

        var window = QueryStoreFinishedIntervals.Resolve(Minute(start), Minute(end), Minute(1012), [Of(now), Of(before)], lastReads);

        Assert.Equal((Minute(expectedStart), Minute(expectedEnd)), (window.Start, window.End));
        Assert.Equal(lateEnd == 0 ? [] : [Minute(lateEnd)], window.Late.Select(group => group.End));
        Assert.Equal(lateEnd > 0 || lateRead == -1 ? ["late"] : [], window.Excluded);
        var said = window.Describe(time => "");
        Assert.True(window.HasInterval || said.StartsWith(window.NoIntervalText, StringComparison.Ordinal), said);
        Assert.All(new[] { "changed", "own last", "read late enough" }, words => Assert.Equal(words == note, said.Contains(words, StringComparison.Ordinal)));
    }
}
