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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: the PerfCast v2 resize engine on seeded hours. The lookback starts at <see cref="Start"/>, every hour is whole (60 sampled
/// minutes and 60 minutes of query stats) unless a test says otherwise, CPU count readings are taken every 15 minutes, and the
/// lookahead is 28 days. Every series is deterministic.
/// </summary>
public sealed class PerfCastResizeEngineTests
{
    private static readonly DateTime Start = new(2026, 11, 2, 0, 0, 0, DateTimeKind.Utc);
    private const double Limit = 80.0;

    /// <summary><paramref name="count"/> whole hours from <paramref name="from"/>.</summary>
    private static IEnumerable<ResizeLookbackHour> Run(
        DateTime from, int count, double mean, double p95, double? cpuSeconds, double? executions, int? queryMinutes = 60) =>
        Enumerable.Range(0, count).Select(i => new ResizeLookbackHour(from.AddHours(i), 60, mean, p95, cpuSeconds, executions, queryMinutes));

    /// <summary>A CPU count reading every 15 minutes from an hour before <see cref="Start"/> for 400 hours: <paramref name="first"/>, then
    /// each switch's count from its time on.</summary>
    private static List<CpuCountSample> Readings(int first, params (DateTime At, int To)[] switches) =>
        Enumerable.Range(0, 400 * 4).Select(i => Start.AddHours(-1).AddMinutes(15 * i)).Select(t =>
            new CpuCountSample(t, switches.Where(s => s.At <= t).Select(s => s.To).DefaultIfEmpty(first).Last())).ToList();

    private static T Present<T>(T? value) where T : class
    {
        Assert.NotNull(value);
        return value;
    }

    private static ResizeResult Compute(
        IEnumerable<ResizeLookbackHour> hours, List<CpuCountSample>? counts = null, int? today = 8, double? peak = 50.0,
        double multiplier = 1.0, bool loadCheckPassed = true, bool p95FitHolds = true, bool lowConfidence = false, double limit = Limit,
        double? todayPeak = null) =>
        ResizeEngine.Compute(new ResizeRequest(
            hours.ToList(), counts ?? Readings(8), today, peak, multiplier, limit, loadCheckPassed, p95FitHolds, lowConfidence, 28, todayPeak));

    [Fact]
    public void ACountChange_SplitsTheHistoryIntoTwoBoxes_AndEachSideReadsOnlyItsOwnHours()
    {
        /* 101 hours on 8 CPUs, a switch to 16 CPUs at 05:40 in the hour after them, then 50 hours on 16 CPUs, each side at its own load.
           The 8 CPU side's hourly 95th percentiles run 0 to 100, so its continuous 95th percentile is 95. The switch hour is at 99% and
           holds both counts, so it is on neither side: any hour read on the wrong side moves a count, a percentile or a rate. */
        var small = Enumerable.Range(0, 101).Select(i => new ResizeLookbackHour(Start.AddHours(i), 60, 60.0, i, 1000.0, 10000.0, 60));
        var mixed = Run(Start.AddHours(101), 1, 99.0, 99.0, 9999.0, 99999.0);
        var big = Run(Start.AddHours(102), 50, 30.0, 35.0, 1100.0, 20000.0);

        var result = Compute(small.Concat(mixed).Concat(big), Readings(8, (Start.AddHours(101).AddMinutes(40), 16)), today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        Assert.Null(result.Gap);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(102), resize.ChangedAtUtc);
        Assert.Empty(resize.OlderChanges);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(100), 101, 95.0, 60.0, 101, 6060, 1000.0, 10000.0, 100.0, 0, null, 0, null), resize.Before);
        Assert.Equal(new ResizeSide(16, Start.AddHours(102), Start.AddHours(151), 50, 35.0, 30.0, 50, 3000, 1100.0, 20000.0, 55.0, 0, null, 0, null), resize.After);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1), result.HoursLeftOut);
        Assert.Equal(151, result.CountedHours);
        Assert.Equal(
            "CPU count went from 8 to 16, first counted on 16 CPUs at 11-06 06:00 UTC. "
            + "On 8 CPUs (11-02 00:00 through the hour ending 11-06 05:00 UTC, 101 hours), at 10,000 executions per hour, SQL Server CPU was 95% of the box at the 95th percentile and 60% on average, and query CPU 1,000 seconds per hour and 100 ms per execution. "
            + "On 16 CPUs (11-06 06:00 through the hour ending 11-08 08:00 UTC, 50 hours), at 20,000 executions per hour, SQL Server CPU was 35% of the box at the 95th percentile and 30% on average, and query CPU 1,100 seconds per hour and 55 ms per execution. "
            + "The two windows' workloads can differ, so each side's figures are shown at its own load. "
            + "1 hour holds a CPU count change and is left out, so no hour is read on a mix of two counts.",
            result.Sentence);
    }

    [Fact]
    public void ACountChangeAndBackInsideOneHour_LeavesThatHourOut_AndIsNotReadAsNoChange()
    {
        // 8 CPUs, 16 from 50:10 and 8 again from 50:50: hour 50 holds both changes, and every reading that places hour 50 by its end says 8.
        var hours = Run(Start, 100, 30.0, 40.0, 1000.0, 10000.0);
        var counts = Readings(8, (Start.AddHours(50).AddMinutes(10), 16), (Start.AddHours(50).AddMinutes(50), 8));

        var result = Compute(hours, counts, peak: 60.0);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1), result.HoursLeftOut);
        Assert.Equal(99, result.CountedHours);
        Assert.StartsWith("No CPU count change in the lookback has counted hours on both sides: 1 hour holds a change and is left out. ", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ThreeCounts_CompareOnlyTheNewestChange_AndReportTheOlderCount()
    {
        var history = Run(Start, 30, 90.0, 95.0, 500.0, 5000.0)
            .Concat(Run(Start.AddHours(30), 40, 50.0, 60.0, 600.0, 6000.0))
            .Concat(Run(Start.AddHours(70), 20, 25.0, 30.0, 700.0, 7000.0));
        var counts = Readings(4, (Start.AddHours(30).AddMinutes(40), 8), (Start.AddHours(70).AddMinutes(40), 16));

        var result = Compute(history, counts, today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(71), resize.ChangedAtUtc);
        Assert.Equal(8, resize.Before.CpuCount);
        Assert.Equal(39, resize.Before.Hours);
        Assert.Equal(Start.AddHours(31), resize.Before.FirstHourUtc);
        Assert.Equal(60.0, resize.Before.P95Percent);
        Assert.Equal(6000.0, resize.Before.ExecutionsPerHour);
        Assert.Equal(16, resize.After.CpuCount);
        Assert.Equal(19, resize.After.Hours);
        var older = Assert.Single(resize.OlderChanges);
        Assert.Equal(new CpuCountChange(Start.AddHours(31), 4, 8), older);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 2), result.HoursLeftOut);
        Assert.EndsWith(" 1 older CPU count change (4 to 8 by 11-03 07:00 UTC) is not compared: only the newest is. 2 hours hold a CPU count change and are left out, so no hour is read on a mix of two counts.", result.Sentence);
    }

    [Fact]
    public void NoResize_AndAFailedLoadCheck_CannotBeSized_WithNoNumber()
    {
        // The projected peak is 120% of today's 8 CPUs, so a gap at 1.3x would be sized if the load check were not read. No 1x peak is
        // passed, so no gap at today's queries is given either.
        var result = Compute(Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0), peak: 120.0, multiplier: 1.3, loadCheckPassed: false);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Null(result.TodayGap);
        Assert.Null(result.Resize);
        Assert.Equal(
            "No CPU count change is in the lookback. The capacity gap in cores at 1.3x queries cannot be sized from this data: the server did not pass the per-server load check, so CPU is not known to scale with its load.",
            result.Sentence);
    }

    [Fact]
    public void AFailedLoadCheck_AtAMultiplier_GivesTodaysGapBesideIt_NeverAsTheMultipliers()
    {
        // With the check failed the projection is at 1x: its 100% peak at today's queries needs 10 of 8 CPUs, and the 1.3x gap is withheld.
        var result = Compute(Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0), peak: 100.0, multiplier: 1.3, loadCheckPassed: false, todayPeak: 100.0);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal(new CoresGap(8, 1.0, 100.0, 10, 2), result.TodayGap);
        Assert.False(result.LowConfidence);
        Assert.Equal(
            "No CPU count change is in the lookback. The capacity gap in cores at 1.3x queries cannot be sized from this data: the server did not pass the per-server load check, so CPU is not known to scale with its load. "
            + "At today's queries, projected SQL Server CPU needs about 2 more cores, 10 in all against today's 8, to keep its peak within 4 weeks (100% of today's box) at or under the 80% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory.",
            result.Sentence);
    }

    [Fact]
    public void AFailedLoadCheck_AtTodaysQueries_SizesTheAnswersOwnGap_WithNoDuplicate()
    {
        var result = Compute(Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0), peak: 120.0, multiplier: 1.0, loadCheckPassed: false, todayPeak: 120.0);

        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Equal(new CoresGap(8, 1.0, 120.0, 12, 4), result.Gap);
        Assert.Null(result.TodayGap);
        Assert.Equal(
            "No CPU count change is in the lookback. At today's queries, projected SQL Server CPU needs about 4 more cores, 12 in all against today's 8, to keep its peak within 4 weeks (120% of today's box) at or under the 80% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory.",
            result.Sentence);
    }

    [Fact]
    public void AWeak95thPercentileFit_AtAMultiplierOverOne_GivesTodaysGapBesideIt()
    {
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();

        var withToday = Compute(hours, peak: 120.0, multiplier: 1.3, p95FitHolds: false, todayPeak: 90.0);
        var lowToday = Compute(hours, peak: 120.0, multiplier: 1.3, p95FitHolds: false, todayPeak: 90.0, lowConfidence: true);
        var noToday = Compute(hours, peak: 120.0, multiplier: 1.3, p95FitHolds: false, todayPeak: null);
        var nanToday = Compute(hours, peak: 120.0, multiplier: 1.3, p95FitHolds: false, todayPeak: double.NaN);

        Assert.Equal(ResizeEngine.StateCannotBeSized, withToday.State);
        Assert.Null(withToday.Gap);
        Assert.Equal(new CoresGap(8, 1.0, 90.0, 9, 1), withToday.TodayGap);
        Assert.StartsWith(
            "No CPU count change is in the lookback. The capacity gap in cores at 1.3x queries cannot be sized from this data: the hourly 95th percentile's own fit against batch requests misses the busiest 20%, so its projected peak at 1.3x queries is not known. At today's queries, projected SQL Server CPU needs about 1 more core, 9 in all against today's 8,",
            withToday.Sentence, StringComparison.Ordinal);
        Assert.True(lowToday.LowConfidence);
        Assert.EndsWith(" The CPU projection is low confidence (for example after a collection gap), so the gap is too.", lowToday.Sentence, StringComparison.Ordinal);
        Assert.Null(noToday.TodayGap);
        Assert.False(noToday.LowConfidence);
        Assert.Null(nanToday.TodayGap);
        Assert.Equal(noToday.Sentence, nanToday.Sentence);
    }

    [Fact]
    public void AWeak95thPercentileFit_NamesThePartOfItsCheckThatFailed_InTheNotSizedSentence()
    {
        // #10852: the request carries which half of the 95th percentile fit's check failed. Its slope gives the slope's words, both give
        // both, and the busiest hours and the default give the busiest hours' words.
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();
        string At(P95FitFailure failure) => ResizeEngine.Compute(new ResizeRequest(
            hours, Readings(8), 8, 120.0, 1.3, Limit, true, false, false, 28, 90.0, null, failure)).Sentence;
        const string Lead = "No CPU count change is in the lookback. The capacity gap in cores at 1.3x queries cannot be sized from this data: ";

        Assert.StartsWith(
            Lead + "the hourly 95th percentile does not rise with batch requests, so its projected peak at 1.3x queries is not known. At today's queries,",
            At(P95FitFailure.Slope), StringComparison.Ordinal);
        Assert.StartsWith(
            Lead + "the hourly 95th percentile does not rise with batch requests, and its own fit misses the busiest 20%, so its projected peak at 1.3x queries is not known.",
            At(P95FitFailure.Both), StringComparison.Ordinal);
        Assert.StartsWith(
            Lead + "the hourly 95th percentile's own fit against batch requests misses the busiest 20%, so its projected peak at 1.3x queries is not known.",
            At(P95FitFailure.BusiestHours), StringComparison.Ordinal);
        Assert.Equal(At(P95FitFailure.BusiestHours), At(P95FitFailure.None));
    }

    [Fact]
    public void AWeak95thPercentileFit_AtAMultiplierUnderOne_GivesTodaysGapBesideIt_NeverANoGapFromTheRejectedSlope()
    {
        // A modelled traffic drop: the load check passed, the 95th percentile's fit failed, and the rejected slope lowers the 0.5x peak
        // to 45%, under the 80% limit, while today's 100% peak needs 10 of 8 CPUs.
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();

        var half = Compute(hours, peak: 45.0, multiplier: 0.5, p95FitHolds: false, todayPeak: 100.0);
        var atOne = Compute(hours, peak: 45.0, multiplier: 1.0, p95FitHolds: false, todayPeak: 100.0);

        Assert.Equal(ResizeEngine.StateCannotBeSized, half.State);
        Assert.Null(half.Gap);
        Assert.Equal(new CoresGap(8, 1.0, 100.0, 10, 2), half.TodayGap);
        Assert.StartsWith(
            "No CPU count change is in the lookback. The capacity gap in cores at 0.5x queries cannot be sized from this data: the hourly 95th percentile's own fit against batch requests misses the busiest 20%, so its projected peak at 0.5x queries is not known. At today's queries, projected SQL Server CPU needs about 2 more cores, 10 in all against today's 8,",
            half.Sentence, StringComparison.Ordinal);

        // At 1x the projection has no shift, so the weak fit withholds nothing and the answer sizes its own peak.
        Assert.Equal(ResizeEngine.StateNoGap, atOne.State);
        Assert.Equal(new CoresGap(8, 1.0, 45.0, 8, 0), atOne.Gap);
        Assert.Null(atOne.TodayGap);
    }

    [Theory]
    [InlineData(1.001, "at 1.001x queries")]
    [InlineData(1.004, "at 1.004x queries")]
    [InlineData(0.999, "at 0.999x queries")]
    [InlineData(1.3, "at 1.3x queries")]
    [InlineData(0.004, "at 0.004x queries")]
    [InlineData(1e-16, "at 0.0000000000000001x queries")]
    public void AMultiplierThatTwoPlacesShowAsOne_IsShownInFull_NeverAsTodaysQueries(double multiplier, string atLoad)
    {
        var result = Compute(Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0), peak: 100.0, multiplier: multiplier, loadCheckPassed: false, todayPeak: 100.0);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Contains("The capacity gap in cores " + atLoad + " cannot be sized from this data", result.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("1.0x", result.Sentence, StringComparison.Ordinal);
    }

    /// <summary>Today's gap is never below 0, is 0 when no limit is reached, and is sized from the 1x peak, not the multiplier's.</summary>
    [Theory]
    [InlineData(40.0, 8, 0)]     // 4 cores would do: never a shrink
    [InlineData(80.0, 8, 0)]     // at the limit, not over it
    [InlineData(80.004, 9, 1)]   // a hair over the limit is over it
    [InlineData(-5.0, 8, 0)]     // a negative peak reads as 0
    public void TodaysGap_IsNeverBelowZero_AndIsZeroWhenNoLimitIsReached(double todayPeak, int needed, int gap)
    {
        var failed = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 200.0, multiplier: 1.3, loadCheckPassed: false, todayPeak: todayPeak);
        var weak = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 200.0, multiplier: 1.3, p95FitHolds: false, todayPeak: todayPeak);

        foreach (var result in new[] { failed, weak })
        {
            Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
            Assert.Null(result.Gap);
            var node = Present(result.TodayGap);
            Assert.Equal(new CoresGap(8, 1.0, Math.Round(Math.Max(0, todayPeak), 2), needed, gap), node);
        }

        Assert.Contains(gap == 0 ? "Projected SQL Server CPU needs no more cores at today's queries:" : "At today's queries, projected SQL Server CPU needs about 1 more core,", failed.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AWeak95thPercentileFit_AtAMultiplierOverOne_GivesNoGapNumber_AndAtTodaysQueriesStillSizes()
    {
        // The mean fit passed and the 95th percentile's did not: the 120% peak at 1.3x comes from the rejected slope.
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();

        var grown = Compute(hours, peak: 120.0, multiplier: 1.3, p95FitHolds: false);
        var today = Compute(hours, peak: 120.0, multiplier: 1.0, p95FitHolds: false);

        Assert.Equal(ResizeEngine.StateCannotBeSized, grown.State);
        Assert.Null(grown.Gap);
        Assert.Equal(
            "No CPU count change is in the lookback. The capacity gap in cores at 1.3x queries cannot be sized from this data: the hourly 95th percentile's own fit against batch requests misses the busiest 20%, so its projected peak at 1.3x queries is not known.",
            grown.Sentence);
        Assert.Equal(ResizeEngine.StateCoresGap, today.State);
        Assert.Equal(4, Present(today.Gap).GapCores);
    }

    [Fact]
    public void NoResize_AndNoCpuCount_CannotBeSized()
    {
        var result = Compute(Run(Start, 200, 50.0, 60.0, null, null), today: null, peak: 120.0);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal("No CPU count change is in the lookback. The capacity gap in cores cannot be sized from this data: no CPU count was collected for the server.", result.Sentence);
    }

    /// <summary>The gap is the fewest whole cores at which peak times today's count over the limit stays at or under it, rounded up,
    /// less today's count. Today is 8 CPUs and the limit 80%. The peak is the projection's unrounded one.</summary>
    [Theory]
    [InlineData(85.0, ResizeEngine.StateCoresGap, 9, 1)]   // 8.5 cores rounds up to 9
    [InlineData(90.0, ResizeEngine.StateCoresGap, 9, 1)]   // exactly 9 stays 9
    [InlineData(100.0, ResizeEngine.StateCoresGap, 10, 2)]
    [InlineData(120.01, ResizeEngine.StateCoresGap, 13, 5)] // 12.001 rounds up to 13
    [InlineData(80.004, ResizeEngine.StateCoresGap, 9, 1)]  // a hair over the limit is over it, though 2 places show 80
    [InlineData(80.0, ResizeEngine.StateNoGap, 8, 0)]      // at the limit, not over it
    [InlineData(79.99, ResizeEngine.StateNoGap, 8, 0)]     // no projected hour reaches the limit
    [InlineData(40.0, ResizeEngine.StateNoGap, 8, 0)]      // 4 cores would do, the gap is still 0 and the cores needed 8, never a shrink
    public void CoresGap_RoundsUp_IsNeverBelowZero_AndIsZeroWhenNoLimitIsReached(double peak, string state, int needed, int gap)
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: peak, multiplier: 1.3);

        Assert.Equal(state, result.State);
        Assert.Null(result.Resize);
        var node = Present(result.Gap);
        Assert.Equal(8, node.TodayCpuCount);
        Assert.Equal(1.3, node.QueriesMultiplier);
        Assert.Equal(Math.Round(peak, 2), node.ProjectedPeakPercent);
        Assert.Equal(needed, node.CoresNeeded);
        Assert.Equal(gap, node.GapCores);
    }

    [Fact]
    public void APeakAHairOverTheLimit_SaysJustOver_NotTheLimit()
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 80.004);

        Assert.Contains("1 more core", result.Sentence, StringComparison.Ordinal);
        Assert.Contains("9 in all", result.Sentence, StringComparison.Ordinal);
        Assert.Contains("today's 8", result.Sentence, StringComparison.Ordinal);
        Assert.Contains("just over 80%", result.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#13898: the sentence and the fields beside it show one rounded peak, also where the shortest decimal of the unrounded
    /// peak rounds the other way.</summary>
    [Theory]
    [InlineData(30.174999999999997, "30.17%")]
    [InlineData(30.125, "30.12%")]
    public void ThePeakInTheSentence_IsTheRoundedPeakOfTheFields(double peak, string shown)
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: peak);

        Assert.Equal(Math.Round(peak, 2), Present(result.Gap).ProjectedPeakPercent);
        Assert.Contains("is " + shown + " of today's 8 CPUs", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void APeakAHairUnderTheLimit_SaysJustUnder_NotTheLimit()
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 79.999);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Contains("its peak within 4 weeks is just under 80% of today's 8 CPUs, under the 80% limit.", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ADownsize_IsMeasured_AndANegativeQueryFigureIsNotCollected()
    {
        // 16 CPUs, then 8. The 16 CPU side's query CPU is negative, so only its executions were collected. The 8 CPU side ran 0 executions.
        var history = Run(Start, 20, 30.0, 35.0, -5.0, 1000.0).Concat(Run(Start.AddHours(21), 20, 60.0, 70.0, 500.0, 0.0));

        var result = Compute(history, Readings(16, (Start.AddHours(20).AddMinutes(40), 8)), today: 8);

        var resize = Present(result.Resize);
        Assert.Equal(16, resize.Before.CpuCount);
        Assert.Equal(8, resize.After.CpuCount);
        Assert.Equal(0, resize.Before.QueryHours);
        Assert.Equal(0, resize.Before.QueryCpuOnlyHours);
        Assert.Equal(20, resize.Before.ExecutionsOnlyHours);
        Assert.Equal(1000.0, resize.Before.ExecutionsOnlyPerHour);
        Assert.StartsWith("CPU count went from 16 to 8, first counted on 8 CPUs at 11-02 21:00 UTC.", result.Sentence, StringComparison.Ordinal);
        Assert.Contains("at 0 executions per hour, SQL Server CPU was 70% of the box at the 95th percentile and 60% on average, and query CPU 500 seconds per hour with no CPU per execution measured.", result.Sentence, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(50.0, 1e-300)]
    [InlineData(1e300, 80.0)]
    public void CoresNeededPastAnyWholeCount_CannotBeSized(double peak, double limit)
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: peak, limit: limit);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.EndsWith("are past any whole count.", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void CoresGap_SentenceGivesTheGap_AsABestCase()
    {
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 104.5, multiplier: 1.3);

        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.False(result.LowConfidence);
        Assert.Equal(
            "No CPU count change is in the lookback. At 1.3x queries, projected SQL Server CPU needs about 3 more cores, 11 in all against today's 8, to keep its peak within 4 weeks (104.5% of today's box) at or under the 80% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory.",
            result.Sentence);
    }

    [Fact]
    public void ALowConfidenceProjection_WithholdsNoMoreCores_AndQualifiesAGap()
    {
        // After two days of silence the projection is low confidence (stale history): its peak sizes nothing as an all-clear.
        var hours = Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0).ToList();

        var quiet = Compute(hours, peak: 60.0, lowConfidence: true);
        var gap = Compute(hours, peak: 100.0, lowConfidence: true);

        Assert.Equal(ResizeEngine.StateNoGap, quiet.State);
        Assert.True(quiet.LowConfidence);
        Assert.Equal(
            "No CPU count change is in the lookback. The projected SQL Server CPU peak within 4 weeks at today's queries is 60% of today's 8 CPUs, under the 80% limit, but the CPU projection is low confidence (for example after a collection gap), so it does not show that no more cores are needed.",
            quiet.Sentence);
        Assert.DoesNotContain("needs no more cores", quiet.Sentence, StringComparison.Ordinal);
        Assert.Equal(ResizeEngine.StateCoresGap, gap.State);
        Assert.True(gap.LowConfidence);
        Assert.EndsWith(" The CPU projection is low confidence (for example after a collection gap), so the gap is too.", gap.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void NoCountedHour_SaysTheHistoryCouldNotBeRead_AndSizesFromAValidProjectionAlone()
    {
        // No CPU count reading at all: no hour can be placed, which is not "no change".
        var hours = Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0).ToList();
        var none = new List<CpuCountSample>();

        var sized = Compute(hours, none, peak: 100.0, multiplier: 1.3);
        var unavailable = Compute(hours, none, peak: null);
        var failedCheck = Compute(hours, none, today: null, peak: 100.0, loadCheckPassed: false);

        Assert.Equal(ResizeEngine.StateCannotBeSized, failedCheck.State);
        Assert.StartsWith("No lookback hour could be placed on one CPU count, so the history could not be read for a CPU count change. ", failedCheck.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("No CPU count change", failedCheck.Sentence, StringComparison.Ordinal);

        Assert.Equal(ResizeEngine.StateCoresGap, sized.State);
        Assert.Equal(0, sized.CountedHours);
        Assert.Equal(new ResizeHoursLeftOut(0, 200, 0), sized.HoursLeftOut);
        Assert.Equal(2, Present(sized.Gap).GapCores);
        Assert.StartsWith("No lookback hour could be placed on one CPU count, so the history could not be read for a CPU count change. At 1.3x queries,", sized.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("No CPU count change is in the lookback", sized.Sentence, StringComparison.Ordinal);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, unavailable.State);
        Assert.Equal("No lookback hour could be placed on one CPU count, so the history could not be read for a CPU count change. The CPU projection is unavailable, so the capacity gap in cores is not sized.", unavailable.Sentence);
    }

    [Fact]
    public void ASideWithNoQueryCpuCollected_GivesNullFigures_NotZero()
    {
        /* The 8 CPU side collected no query CPU and no executions. The 16 CPU side collected both and measured 0: its figures are 0,
           and its CPU per execution, with nothing to divide by, is null. */
        var history = Run(Start, 50, 60.0, 70.0, null, null).Concat(Run(Start.AddHours(51), 50, 30.0, 35.0, 0.0, 0.0));

        var result = Compute(history, Readings(8, (Start.AddHours(50).AddMinutes(40), 16)), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(0, resize.Before.QueryHours);
        Assert.Null(resize.Before.QueryCpuSecondsPerHour);
        Assert.Null(resize.Before.ExecutionsPerHour);
        Assert.Null(resize.Before.CpuMsPerExecution);
        Assert.Equal(70.0, resize.Before.P95Percent);
        Assert.Equal(0.0, resize.After.QueryCpuSecondsPerHour);
        Assert.Equal(0.0, resize.After.ExecutionsPerHour);
        Assert.Null(resize.After.CpuMsPerExecution);
        Assert.Contains("On 8 CPUs (11-02 00:00 through the hour ending 11-04 02:00 UTC, 50 hours), at a load not measured (no hour collected both query CPU and executions), SQL Server CPU was 70% of the box at the 95th percentile and 60% on average.", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ASideWithSomeHoursCollected_ReadsOnlyThoseHours_AndSaysOverHowMuch()
    {
        // Half the 8 CPU side's hours collected query CPU and executions: its rates are over those 25 hours, not diluted by the rest.
        var small = Enumerable.Range(0, 50).Select(i => new ResizeLookbackHour(
            Start.AddHours(i), 60, 60.0, 70.0, i % 2 == 0 ? 800.0 : null, i % 2 == 0 ? 4000.0 : null, 60));
        var history = small.Concat(Run(Start.AddHours(51), 50, 30.0, 35.0, 900.0, 9000.0));

        var result = Compute(history, Readings(8, (Start.AddHours(50).AddMinutes(40), 16)), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(25, resize.Before.QueryHours);
        Assert.Equal(1500, resize.Before.QueryMinutes);
        Assert.Equal(800.0, resize.Before.QueryCpuSecondsPerHour);
        Assert.Equal(4000.0, resize.Before.ExecutionsPerHour);
        Assert.Equal(200.0, resize.Before.CpuMsPerExecution);
        Assert.Contains("at 4,000 executions per hour (over 1,500 collected minutes in 25 of its 50 hours)", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AHalfHourOfQueryStats_CountsAsHalfAnHour()
    {
        // One whole hour at 1000 seconds and 10000 executions and one with 30 minutes collected at half that: both run at the same rate.
        var small = new[]
        {
            new ResizeLookbackHour(Start, 60, 50.0, 60.0, 1000.0, 10000.0, 60),
            new ResizeLookbackHour(Start.AddHours(1), 60, 50.0, 60.0, 500.0, 5000.0, 30),
        };
        var history = small.Concat(Run(Start.AddHours(3), 10, 30.0, 35.0, 900.0, 9000.0));

        var result = Compute(history, Readings(8, (Start.AddHours(2).AddMinutes(40), 16)), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(2, resize.Before.QueryHours);
        Assert.Equal(90, resize.Before.QueryMinutes);
        Assert.Equal(1000.0, resize.Before.QueryCpuSecondsPerHour);
        Assert.Equal(10000.0, resize.Before.ExecutionsPerHour);
        Assert.Equal(100.0, resize.Before.CpuMsPerExecution);
        Assert.Contains("at 10,000 executions per hour (over 90 collected minutes in 2 of its 2 hours)", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryCpuAndExecutionsFromDisjointHours_AreNotPaired_AndAreGivenApart()
    {
        // The 8 CPU side collected query CPU only in its first 25 hours and executions only in its last 25.
        var small = Enumerable.Range(0, 50).Select(i => new ResizeLookbackHour(
            Start.AddHours(i), 60, 60.0, 70.0, i < 25 ? 800.0 : null, i < 25 ? null : 4000.0, 60));
        var history = small.Concat(Run(Start.AddHours(51), 50, 30.0, 35.0, 900.0, 9000.0));

        var result = Compute(history, Readings(8, (Start.AddHours(50).AddMinutes(40), 16)), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(0, resize.Before.QueryHours);
        Assert.Null(resize.Before.QueryCpuSecondsPerHour);
        Assert.Null(resize.Before.ExecutionsPerHour);
        Assert.Null(resize.Before.CpuMsPerExecution);
        Assert.Equal(25, resize.Before.QueryCpuOnlyHours);
        Assert.Equal(800.0, resize.Before.QueryCpuOnlySecondsPerHour);
        Assert.Equal(25, resize.Before.ExecutionsOnlyHours);
        Assert.Equal(4000.0, resize.Before.ExecutionsOnlyPerHour);
        Assert.Contains(
            "at a load not measured (no hour collected both query CPU and executions), SQL Server CPU was 70% of the box at the 95th percentile and 60% on average. "
            + "Of its hours, 25 hours collected query CPU only, 800 seconds per hour, with no executions to pair it with. "
            + "Of its hours, 25 hours collected executions only, 4,000 per hour, with no query CPU to pair it with.",
            result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void HoursOffTheHour_DuplicateHours_AndThinHours_AreTakenAsTheHeadroomEngineTakesThem()
    {
        /* Every 8 CPU row is 17 minutes past its hour, and falls in that hour. The 16 CPU side's first hour has a second row at 99% that
           is not kept, since the first row of an hour is, and its last hour has a thin second row that is not left out, since the hour is
           counted. An hour with 29 sampled minutes and a NaN one are left out and counted once each, and the switch hour is left out as a
           change. */
        var small = Run(Start.AddMinutes(17), 50, 60.0, 70.0, 1000.0, 10000.0);
        var big = Run(Start.AddHours(51), 50, 30.0, 35.0, 1100.0, 20000.0).ToList();
        var extra = new[]
        {
            new ResizeLookbackHour(Start.AddHours(51).AddMinutes(30), 60, 99.0, 99.0, 1.0, 1.0, 60),
            new ResizeLookbackHour(Start.AddHours(100).AddMinutes(30), 10, 99.0, 99.0, 1.0, 1.0, 60),
            new ResizeLookbackHour(Start.AddHours(101), 29, 99.0, 99.0, 1.0, 1.0, 60),
            new ResizeLookbackHour(Start.AddHours(102), 60, double.NaN, 99.0, 1.0, 1.0, 60),
            new ResizeLookbackHour(Start.AddHours(50), 60, 99.0, 99.0, 1.0, 1.0, 60),
        };

        var result = Compute(small.Concat(big).Concat(extra), Readings(8, (Start.AddHours(50).AddMinutes(40), 16)), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(new ResizeHoursLeftOut(2, 0, 1), result.HoursLeftOut);
        Assert.Equal(Start, resize.Before.FirstHourUtc);
        Assert.Equal(Start.AddHours(49), resize.Before.LastHourUtc);
        Assert.Equal(50, resize.Before.Hours);
        Assert.Equal(Start.AddHours(51), resize.ChangedAtUtc);
        Assert.Equal(50, resize.After.Hours);
        Assert.Equal(Start.AddHours(100), resize.After.LastHourUtc);
        Assert.Equal(35.0, resize.After.P95Percent);
        Assert.Equal(30.0, resize.After.MeanPercent);
        Assert.Equal(20000.0, resize.After.ExecutionsPerHour);
    }

    [Fact]
    public void TheMean_IsOverSampledMinutes()
    {
        // A 30 minute hour at 20% and a 60 minute hour at 50%: the mean over their 90 minutes is 40%, not the hours' 35%.
        var small = new[]
        {
            new ResizeLookbackHour(Start, 30, 20.0, 25.0),
            new ResizeLookbackHour(Start.AddHours(1), 60, 50.0, 55.0),
        };
        var big = Run(Start.AddHours(3), 10, 30.0, 35.0, null, null);

        var resize = Present(Compute(small.Concat(big), Readings(8, (Start.AddHours(2).AddMinutes(40), 16)), today: 16).Resize);

        Assert.Equal(40.0, resize.Before.MeanPercent);
    }

    [Fact]
    public void AnEmptyLookback_CannotBeReadForAChange_AndSizesTheGapFromTheProjection()
    {
        var result = Compute(Array.Empty<ResizeLookbackHour>(), today: 8, peak: 100.0, multiplier: 1.3);

        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Null(result.Resize);
        Assert.Equal(2, Present(result.Gap).GapCores);
        Assert.Equal(0, result.CountedHours);
        Assert.Equal(0, result.HoursLeftOut.Total);
        Assert.StartsWith("No lookback hour could be placed on one CPU count", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void NoResize_AndNoUsableProjection_IsProjectionUnavailable()
    {
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();

        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: null).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: double.NaN).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: 90.0, limit: double.NaN).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: 90.0, limit: 0.0).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: 90.0, multiplier: double.NaN).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, peak: 90.0, multiplier: 0.0).State);
        Assert.Null(Compute(hours, peak: double.NaN).Gap);
    }

    [Fact]
    public void NoGap_SaysItIsProjectedSqlServerCpu_NotTheWholeHost()
    {
        // SQL Server CPU peaks at 75% and another process uses the other 25% of the host: the engine sees SQL Server's 75% only.
        var result = Compute(Run(Start, 200, 30.0, 40.0, 1000.0, 10000.0), peak: 75.0);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Equal(
            "No CPU count change is in the lookback. Projected SQL Server CPU needs no more cores at today's queries: its peak within 4 weeks is 75% of today's 8 CPUs, under the 80% limit. CPU used by other processes on the host is not in it.",
            result.Sentence);
    }

    [Fact]
    public void SixtyMinuteDeltasCollectedAtHalfPast_AroundAResizeAtMidnight_PutNoWorkOfOneCountOnTheOtherSide()
    {
        /* #10836: 8 CPUs, then 16 from 11-03 00:00, and each hour's query stats are one 60-minute delta collected at :30, so they cover from
           half past the hour before. The 23:00 hour holds the change. The 00:00 hour runs on 16 CPUs, but its delta covers 23:30 to 00:30,
           half on each count (1500 s and 25000 executions), so it is left out too. Every other hour is one count's work only. */
        ResizeLookbackHour At(int i, double mean, double p95, double cpu, double execs) =>
            new(Start.AddHours(i), 60, mean, p95, cpu, execs, 60, Start.AddHours(i).AddMinutes(-30));
        var hours = Enumerable.Range(0, 24).Select(i => At(i, 40.0, 50.0, 1000.0, 10000.0))
            .Append(At(24, 30.0, 35.0, 1500.0, 25000.0))
            .Concat(Enumerable.Range(25, 23).Select(i => At(i, 20.0, 25.0, 2000.0, 40000.0)));

        var result = Compute(hours, Readings(8, (Start.AddHours(24), 16)), today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(25), resize.ChangedAtUtc);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(22), 23, 50.0, 40.0, 23, 1380, 1000.0, 10000.0, 100.0, 0, null, 0, null), resize.Before);
        Assert.Equal(new ResizeSide(16, Start.AddHours(25), Start.AddHours(47), 23, 25.0, 20.0, 23, 1380, 2000.0, 40000.0, 50.0, 0, null, 0, null), resize.After);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1, 1), result.HoursLeftOut);
        Assert.Equal(2, result.HoursLeftOut.Total);
        Assert.Equal(46, result.CountedHours);
        Assert.EndsWith(
            " 1 hour holds a CPU count change and is left out, so no hour is read on a mix of two counts. 1 hour has query stats that reach back across a CPU count change and is left out, so no side holds the other count's work.",
            result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void HoursWhoseQueryStatsAreNotRead_AfterAResize_CountOnTheirOwnCount_AndTheResizeIsMeasured()
    {
        /* #10836: 8 CPUs, then 16 from 11-03 00:00, so the 23:00 hour holds the change. Each hour after it has query stats that reach back
           to 0001-01-01, as the reader gives an hour with a collection that carries no interval. The 00:00 hour collected 60 query
           minutes, so a side would read them, and it is left out. The 01:00 and 02:00 hours collected no minutes (null, then 0), and the
           03:00 hour 60 minutes with no query CPU and a negative execution count, so a side reads only their CPU: they count on 16 CPUs and
           the resize is measured from them. */
        var hours = Run(Start, 23, 40.0, 50.0, 1000.0, 10000.0)
            .Append(new ResizeLookbackHour(Start.AddHours(23), 60, 99.0, 99.0, 9999.0, 99999.0, 60))
            .Append(new ResizeLookbackHour(Start.AddHours(24), 60, 99.0, 99.0, 9999.0, 99999.0, 60, DateTime.MinValue))
            .Append(new ResizeLookbackHour(Start.AddHours(25), 60, 20.0, 25.0, 9999.0, 99999.0, null, DateTime.MinValue))
            .Append(new ResizeLookbackHour(Start.AddHours(26), 60, 30.0, 35.0, 9999.0, 99999.0, 0, DateTime.MinValue))
            .Append(new ResizeLookbackHour(Start.AddHours(27), 60, 25.0, 30.0, null, -5.0, 60, DateTime.MinValue));

        var result = Compute(hours, Readings(8, (Start.AddHours(24), 16)), today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(25), resize.ChangedAtUtc);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(22), 23, 50.0, 40.0, 23, 1380, 1000.0, 10000.0, 100.0, 0, null, 0, null), resize.Before);
        Assert.Equal(new ResizeSide(16, Start.AddHours(25), Start.AddHours(27), 3, 34.5, 25.0, 0, 0, null, null, null, 0, null, 0, null), resize.After);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1, 1), result.HoursLeftOut);
        Assert.Equal(26, result.CountedHours);
    }

    [Fact]
    public void TwoCountChangesAfterTheLastCountedCpuHour_NameTheNewest_NeverACountPassedThrough()
    {
        // #10836: 100 hours on 8 CPUs, then the CPU samples stop while the counts go to 16 from 11-06 04:00 and to 32 from 11-08 06:00.
        var result = Compute(
            Run(Start, 100, 30.0, 40.0, 1000.0, 10000.0), Readings(8, (Start.AddHours(100), 16), (Start.AddHours(150), 32)), today: 32);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Null(result.Resize);
        Assert.StartsWith(
            "The CPU count changed after the last counted CPU hour, from 8 to 32 CPUs by 11-08 06:00 UTC, so the newest change has no counted hours after it and what it bought is not measured. ",
            result.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("8 to 16", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ACountChangeAndBackAfterTheLastCountedCpuHour_LeavesTheMeasuredComparisonStanding()
    {
        /* #10836: 8 CPUs, 16 from hour 50, 8 again from hour 100, with counted hours on all three runs, then the CPU samples stop while the
           counts go to 16 at hour 200 and back to 8 at hour 250. The newest reading is on the last counted hour's count, so the newest
           change, 16 to 8, is measured. */
        var hours = Run(Start, 50, 30.0, 40.0, 1000.0, 10000.0)
            .Concat(Run(Start.AddHours(51), 49, 20.0, 25.0, 1100.0, 20000.0))
            .Concat(Run(Start.AddHours(101), 49, 35.0, 45.0, 1000.0, 10000.0));
        var counts = Readings(
            8, (Start.AddHours(50).AddMinutes(40), 16), (Start.AddHours(100).AddMinutes(40), 8), (Start.AddHours(200), 16), (Start.AddHours(250), 8));

        var result = Compute(hours, counts, today: 8);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(101), resize.ChangedAtUtc);
        Assert.Equal(16, resize.Before.CpuCount);
        Assert.Equal(8, resize.After.CpuCount);
        Assert.Equal(Start.AddHours(149), resize.After.LastHourUtc);
        Assert.Single(resize.OlderChanges);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 0), result.HoursLeftOut);
    }

    [Fact]
    public void ACountChangeAfterTheLastCountedCpuHour_IsNotMeasured_AndTheOlderPairIsNotShownAsTheNewest()
    {
        /* #10836: 8 CPUs, 16 from hour 100 (that hour holds the switch), and the CPU samples stop after hour 149 while the counts go on:
           32 CPUs from 11-10 08:00. The 8 to 16 pair is not the newest change, so it is not shown as one. */
        var hours = Run(Start, 100, 30.0, 40.0, 1000.0, 10000.0)
            .Concat(Run(Start.AddHours(100), 1, 99.0, 99.0, 9999.0, 99999.0))
            .Concat(Run(Start.AddHours(101), 49, 20.0, 25.0, 1100.0, 20000.0));

        var result = Compute(hours, Readings(8, (Start.AddHours(100).AddMinutes(40), 16), (Start.AddHours(200), 32)), today: 32);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Null(result.Resize);
        Assert.Equal(149, result.CountedHours);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1), result.HoursLeftOut);
        Assert.Equal(
            "The CPU count changed after the last counted CPU hour, from 16 to 32 CPUs by 11-10 08:00 UTC, so the newest change has no counted hours after it and what it bought is not measured. "
            + "1 hour holds a CPU count change and is left out, so no hour is read on a mix of two counts. "
            + "Projected SQL Server CPU needs no more cores at today's queries: its peak within 4 weeks is 50% of today's 32 CPUs, under the 80% limit. CPU used by other processes on the host is not in it.",
            result.Sentence);
    }

    [Fact]
    public void ACountChangeAfterTheOnlyRunOfCountedHours_IsNamed_NeverReadAsNoChange()
    {
        // #10836: 100 hours on 8 CPUs, then the CPU samples stop and the counts show 16 from 11-08 06:00.
        var result = Compute(Run(Start, 100, 30.0, 40.0, 1000.0, 10000.0), Readings(8, (Start.AddHours(150), 16)), today: 16);

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Null(result.Resize);
        Assert.StartsWith(
            "The CPU count changed after the last counted CPU hour, from 8 to 16 CPUs by 11-08 06:00 UTC, so the newest change has no counted hours after it and what it bought is not measured. Projected SQL Server CPU needs no more cores",
            result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AWeak95thPercentileFit_UnderTheTenants_NamesTheCpuTiedToDatabases_AndWithoutThemBatchRequests()
    {
        // #10836: with the tenants applied the projection's fit is against the CPU tied to databases, so the sentence names that load.
        var hours = Run(Start, 200, 50.0, 60.0, 1000.0, 10000.0).ToList();
        ResizeResult At(CpuLoadLabel? label) => ResizeEngine.Compute(new ResizeRequest(
            hours, Readings(8), 8, 120.0, 1.3, Limit, true, false, false, 28, 90.0, label));

        var tenants = At(CpuLoadLabel.DatabaseCpu);
        var batch = At(null);

        Assert.Equal(ResizeEngine.StateCannotBeSized, tenants.State);
        Assert.Contains("the hourly 95th percentile's own fit against the CPU tied to databases misses the busiest 20%, so its projected peak at 1.3x queries is not known.", tenants.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("batch requests", tenants.Sentence, StringComparison.Ordinal);
        Assert.Equal(ResizeEngine.StateCannotBeSized, batch.State);
        Assert.Contains("the hourly 95th percentile's own fit against batch requests misses the busiest 20%", batch.Sentence, StringComparison.Ordinal);
        Assert.Equal(At(CpuLoadLabel.BatchRequests).Sentence, batch.Sentence);
    }
}
