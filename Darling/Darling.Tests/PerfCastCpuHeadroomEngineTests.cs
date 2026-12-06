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
/// #10524: the PerfCast CPU headroom engine on seeded series. Four lookback weeks end at <see cref="AsOf"/>, a Monday,
/// and every series is deterministic.
/// </summary>
public sealed class PerfCastCpuHeadroomEngineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime LookbackStart = AsOf.AddDays(-28);
    private const double P95Lift = 5.0;

    /// <summary>Weekday business hours 60%, weekday nights 20%, weekends 10%.</summary>
    private static double Pattern(DateTime hour) =>
        hour.DayOfWeek is DayOfWeek.Saturday or DayOfWeek.Sunday ? 10.0
        : hour.Hour is >= 9 and < 17 ? 60.0
        : 20.0;

    /// <summary>A small deterministic wobble in [-0.3, 0.3].</summary>
    private static double Noise(int i) => ((i * 7919) % 13 - 6) * 0.05;

    private static IEnumerable<(int Index, DateTime Hour)> LookbackHours() =>
        Enumerable.Range(0, 28 * 24).Select(i => (i, LookbackStart.AddHours(i)));

    private static List<CpuHourSample> Cpu(Func<DateTime, int, double> cpu) =>
        LookbackHours().Select(h => new CpuHourSample(h.Hour, 60, cpu(h.Hour, h.Index), cpu(h.Hour, h.Index) + P95Lift)).ToList();

    private static readonly CpuCountSample[] FourCpus = { new(LookbackStart, 4) };

    private static CpuProjection Project(
        IReadOnlyList<CpuHourSample> cpu,
        IReadOnlyList<CpuCountSample>? counts = null,
        IReadOnlyList<LoadHourSample>? load = null,
        double multiplier = 1.0,
        LevelShiftChoice choice = LevelShiftChoice.Unresolved) =>
        CpuHeadroomEngine.Project(new CpuProjectionRequest(
            cpu,
            counts ?? FourCpus,
            load ?? Array.Empty<LoadHourSample>(),
            AsOf,
            QueriesMultiplier: multiplier,
            LevelShift: choice));

    [Fact]
    public void WeeklyPatternIsRecovered()
    {
        var result = Project(Cpu((h, i) => Pattern(h) + Noise(i)));

        Assert.Null(result.NoProjectionReason);
        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.Equal(28 * 24, result.Hours.Count);
        Assert.Null(result.LevelStep);
        Assert.False(result.Summary!.LowConfidence);
        Assert.True(result.BandMeasured);
        foreach (var hour in result.Hours)
        {
            Assert.InRange(hour.ProjectedP95, Pattern(hour.HourUtc) + P95Lift - 0.5, Pattern(hour.HourUtc) + P95Lift + 0.5);
            Assert.InRange(hour.ProjectedMean, Pattern(hour.HourUtc) - 0.5, Pattern(hour.HourUtc) + 0.5);
            Assert.True(hour.Lower95 <= hour.Lower80 && hour.Lower80 <= hour.ProjectedP95 && hour.ProjectedP95 <= hour.Upper80 && hour.Upper80 <= hour.Upper95);
        }

        // The band widens with weeks ahead.
        var firstWeek = result.Hours[0];
        var lastWeek = result.Hours[result.Hours.Count - 24];
        Assert.True(lastWeek.Upper95 - lastWeek.Lower95 > firstWeek.Upper95 - firstWeek.Lower95);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "utc_hours");

        // The weekday peak is 65% at today's queries with no multiplier offered. Today's use is the last 24 hours, a Sunday.
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.Equal("server", result.Summary.Subject.Kind);
        Assert.InRange(result.Summary.TodayUse!.Value, 14.6, 15.4);
    }

    [Fact]
    public void BandWidensBySquareRootOfOnePlusWeeksAheadOverLookbackWeeks()
    {
        // Only the first lookback week moves off the pattern: by -4 on 40 of its hours, +3 on 88 and +6 on 40. The
        // projection (the median of four) stays on the pattern, and the leave-one-week-out residuals are 40 x -4, 504
        // zeros, 88 x 3 and 40 x 6. Their 2.5th, 10th, 90th and 97.5th percentiles (ranks 16.8, 67.1, 603.9 and 654.2 of
        // 672) are -4, 0, 3 and 6, each pair distinct. Week k ahead of the 4 lookback weeks widens them by sqrt(1 + k/4).
        static double FirstWeekOffset(int i) => i >= 168 ? 0.0 : (i % 21) switch { < 5 => -4.0, < 16 => 3.0, _ => 6.0 };
        var result = Project(Cpu((h, i) => Pattern(h) + FirstWeekOffset(i)));

        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.Null(result.LevelStep);
        Assert.True(result.BandMeasured);
        Assert.Equal(28 * 24, result.Hours.Count);
        for (int k = 1; k <= 4; k++)
        {
            double widen = Math.Sqrt(1.0 + k / 4.0);
            foreach (var hour in result.Hours.Skip((k - 1) * 168).Take(168))
            {
                Assert.Equal(Pattern(hour.HourUtc) + P95Lift, hour.ProjectedP95, 6);
                Assert.InRange(hour.ProjectedP95 - hour.Lower95, 4.0 * widen - 0.011, 4.0 * widen + 0.011);
                Assert.Equal(hour.ProjectedP95, hour.Lower80, 6);
                Assert.InRange(hour.Upper80 - hour.ProjectedP95, 3.0 * widen - 0.011, 3.0 * widen + 0.011);
                Assert.InRange(hour.Upper95 - hour.ProjectedP95, 6.0 * widen - 0.011, 6.0 * widen + 0.011);
            }
        }
    }

    [Fact]
    public void ThreeDaysOfHistoryAreLowConfidenceWithNoBandAndNoQuietClaim()
    {
        var cpu = LookbackHours().Where(h => h.Hour >= AsOf.AddDays(-3)).Select(h => new CpuHourSample(h.Hour, 60, 10.0, 10.0)).ToList();

        var result = Project(cpu);

        Assert.Equal(1, result.LookbackWeeksUsed);
        Assert.True(result.Summary!.LowConfidence);
        Assert.False(result.BandMeasured);
        Assert.Null(result.Summary.QuietSentence);
        Assert.Null(result.Summary.Headroom.ReachedAtMultiplier);
        Assert.DoesNotContain("No CPU limit within", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.Contains("too little history for a band", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "band" && a.Sentence.Contains("too little history for a band", StringComparison.Ordinal));
        Assert.NotEmpty(result.Hours);
        Assert.All(result.Hours, h => Assert.True(
            h.Lower95 == h.ProjectedP95 && h.Lower80 == h.ProjectedP95 && h.Upper80 == h.ProjectedP95 && h.Upper95 == h.ProjectedP95,
            $"band at {h.HourUtc:MM-dd HH:mm} is {h.Lower95} to {h.Upper95} around {h.ProjectedP95}"));
    }

    [Fact]
    public void SinceStepThatLeavesUnderTwoWeeksIsLowConfidenceWithNoBand()
    {
        DateTime stepAt = AsOf.AddDays(-10);
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i) + (h >= stepAt ? 20.0 : 0.0));

        var since = Project(cpu, choice: LevelShiftChoice.SinceStep);

        Assert.NotNull(since.LevelStep);
        Assert.Equal(stepAt, since.LevelStep!.StartUtc);
        Assert.Equal(2, since.LookbackWeeksUsed);
        Assert.True(since.Summary!.LowConfidence);
        Assert.False(since.BandMeasured);
        Assert.Null(since.Summary.QuietSentence);
        Assert.Contains("too little history for a band", since.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.NotEmpty(since.Hours);
        Assert.All(since.Hours, h => Assert.True(
            h.Lower95 == h.ProjectedP95 && h.Upper95 == h.ProjectedP95,
            $"band at {h.HourUtc:MM-dd HH:mm} is {h.Lower95} to {h.Upper95} around {h.ProjectedP95}"));
    }

    [Fact]
    public void HistoryCoveringUnderTwoWeeksIsThinEvenWhenItSpansFour()
    {
        // Ten days of 10% CPU, the first five and the last five of the 28-day lookback: two week blocks and a 28-day span,
        // but only 10 covered days.
        var cpu = LookbackHours()
            .Where(h => h.Hour < LookbackStart.AddDays(5) || h.Hour >= AsOf.AddDays(-5))
            .Select(h => new CpuHourSample(h.Hour, 60, 10.0, 10.0))
            .ToList();

        var result = Project(cpu);

        Assert.Equal(2, result.LookbackWeeksUsed);
        Assert.True(result.Summary.LowConfidence);
        Assert.False(result.BandMeasured);
        Assert.Null(result.Summary.QuietSentence);
        Assert.Contains("too little history for a band", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void TodaysUseIsTheLastTwentyFourHoursBeforeTheAsOfTimeAndNullWithoutThem()
    {
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i));
        var stale = cpu.Where(h => h.HourUtc < AsOf.AddDays(-2)).ToList();

        var result = Project(stale);

        Assert.Null(result.NoProjectionReason);
        Assert.Null(result.Summary.TodayUse);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "today_use");

        // Two days later the 24 hours before the as-of time are the Sunday again: weekend 10% plus the 5-point lift.
        var later = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf.AddMinutes(30)));
        Assert.InRange(later.Summary.TodayUse!.Value, 14.6, 15.4);
        Assert.DoesNotContain(later.Summary.Assumptions, a => a.Key == "today_use");
    }

    [Fact]
    public void HoursUnderThirtySampledMinutesDoNotCount()
    {
        var cpu = LookbackHours().Select(h => new CpuHourSample(h.Hour, 29, 50, 55)).ToList();

        var result = Project(cpu);

        Assert.NotNull(result.NoProjectionReason);
        Assert.Empty(result.Hours);
        Assert.Equal(PerfCastHeadroomState.NoData, result.Summary.Headroom.State);
        Assert.Equal(result.NoProjectionReason, result.Summary.Headroom.Sentence);
        Assert.True(result.Summary.LowConfidence);
        Assert.Null(result.Summary.TodayUse);
    }

    [Fact]
    public void WeekAtTwiceTheCpuCountDoesNotMoveTheProjectionInTodaysBox()
    {
        DateTime eightFrom = LookbackStart.AddDays(14);
        DateTime eightTo = LookbackStart.AddDays(21);
        var counts = new[] { new CpuCountSample(LookbackStart, 4), new CpuCountSample(eightFrom, 8), new CpuCountSample(eightTo, 4) };

        // The same cores used in every week: the week on 8 CPUs reads half the CPU percent, for the mean and the p95.
        double Factor(DateTime h) => h >= eightFrom && h < eightTo ? 0.5 : 1.0;
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                (Pattern(h.Hour) + Noise(h.Index)) * Factor(h.Hour),
                (Pattern(h.Hour) + Noise(h.Index) + P95Lift) * Factor(h.Hour)))
            .ToList();
        var result = Project(cpu, counts);

        Assert.Equal(4, result.TodayCpuCount);
        Assert.Equal(2, result.CpuCountChanges.Count);
        Assert.Equal("CPU count went from 4 to 8 on 11-16 00:00 and back on 11-23 00:00. History is shown in today's 4 CPUs.", result.CpuCountSentence);
        Assert.Null(result.LevelStep);
        foreach (var hour in result.Hours)
        {
            Assert.InRange(hour.ProjectedP95, Pattern(hour.HourUtc) + P95Lift - 0.5, Pattern(hour.HourUtc) + P95Lift + 0.5);
            Assert.True(hour.Upper95 - hour.Lower95 < 5.0, $"band at {hour.HourUtc:MM-dd HH:mm} is {hour.Lower95} to {hour.Upper95}");
        }
    }

    [Fact]
    public void SeededLevelStepIsFoundAndEachChoiceDoesWhatItSays()
    {
        DateTime stepAt = LookbackStart.AddDays(14);
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i) + (h >= stepAt ? 20.0 : 0.0));

        var unresolved = Project(cpu);
        Assert.NotNull(unresolved.LevelStep);
        Assert.Equal(stepAt, unresolved.LevelStep!.StartUtc);
        Assert.Null(unresolved.LevelStep.EndUtc);
        Assert.True(unresolved.Summary!.LowConfidence);
        Assert.Equal(4, unresolved.LookbackWeeksUsed);

        // The measured daily means: weekdays 33.3% and weekends 10% before the step, 20 points more inside it.
        Assert.InRange(unresolved.LevelStep.LevelInside, 46.6, 46.75);
        Assert.InRange(unresolved.LevelStep.LevelOutside, 26.6, 26.75);
        Assert.StartsWith("The daily CPU level was 46.7% from 11-16 to the end of the lookback against 26.7% outside it", unresolved.LevelStep.Sentence, StringComparison.Ordinal);

        var since = Project(cpu, choice: LevelShiftChoice.SinceStep);
        Assert.False(since.Summary!.LowConfidence);
        Assert.Equal(2, since.LookbackWeeksUsed);

        var exclude = Project(cpu, choice: LevelShiftChoice.Exclude);
        Assert.Equal(2, exclude.LookbackWeeksUsed);

        var both = Project(cpu, choice: LevelShiftChoice.KeepBoth);
        Assert.Equal(4, both.LookbackWeeksUsed);

        for (int i = 0; i < since.Hours.Count; i++)
        {
            double expected = Pattern(since.Hours[i].HourUtc) + P95Lift;
            Assert.InRange(since.Hours[i].ProjectedP95, expected + 19.5, expected + 20.5);
            Assert.InRange(exclude.Hours[i].ProjectedP95, expected - 0.5, expected + 0.5);
            Assert.InRange(unresolved.Hours[i].ProjectedP95, expected + 9.5, expected + 10.5);
            Assert.True(both.Hours[i].Lower95 <= expected + 0.5, $"keep_both lower band at {both.Hours[i].HourUtc:MM-dd HH:mm} is {both.Hours[i].Lower95}");
            Assert.True(both.Hours[i].Upper95 >= expected + 19.5, $"keep_both upper band at {both.Hours[i].HourUtc:MM-dd HH:mm} is {both.Hours[i].Upper95}");
        }
    }

    [Fact]
    public void OneWeekEventIsAStepWithAnEndAndExcludeLeavesItOut()
    {
        DateTime from = LookbackStart.AddDays(14);
        DateTime to = LookbackStart.AddDays(21);
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i) + (h >= from && h < to ? 30.0 : 0.0));

        var exclude = Project(cpu, choice: LevelShiftChoice.Exclude);

        Assert.NotNull(exclude.LevelStep);
        Assert.Equal(from, exclude.LevelStep!.StartUtc);
        Assert.Equal(to, exclude.LevelStep.EndUtc);
        Assert.Equal(3, exclude.LookbackWeeksUsed);
        foreach (var hour in exclude.Hours)
        {
            Assert.InRange(hour.ProjectedP95, Pattern(hour.HourUtc) + P95Lift - 0.5, Pattern(hour.HourUtc) + P95Lift + 0.5);
            Assert.True(hour.Upper95 - hour.Lower95 < 5.0);
        }
    }

    /// <summary>Batch requests by hour of day: 10/sec at midnight, 5 more each hour, 125/sec at 23:00.</summary>
    private static double Load(DateTime hour) => 10.0 + 5.0 * hour.Hour;

    /// <summary>One hour, 11-18 23:00, reaches 150/sec: the highest load the server has shown.</summary>
    private static readonly DateTime SpikeHour = LookbackStart.AddDays(16).AddHours(23);

    private static double LoadWithSpike(DateTime hour) => hour == SpikeHour ? 150.0 : Load(hour);

    private static List<LoadHourSample> LoadHours() =>
        LookbackHours().Select(h => new LoadHourSample(h.Hour, LoadWithSpike(h.Hour))).ToList();

    [Fact]
    public void LinearServerPassesAndTheMultiplierStopsAtTheHighestLoadShown()
    {
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));

        var result = Project(cpu, load: LoadHours(), multiplier: 2.0);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.InRange(result.Multiplier.Slope, 0.39, 0.41);
        Assert.Equal(150.0, result.Multiplier.HighestLoad);
        Assert.Equal(1.2, result.Multiplier.HighestMultiplier);
        Assert.Equal(1.2, result.Summary!.Headroom.HighestMultiplierOffered);

        // The 2x asked is clamped to the 1.2x offered, and the answer says so.
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "queries_multiplier_clamped");
        Assert.Contains("2.0x is past the highest the server offers, so the projection is at 1.2x", result.Summary.Headroom.Sentence, StringComparison.Ordinal);

        // At 1x the 23:00 peak is 5 + 0.4 x 125 + 5 = 60%, so 80% needs 1.4x: more than the 1.2x shown. State, date and
        // sentence all say not reached, and the sentence's peak is the 1.2x peak, 60 + 0.08 x 125 = 70%.
        Assert.Null(result.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.Null(result.Summary.Headroom.ReachedAtUtc);
        Assert.Contains("at up to 1.2x queries", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.InRange(result.ProjectedWeeklyPeak, 69.5, 70.5);
        Assert.Contains(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"is {result.ProjectedWeeklyPeak:0.#}% at 1.2x queries"), result.Summary.Headroom.Sentence, StringComparison.Ordinal);

        // At the 1.2x cap the 23:00 hour asks exactly the 150/sec shown, so no hour is beyond measured load.
        var late = result.Hours.First(h => h.HourUtc.Hour == 23);
        Assert.All(result.Hours, h => Assert.False(h.BeyondMeasuredLoad));
        Assert.InRange(late.ProjectedP95, 70.0 - 1, 70.0 + 1);
    }

    [Fact]
    public void LinearServerReachesTheLimitInsideTheMeasuredLoad()
    {
        // 23:00 peak at 1x: 20 + 0.4 x 125 + 5 = 75%. 80% is reached at 1 + 5 / 50 = 1.1x, inside the 1.2x shown.
        var cpu = Cpu((h, i) => 20.0 + 0.4 * LoadWithSpike(h) + Noise(i));

        var result = Project(cpu, load: LoadHours());

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.NotNull(result.Summary!.Headroom.ReachedAtMultiplier);
        Assert.InRange(result.Summary.Headroom.ReachedAtMultiplier!.Value, 1.05, 1.15);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary.Headroom.State);
    }

    [Fact]
    public void PeakAlreadyAtTheLimitIsReachedAtTodaysQueriesFromItsFirstHour()
    {
        // 30 + 0.4 x load + 5: 21:00 projects 81%, the first hour at or over 80%, 20:00 projects 79% and 23:00 peaks at 85%.
        var result = Project(Cpu((h, i) => 30.0 + 0.4 * Load(h) + Noise(i)));

        Assert.Equal(1.0, result.Summary!.Headroom.ReachedAtMultiplier);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, result.Summary.Headroom.State);
        Assert.Equal(AsOf.AddHours(21), result.Summary.Headroom.ReachedAtUtc);
        Assert.Contains("already reaches the 80% limit at today's queries", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.Null(result.Summary.QuietSentence);
        Assert.InRange(result.ProjectedWeeklyPeak, 84.5, 85.5);
    }

    [Fact]
    public void ServerAtTheLimitAtTodaysQueriesAnswersWithTheOneTimesDateAtAnyMultiplier()
    {
        // 30 + 0.4 x load + 5 on a passing server offered 1.2x: at 1x 21:00 projects 81%, the first hour at or over 80%,
        // and 23:00 peaks at 85%. At 1.2x 17:00 would already be over, but the date stays the 1x one.
        var cpu = Cpu((h, i) => 30.0 + 0.4 * LoadWithSpike(h) + Noise(i));

        foreach (var (asked, applied, peak) in new[] { (1.2, 1.2, 95.0), (0.8, 0.8, 75.0), (2.0, 1.2, 95.0) })
        {
            var result = Project(cpu, load: LoadHours(), multiplier: asked);

            Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
            Assert.Equal(applied, result.QueriesMultiplierApplied);
            Assert.Equal(PerfCastHeadroomState.ReachedAtToday, result.Summary.Headroom.State);
            Assert.Equal(1.0, result.Summary.Headroom.ReachedAtMultiplier);
            Assert.Equal(AsOf.AddHours(21), result.Summary.Headroom.ReachedAtUtc);
            Assert.Contains("already reaches the 80% limit at today's queries, first at 11-30 21:00 UTC", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
            Assert.InRange(result.ProjectedWeeklyPeak, peak - 0.5, peak + 0.5);
            Assert.Equal(result.Hours.Take(168).Max(h => h.ProjectedP95), result.ProjectedWeeklyPeak, 2);
            Assert.Contains(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"is {result.ProjectedWeeklyPeak:0.#}% at {applied:0.0#}x queries"), result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void LimitReachedOnlyThroughTheMultiplierHasItsFirstHourAndPeakAtThatMultiplier()
    {
        // 18.6 + 0.4 x load + 5 peaks at 73.6% at 1x, so 80% is reached at 1 + 6.4 / 50 = 1.13x. At 1.2x each hour adds
        // 0.08 x load: 22:00 projects 81.2%, the first hour at or over 80%, 21:00 projects 78.8% and 23:00 peaks at 83.6%.
        var cpu = Cpu((h, i) => 18.6 + 0.4 * LoadWithSpike(h) + Noise(i));

        var result = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.InRange(result.Summary!.Headroom.ReachedAtMultiplier!.Value, 1.1, 1.16);
        Assert.Equal(AsOf.AddHours(22), result.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary.Headroom.State);
        Assert.InRange(result.ProjectedWeeklyPeak, 83.1, 84.1);
        Assert.Equal(result.Hours.Take(168).Max(h => h.ProjectedP95), result.ProjectedWeeklyPeak, 2);
        Assert.Contains(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"It is {result.ProjectedWeeklyPeak:0.#}% at 1.2x queries, first over the limit at 11-30 22:00 UTC."), result.Summary.Headroom.Sentence, StringComparison.Ordinal);

        // At today's queries the same server reaches the limit only with growth, so there is no date.
        var today = Project(cpu, load: LoadHours());
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, today.Summary.Headroom.State);
        Assert.Null(today.Summary.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void ServerThatBendsAboveItsRangeFailsAndTheMultiplierIsNotOffered()
    {
        // Linear up to 95/sec, then 1.2 more points for every request/sec above it.
        var cpu = Cpu((h, i) => 5.0 + 0.4 * Load(h) + 1.2 * Math.Max(0, Load(h) - 95.0) + Noise(i));
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, Load(h.Hour))).ToList();

        var result = Project(cpu, load: load, multiplier: 1.5);

        Assert.False(result.Multiplier!.Passed);
        Assert.Equal(1.0, result.QueriesMultiplierApplied);
        Assert.Equal(1.0, result.Summary!.Headroom.HighestMultiplierOffered);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "queries_multiplier_ignored");
        Assert.All(result.Hours, h => Assert.False(h.BeyondMeasuredLoad));
    }

    [Fact]
    public void QuietServerGetsThePlainSentenceAndNoDetail()
    {
        var cpu = Cpu((h, i) => 1.0 + 0.02 * LoadWithSpike(h) + Noise(i) * 0.1);

        var result = Project(cpu, load: LoadHours());

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal("No CPU limit within 4 weeks at up to 1.2x queries.", result.Summary!.QuietSentence);
        Assert.Equal(result.Summary.QuietSentence, result.Summary.Headroom.Sentence);
        Assert.Equal(PerfCastHeadroomState.Quiet, result.Summary.Headroom.State);
        Assert.Empty(result.Hours);
    }

    [Fact]
    public void BusyServerIsNotQuiet()
    {
        var result = Project(Cpu((h, i) => Pattern(h) + Noise(i)));

        Assert.Null(result.Summary!.QuietSentence);
        Assert.NotEmpty(result.Hours);
    }

    [Fact]
    public void HourlyFiguresFromMinutesUseTheContinuousPercentile()
    {
        DateTime hour = AsOf.AddHours(-1);
        var minutes = Enumerable.Range(0, 40).Select(m => (hour.AddMinutes(m), (double)m)).ToList();

        var hours = CpuHourSample.FromMinutes(minutes);

        var only = Assert.Single(hours);
        Assert.Equal(40, only.SampledMinutes);
        Assert.Equal(19.5, only.MeanPercent, 6);
        Assert.Equal(37.05, only.P95Percent, 6);
    }
}
