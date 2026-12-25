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

    /// <summary>#11073: a multiplier shows to the hundredth, and a positive one that would show as 0 keeps two significant digits.</summary>
    [Theory]
    [InlineData(1.333, 1.33)]
    [InlineData(2.0, 2.0)]
    [InlineData(0.005, 0.01)]
    [InlineData(0.004, 0.004)]
    [InlineData(0.00449, 0.0045)]
    [InlineData(0.0000123, 0.000012)]
    [InlineData(1.23e-16, 1.2e-16)]
    [InlineData(0.0, 0.0)]
    public void A_shown_multiplier_never_reads_as_zero_for_a_positive_one(double multiplier, double shown) =>
        Assert.Equal(shown, CpuHeadroomEngine.ShownMultiplier(multiplier));

    /// <summary>#11073: the sentences' multiplier text keeps two significant digits for any positive multiplier the tool accepts (above 0),
    /// with no exponent, and reads as the number the reply shows (ShownMultiplier). At or over 0.005 it keeps each sentence's own decimals.</summary>
    [Theory]
    [InlineData(0.004, 0, "0.004")]
    [InlineData(0.004, 1, "0.004")]
    [InlineData(0.004, 2, "0.004")]
    [InlineData(0.00449, 1, "0.0045")]
    [InlineData(1e-16, 0, "0.0000000000000001")]
    [InlineData(1.23e-16, 1, "0.00000000000000012")]
    [InlineData(2.0, 0, "2")]
    [InlineData(2.0, 1, "2.0")]
    [InlineData(2.0, 2, "2.00")]
    [InlineData(1.333, 1, "1.33")]
    public void The_multiplier_text_keeps_two_significant_digits_and_matches_the_shown_number(double multiplier, int minDecimals, string text)
    {
        Assert.Equal(text, CpuHeadroomEngine.ShownMultiplierText(multiplier, minDecimals));
        Assert.Equal(CpuHeadroomEngine.ShownMultiplier(multiplier), double.Parse(text, System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>#11073: at a 0.004 request the headroom sentence and the ceilings' nothing sentence name 0.004x, as
    /// queries_multiplier_applied does, not 0.0x.</summary>
    [Fact]
    public void A_small_multiplier_reads_in_the_headroom_and_ceilings_sentences_as_the_reply_shows_it()
    {
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));

        var result = Project(cpu, load: LoadHours(), multiplier: 0.004);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(0.004, CpuHeadroomEngine.ShownMultiplier(result.QueriesMultiplierApplied));
        Assert.Contains("at 0.004x queries", result.Summary!.Headroom.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("0.0x", result.Summary.Headroom.Sentence, StringComparison.Ordinal);

        var ceilings = CeilingsEngine.Compute(new CeilingsRequest(
            result.HeadroomHours, result.Summary.Limit.Value, [], [], 0.004, 28, result.HourOfWeek));
        Assert.True(ceilings.NothingToRecommend);
        Assert.Equal("No change needed for 0.004x queries within 4 weeks: the limit is not reached.", ceilings.Sentence);
    }

    /// <summary>#11073: a 0.004 request on a server that offers no multiplier names 0.004x in its not-applied sentence, not 0x.</summary>
    [Fact]
    public void A_small_multiplier_not_offered_names_itself_in_the_ignored_sentence()
    {
        var cpu = Cpu((h, i) => 5.0 + 0.4 * Load(h) + 1.2 * Math.Max(0, Load(h) - 95.0) + Noise(i));
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, Load(h.Hour))).ToList();

        var result = Project(cpu, load: load, multiplier: 0.004);

        Assert.False(result.Multiplier!.Passed);
        Assert.Contains(result.Summary!.Assumptions, a => a.Key == "queries_multiplier_ignored"
            && a.Sentence == "The queries multiplier 0.004x was not applied, because the multiplier is not offered for this server.");
    }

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

    /// <summary>#10640: a CPU count that changes every hour for 10 days (240 changes) lists the first change and the newest
    /// MaxCpuCountChangesListed - 1, counts the changes between them as left out, and the sentence names the second listed change's
    /// from count (it follows a gap) and ends with how many it leaves out.</summary>
    [Fact]
    public void ACpuCountThatKeepsChanging_ListsTheFirstAndTheNewestChanges_AndCountsTheRestLeftOut()
    {
        var counts = new List<CpuCountSample> { new(LookbackStart, 4) };
        for (int i = 1; i <= 240; i++)
        {
            counts.Add(new CpuCountSample(LookbackStart.AddHours(i), i % 2 == 1 ? 8 : 4));
        }

        var result = Project(Cpu((h, i) => Pattern(h) + Noise(i)), counts);

        const int listed = CpuHeadroomEngine.MaxCpuCountChangesListed;
        Assert.Equal(4, result.TodayCpuCount);
        Assert.Equal(listed, result.CpuCountChanges.Count);
        Assert.Equal(240 - listed, result.CpuCountChangesLeftOut);
        Assert.Equal(new CpuCountChange(LookbackStart.AddHours(1), 4, 8), result.CpuCountChanges[0]);
        Assert.Equal(new CpuCountChange(LookbackStart.AddHours(240 - listed + 2), 8, 4), result.CpuCountChanges[1]);
        Assert.Equal(new CpuCountChange(LookbackStart.AddHours(240), 8, 4), result.CpuCountChanges[^1]);
        Assert.StartsWith("CPU count went from 4 to 8 on 11-02 01:00, then from 8 to 4 on 11-11 06:00, then switched between 4 and 8 CPUs on 11-11 07:00, 11-11 08:00, ", result.CpuCountSentence, StringComparison.Ordinal);
        Assert.EndsWith(", 11-11 23:00 and 11-12 00:00. History is shown in today's 4 CPUs. 220 CPU count changes between the first and the newest 19 are left out.", result.CpuCountSentence, StringComparison.Ordinal);
        Assert.DoesNotContain("and back on", result.CpuCountSentence, StringComparison.Ordinal);
    }

    /// <summary>#11073: changes that each go back to the count before read as one clause that lists their times, not as "and back on"
    /// chained.</summary>
    [Fact]
    public void ACpuCountSwitchingBackAndForth_ListsTheSwitchesInOneClause()
    {
        var counts = new List<CpuCountSample>
        {
            new(LookbackStart, 4),
            new(LookbackStart.AddDays(7), 8),
            new(LookbackStart.AddDays(7).AddMinutes(6), 4),
            new(LookbackStart.AddDays(7).AddMinutes(9), 8),
            new(LookbackStart.AddDays(14), 4),
        };

        var result = Project(Cpu((h, i) => Pattern(h) + Noise(i)), counts);

        Assert.Equal(4, result.CpuCountChanges.Count);
        Assert.Equal("CPU count went from 4 to 8 on 11-09 00:00, then switched between 8 and 4 CPUs on 11-09 00:06, 11-09 00:09 and 11-16 00:00. History is shown in today's 4 CPUs.", result.CpuCountSentence);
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

    /// <summary>#10686: with exclude the fit's hours leave out the step's window, so the ceilings read attributes a crossing over the hours
    /// the projection was fit on and an incident the fit left out cannot lead it. Without a step choice every counted hour is a fit hour.</summary>
    [Fact]
    public void ExcludeLeavesTheStepWindowOutOfTheFitHours()
    {
        DateTime from = LookbackStart.AddDays(14);
        DateTime to = LookbackStart.AddDays(21);
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i) + (h >= from && h < to ? 30.0 : 0.0));

        var exclude = Project(cpu, choice: LevelShiftChoice.Exclude);
        var unresolved = Project(cpu);

        var fit = Assert.IsAssignableFrom<IReadOnlySet<DateTime>>(exclude.FitHoursUtc);
        Assert.DoesNotContain(fit, h => h >= from && h < to);
        Assert.Contains(from.AddHours(-1), fit);
        Assert.Contains(to, fit);
        Assert.Contains(from, unresolved.FitHoursUtc!);
        Assert.Contains(to.AddHours(-1), unresolved.FitHoursUtc!);
    }

    [Fact]
    public void SinceStepOnAnEndedEventRefitsFromItsEnd()
    {
        // A 30 point event from day 14 to day 21 that the level came back from. since_step refits from the event's end, so
        // the projection is the level after it, not the median of the event week and the week after (15 points over).
        DateTime from = LookbackStart.AddDays(14);
        DateTime to = LookbackStart.AddDays(21);
        var cpu = Cpu((h, i) => Pattern(h) + Noise(i) + (h >= from && h < to ? 30.0 : 0.0));

        var since = Project(cpu, choice: LevelShiftChoice.SinceStep);

        Assert.NotNull(since.LevelStep);
        Assert.Equal(to, since.LevelStep!.EndUtc);
        Assert.EndsWith("The step has ended, so the projection is refit from its end.", since.LevelStep.Sentence, StringComparison.Ordinal);
        Assert.Equal(1, since.LookbackWeeksUsed);
        // One week after the event is thin history: no band, low confidence.
        Assert.True(since.Summary!.LowConfidence);
        foreach (var hour in since.Hours)
        {
            Assert.InRange(hour.ProjectedP95, Pattern(hour.HourUtc) + P95Lift - 0.5, Pattern(hour.HourUtc) + P95Lift + 0.5);
        }
    }

    /// <summary>Batch requests by hour of day: 10/sec at midnight, 5 more each hour, 125/sec at 23:00.</summary>
    private static double Load(DateTime hour) => 10.0 + 5.0 * hour.Hour;

    /// <summary>One hour, 11-18 23:00, reaches 150/sec: the highest load the server has shown.</summary>
    private static readonly DateTime SpikeHour = LookbackStart.AddDays(16).AddHours(23);

    private static double LoadWithSpike(DateTime hour) => hour == SpikeHour ? 150.0 : Load(hour);

    private static List<LoadHourSample> LoadHours() =>
        LookbackHours().Select(h => new LoadHourSample(h.Hour, LoadWithSpike(h.Hour))).ToList();

    /// <summary>#10686: a passing server under the limit at the queries multiplier applied, with no date, judges its headroom hours at that
    /// multiplier, so the ceilings say no change is needed for the queries asked for, not for today's.</summary>
    [Fact]
    public void ANotReachedAnswerJudgesItsHeadroomHoursAtTheMultiplierApplied()
    {
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));

        var result = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.True(result.Multiplier.P95FitHolds);
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary!.Headroom.State);
        Assert.Null(result.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(1.2, result.HeadroomMultiplier);

        var ceilings = CeilingsEngine.Compute(new CeilingsRequest(
            result.HeadroomHours, result.Summary.Limit.Value, [], [], result.HeadroomMultiplier, 28, result.HourOfWeek));
        Assert.True(ceilings.NothingToRecommend);
        Assert.Contains("for 1.2x queries", ceilings.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#11040: with load on only the last <paramref name="hours"/> hours, the multiplier check counts that many hours and says
    /// "1 hour has" for one.</summary>
    [Theory]
    [InlineData(1, "The queries multiplier is not offered: only 1 hour has both CPU and batch requests, and the check needs 24.")]
    [InlineData(2, "The queries multiplier is not offered: only 2 hours have both CPU and batch requests, and the check needs 24.")]
    public void TooFewLoadHours_NameTheirCountInTheSentence(int hours, string expected)
    {
        var cpu = Cpu((h, i) => 5.0 + 0.4 * Load(h) + Noise(i));
        var load = LoadHours().TakeLast(hours).ToList();

        var result = Project(cpu, load: load, multiplier: 1.2);

        Assert.False(result.Multiplier!.Passed);
        Assert.Equal(expected, result.Multiplier.Sentence);
    }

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

        // At the 1.2x cap the 23:00 hour asks exactly the 150/sec shown, and an assumption says the multiplier stops there.
        var late = result.Hours.First(h => h.HourUtc.Hour == 23);
        var measured = Assert.Single(result.Summary.Assumptions, a => a.Key == "measured_load_only");
        Assert.Equal("The queries multiplier stops at the highest load the server has shown (150 batch requests/sec), so no hour is projected past measured load.", measured.Sentence);
        Assert.InRange(late.ProjectedP95, 70.0 - 1, 70.0 + 1);
    }

    [Fact]
    public void TenantLoadSentenceSpeaksOfTheTenantsAddedLoad_NotOfQueries()
    {
        // #11116: with tenants_to_add the CPU sentence read "at 1.1x queries" though the caller multiplied no queries.
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));
        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, LoadHours(), AsOf, QueriesMultiplier: 1.1)
            with { LoadLabel = CpuLoadLabel.DatabaseCpu });

        string sentence = result.Summary!.Headroom.Sentence;
        Assert.Contains(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"is {result.ProjectedWeeklyPeak:0.#}% at the tenants' added load, 1.1x the CPU tied to databases."), sentence, StringComparison.Ordinal);
        Assert.Contains("at up to 1.2x the CPU tied to databases", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("x queries", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void TenantLoadClamp_IsToldOnlyByTheTenantsAnswer_NotAlsoByTheEngine()
    {
        // #11116: the engine's queries_multiplier_clamped (2.0x) and the tenants answer's tenants_clamped (2.00x) said one clamp twice.
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));
        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, LoadHours(), AsOf, QueriesMultiplier: 2.0)
            with { LoadLabel = CpuLoadLabel.DatabaseCpu });

        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.DoesNotContain(result.Summary!.Assumptions, a => a.Key == "queries_multiplier_clamped");
        Assert.DoesNotContain("past the highest the server offers", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.Contains("at the tenants' added load, 1.2x the CPU tied to databases", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ReachJustPastTheAppliedMultiplierRoundsUpSoNoDateIsMissing()
    {
        // 14.8 + 0.4 x load, with one 160/sec hour, so up to 1.28x is offered. The 23:00 peak is 14.8 + 0.4 x 125 + 5 = 69.8%,
        // so 80% is reached at 1 + 10.2 / 50 = 1.204x. At the 1.2x asked the peak is 79.8%, under the limit, so the reach
        // is 1.21x (rounded up, never down to 1.2x) and no hour is over the limit.
        double SpikeTo160(DateTime h) => h == SpikeHour ? 160.0 : Load(h);
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, SpikeTo160(h.Hour))).ToList();
        var cpu = Cpu((h, i) => 14.8 + 0.4 * SpikeTo160(h));

        var result = Project(cpu, load: load, multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(1.28, result.Multiplier.HighestMultiplier);
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary!.Headroom.State);
        Assert.Equal(1.21, result.Summary.Headroom.ReachedAtMultiplier);
        Assert.Null(result.Summary.Headroom.ReachedAtUtc);
        Assert.Contains("reaches the 80% limit at 1.21x queries. It is 79.8% at 1.2x queries.", result.Summary.Headroom.Sentence, StringComparison.Ordinal);

        // At the reach given, the limit is reached, so the first hour over is given.
        var atReach = Project(cpu, load: load, multiplier: 1.21);
        Assert.Equal(1.21, atReach.Summary!.Headroom.ReachedAtMultiplier);
        Assert.NotNull(atReach.Summary.Headroom.ReachedAtUtc);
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
        Assert.DoesNotContain(result.Summary.Assumptions, a => a.Key == "measured_load_only");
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

    /* #10531: the save and a tripped guardrail ask for a projection that is never quiet. The same quiet server then keeps every hour of the
       lookahead and is not reached, with no quiet sentence. */
    [Fact]
    public void AQuietServer_AskedWithAllowQuietFalse_IsNotQuiet_AndKeepsEveryHour()
    {
        var cpu = Cpu((h, i) => 1.0 + 0.02 * LoadWithSpike(h) + Noise(i) * 0.1);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, LoadHours(), AsOf, AllowQuiet: false));

        Assert.Null(result.Summary!.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.True(result.Hours.Count >= CpuHeadroomEngine.MaxLookaheadDays * 24 - 1, $"{result.Hours.Count} hours");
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

    [Fact]
    public void FifteenSecondRowsFromMinutesCountOncePerMinute()
    {
        // 160 rows 15 seconds apart are 40 distinct minutes, as the store reader counts them, so 20 minutes of them
        // (80 rows) is not a counted hour.
        DateTime hour = AsOf.AddHours(-1);
        var rows = Enumerable.Range(0, 160).Select(i => (hour.AddSeconds(15 * i), 10.0 + i % 4)).ToList();

        var only = Assert.Single(CpuHourSample.FromMinutes(rows));
        Assert.Equal(40, only.SampledMinutes);
        Assert.Equal(11.5, only.MeanPercent, 6);

        var short20 = Assert.Single(CpuHourSample.FromMinutes(rows.Take(80)));
        Assert.Equal(20, short20.SampledMinutes);
    }

    [Fact]
    public void HistoryThatStoppedTwelveDaysBeforeAsOfIsLowConfidenceAndNotQuiet()
    {
        // A flat 10% server whose collector stopped 12 days before as_of: 16 covered days in 3 weeks, so the band is measured,
        // but the history is stale, so the answer is low confidence and makes no quiet claim.
        DateTime stopped = AsOf.AddDays(-12);
        var cpu = Cpu((h, i) => 10.0).Where(h => h.HourUtc < stopped).ToList();

        var result = Project(cpu);

        Assert.True(result.BandMeasured);
        Assert.True(result.Summary!.LowConfidence);
        Assert.Null(result.Summary.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.NotEmpty(result.Hours);
        var stale = Assert.Single(result.Summary.Assumptions, a => a.Key == "stale_history");
        Assert.Equal("The last counted CPU hour ends 12 days before the end of the window, more than 1 day, so the projection is low confidence.", stale.Sentence);

        // History that ends at as_of is not stale.
        var fresh = Project(Cpu((h, i) => 10.0));
        Assert.DoesNotContain(fresh.Summary!.Assumptions, a => a.Key == "stale_history");
        Assert.Equal(PerfCastHeadroomState.Quiet, fresh.Summary.Headroom.State);
    }

    [Fact]
    public void HourWhoseMeanIsOverItsNinetyFifthPercentileKeepsItsMeanAtOneTimes()
    {
        // 58 minutes at 70% and 2 at 100%: the continuous 95th percentile is 70% and the mean 71%. At today's queries nothing
        // is scaled, so every projected hour keeps the 71% mean over its 70% 95th percentile.
        DateTime last = AsOf.AddHours(-1);
        var minutes = Enumerable.Range(0, 60).Select(m => (last.AddMinutes(m), m < 58 ? 70.0 : 100.0)).ToList();
        var hour = Assert.Single(CpuHourSample.FromMinutes(minutes));
        Assert.Equal(71.0, hour.MeanPercent, 6);
        Assert.Equal(70.0, hour.P95Percent, 6);
        var cpu = LookbackHours().Select(h => hour with { HourUtc = h.Hour }).ToList();

        var result = Project(cpu);

        Assert.NotEmpty(result.Hours);
        Assert.All(result.Hours, h => Assert.Equal(71.0, h.ProjectedMean, 1));
        Assert.All(result.Hours, h => Assert.Equal(70.0, h.ProjectedP95, 1));
    }

    [Fact]
    public void MultiplierUnderTheRoundedUpReachHasNoDateAndTheReachHasOne()
    {
        // The same server as ReachJustPastTheAppliedMultiplierRoundsUpSoNoDateIsMissing: the unrounded reach is 1.204x, so
        // reached_at_multiplier is 1.21x. At 1.205x the peak is just over 80%, but 1.205x is under the reach given, so no date
        // is given. At 1.21x the first hour over is given.
        double SpikeTo160(DateTime h) => h == SpikeHour ? 160.0 : Load(h);
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, SpikeTo160(h.Hour))).ToList();
        var cpu = Cpu((h, i) => 14.8 + 0.4 * SpikeTo160(h));

        var under = Project(cpu, load: load, multiplier: 1.205);

        Assert.True(under.Multiplier!.Passed, under.Multiplier.Sentence);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, under.Summary!.Headroom.State);
        Assert.Equal(1.21, under.Summary.Headroom.ReachedAtMultiplier);
        Assert.Null(under.Summary.Headroom.ReachedAtUtc);

        var atReach = Project(cpu, load: load, multiplier: 1.21);
        Assert.Equal(1.21, atReach.Summary!.Headroom.ReachedAtMultiplier);
        Assert.NotNull(atReach.Summary.Headroom.ReachedAtUtc);
    }

    /// <summary>#10686: the ceilings' crossing is reached_at_utc. At 1.205x, past the unrounded 1.204x reach and under the 1.21x given, the
    /// peak is just over the limit and no date is given, so the headroom hours cross nowhere either. At 1.21x both name the same hour.</summary>
    [Fact]
    public void BetweenTheUnroundedAndTheGivenReachTheCeilingsCrossingIsTheHeadroomDate()
    {
        double SpikeTo160(DateTime h) => h == SpikeHour ? 160.0 : Load(h);
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, SpikeTo160(h.Hour))).ToList();
        var cpu = Cpu((h, i) => 14.8 + 0.4 * SpikeTo160(h));

        foreach (var multiplier in new[] { 1.205, 1.21 })
        {
            var result = Project(cpu, load: load, multiplier: multiplier);
            Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary!.Headroom.State);
            var ceilings = CeilingsEngine.Compute(new CeilingsRequest(
                result.HeadroomHours, result.Summary.Limit.Value, [], [], result.HeadroomMultiplier, 28, result.HourOfWeek));
            Assert.Equal(result.Summary.Headroom.ReachedAtUtc, ceilings.CrossingUtc);
            Assert.Equal(multiplier == 1.21, ceilings.CrossingUtc is not null);
        }
    }

    [Fact]
    public void UnresolvedStepOnAQuietServerKeepsItsHoursAndGetsNoQuietSentence()
    {
        // 5% CPU for two weeks, then 15%: a level step on a server whose outer band (about 29% at most) stays under half the
        // 80% limit. Unresolved, the answer is low confidence and keeps every hour. since_step resolves it and is quiet.
        DateTime stepAt = LookbackStart.AddDays(14);
        var cpu = Cpu((h, i) => (h >= stepAt ? 15.0 : 5.0) + Noise(i) * 0.1);

        var unresolved = Project(cpu);

        Assert.NotNull(unresolved.LevelStep);
        Assert.Equal(stepAt, unresolved.LevelStep!.StartUtc);
        Assert.True(unresolved.Summary.LowConfidence);
        Assert.True(unresolved.BandMeasured);
        Assert.Null(unresolved.Summary.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.NotReached, unresolved.Summary.Headroom.State);
        Assert.Equal(28 * 24, unresolved.Hours.Count);
        Assert.True(unresolved.Hours.Max(h => h.Upper95) <= 40.0, $"outer band peaks at {unresolved.Hours.Max(h => h.Upper95)}");

        var since = Project(cpu, choice: LevelShiftChoice.SinceStep);

        Assert.False(since.Summary.LowConfidence);
        Assert.Equal("No CPU limit within 4 weeks at today's queries.", since.Summary.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.Quiet, since.Summary.Headroom.State);
        Assert.Empty(since.Hours);
    }

    [Fact]
    public void SpikyWorkloadMovesTheNinetyFifthPercentileAlongItsOwnSlope()
    {
        // The mean rises 0.2 points per batch request/sec and the hourly 95th percentile 0.5. At 1x the 23:00 peak is
        // 10 + 0.5 x 125 = 72.5%, so 80% is reached at 1 + 7.5 / 62.5 = 1.12x on the 95th percentile's slope (the mean's
        // would need 1.3x, past the 1.2x offered). At 1.2x 22:00 projects 70 + 0.1 x 120 = 82%, the first hour over, and
        // 23:00 projects 85% for the 95th percentile and 35% for the mean.
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.2 * LoadWithSpike(h.Hour) + Noise(h.Index),
                10.0 + 0.5 * LoadWithSpike(h.Hour) + Noise(h.Index)))
            .ToList();

        var result = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.InRange(result.Multiplier.Slope, 0.19, 0.21);
        Assert.True(result.Multiplier.P95FitHolds);
        Assert.InRange(result.Multiplier.P95Slope, 0.49, 0.51);
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary.Headroom.State);
        Assert.InRange(result.Summary.Headroom.ReachedAtMultiplier!.Value, 1.1, 1.14);
        Assert.Equal(AsOf.AddHours(22), result.Summary.Headroom.ReachedAtUtc);
        var late = result.Hours.First(h => h.HourUtc.Hour == 23);
        Assert.InRange(late.ProjectedP95, 84.0, 86.0);
        Assert.InRange(late.ProjectedMean, 34.0, 36.0);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "queries_multiplier" && a.Sentence.Contains("moves along its own fit", StringComparison.Ordinal));
    }

    [Fact]
    public void WeakNinetyFifthPercentileFitMovesByTheLargerSlope()
    {
        // The mean rises 0.4 points per batch request/sec. The hourly 95th percentile rises 0.1 on the quieter hours and
        // jumps 30 points from 110/sec, so its own fit misses the busiest 20% and fails. It moves by the larger slope, 0.4:
        // at 1.2x the 23:00 hour projects 10 + 0.1 x 125 + 30 + 0.4 x 0.2 x 125 = 62.5%, not 55% on its own 0.1.
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.4 * LoadWithSpike(h.Hour) + Noise(h.Index),
                10.0 + 0.1 * LoadWithSpike(h.Hour) + (LoadWithSpike(h.Hour) >= 110.0 ? 30.0 : 0.0) + Noise(h.Index)))
            .ToList();

        var result = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.False(result.Multiplier.P95FitHolds);
        Assert.InRange(result.Multiplier.P95Slope, 0.39, 0.41);
        var late = result.Hours.First(h => h.HourUtc.Hour == 23);
        Assert.InRange(late.ProjectedP95, 61.5, 63.5);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "queries_multiplier" && a.Sentence.Contains("larger of its slope and the mean's", StringComparison.Ordinal));
    }

    [Fact]
    public void SteeperMeanAboveOneTimesIsHeldAtTheNinetyFifthPercentile()
    {
        // The review's example: mean = 10 + 0.5 x load and 95th percentile = 30 + 0.2 x load, load 10 to 60 by hour of the
        // day, so the 95th percentile is over the mean in every typical hour. One 72/sec hour (at or over the mean there too)
        // offers 1.2x. At 1.2x a 60/sec hour projects 42 + 0.2 x 0.2 x 60 = 44.4% for the 95th percentile, and the mean's
        // own line would give 40 + 0.5 x 0.2 x 60 = 46%, above it.
        static double LoadAt(DateTime h) => h == SpikeHour ? 72.0 : 10.0 + 2.5 * Math.Min(h.Hour, 20);
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                10.0 + 0.5 * LoadAt(h.Hour) + Noise(h.Index),
                Math.Max(30.0 + 0.2 * LoadAt(h.Hour), 10.0 + 0.5 * LoadAt(h.Hour)) + Noise(h.Index)))
            .ToList();
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, LoadAt(h.Hour))).ToList();

        var result = Project(cpu, load: load, multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.True(result.Multiplier.P95FitHolds);
        Assert.InRange(result.Multiplier.Slope, 0.49, 0.51);
        Assert.InRange(result.Multiplier.P95Slope, 0.19, 0.21);
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        var busy = result.Hours.First(h => h.HourUtc.Hour == 21);
        Assert.InRange(busy.ProjectedP95, 44.0, 44.8);
        Assert.Equal(busy.ProjectedP95, busy.ProjectedMean);
        Assert.All(result.Hours, h => Assert.True(h.ProjectedMean <= h.ProjectedP95, $"{h.HourUtc:MM-dd HH}: mean {h.ProjectedMean} over 95th percentile {h.ProjectedP95}"));
    }

    [Fact]
    public void SteeperNinetyFifthPercentileBelowOneTimesHoldsTheMeanAtIt()
    {
        // The review's example: mean = 20 + 0.2 x load and 95th percentile = 0.5 x load, load 70 to 100 by hour of the day,
        // so the 95th percentile is over the mean in every hour. At 0.5x a 100/sec hour projects 50 - 0.5 x 0.5 x 100 = 25%
        // for the 95th percentile, and the mean's own line would give 40 - 0.2 x 0.5 x 100 = 30%, above it.
        static double LoadAt(DateTime h) => 70.0 + 1.5 * Math.Min(h.Hour, 20);
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(h.Hour, 60, 20.0 + 0.2 * LoadAt(h.Hour) + Noise(h.Index), 0.5 * LoadAt(h.Hour) + Noise(h.Index)))
            .ToList();
        var load = LookbackHours().Select(h => new LoadHourSample(h.Hour, LoadAt(h.Hour))).ToList();

        var result = Project(cpu, load: load, multiplier: 0.5);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.True(result.Multiplier.P95FitHolds);
        Assert.Equal(0.5, result.QueriesMultiplierApplied);
        var busy = result.Hours.First(h => h.HourUtc.Hour == 21);
        Assert.InRange(busy.ProjectedP95, 24.5, 25.5);
        Assert.Equal(busy.ProjectedP95, busy.ProjectedMean);
        Assert.All(result.Hours, h => Assert.True(h.ProjectedMean <= h.ProjectedP95, $"{h.HourUtc:MM-dd HH}: mean {h.ProjectedMean} over 95th percentile {h.ProjectedP95}"));
    }

    [Fact]
    public void WeakNinetyFifthPercentileFitGivesNoReachWithGrowthDateOrQuietPastToday()
    {
        // The mean rises 0.2 points per batch request/sec and holds. The hourly 95th percentile rises 0.6 up to 105/sec and
        // stays at 73% above it, so its own fit misses the busiest 20% and fails, and it moves by the larger slope, 0.6.
        // On that rejected slope the peak would reach 80% at 1 + 7 / (0.6 x 125) = 1.09x, first over at 18:00 at 1.2x.
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.2 * LoadWithSpike(h.Hour) + Noise(h.Index),
                10.0 + 0.6 * Math.Min(LoadWithSpike(h.Hour), 105.0) + Noise(h.Index)))
            .ToList();

        var result = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.False(result.Multiplier.P95FitHolds);
        Assert.InRange(result.Multiplier.P95Slope, 0.59, 0.61);
        Assert.Equal(1.2, result.QueriesMultiplierApplied);
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.Null(result.Summary.Headroom.ReachedAtMultiplier);
        Assert.Null(result.Summary.Headroom.ReachedAtUtc);
        Assert.Contains("No reach with growth or date is given", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.Equal(28 * 24, result.Hours.Count);

        // A small server with the same weak 95th percentile shape: quiet only at today's queries, never at 1.2x applied.
        var small = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                1.0 + 0.02 * LoadWithSpike(h.Hour) + Noise(h.Index) * 0.1,
                2.0 + 0.06 * Math.Min(LoadWithSpike(h.Hour), 105.0) + Noise(h.Index) * 0.1))
            .ToList();

        var smallAtToday = Project(small, load: LoadHours());
        var smallAtGrowth = Project(small, load: LoadHours(), multiplier: 1.2);

        Assert.False(smallAtToday.Multiplier!.P95FitHolds);
        Assert.Equal("No CPU limit within 4 weeks at today's queries.", smallAtToday.Summary.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.Quiet, smallAtToday.Summary.Headroom.State);
        Assert.Null(smallAtGrowth.Summary.QuietSentence);
        Assert.Equal(PerfCastHeadroomState.NotReached, smallAtGrowth.Summary.Headroom.State);
        Assert.Equal(28 * 24, smallAtGrowth.Hours.Count);
    }

    /// <summary>The weak 95th percentile fit of <see cref="WeakNinetyFifthPercentileFitGivesNoReachWithGrowthDateOrQuietPastToday"/>: the
    /// mean rises 0.2 points per batch request/sec and holds, the hourly 95th percentile rises 0.6 up to 105/sec and stays flat above it, so
    /// its own fit misses the busiest 20% and moves by the larger slope, 0.6. <paramref name="p95Base"/> is its level at no load.</summary>
    private static List<CpuHourSample> WeakNinetyFifthPercentileFitHours(double p95Base = 10.0) =>
        LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.2 * LoadWithSpike(h.Hour) + Noise(h.Index),
                p95Base + 0.6 * Math.Min(LoadWithSpike(h.Hour), 105.0) + Noise(h.Index)))
            .ToList();

    private static IEnumerable<(DateTime, double, double, double, double, double)> P95AndBand(CpuProjection projection) =>
        projection.Hours.Select(h => (h.HourUtc, h.ProjectedP95, h.Lower80, h.Upper80, h.Lower95, h.Upper95));

    private static double Present(double? value)
    {
        Assert.NotNull(value);
        return value.Value;
    }

    [Fact]
    public void WeakNinetyFifthPercentileFitBelowOneTimesKeepsTodaysPeakAndSaysTheDropIsNotKnown()
    {
        // #10796: at 0.5x the rejected 0.6 slope would drop the 73% peak by 0.6 x 0.5 x the hour's load, to about 35.5% at 125/sec. Below
        // 1x on a weak fit the 95th percentile and its band stay at today's and the peak is today's. The mean moves along its own fit,
        // which passed the check, and stays under the 95th percentile.
        var cpu = WeakNinetyFifthPercentileFitHours();
        var today = Project(cpu, load: LoadHours());
        var half = Project(cpu, load: LoadHours(), multiplier: 0.5);

        Assert.True(half.Multiplier!.Passed, half.Multiplier.Sentence);
        Assert.False(half.Multiplier.P95FitHolds);
        Assert.Equal(0.5, half.QueriesMultiplierApplied);
        Assert.Equal(28 * 24, half.Hours.Count);
        Assert.Equal(P95AndBand(today), P95AndBand(half));
        Assert.InRange(half.ProjectedWeeklyPeak, 72.0, 74.0);
        Assert.Equal(today.ProjectedWeeklyPeak, half.ProjectedWeeklyPeak);
        Assert.Equal(Present(half.UnroundedTodayPeakPercent), Present(half.UnroundedPeakPercent));
        Assert.Equal(Present(today.UnroundedPeakPercent), Present(half.UnroundedPeakPercent));
        var lateToday = today.Hours.First(h => h.HourUtc.Hour == 23);
        var lateHalf = half.Hours.First(h => h.HourUtc.Hour == 23);
        Assert.True(lateHalf.ProjectedMean < lateToday.ProjectedMean - 5.0, $"mean {lateHalf.ProjectedMean} at 0.5x against {lateToday.ProjectedMean} at 1x");
        Assert.All(half.Hours, h => Assert.True(h.ProjectedMean <= h.ProjectedP95, $"{h.HourUtc:MM-dd HH}: mean {h.ProjectedMean} over 95th percentile {h.ProjectedP95}"));
        Assert.Equal(PerfCastHeadroomState.NotReached, half.Summary.Headroom.State);
        Assert.Null(half.Summary.Headroom.ReachedAtMultiplier);
        Assert.Null(half.Summary.Headroom.ReachedAtUtc);
        Assert.Null(half.Summary.QuietSentence);
        Assert.StartsWith("The projected weekly CPU peak is 7", half.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(
            "%, under the 80% limit at today's queries. Its drop at 0.5x queries is not known, so today's peak is shown, and no reach with growth is given, because the hourly 95th percentile's own fit against batch requests misses the busiest 20%.",
            half.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
        // The SQL Server limits judge the cores the CPU slice needs on the same unmoved peak.
        Assert.Equal(today.ProjectedWeeklyPeak * 4 / 100d, PerformanceMonitor.Darling.Storage.SqlLimitsJudge.CoresNeeded(half));
        // A multiplier that 2 places show as 1.0 is named in full, so the sentence never reads as today's queries.
        var nearOne = Project(cpu, load: LoadHours(), multiplier: 0.999);
        Assert.Contains("Its drop at 0.999x queries is not known", nearOne.Summary.Headroom.Sentence, StringComparison.Ordinal);

        // A peak already over the limit today: at 0.5x the shown peak is still today's and the sentence says the drop is not known.
        var overCpu = WeakNinetyFifthPercentileFitHours(p95Base: 20.0);
        var overToday = Project(overCpu, load: LoadHours());
        var overHalf = Project(overCpu, load: LoadHours(), multiplier: 0.5);

        Assert.False(overHalf.Multiplier!.P95FitHolds);
        Assert.Equal(0.5, overHalf.QueriesMultiplierApplied);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, overHalf.Summary.Headroom.State);
        Assert.Equal(overToday.Summary.Headroom.ReachedAtUtc, overHalf.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(P95AndBand(overToday), P95AndBand(overHalf));
        Assert.Equal(overToday.ProjectedWeeklyPeak, overHalf.ProjectedWeeklyPeak);
        Assert.StartsWith("The projected weekly CPU peak (8", overHalf.Summary.Headroom.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(
            " UTC. Its drop at 0.5x queries is not known, because the hourly 95th percentile's own fit against batch requests misses the busiest 20%, so today's peak is shown.",
            overHalf.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
    }

    [Fact]
    public void WeakNinetyFifthPercentileFitBelowOneTimesLabelsTheCoresNeededAtTodaysQueries()
    {
        // #10796: at 0.5x on a weak fit the CPU slice's peak is today's 73.15% of 4 CPUs, so the limits section's cores needed (3) are
        // today's need and are labeled at today's queries, not at 0.5x.
        var request = new CpuProjectionRequest(WeakNinetyFifthPercentileFitHours(), FourCpus, LoadHours(), AsOf, QueriesMultiplier: 0.5);
        var half = CpuHeadroomEngine.Project(request);
        var facts = new PerformanceMonitor.Darling.Storage.SqlLimitsStoreFacts(
            PerformanceMonitor.Darling.Storage.DarlingSqlLimitsReader.StatusOk, null,
            new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), null, 4, null, null, [], [], [], null, null, null, null, null);

        var judged = PerformanceMonitor.Darling.Storage.SqlLimitsJudge.Judge(facts, request, half, null);

        Assert.False(half.Multiplier!.P95FitHolds);
        Assert.Equal(0.5, half.QueriesMultiplierApplied);
        var cores = Assert.Single(judged.Result!.Findings, f => f.Kind == SqlLimitKind.EditionCores && f.Subject == SqlLimitsEngine.CoresNeededSubject);
        Assert.Equal("At today's queries, CPU needs 3 logical CPUs, within the 24 this edition can use.", cores.Sentence);
    }

    [Fact]
    public void QuietWeakNinetyFifthPercentileFitBelowOneTimesKeepsTheDropNotKnownCaveat()
    {
        // #10796: a small server with a weak 95th percentile fit is quiet at today's queries. At 0.5x its quiet is judged at today's
        // queries, and the quiet sentence keeps the caveat that the drop at 0.5x is not known, with the reason (#10852): its 95th
        // percentile rises with the load and goes flat past 105/sec, so the fit misses its busiest hours.
        var small = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                1.0 + 0.02 * LoadWithSpike(h.Hour) + Noise(h.Index) * 0.1,
                2.0 + 0.06 * Math.Min(LoadWithSpike(h.Hour), 105.0) + Noise(h.Index) * 0.1))
            .ToList();

        var half = Project(small, load: LoadHours(), multiplier: 0.5);

        Assert.True(half.Multiplier!.Passed, half.Multiplier.Sentence);
        Assert.False(half.Multiplier.P95FitHolds);
        Assert.Equal(0.5, half.QueriesMultiplierApplied);
        Assert.Equal(PerfCastHeadroomState.Quiet, half.Summary.Headroom.State);
        Assert.Equal(P95FitFailure.BusiestHours, half.Multiplier.P95FitFailure);
        Assert.Equal(
            "No CPU limit within 4 weeks at today's queries. The CPU drop at 0.5x queries is not known, because the hourly 95th percentile's own fit against batch requests misses the busiest 20%.",
            half.Summary.QuietSentence);
        Assert.Equal(half.Summary.QuietSentence, half.Summary.Headroom.Sentence);
    }

    [Fact]
    public void WeakNinetyFifthPercentileFitAtAndAboveOneTimesIsUnchanged()
    {
        // #10796 changes only a weak fit below 1x. These figures are from a run of the code before it: at 1x and at 1.5x (clamped to the
        // 1.2x offered) the hours, the peaks and the sentence are as they were.
        var cpu = WeakNinetyFifthPercentileFitHours();
        var at1 = Project(cpu, load: LoadHours());
        var at15 = Project(cpu, load: LoadHours(), multiplier: 1.5);

        Assert.Equal(1.0, at1.QueriesMultiplierApplied);
        Assert.Equal(73.15, at1.ProjectedWeeklyPeak);
        Assert.Equal(73.15, Present(at1.UnroundedPeakPercent), 9);
        Assert.Equal(33095.68, Math.Round(at1.Hours.Sum(h => h.ProjectedP95), 4));
        Assert.Equal(132382.4, Math.Round(at1.Hours.Sum(h => h.Lower95 + h.Lower80 + h.Upper80 + h.Upper95), 4));
        Assert.Equal(12432, Math.Round(at1.Hours.Sum(h => h.ProjectedMean), 4));
        Assert.Equal(PerfCastHeadroomState.NotReached, at1.Summary.Headroom.State);
        Assert.Equal(
            "The projected weekly CPU peak is 73.2%, under the 80% limit at today's queries. No reach with growth is given, because the hourly 95th percentile's own fit against batch requests misses the busiest 20%.",
            at1.Summary.Headroom.Sentence);

        Assert.Equal(1.2, at15.QueriesMultiplierApplied);
        Assert.Equal(88.15, at15.ProjectedWeeklyPeak);
        Assert.Equal(88.15093665266423, Present(at15.UnroundedPeakPercent), 9);
        Assert.Equal(38539.32, Math.Round(at15.Hours.Sum(h => h.ProjectedP95), 4));
        Assert.Equal(154157.69, Math.Round(at15.Hours.Sum(h => h.Lower95 + h.Lower80 + h.Upper80 + h.Upper95), 4));
        Assert.Equal(14246.92, Math.Round(at15.Hours.Sum(h => h.ProjectedMean), 4));
        Assert.Equal(PerfCastHeadroomState.NotReached, at15.Summary.Headroom.State);
        Assert.Null(at15.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(
            "The projected weekly CPU peak is 73.2%, under the 80% limit at today's queries, and 88.2% at 1.2x queries on the larger of the two slopes. No reach with growth or date is given, because the hourly 95th percentile's own fit against batch requests misses the busiest 20%. The queries multiplier 1.5x is past the highest the server offers, so the projection is at 1.2x.",
            at15.Summary.Headroom.Sentence);
        Assert.Equal(P95FitFailure.BusiestHours, at1.Multiplier!.P95FitFailure);
    }

    /// <summary>#10852: the mean rises 0.2 points per batch request/sec and holds, and the hourly 95th percentile falls 0.1 from
    /// <paramref name="p95Base"/>, so its own fit predicts its busiest hours but its slope is not above 0. <paramref name="busyJump"/> lifts
    /// it at 110/sec and over, among the busiest 20% the fit is judged on, so a jump fails that half too.</summary>
    private static List<CpuHourSample> FallingNinetyFifthPercentileHours(double p95Base, double busyJump = 0.0) =>
        LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.2 * LoadWithSpike(h.Hour) + Noise(h.Index),
                p95Base - 0.1 * LoadWithSpike(h.Hour) + (LoadWithSpike(h.Hour) >= 110.0 ? busyJump : 0.0) + Noise(h.Index)))
            .ToList();

    [Fact]
    public void AFallingNinetyFifthPercentileFit_SaysItDoesNotRiseWithTheLoad_NotThatItMissesTheBusiestHours()
    {
        // #10852: the 95th percentile peaks at 69% at 10/sec and falls to 57.5% at 125/sec while the mean rises, and its busiest hours sit
        // on its line. The fit fails on its slope alone, so each sentence names the slope, never a miss of the busiest 20%.
        var cpu = FallingNinetyFifthPercentileHours(p95Base: 70.0);
        var at1 = Project(cpu, load: LoadHours());
        var half = Project(cpu, load: LoadHours(), multiplier: 0.5);
        var grow = Project(cpu, load: LoadHours(), multiplier: 1.2);

        Assert.True(at1.Multiplier!.Passed, at1.Multiplier.Sentence);
        Assert.False(at1.Multiplier.P95FitHolds);
        Assert.Equal(P95FitFailure.Slope, at1.Multiplier.P95FitFailure);
        Assert.Equal(PerfCastHeadroomState.NotReached, at1.Summary.Headroom.State);
        Assert.EndsWith(
            "under the 80% limit at today's queries. No reach with growth is given, because the hourly 95th percentile does not rise with batch requests.",
            at1.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
        Assert.Equal(0.5, half.QueriesMultiplierApplied);
        Assert.EndsWith(
            "Its drop at 0.5x queries is not known, so today's peak is shown, and no reach with growth is given, because the hourly 95th percentile does not rise with batch requests.",
            half.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
        Assert.Equal(1.2, grow.QueriesMultiplierApplied);
        Assert.EndsWith(
            "at 1.2x queries on the larger of the two slopes. No reach with growth or date is given, because the hourly 95th percentile does not rise with batch requests.",
            grow.Summary.Headroom.Sentence,
            StringComparison.Ordinal);

        // A peak already over the limit today: at 0.5x the drop is not known for the same reason.
        var overHalf = Project(FallingNinetyFifthPercentileHours(p95Base: 90.0), load: LoadHours(), multiplier: 0.5);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, overHalf.Summary.Headroom.State);
        Assert.EndsWith(
            " UTC. Its drop at 0.5x queries is not known, because the hourly 95th percentile does not rise with batch requests, so today's peak is shown.",
            overHalf.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
        Assert.All(new[] { at1, half, grow, overHalf }, p => Assert.DoesNotContain("busiest 20%", p.Summary.Headroom.Sentence, StringComparison.Ordinal));
    }

    [Fact]
    public void AFallingNinetyFifthPercentileFit_TheMultiplierCheckAndItsAssumption_SayItDoesNotRiseWithTheLoad()
    {
        // #10852: the multiplier check's sentence, which is also the queries_multiplier assumption, names the slope when only the slope
        // fails, and gives no busiest-hours miss beside it.
        var at1 = Project(FallingNinetyFifthPercentileHours(p95Base: 70.0), load: LoadHours());
        string assumption = Assert.Single(at1.Summary.Assumptions, a => a.Key == "queries_multiplier").Sentence;

        Assert.Equal(P95FitFailure.Slope, at1.Multiplier!.P95FitFailure);
        Assert.Contains(" The hourly 95th percentile does not move along its own fit, because the hourly 95th percentile does not rise with batch requests (slope -0.", at1.Multiplier.Sentence, StringComparison.Ordinal);
        Assert.Contains("). Above today's queries it moves by the larger of its slope and the mean's, ", at1.Multiplier.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(" points per batch request/sec, and below them it stays at today's.", at1.Multiplier.Sentence, StringComparison.Ordinal);
        Assert.Equal(at1.Multiplier.Sentence, assumption);
        // The mean's own check sentence names the busiest 20% it predicts, so only the 95th percentile's part is read for the miss.
        string p95Part = at1.Multiplier.Sentence[at1.Multiplier.Sentence.IndexOf(" The hourly 95th percentile", StringComparison.Ordinal)..];
        Assert.DoesNotContain("busiest 20%", p95Part, StringComparison.Ordinal);
    }

    [Fact]
    public void ANinetyFifthPercentileFitThatFailsBothHalves_NamesBoth()
    {
        // #10852: the 95th percentile falls 0.1 on the quieter hours and jumps 30 points at 110/sec and over, so its fit fails on its slope
        // and on its busiest hours, and the sentence names both. Its peak is 69% at 110/sec, under the limit.
        var cpu = FallingNinetyFifthPercentileHours(p95Base: 50.0, busyJump: 30.0);
        var at1 = Project(cpu, load: LoadHours());
        var half = Project(cpu, load: LoadHours(), multiplier: 0.5);

        Assert.True(at1.Multiplier!.Passed, at1.Multiplier.Sentence);
        Assert.Equal(P95FitFailure.Both, at1.Multiplier.P95FitFailure);
        Assert.Contains(" The hourly 95th percentile does not move along its own fit, because the hourly 95th percentile does not rise with batch requests, and its own fit misses the busiest 20% (slope -0.", at1.Multiplier.Sentence, StringComparison.Ordinal);
        Assert.Contains(", busiest 20% missed by ", at1.Multiplier.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(
            "No reach with growth is given, because the hourly 95th percentile does not rise with batch requests, and its own fit misses the busiest 20%.",
            at1.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
        Assert.EndsWith(
            "and no reach with growth is given, because the hourly 95th percentile does not rise with batch requests, and its own fit misses the busiest 20%.",
            half.Summary.Headroom.Sentence,
            StringComparison.Ordinal);
    }

    [Fact]
    public void HoldingNinetyFifthPercentileFitBelowOneTimesStillDropsAlongItsSlope()
    {
        // The series of SpikyWorkloadMovesTheNinetyFifthPercentileAlongItsOwnSlope at 0.5x. Its own fit holds, so the 23:00 hour drops from
        // 72.5% to 72.5 - 0.5 x 0.5 x 125 = 41.25%, and the peak with it.
        var cpu = LookbackHours()
            .Select(h => new CpuHourSample(
                h.Hour,
                60,
                5.0 + 0.2 * LoadWithSpike(h.Hour) + Noise(h.Index),
                10.0 + 0.5 * LoadWithSpike(h.Hour) + Noise(h.Index)))
            .ToList();
        var today = Project(cpu, load: LoadHours());
        var half = Project(cpu, load: LoadHours(), multiplier: 0.5);

        Assert.True(half.Multiplier!.P95FitHolds);
        Assert.Equal(0.5, half.QueriesMultiplierApplied);
        var late = half.Hours.First(h => h.HourUtc.Hour == 23);
        Assert.InRange(late.ProjectedP95, 40.0, 42.5);
        Assert.True(half.ProjectedWeeklyPeak < today.ProjectedWeeklyPeak - 20.0, $"peak {half.ProjectedWeeklyPeak} at 0.5x against {today.ProjectedWeeklyPeak} at 1x");
        Assert.True(Present(half.UnroundedPeakPercent) < Present(half.UnroundedTodayPeakPercent) - 20.0);
        Assert.DoesNotContain("not known", half.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void CpuCountSamplesInLocalTimeAreReadAsUtc()
    {
        // 4 CPUs, then 8 for the last two weeks, given once as UTC and once as the same instants in local time.
        DateTime eightFrom = AsOf.AddDays(-14);
        var utcCounts = new[] { new CpuCountSample(LookbackStart, 4), new CpuCountSample(eightFrom, 8) };
        var localCounts = new[] { new CpuCountSample(LookbackStart.ToLocalTime(), 4), new CpuCountSample(eightFrom.ToLocalTime(), 8) };
        var cpu = LookbackHours()
            .Select(h =>
            {
                double f = h.Hour >= eightFrom ? 0.5 : 1.0;
                return new CpuHourSample(h.Hour, 60, (Pattern(h.Hour) + Noise(h.Index)) * f, (Pattern(h.Hour) + Noise(h.Index) + P95Lift) * f);
            })
            .ToList();

        var utc = Project(cpu, utcCounts);
        var local = Project(cpu, localCounts);

        Assert.Equal(8, local.TodayCpuCount);
        var change = Assert.Single(local.CpuCountChanges);
        Assert.Equal(eightFrom, change.ChangedAtUtc);
        Assert.Equal(DateTimeKind.Utc, change.ChangedAtUtc.Kind);
        Assert.Equal("CPU count went from 4 to 8 on 11-16 00:00. History is shown in today's 8 CPUs.", local.CpuCountSentence);
        Assert.Equal(utc.CpuCountSentence, local.CpuCountSentence);
        Assert.Equal(utc.Hours, local.Hours);
    }

    [Fact]
    public void HoursWithANonFiniteMeanOrPercentileAreLeftOutAndCounted()
    {
        // Every Tuesday 03:00: two with an infinite mean, two with a negative infinite 95th percentile.
        var clean = Cpu((h, i) => Pattern(h) + Noise(i));
        static bool Broken(DateTime h) => h.DayOfWeek == DayOfWeek.Tuesday && h.Hour == 3;
        var broken = clean
            .Select(h => !Broken(h.HourUtc) ? h
                : h.HourUtc.Day % 2 == 0 ? h with { MeanPercent = double.PositiveInfinity }
                : h with { P95Percent = double.NegativeInfinity })
            .ToList();

        var result = Project(broken);
        var without = Project(clean.Where(h => !Broken(h.HourUtc)).ToList());

        Assert.Equal(without.Hours, result.Hours);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "non_finite_hours" && a.Sentence.StartsWith("4 CPU hours have no finite mean or 95th percentile", StringComparison.Ordinal));
        Assert.DoesNotContain(without.Summary.Assumptions, a => a.Key == "non_finite_hours");
        Assert.All(result.Hours, h => Assert.True(double.IsFinite(h.ProjectedP95) && double.IsFinite(h.ProjectedMean) && double.IsFinite(h.Upper95)));
    }

    [Fact]
    public void HourWithNoPercentileFromTheFeederIsLeftOutNotReadAsAValue()
    {
        // #10546: a rollup feeder with a null P95 for an hour passes NaN. Every Monday 10:00 has none, so that hour of the
        // week falls back to the 10:00 median of the other days, weekdays 60% plus the 5-point lift.
        var clean = Cpu((h, i) => Pattern(h) + Noise(i));
        static bool NoP95(DateTime h) => h.DayOfWeek == DayOfWeek.Monday && h.Hour == 10;
        var fed = clean.Select(h => NoP95(h.HourUtc) ? h with { P95Percent = double.NaN } : h).ToList();

        var result = Project(fed);
        var without = Project(clean.Where(h => !NoP95(h.HourUtc)).ToList());

        Assert.Equal(without.Hours, result.Hours);
        Assert.InRange(result.Hours.First(h => NoP95(h.HourUtc)).ProjectedP95, 64.5, 65.5);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "non_finite_hours" && a.Sentence.StartsWith("4 CPU hours", StringComparison.Ordinal));
    }

    [Fact]
    public void TwoCountedHoursFourteenDaysApartAreThinAndNeverQuiet()
    {
        // Two 10% hours, the same hour of the week two weeks apart: two week blocks, but no covered day.
        var cpu = new[]
        {
            new CpuHourSample(AsOf.AddDays(-14).AddHours(-1), 60, 10.0, 10.0),
            new CpuHourSample(AsOf.AddHours(-1), 60, 10.0, 10.0),
        };

        var result = Project(cpu);

        Assert.Equal(2, result.LookbackWeeksUsed);
        Assert.True(result.Summary.LowConfidence);
        Assert.False(result.BandMeasured);
        Assert.Null(result.Summary.QuietSentence);
        Assert.NotEqual(PerfCastHeadroomState.Quiet, result.Summary.Headroom.State);
        Assert.NotEmpty(result.Hours);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "band" && a.Sentence.Contains("fewer than 14 UTC days of at least 12 counted hours", StringComparison.Ordinal));
    }

    [Fact]
    public void ThirteenCoveredDaysAreThinAndFourteenAreNot()
    {
        // The first 7 days of the lookback and its last 6 or 7, every hour 10%: two week blocks either way.
        foreach (var (lastDays, thin) in new[] { (6, true), (7, false) })
        {
            var cpu = LookbackHours()
                .Where(h => h.Hour < LookbackStart.AddDays(7) || h.Hour >= AsOf.AddDays(-lastDays))
                .Select(h => new CpuHourSample(h.Hour, 60, 10.0, 10.0))
                .ToList();

            var result = Project(cpu);

            Assert.Equal(2, result.LookbackWeeksUsed);
            Assert.Equal(thin, result.Summary.LowConfidence);
            Assert.Equal(!thin, result.BandMeasured);
            Assert.Equal(thin ? null : "No CPU limit within 4 weeks at today's queries.", result.Summary.QuietSentence);
        }
    }

    [Fact]
    public void LookaheadUnderAWeekJudgesStateDateAndQuietOnTheDaysAskedOnly()
    {
        // 10% every hour and 85% every Sunday at 12:00. As of Monday 11-30 00:00 that Sunday hour is 6.5 days ahead: past a
        // 1 or 6 day lookahead, inside a 7 day one.
        static bool SundayNoon(DateTime h) => h.DayOfWeek == DayOfWeek.Sunday && h.Hour == 12;
        var cpu = Cpu((h, i) => (SundayNoon(h) ? 80.0 : 5.0) + Noise(i) * 0.1);

        foreach (int days in new[] { 1, 6 })
        {
            var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf, LookaheadDays: days));

            Assert.Equal(PerfCastHeadroomState.Quiet, result.Summary.Headroom.State);
            Assert.Null(result.Summary.Headroom.ReachedAtMultiplier);
            Assert.Null(result.Summary.Headroom.ReachedAtUtc);
            Assert.Equal(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"No CPU limit within {days} day{(days == 1 ? "" : "s")} at today's queries."), result.Summary.QuietSentence);
            Assert.InRange(result.ProjectedWeeklyPeak, 9.5, 10.5);
        }

        var week = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf, LookaheadDays: 7));

        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, week.Summary.Headroom.State);
        Assert.Equal(AsOf.AddDays(6).AddHours(12), week.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(7 * 24, week.Hours.Count);
        Assert.Contains("The projected weekly CPU peak (85%) already reaches the 80% limit", week.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ReachWithGrowthInsideAShortLookaheadHasNoDatePastIt()
    {
        // The linear server at 20 + 0.4 x load + 5 peaks at 75% at 1x, so 80% is reached at 1.1x, and every Sunday 12:00 is
        // at 85%. As of Monday, a 1 day lookahead is reached only with growth, and at today's queries nothing in it is over:
        // no date, not the Sunday hour 6.5 days ahead.
        static bool SundayNoon(DateTime h) => h.DayOfWeek == DayOfWeek.Sunday && h.Hour == 12;
        var cpu = Cpu((h, i) => (SundayNoon(h) ? 80.0 : 20.0 + 0.4 * LoadWithSpike(h)) + Noise(i));

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, LoadHours(), AsOf, LookaheadDays: 1));

        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, result.Summary.Headroom.State);
        Assert.InRange(result.Summary.Headroom.ReachedAtMultiplier!.Value, 1.05, 1.15);
        Assert.Null(result.Summary.Headroom.ReachedAtUtc);
        Assert.Equal(24, result.Hours.Count);
        Assert.StartsWith("The projected CPU peak within 1 day reaches the 80% limit", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void PeakJustUnderTheLimitIsNeverReachedAtOneTimesWithADate()
    {
        // No noise, 0.4 points per batch request/sec: the 23:00 peak at 1x is c + 0.4 x 125 + 5. At c = 24.996 it is
        // 79.996%, which rounds to 80.00 but is under the 80% limit, so it is reached only with growth, just over 1x, and
        // has no date at today's queries. At c = 25.004 it is 80.004%, reached at today's queries from 23:00.
        var under = Project(Cpu((h, _) => 24.996 + 0.4 * LoadWithSpike(h)), load: LoadHours());

        Assert.True(under.Multiplier!.Passed, under.Multiplier.Sentence);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, under.Summary.Headroom.State);
        Assert.Equal(1.01, under.Summary.Headroom.ReachedAtMultiplier);
        Assert.Null(under.Summary.Headroom.ReachedAtUtc);
        Assert.Contains("limit at 1.01x queries", under.Summary.Headroom.Sentence, StringComparison.Ordinal);

        var over = Project(Cpu((h, _) => 25.004 + 0.4 * LoadWithSpike(h)), load: LoadHours());

        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, over.Summary.Headroom.State);
        Assert.Equal(1.0, over.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(AsOf.AddHours(23), over.Summary.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void SameHoursMissingEveryDayAreThinAndNeverQuiet()
    {
        // Every day of the lookback at 10%, but only from 00:00 to 11:00, to 18:00 or to 19:00: 28 covered days in 4 weeks
        // each time. 12 or 19 of the 24 hours of the day are thin, 20 are not.
        foreach (var (lastHour, thin) in new[] { (11, true), (18, true), (19, false) })
        {
            var cpu = LookbackHours()
                .Where(h => h.Hour.Hour <= lastHour)
                .Select(h => new CpuHourSample(h.Hour, 60, 10.0, 10.0))
                .ToList();

            var result = Project(cpu);

            Assert.Equal(4, result.LookbackWeeksUsed);
            Assert.Equal(thin, result.Summary.LowConfidence);
            Assert.Equal(!thin, result.BandMeasured);
            Assert.Equal(thin ? null : "No CPU limit within 4 weeks at today's queries.", result.Summary.QuietSentence);
            Assert.Equal(thin ? PerfCastHeadroomState.NotReached : PerfCastHeadroomState.Quiet, result.Summary.Headroom.State);
            if (thin)
            {
                Assert.Contains(result.Summary.Assumptions, a => a.Key == "band" && a.Sentence.Contains(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"fewer than 20 of the 24 UTC hours of the day ({lastHour + 1} here)"), StringComparison.Ordinal));
            }
        }
    }

    [Fact]
    public void CpuCountChangeAfterTheLastCountedHourSetsTodaysCount()
    {
        // 4 CPUs, then 8 from 23:30 on the last day. The 23:00 hour has 20 sampled minutes and does not count, so the last
        // counted hour, 22:00, is still at 4 CPUs. Today's count is the 8 at the as-of time, and history is halved into it.
        DateTime eightFrom = AsOf.AddMinutes(-30);
        var cpu = Cpu((h, i) => Pattern(h) + 20.0 + Noise(i))
            .Select(h => h.HourUtc == AsOf.AddHours(-1) ? h with { SampledMinutes = 20 } : h)
            .ToList();

        var same = Project(cpu);
        var result = Project(cpu, new[] { new CpuCountSample(LookbackStart, 4), new CpuCountSample(eightFrom, 8) });

        Assert.Equal(4, same.TodayCpuCount);
        Assert.Equal(8, result.TodayCpuCount);
        var change = Assert.Single(result.CpuCountChanges);
        Assert.Equal(eightFrom, change.ChangedAtUtc);
        Assert.Equal("CPU count went from 4 to 8 on 11-29 23:30. History is shown in today's 8 CPUs.", result.CpuCountSentence);
        Assert.Equal(same.Hours.Count, result.Hours.Count);
        for (int i = 0; i < same.Hours.Count; i++)
        {
            Assert.Equal(same.Hours[i].ProjectedP95 / 2, result.Hours[i].ProjectedP95, 1);
        }
    }

    [Fact]
    public void LoadHoursWithANonFiniteRateAreLeftOutAndCounted()
    {
        // The linear server, with every Thursday 05:00 load hour at positive infinity, negative infinity or NaN.
        var cpu = Cpu((h, i) => 5.0 + 0.4 * LoadWithSpike(h) + Noise(i));
        static bool Broken(DateTime h) => h.DayOfWeek == DayOfWeek.Thursday && h.Hour == 5;
        var broken = LoadHours()
            .Select(l => !Broken(l.HourUtc) ? l
                : l with { BatchRequestsPerSecond = (l.HourUtc.Day % 3) switch { 0 => double.PositiveInfinity, 1 => double.NegativeInfinity, _ => double.NaN } })
            .ToList();

        var result = Project(cpu, load: broken, multiplier: 1.2);
        var without = Project(cpu, load: LoadHours().Where(l => !Broken(l.HourUtc)).ToList(), multiplier: 1.2);

        Assert.Contains(broken, l => double.IsPositiveInfinity(l.BatchRequestsPerSecond));
        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(without.Multiplier!.Slope, result.Multiplier.Slope, 9);
        Assert.Equal(without.Multiplier.HighestLoad, result.Multiplier.HighestLoad);
        Assert.Equal(without.Hours, result.Hours);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "non_finite_load_hours" && a.Sentence.StartsWith("4 load hours have no finite batch requests/sec", StringComparison.Ordinal));
        Assert.DoesNotContain(without.Summary.Assumptions, a => a.Key == "non_finite_load_hours");
    }

    /// <summary>The as-of hour of the window tests, a Monday at 10:00 UTC.</summary>
    private static readonly DateTime WindowAsOf = new(2026, 11, 30, 10, 0, 0, DateTimeKind.Utc);

    /// <summary>One sample in every minute of [asOf - days, asOf), as the store reader reads the window, at a level that
    /// cycles 50%, 58% and 66% by UTC day, so the lookback weeks differ and the band has a measured spread.</summary>
    private static IReadOnlyList<CpuHourSample> EveryMinuteOfTheWindow(DateTime asOf, int days)
    {
        DateTime from = asOf.AddDays(-days);
        return CpuHourSample.FromMinutes(Enumerable.Range(0, days * 24 * 60)
            .Select(m => from.AddMinutes(m))
            .Select(t => (t, 50.0 + 8.0 * ((t - DateTime.UnixEpoch).Days % 3))));
    }

    [Theory]
    [InlineData(0, 28, 4)]
    [InlineData(30, 28, 4)]
    [InlineData(59, 28, 4)]
    [InlineData(0, 14, 2)]
    [InlineData(30, 14, 2)]
    [InlineData(59, 14, 2)]
    public void PartialEdgeHoursOfTheWindowFoldIntoItsWholeWeeks(int minute, int days, int weeks)
    {
        // At half past the hour both partial edge hours hold 30 minutes and count, so the counted hours span one hour more
        // than the window's whole weeks. That hour is part of the oldest week, not a week of its own.
        DateTime asOf = WindowAsOf.AddMinutes(minute);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(
            EveryMinuteOfTheWindow(asOf, days), FourCpus, Array.Empty<LoadHourSample>(), asOf, LookbackDays: days));

        Assert.Equal(weeks, result.LookbackWeeksUsed);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "model" && a.Sentence.Contains($"over the {weeks} lookback weeks used", StringComparison.Ordinal));
    }

    [Fact]
    public void BandAtHalfPastTheHourWidensOverFourLookbackWeeks()
    {
        DateTime asOf = WindowAsOf.AddMinutes(30);
        var cpu = EveryMinuteOfTheWindow(asOf, 28);
        Assert.Equal(28 * 24 + 1, cpu.Count);
        Assert.Equal(30, cpu[0].SampledMinutes);
        Assert.Equal(30, cpu[^1].SampledMinutes);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), asOf, LookbackDays: 28));

        // Week k ahead of n lookback weeks widens by sqrt(1 + k/n). The same hour of the week 1 and 4 weeks ahead has one
        // projection, and its band widths are in the ratio sqrt(2 / 1.25), 1.265, over 4 weeks (1.225 over 5).
        Assert.True(result.BandMeasured);
        DateTime start = CpuHeadroomEngine.HourOf(asOf);
        var weekOne = result.Hours.Single(h => h.HourUtc == start.AddDays(1));
        var weekFour = result.Hours.Single(h => h.HourUtc == start.AddDays(22));
        Assert.Equal(weekOne.ProjectedP95, weekFour.ProjectedP95);
        double ratio = (weekFour.Upper95 - weekFour.ProjectedP95) / (weekOne.Upper95 - weekOne.ProjectedP95);
        Assert.InRange(ratio, Math.Sqrt(2 / 1.25) - 0.01, Math.Sqrt(2 / 1.25) + 0.01);
    }

    /// <summary>A 28 day window of whole hours at 10% whose hour of the week at <see cref="WindowAsOf"/> holds 90% four
    /// weeks back, then 20%, 70% and 20%, ending at <paramref name="asOf"/>. At half past the hour the two edge hours hold
    /// 30 minutes each and are both 90%, with the newest the hour that holds the as-of time.</summary>
    private static List<CpuHourSample> EdgeHalvesHistory(DateTime asOf)
    {
        DateTime first = CpuHeadroomEngine.HourOf(asOf.AddDays(-28));
        DateTime last = CpuHeadroomEngine.HourOf(asOf.AddTicks(-1));
        double[] slot = { 90, 20, 70, 20, 90 };
        var hours = new List<CpuHourSample>();
        for (DateTime h = first; h <= last; h = h.AddHours(1))
        {
            int minutes = 60;
            if (h == first && asOf.AddDays(-28) > first)
            {
                minutes = 60 - asOf.Minute;
            }
            else if (h == last && asOf > last && asOf.Minute > 0)
            {
                minutes = asOf.Minute;
            }

            double p95 = CpuHeadroomEngine.HourOfWeek(h) == CpuHeadroomEngine.HourOfWeek(WindowAsOf)
                ? slot[(int)((h - WindowAsOf.AddDays(-28)).TotalDays / 7)]
                : 10;
            hours.Add(new CpuHourSample(h, minutes, p95, p95));
        }

        return hours;
    }

    [Fact]
    public void EdgeHalvesAtHalfPastTheHourShareOneVoteInTheirHourOfTheWeek()
    {
        // As-of time 10:30: the oldest edge (10:30 to 11:00 four weeks back) and the newest (10:00 to 10:30 today) fall in
        // the same hour of the week, at 90% each, with the three whole weeks between at 20%, 70% and 20%. As one vote of
        // 90% (30 and 30 minutes, weighted) the hour is the median of 20, 20, 70 and 90, 45%. Two votes would give 70%.
        DateTime asOf = WindowAsOf.AddMinutes(30);
        var cpu = EdgeHalvesHistory(asOf);
        Assert.Equal(28 * 24 + 1, cpu.Count);
        Assert.Equal(30, cpu[0].SampledMinutes);
        Assert.Equal(30, cpu[^1].SampledMinutes);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), asOf, LookbackDays: 28));

        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.Equal(45.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
        Assert.Equal(45.0, result.Hours.Single(h => h.HourUtc == WindowAsOf.AddDays(7)).ProjectedP95, 2);
        Assert.Equal(10.0, result.Hours.Single(h => h.HourUtc == WindowAsOf.AddHours(1)).ProjectedP95, 2);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "edge_hours" && a.Sentence.Contains("30 and 30 sampled minutes", StringComparison.Ordinal));
        // Today's use is the newest hour's own 95th percentile, not the one vote.
        Assert.Equal(90.0, result.Summary.TodayUse!.Value, 2);
    }

    [Fact]
    public void WholeHourEdgesAtTheHourKeepAVoteEach()
    {
        // As-of time 10:00: every hour of the window is whole, so its hour of the week at 10:00 holds 90%, 20%, 70% and 20%,
        // one vote per week, and the median is 45% with no edge_hours assumption.
        var cpu = EdgeHalvesHistory(WindowAsOf);
        Assert.Equal(28 * 24, cpu.Count);
        Assert.All(cpu, h => Assert.Equal(60, h.SampledMinutes));

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), WindowAsOf, LookbackDays: 28));

        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.Equal(45.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
        Assert.Equal(10.0, result.Hours.Single(h => h.HourUtc == WindowAsOf.AddHours(1)).ProjectedP95, 2);
        Assert.DoesNotContain(result.Summary.Assumptions, a => a.Key == "edge_hours");
    }

    /// <summary>A 28 day window ending at <paramref name="asOf"/> with a load row for every hour: <see cref="Load"/>, except
    /// the hour of the week at <see cref="WindowAsOf"/>, which holds 300/sec four weeks back, then 140, 220 and 140/sec, and
    /// 300/sec in the hour that holds the as-of time. CPU is 5% plus 0.2 points per batch request/sec, the 95th percentile 5
    /// points over, so the multiplier check passes with a slope of 0.2. Edge minutes come from the as-of time.</summary>
    private static (List<CpuHourSample> Cpu, List<LoadHourSample> Load) EdgeHalvesLoadHistory(DateTime asOf)
    {
        DateTime first = CpuHeadroomEngine.HourOf(asOf.AddDays(-28));
        DateTime last = CpuHeadroomEngine.HourOf(asOf.AddTicks(-1));
        double[] slot = { 300, 140, 220, 140, 300 };
        var cpu = new List<CpuHourSample>();
        var load = new List<LoadHourSample>();
        for (DateTime h = first; h <= last; h = h.AddHours(1))
        {
            int minutes = 60;
            if (h == first && asOf.AddDays(-28) > first)
            {
                minutes = 60 - asOf.Minute;
            }
            else if (h == last && asOf > last && asOf.Minute > 0)
            {
                minutes = asOf.Minute;
            }

            double rate = CpuHeadroomEngine.HourOfWeek(h) == CpuHeadroomEngine.HourOfWeek(WindowAsOf)
                ? slot[(int)((h - WindowAsOf.AddDays(-28)).TotalDays / 7)]
                : Load(h);
            double mean = 5.0 + 0.2 * rate;
            cpu.Add(new CpuHourSample(h, minutes, mean, mean + P95Lift));
            load.Add(new LoadHourSample(h, rate));
        }

        return (cpu, load);
    }

    [Fact]
    public void EdgeHalvesAtHalfPastTheHourShareOneLoadVoteInTheirHourOfTheWeek()
    {
        // As-of time 10:30: the edge hours of the 10:00 hour of the week hold 300/sec each (30 and 30 minutes), the three
        // whole weeks between 140, 220 and 140/sec. As one vote of 300/sec the hour's load is the median of 140, 140, 220 and
        // 300, 180/sec. Two votes would give 220/sec. Every other hour of the week is at most 125/sec, so 180/sec is the
        // typical peak and the highest offered is 300 / 180, 1.66x (1.36x with two votes). At 1.25x the hour's 95th
        // percentile, 46% (the median of 38, 38, 54 and the edges' one vote of 70), moves by 0.2 x 0.25 x 180, to 55% (57%
        // with two load votes).
        DateTime asOf = WindowAsOf.AddMinutes(30);
        var (cpu, load) = EdgeHalvesLoadHistory(asOf);
        Assert.Equal(28 * 24 + 1, cpu.Count);
        Assert.Equal(30, cpu[0].SampledMinutes);
        Assert.Equal(30, cpu[^1].SampledMinutes);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, load, asOf, LookbackDays: 28, QueriesMultiplier: 1.25));

        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(300.0, result.Multiplier.HighestLoad, 2);
        Assert.Equal(1.66, result.Multiplier.HighestMultiplier, 2);
        Assert.Equal(1.25, result.QueriesMultiplierApplied, 2);
        Assert.Equal(55.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "edge_hours" && a.Sentence.Contains("30 and 30 sampled minutes", StringComparison.Ordinal) && a.Sentence.Contains("load medians", StringComparison.Ordinal));
    }

    [Fact]
    public void WholeHourEdgesAtTheHourKeepALoadVoteEach()
    {
        // As-of time 10:00: every hour of the window is whole, so the 10:00 hour of the week holds 300, 140, 220 and 140/sec,
        // one vote per week. The median is 180/sec, 1.66x is offered, and at 1.25x the hour projects 46% + 9 points, 55%,
        // with no edge_hours assumption.
        var (cpu, load) = EdgeHalvesLoadHistory(WindowAsOf);
        Assert.Equal(28 * 24, cpu.Count);
        Assert.All(cpu, h => Assert.Equal(60, h.SampledMinutes));

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, load, WindowAsOf, LookbackDays: 28, QueriesMultiplier: 1.25));

        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.True(result.Multiplier!.Passed, result.Multiplier.Sentence);
        Assert.Equal(300.0, result.Multiplier.HighestLoad, 2);
        Assert.Equal(1.66, result.Multiplier.HighestMultiplier, 2);
        Assert.Equal(1.25, result.QueriesMultiplierApplied, 2);
        Assert.Equal(55.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
        Assert.DoesNotContain(result.Summary.Assumptions, a => a.Key == "edge_hours");
    }

    /// <summary>The CPU limit of the edge fold tests. Their upper 95% edges, 32.64% at the hour, are over half of it, so the
    /// answer is not quiet and lists its hours.</summary>
    private const double EdgeFoldLimit = 40.0;

    /// <summary>A 28 day window ending at <paramref name="asOf"/>, every hour's mean 10% and 95th percentile 10%, except 17
    /// hours of week 1 (from 10 days before <see cref="WindowAsOf"/>, each its own hour of the week) at a 95th percentile of
    /// 100%, and the hour that holds the as-of time, the busy edge half, at 90%. The oldest edge half is quiet at 10%. Only
    /// 95th percentiles move, so no level step is found. Edge minutes come from the as-of time.</summary>
    private static List<CpuHourSample> EdgeFoldHistory(DateTime asOf)
    {
        DateTime first = CpuHeadroomEngine.HourOf(asOf.AddDays(-28));
        DateTime last = CpuHeadroomEngine.HourOf(asOf.AddTicks(-1));
        DateTime spikeFrom = WindowAsOf.AddDays(-10);
        var hours = new List<CpuHourSample>();
        for (DateTime h = first; h <= last; h = h.AddHours(1))
        {
            int minutes = 60;
            if (h == first && asOf.AddDays(-28) > first)
            {
                minutes = 60 - asOf.Minute;
            }
            else if (h == last && asOf > last && asOf.Minute > 0)
            {
                minutes = asOf.Minute;
            }

            double p95 = h == WindowAsOf ? 90 : h >= spikeFrom && h < spikeFrom.AddHours(17) ? 100 : 10;
            hours.Add(new CpuHourSample(h, minutes, 10, p95));
        }

        return hours;
    }

    [Fact]
    public void WeekOutBandAtHalfPastTheHourHoldsOutEachEdgeHalfWithItsOwnWeek()
    {
        // As-of time 10:30: the quiet oldest half (10%) is in week 3 and the busy newest half (90%) in week 0. Holding out
        // week 0 predicts the busy half from weeks 1 to 3, where its hour of the week is 10% (the quiet half among them),
        // a residual of 80. Every other fold has a residual of 0 at that hour, and the 17 spikes give 90 each in week 1, so
        // the 673 residuals are 655 zeros, one 80 and 17 x 90. Their 97.5th percentile, rank 655.2, is 80 + 0.2 x 10, 82,
        // and the 2.5th, 10th and 90th are 0. Week 1 ahead of 4 widens by sqrt(1.25), so the 11:00 hour at 10% has an
        // upper 95% edge of 10 + 82 x 1.118, 101.68. Splitting the one vote instead gives 672 residuals with that hour's
        // 50% vote held out at 40 (and the quiet half in the fit of its own week): 40 + 0.225 x 50, 51.25, and 67.30.
        DateTime asOf = WindowAsOf.AddMinutes(30);
        var cpu = EdgeFoldHistory(asOf);
        Assert.Equal(28 * 24 + 1, cpu.Count);
        Assert.Equal(30, cpu[0].SampledMinutes);
        Assert.Equal(30, cpu[^1].SampledMinutes);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), asOf, LimitPercent: EdgeFoldLimit, LookbackDays: 28));

        Assert.Null(result.LevelStep);
        Assert.True(result.BandMeasured);
        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "edge_hours" && a.Sentence.Contains("30 and 30 sampled minutes", StringComparison.Ordinal));
        var next = result.Hours.Single(h => h.HourUtc == WindowAsOf.AddHours(1));
        Assert.Equal(10.0, next.ProjectedP95, 2);
        Assert.Equal(10.0, next.Lower95, 2);
        Assert.Equal(10.0, next.Lower80, 2);
        Assert.Equal(10.0, next.Upper80, 2);
        Assert.Equal(101.68, next.Upper95, 2);
        // The edges' hour of the week projects the median of 10, 10, 10 and the one vote of 50, 10%.
        Assert.Equal(10.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
    }

    [Fact]
    public void WeekOutBandAtTheHourIsTheSameWithNoEdgeHalves()
    {
        // As-of time 10:00: every hour is whole and the 10:00 Monday hours are 10% in each week, so the 672 residuals are
        // 655 zeros and 17 x 90. Their 97.5th percentile, rank 654.225, is 0 + 0.225 x 90, 20.25, and the 11:00 hour's upper
        // 95% edge is 10 + 20.25 x 1.118, 32.64, with no edge_hours assumption.
        var cpu = EdgeFoldHistory(WindowAsOf);
        Assert.Equal(28 * 24, cpu.Count);
        Assert.All(cpu, h => Assert.Equal(60, h.SampledMinutes));

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), WindowAsOf, LimitPercent: EdgeFoldLimit, LookbackDays: 28));

        Assert.Null(result.LevelStep);
        Assert.True(result.BandMeasured);
        Assert.Equal(4, result.LookbackWeeksUsed);
        Assert.DoesNotContain(result.Summary.Assumptions, a => a.Key == "edge_hours");
        var next = result.Hours.Single(h => h.HourUtc == WindowAsOf.AddHours(1));
        Assert.Equal(10.0, next.ProjectedP95, 2);
        Assert.Equal(10.0, next.Lower95, 2);
        Assert.Equal(10.0, next.Upper80, 2);
        Assert.Equal(32.64, next.Upper95, 2);
    }

    /// <summary>A 28 day window ending at <paramref name="asOf"/> whose oldest week block holds only the older edge half,
    /// at a 95th percentile of 100%, and whose three newer week blocks hold every hour at a mean and 95th percentile of
    /// 10%, except 12 hours of week 1 (from 10 days before <see cref="WindowAsOf"/>, each its own hour of the week) at a
    /// 95th percentile of 100%. Only 95th percentiles move, so no level step is found. Edge minutes come from the as-of
    /// time.</summary>
    private static List<CpuHourSample> EdgeHalfAloneInItsWeekHistory(DateTime asOf)
    {
        DateTime first = CpuHeadroomEngine.HourOf(asOf.AddDays(-28));
        DateTime last = CpuHeadroomEngine.HourOf(asOf.AddTicks(-1));
        DateTime newerWeeksFrom = last.AddHours(-(3 * 168 - 1));
        DateTime spikeFrom = WindowAsOf.AddDays(-10);
        var hours = new List<CpuHourSample> { new(first, 60 - asOf.Minute, 10, 100) };
        for (DateTime h = newerWeeksFrom; h <= last; h = h.AddHours(1))
        {
            int minutes = h == last && asOf > last && asOf.Minute > 0 ? asOf.Minute : 60;
            double p95 = h >= spikeFrom && h < spikeFrom.AddHours(12) ? 100 : 10;
            hours.Add(new CpuHourSample(h, minutes, 10, p95));
        }

        return hours;
    }

    [Fact]
    public void OlderEdgeHalfAloneInItsWeekIsHeldOutAsItsOwnWeek()
    {
        // As-of time 10:30: the older edge half (10:30 to 11:00 four weeks back, 100%) is the only counted hour of week 3,
        // and the fit takes it as one vote with the newer edge half (10%) at the newest hour, so the fit holds 3 weeks.
        // The older half still trains the folds, so its week is held out too: predicted from weeks 0 to 2, where its hour of
        // the week is 10%, it is a residual of 90. With the 12 spikes' 90 each in week 1, 466 zeros, and 26 negatives from
        // the folds that train on a spike or on the one vote, the 505 residuals' 97.5th percentile, rank 491.4, is
        // 0 + 0.4 x 90, 36. Week 1 ahead of the 3 weeks widens by sqrt(4 / 3), so the 11:00 hour at 10% has an upper 95%
        // edge of 10 + 36 x 1.155, 51.57, over half the 80% limit, and the answer is not quiet. Without that fold the 504
        // residuals' 97.5th percentile, rank 490.425, is 0, and the answer is quiet on an hour no fold scored.
        DateTime asOf = WindowAsOf.AddMinutes(30);
        var cpu = EdgeHalfAloneInItsWeekHistory(asOf);
        Assert.Equal(3 * 168 + 1, cpu.Count);
        Assert.Equal(30, cpu[0].SampledMinutes);
        Assert.Equal(30, cpu[^1].SampledMinutes);

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), asOf, LookbackDays: 28));

        Assert.Null(result.LevelStep);
        Assert.True(result.BandMeasured);
        Assert.Equal(3, result.LookbackWeeksUsed);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "edge_hours" && a.Sentence.Contains("30 and 30 sampled minutes", StringComparison.Ordinal));
        Assert.Equal(PerfCastHeadroomState.NotReached, result.Summary.Headroom.State);
        Assert.Null(result.Summary.QuietSentence);
        var next = result.Hours.Single(h => h.HourUtc == WindowAsOf.AddHours(1));
        Assert.Equal(10.0, next.ProjectedP95, 2);
        Assert.Equal(10.0, next.Upper80, 2);
        Assert.Equal(51.57, next.Upper95, 2);
        // The edges' hour of the week projects the median of 10, 10 and the one vote of 55, 10%.
        Assert.Equal(10.0, result.Hours.Single(h => h.HourUtc == WindowAsOf).ProjectedP95, 2);
    }

    // #10588: a one-hour local peak at 14:00, 70% over a 10% level every day, on the server's local clock.
    private const double LocalPeak = 70.0, LocalLevel = 10.0;

    private static List<CpuHourSample> LocalPeakHistory(DateTime asOf, Func<DateTime, int> offsetMinutesAt) =>
        Enumerable.Range(0, 28 * 24)
            .Select(i => asOf.AddDays(-28).AddHours(i))
            .Select(h =>
            {
                double cpu = h.AddMinutes(offsetMinutesAt(h)).Hour == 14 ? LocalPeak : LocalLevel;
                return new CpuHourSample(h, 60, cpu, cpu + P95Lift);
            })
            .ToList();

    // The offset falls from -240 to -300 (a fall-back at 02:00 local) two weeks into the four-week lookback.
    private static readonly DateTime FallBackAt = LookbackStart.AddDays(14).AddHours(6);

    private static int FallBackOffset(DateTime hour) => hour < FallBackAt ? -240 : -300;

    [Fact]
    public void DaylightSavingChangeTwoWeeksIntoTheLookbackKeepsALocalPeakAtFullHeight()
    {
        // The local 14:00 peak is UTC 18:00 in the two older weeks and UTC 19:00 in the two newer. Keyed on UTC each of the
        // two hours holds [75, 75, 15, 15] with a median of 45, about half the peak. Keyed on the local clock local 14:00
        // holds 75 in all four weeks, and the lookahead, at the newest capture's -300, has it at UTC 19:00.
        var cpu = LocalPeakHistory(AsOf, FallBackOffset);
        var clock = new[] { new ServerClockCapture(LookbackStart.AddDays(-1), -240, null), new ServerClockCapture(FallBackAt, -300, null) };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf, ClockCaptures: clock));

        Assert.Equal(LocalPeak + P95Lift, result.ProjectedWeeklyPeak, 2);
        Assert.Equal(28 * 24, result.Hours.Count);
        var peaks = result.Hours.Where(h => h.ProjectedP95 > 40).ToList();
        Assert.Equal(28, peaks.Count);
        Assert.All(peaks, h =>
        {
            Assert.Equal(19, h.HourUtc.Hour);
            Assert.Equal(LocalPeak + P95Lift, h.ProjectedP95, 2);
        });
        Assert.Null(result.LevelStep);
        Assert.True(result.BandMeasured);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "local_hours");
        Assert.DoesNotContain(result.Summary.Assumptions, a => a.Key == "utc_hours");
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "band" && a.Sentence.Contains("14 local days", StringComparison.Ordinal));
    }

    [Fact]
    public void ServerWithNoOffsetCapturedAnswersOnUtcWithTheUtcHoursAssumption()
    {
        // The same history with captures that name no offset: the hours are UTC, as with no capture at all, and the
        // daylight saving change halves the peak, which the utc_hours assumption states.
        var cpu = LocalPeakHistory(AsOf, FallBackOffset);
        var clock = new[] { new ServerClockCapture(LookbackStart.AddDays(-1), null, "Eastern Standard Time"), new ServerClockCapture(FallBackAt, null, null) };

        var withCaptures = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf, ClockCaptures: clock));
        var without = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, FourCpus, Array.Empty<LoadHourSample>(), AsOf));

        Assert.Equal((LocalPeak + LocalLevel) / 2 + P95Lift, withCaptures.ProjectedWeeklyPeak, 2);
        Assert.Equal(without.Hours, withCaptures.Hours);
        Assert.Equal(without.Summary.Assumptions, withCaptures.Summary.Assumptions);
        Assert.Contains(withCaptures.Summary.Assumptions, a => a.Key == "utc_hours");
        Assert.DoesNotContain(withCaptures.Summary.Assumptions, a => a.Key == "local_hours");
        Assert.Contains(withCaptures.Summary.Assumptions, a => a.Key == "band" && a.Sentence.Contains("14 UTC days", StringComparison.Ordinal));
    }

    [Fact]
    public void OffsetChangeInsideTheLookaheadMovesTheLocalPeakWithTheServersTimeZone()
    {
        // Eastern time on -300 through the lookback (02-01 to 03-01 2027). Daylight saving starts 03-14 07:00 UTC inside the
        // lookahead, so the local 14:00 peak is UTC 19:00 before it and UTC 18:00 after it.
        var asOf = new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => -300);
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), -300, "Eastern Standard Time") };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: clock));

        double At(int day, int hour) => result.Hours.Single(h => h.HourUtc == new DateTime(2027, 3, day, hour, 0, 0, DateTimeKind.Utc)).ProjectedP95;
        Assert.Equal(LocalPeak + P95Lift, At(8, 19), 2);
        Assert.Equal(LocalLevel + P95Lift, At(8, 18), 2);
        Assert.Equal(LocalPeak + P95Lift, At(15, 18), 2);
        Assert.Equal(LocalLevel + P95Lift, At(15, 19), 2);
        Assert.Contains(result.Summary.Assumptions, a => a.Key == "local_hours" && a.Sentence.Contains("its time zone has at that hour", StringComparison.Ordinal));
    }

    // #10629: an older capture with an offset and no time zone, and a newest one whose zone resolves. The hours under each are
    // counted apart, so the offset-only part of the lookback is not called zone-aware.
    [Fact]
    public void MixedClockSourcesCountTheHoursOnEachSource()
    {
        var asOf = new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc);
        var zonedFrom = asOf.AddDays(-10);
        var cpu = LocalPeakHistory(asOf, _ => -300);
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), -300, null), new ServerClockCapture(zonedFrom, -300, "Eastern Standard Time") };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: clock));

        int zoned = cpu.Count(h => h.HourUtc >= zonedFrom);
        var local = result.Summary!.Assumptions.Single(a => a.Key == "local_hours");
        Assert.DoesNotContain("its time zone has at that hour", local.Sentence, StringComparison.Ordinal);
        Assert.Contains($"{zoned} of the {cpu.Count}", local.Sentence, StringComparison.Ordinal);
        Assert.Contains($"other {cpu.Count - zoned}", local.Sentence, StringComparison.Ordinal);
        Assert.Contains("newest capture", local.Sentence, StringComparison.Ordinal);
    }

    // #10629: Lord Howe Island's clock moves from +10:30 to +11:00 at its daylight saving start (2026-10-03 15:30 UTC), so the UTC
    // hour buckets cover different local spans on either side of it, which is stated. India's +05:30 all through keeps every
    // bucket on the same local span and is not.
    [Fact]
    public void OffsetChangeByPartOfAnHourIsStated()
    {
        var asOf = new DateTime(2026, 10, 20, 0, 0, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => 630);
        var counts = new[] { new CpuCountSample(asOf.AddDays(-28), 4) };
        var lordHowe = new[] { new ServerClockCapture(asOf.AddDays(-29), 630, null), new ServerClockCapture(new DateTime(2026, 10, 3, 15, 30, 0, DateTimeKind.Utc), 660, null) };
        var india = new[] { new ServerClockCapture(asOf.AddDays(-29), 330, null) };

        var shifted = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, counts, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: lordHowe));
        var steady = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, counts, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: india));

        Assert.Contains(shifted.Summary!.Assumptions, a => a.Key == "part_hour_offset_change" && a.Sentence.Contains("Lord Howe", StringComparison.Ordinal));
        Assert.DoesNotContain(steady.Summary!.Assumptions, a => a.Key == "part_hour_offset_change");
    }

    // #10629: the part-hour check ends where the projected hours end. as_of at 16:30 UTC projects from 16:00, so a one-day lookahead
    // ends at 16:00 the next day, the first hour Lord Howe's +11:00 (from 2026-10-03 15:30 UTC) applies to, and states nothing. A
    // two-day lookahead holds the change and states it.
    [Fact]
    public void PartHourCheckEndsWhereTheProjectedHoursEnd()
    {
        var asOf = new DateTime(2026, 10, 2, 16, 30, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => 630);
        var counts = new[] { new CpuCountSample(asOf.AddDays(-28), 4) };
        var lordHowe = new[] { new ServerClockCapture(asOf.AddDays(-29), 630, null), new ServerClockCapture(new DateTime(2026, 10, 3, 15, 30, 0, DateTimeKind.Utc), 660, null) };

        var oneDay = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, counts, Array.Empty<LoadHourSample>(), asOf, LookaheadDays: 1, ClockCaptures: lordHowe));
        var twoDays = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, counts, Array.Empty<LoadHourSample>(), asOf, LookaheadDays: 2, ClockCaptures: lordHowe));

        Assert.Equal(new DateTime(2026, 10, 3, 15, 0, 0, DateTimeKind.Utc), oneDay.Hours[^1].HourUtc);
        Assert.DoesNotContain(oneDay.Summary!.Assumptions, a => a.Key == "part_hour_offset_change");
        Assert.Contains(twoDays.Summary!.Assumptions, a => a.Key == "part_hour_offset_change");
    }

    // #10629: Nepal's clock moved from +05:30 to +05:45. A 15-minute change is stated as hours spanning parts of two consecutive
    // local hours, not as half hours.
    [Fact]
    public void OffsetChangeByAQuarterHourIsStatedAsPartsOfTwoLocalHours()
    {
        var asOf = new DateTime(2026, 10, 20, 0, 0, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => 330);
        var counts = new[] { new CpuCountSample(asOf.AddDays(-28), 4) };
        var nepal = new[] { new ServerClockCapture(asOf.AddDays(-29), 330, null), new ServerClockCapture(asOf.AddDays(-10), 345, null) };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, counts, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: nepal));

        var part = result.Summary!.Assumptions.Single(a => a.Key == "part_hour_offset_change").Sentence;
        Assert.Contains("each hour spans parts of two consecutive local hours", part, StringComparison.Ordinal);
        Assert.DoesNotContain("half", part, StringComparison.Ordinal);
    }

    // #10629: every counted hour falls under an older offset-only capture, and the newest, at 00:15 UTC with as_of at 00:45, names a
    // zone that resolves. The sentence does not call the lookback two sources, and the first projected hour, 00:00 UTC, starts before
    // the newest capture and is named as taking the older capture's offset.
    [Fact]
    public void NewestZonedCaptureAfterTheAsOfHourStartsNamesTheFirstProjectedHour()
    {
        var asOf = new DateTime(2027, 3, 1, 0, 45, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => -300);
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), -300, null), new ServerClockCapture(asOf.AddMinutes(-30), -300, "Eastern Standard Time") };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: clock));

        var local = result.Summary!.Assumptions.Single(a => a.Key == "local_hours").Sentence;
        Assert.DoesNotContain("from two sources", local, StringComparison.Ordinal);
        Assert.Contains("Every counted hour falls under a clock capture that names no time zone resolving here", local, StringComparison.Ordinal);
        Assert.Contains("The lookahead takes the newest capture's time zone", local, StringComparison.Ordinal);
        Assert.Contains("1 projected hour from 03-01 00:00 UTC falls under an older clock capture that names no time zone resolving here and takes that capture's offset", local, StringComparison.Ordinal);
    }

    // #10629: the other way round. Every counted hour falls under an older capture whose zone resolves, and the newest, at 00:15 UTC
    // with as_of at 00:45, names none. The first projected hour, 00:00 UTC, is named as taking the zone's offset.
    [Fact]
    public void NewestOffsetOnlyCaptureAfterTheAsOfHourStartsNamesTheFirstProjectedHour()
    {
        var asOf = new DateTime(2027, 3, 1, 0, 45, 0, DateTimeKind.Utc);
        var cpu = LocalPeakHistory(asOf, _ => -300);
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), -300, "Eastern Standard Time"), new ServerClockCapture(asOf.AddMinutes(-30), -300, null) };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: clock));

        var local = result.Summary!.Assumptions.Single(a => a.Key == "local_hours").Sentence;
        Assert.DoesNotContain("from two sources", local, StringComparison.Ordinal);
        Assert.Contains("Every counted hour falls under a clock capture whose time zone resolves here", local, StringComparison.Ordinal);
        Assert.Contains("The lookahead takes the newest capture's offset", local, StringComparison.Ordinal);
        Assert.Contains("1 projected hour from 03-01 00:00 UTC falls under an older clock capture whose time zone resolves here and takes the UTC offset that zone has", local, StringComparison.Ordinal);
    }

    // #10588: 30% CPU with one 85% weekly peak at a local hour of the week, on Eastern time at one offset over the lookback.
    private static CpuProjection ProjectEasternWeeklyPeak(DateTime asOf, int offsetMinutes, DayOfWeek day, int hour)
    {
        var cpu = Enumerable.Range(0, 28 * 24)
            .Select(i => asOf.AddDays(-28).AddHours(i))
            .Select(h =>
            {
                DateTime local = h.AddMinutes(offsetMinutes);
                double value = local.DayOfWeek == day && local.Hour == hour ? 85.0 : 30.0;
                return new CpuHourSample(h, 60, value, value);
            })
            .ToList();
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), offsetMinutes, "Eastern Standard Time") };
        return CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, LookaheadDays: 28, ClockCaptures: clock));
    }

    [Fact]
    public void FallBackInTheFirstLookaheadWeekKeepsAWeeklyPeakInTheHourBeforeTheAsOfHour()
    {
        // As of Tue 2027-11-02 14:00 EDT. Daylight saving ends 11-07 06:00 UTC, so the first 168 lookahead hours read local
        // Sun 01:00 twice and end at local Tue 12:00. The weekly peak at local Tue 13:00 is first at 11-09 18:00 UTC, hour 168.
        var asOf = new DateTime(2027, 11, 2, 18, 0, 0, DateTimeKind.Utc);
        var first = new DateTime(2027, 11, 9, 18, 0, 0, DateTimeKind.Utc);

        var result = ProjectEasternWeeklyPeak(asOf, -240, DayOfWeek.Tuesday, 13);

        Assert.Contains(result.Summary!.Assumptions, a => a.Key == "local_hours" && a.Sentence.Contains("its time zone has at that hour", StringComparison.Ordinal));
        Assert.Equal(85.0, result.Hours.Single(h => h.HourUtc == first).ProjectedP95, 2);
        Assert.Equal(85.0, result.ProjectedWeeklyPeak, 2);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, result.Summary.Headroom.State);
        Assert.Equal(1.0, result.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(first, result.Summary.Headroom.ReachedAtUtc);
        Assert.StartsWith("The projected weekly CPU peak (85%) already reaches the 80% limit at today's queries, first at 11-09 18:00 UTC.", result.Summary.Headroom.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void SpringForwardInTheFirstLookaheadWeekKeepsAWeeklyPeakInTheSkippedHour()
    {
        // As of Tue 2027-03-09 19:00 EST. Daylight saving starts 03-14 07:00 UTC and skips local Sun 02:00, so the first 168
        // lookahead hours never read it. The weekly peak there is first at 03-21 06:00 UTC, in the second week.
        var asOf = new DateTime(2027, 3, 10, 0, 0, 0, DateTimeKind.Utc);
        var first = new DateTime(2027, 3, 21, 6, 0, 0, DateTimeKind.Utc);

        var result = ProjectEasternWeeklyPeak(asOf, -300, DayOfWeek.Sunday, 2);

        Assert.Contains(result.Summary!.Assumptions, a => a.Key == "local_hours" && a.Sentence.Contains("its time zone has at that hour", StringComparison.Ordinal));
        Assert.Equal(85.0, result.Hours.Single(h => h.HourUtc == first).ProjectedP95, 2);
        Assert.Equal(85.0, result.ProjectedWeeklyPeak, 2);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, result.Summary.Headroom.State);
        Assert.Equal(first, result.Summary.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void LevelStepOnADayWhoseClockSkipsMidnightStartsAtTheDaysFirstInstant()
    {
        // Cuba's clock goes from 00:00 standard time (-300) to 01:00 daylight time (-240) on 2026-03-08 at 05:00 UTC, so local
        // 03-08 starts at 05:00 UTC and 04:00 UTC is local 03-07 23:00. The level is 20 points higher from 05:00 UTC on.
        var asOf = new DateTime(2026, 3, 22, 4, 0, 0, DateTimeKind.Utc);
        var stepAt = new DateTime(2026, 3, 8, 5, 0, 0, DateTimeKind.Utc);
        var cpu = Enumerable.Range(0, 28 * 24)
            .Select(i => asOf.AddDays(-28).AddHours(i))
            .Select(h =>
            {
                double level = h >= stepAt ? 40.0 : 20.0;
                return new CpuHourSample(h, 60, level, level + P95Lift);
            })
            .ToList();
        var clock = new[] { new ServerClockCapture(asOf.AddDays(-29), -300, "Cuba Standard Time") };

        var result = CpuHeadroomEngine.Project(new CpuProjectionRequest(cpu, new[] { new CpuCountSample(asOf.AddDays(-28), 4) }, Array.Empty<LoadHourSample>(), asOf, ClockCaptures: clock));

        Assert.Contains(result.Summary!.Assumptions, a => a.Key == "local_hours" && a.Sentence.Contains("its time zone has at that hour", StringComparison.Ordinal));
        Assert.NotNull(result.LevelStep);
        Assert.Equal(stepAt, result.LevelStep!.StartUtc);
        Assert.Null(result.LevelStep.EndUtc);
        Assert.StartsWith("The daily CPU level was 40% from 03-08 to the end of the lookback against 20% outside it", result.LevelStep.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#13191: the page prints the level step's sentence, with a step and without one, so it holds no argument name or value.</summary>
    [Theory]
    [InlineData(LevelShiftChoice.Unresolved)]
    [InlineData(LevelShiftChoice.SinceStep)]
    [InlineData(LevelShiftChoice.Exclude)]
    [InlineData(LevelShiftChoice.KeepBoth)]
    public void TheLevelStepSentencesHoldNoArgumentName(LevelShiftChoice choice)
    {
        var stepAt = LookbackStart.AddDays(14);
        var stepped = Project(Cpu((h, i) => Pattern(h) + Noise(i) + (h >= stepAt ? 20.0 : 0.0)), choice: choice);
        var level = Project(Cpu((h, i) => Pattern(h) + Noise(i)), choice: choice);

        Assert.NotNull(stepped.LevelStep);
        Assert.Null(level.LevelStep);
        var sentences = stepped.Summary!.Assumptions.Concat(level.Summary!.Assumptions).Select(a => a.Sentence).Append(stepped.LevelStep!.Sentence);
        Assert.All(sentences, s =>
        {
            Assert.DoesNotMatch("[a-z]_[a-z]", s);
            Assert.DoesNotContain("(exclude)", s, StringComparison.Ordinal);
        });
    }
}
