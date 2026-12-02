/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10271: the clock half of the blocking ring buffer linearity guard. <see cref="StatementCollectionCensusTests"/> gates
/// the work the statement filter does, by count. The clock sees what a count cannot: what the collector's read and write
/// do around the filter (a pass over every earlier row for each new one, say). A class that times its work is judged
/// against the whole runner's load unless it runs alone, so this one is in the <c>timing</c> collection, which xunit
/// runs after the parallel classes, one class at a time (#5602).
///
/// <para><b>This is a pass/fail gate, not a measurement.</b> It asserts on every Guard run. No switch turns it off, and a
/// regression outside the filter fails here and nowhere else. It can be a gate because load cannot fail it. The 1 MB and
/// 4 MB cases alternate, base then big, <see cref="Pairs"/> times each, so the two runs of a pair are neighbours in time
/// and a slowdown that lasts across both cancels in that pair's ratio (the big run's seconds per megabyte over its own
/// base run's, the base never counted below a floor). The verdict is the median of the pairs' ratios, so up to two pairs
/// that a load step, a stall or a collection splits unequally move nothing, whichever way they are split: a slowed big
/// run raises one ratio and a slowed base run lowers one. Load fails the check only by slowing the big run of at least
/// three pairs and none of their base runs, which a load that does not know the sizes does not do. A judge or a
/// collector that goes quadratic on a big buffer makes every 4 MB run about four times as slow per megabyte as the 1 MB
/// run beside it, so every ratio and the median are about 4. The 2.5 limit sits between that and the 1.0 of a linear
/// one. The absolute ceiling is only a hang backstop, far above anything a loaded machine produces.</para>
/// </summary>
[Trait("Stage", "Guard")]
[Collection("timing")]
public sealed class StatementScrubBlockingTimingTests
{
    /// <summary>Alternating base and big runs the verdict is the median of.</summary>
    private const int Pairs = 5;

    /// <summary>The most a pair's big run may exceed its base run in seconds per megabyte, as a ratio: a linear collector
    /// reads about 1.0 and a quadratic one about 4, the size ratio.</summary>
    private const double RateGrowthLimit = 2.5;

    /// <summary>
    /// A base run under this many seconds per megabyte is divided as this, because a 1 MB run under 20 ms is about one
    /// scheduler quantum and its ratio is timer noise. The floor is a limit of the clock arm: growth of 4x per megabyte
    /// reads 4c / max(c, floor) for a 1 MB rate of c, so a 1 MB rate under <see cref="FloorBlindSecondsPerMegabyte"/>
    /// (12.5 ms/MB) makes the clock arm unable to see quadratic growth, and the count arms
    /// (<see cref="StatementCollectionCensusTests"/>) then carry the growth inside the filter. Every run of the guard
    /// reports the median 1 MB rate and whether the floor engaged.
    /// </summary>
    private const double BaselineFloorSecondsPerMegabyte = 0.02;

    /// <summary>The 1 MB rate under which a pure 4x growth per megabyte still passes: the limit times the floor over the size
    /// ratio of the big run to the base run.</summary>
    private const double FloorBlindSecondsPerMegabyte =
        RateGrowthLimit * BaselineFloorSecondsPerMegabyte / (StatementCollectionCensusTests.BigBytes / StatementCollectionCensusTests.SmallBytes);

    /// <summary>A single run slower than this is a hang, not a load: far above anything a loaded machine produces.</summary>
    private const double HangBackstopSeconds = 60;

    /// <summary>How many times the base run's own cost the quadratic self-test waits at the base size: its pair ratios are
    /// (1 + 4x) / (1 + x) for x of this, 3.57 at 6, against the limit of 2.5.</summary>
    private const double QuadraticOverLinear = 6;

    /// <summary>The least the quadratic self-test waits at the base size, in seconds: about four 15.6 ms Windows scheduler
    /// quanta, so its base run is never the noise of a single one.</summary>
    private const double QuadraticBaseWaitMinimumSeconds = 0.06;

    /// <summary>The most the quadratic self-test waits at the base size, so a measured run that a stall slowed cannot make
    /// the big runs (16 times the wait) last minutes.</summary>
    private const double QuadraticBaseWaitMaximumSeconds = 0.25;

    /// <summary>The most the load test counts the first base run's rate at when it sizes its load, so a first run that a
    /// stall slowed cannot become a long busy-wait: the load adds at most three times this per megabyte to the 24 MB the
    /// other nine runs read, about 15 s in all. A first run slower than three times this leaves the load too small to
    /// exercise the check, and the test says so.</summary>
    private const double LoadSizingRateCapSecondsPerMegabyte = 0.2;

    /// <summary>One timed read and write of a buffer: the seconds it took, its size and its output.</summary>
    private sealed record TimedRun(double Seconds, double Megabytes, int Count, StatementScrubRecordingWriter Writer)
    {
        public double SecondsPerMegabyte => Seconds / Megabytes;
    }

    /// <summary>Times the collector's read and write of one blocked-process buffer of about <paramref name="bytes"/>. The
    /// input is built and the heap collected before the clock starts, so the previous run's garbage never lands on this
    /// one. <paramref name="afterRow"/> runs after each written row.</summary>
    private static async Task<TimedRun> TimeBprAsync(int bytes, Action<StatementScrubRecordingWriter>? afterRow = null)
    {
        var (reader, count, size) = StatementCollectionCensusTests.BprInput(bytes);
        var context = StatementCollectionCensusTests.CountedContext(new List<SensitiveStatements.Session>());
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunBprAsync(context, reader, afterRow);
        return new TimedRun(watch.Elapsed.TotalSeconds, size / 1_000_000.0, count, writer);
    }

    /// <summary>The deadlock-graph twin of <see cref="TimeBprAsync"/>.</summary>
    private static async Task<TimedRun> TimeDeadlocksAsync(int bytes, Action<StatementScrubRecordingWriter>? afterRow = null)
    {
        var (reader, count, size) = StatementCollectionCensusTests.GraphInput(bytes);
        var context = StatementCollectionCensusTests.CountedContext(new List<SensitiveStatements.Session>());
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunDeadlocksAsync(context, reader, afterRow);
        return new TimedRun(watch.Elapsed.TotalSeconds, size / 1_000_000.0, count, writer);
    }

    /// <summary>Fails at once for a run that took <see cref="HangBackstopSeconds"/> or longer, so a hang costs the one run
    /// and not every run after it.</summary>
    private static void AssertNotHung(TimedRun run, int pair)
    {
        Assert.True(
            run.Seconds < HangBackstopSeconds,
            $"pair {pair + 1}: the {F(run.Megabytes, "F2")} MB run took {F(run.Seconds, "F2")} s, past the {F(HangBackstopSeconds, "F0")} s hang backstop");
    }

    /// <summary>Runs the small and the big case alternately, <paramref name="pairs"/> times each, checking each run
    /// against the hang backstop as it ends and every run's output for the canary at the end.</summary>
    private static async Task<(List<TimedRun> Baselines, List<TimedRun> Bigs)> AlternateAsync(
        Func<int, Task<TimedRun>> time, int small, int big, int pairs)
    {
        var baselines = new List<TimedRun>();
        var bigs = new List<TimedRun>();
        for (var pair = 0; pair < pairs; pair++)
        {
            var baseline = await time(small);
            AssertNotHung(baseline, pair);
            baselines.Add(baseline);

            var bigRun = await time(big);
            AssertNotHung(bigRun, pair);
            bigs.Add(bigRun);
        }

        foreach (var run in baselines.Concat(bigs))
        {
            StatementCollectionCensusTests.AssertNoNeedle(run.Writer);
        }

        return (baselines, bigs);
    }

    /// <summary>Each pair's ratio, in run order: the big run's seconds per megabyte over its own base run's, the base run
    /// counted at no less than the floor.</summary>
    private static List<double> PairRatios(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        bigs.Select((big, i) => big.SecondsPerMegabyte / Math.Max(baselines[i].SecondsPerMegabyte, BaselineFloorSecondsPerMegabyte)).ToList();

    /// <summary>The middle value of an odd number of values.</summary>
    private static double Median(IEnumerable<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return sorted[sorted.Count / 2];
    }

    /// <summary>The rate the check judges: the median of the pairs' ratios.</summary>
    private static double Rate(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        Median(PairRatios(baselines, bigs));

    private static string F(double value, string format) => value.ToString(format, CultureInfo.InvariantCulture);

    private static string Join(IEnumerable<double> values, string format) => string.Join(", ", values.Select(v => F(v, format)));

    /// <summary>The message for a buffer whose big runs are not linear against their base runs, or null.</summary>
    private static string? RateFailure(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var rate = Rate(baselines, bigs);
        return rate <= RateGrowthLimit
            ? null
            : $"{label}: the median of {bigs.Count} pair ratios is x{F(rate, "F2")} against the limit of x{F(RateGrowthLimit, "F2")} (ratios {Join(PairRatios(baselines, bigs), "F2")}: {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB, {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB), so the work is not linear";
    }

    /// <summary>The pairs whose base run was under the floor, so that the floor and not the run was the divisor.</summary>
    private static int PairsOnTheFloor(IReadOnlyList<TimedRun> baselines) =>
        baselines.Count(r => r.SecondsPerMegabyte < BaselineFloorSecondsPerMegabyte);

    /// <summary>The line every run reports: the verdict, every run's rate, and the median base rate with whether the floor
    /// engaged, which says whether this run's clock arm could see 4x growth at all (see
    /// <see cref="BaselineFloorSecondsPerMegabyte"/>).</summary>
    private static string Describe(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var medianBase = Median(baselines.Select(r => r.SecondsPerMegabyte));
        var blind = medianBase < FloorBlindSecondsPerMegabyte
            ? $", under the {F(FloorBlindSecondsPerMegabyte, "F4")} s/MB below which this arm cannot see 4x growth, so the count arms carry growth inside the filter"
            : ", over it, so this arm sees 4x growth";
        return $"{label}: x{F(Rate(baselines, bigs), "F2")} (pair ratios {Join(PairRatios(baselines, bigs), "F2")}; {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB; {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB); "
            + $"median {F(baselines[0].Megabytes, "F2")} MB rate {F(medianBase, "F4")} s/MB, floor {F(BaselineFloorSecondsPerMegabyte, "F3")} s/MB engaged in {PairsOnTheFloor(baselines)} of {baselines.Count} pairs{blind}";
    }

    /// <summary>
    /// A blocked-process ring buffer and a deadlock set of about 4 MB each are read, judged and written in time linear in
    /// their size: the median of the five pairs' ratios of seconds per megabyte, 4 MB over 1 MB, stays within 2.5. Each
    /// run is held to the 60 second hang backstop as it ends, so a hang costs one run and not all ten. Every run reports
    /// the median 1 MB rate and whether the floor engaged, which says whether this run's clock arm had full power.
    /// </summary>
    [Fact]
    public async Task ABlockingRingBufferOfAboutFourMegabytes_IsReadJudgedAndWrittenInTimeLinearInItsSize()
    {
        await StatementFilterWarmUp.EnsureAsync();
        await TimeBprAsync(StatementCollectionCensusTests.SmallBytes);
        await TimeDeadlocksAsync(StatementCollectionCensusTests.SmallBytes);

        var reports = await AlternateAsync(
            bytes => TimeBprAsync(bytes), StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);
        var graphs = await AlternateAsync(
            bytes => TimeDeadlocksAsync(bytes), StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);

        TestContext.Current.SendDiagnosticMessage(
            "time: " + Describe("reports", reports.Baselines, reports.Bigs) + "; " + Describe("graphs", graphs.Baselines, graphs.Bigs));

        var failures = new List<string>();
        foreach (var message in new[] { RateFailure("reports", reports.Baselines, reports.Bigs), RateFailure("graphs", graphs.Baselines, graphs.Bigs) })
        {
            if (message is not null)
            {
                failures.Add(message);
            }
        }

        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    // ---- the statistic: synthetic runs, no clock -----------------------------------------------------------------

    private static TimedRun Synthetic(double secondsPerMegabyte, double megabytes) =>
        new(secondsPerMegabyte * megabytes, megabytes, 1, new StatementScrubRecordingWriter());

    /// <summary>Runs of <paramref name="megabytes"/> each, one per rate in seconds per megabyte, in run order.</summary>
    private static List<TimedRun> Runs(double megabytes, params double[] secondsPerMegabyte) =>
        secondsPerMegabyte.Select(rate => Synthetic(rate, megabytes)).ToList();

    /// <summary>Load that starts after the first base run and stays slows every big run and the four later base runs by
    /// the same factor. The two runs of every pair but the first are slowed alike, so their ratios stay linear and the
    /// median ignores the first.</summary>
    [Fact]
    public void ALoadThatStartsAfterTheFirstBaselineAndStays_DoesNotFailTheRateCheck()
    {
        var baselines = Runs(1, 0.100, 0.300, 0.300, 0.300, 0.300);
        var bigs = Runs(4, 0.300, 0.300, 0.300, 0.300, 0.300);

        Assert.Equal(new[] { 3.0, 1.0, 1.0, 1.0, 1.0 }, PairRatios(baselines, bigs).Select(r => Math.Round(r, 9)));
        Assert.Equal(1.0, Rate(baselines, bigs), 9);
        Assert.Null(RateFailure("reports", baselines, bigs));

        // The fastest big run over the fastest base run reads x3.00 for the same runs: it would call this load a regression.
        Assert.True(bigs.Min(r => r.SecondsPerMegabyte) / baselines.Min(r => r.SecondsPerMegabyte) > RateGrowthLimit);
    }

    /// <summary>Two pairs split unequally move the median neither into a failure nor out of one.</summary>
    [Fact]
    public void TwoPairsSplitUnequally_MoveTheMedianNeitherIntoAFailureNorOutOfOne()
    {
        // A linear collector whose big runs a stall slowed in two pairs.
        var linear = RateFailure("reports", Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1), Runs(4, 0.1, 0.5, 0.1, 0.5, 0.1));
        Assert.Null(linear);

        // A quadratic one whose base runs a stall slowed in two pairs: ratios 4, 1, 4, 1, 4. The fastest-pair ratio would
        // read x1.00 here and pass it.
        var baselines = Runs(1, 0.1, 0.4, 0.1, 0.4, 0.1);
        var bigs = Runs(4, 0.4, 0.4, 0.4, 0.4, 0.4);
        Assert.Equal(4.0, Rate(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>The tolerance is two of five: a third pair slowed on its big run is a majority and fails the check.</summary>
    [Fact]
    public void ThreePairsWithASlowedBigRun_FailTheRateCheck()
    {
        var baselines = Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1);
        var bigs = Runs(4, 0.5, 0.5, 0.5, 0.1, 0.1);

        Assert.Equal(5.0, Rate(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>A collector that is quadratic makes every pair about four times as slow per megabyte, so the median is.</summary>
    [Fact]
    public void AQuadraticRaisesEveryPairsRatio_SoTheMedianFailsTheRateCheck()
    {
        var baselines = Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1);
        var bigs = Runs(4, 0.4, 0.4, 0.4, 0.4, 0.4);

        Assert.Equal(4.0, Rate(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>A base run under the floor is divided as the floor, so a collector whose whole cost is a few milliseconds
    /// a megabyte is not judged on timer noise: its 4 MB runs may take up to 2.5 times the floor per megabyte.</summary>
    [Fact]
    public void ABaselineUnderTheFloorIsDividedAsTheFloor()
    {
        var baselines = Runs(1, 0.005, 0.005, 0.005, 0.005, 0.005);

        Assert.Equal(2.25, Rate(baselines, Runs(4, 0.045, 0.045, 0.045, 0.045, 0.045)), 9);
        Assert.Null(RateFailure("reports", baselines, Runs(4, 0.045, 0.045, 0.045, 0.045, 0.045)));
        Assert.NotNull(RateFailure("reports", baselines, Runs(4, 0.060, 0.060, 0.060, 0.060, 0.060)));
    }

    /// <summary>A run past the hang backstop fails the alternation as it ends: the runs after it never start.</summary>
    [Fact]
    public async Task ARunPastTheHangBackstop_StopsTheAlternationAtOnce()
    {
        var calls = 0;
        Task<TimedRun> Time(int bytes)
        {
            calls++;
            var megabytes = bytes / 1_000_000.0;
            return Task.FromResult(
                calls == 2 ? new TimedRun(HangBackstopSeconds, megabytes, 1, new StatementScrubRecordingWriter()) : Synthetic(0.01, megabytes));
        }

        var failure = await Assert.ThrowsAnyAsync<Xunit.Sdk.XunitException>(
            () => AlternateAsync(Time, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs));

        Assert.Equal(2, calls);
        Assert.Contains("pair 1", failure.Message, StringComparison.Ordinal);
        Assert.Contains("4.00 MB run took 60.00 s, past the 60 s hang backstop", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>The load that the load test sizes from its first base run is three times that run's rate per megabyte, the
    /// floor when the rate is under it and the cap when a stall pushed the rate past it.</summary>
    [Fact]
    public void TheLoadSizedFromTheFirstBaseRun_NeverExceedsThreeTimesTheCap()
    {
        Assert.Equal(3 * 0.05, LoadPerRow(Synthetic(0.05, 1)), 9);
        Assert.Equal(3 * BaselineFloorSecondsPerMegabyte, LoadPerRow(Synthetic(0.005, 1)), 9);
        Assert.Equal(3 * LoadSizingRateCapSecondsPerMegabyte, LoadPerRow(Synthetic(5.0, 1)), 9);
    }

    // ---- the statistic on real runs ------------------------------------------------------------------------------

    /// <summary>The wait after each row of the load the load test applies, from its first base run: three times that run's
    /// rate per megabyte, never under the floor and never over <see cref="LoadSizingRateCapSecondsPerMegabyte"/>, spread over
    /// its rows.</summary>
    private static double LoadPerRow(TimedRun firstBaseline)
    {
        var rate = Math.Min(Math.Max(firstBaseline.SecondsPerMegabyte, BaselineFloorSecondsPerMegabyte), LoadSizingRateCapSecondsPerMegabyte);
        return 3 * rate * firstBaseline.Megabytes / firstBaseline.Count;
    }

    /// <summary>Busy-waits <paramref name="seconds"/>: a stand-in for another process taking the processor.</summary>
    private static void Spin(double seconds)
    {
        var until = Stopwatch.GetTimestamp() + (long)(seconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < until)
        {
        }
    }

    /// <summary>
    /// A linear collector passes the rate check under a load that starts after the first base run and stays. The load is a
    /// delay after every row written by every run but the first base run, sized from that first run at three times its
    /// rate (or the floor, if larger, and never past <see cref="LoadSizingRateCapSecondsPerMegabyte"/>) per megabyte, so
    /// the delay is the same per megabyte for both sizes. The runs go through the same collector, alternation and check as
    /// the real guard.
    /// </summary>
    [Fact]
    public async Task ALinearCollectorUnderALoadThatStartsAfterTheFirstBaseline_PassesTheRateCheck()
    {
        await StatementFilterWarmUp.EnsureAsync();
        await TimeBprAsync(StatementCollectionCensusTests.SmallBytes);

        var loadPerRow = 0.0;
        async Task<TimedRun> Time(int bytes)
        {
            Action<StatementScrubRecordingWriter>? load = null;
            if (loadPerRow > 0)
            {
                var seconds = loadPerRow;
                load = _ => Spin(seconds);
            }

            var run = await TimeBprAsync(bytes, load);
            if (loadPerRow == 0)
            {
                loadPerRow = LoadPerRow(run);
            }

            return run;
        }

        var reports = await AlternateAsync(Time, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);

        TestContext.Current.SendDiagnosticMessage("time under a load that starts after the first baseline: " + Describe("reports", reports.Baselines, reports.Bigs));

        // The load is as large as the test says: the fastest big run over the fastest base run would fail the check.
        var fastestOverFastest = reports.Bigs.Min(r => r.SecondsPerMegabyte)
            / Math.Max(reports.Baselines.Min(r => r.SecondsPerMegabyte), BaselineFloorSecondsPerMegabyte);
        Assert.True(
            fastestOverFastest > RateGrowthLimit,
            $"the load reached only x{F(fastestOverFastest, "F2")} on the fastest runs, so this test does not exercise the check");
        Assert.Null(RateFailure("reports", reports.Baselines, reports.Bigs));
    }

    /// <summary>A wait after each row written that grows with the rows written so far: row k waits k times
    /// <paramref name="secondsPerRowPair"/>, so n rows wait n(n+1)/2 times it in all. It is the cost of a collector that
    /// does work over every earlier row for each new one, and it is set by the clock, so how fast this host hashes or
    /// copies cannot move it. Each call returns a counter of its own: one per run.</summary>
    private static Action<StatementScrubRecordingWriter> QuadraticWait(double secondsPerRowPair)
    {
        var rows = 0;
        return _ => Spin(secondsPerRowPair * ++rows);
    }

    /// <summary>
    /// The rate check is red for a collector whose work after each row it writes grows with the rows before it, outside
    /// the statement filter, where no count of the filter's work can see it. The check, the collector and the input are
    /// the ones the real guard uses, at a quarter and a full megabyte so the quadratic term stays affordable, in the same
    /// five alternating pairs. The check compares per-megabyte rates, so the sizes only have to be four apart.
    ///
    /// <para>The quadratic term is a wait set by the clock, sized from a measured run of the base size (a warm-up run comes
    /// first): at the base size it is <see cref="QuadraticOverLinear"/> times that run's own cost, and never under
    /// <see cref="QuadraticBaseWaitMinimumSeconds"/>, so the base run is several scheduler quanta long and never the
    /// timer noise of one. With the quadratic term at <c>x</c> times the linear cost at the base size, each pair's ratio
    /// is (1 + 4x) / (1 + x), and 2.5 needs x of at least 1. Here x is 6 or more on any host whose base run costs under
    /// 40 ms, so every pair reads 3.57 or more whatever the host's speed at hashing or copying. The diagnostic line
    /// carries the measured ratios.</para>
    /// </summary>
    [Fact]
    public async Task ACollectorWhoseWorkGrowsWithTheSquareOfItsRows_FailsTheRateCheck()
    {
        const int Quarter = StatementCollectionCensusTests.SmallBytes / 4;

        await StatementFilterWarmUp.EnsureAsync();
        await TimeBprAsync(Quarter);
        var measured = await TimeBprAsync(Quarter);

        var baseWait = Math.Clamp(QuadraticOverLinear * measured.Seconds, QuadraticBaseWaitMinimumSeconds, QuadraticBaseWaitMaximumSeconds);
        var secondsPerRowPair = baseWait / (measured.Count * (measured.Count + 1) / 2.0);

        var reports = await AlternateAsync(
            bytes => TimeBprAsync(bytes, QuadraticWait(secondsPerRowPair)), Quarter, Quarter * 4, Pairs);

        TestContext.Current.SendDiagnosticMessage(
            $"time with a quadratic collector (a wait of {F(baseWait, "F3")} s at the base size, the base run measured {F(measured.Seconds, "F3")} s without it): "
            + Describe("reports", reports.Baselines, reports.Bigs));
        Assert.NotNull(RateFailure("reports", reports.Baselines, reports.Bigs));
    }
}
