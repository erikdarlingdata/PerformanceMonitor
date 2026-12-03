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
using PerformanceMonitor.Collectors;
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
/// regression outside the filter fails here and nowhere else. The 1 MB and 4 MB cases alternate, base then big,
/// <see cref="Pairs"/> times each, on the statement filter session the collectors run (the default session, with its
/// 15 second budget and the timed-out memo every session shares). The check fails when both of these hold:</para>
/// <list type="number">
/// <item>The fastest big run's seconds per megabyte is more than 2.5 times the fastest base run's, the base never counted
/// below a floor. That is the rule this guard has always had, on five runs of each size instead of three. It takes the
/// fastest big run, so a burst that slows four of the five big runs and spares one does not fail it: only a slowdown of
/// every big run does, which a real superlinear cost is and a host's bursts are rarely.</item>
/// <item>The median of the five pairs' ratios (each big run over the base run beside it, same floor) is more than 1.5.
/// A load that starts after the first base run and stays slows every later run alike. The first base run is then the
/// fastest, so the first rule alone reads the load as growth, but the two runs of every pair after the step slow
/// together and the median stays near 1. The median is the veto of a load step; it fails nothing by itself.</item>
/// </list>
/// <para>A judge or collector that goes quadratic on a big buffer makes every 4 MB run about four times as slow per
/// megabyte as the 1 MB run beside it, so the fastest big run, every pair's ratio and the median are all about 4. The 2.5
/// limit sits between that and the 1.0 of a linear one. The absolute ceiling is only a hang backstop, far above anything
/// a loaded machine produces. <see cref="TheVerdictRule_FailsACorrectProductNoMoreOftenThanDevsGuard_AndCatchesAGrowthNoLessOften"/>
/// holds the rule to the guard it replaced under a seeded model of bursts and load steps.</para>
/// </summary>
[Trait("Stage", "Guard")]
[Collection("timing")]
public sealed class StatementScrubBlockingTimingTests
{
    /// <summary>Alternating base and big runs of each size.</summary>
    private const int Pairs = 5;

    /// <summary>The most the fastest big run may exceed the fastest base run in seconds per megabyte, as a ratio: a linear
    /// collector reads about 1.0 and a quadratic one about 4, the size ratio.</summary>
    private const double RateGrowthLimit = 2.5;

    /// <summary>The median pair ratio a failure needs to exceed. A load step leaves the pairs after it linear, so their
    /// ratios and the median read about 1, and a real growth reads about its own size in every pair.</summary>
    private const double StepLoadVetoRatio = 1.5;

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
        RateGrowthLimit * BaselineFloorSecondsPerMegabyte / ((double)StatementCollectionCensusTests.BigBytes / StatementCollectionCensusTests.SmallBytes);

    /// <summary>A single run slower than this, or one that has not returned by then, is a hang, not a load: far above
    /// anything a loaded machine produces.</summary>
    private const double HangBackstopSeconds = 60;

    /// <summary>The size of the quadratic self-test's base run and the load of the tests that size from a base run.</summary>
    private const int Quarter = StatementCollectionCensusTests.SmallBytes / 4;

    /// <summary>How many times the base run's own cost the quadratic self-test waits at the base size: its pair ratios are
    /// (1 + 4x) / (1 + x) for x of this, 3.57 at 6, against the limit of 2.5.</summary>
    private const double QuadraticOverLinear = 6;

    /// <summary>The least the quadratic self-test waits at the base size, in seconds: about four 15.6 ms Windows scheduler
    /// quanta, so its base run is never the noise of a single one.</summary>
    private const double QuadraticBaseWaitMinimumSeconds = 0.06;

    /// <summary>The most the quadratic self-test waits at the base size, so a measured run that a stall slowed cannot make
    /// the big runs (16 times the wait) last minutes.</summary>
    private const double QuadraticBaseWaitMaximumSeconds = 0.25;

    /// <summary>The planted cost over the linear cost, at the base size, that the quadratic self-test needs its median pair
    /// to have reached before the rate verdict counts: a pair reads 3.0 at 2 and 2.5 at 1, where the check passes.</summary>
    private const double QuadraticMinimumAchievedGrowth = 2;

    /// <summary>The most the load test counts the first base run's rate at when it sizes its load, so a first run that a
    /// stall slowed cannot become a long busy-wait: the load adds at most three times this per megabyte to the 24 MB the
    /// other nine runs read, about 15 s in all. A first run at 0.4 s/MB or more (three times this cap, over the 1.5 the
    /// fastest runs must reach beyond the limit) leaves the load too small to exercise the check, and the test says so.</summary>
    private const double LoadSizingRateCapSecondsPerMegabyte = 0.2;

    /// <summary>One timed read and write of a buffer: the seconds it took, its size, its output, and whether the context it
    /// read under started the product's own statement filter session.</summary>
    private sealed record TimedRun(
        double Seconds, double Megabytes, int Count, StatementScrubRecordingWriter Writer, bool DefaultSession = true)
    {
        public double SecondsPerMegabyte => Seconds / Megabytes;
    }

    /// <summary>The context a timed run reads under: the collectors' own, with no session factory, so each read starts the
    /// default session and its shared timed-out memo, as the guard ran before the count arm existed.</summary>
    private static CollectorContext ClockContext() => StatementCollectionCensusTests.BlockingContext();

    /// <summary>Times the collector's read and write of one blocked-process buffer of about <paramref name="bytes"/>. The
    /// input is built and the heap collected before the clock starts, so the previous run's garbage never lands on this
    /// one. <paramref name="afterRow"/> runs after each written row.</summary>
    private static async Task<TimedRun> TimeBprAsync(int bytes, Action<StatementScrubRecordingWriter>? afterRow = null)
    {
        var (reader, count, size) = StatementCollectionCensusTests.BprInput(bytes);
        var context = ClockContext();
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunBprAsync(context, reader, afterRow);
        var seconds = watch.Elapsed.TotalSeconds;
        return new TimedRun(seconds, size / 1_000_000.0, count, writer, StatementCollectionCensusTests.StartsTheDefaultSession(context));
    }

    /// <summary>The deadlock-graph twin of <see cref="TimeBprAsync"/>.</summary>
    private static async Task<TimedRun> TimeDeadlocksAsync(int bytes, Action<StatementScrubRecordingWriter>? afterRow = null)
    {
        var (reader, count, size) = StatementCollectionCensusTests.GraphInput(bytes);
        var context = ClockContext();
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunDeadlocksAsync(context, reader, afterRow);
        var seconds = watch.Elapsed.TotalSeconds;
        return new TimedRun(seconds, size / 1_000_000.0, count, writer, StatementCollectionCensusTests.StartsTheDefaultSession(context));
    }

    /// <summary>Fails at once for a run that took <paramref name="backstop"/> or longer, so a hang costs the one run
    /// and not every run after it.</summary>
    private static void AssertNotHung(TimedRun run, int pair, TimeSpan backstop)
    {
        Assert.True(
            run.Seconds < backstop.TotalSeconds,
            $"pair {pair + 1}: the {F(run.Megabytes, "F2")} MB run took {F(run.Seconds, "F2")} s, past the {F(backstop.TotalSeconds, "F0")} s hang backstop");
    }

    /// <summary>Starts one run on the thread pool and waits for it no longer than <paramref name="backstop"/>: a run that
    /// never returns fails here instead of hanging the class, and one that returns late fails <see cref="AssertNotHung"/>.</summary>
    private static async Task<TimedRun> TimeWithinBackstopAsync(Func<int, Task<TimedRun>> time, int bytes, int pair, TimeSpan backstop)
    {
        var run = Task.Run(() => time(bytes));
        var finished = await Task.WhenAny(run, Task.Delay(backstop));
        Assert.True(
            ReferenceEquals(finished, run),
            $"pair {pair + 1}: the {F(bytes / 1_000_000.0, "F2")} MB run did not return within the {F(backstop.TotalSeconds, "F1")} s hang backstop");
        var result = await run;
        AssertNotHung(result, pair, backstop);
        return result;
    }

    /// <summary>Runs the small and the big case alternately, <paramref name="pairs"/> times each, holding each run to the
    /// hang backstop (<paramref name="backstop"/>, 60 s by default) as it ends or fails to, and checking every run's output
    /// for the canary at the end.</summary>
    private static async Task<(List<TimedRun> Baselines, List<TimedRun> Bigs)> AlternateAsync(
        Func<int, Task<TimedRun>> time, int small, int big, int pairs, TimeSpan? backstop = null)
    {
        var limit = backstop ?? TimeSpan.FromSeconds(HangBackstopSeconds);
        var baselines = new List<TimedRun>();
        var bigs = new List<TimedRun>();
        for (var pair = 0; pair < pairs; pair++)
        {
            baselines.Add(await TimeWithinBackstopAsync(time, small, pair, limit));
            bigs.Add(await TimeWithinBackstopAsync(time, big, pair, limit));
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

    /// <summary>The median of the pairs' ratios.</summary>
    private static double MedianPairRatio(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        Median(PairRatios(baselines, bigs));

    /// <summary>The fastest big run's seconds per megabyte over the fastest base run's, the base never counted below the
    /// floor. A busy host only adds time, so the fastest run of a size is the one it touched least.</summary>
    private static double FastestRate(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        bigs.Min(r => r.SecondsPerMegabyte) / Math.Max(baselines.Min(r => r.SecondsPerMegabyte), BaselineFloorSecondsPerMegabyte);

    /// <summary>The verdict rule: the fastest big run is over the limit against the fastest base run, and the median pair
    /// ratio is over the veto of a load step.</summary>
    private static bool GrowsFasterThanLinear(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        FastestRate(baselines, bigs) > RateGrowthLimit && MedianPairRatio(baselines, bigs) > StepLoadVetoRatio;

    private static string F(double value, string format) => value.ToString(format, CultureInfo.InvariantCulture);

    private static string Join(IEnumerable<double> values, string format) => string.Join(", ", values.Select(v => F(v, format)));

    /// <summary>The message for a buffer whose big runs are not linear against their base runs, or null.</summary>
    private static string? RateFailure(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        return GrowsFasterThanLinear(baselines, bigs)
            ? $"{label}: the fastest {F(bigs[0].Megabytes, "F2")} MB run is x{F(FastestRate(baselines, bigs), "F2")} the fastest {F(baselines[0].Megabytes, "F2")} MB run against the limit of x{F(RateGrowthLimit, "F2")}, "
              + $"and the median of {bigs.Count} pair ratios is x{F(MedianPairRatio(baselines, bigs), "F2")}, over the x{F(StepLoadVetoRatio, "F2")} a load step stays under "
              + $"(ratios {Join(PairRatios(baselines, bigs), "F2")}: {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB, {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB), so the work is not linear"
            : null;
    }

    /// <summary>The pairs whose base run was under the floor, so that the floor and not the run was the divisor.</summary>
    private static int PairsOnTheFloor(IReadOnlyList<TimedRun> baselines) =>
        baselines.Count(r => r.SecondsPerMegabyte < BaselineFloorSecondsPerMegabyte);

    /// <summary>The line every run reports: the fastest-over-fastest rate (the figure the limit judges), the median pair
    /// ratio (the veto), every run's rate, and the median base rate with whether the floor engaged, which says whether
    /// this run's clock arm could see 4x growth at all (see <see cref="BaselineFloorSecondsPerMegabyte"/>).</summary>
    private static string Describe(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var medianBase = Median(baselines.Select(r => r.SecondsPerMegabyte));
        var blind = medianBase < FloorBlindSecondsPerMegabyte
            ? $", under the {F(FloorBlindSecondsPerMegabyte, "F4")} s/MB below which this arm cannot see 4x growth, so the count arms carry growth inside the filter"
            : ", over it, so this arm sees 4x growth";
        return $"{label}: x{F(FastestRate(baselines, bigs), "F2")} (fastest big run over fastest base run; median pair ratio x{F(MedianPairRatio(baselines, bigs), "F2")}; pair ratios {Join(PairRatios(baselines, bigs), "F2")}; {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB; {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB); "
            + $"median {F(baselines[0].Megabytes, "F2")} MB rate {F(medianBase, "F4")} s/MB, floor {F(BaselineFloorSecondsPerMegabyte, "F3")} s/MB engaged in {PairsOnTheFloor(baselines)} of {baselines.Count} pairs{blind}";
    }

    /// <summary>
    /// A blocking ring buffer and a deadlock set of about 4 MB each are read, judged and written in time linear in their
    /// size: the fastest 4 MB run's seconds per megabyte stays within 2.5 times the fastest 1 MB run's, unless the median
    /// of the five pairs' ratios shows a load step and not growth. Each run is held to the 60 second hang backstop as it
    /// ends, so a hang costs one run and not all ten. Every run reports the median 1 MB rate and whether the floor
    /// engaged, which says whether this run's clock arm had full power.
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

    /// <summary>The clock arm runs the statement filter the way the collectors do: the product's own session, with its
    /// 15 second budget and the timed-out memo every session shares, which is what the guard ran before the count arm
    /// existed. The count arm keeps its own one-hour session and private memo so its counts depend on the input alone. The
    /// test reads the kind of session from the contexts the runs used.</summary>
    [Fact]
    public async Task TheClockArmRunsTheDefaultSession_AndTheCountArmItsOwn()
    {
        await StatementFilterWarmUp.EnsureAsync();

        var reports = await TimeBprAsync(Quarter);
        var graphs = await TimeDeadlocksAsync(Quarter);

        Assert.True(reports.DefaultSession, "the reports run read under a private session: the clock arm must run the default one");
        Assert.True(graphs.DefaultSession, "the graphs run read under a private session: the clock arm must run the default one");
        Assert.False(
            StatementCollectionCensusTests.StartsTheDefaultSession(StatementCollectionCensusTests.CountedContext(new List<SensitiveStatements.Session>())),
            "the count arm's context must supply its own session");
    }

    // ---- the statistic: synthetic runs, no clock -----------------------------------------------------------------

    private static TimedRun Synthetic(double secondsPerMegabyte, double megabytes) =>
        new(secondsPerMegabyte * megabytes, megabytes, 1, new StatementScrubRecordingWriter());

    /// <summary>Runs of <paramref name="megabytes"/> each, one per rate in seconds per megabyte, in run order.</summary>
    private static List<TimedRun> Runs(double megabytes, params double[] secondsPerMegabyte) =>
        secondsPerMegabyte.Select(rate => Synthetic(rate, megabytes)).ToList();

    /// <summary>Load that starts after the first base run and stays slows every big run and the four later base runs by
    /// the same factor. The two runs of every pair but the first are slowed alike, so their ratios stay linear and the
    /// median vetoes the fastest-over-fastest figure that the clean first base run inflates.</summary>
    [Fact]
    public void ALoadThatStartsAfterTheFirstBaselineAndStays_DoesNotFailTheRateCheck()
    {
        var baselines = Runs(1, 0.100, 0.300, 0.300, 0.300, 0.300);
        var bigs = Runs(4, 0.300, 0.300, 0.300, 0.300, 0.300);

        Assert.Equal(new[] { 3.0, 1.0, 1.0, 1.0, 1.0 }, PairRatios(baselines, bigs).Select(r => Math.Round(r, 9)));
        Assert.Equal(1.0, MedianPairRatio(baselines, bigs), 9);
        Assert.Null(RateFailure("reports", baselines, bigs));

        // The fastest big run over the fastest base run reads x3.00 for the same runs: without the veto it would call this load a regression.
        Assert.True(FastestRate(baselines, bigs) > RateGrowthLimit);
    }

    /// <summary>Two pairs split unequally move the verdict neither into a failure nor out of one.</summary>
    [Fact]
    public void TwoPairsSplitUnequally_MoveTheVerdictNeitherIntoAFailureNorOutOfOne()
    {
        // A linear collector whose big runs a stall slowed in two pairs.
        var linear = RateFailure("reports", Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1), Runs(4, 0.1, 0.5, 0.1, 0.5, 0.1));
        Assert.Null(linear);

        // A quadratic one whose base runs a stall slowed in two pairs: ratios 4, 1, 4, 1, 4. The fastest-pair ratio would
        // read x1.00 here and pass it.
        var baselines = Runs(1, 0.1, 0.4, 0.1, 0.4, 0.1);
        var bigs = Runs(4, 0.4, 0.4, 0.4, 0.4, 0.4);
        Assert.Equal(4.0, MedianPairRatio(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>The tolerance of bursts is every big run but one: a burst that slows four of the five passes, because the
    /// fastest big run is clean, and one that slows all five fails.</summary>
    [Fact]
    public void ABurstThatSlowsFourOfFiveBigRuns_DoesNotFailTheRateCheck_ButFiveDo()
    {
        var baselines = Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1);

        Assert.Null(RateFailure("reports", baselines, Runs(4, 0.5, 0.5, 0.5, 0.5, 0.1)));
        Assert.NotNull(RateFailure("reports", baselines, Runs(4, 0.5, 0.5, 0.5, 0.5, 0.5)));
    }

    /// <summary>A collector that is quadratic makes every pair about four times as slow per megabyte, so the fastest big
    /// run and the median are.</summary>
    [Fact]
    public void AQuadraticRaisesEveryPairsRatio_SoTheRateCheckFails()
    {
        var baselines = Runs(1, 0.1, 0.1, 0.1, 0.1, 0.1);
        var bigs = Runs(4, 0.4, 0.4, 0.4, 0.4, 0.4);

        Assert.Equal(4.0, MedianPairRatio(baselines, bigs), 9);
        Assert.Equal(4.0, FastestRate(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>The veto is the median pair ratio against 1.5: with the fastest big run at x3.0 of the fastest base run, a
    /// median of 1.4 is a load step and a median of 1.6 is growth.</summary>
    [Fact]
    public void TheVetoReadsTheMedianPairRatioAgainstOnePointFive()
    {
        var baselines = Runs(1, 0.1, 0.2, 0.2, 0.2, 0.2);

        var step = Runs(4, 0.30, 0.28, 0.28, 0.28, 0.28);
        Assert.True(FastestRate(baselines, step) > RateGrowthLimit);
        Assert.Equal(1.4, MedianPairRatio(baselines, step), 9);
        Assert.Null(RateFailure("reports", baselines, step));

        var growth = Runs(4, 0.30, 0.32, 0.32, 0.32, 0.32);
        Assert.True(FastestRate(baselines, growth) > RateGrowthLimit);
        Assert.Equal(1.6, MedianPairRatio(baselines, growth), 9);
        Assert.NotNull(RateFailure("reports", baselines, growth));
    }

    /// <summary>A base run under the floor is divided as the floor, so a collector whose whole cost is a few milliseconds
    /// a megabyte is not judged on timer noise: its 4 MB runs may take up to 2.5 times the floor per megabyte.</summary>
    [Fact]
    public void ABaselineUnderTheFloorIsDividedAsTheFloor()
    {
        var baselines = Runs(1, 0.005, 0.005, 0.005, 0.005, 0.005);

        Assert.Equal(2.25, MedianPairRatio(baselines, Runs(4, 0.045, 0.045, 0.045, 0.045, 0.045)), 9);
        Assert.Equal(2.25, FastestRate(baselines, Runs(4, 0.045, 0.045, 0.045, 0.045, 0.045)), 9);
        Assert.Null(RateFailure("reports", baselines, Runs(4, 0.045, 0.045, 0.045, 0.045, 0.045)));
        Assert.NotNull(RateFailure("reports", baselines, Runs(4, 0.060, 0.060, 0.060, 0.060, 0.060)));
    }

    /// <summary>The 1 MB rate under which the clock arm cannot see a pure 4x growth is the limit times the floor over the
    /// size ratio, 12.5 ms/MB: a collector at 12.4 ms/MB that grows 4x per megabyte passes, and one at 12.6 ms/MB fails.</summary>
    [Fact]
    public void APureFourFoldGrowthPassesUnderTwelvePointFiveMillisecondsPerMegabyte_AndFailsOverIt()
    {
        Assert.Equal(0.0125, FloorBlindSecondsPerMegabyte, 9);

        Assert.Null(RateFailure("reports", Runs(1, 0.0124, 0.0124, 0.0124, 0.0124, 0.0124), Runs(4, 0.0496, 0.0496, 0.0496, 0.0496, 0.0496)));
        Assert.NotNull(RateFailure("reports", Runs(1, 0.0126, 0.0126, 0.0126, 0.0126, 0.0126), Runs(4, 0.0504, 0.0504, 0.0504, 0.0504, 0.0504)));
    }

    /// <summary>Every run's report says which side of the 12.5 ms/MB line its median base rate is on, and how many pairs the
    /// floor divided.</summary>
    [Fact]
    public void TheReportNamesWhichSideOfTheBlindLineTheMedianBaseRateIsOn()
    {
        var under = Describe("reports", Runs(1, 0.010, 0.010, 0.010, 0.010, 0.010), Runs(4, 0.010, 0.010, 0.010, 0.010, 0.010));
        Assert.Contains("median 1.00 MB rate 0.0100 s/MB", under, StringComparison.Ordinal);
        Assert.Contains("engaged in 5 of 5 pairs, under the 0.0125 s/MB", under, StringComparison.Ordinal);

        var over = Describe("reports", Runs(1, 0.010, 0.030, 0.030, 0.030, 0.010), Runs(4, 0.030, 0.030, 0.030, 0.030, 0.030));
        Assert.Contains("median 1.00 MB rate 0.0300 s/MB", over, StringComparison.Ordinal);
        Assert.Contains("engaged in 2 of 5 pairs, over it, so this arm sees 4x growth", over, StringComparison.Ordinal);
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

    /// <summary>A run that never returns fails the alternation at the backstop: the runs after it never start. The test
    /// bounds its own wait, so a rule that waits for the run forever fails it instead of hanging the class.</summary>
    [Fact]
    public async Task ARunThatNeverReturns_FailsTheAlternationAtTheBackstop()
    {
        var calls = 0;
        Task<TimedRun> Time(int bytes)
        {
            calls++;
            return calls == 2
                ? new TaskCompletionSource<TimedRun>().Task
                : Task.FromResult(Synthetic(0.01, bytes / 1_000_000.0));
        }

        var alternation = AlternateAsync(
            Time, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs, TimeSpan.FromMilliseconds(200));
        var finished = await Task.WhenAny(alternation, Task.Delay(TimeSpan.FromSeconds(20)));

        Assert.True(ReferenceEquals(finished, alternation), "the alternation was still waiting for a run that never returns after 20 s");
        var failure = await Assert.ThrowsAnyAsync<Xunit.Sdk.XunitException>(() => alternation);
        Assert.Equal(2, calls);
        Assert.Contains("pair 1", failure.Message, StringComparison.Ordinal);
        Assert.Contains("4.00 MB run did not return within the 0.2 s hang backstop", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>The load that the load test sizes from its first base run is three times that run's rate per megabyte, the
    /// floor when the rate is under it and the cap when a stall pushed the rate past it, spread over the run's rows.</summary>
    [Fact]
    public void TheLoadSizedFromTheFirstBaseRun_NeverExceedsThreeTimesTheCap()
    {
        Assert.Equal(3 * 0.05, LoadPerRow(Synthetic(0.05, 1)), 9);
        Assert.Equal(3 * BaselineFloorSecondsPerMegabyte, LoadPerRow(Synthetic(0.005, 1)), 9);
        Assert.Equal(3 * LoadSizingRateCapSecondsPerMegabyte, LoadPerRow(Synthetic(5.0, 1)), 9);
    }

    /// <summary>The wait per row times the run's rows is the whole run's load: three times the rate per megabyte times the
    /// megabytes, whatever the row count, so a run of 640 rows and 1.6 MB waits 0.24 s in all and not 640 times that.</summary>
    [Fact]
    public void TheLoadSizedFromTheFirstBaseRun_SpreadsThreeTimesTheRateOverTheRunsRows()
    {
        var run = new TimedRun(0.08, 1.6, 640, new StatementScrubRecordingWriter());

        Assert.Equal(3 * 0.05 * 1.6, LoadPerRow(run) * 640, 9);
    }

    // ---- the quadratic self-test's premise ------------------------------------------------------------------------

    /// <summary>The planted cost over the linear cost at the base size, as a pair's own ratio reads it: a pair of
    /// (1 + 4x) / (1 + x) gives x = (r - 1) / (4 - r), and a ratio of 4 or more is unbounded.</summary>
    private static double AchievedGrowth(double pairRatio) =>
        pairRatio >= 4 ? double.PositiveInfinity : (pairRatio - 1) / (4 - pairRatio);

    /// <summary>Null when the median pair reached <see cref="QuadraticMinimumAchievedGrowth"/> of planted cost over linear
    /// cost, otherwise why the run does not exercise the check. Below it the check can legitimately pass (a pair reads 2.5
    /// at 1), so a red self-test there would blame the check for a cost the host's load swallowed.</summary>
    private static string? PlantedCostShortfall(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var achieved = Median(PairRatios(baselines, bigs).Select(AchievedGrowth));
        return achieved >= QuadraticMinimumAchievedGrowth
            ? null
            : $"the planted cost reached only x{F(achieved, "F2")} of the linear cost in the median pair (pair ratios {Join(PairRatios(baselines, bigs), "F2")}), under the x{F(QuadraticMinimumAchievedGrowth, "F0")} this test needs, so it does not exercise the check";
    }

    /// <summary>A planted cost of about the linear cost reads exactly the limit, which the check passes: the premise guard
    /// names that, and is silent at the cost the sizing aims for.</summary>
    [Fact]
    public void APlantedCostUnderTwiceTheLinearCost_DoesNotExerciseTheCheck()
    {
        // x of 1: base runs at L(1 + x) = 0.2 s/MB and big runs at L(1 + 4x) = 0.499 s/MB, L being 0.1: every pair reads 2.495.
        var thin = Runs(0.25, 0.2, 0.2, 0.2, 0.2, 0.2);
        var thinBig = Runs(1, 0.499, 0.499, 0.499, 0.499, 0.499);
        Assert.Null(RateFailure("reports", thin, thinBig));
        var shortfall = PlantedCostShortfall(thin, thinBig);
        Assert.NotNull(shortfall);
        Assert.Contains("the planted cost reached only x0.99", shortfall, StringComparison.Ordinal);

        // x of 6, the sizing's aim: base 0.7 and big 2.5 s/MB, every pair 3.57.
        var planted = Runs(0.25, 0.7, 0.7, 0.7, 0.7, 0.7);
        var plantedBig = Runs(1, 2.5, 2.5, 2.5, 2.5, 2.5);
        Assert.Null(PlantedCostShortfall(planted, plantedBig));
        Assert.NotNull(RateFailure("reports", planted, plantedBig));

        // The first pair of the self-test has no planted cost in its base run, so its ratio is past 4 and counts as unbounded.
        Assert.Equal(double.PositiveInfinity, AchievedGrowth(41));
    }

    // ---- the verdict rule against the guard it replaces: a seeded model, no clock --------------------------------

    /// <summary>
    /// A seeded model of what a host does to the runs, over synthetic <c>TimedRun</c>s and no clock. A correct product has
    /// a true rate of 0.1 s/MB at both sizes (over the floor, so the floor never engages and the model judges the rule);
    /// a regressed one has a 4 MB rate that many times the 1 MB rate. Each run is that rate times a lognormal noise plus an
    /// exponential jitter (the host only ever adds time). Three things are modeled: a burst that slows each big run with
    /// probability p by a factor of 3 to 6 and spares the base runs (the big runs are four times longer, so they are the
    /// ones a burst finds); a load step that starts at a random moment and stays, slowing every run after it; and no host
    /// interference at all, for the rate at which a true growth is caught. The same model is run for the guard this one
    /// replaced (three 1 MB runs, then three 4 MB runs, the fastest of each side) and for the median of five pair ratios
    /// (the rule that came before this one), on separate seeded streams.
    /// </summary>
    private static class BurstModel
    {
        public const int Trials = 20_000;

        private const double TrueBaseRate = 0.100;

        private const double BurstFactorLow = 3;

        private const double BurstFactorHigh = 6;

        private static readonly StatementScrubRecordingWriter NoOutput = new();

        public sealed record Noise(string Name, double Sigma, double JitterSeconds);

        /// <summary>One scenario: the share of trials each rule fails. <paramref name="FalseFail"/> says the product is
        /// correct, so lower is better; otherwise the rate is a detection and higher is better.</summary>
        public sealed record Row(string Scenario, bool FalseFail, double Dev, double MedianOfFive, double Head);

        public static readonly Noise[] Levels =
        {
            new("quiet host (2% noise, 1 ms jitter)", 0.02, 0.001),
            new("noisy host (5% noise, 4 ms jitter)", 0.05, 0.004),
        };

        private static double Gauss(Random rng) =>
            Math.Sqrt(-2.0 * Math.Log(1.0 - rng.NextDouble())) * Math.Cos(2.0 * Math.PI * rng.NextDouble());

        private static double Exponential(Random rng, double mean) => -mean * Math.Log(1.0 - rng.NextDouble());

        /// <summary>The runs of one trial, in the order they are timed: three base then three big for the guard this one
        /// replaced, five alternating pairs for this one.</summary>
        private static (List<TimedRun> Bases, List<TimedRun> Bigs) Generate(
            Random rng, Noise noise, double growth, double burstProbability, double? stepFactor, bool devOrder)
        {
            var sizes = devOrder
                ? new double[] { 1, 1, 1, 4, 4, 4 }
                : new double[] { 1, 4, 1, 4, 1, 4, 1, 4, 1, 4 };
            var nominal = sizes.Sum(mb => TrueBaseRate * (mb > 1 ? growth : 1) * mb);
            var stepStart = rng.NextDouble() * nominal;
            var bases = new List<TimedRun>();
            var bigs = new List<TimedRun>();
            var clock = 0.0;
            foreach (var mb in sizes)
            {
                var big = mb > 1;
                var seconds = (TrueBaseRate * (big ? growth : 1) * mb * Math.Exp(noise.Sigma * Gauss(rng)))
                    + Exponential(rng, noise.JitterSeconds);
                if (big && rng.NextDouble() < burstProbability)
                {
                    seconds *= BurstFactorLow + (rng.NextDouble() * (BurstFactorHigh - BurstFactorLow));
                }

                if (stepFactor is { } factor)
                {
                    var loaded = Math.Clamp((clock + seconds - Math.Max(clock, stepStart)) / seconds, 0, 1);
                    seconds *= 1 + (loaded * (factor - 1));
                }

                clock += seconds;
                (big ? bigs : bases).Add(new TimedRun(seconds, mb, 1, NoOutput));
            }

            return (bases, bigs);
        }

        private static Row Cell(string scenario, bool falseFail, double growth, double burst, double? stepFactor, Noise noise, int seed)
        {
            var headRng = new Random(seed);
            var devRng = new Random(seed + 7919);
            var dev = 0;
            var medianOfFive = 0;
            var head = 0;
            for (var trial = 0; trial < Trials; trial++)
            {
                var (bases, bigs) = Generate(headRng, noise, growth, burst, stepFactor, devOrder: false);
                if (MedianPairRatio(bases, bigs) > RateGrowthLimit)
                {
                    medianOfFive++;
                }

                if (GrowsFasterThanLinear(bases, bigs))
                {
                    head++;
                }

                var (devBases, devBigs) = Generate(devRng, noise, growth, burst, stepFactor, devOrder: true);
                if (devBigs.Min(r => r.SecondsPerMegabyte) / Math.Max(devBases.Min(r => r.SecondsPerMegabyte), BaselineFloorSecondsPerMegabyte) > RateGrowthLimit)
                {
                    dev++;
                }
            }

            return new Row(scenario, falseFail, dev / (double)Trials, medianOfFive / (double)Trials, head / (double)Trials);
        }

        public static List<Row> Rows(Noise noise, int seedBase)
        {
            var rows = new List<Row>();
            var seed = seedBase;
            foreach (var p in new[] { 0.1, 0.2, 0.3 })
            {
                rows.Add(Cell($"false-fail, correct product, a burst slows each big run with probability {F(p, "F1")}", true, 1.0, p, null, noise, seed++));
            }

            foreach (var factor in new[] { 3.0, 5.0 })
            {
                rows.Add(Cell($"false-fail, correct product, a x{F(factor, "F0")} load starts at a random moment and stays", true, 1.0, 0.0, factor, noise, seed++));
            }

            foreach (var growth in new[] { 2.6, 3.0, 4.0 })
            {
                rows.Add(Cell($"detection, true growth x{F(growth, "F1")}, no interference", false, growth, 0.0, null, noise, seed++));
            }

            return rows;
        }
    }

    /// <summary>
    /// The verdict rule holds the guard it replaced to both of its bars under the seeded model: a correct product fails
    /// no more often than under the fastest-of-three guard at every burst probability and load step, and a true growth is
    /// caught no less often at every growth. The median of five pair ratios (the rule before this one) is in the table
    /// too, and the test requires that the model sees its exposure to bursts and the old guard's to a load step, so a model
    /// that cannot tell the rules apart fails here. The table goes to the run's diagnostics.
    /// </summary>
    [Fact]
    public void TheVerdictRule_FailsACorrectProductNoMoreOftenThanDevsGuard_AndCatchesAGrowthNoLessOften()
    {
        var violations = new List<string>();
        var seedBase = 10_000;
        foreach (var noise in BurstModel.Levels)
        {
            TestContext.Current.SendDiagnosticMessage(
                $"model: {noise.Name}, {BurstModel.Trials} trials per row: share of trials that FAIL | guard it replaced (fastest of 3 over fastest of 3) | median of five pair ratios | this rule");
            foreach (var row in BurstModel.Rows(noise, seedBase))
            {
                TestContext.Current.SendDiagnosticMessage(
                    $"model: {noise.Name}: {row.Scenario}: replaced {F(row.Dev, "F4")} | median of five {F(row.MedianOfFive, "F4")} | this rule {F(row.Head, "F4")}");

                var met = row.FalseFail ? row.Head <= row.Dev : row.Head >= row.Dev;
                if (!met)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: this rule {F(row.Head, "F4")} against the guard it replaced {F(row.Dev, "F4")}");
                }

                if (row.FalseFail && row.Scenario.Contains("burst", StringComparison.Ordinal) && row.MedianOfFive <= row.Dev)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the model does not see the median of five's exposure to bursts ({F(row.MedianOfFive, "F4")} against {F(row.Dev, "F4")})");
                }

                if (row.FalseFail && row.Scenario.Contains("load", StringComparison.Ordinal) && row.Dev < 0.10)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the model does not see the replaced guard fail a load step ({F(row.Dev, "F4")})");
                }
            }

            seedBase += 100;
        }

        Assert.True(violations.Count == 0, string.Join(" | ", violations));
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

        // The load is as large as the test says: the fastest big run over the fastest base run alone would fail the check.
        var fastestOverFastest = FastestRate(reports.Baselines, reports.Bigs);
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
    /// <para>The quadratic term is a wait set by the clock, sized from the alternation's own first base run, which runs
    /// with nothing planted: at the base size the wait is <see cref="QuadraticOverLinear"/> times that run's cost, and
    /// never under <see cref="QuadraticBaseWaitMinimumSeconds"/>, so the base runs are several scheduler quanta long and
    /// never the timer noise of one. Every run after it carries the wait. With the quadratic term at <c>x</c> times the
    /// linear cost at the base size, each pair's ratio is (1 + 4x) / (1 + x), and 2.5 needs x of at least 1. Here x is 6 or
    /// more on any host whose base run costs under 40 ms. A load that starts after the first run slows the linear part and
    /// not the wait, and shrinks x; the test then asserts that the median pair still reached
    /// <see cref="QuadraticMinimumAchievedGrowth"/> of planted cost before it counts the verdict, so a load that swallowed
    /// the planted cost fails it by name and not as a check that passed. The diagnostic line carries the measured ratios.</para>
    /// </summary>
    [Fact]
    public async Task ACollectorWhoseWorkGrowsWithTheSquareOfItsRows_FailsTheRateCheck()
    {
        await StatementFilterWarmUp.EnsureAsync();
        await TimeBprAsync(Quarter);

        var firstBaseSeconds = 0.0;
        var baseWait = 0.0;
        var secondsPerRowPair = 0.0;
        async Task<TimedRun> Time(int bytes)
        {
            if (secondsPerRowPair == 0)
            {
                var first = await TimeBprAsync(bytes);
                firstBaseSeconds = first.Seconds;
                baseWait = Math.Clamp(QuadraticOverLinear * first.Seconds, QuadraticBaseWaitMinimumSeconds, QuadraticBaseWaitMaximumSeconds);
                secondsPerRowPair = baseWait / (first.Count * (first.Count + 1) / 2.0);
                return first;
            }

            return await TimeBprAsync(bytes, QuadraticWait(secondsPerRowPair));
        }

        var reports = await AlternateAsync(Time, Quarter, Quarter * 4, Pairs);

        TestContext.Current.SendDiagnosticMessage(
            $"time with a quadratic collector (a wait of {F(baseWait, "F3")} s at the base size, sized from the alternation's own first base run, {F(firstBaseSeconds, "F3")} s with nothing planted): "
            + Describe("reports", reports.Baselines, reports.Bigs));
        var shortfall = PlantedCostShortfall(reports.Baselines, reports.Bigs);
        Assert.True(shortfall is null, shortfall);
        Assert.NotNull(RateFailure("reports", reports.Baselines, reports.Bigs));
    }
}
