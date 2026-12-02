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
using System.Runtime.InteropServices;
using System.Security.Cryptography;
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
    private const int Pairs = 5;
    private const double RateGrowthLimit = 2.5;
    private const double BaselineFloorSecondsPerMegabyte = 0.02;
    private const double HangBackstopSeconds = 60;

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

    /// <summary>Runs the small and the big case alternately, <paramref name="pairs"/> times each, and checks every run's
    /// output for the canary.</summary>
    private static async Task<(List<TimedRun> Baselines, List<TimedRun> Bigs)> AlternateAsync(
        Func<int, Task<TimedRun>> time, int small, int big, int pairs)
    {
        var baselines = new List<TimedRun>();
        var bigs = new List<TimedRun>();
        for (var pair = 0; pair < pairs; pair++)
        {
            baselines.Add(await time(small));
            bigs.Add(await time(big));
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

    private static string Describe(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        $"{label}: x{F(Rate(baselines, bigs), "F2")} (pair ratios {Join(PairRatios(baselines, bigs), "F2")}; {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB; {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB)";

    /// <summary>
    /// A blocked-process ring buffer and a deadlock set of about 4 MB each are read, judged and written in time linear in
    /// their size: the median of the five pairs' ratios of seconds per megabyte, 4 MB over 1 MB, stays within 2.5. The
    /// median 4 MB run is held to a 60 second hang backstop last, so a stall long enough to trip it still leaves the rate
    /// verdict in the message.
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

        var reportsMedian = Median(reports.Bigs.Select(r => r.Seconds));
        var graphsMedian = Median(graphs.Bigs.Select(r => r.Seconds));
        if (reportsMedian >= HangBackstopSeconds || graphsMedian >= HangBackstopSeconds)
        {
            failures.Add($"the median 4 MB run took {reportsMedian:F2} s for reports and {graphsMedian:F2} s for graphs: past the {HangBackstopSeconds:F0} s hang backstop");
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

    // ---- the statistic on real runs ------------------------------------------------------------------------------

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
    /// rate (or the floor, if larger) per megabyte, so the delay is the same per megabyte for both sizes. The runs go
    /// through the same collector, alternation and check as the real guard.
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
                loadPerRow = 3 * Math.Max(run.SecondsPerMegabyte, BaselineFloorSecondsPerMegabyte) * run.Megabytes / run.Count;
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

    /// <summary>Hashes every string the collector has written so far, once for each row written: the cost of a collector
    /// that computes an identity over its accumulated rows, which grows with the square of the rows.</summary>
    private static void RehashEveryRowWritten(StatementScrubRecordingWriter writer)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        foreach (var text in writer.Strings)
        {
            SHA256.HashData(MemoryMarshal.AsBytes(text.AsSpan()), digest);
        }
    }

    /// <summary>
    /// The rate check is red for a collector that rehashes its accumulated rows after each row it writes, outside the
    /// statement filter, where no count of the filter's work can see it. The check, the collector and the input are the
    /// ones the real guard uses, at a quarter and a full megabyte so the quadratic term stays affordable. The check
    /// compares per-megabyte rates, so the sizes only have to be four apart. With the quadratic term at <c>x</c> times the
    /// linear cost at the baseline size, each pair's ratio is (1 + 4x) / (1 + x), and 2.5 needs x of at least 1. The term
    /// here is several times the linear cost, and the diagnostic line carries the measured ratios.
    /// </summary>
    [Fact]
    public async Task ACollectorThatRehashesItsAccumulatedRows_FailsTheRateCheck()
    {
        const int Quarter = StatementCollectionCensusTests.SmallBytes / 4;

        await StatementFilterWarmUp.EnsureAsync();
        await TimeBprAsync(Quarter);

        var reports = await AlternateAsync(
            bytes => TimeBprAsync(bytes, RehashEveryRowWritten), Quarter, Quarter * 4, 3);

        TestContext.Current.SendDiagnosticMessage("time with a quadratic collector: " + Describe("reports", reports.Baselines, reports.Bigs));
        Assert.NotNull(RateFailure("reports", reports.Baselines, reports.Bigs));
    }
}
