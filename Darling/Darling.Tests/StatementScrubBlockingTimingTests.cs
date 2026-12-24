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
using System.Threading;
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
/// below a floor. It takes the fastest run of each size, so a burst that slows four of the five big runs and spares one
/// does not fail it: only a slowdown of every big run does, which a real superlinear cost is and a host's bursts are rarely.</item>
/// <item>The second-largest of the five pairs' ratios (each big run over the base run beside it, same floor) is more than
/// 2.0, so at least two pairs read as growth. A load that starts after the first base run and stays slows every later run
/// alike. The first base run is then the fastest, so the first rule alone reads the load as growth, but the two runs of
/// every pair after the step slow together and every ratio but the one straddling the step stays near 1. A loaded host
/// also spreads each run's time, so a pair after the step can read 1.6 from noise alone, and the veto sits at 2.0, over
/// that spread and under the 2.5 limit. The veto fails nothing by itself. It reads the second-largest ratio and not the
/// median, so bursts that hit base runs (three of five pull a median under the veto) cannot hide a real growth.</item>
/// </list>
/// <para>A judge or collector that goes quadratic on a big buffer makes every 4 MB run about four times as slow per
/// megabyte as the 1 MB run beside it, so the fastest big run and every pair's ratio are all about 4. The 2.5 limit sits
/// between that and the 1.0 of a linear one. The absolute ceiling is only a hang backstop, far above anything a loaded
/// machine produces. <see cref="TheVerdictRule_FailsACorrectProductNoMoreOftenThanTheFastestOfThreeRule_AndCatchesAGrowthNoLessOften"/>
/// holds the rule to a three-run rule (the fastest of three base runs over the fastest of three big runs, same limit and
/// floor) under a seeded model of bursts and load steps.</para>
///
/// <para><b>Reach.</b> The count arms see only the characters handed to the judge and the budget polls of the document
/// walk. Growth anywhere else (the XmlCore rewrite, the timed-out memo, the parse, the collector's own read and write) is
/// visible to this clock arm alone, and the clock arm cannot see 4x growth while the 1 MB rate is under 12.5 ms/MB (see
/// <see cref="BaselineFloorSecondsPerMegabyte"/>).</para>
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

    /// <summary>The second-largest pair ratio a failure needs to exceed. A load step leaves the pairs after it linear, so all
    /// their ratios read about 1 and at most the pair straddling the step reads higher, and a real growth reads about its
    /// own size in every pair. The per-run spread a loaded host adds can lift a pair after the step to about 1.6, so the
    /// veto is 2.0, over that and under the limit.</summary>
    private const double StepLoadVetoRatio = 2.0;

    /// <summary>
    /// A base run under this many seconds per megabyte is divided as this, because a 1 MB run under 20 ms is about one
    /// scheduler quantum and its ratio is timer noise. The floor is a limit of the clock arm: growth of 4x per megabyte
    /// reads 4c / max(c, floor) for a 1 MB rate of c, so a 1 MB rate under <see cref="FloorBlindSecondsPerMegabyte"/>
    /// (12.5 ms/MB) makes the clock arm unable to see quadratic growth. The count arms
    /// (<see cref="StatementCollectionCensusTests"/>) then carry only what they count, the characters handed to the judge
    /// and the budget polls of the walk; growth in the XmlCore rewrite, the memo, the parse or the collector's own read
    /// and write is visible to the clock arm alone. Every run of the guard reports the median 1 MB rate and whether the
    /// floor engaged.
    /// </summary>
    private const double BaselineFloorSecondsPerMegabyte = 0.02;

    /// <summary>The 1 MB rate under which a pure 4x growth per megabyte still passes: the limit times the floor over the size
    /// ratio of the big run to the base run.</summary>
    private const double FloorBlindSecondsPerMegabyte =
        RateGrowthLimit * BaselineFloorSecondsPerMegabyte / ((double)StatementCollectionCensusTests.BigBytes / StatementCollectionCensusTests.SmallBytes);

    /// <summary>A single run slower than this, or one that has not returned by then, is a hang, not a load: far above
    /// anything a loaded machine produces.</summary>
    private const double HangBackstopSeconds = 60;

    /// <summary>The size of a run whose session and not its time is under test.</summary>
    private const int Quarter = StatementCollectionCensusTests.SmallBytes / 4;

    /// <summary>One timed read and write of a buffer: the seconds it took, its size, its output, whether the context it read
    /// under started the product's own statement filter session, and the values the statement filter left unjudged
    /// (budget spent) and the matches that timed out in it (both 0 on a clean run).</summary>
    private sealed record TimedRun(
        double Seconds, double Megabytes, int Count, StatementScrubRecordingWriter Writer, bool DefaultSession = true,
        long Unjudged = 0, long TimedOut = 0)
    {
        public double SecondsPerMegabyte => Seconds / Megabytes;
    }

    /// <summary>Holds this process at High priority class for the life of the scope and restores the class after (#10412).
    /// The timing collection runs alone, so the only programs that compete with a timed run are others on the host. At the
    /// normal class a run of a few quanta is descheduled by whatever else is runnable, so its wall time is a draw from the
    /// host's queue and not a rate: a 4 MB run is hit more often than a 1 MB run, so the fastest 4 MB run reads as growth.
    /// At High the timed thread runs when it is ready, ahead of every normal-class process, so a run's time is its own
    /// work. The scope does nothing off Windows: the contention it answers is the Windows gate's, and on Linux a priority
    /// above normal is a negative nice that needs a privilege the runner lacks (setting it throws) and applies per thread,
    /// so it would not reach the timed work.</summary>
    private sealed class RaisedPriority : IDisposable
    {
        private readonly Process? _process;
        private readonly ProcessPriorityClass _before;

        public RaisedPriority()
        {
            if (!OperatingSystem.IsWindows())
            {
                return;
            }

            _process = Process.GetCurrentProcess();
            _before = _process.PriorityClass;
            _process.PriorityClass = ProcessPriorityClass.High;
        }

        public void Dispose()
        {
            if (_process is null)
            {
                return;
            }

            _process.PriorityClass = _before;
            _process.Dispose();
        }
    }

    /// <summary>The context a timed run reads under: the collectors' own, with no session factory, so each read starts the
    /// default session with its 15 second budget and the timed-out memo every session shares.</summary>
    private static CollectorContext ClockContext() => StatementCollectionCensusTests.BlockingContext();

    /// <summary>A measurement the context folded from its statement filter sessions, 0 when the cycle judged nothing.</summary>
    private static long Measured(CollectorContext context, string label) =>
        context.Measurements.Where(m => m.Label == label).Select(m => m.Value).FirstOrDefault();

    /// <summary>Times the collector's read and write of one blocked-process buffer of about <paramref name="bytes"/>. The
    /// input is built and the heap collected before the clock starts, so the previous run's garbage never lands on this
    /// one. A cancelled <paramref name="cancellation"/> stops the read and the write.</summary>
    private static async Task<TimedRun> TimeBprAsync(int bytes, CancellationToken cancellation)
    {
        var (reader, count, size) = StatementCollectionCensusTests.BprInput(bytes);
        var context = ClockContext();
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunBprAsync(context, reader, cancellation: cancellation);
        var seconds = watch.Elapsed.TotalSeconds;
        return new TimedRun(
            seconds, size / 1_000_000.0, count, writer, StatementCollectionCensusTests.StartsTheDefaultSession(context),
            Measured(context, CollectorContext.StatementScrubUnjudgedMeasurement), Measured(context, CollectorContext.StatementScrubTimeoutsMeasurement));
    }

    /// <summary>The deadlock-graph twin of <see cref="TimeBprAsync"/>.</summary>
    private static async Task<TimedRun> TimeDeadlocksAsync(int bytes, CancellationToken cancellation)
    {
        var (reader, count, size) = StatementCollectionCensusTests.GraphInput(bytes);
        var context = ClockContext();
        GC.Collect();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await StatementCollectionCensusTests.RunDeadlocksAsync(context, reader, cancellation: cancellation);
        var seconds = watch.Elapsed.TotalSeconds;
        return new TimedRun(
            seconds, size / 1_000_000.0, count, writer, StatementCollectionCensusTests.StartsTheDefaultSession(context),
            Measured(context, CollectorContext.StatementScrubUnjudgedMeasurement), Measured(context, CollectorContext.StatementScrubTimeoutsMeasurement));
    }

    /// <summary>The label of one run in a failure message.</summary>
    private static string RunLabel(int pair, double megabytes) => $"pair {pair + 1}: the {F(megabytes, "F2")} MB run";

    /// <summary>Fails at once for a run that took <paramref name="backstop"/> or longer, so a hang costs the one run
    /// and not every run after it.</summary>
    private static void AssertNotHung(TimedRun run, string label, TimeSpan backstop)
    {
        Assert.True(
            run.Seconds < backstop.TotalSeconds,
            $"{label} took {F(run.Seconds, "F2")} s, past the {F(backstop.TotalSeconds, "F0")} s hang backstop");
    }

    /// <summary>Awaits <paramref name="work"/> for no longer than <paramref name="backstop"/>. The delay is cancelled the
    /// moment the work ends, so no timer outlives its run. Work that has not ended by then is abandoned: <paramref name="abandon"/>
    /// is cancelled (the collectors' reads and writes stop at the next row) and the call fails with <paramref name="label"/>.
    /// Work that takes no token (the statement filter warm-up) keeps running on the thread pool until it ends on its own.
    /// <paramref name="delay"/> starts the delay (<see cref="Task.Delay(TimeSpan, CancellationToken)"/> by default), so a test can see its token.</summary>
    private static async Task WithinBackstopAsync(
        Task work, string label, TimeSpan backstop, CancellationTokenSource? abandon = null, Func<TimeSpan, CancellationToken, Task>? delay = null)
    {
        using var delayCancel = new CancellationTokenSource();
        var delayed = delay is null ? Task.Delay(backstop, delayCancel.Token) : delay(backstop, delayCancel.Token);
        var finished = await Task.WhenAny(work, delayed);
        if (!ReferenceEquals(finished, work))
        {
            abandon?.Cancel();
        }

        Assert.True(
            ReferenceEquals(finished, work),
            $"{label} did not return within the {F(backstop.TotalSeconds, "F1")} s hang backstop");
        delayCancel.Cancel();
        await work;
    }

    /// <summary>The statement filter warm-up every guard test starts from, held to the hang backstop like a run.</summary>
    private static Task WarmedUpAsync() =>
        WithinBackstopAsync(StatementFilterWarmUp.EnsureAsync(), "the statement filter warm-up", TimeSpan.FromSeconds(HangBackstopSeconds));

    /// <summary>Starts one run on the thread pool and waits for it no longer than <paramref name="backstop"/>: a run that
    /// never returns is cancelled and fails here instead of hanging the class, and one that returns late fails
    /// <see cref="AssertNotHung"/>. <paramref name="label"/> names the run in the failure.</summary>
    private static async Task<TimedRun> TimeWithinBackstopAsync(
        Func<int, CancellationToken, Task<TimedRun>> time, int bytes, string label, TimeSpan backstop)
    {
        using var abandon = new CancellationTokenSource();
        var run = Task.Run(() => time(bytes, abandon.Token));
        await WithinBackstopAsync(run, label, backstop, abandon);
        var result = await run;
        AssertNotHung(result, label, backstop);
        return result;
    }

    /// <summary>A run held to the hang backstop that no pair holds: a warm-up or a calibration run, named by <paramref name="what"/>.</summary>
    private static Task<TimedRun> LoneRunAsync(Func<int, CancellationToken, Task<TimedRun>> time, int bytes, string what) =>
        TimeWithinBackstopAsync(time, bytes, $"{what} ({F(bytes / 1_000_000.0, "F2")} MB run)", TimeSpan.FromSeconds(HangBackstopSeconds));

    private static Task<TimedRun> ReportsAsync(int bytes, CancellationToken cancellation) => TimeBprAsync(bytes, cancellation);

    private static Task<TimedRun> GraphsAsync(int bytes, CancellationToken cancellation) => TimeDeadlocksAsync(bytes, cancellation);

    /// <summary>Why the timed runs of <paramref name="label"/> are not the clean runs the rule compares, or null: a value left
    /// unjudged (the budget ran out) or a match that timed out makes a run cheaper than a clean one, and the rule keeps the
    /// fastest run of each size.</summary>
    private static string? UncleanRuns(string label, IEnumerable<TimedRun> runs)
    {
        var all = runs.ToList();
        var unjudged = all.Sum(r => r.Unjudged);
        var timedOut = all.Sum(r => r.TimedOut);
        return unjudged == 0 && timedOut == 0
            ? null
            : $"{label}: {unjudged} values were left unjudged and {timedOut} matches timed out over {all.Count} timed runs, so they are not the clean runs the rule compares";
    }

    /// <summary>Why the shared timed-out memo is not as the timed runs found it, or null: an entry one run added is a
    /// verdict a later run takes without running the match.</summary>
    private static string? GrownTimedOutMemo(int before, int after) =>
        after == before
            ? null
            : $"the shared timed-out memo held {before} entries before the timed runs and {after} after, so a later run took a verdict an earlier one paid for";

    /// <summary>Runs the small and the big case alternately, <paramref name="pairs"/> times each, holding each run to the
    /// hang backstop (<paramref name="backstop"/>, 60 s by default) as it ends or fails to, and checking every run's output
    /// for the canary at the end.</summary>
    private static async Task<(List<TimedRun> Baselines, List<TimedRun> Bigs)> AlternateAsync(
        Func<int, CancellationToken, Task<TimedRun>> time, int small, int big, int pairs, TimeSpan? backstop = null)
    {
        var limit = backstop ?? TimeSpan.FromSeconds(HangBackstopSeconds);
        var baselines = new List<TimedRun>();
        var bigs = new List<TimedRun>();
        for (var pair = 0; pair < pairs; pair++)
        {
            baselines.Add(await TimeWithinBackstopAsync(time, small, RunLabel(pair, small / 1_000_000.0), limit));
            bigs.Add(await TimeWithinBackstopAsync(time, big, RunLabel(pair, big / 1_000_000.0), limit));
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

    /// <summary>The second-largest of the pairs' ratios: the veto of a load step reads it, so one pair that straddles a
    /// step cannot fail a run and two pairs that read as growth can.</summary>
    private static double SecondLargestPairRatio(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var sorted = PairRatios(baselines, bigs).OrderBy(r => r).ToList();
        return sorted[^2];
    }

    /// <summary>The fastest big run's seconds per megabyte over the fastest base run's, the base never counted below the
    /// floor. A busy host only adds time, so the fastest run of a size is the one it touched least.</summary>
    private static double FastestRate(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        bigs.Min(r => r.SecondsPerMegabyte) / Math.Max(baselines.Min(r => r.SecondsPerMegabyte), BaselineFloorSecondsPerMegabyte);

    /// <summary>The verdict rule: the fastest big run is over the limit against the fastest base run, and the
    /// second-largest pair ratio is over the veto of a load step.</summary>
    private static bool GrowsFasterThanLinear(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        FastestRate(baselines, bigs) > RateGrowthLimit && SecondLargestPairRatio(baselines, bigs) > StepLoadVetoRatio;

    private static string F(double value, string format) => value.ToString(format, CultureInfo.InvariantCulture);

    private static string Join(IEnumerable<double> values, string format) => string.Join(", ", values.Select(v => F(v, format)));

    /// <summary>The message for a buffer whose big runs are not linear against their base runs, or null.</summary>
    private static string? RateFailure(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        return GrowsFasterThanLinear(baselines, bigs)
            ? $"{label}: the fastest {F(bigs[0].Megabytes, "F2")} MB run is x{F(FastestRate(baselines, bigs), "F2")} the fastest {F(baselines[0].Megabytes, "F2")} MB run against the limit of x{F(RateGrowthLimit, "F2")}, "
              + $"and the second-largest of {bigs.Count} pair ratios is x{F(SecondLargestPairRatio(baselines, bigs), "F2")}, over the x{F(StepLoadVetoRatio, "F2")} a load step stays under "
              + $"(ratios {Join(PairRatios(baselines, bigs), "F2")}: {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB, {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB), so the work is not linear"
            : null;
    }

    /// <summary>The pairs whose base run was under the floor, so that the floor and not the run was the divisor.</summary>
    private static int PairsOnTheFloor(IReadOnlyList<TimedRun> baselines) =>
        baselines.Count(r => r.SecondsPerMegabyte < BaselineFloorSecondsPerMegabyte);

    /// <summary>The line every run reports: the fastest-over-fastest rate (the figure the limit judges), the median and the
    /// second-largest pair ratio (the second is the veto), every run's rate, and the median base rate with whether the
    /// floor engaged, which says whether this run's clock arm could see 4x growth at all (see
    /// <see cref="BaselineFloorSecondsPerMegabyte"/>).</summary>
    private static string Describe(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var medianBase = Median(baselines.Select(r => r.SecondsPerMegabyte));
        var blind = medianBase < FloorBlindSecondsPerMegabyte
            ? $", under the {F(FloorBlindSecondsPerMegabyte, "F4")} s/MB below which this arm cannot see 4x growth, so only the count arms (judged characters and walk polls) see growth in this run"
            : ", over it, so this arm sees 4x growth";
        return $"{label}: x{F(FastestRate(baselines, bigs), "F2")} (fastest big run over fastest base run; median pair ratio x{F(MedianPairRatio(baselines, bigs), "F2")}; second-largest pair ratio x{F(SecondLargestPairRatio(baselines, bigs), "F2")}; pair ratios {Join(PairRatios(baselines, bigs), "F2")}; {F(bigs[0].Megabytes, "F2")} MB runs {Join(bigs.Select(r => r.SecondsPerMegabyte), "F3")} s/MB; {F(baselines[0].Megabytes, "F2")} MB runs {Join(baselines.Select(r => r.SecondsPerMegabyte), "F3")} s/MB); "
            + $"median {F(baselines[0].Megabytes, "F2")} MB rate {F(medianBase, "F4")} s/MB, floor {F(BaselineFloorSecondsPerMegabyte, "F3")} s/MB engaged in {PairsOnTheFloor(baselines)} of {baselines.Count} pairs{blind}";
    }

    /// <summary>
    /// A blocking ring buffer and a deadlock set of about 4 MB each are read, judged and written in time linear in their
    /// size: the fastest 4 MB run's seconds per megabyte stays within 2.5 times the fastest 1 MB run's, unless the
    /// second-largest of the five pairs' ratios shows a load step and not growth. Each run is held to the 60 second hang
    /// backstop as it ends, so a hang costs one run and not all ten. Every run reports the median 1 MB rate and whether the
    /// floor engaged, which says whether this run's clock arm had full power. The rule keeps the fastest run of each size,
    /// and a run that left a value unjudged, timed a match out or grew the shared timed-out memo is cheaper than a clean
    /// one, so the timed runs must have done none of those.
    /// </summary>
    [Fact]
    public async Task ABlockingRingBufferOfAboutFourMegabytes_IsReadJudgedAndWrittenInTimeLinearInItsSize()
    {
        using var priority = new RaisedPriority();
        await WarmedUpAsync();
        await LoneRunAsync(ReportsAsync, StatementCollectionCensusTests.SmallBytes, "the reports warm-up");
        await LoneRunAsync(GraphsAsync, StatementCollectionCensusTests.SmallBytes, "the graphs warm-up");
        var memoBefore = SensitiveStatements.TimedOutMemo.Shared.Count;

        var reports = await AlternateAsync(
            ReportsAsync, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);
        var graphs = await AlternateAsync(
            GraphsAsync, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);
        var memoAfter = SensitiveStatements.TimedOutMemo.Shared.Count;

        TestContext.Current.SendDiagnosticMessage(
            "time: " + Describe("reports", reports.Baselines, reports.Bigs) + "; " + Describe("graphs", graphs.Baselines, graphs.Bigs)
            + $"; unjudged {reports.Baselines.Concat(reports.Bigs).Concat(graphs.Baselines).Concat(graphs.Bigs).Sum(r => r.Unjudged)}"
            + $", timed out {reports.Baselines.Concat(reports.Bigs).Concat(graphs.Baselines).Concat(graphs.Bigs).Sum(r => r.TimedOut)}"
            + $", shared timed-out memo {memoBefore} before and {memoAfter} after the timed runs");

        var failures = new List<string>();
        foreach (var message in new[]
        {
            RateFailure("reports", reports.Baselines, reports.Bigs),
            RateFailure("graphs", graphs.Baselines, graphs.Bigs),
            UncleanRuns("reports", reports.Baselines.Concat(reports.Bigs)),
            UncleanRuns("graphs", graphs.Baselines.Concat(graphs.Bigs)),
            GrownTimedOutMemo(memoBefore, memoAfter),
        })
        {
            if (message is not null)
            {
                failures.Add(message);
            }
        }

        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    /// <summary>A run that left a value unjudged or timed a match out is not a clean run, and a shared memo that grew is
    /// named: the rule keeps the fastest run, and those runs are cheaper than clean ones.</summary>
    [Fact]
    public void ARunThatLeftAValueUnjudgedOrTimedAMatchOut_IsNotACleanRun()
    {
        Assert.Null(UncleanRuns("reports", Runs(1, 0.1, 0.1)));
        Assert.Contains("1 values were left unjudged and 0 matches timed out over 2 timed runs", UncleanRuns("reports", new[] { Synthetic(0.1, 1) with { Unjudged = 1 }, Synthetic(0.1, 1) })!, StringComparison.Ordinal);
        Assert.Contains("0 values were left unjudged and 2 matches timed out over 2 timed runs", UncleanRuns("graphs", new[] { Synthetic(0.1, 1), Synthetic(0.1, 1) with { TimedOut = 2 } })!, StringComparison.Ordinal);

        Assert.Null(GrownTimedOutMemo(3, 3));
        Assert.Contains("held 3 entries before the timed runs and 4 after", GrownTimedOutMemo(3, 4)!, StringComparison.Ordinal);
    }

    /// <summary>The clock arm runs the statement filter the way the collectors do: the product's own session, with its
    /// 15 second budget and the timed-out memo every session shares. The count arm keeps its own one-hour session and
    /// private memo so its counts depend on the input alone. The test starts a session the way a collector does, from the
    /// contexts the runs used, and reads the memo that session holds.</summary>
    [Fact]
    public async Task TheClockArmRunsTheDefaultSession_AndTheCountArmItsOwn()
    {
        await WarmedUpAsync();

        var reports = await LoneRunAsync(ReportsAsync, Quarter, "the reports run");
        var graphs = await LoneRunAsync(GraphsAsync, Quarter, "the graphs run");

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
    /// veto (the second-largest pair ratio) vetoes the fastest-over-fastest figure that the clean first base run inflates.</summary>
    [Fact]
    public void ALoadThatStartsAfterTheFirstBaselineAndStays_DoesNotFailTheRateCheck()
    {
        var baselines = Runs(1, 0.100, 0.300, 0.300, 0.300, 0.300);
        var bigs = Runs(4, 0.300, 0.300, 0.300, 0.300, 0.300);

        Assert.Equal(new[] { 3.0, 1.0, 1.0, 1.0, 1.0 }, PairRatios(baselines, bigs).Select(r => Math.Round(r, 9)));
        Assert.Equal(1.0, SecondLargestPairRatio(baselines, bigs), 9);
        Assert.Null(RateFailure("reports", baselines, bigs));

        // The fastest big run over the fastest base run reads x3.00 for the same runs: without the veto it would call this load a regression.
        Assert.True(FastestRate(baselines, bigs) > RateGrowthLimit);
    }

    /// <summary>A load step on a contended host that also spreads every loaded run: the clean first base run makes the
    /// fastest big run x3.43 of the fastest base run, and the per-run spread lifts a pair after the step to 1.61, so the
    /// second-largest pair ratio reads 1.61. A correct product, so the check passes it.</summary>
    [Fact]
    public void ALoadStepWhoseLoadedRunsSpreadLiftsAPairTo1Point61_DoesNotFailTheRateCheck()
    {
        var baselines = Runs(1, 0.030, 0.1106, 0.135, 0.081, 0.195);
        var bigs = Runs(4, 3.98 * 0.030, 0.93 * 0.1106, 1.61 * 0.135, 1.40 * 0.081, 0.64 * 0.195);

        Assert.Equal(new[] { 3.98, 0.93, 1.61, 1.40, 0.64 }, PairRatios(baselines, bigs).Select(r => Math.Round(r, 2)));
        Assert.Equal(3.43, Math.Round(FastestRate(baselines, bigs), 2), 9);
        Assert.Equal(1.61, Math.Round(SecondLargestPairRatio(baselines, bigs), 2), 9);
        Assert.True(FastestRate(baselines, bigs) > RateGrowthLimit);
        Assert.Null(RateFailure("reports", baselines, bigs));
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

        Assert.Equal(4.0, SecondLargestPairRatio(baselines, bigs), 9);
        Assert.Equal(4.0, FastestRate(baselines, bigs), 9);
        Assert.NotNull(RateFailure("reports", baselines, bigs));
    }

    /// <summary>The veto is the second-largest pair ratio against 2.0: with the fastest big run at x3.0 of the fastest base
    /// run, a second-largest of 1.9 is a load step and one of 2.1 is growth. The pair that straddles a step may read high
    /// alone, but two pairs that read as growth fail the run even when three base runs a burst hit pull the median to 1.</summary>
    [Fact]
    public void TheVetoReadsTheSecondLargestPairRatioAgainstTwo()
    {
        var baselines = Runs(1, 0.1, 0.2, 0.2, 0.2, 0.2);

        var step = Runs(4, 0.30, 0.38, 0.38, 0.38, 0.38);
        Assert.True(FastestRate(baselines, step) > RateGrowthLimit);
        Assert.Equal(1.9, SecondLargestPairRatio(baselines, step), 9);
        Assert.Null(RateFailure("reports", baselines, step));

        var growth = Runs(4, 0.30, 0.42, 0.42, 0.42, 0.42);
        Assert.True(FastestRate(baselines, growth) > RateGrowthLimit);
        Assert.Equal(2.1, SecondLargestPairRatio(baselines, growth), 9);
        Assert.NotNull(RateFailure("reports", baselines, growth));

        // A quadratic whose three later base runs a burst slowed to its own 4 MB rate: ratios 4, 4, 1, 1, 1, so the median reads 1.0.
        var burstBases = Runs(1, 0.1, 0.1, 0.4, 0.4, 0.4);
        var quadratic = Runs(4, 0.4, 0.4, 0.4, 0.4, 0.4);
        Assert.Equal(1.0, MedianPairRatio(burstBases, quadratic), 9);
        Assert.Equal(4.0, SecondLargestPairRatio(burstBases, quadratic), 9);
        Assert.NotNull(RateFailure("reports", burstBases, quadratic));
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
        Task<TimedRun> Time(int bytes, CancellationToken cancellation)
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

    /// <summary>The backstop of the test below: 2 s or more, so a thread pool that starts a run late (the first call here
    /// takes <see cref="SlowFirstCall"/>) is not mistaken for a run that never returns.</summary>
    private static readonly TimeSpan NeverReturnsBackstop = TimeSpan.FromSeconds(3);

    /// <summary>How long the first call of the test below takes to return: several times the 200 ms a backstop shorter than 2 s
    /// would allow, well inside <see cref="NeverReturnsBackstop"/>.</summary>
    private static readonly TimeSpan SlowFirstCall = TimeSpan.FromSeconds(1);

    /// <summary>A run that never returns fails the alternation at the backstop, is handed a cancelled token, and the runs
    /// after it never start. A run that is only slow (the first call, which returns after <see cref="SlowFirstCall"/>) does
    /// not fail it. The test bounds its own wait, so a rule that waits for the run forever fails it instead of hanging the class.</summary>
    [Fact]
    public async Task ARunThatNeverReturns_FailsTheAlternationAtTheBackstop_AndASlowOneDoesNot()
    {
        var calls = 0;
        var neverReturnedToken = CancellationToken.None;
        async Task<TimedRun> Time(int bytes, CancellationToken cancellation)
        {
            calls++;
            if (calls == 1)
            {
                await Task.Delay(SlowFirstCall, CancellationToken.None);
            }

            if (calls == 2)
            {
                neverReturnedToken = cancellation;
                return await new TaskCompletionSource<TimedRun>().Task;
            }

            return Synthetic(0.01, bytes / 1_000_000.0);
        }

        var alternation = AlternateAsync(
            Time, StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs, NeverReturnsBackstop);
        var finished = await Task.WhenAny(alternation, Task.Delay(TimeSpan.FromSeconds(20)));

        Assert.True(ReferenceEquals(finished, alternation), "the alternation was still waiting for a run that never returns after 20 s");
        var failure = await Assert.ThrowsAnyAsync<Xunit.Sdk.XunitException>(() => alternation);
        Assert.Equal(2, calls);
        Assert.Contains("pair 1", failure.Message, StringComparison.Ordinal);
        Assert.Contains("4.00 MB run did not return within the 3.0 s hang backstop", failure.Message, StringComparison.Ordinal);
        Assert.True(neverReturnedToken.IsCancellationRequested, "the run that never returned was not cancelled");
    }

    /// <summary>The delay that bounds a run is cancelled the moment the run ends, so no timer outlives its run: a run that
    /// has already ended leaves a delay whose token is cancelled.</summary>
    [Fact]
    public async Task TheBackstopDelayIsCancelledTheMomentItsRunEnds()
    {
        var delayToken = CancellationToken.None;
        Task Delay(TimeSpan span, CancellationToken token)
        {
            delayToken = token;
            return Task.Delay(span, token);
        }

        await WithinBackstopAsync(Task.CompletedTask, "an instant run", TimeSpan.FromMinutes(5), delay: Delay);

        Assert.True(delayToken.CanBeCanceled, "the backstop did not start its delay with a token");
        Assert.True(delayToken.IsCancellationRequested, "the backstop's delay was still live after its run ended");
    }

    // ---- the verdict rule against a three-run rule: a seeded model, no clock -------------------------------------

    /// <summary>
    /// A seeded model of what a host does to the runs, over synthetic <c>TimedRun</c>s and no clock. A correct product has
    /// a true rate of 0.1 s/MB at both sizes (over the floor, so the floor never engages and the model judges the rule);
    /// a regressed one has a 4 MB rate that many times the 1 MB rate. Each run is that rate times a lognormal noise plus an
    /// exponential jitter (the host only ever adds time). Four things are modeled: a burst that slows each big run with
    /// probability p by a factor of 3 to 6 and spares the base runs (the big runs are four times longer, so they are the
    /// ones a burst finds); the same burst on every run, base and big alike; a load step that starts at a random moment and
    /// stays, slowing every run after it, and one that starts after the first run on a host that spreads every loaded run
    /// by 20% or 30%; and no host interference at all, for the rate at which a true growth is caught.
    /// The same model is run for a three-run rule (three 1 MB runs, then three 4 MB runs, the fastest of each side over
    /// the 2.5 limit and 0.02 s/MB floor, as literals so the verdict rule's constants cannot move them) and for the median
    /// of five pair ratios over the same limit, on separate seeded streams.
    /// </summary>
    private static class BurstModel
    {
        public const int Trials = 20_000;

        /// <summary>The limit and floor of the three-run rule, held as literals: they are the bar the verdict rule is held to.</summary>
        private const double ThreeRunLimit = 2.5;

        private const double ThreeRunFloor = 0.02;

        private const double TrueBaseRate = 0.100;

        private const double BurstFactorLow = 3;

        private const double BurstFactorHigh = 6;

        private static readonly StatementScrubRecordingWriter NoOutput = new();

        public sealed record Noise(string Name, double Sigma, double JitterSeconds);

        /// <summary>One scenario: the share of trials each rule fails. <paramref name="FalseFail"/> says the product is
        /// correct, so lower is better; otherwise the rate is a detection and higher is better. A row with a
        /// <paramref name="RuleCeiling"/> also holds the verdict rule under that share, whatever the three-run rule reads.</summary>
        public sealed record Row(string Scenario, bool FalseFail, double ThreeRun, double MedianOfFive, double Rule, double? RuleCeiling = null);

        /// <summary>A load of <paramref name="Factor"/> that starts the moment the first run ends and stays, on a host that
        /// spreads every loaded run by a lognormal noise of <paramref name="Sigma"/> (the first run keeps the host's own noise).</summary>
        public sealed record NoisyStep(double Factor, double Sigma);

        /// <summary>The share of trials the verdict rule may fail a correct product in under a load step whose loaded runs
        /// spread by 20% or 30%: a veto of 2.0 keeps every such row under it, and a veto of 1.5 does not (the x5 step with
        /// a 30% spread fails nearly half its trials at 1.5).</summary>
        public const double NoisyStepFalseFailCeiling = 0.25;

        public static readonly Noise[] Levels =
        {
            new("quiet host (2% noise, 1 ms jitter)", 0.02, 0.001),
            new("noisy host (5% noise, 4 ms jitter)", 0.05, 0.004),
        };

        private static double Gauss(Random rng) =>
            Math.Sqrt(-2.0 * Math.Log(1.0 - rng.NextDouble())) * Math.Cos(2.0 * Math.PI * rng.NextDouble());

        private static double Exponential(Random rng, double mean) => -mean * Math.Log(1.0 - rng.NextDouble());

        /// <summary>The runs of one trial, in the order they are timed: three base then three big for the three-run rule, five
        /// alternating pairs for the verdict rule. A burst hits every run when <paramref name="burstsHitBases"/>, else only
        /// the big ones. A <paramref name="noisyStep"/> loads and spreads every run after the first.</summary>
        private static (List<TimedRun> Bases, List<TimedRun> Bigs) Generate(
            Random rng, Noise noise, double growth, double burstProbability, bool burstsHitBases, double? stepFactor, bool threeRunOrder,
            NoisyStep? noisyStep)
        {
            var sizes = threeRunOrder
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
                var loadedAfterTheFirstRun = noisyStep is not null && bases.Count + bigs.Count > 0;
                var sigma = loadedAfterTheFirstRun ? noisyStep!.Sigma : noise.Sigma;
                var seconds = (TrueBaseRate * (big ? growth : 1) * mb * Math.Exp(sigma * Gauss(rng)))
                    + Exponential(rng, noise.JitterSeconds);
                if (loadedAfterTheFirstRun)
                {
                    seconds *= noisyStep!.Factor;
                }

                if ((big || burstsHitBases) && rng.NextDouble() < burstProbability)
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

        /// <summary>The three-run rule: the fastest of three 4 MB runs over the fastest of three 1 MB runs, over the limit.</summary>
        private static bool ThreeRunRuleFails(IReadOnlyList<TimedRun> bases, IReadOnlyList<TimedRun> bigs) =>
            bigs.Min(r => r.SecondsPerMegabyte) / Math.Max(bases.Min(r => r.SecondsPerMegabyte), ThreeRunFloor) > ThreeRunLimit;

        /// <summary>The median of the five pair ratios over the limit, with no veto.</summary>
        private static bool MedianOfFiveFails(IReadOnlyList<TimedRun> bases, IReadOnlyList<TimedRun> bigs) =>
            Median(bigs.Select((big, i) => big.SecondsPerMegabyte / Math.Max(bases[i].SecondsPerMegabyte, ThreeRunFloor))) > ThreeRunLimit;

        private static Row Cell(
            string scenario, bool falseFail, double growth, double burst, bool burstsHitBases, double? stepFactor, Noise noise, int seed,
            NoisyStep? noisyStep = null, double? ruleCeiling = null)
        {
            var ruleRng = new Random(seed);
            var threeRunRng = new Random(seed + 7919);
            var threeRun = 0;
            var medianOfFive = 0;
            var rule = 0;
            for (var trial = 0; trial < Trials; trial++)
            {
                var (bases, bigs) = Generate(ruleRng, noise, growth, burst, burstsHitBases, stepFactor, threeRunOrder: false, noisyStep);
                if (MedianOfFiveFails(bases, bigs))
                {
                    medianOfFive++;
                }

                if (GrowsFasterThanLinear(bases, bigs))
                {
                    rule++;
                }

                var (threeBases, threeBigs) = Generate(threeRunRng, noise, growth, burst, burstsHitBases, stepFactor, threeRunOrder: true, noisyStep);
                if (ThreeRunRuleFails(threeBases, threeBigs))
                {
                    threeRun++;
                }
            }

            return new Row(scenario, falseFail, threeRun / (double)Trials, medianOfFive / (double)Trials, rule / (double)Trials, ruleCeiling);
        }

        public static List<Row> Rows(Noise noise, int seedBase)
        {
            var rows = new List<Row>();
            var seed = seedBase;
            foreach (var p in new[] { 0.1, 0.2, 0.3 })
            {
                rows.Add(Cell($"false-fail, correct product, a burst slows each big run with probability {F(p, "F1")}", true, 1.0, p, false, null, noise, seed++));
            }

            foreach (var factor in new[] { 3.0, 5.0 })
            {
                rows.Add(Cell($"false-fail, correct product, a x{F(factor, "F0")} load starts at a random moment and stays", true, 1.0, 0.0, false, factor, noise, seed++));
            }

            foreach (var growth in new[] { 2.6, 3.0, 4.0 })
            {
                rows.Add(Cell($"detection, true growth x{F(growth, "F1")}, no interference", false, growth, 0.0, false, null, noise, seed++));
            }

            foreach (var growth in new[] { 4.0, 3.0 })
            {
                foreach (var p in new[] { 0.1, 0.3 })
                {
                    rows.Add(Cell(
                        $"detection, true growth x{F(growth, "F1")}, a burst slows every run, base and big, with probability {F(p, "F1")}", false, growth, p, true, null, noise, seed++));
                }
            }

            foreach (var factor in new[] { 3.5, 5.0 })
            {
                foreach (var sigma in new[] { 0.2, 0.3 })
                {
                    rows.Add(Cell(
                        $"false-fail, correct product, a x{F(factor, "F1")} load starts after the first run and stays, every loaded run spread by {F(sigma * 100, "F0")}% noise",
                        true, 1.0, 0.0, false, null, noise, seed++, new NoisyStep(factor, sigma), NoisyStepFalseFailCeiling));
                }
            }

            return rows;
        }
    }

    /// <summary>
    /// The verdict rule is held to both bars of a three-run rule under the seeded model: a correct product fails no more
    /// often than under the fastest-of-three rule at every burst probability and load step, and a true growth is caught no
    /// less often at every growth, including growth whose runs a burst hit, base runs and big runs alike. Under a load step
    /// whose loaded runs spread by 20% or 30%, the verdict rule also fails a correct product in no more than
    /// <see cref="BurstModel.NoisyStepFalseFailCeiling"/> of trials. The median of five
    /// pair ratios (no veto) is in the table too, and the test requires that the model sees its exposure to bursts and the
    /// three-run rule's to a load step, so a model that cannot tell the rules apart fails here. The table goes to the
    /// run's diagnostics.
    /// </summary>
    [Fact]
    public void TheVerdictRule_FailsACorrectProductNoMoreOftenThanTheFastestOfThreeRule_AndCatchesAGrowthNoLessOften()
    {
        var violations = new List<string>();
        var seedBase = 10_000;
        foreach (var noise in BurstModel.Levels)
        {
            TestContext.Current.SendDiagnosticMessage(
                $"model: {noise.Name}, {BurstModel.Trials} trials per row: share of trials that FAIL | fastest of 3 over fastest of 3 | median of five pair ratios | the verdict rule");
            foreach (var row in BurstModel.Rows(noise, seedBase))
            {
                TestContext.Current.SendDiagnosticMessage(
                    $"model: {noise.Name}: {row.Scenario}: three-run {F(row.ThreeRun, "F4")} | median of five {F(row.MedianOfFive, "F4")} | verdict rule {F(row.Rule, "F4")}");

                var met = row.FalseFail ? row.Rule <= row.ThreeRun : row.Rule >= row.ThreeRun;
                if (!met)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the verdict rule {F(row.Rule, "F4")} against the three-run rule {F(row.ThreeRun, "F4")}");
                }

                if (row.RuleCeiling is { } ceiling && row.Rule > ceiling)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the verdict rule fails a correct product in {F(row.Rule, "F4")} of trials, over the ceiling of {F(ceiling, "F2")}");
                }

                if (row.FalseFail && row.Scenario.Contains("burst", StringComparison.Ordinal) && row.MedianOfFive <= row.ThreeRun)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the model does not see the median of five's exposure to bursts ({F(row.MedianOfFive, "F4")} against {F(row.ThreeRun, "F4")})");
                }

                if (row.FalseFail && row.Scenario.Contains("load", StringComparison.Ordinal) && row.ThreeRun < 0.10)
                {
                    violations.Add($"{noise.Name}: {row.Scenario}: the model does not see the three-run rule fail a load step ({F(row.ThreeRun, "F4")})");
                }
            }

            seedBase += 100;
        }

        Assert.True(violations.Count == 0, string.Join(" | ", violations));
    }

    // ---- the check over the guard's sizes, with the seconds set by the test ---------------------------------------

    /// <summary>What one row costs the linear collector below, in seconds: its base rate is over the floor.</summary>
    private const double SecondsPerRow = 0.0002;

    /// <summary>The guard's alternation over runs of the guard's own sizes and row counts. Each run's seconds come from
    /// <paramref name="seconds"/> (the run's number from 0, its rows, the base run's rows) and not from a clock, so the
    /// verdict does not depend on the host (#13104).</summary>
    private static Task<(List<TimedRun> Baselines, List<TimedRun> Bigs)> AlternateSetRunsAsync(Func<int, int, int, double> seconds)
    {
        var (_, smallRows, smallSize) = StatementCollectionCensusTests.BprInput(StatementCollectionCensusTests.SmallBytes);
        var (_, bigRows, bigSize) = StatementCollectionCensusTests.BprInput(StatementCollectionCensusTests.BigBytes);
        var number = 0;
        return AlternateAsync(
            (bytes, _) =>
            {
                var (rows, size) = bytes == StatementCollectionCensusTests.SmallBytes ? (smallRows, smallSize) : (bigRows, bigSize);
                return Task.FromResult(new TimedRun(seconds(number++, rows, smallRows), size / 1_000_000.0, rows, new StatementScrubRecordingWriter()));
            },
            StatementCollectionCensusTests.SmallBytes, StatementCollectionCensusTests.BigBytes, Pairs);
    }

    /// <summary>A collector that does work over every earlier row for each new one fails the check, and one whose work
    /// follows its rows passes. The quadratic part is twice the linear part at the base size, so a pair reads
    /// (1 + 4 * 2) / (1 + 2), about 3.</summary>
    [Fact]
    public async Task ACollectorWhoseWorkGrowsWithTheSquareOfItsRows_FailsTheRateCheck_AndALinearOnePasses()
    {
        var linear = await AlternateSetRunsAsync((_, rows, _) => SecondsPerRow * rows);
        var quadratic = await AlternateSetRunsAsync((_, rows, baseRows) => SecondsPerRow * rows * (1 + (2.0 * rows / baseRows)));

        Assert.Equal(0, PairsOnTheFloor(linear.Baselines));
        Assert.Null(RateFailure("reports", linear.Baselines, linear.Bigs));
        Assert.NotNull(RateFailure("reports", quadratic.Baselines, quadratic.Bigs));
    }

    /// <summary>A linear collector passes under a load that makes every run after the first base run eleven times as slow:
    /// the first pair alone reads as growth, and the veto keeps the check green.</summary>
    [Fact]
    public async Task ALinearCollectorUnderALoadThatStartsAfterTheFirstBaseline_PassesTheRateCheck()
    {
        var loaded = await AlternateSetRunsAsync((number, rows, _) => SecondsPerRow * rows * (number == 0 ? 1 : 11));

        Assert.True(FastestRate(loaded.Baselines, loaded.Bigs) > RateGrowthLimit, "the load is too small to need the veto");
        Assert.Null(RateFailure("reports", loaded.Baselines, loaded.Bigs));
    }
}
