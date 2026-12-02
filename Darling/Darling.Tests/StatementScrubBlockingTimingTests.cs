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
/// <para>The 1 MB and 4 MB cases alternate, base then big, <see cref="Pairs"/> times each, and the judgement is the
/// fastest big run's seconds per megabyte over the fastest base run's. A run slowed by something else on the host is the
/// slowest of its size, not the fastest, so a stall or a load that starts partway through moves neither minimum unless
/// it covers every run of one size. A judge or a collector that goes quadratic on a big buffer makes every 4 MB run about
/// four times as slow per megabyte as every 1 MB run, which the minimum cannot hide; the 2.5 limit sits between that and
/// the 1.0 of a linear one. The absolute ceiling is only a hang backstop, far above anything a loaded machine produces.</para>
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

    /// <summary>The fastest big run's seconds per megabyte over the larger of the fastest baseline run's and the floor.</summary>
    private static double Rate(IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs) =>
        bigs.Min(r => r.SecondsPerMegabyte) / Math.Max(baselines.Min(r => r.SecondsPerMegabyte), BaselineFloorSecondsPerMegabyte);

    /// <summary>The message for a buffer whose big runs are not linear against its baselines, or null.</summary>
    private static string? RateFailure(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        var rate = Rate(baselines, bigs);
        return rate <= RateGrowthLimit
            ? null
            : $"{label}: {bigs.Min(r => r.SecondsPerMegabyte):F3} s/MB at {bigs[0].Megabytes:F2} MB against {baselines.Min(r => r.SecondsPerMegabyte):F3} s/MB at {baselines[0].Megabytes:F2} MB, fastest of {baselines.Count} runs each, is not linear (x{rate:F2})";
    }

    private static double Median(IEnumerable<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return sorted[sorted.Count / 2];
    }

    private static string Describe(string label, IReadOnlyList<TimedRun> baselines, IReadOnlyList<TimedRun> bigs)
    {
        static string Rates(IEnumerable<TimedRun> runs) =>
            string.Join(", ", runs.Select(r => r.SecondsPerMegabyte.ToString("F3", System.Globalization.CultureInfo.InvariantCulture)));

        return $"{label}: x{Rate(baselines, bigs):F2} ({bigs[0].Megabytes:F2} MB runs {Rates(bigs)} s/MB; {baselines[0].Megabytes:F2} MB runs {Rates(baselines)} s/MB)";
    }

    /// <summary>
    /// A blocked-process ring buffer and a deadlock set of about 4 MB each are read, judged and written in time linear in
    /// their size: the fastest 4 MB run's seconds per megabyte stays within 2.5 times the fastest 1 MB run's. The median
    /// 4 MB run is held to a 60 second hang backstop last, so a stall long enough to trip it still leaves the rate verdict
    /// in the message.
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
    /// ones the real guard uses, at a quarter and a full megabyte so the quadratic term stays affordable; the check
    /// compares per-megabyte rates, so the sizes only have to be four apart. The term at a quarter megabyte is several
    /// times the linear cost there, which is what the check needs: with the quadratic term at <c>x</c> times the linear one
    /// at the baseline size, the rate ratio is (1 + 4x) / (1 + x), and 2.5 needs x of at least 1.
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
