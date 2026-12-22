using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #9994: a compare's three store steps run at the same time (the two-window plan regression cost read and the two windows' fact passes),
/// each on its own thread because a DuckDB.NET read completes on the thread that calls it.
/// The cost read writes the keep only, under a lock. A window's plan regression collector waits for the cost read and starts no scan of its own
/// while it runs, so the archive is read once. The two windows' plan checks stay in order because they share the outcome cache and the fetch
/// allowance: the second window answers from what the first judged. Every store read takes the read lock for its own statement, on its own thread.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>What the two fact passes of one compare wait on.</summary>
    internal sealed class CompareOverlap(AnalysisContext first)
    {
        private readonly TaskCompletionSource _firstPlanCheck = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<(List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second)?> _failures =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The two-window cost read, or a finished task when the compare runs none.</summary>
        internal Task PairRead { get; set; } = Task.CompletedTask;

        /// <summary>Ends when the first window's plan regression collector has ended, or its pass has.</summary>
        internal Task FirstPlanCheck => _firstPlanCheck.Task;

        /// <summary>
        /// Ends when the two-window read has read the failures of both windows in one scan (#9994) or has decided it will not: null
        /// then, and each window's plan regression collector reads its own.
        /// </summary>
        internal Task<(List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second)?> Failures => _failures.Task;

        internal bool IsFirst(AnalysisContext context) => ReferenceEquals(context, first);

        internal void PlanCheckEnded(AnalysisContext context)
        {
            if (IsFirst(context)) _firstPlanCheck.TrySetResult();
        }

        internal void FailuresRead(List<PlanRegressionFailureRule.Failure> firstRows, List<PlanRegressionFailureRule.Failure> secondRows) =>
            _failures.TrySetResult((firstRows, secondRows));

        /// <summary>No merged read was made, so the windows read their own failures. Does nothing once the rows are in.</summary>
        internal void NoFailuresRead() => _failures.TrySetResult(null);
    }

    private readonly ConditionalWeakTable<AnalysisContext, CompareOverlap> _compareOverlaps = new();

    /// <summary>A test seam: runs after each collector of a pass ends, with the pass's context and the collector's name. Null in production.</summary>
    internal Action<AnalysisContext, string>? CollectorFinishedForTests { get; set; }

    /// <summary>A test seam: runs in the plan regression collector before its cost read, with no store lock held, so a test can fail one window's collector. Null in production.</summary>
    internal Action<AnalysisContext>? BeforePlanRegressionCostReadForTests { get; set; }

    /// <summary>A test seam: runs when a compare's second window is about to wait for the first window's plan check. Null in production.</summary>
    internal Action? SecondWindowWaitsForFirstPlanCheckForTests { get; set; }

    /// <summary>
    /// A test seam: runs in a compare's two-window cost read once both windows are resolved, before its first statement and with no store lock held,
    /// so a test can keep the read in flight. The store lock is process-wide, so a read inside it would hold every other reader behind a waiting
    /// writer. Null in production.
    /// </summary>
    internal Action? ComparePairReadInFlightForTests { get; set; }

    /// <summary>
    /// Both windows' facts of one compare, read at the same time, with the two-window cost read beside them when
    /// <paramref name="pairCostReads"/> is set. Each list is what <see cref="CollectFactsAsync"/> returns for that window. Every step runs to its
    /// end before this returns or throws. The exception thrown is the cost read's first, then the first window's, then the second's.
    /// </summary>
    internal async Task<(List<Fact> First, List<Fact> Second)> CollectFactsForBothAsync(AnalysisContext first, AnalysisContext second, bool pairCostReads)
    {
        /* The overlap exists before the read starts: the read hands the failures of both windows to it (#9994). */
        var overlap = new CompareOverlap(first);
        _compareOverlaps.Add(first, overlap);
        _compareOverlaps.Add(second, overlap);
        try
        {
            Task pairRead = overlap.PairRead = pairCostReads ? Task.Run(() => ReadPlanRegressionCostForBothAsync(first, second, overlap)) : Task.FromResult(false);
            if (!pairCostReads) overlap.NoFailuresRead();
            var firstPass = Task.Run(() => CollectFactsAsync(first));
            var secondPass = Task.Run(() => CollectFactsAsync(second));
            await SettleAsync(pairRead, firstPass, secondPass);
            await pairRead;
            return (await firstPass, await secondPass);
        }
        finally
        {
            _compareOverlaps.Remove(first);
            _compareOverlaps.Remove(second);
        }
    }

    /// <summary>Waits for every task to end and throws nothing. The caller awaits each task after it, in the order it wants their exceptions.</summary>
    private static async Task SettleAsync(params Task[] tasks)
    {
        var all = Task.WhenAll(tasks);
        await Task.WhenAny(all);
        _ = all.Exception;
    }

    /// <summary>
    /// The plan regression collector of a pass that runs it beside its other collectors: the facts and the failures it produced, in
    /// lists of its own, for the pass to put in place.
    /// </summary>
    private async Task<(List<Fact> Facts, List<CollectionFailure> Failures)> RunPlanRegressionBesideAsync(AnalysisContext context, CollectorPassTimer timer)
    {
        var failures = context.BufferCollectionFailuresForThisFlow();
        var facts = new List<Fact>();
        await timer.RunAsync(nameof(CollectPlanRegressionFactsAsync), () => CollectPlanRegressionFactsAsync(context, facts));
        CollectorFinishedForTests?.Invoke(context, nameof(CollectPlanRegressionFactsAsync));
        return (facts, failures);
    }

    /// <summary>
    /// The failures of <paramref name="context"/>'s window from the compare's one read of both windows (#9994), once it has finished.
    /// Null for a pass outside an overlapping compare, and when the read was not made or failed, in which case the window reads its own.
    /// No store lock is held here.
    /// </summary>
    private async Task<(List<PlanRegressionFailureRule.Failure> Rows, TimeSpan Waited)?> TakeCompareFailuresAsync(AnalysisContext context)
    {
        if (!_compareOverlaps.TryGetValue(context, out var overlap)) return null;

        var started = Stopwatch.GetTimestamp();
        if (await overlap.Failures.WaitAsync(context.CancellationToken) is not { } both) return null;
        return (overlap.IsFirst(context) ? both.First : both.Second, Stopwatch.GetElapsedTime(started));
    }

    /// <summary>
    /// Holds a compare window's plan regression collector until the two-window cost read has ended, and the second window's until the first
    /// window's plan check has ended. Returns at once for a pass outside an overlapping compare. No store lock is held here.
    /// The cost read reports every fault but the abandonment of the call's token (shared by both windows), so only the pass's own cancellation leaves this.
    /// </summary>
    private async Task WaitForCompareOverlapAsync(AnalysisContext context)
    {
        if (!_compareOverlaps.TryGetValue(context, out var overlap)) return;

        await overlap.PairRead.WaitAsync(context.CancellationToken);

        if (!overlap.IsFirst(context))
        {
            SecondWindowWaitsForFirstPlanCheckForTests?.Invoke();
            await overlap.FirstPlanCheck.WaitAsync(context.CancellationToken);
        }
    }
}
