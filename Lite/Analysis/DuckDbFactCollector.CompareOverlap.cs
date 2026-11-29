using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #9994: a compare's three store steps run at the same time: the two-window plan regression cost read and the two windows' fact
/// passes. Run one after another, a first call waits for the sum of them. A DuckDB.NET read completes on the thread that calls it,
/// so each step gets a thread of its own.
///
/// <para>What the steps share, and how each is kept right. The two fact passes have a context and a fact list each. The cost read
/// writes the keep only, which locks. The plan regression collector of a window waits for the cost read and starts no scan of
/// its own while it runs, so the archive is still read once. The two windows' plan checks stay in order, the first window's
/// before the second's, because they share the outcome cache and the call's fetch allowance: the second window answers from
/// what the first judged, and run together they would fetch one plan twice and leave a pair the allowance no longer reaches.
/// Every store read still takes the read lock for its own statement and lets it go, on the thread that took it.</para>
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>What the two fact passes of one compare wait on.</summary>
    private sealed class CompareOverlap(AnalysisContext first, Task pairRead)
    {
        private readonly TaskCompletionSource _firstPlanCheck = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The two-window cost read, or a finished task when the compare runs none.</summary>
        internal Task PairRead { get; } = pairRead;

        /// <summary>Ends when the first window's plan regression collector has ended, or its pass has.</summary>
        internal Task FirstPlanCheck => _firstPlanCheck.Task;

        internal bool IsFirst(AnalysisContext context) => ReferenceEquals(context, first);

        internal void PlanCheckEnded(AnalysisContext context)
        {
            if (IsFirst(context)) _firstPlanCheck.TrySetResult();
        }
    }

    private readonly ConditionalWeakTable<AnalysisContext, CompareOverlap> _compareOverlaps = new();

    /// <summary>A test seam: runs after each collector of a pass ends, with the pass's context and the collector's name. Null in production.</summary>
    internal Action<AnalysisContext, string>? CollectorFinishedForTests { get; set; }

    /// <summary>A test seam: runs in the plan regression collector before its cost read, with no store lock held, so a test can fail one window's collector. Null in production.</summary>
    internal Action<AnalysisContext>? BeforePlanRegressionCostReadForTests { get; set; }

    /// <summary>A test seam: runs when a compare's second window is about to wait for the first window's plan check. Null in production.</summary>
    internal Action? SecondWindowWaitsForFirstPlanCheckForTests { get; set; }

    /// <summary>
    /// A test seam: runs in a compare's two-window cost read once it has resolved both windows, before its first statement and with no store lock
    /// held, so a test can keep the read in flight while the windows' other collectors run. The store lock is one for the whole process, so a read
    /// held inside it would hold every other reader in the process behind any writer that arrives meanwhile. Null in production.
    /// </summary>
    internal Action? ComparePairReadInFlightForTests { get; set; }

    /// <summary>
    /// Both windows' facts of one compare, read at the same time, with the two-window cost read beside them when
    /// <paramref name="pairCostReads"/> is set. Each list is the list <see cref="CollectFactsAsync"/> returns for that window. Every
    /// step runs to its end before this returns or throws, and a call that throws throws what the steps run in order would have:
    /// the cost read's exception first, then the first window's, then the second's.
    /// </summary>
    internal async Task<(List<Fact> First, List<Fact> Second)> CollectFactsForBothAsync(AnalysisContext first, AnalysisContext second, bool pairCostReads)
    {
        var pairRead = pairCostReads ? Task.Run(() => ReadPlanRegressionCostForBothAsync(first, second)) : Task.FromResult(false);
        var overlap = new CompareOverlap(first, pairRead);
        _compareOverlaps.Add(first, overlap);
        _compareOverlaps.Add(second, overlap);
        try
        {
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
    /// Holds a compare window's plan regression collector until the two-window cost read has ended, so it takes its rows from the
    /// keep and runs no scan of its own, and holds the second window's until the first window's plan check has ended. Returns at
    /// once for a pass that is not part of an overlapping compare. No store lock is held here. The cost read catches and reports
    /// every fault but the abandonment of the call's token, which both windows share, and the window's own statement then runs, so
    /// only the pass's own cancellation leaves this.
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
