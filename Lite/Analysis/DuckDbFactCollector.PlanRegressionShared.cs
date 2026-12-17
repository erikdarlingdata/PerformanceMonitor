using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #11985: one plan regression read for the three windows of an on-demand <c>analyze_server</c> call: the pass's own window and the two windows of
/// its config-change attribution. The attribution's compare reads its two windows in one by-day read (<see cref="ReadPlanRegressionPairByDaysAsync"/>)
/// and the pass's collector read the same archive rows again for its own window. The compare's read now takes the pass's window as a third window and
/// hands its rows over, so the archive is read once for the call. A call that is not an on-demand pass with an attribution (a scheduled pass,
/// <c>compare_analysis</c>, a lone collector call) has no <see cref="PlanRegressionSharedRead"/> and reads as it did before.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>What the compare's read tells the pass's collector.</summary>
    internal enum SharedReadKind
    {
        /// <summary>The compare made no read that took the pass's window (or has not): the collector reads its own window, by day and then keyed, as before.</summary>
        NotShared,

        /// <summary>The read by day answered, and its rows for the pass's window are in <see cref="SharedReadOutcome.Rows"/>.</summary>
        Answered,

        /// <summary>The read by day took the pass's window and declined or faulted: the collector reads keyed, as a read by day that fails does.</summary>
        Keyed,
    }

    internal readonly record struct SharedReadOutcome(SharedReadKind Kind, PlanRegressionCostWindow Scan, List<RankedPlanRegression>? Rows, PlanRegressionStatementTime Time);

    /// <summary>One call's shared read: the pass's context, and the one outcome the compare's read gives it.</summary>
    internal sealed class PlanRegressionSharedRead(AnalysisContext main)
    {
        private readonly TaskCompletionSource<SharedReadOutcome> _outcome = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The pass's context: its window is the compare's read's third window.</summary>
        internal AnalysisContext Main => main;

        /// <summary>Ends with the outcome. It always ends: the compare's read, and the attribution that holds it, set it on every way out.</summary>
        internal Task<SharedReadOutcome> Outcome => _outcome.Task;

        internal bool IsMain(AnalysisContext context) => ReferenceEquals(context, main);

        internal void Answered(PlanRegressionCostWindow scan, List<RankedPlanRegression> rows, PlanRegressionStatementTime time) =>
            _outcome.TrySetResult(new SharedReadOutcome(SharedReadKind.Answered, scan, rows, time));

        internal void Keyed(PlanRegressionCostWindow scan) =>
            _outcome.TrySetResult(new SharedReadOutcome(SharedReadKind.Keyed, scan, null, default));

        /// <summary>Does nothing once an outcome is set.</summary>
        internal void NotShared() => _outcome.TrySetResult(default);
    }

    private readonly ConditionalWeakTable<AnalysisContext, PlanRegressionSharedRead> _sharedPlanRegressionReads = new();

    /// <summary>Starts a call's shared read for the pass <paramref name="main"/>, and names it for the contexts that take part.</summary>
    internal PlanRegressionSharedRead BeginSharedPlanRegressionRead(AnalysisContext main)
    {
        var shared = new PlanRegressionSharedRead(main);
        _sharedPlanRegressionReads.Add(main, shared);
        return shared;
    }

    /// <summary>Names <paramref name="shared"/> for a context that takes part in it: the attribution's own context, and its compare's two windows.</summary>
    internal void JoinSharedPlanRegressionRead(PlanRegressionSharedRead shared, params AnalysisContext[] contexts)
    {
        foreach (var context in contexts) _sharedPlanRegressionReads.AddOrUpdate(context, shared);
    }

    /// <summary>The shared read <paramref name="context"/> takes part in, or null.</summary>
    internal PlanRegressionSharedRead? SharedPlanRegressionReadOf(AnalysisContext context) =>
        _sharedPlanRegressionReads.TryGetValue(context, out var shared) ? shared : null;

    /// <summary>
    /// The pass's cost window for the compare's read to take as its third window, or null when the pass's own read cannot be answered from it:
    /// another server, another secondary-replica scope, or rows the keep already holds for it.
    /// </summary>
    private async Task<PlanRegressionCostWindow?> ResolveSharedMainWindowAsync(PlanRegressionSharedRead shared, AnalysisContext first, PlanRegressionCostKeep.Key firstKey)
    {
        var main = shared.Main;
        if (main.ServerId != first.ServerId) return null;
        var scan = await ResolvePlanRegressionCostWindowAsync(main);
        var key = CostKeepKey(main, scan);
        return key.Secondaries != firstKey.Secondaries || CostKeep.Holds(key) ? null : scan;
    }
}
