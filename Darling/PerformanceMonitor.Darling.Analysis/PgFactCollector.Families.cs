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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /// <summary>
    /// The most family reads one pass runs at once (#9149). The anomaly read shares the gate and its I/O detector can hold
    /// one more connection (#9879). The MCP host has its own pool of 24 (#10446). Higher requests are clamped to this.
    /// </summary>
    internal const int MaxFamilyParallelism = 6;

    /// <summary>
    /// #10446: the most family reads each window of a period comparison runs at once. A comparison reads both windows from the MCP
    /// host's pool of 24, plus one baseline lookup per baselined metric (<see cref="ComparisonBanding.BaselinedMetricsFor"/>).
    /// It sits under <see cref="MaxFamilyParallelism"/>, which the family gate clamps to.
    /// </summary>
    internal const int ComparisonFamilyParallelism = 4;

    /// <summary>
    /// #11356: the order an on-demand pass queues its families for the gate under a family deadline. A lower tier takes
    /// the gate's slots first, each tier in list order. Only the start order moves: the reply keeps list order (the merge is by index).
    /// </summary>
    internal enum FamilyStartTier
    {
        /// <summary>The families that name the offenders and the graph's roots: the wait statistics, procedure statistics,
        /// query statistics and bad actors. The scorer reads them first (FactScorer), so they start first.</summary>
        Core = 0,

        /// <summary>The three families whose one statement reads the raw query statistics or Query Store history of the whole
        /// window and runs longest alone: the plan regression, the plan advisory and the parameter sensitivity. They start right
        /// after the core ones, so the slots the core families free (procedure statistics ends first) go to them, apart from the one slot
        /// kept for the cheap families (#11977), and not to the cheap families ahead of them. A family that starts at 2.6 s of a 3 s deadline cannot finish whatever it reads.</summary>
        Long = 1,

        /// <summary>The cheap families that read a configuration or the latest snapshot, one row per setting, database or
        /// collection: they finish in a few milliseconds and start first among the cheap ones.</summary>
        Cheap = 2,

        /// <summary>The cheap families that read the window's history (the I/O latency, tempdb, memory grant, blocking,
        /// deadlock and active-query reads and the like). They start after the snapshot ones.</summary>
        CheapHistory = 3,

        /// <summary>The families that read a large history relation after the cheap ones: the performance counters and the
        /// plan cache.</summary>
        Heavy = 4
    }

    /// <summary>
    /// #11356 (and #9879): the start tier of every family <see cref="CollectFactsAsync"/> runs, by collect method name. A family
    /// is in exactly one tier. One missing from the table starts with the cheap ones, and <c>AnalyzeServerFamilyStartTierTests</c>
    /// fails for it, so a new family gets a tier when it is added.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, FamilyStartTier> FamilyStartTiers = new Dictionary<string, FamilyStartTier>
    {
        [nameof(WaitStatsAndGroupStepAsync)] = FamilyStartTier.Core,
        [nameof(CollectProcedureStatsFactsAsync)] = FamilyStartTier.Core,
        [nameof(CollectQueryStatsFactsAsync)] = FamilyStartTier.Core,
        [nameof(CollectBadActorFactsAsync)] = FamilyStartTier.Core,

        [nameof(CollectServerConfigFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectMemoryFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectDatabaseSizeFactAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectServerMetadataFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectMemoryClerkFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectDatabaseConfigFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectFileAutogrowthFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectTempDbFileSetupFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectRunningJobFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectTraceFlagFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectServerPropertiesFactsAsync)] = FamilyStartTier.Cheap,
        [nameof(CollectDiskSpaceFactsAsync)] = FamilyStartTier.Cheap,

        [nameof(CollectBlockingFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectBlockingChainFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectDeadlockFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectCpuUtilizationFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectRunnableTaskFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectIoLatencyFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectTempDbFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectMemoryGrantFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectMemoryPressureEventFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectActiveQueryFactsAsync)] = FamilyStartTier.CheapHistory,
        [nameof(CollectSessionFactsAsync)] = FamilyStartTier.CheapHistory,

        [nameof(CollectParameterSensitivityFactsAsync)] = FamilyStartTier.Long,
        [nameof(CollectPlanRegressionFactsAsync)] = FamilyStartTier.Long,
        [nameof(CollectPlanAdvisoryFactsAsync)] = FamilyStartTier.Long,

        [nameof(CollectPerfmonFactsAsync)] = FamilyStartTier.Heavy,
        [nameof(CollectPlanCacheFactsAsync)] = FamilyStartTier.Heavy,
    };

    /// <summary>The start tier of <paramref name="family"/> (<see cref="FamilyStartTiers"/>). A family the table does not name
    /// starts with the cheap ones.</summary>
    internal static FamilyStartTier StartTier(Func<AnalysisContext, List<Fact>, Task> family) =>
        FamilyStartTiers.TryGetValue(family.Method.Name, out var tier) ? tier : FamilyStartTier.Cheap;

    /// <summary>
    /// Runs the family reads and appends their facts to <paramref name="facts"/> in list order, whatever order they finish
    /// in (#9149). Above parallelism 1 each family gets its own list and failure buffer. If one throws (only the pass's own
    /// stop gets out), running families finish, the earliest failure in list order rethrows and no more start.
    /// <para>#9879: under <see cref="AnalysisContext.FamilyDeadline"/>, a family that <paramref name="underDeadline"/>
    /// names (default all) and that is stopped or unstarted adds nothing and is listed in
    /// <see cref="AnalysisContext.FamiliesLeftOutForTime"/>.</para>
    /// <para>#9879, #11356: under a deadline with parallelism above 1, families queue for the gate by
    /// <see cref="FamilyStartTier"/> (<paramref name="startTier"/>), so core families take slots first
    /// (<c>SemaphoreSlim.WaitAsync</c> releases in queue order). #11977: one slot is kept for the cheap families,
    /// snapshot reads first. A family runs once.</para>
    /// <para>#9879: an <see cref="AnalysisContext.AnomalyReadBesideFamilies"/>, run when families overlap and the window has
    /// observed time, starts first, holding one gate slot, and
    /// queues behind the families for each further read, so no family waits on a detector. It reads through the pass's
    /// token, never the deadline's. Its facts, failures and exceptions are placed after the families'.</para>
    /// </summary>
    internal static async Task RunFamiliesAsync(
        AnalysisContext context,
        List<Fact> facts,
        IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> families,
        Predicate<Func<AnalysisContext, List<Fact>, Task>>? underDeadline = null,
        Func<Func<AnalysisContext, List<Fact>, Task>, FamilyStartTier>? startTier = null)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(families);

        var deadline = context.FamilyDeadline;
        underDeadline ??= static _ => true;
        startTier ??= StartTier;
        var leftOut = new bool[families.Count];

        /* #11356: every family is named up front, so one that never gets a slot is in the record as not started. */
        context.ReadTimeline?.Register(ReadTimeline.FamilyStage, families.Select(FamilyName));

        var parallelism = Math.Clamp(context.FamilyParallelism, 1, MaxFamilyParallelism);
        if (parallelism == 1 || families.Count < 2)
        {
            for (var i = 0; i < families.Count; i++)
            {
                if (!deadline.CanBeCanceled || !underDeadline(families[i]))
                {
                    await StageDeadline.RunRecordedAsync(context, ReadTimeline.FamilyStage, FamilyName(families[i]), () => families[i](context, facts));
                    continue;
                }

                /* A family under the deadline keeps its facts and failures aside until it finishes, so one the deadline stops
                   leaves neither behind. */
                var own = new List<Fact>();
                var ownFailures = context.BufferCollectionFailuresForThisFlow();
                try
                {
                    await RunUnderDeadline(i, own);
                }
                finally
                {
                    context.StopBufferingCollectionFailuresForThisFlow();
                }

                if (leftOut[i])
                {
                    context.FamiliesLeftOutForTime.Add(FamilyName(families[i]));
                    continue;
                }

                facts.AddRange(own);
                context.CollectionFailures.AddRange(ownFailures);
                if (context.FactsByFamilyUnderDeadline is { } serialByFamily)
                    serialByFamily[FamilyName(families[i])] = own; /* #10096 */
            }

            return;
        }

        var lists = new List<Fact>?[families.Count];
        var failures = new List<CollectionFailure>?[families.Count];
        var tasks = new Task[families.Count];
        var keptSlotRuns = new Task?[families.Count];
        var claimed = new int[families.Count];
        var stopStarting = 0;
        using var gate = new SemaphoreSlim(parallelism);

        /* #9879: the anomaly read goes first. Every slot is free here, so it takes one before any family asks, where a
           read queued behind the families would start only as the last of them finished. */
        Task anomalyRead = (Task?)StageDeadline.StartAnomalyReadBeside(context, gate) ?? Task.CompletedTask;

        /* #9879: RunOne reaches gate.WaitAsync before its first await, so the order of these calls is the order the gate
           hands out slots. Under a deadline the families are called tier by tier. */
        Task keptSlot = Task.CompletedTask;
        if (deadline.CanBeCanceled)
        {
            var tiers = families.Select(startTier).ToArray();

            /* #11977: the cheap families, snapshot reads first, in the order the kept slot takes them. */
            var cheapQueue = Enumerable.Range(0, families.Count)
                .Where(i => tiers[i] is FamilyStartTier.Cheap or FamilyStartTier.CheapHistory)
                .OrderBy(i => tiers[i]).ToArray();
            var keptSlotQueued = cheapQueue.Length == 0;
            foreach (var tier in tiers.Distinct().Order())
            {
                /* The kept slot queues right behind the core families, so none of them waits for it. */
                if (tier != FamilyStartTier.Core && !keptSlotQueued)
                {
                    keptSlot = RunCheapQueue(cheapQueue);
                    keptSlotQueued = true;
                }

                for (var i = 0; i < families.Count; i++)
                    if (tiers[i] == tier)
                        tasks[i] = RunOne(i);
            }
        }
        else
        {
            for (var i = 0; i < families.Count; i++)
                tasks[i] = RunOne(i);
        }

        /* Waits for every family and the anomaly read to settle, failed or not. The earliest failure in family order is
           rethrown below, once the failures of the families before it are kept. The anomaly read's own failure stays in its
           task for the pass. (A continuation, not a catch: every catch in this file family is a classified one, and this is
           not a read.) */
        Task[] settling = [.. tasks, keptSlot, anomalyRead];
        await Task.WhenAll(settling).ContinueWith(static _ => { }, TaskScheduler.Default);

        var outcomes = tasks.Select((t, i) => keptSlotRuns[i] ?? t).ToArray();
        var firstFailed = Array.FindIndex(outcomes, t => t.IsFaulted || t.IsCanceled);
        var merged = firstFailed < 0 ? families.Count : firstFailed;
        for (var i = 0; i < merged; i++)
        {
            if (leftOut[i])
            {
                context.FamiliesLeftOutForTime.Add(FamilyName(families[i]));
                continue;
            }

            if (lists[i] is not { } familyFacts)
                continue; /* never started: a family after the failing one that the gate had not yet released */

            facts.AddRange(familyFacts);
            context.CollectionFailures.AddRange(failures[i]!);

            /* #10096: a caller that asked for it gets the facts of each family that read under the deadline and finished,
               so it can take that family out of this window when another window left it out for time. */
            if (context.FactsByFamilyUnderDeadline is { } byFamily && deadline.CanBeCanceled && underDeadline(families[i]))
                byFamily[FamilyName(families[i])] = familyFacts;
        }

        if (firstFailed >= 0)
            await outcomes[firstFailed];

        async Task RunOne(int index)
        {
            await gate.WaitAsync(CancellationToken.None);
            var finished = false;
            try
            {
                /* A family the kept slot has taken runs there, once: this slot has nothing to read for it. */
                if (Volatile.Read(ref stopStarting) != 0 || Interlocked.Exchange(ref claimed[index], 1) != 0)
                {
                    finished = true;
                    return;
                }

                await RunFamily(index);
                finished = true;
            }
            finally
            {
                if (!finished)
                    Volatile.Write(ref stopStarting, 1);
                gate.Release();
            }
        }

        /* #11977: one gate slot is held from the start, right behind the core families, and runs the cheap families one after
           another (snapshot reads first) until none is left to start. The slot then goes back to the gate's queue, and the
           long and heavy families that wait take it. A family it takes is not run again by the slot that queued for it. A
           failure is kept on the family's own run, so the earliest failed family in list order is still the one rethrown. */
        async Task RunCheapQueue(int[] cheapQueue)
        {
            await gate.WaitAsync(CancellationToken.None);
            try
            {
                foreach (var index in cheapQueue)
                {
                    if (Volatile.Read(ref stopStarting) != 0)
                        return;
                    if (Interlocked.Exchange(ref claimed[index], 1) != 0)
                        continue;

                    var run = keptSlotRuns[index] = RunFamily(index);
                    StopStartingWhenFailed(run); /* a family that fails as it is called stops the starts before the next one is called */
                    await run.ContinueWith(static _ => { }, TaskScheduler.Default);
                    StopStartingWhenFailed(run);
                }
            }
            finally
            {
                gate.Release();
            }
        }

        void StopStartingWhenFailed(Task run)
        {
            if (run.IsFaulted || run.IsCanceled)
                Volatile.Write(ref stopStarting, 1);
        }

        async Task RunFamily(int index)
        {
            lists[index] = [];
            failures[index] = context.BufferCollectionFailuresForThisFlow();
            if (deadline.CanBeCanceled && underDeadline(families[index]))
                await RunUnderDeadline(index, lists[index]!);
            else
                await StageDeadline.RunRecordedAsync(context, ReadTimeline.FamilyStage, FamilyName(families[index]), () => families[index](context, lists[index]!));
        }

        /* #9879: runs one family under the family deadline through StageDeadline.RunAsync, the same helper the detector and
           drill-down stages use. It answers false for a family the deadline had already passed, which is not started, and
           for one the deadline stopped. A stop from the pass's own token gets out of it and unwinds the pass. A family the
           budget cut is not a failed read: it is named in the left-out record and records no collection failure. */
        async Task RunUnderDeadline(int index, List<Fact> familyFacts)
        {
            if (!await StageDeadline.RunTimedAsync(context, ReadTimeline.FamilyStage, FamilyName(families[index]), () => families[index](context, familyFacts), deadline))
                RecordBudgetCut(index);
        }

        /* #9879: the one writer of the left-out record. The reply's families_left_out is built from it, in family order, once
           the families settle, so a family the deadline cut is named there and adds no fact and no failure. Its one caller
           is RunUnderDeadline, for a family not yet started when the deadline fires and for one the deadline stops. */
        void RecordBudgetCut(int index) => leftOut[index] = true;
    }

    /// <summary>The family label a reply names a family by: the same one a collection failure of it carries.</summary>
    private static string FamilyName(Func<AnalysisContext, List<Fact>, Task> family) =>
        CollectionFailure.FamilyOf(family.Method.Name);
}
