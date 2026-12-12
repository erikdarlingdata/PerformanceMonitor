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
    /// The most family reads one pass runs at once (#9149), and the slots of the gate they run under. Each read opens
    /// its own pooled connection. #9879: the anomaly read an on-demand pass runs beside the families, and every detector
    /// it runs at once, holds one of the same slots and one connection, and the I/O detector holds a second connection
    /// while it computes its write-latency baseline on a cache miss. So one pass holds at most this many connections
    /// and one more at once, which is 7 at this width.
    ///
    /// <para>#10446: the width is 6 so the families that queue late finish inside the per-pass budget. The MCP host
    /// reads through its own pool of 24 (the collectors use another), so 3 one-window passes (<c>analyze_server</c> and
    /// <c>get_analysis_facts</c>) fit in it at once. A comparison reads two windows at once and runs each at
    /// <see cref="ComparisonFamilyParallelism"/>. A pass that asks for more than this gets this.</para>
    /// </summary>
    internal const int MaxFamilyParallelism = 6;

    /// <summary>
    /// #10446: the most family reads each window of a period comparison runs at once. A comparison reads both windows at
    /// once from the MCP host's pool of 24, so one comparison holds 8 family connections for the two windows, plus one
    /// baseline lookup per baselined metric beside them (<see cref="ComparisonBanding.BaselinedMetricsFor"/>): 12 in
    /// all on a SQL Server target and 15 on a PostgreSQL target. It sits under <see cref="MaxFamilyParallelism"/>,
    /// which the family gate clamps to.
    /// </summary>
    internal const int ComparisonFamilyParallelism = 4;

    /// <summary>
    /// #9879: the families an on-demand pass queues for the gate after every other family. Each reads a large history
    /// relation (the query, procedure, plan-cache and performance-counter history, and the three the busiest stores
    /// measured holding a slot past the family deadline), so under the deadline one of them can hold a slot until the
    /// instant. When they queued in list order ahead of the cheap families, the free slots went to them and every
    /// family listed after them never started, the cheap ones included. Queued last, they take a slot only once the
    /// cheap families have had theirs. Only the start order moves: the reply keeps list order.
    /// </summary>
    internal static bool StartsLate(Func<AnalysisContext, List<Fact>, Task> family) =>
        family.Method.Name is nameof(CollectQueryStatsFactsAsync)
            or nameof(CollectParameterSensitivityFactsAsync)
            or nameof(CollectBadActorFactsAsync)
            or nameof(CollectPlanAdvisoryFactsAsync)
            or nameof(CollectProcedureStatsFactsAsync)
            or nameof(CollectPlanCacheFactsAsync)
            or nameof(CollectPerfmonFactsAsync);

    /// <summary>
    /// Runs the family reads after the coverage stamp, and appends their facts to <paramref name="facts"/> in the order
    /// the families are listed, whatever order they finish in (#9149). <c>analyze_server</c> with an anchor ran about 146
    /// statements one after another, none of them slow alone, so against a store a network away the wait was the sum of
    /// the round trips. The families do not read each other's facts: each only adds its own, and the context state they
    /// write that a later step reads (the PLAN_REGRESSION candidates, the plan-advisory plans) is read by the drill-down
    /// after collection ends.
    ///
    /// <para>With <see cref="AnalysisContext.FamilyParallelism"/> at 1 this is the loop it replaced, byte for byte: each
    /// family runs against the shared list in turn. Above 1, each family gets its own list and its own failure buffer,
    /// which are merged in family order. If a family throws (only a stop from the pass's own token gets out of one), the
    /// pass waits for the families already running, then rethrows the failure of the earliest family in the list, as the
    /// serial loop would have, and starts no family it has not started yet.</para>
    ///
    /// <para>#9879: when the context carries a <see cref="AnalysisContext.FamilyDeadline"/>, a family
    /// <paramref name="underDeadline"/> names (by default every family) reads through a token that also ends at the
    /// deadline, so the stage ends at its instant however many of its reads the store is slow to answer. One the deadline
    /// stops, or one not yet started when it fires, adds no fact and no failure and is named in
    /// <see cref="AnalysisContext.FamiliesLeftOutForTime"/>, in family order. A family the predicate does not name runs to
    /// its end. A stop from the pass's own token is still rethrown.</para>
    ///
    /// <para>#9879: under a family deadline with parallelism above 1, the families <paramref name="startsLate"/> names
    /// (by default <see cref="StartsLate"/>) queue for the gate after every other family, each group in list order. The
    /// gate's async waiters release in the order they queued (<c>SemaphoreSlim.WaitAsync</c> appends a waiter to its queue
    /// and <c>Release</c> completes the head), and a slot that is free is taken at the call, so the cheap families take the
    /// slots first and a slow one cannot keep them from starting. Without a deadline every family queues in list order.
    /// The merge below is by index, so the reply's facts, failures and left-out names keep list order. A failure still
    /// rethrows the earliest failed family in list order, and a family the start order had not yet released when one
    /// failed adds nothing, because the pass rethrows and builds no reply from it.</para>
    ///
    /// <para>#9879: when the context carries an <see cref="AnalysisContext.AnomalyReadBesideFamilies"/>, the families
    /// overlap and the coverage stamp found observed time in the window, the anomaly read runs beside the families. It
    /// starts ahead of the first family, so it holds one of the gate's slots from the start. The stage hands it the gate
    /// (<see cref="AnomalyReadBesideFamilies.FamilyGate"/>) for as long as it runs: the detector runs its first read on
    /// the slot the anomaly read holds and takes a slot from the same gate, behind the families already waiting, for
    /// each further read it runs at once (<c>PgAnomalyDetector.RunDetectorsAsync</c>). So the families and the detector's
    /// reads together never hold more than the gate's slots, and no family waits on a detector. It reads through the
    /// pass's token, never the deadline's, and records its
    /// failures to a list of its own. The stage waits for it to settle and leaves its facts, its failures and any
    /// exception with the pass, which places them after the families' as it does when the detector runs after
    /// collection. An unobserved window never starts it: the pass returns before the detector on one.</para>
    /// </summary>
    internal static async Task RunFamiliesAsync(
        AnalysisContext context,
        List<Fact> facts,
        IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> families,
        Predicate<Func<AnalysisContext, List<Fact>, Task>>? underDeadline = null,
        Predicate<Func<AnalysisContext, List<Fact>, Task>>? startsLate = null)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(families);

        var deadline = context.FamilyDeadline;
        underDeadline ??= static _ => true;
        startsLate ??= StartsLate;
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
        var stopStarting = 0;
        using var gate = new SemaphoreSlim(parallelism);

        /* #9879: the anomaly read goes first. Every slot is free here, so it takes one before any family asks, where a
           read queued behind the families would start only as the last of them finished. */
        Task anomalyRead = (Task?)StageDeadline.StartAnomalyReadBeside(context, gate) ?? Task.CompletedTask;

        /* #9879: RunOne reaches gate.WaitAsync before its first await, so the order of these calls is the order the gate
           hands out slots. Under a deadline the late families are called after the rest. */
        if (deadline.CanBeCanceled)
        {
            for (var i = 0; i < families.Count; i++)
                if (!startsLate(families[i]))
                    tasks[i] = RunOne(i);

            for (var i = 0; i < families.Count; i++)
                if (startsLate(families[i]))
                    tasks[i] = RunOne(i);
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
        Task[] settling = [.. tasks, anomalyRead];
        await Task.WhenAll(settling).ContinueWith(static _ => { }, TaskScheduler.Default);

        var firstFailed = Array.FindIndex(tasks, t => t.IsFaulted || t.IsCanceled);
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
            await tasks[firstFailed];

        async Task RunOne(int index)
        {
            await gate.WaitAsync(CancellationToken.None);
            var finished = false;
            try
            {
                if (Volatile.Read(ref stopStarting) != 0)
                {
                    finished = true;
                    return;
                }

                lists[index] = [];
                failures[index] = context.BufferCollectionFailuresForThisFlow();
                if (deadline.CanBeCanceled && underDeadline(families[index]))
                    await RunUnderDeadline(index, lists[index]!);
                else
                    await StageDeadline.RunRecordedAsync(context, ReadTimeline.FamilyStage, FamilyName(families[index]), () => families[index](context, lists[index]!));
                finished = true;
            }
            finally
            {
                if (!finished)
                    Volatile.Write(ref stopStarting, 1);
                gate.Release();
            }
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
