/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #9879: runs one read of an on-demand pass under a stage's time budget, for both engines. The family stage
/// (<see cref="AnalysisContext.FamilyDeadline"/>), detector dispatch (<see cref="AnalysisContext.DetectorDeadline"/>), the
/// configuration change compare (<see cref="AnalysisContext.ConfigCompareDeadline"/>, SQL Server only) and the drill-down stage
/// (<see cref="AnalysisContext.DrillDownDeadline"/>) give their reads to this, and the PostgreSQL-target collector its heavy
/// families (#9966). A read no stage owns runs under the pass's last instant (<see cref="RunUnownedAsync"/>).
/// </summary>
internal static class StageDeadline
{
    /// <summary>
    /// Runs <paramref name="detectors"/> one after another and appends their facts to <paramref name="anomalies"/>, for both
    /// engines (#9966).
    ///
    /// <para>With a <see cref="AnalysisContext.DetectorDeadline"/> (an on-demand pass), each detector reads through a token that
    /// also ends at the deadline and keeps its facts aside until it finishes. One the deadline stops, or one not started after it
    /// fired, adds no fact and no failure line and is named in <see cref="AnalysisContext.DetectorsLeftOutForTime"/>
    /// (<see cref="PgAnomalyDetector.DetectorName"/>). With no deadline each detector gets the shared list and the pass's
    /// token.</para>
    /// </summary>
    internal static async Task RunDetectorsInTurnAsync(
        AnalysisContext context, List<Fact> anomalies, IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> detectors)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(anomalies);
        ArgumentNullException.ThrowIfNull(detectors);

        var deadline = context.DetectorDeadline;
        foreach (var detector in detectors)
        {
            if (!deadline.CanBeCanceled)
            {
                await detector(context, anomalies);
                continue;
            }

            /* A detector under the deadline keeps its facts aside until it finishes, so one the deadline stops leaves
               none behind. */
            var own = new List<Fact>();
            if (await RunTimedAsync(context, ReadTimeline.DetectorStage, PgAnomalyDetector.DetectorName(detector), () => detector(context, own), deadline))
                anomalies.AddRange(own);
            else
                context.DetectorsLeftOutForTime.Add(PgAnomalyDetector.DetectorName(detector));
        }
    }

    /// <summary>
    /// Runs <paramref name="read"/> through a token that ends at <paramref name="deadline"/> as well as the pass's own, for the
    /// read's async flow only (<see cref="AnalysisContext.UseTokenForThisFlow"/>). True when the read ran to its end, false when the
    /// deadline fired before it started (not started) or stopped it. Only a deadline stop is taken: the pass's token is checked
    /// first so an abandoned pass still unwinds, and any other failure escapes as with no deadline.
    /// </summary>
    internal static async Task<bool> RunAsync(AnalysisContext context, Func<Task> read, CancellationToken deadline)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(read);

        if (deadline.IsCancellationRequested)
            return false;

        var passToken = context.PassToken;
        using var both = CancellationTokenSource.CreateLinkedTokenSource(passToken, deadline);
        context.UseTokenForThisFlow(both.Token);
        try
        {
            await read();
            return true;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, passToken) && deadline.IsCancellationRequested
                                   && AnalysisShutdown.IsShutdownResidue(ex))
        {
            /* The shapes a read's own catch lets through once the token it reads is signalled. A read the budget stopped
               is not a failed read: the caller names it in the pass's left-out record and no failure is logged. */
            return false;
        }
        finally
        {
            context.UseTokenForThisFlow(null);
        }
    }

    /// <summary>
    /// #11356: <see cref="RunAsync"/> that also records the read in <see cref="AnalysisContext.ReadTimeline"/>: started when called
    /// (not when the deadline had already fired), ended with whether the deadline stopped it. With no timeline it is
    /// <see cref="RunAsync"/>.
    /// </summary>
    internal static async Task<bool> RunTimedAsync(
        AnalysisContext context, string stage, string name, Func<Task> read, CancellationToken deadline)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(read);

        if (context.ReadTimeline is not { } timeline)
            return await RunAsync(context, read, deadline);

        var stopped = false;
        try
        {
            var ran = await RunAsync(context, async () =>
            {
                timeline.Started(stage, name);
                await read();
            }, deadline);
            stopped = !ran;
            return ran;
        }
        finally
        {
            timeline.Finished(stage, name, stopped);
        }
    }

    /// <summary>
    /// #11356: runs a read that has no deadline (a family the stage does not put under one) and records its start and end in the
    /// context's <see cref="AnalysisContext.ReadTimeline"/>.
    /// </summary>
    internal static async Task RunRecordedAsync(AnalysisContext context, string stage, string name, Func<Task> read)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(read);

        if (context.ReadTimeline is not { } timeline)
        {
            await read();
            return;
        }

        timeline.Started(stage, name);
        try
        {
            await read();
        }
        finally
        {
            timeline.Finished(stage, name, stoppedAtDeadline: false);
        }
    }

    /// <summary>
    /// Runs a read no stage owns (<paramref name="name"/>, one of <see cref="StageTimeBudget"/>'s) under the pass's last instant
    /// (<see cref="AnalysisContext.PassEndDeadline"/>). False when the instant fired before it started or stopped it: the read is
    /// then named once in <see cref="AnalysisContext.ReadsLeftOutForTime"/> and the caller goes on without it. With no instant (the
    /// scheduled pass) the read runs to its end on the pass's token.
    /// </summary>
    internal static async Task<bool> RunUnownedAsync(AnalysisContext context, string name, Func<Task> read)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(read);

        var deadline = context.PassEndDeadline;
        if (!deadline.CanBeCanceled)
        {
            await read();
            return true;
        }

        if (await RunAsync(context, read, deadline))
            return true;

        if (!context.ReadsLeftOutForTime.Contains(name))
            context.ReadsLeftOutForTime.Add(name);
        return false;
    }

    /// <summary>
    /// Runs the read an anomaly detector makes ahead of its detectors (whether the server has baseline history) under
    /// <see cref="AnalysisContext.DetectorDeadline"/>. Null when the deadline fired before it started or stopped it: the caller
    /// then names every detector as left out. With no deadline the read runs to its end on the pass's token.
    /// </summary>
    internal static async Task<bool?> RunDetectorGateAsync(AnalysisContext context, Func<CancellationToken, Task<bool>> gate)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(gate);

        var deadline = context.DetectorDeadline;
        if (!deadline.CanBeCanceled)
            return await gate(context.CancellationToken);

        bool? answer = null;
        return await RunAsync(context, async () => answer = await gate(context.CancellationToken), deadline) ? answer : null;
    }

    /// <summary>
    /// Starts the anomaly read of an on-demand pass beside a collector's family reads (#9879, #9966), or returns null when the pass
    /// carries none or its window was not observed. The read runs on its own flow: its failures go to
    /// <see cref="AnomalyReadBesideFamilies.Failures"/>, so the pass's list holds only family failures until the families it could
    /// not read are counted, and no family's deadline token reaches it. With a <paramref name="gate"/> the read holds one of its
    /// slots and carries it, so a detector running several reads at once takes their slots from it. A collector whose families run
    /// one after another passes none. The collector waits for the task (<see cref="SettleAsync"/>) before its stage ends and does not
    /// rethrow its failure: the pass awaits the task where it runs the detector.
    /// </summary>
    internal static Task<List<Fact>>? StartAnomalyReadBeside(AnalysisContext context, SemaphoreSlim? gate)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (context.ObservedDurationMs <= 0 || context.AnomalyReadBesideFamilies is not { } beside)
            return null;

        return beside.Run = RunAnomalyReadBesideAsync(context, beside, gate);
    }

    private static async Task<List<Fact>> RunAnomalyReadBesideAsync(
        AnalysisContext context, AnomalyReadBesideFamilies read, SemaphoreSlim? gate)
    {
        if (gate is not null)
            await gate.WaitAsync(CancellationToken.None);
        try
        {
            read.Failures = context.BufferCollectionFailuresForThisFlow();
            read.FamilyGate = gate;
            return await read.Read(context);
        }
        finally
        {
            read.FamilyGate = null;
            gate?.Release();
        }
    }

    /// <summary>
    /// Waits for a started anomaly read to settle, failed or not, and completes at once for none. The failure stays in the task for
    /// the pass to rethrow where it awaits it. It is observed here so a pass that a family's failure ends first leaves no fault
    /// unobserved. (A continuation, not a catch: this is not a read.)
    /// </summary>
    internal static Task SettleAsync(Task? anomalyRead) =>
        anomalyRead is null
            ? Task.CompletedTask
            : anomalyRead.ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);
}
