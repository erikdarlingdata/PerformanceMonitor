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
/// #9879: runs one read of an on-demand pass under a stage's time budget. The family stage
/// (<see cref="AnalysisContext.FamilyDeadline"/>), the anomaly detector dispatch
/// (<see cref="AnalysisContext.DetectorDeadline"/>), the configuration change compare
/// (<see cref="AnalysisContext.ConfigCompareDeadline"/>) and the drill-down stage
/// (<see cref="AnalysisContext.DrillDownDeadline"/>) each give every read they run under a deadline to this, for
/// both engines: the PostgreSQL-target collector gives it its heavy families too (#9966). The compare is a SQL Server
/// target's only. A read no stage owns runs under the pass's last instant (<see cref="RunUnownedAsync"/>).
/// </summary>
internal static class StageDeadline
{
    /// <summary>
    /// Runs <paramref name="detectors"/> one after another, in order, and appends their facts to
    /// <paramref name="anomalies"/>. It is the detector loop of both engines: the SQL Server detector's when it runs one
    /// detector at a time, and the PostgreSQL-target detector's always (#9966).
    ///
    /// <para>When the context carries a <see cref="AnalysisContext.DetectorDeadline"/> (an on-demand pass), each detector
    /// reads through a token that also ends at the deadline and keeps its facts aside until it finishes. One the deadline
    /// stops, or one not started when it has fired, adds no fact and no failure line and is named in
    /// <see cref="AnalysisContext.DetectorsLeftOutForTime"/> (<see cref="PgAnomalyDetector.DetectorName"/>). With no
    /// deadline (the scheduled pass) each detector is called with the shared list, on the pass's token.</para>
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
    /// Runs <paramref name="read"/> through a token that ends at <paramref name="deadline"/> as well as at the pass's own
    /// token, for the read's async flow only (<see cref="AnalysisContext.UseTokenForThisFlow"/>). True when the read ran
    /// to its end. False when the deadline had fired before it started, in which case it is not started, or stopped it.
    /// Only a stop the deadline caused is taken here: the pass's token is checked first, so an abandoned pass still
    /// unwinds, and any other failure of the read gets out as it does with no deadline.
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
    /// #11356: <see cref="RunAsync"/> that also records the read in the context's <see cref="AnalysisContext.ReadTimeline"/>:
    /// started when the read is called (not when the deadline had fired before it could be), and ended with whether the
    /// deadline stopped it. With no timeline it is <see cref="RunAsync"/>.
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
    /// Runs a read of the pass that no stage owns (<paramref name="name"/>, one of the names
    /// <see cref="StageTimeBudget"/> gives them) under the pass's last instant
    /// (<see cref="AnalysisContext.PassEndDeadline"/>). True when the read ran to its end. False when the instant had
    /// fired before it started, in which case it is not started, or stopped it: the read is then named once in
    /// <see cref="AnalysisContext.ReadsLeftOutForTime"/> and the caller goes on without what it reads. With no instant
    /// (the scheduled pass) the read runs to its end on the pass's token.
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
    /// Runs the one read an anomaly detector makes ahead of its detectors (whether the server has any baseline history)
    /// under the pass's <see cref="AnalysisContext.DetectorDeadline"/>. The read's answer when it ran to its end, and
    /// null when the deadline had fired before it started or stopped it: the caller then names every detector as left
    /// out, because none ran. With no deadline (the scheduled pass) the read runs to its end on the pass's token.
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
    /// Starts the anomaly read of an on-demand pass beside a collector's family reads (#9879, #9966), or returns null
    /// when the pass carries none or its window was not observed. The read runs on a flow of its own: its collection
    /// failures go to <see cref="AnomalyReadBesideFamilies.Failures"/>, so the pass's list holds only family failures
    /// until the pass has counted the families it could not read, and no family's deadline token reaches it. With a
    /// <paramref name="gate"/> the read holds one of its slots and carries the gate while it runs, so a detector that
    /// runs several of its reads at once takes their slots from it and not from a gate of its own. A collector whose
    /// families run one after another passes none. The collector waits for the task to settle
    /// (<see cref="SettleAsync"/>) before its own stage ends and does not rethrow its failure: the pass awaits the task
    /// where it runs the detector.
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
    /// Waits for a started anomaly read to settle, failed or not, and completes at once for none. The read's failure
    /// stays in its task for the pass, which rethrows it where it awaits the task. It is looked at here, so a pass that
    /// a family's failure ends before that await leaves no fault unobserved. (A continuation, not a catch: this is not
    /// a read.)
    /// </summary>
    internal static Task SettleAsync(Task? anomalyRead) =>
        anomalyRead is null
            ? Task.CompletedTask
            : anomalyRead.ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);
}
