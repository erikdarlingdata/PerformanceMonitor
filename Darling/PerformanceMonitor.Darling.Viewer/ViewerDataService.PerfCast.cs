/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What the PerfCast tab asks for (#10529): the pickers the CPU projection accepts today. <see cref="Timer"/> is the tab's load
/// clock (#11075): each store read of the projection is booked on it by name, so a slow pick's slow-load line names the read that was
/// slow. Null books nothing.</summary>
public sealed record ViewerPerfCastQuery(
    DarlingServer Server,
    DateTime AsOfUtc,
    int LookbackDays,
    int LookaheadDays,
    double QueriesMultiplier,
    LevelShiftChoice LevelShift,
    ViewerLoadTimer? Timer = null,
    bool PlanRiskLater = false);

/// <summary>
/// The PerfCast tab's read for one server (#10529): the projection <c>get_headroom_projection</c> gives, from the same reader and
/// engine. <see cref="Status"/> is <c>data</c> with <see cref="Projection"/> set, else <c>not_collected</c> (no CPU samples on
/// this engine), <c>unavailable</c> (no counted CPU hour in the window) or <c>refused</c> (queries multiplier not finite, at or
/// under 0, or over <see cref="CpuHeadroomEngine.MaxQueriesMultiplier"/>), with <see cref="Message"/> the sentence.
/// <see cref="ReadAssumptions"/> are the CPU read's own. <see cref="Limits"/> (SQL Server and edition limits) and
/// <see cref="Guardrail"/> (read at the window's end, #10653) are null with no projection. <see cref="Guardrail"/> is also null when its read
/// failed or timed out, and <see cref="ReadAssumptions"/> then ends with an assumption saying so. A tripped guardrail turns the quiet answer off: low confidence, 95% band only.
/// <see cref="Clock"/> is the read server's own clock (#10653), used for Server Time chart and step dates, never the active tab's.
/// Null with no projection: the tab draws on the viewer machine's clock.
/// </summary>
public sealed record ViewerPerfCastRead(
    string Status,
    string? Message,
    CpuProjection? Projection,
    IReadOnlyList<PerfCastAssumption>? ReadAssumptions = null,
    ViewerPerfCastLimits? Limits = null,
    PerfCastGuardrailResult? Guardrail = null,
    ServerClock? Clock = null,
    ViewerPerfCastPlanRisk? PlanRisk = null,
    Task<ViewerPerfCastPlanRisk>? PendingPlanRisk = null)
{
    public const string Data = "data";
    public const string NotCollected = "not_collected";
    public const string Unavailable = "unavailable";
    public const string Refused = "refused";
}

/// <summary>
/// The SQL Server and edition limits for the PerfCast tab (#10529), judged by <see cref="SqlLimitsJudge"/> from
/// <see cref="DarlingSqlLimitsReader"/>'s facts. <see cref="Status"/> is <c>ok</c> with one summary per finding, the read's own word
/// (<c>not_collected</c> or <c>unavailable</c>) with <see cref="Message"/>, or <see cref="Failed"/> when the read threw or timed out
/// (<see cref="FailedFor"/>). <see cref="Assumptions"/> are the judged result's own (#10653), null when the read gave no result.
/// </summary>
public sealed record ViewerPerfCastLimits(
    string Status, string? Message, IReadOnlyList<SqlLimitSummary> Summaries, IReadOnlyList<SqlLimitAssumption>? Assumptions = null)
{
    public const string Failed = "failed";

    /// <summary>The sentence of a limits read that threw. The CPU projection beside it is unaffected.</summary>
    public const string FailedMessage = "The SQL Server and edition limits are not stated: the store read failed. The CPU projection is unaffected.";

    /// <summary>
    /// The limits of a read that threw: <see cref="Failed"/>, with a timeout sentence naming <paramref name="timeoutSeconds"/> when the
    /// failure or its inner exception is a <see cref="TimeoutException"/>, else <see cref="FailedMessage"/>.
    /// </summary>
    public static ViewerPerfCastLimits FailedFor(Exception failure, int timeoutSeconds)
    {
        ArgumentNullException.ThrowIfNull(failure);
        var timedOut = failure is TimeoutException || failure.InnerException is TimeoutException;
        return new ViewerPerfCastLimits(Failed, timedOut
            ? string.Create(CultureInfo.InvariantCulture, $"The SQL Server and edition limits are not stated: the store read timed out after {timeoutSeconds} s. The CPU projection is unaffected.")
            : FailedMessage, Array.Empty<SqlLimitSummary>());
    }
}

/// <summary>
/// The plan risks for the PerfCast tab (#10977), from <see cref="DarlingPlanRiskRead"/>. <see cref="State"/> is the engine's state with
/// <see cref="Result"/> set, or <see cref="NotCollected"/> (a PostgreSQL target) or <see cref="Failed"/> (the read threw or timed out)
/// with no result, and <see cref="Sentence"/> says which.
/// </summary>
public sealed record ViewerPerfCastPlanRisk(string State, string Sentence, PlanRiskResult? Result)
{
    public const string NotCollected = "not_collected";
    public const string Failed = "failed";
    public const string Loading = "loading";
    public const string Stopped = "stopped";

    /// <summary>The plan risks of a read that threw, the sentence naming a timeout as the tool's plan_risk section does.</summary>
    public static ViewerPerfCastPlanRisk FailedFor(Exception failure, int timeoutSeconds)
    {
        ArgumentNullException.ThrowIfNull(failure);
        var timedOut = failure is TimeoutException || failure.InnerException is TimeoutException || failure is OperationCanceledException;
        return new ViewerPerfCastPlanRisk(Failed, timedOut
            ? string.Create(CultureInfo.InvariantCulture, $"The plan risk read timed out after {timeoutSeconds} s, so no plan risks are given. The CPU projection is unaffected.")
            : $"The plan risk read failed ({DarlingPlanRiskRead.FailureName(failure)}), so no plan risks are given. The CPU projection is unaffected.", null);
    }
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// #10977: plan risks at the as-of over the lookback (<see cref="DarlingPlanRiskRead.ComputeAsync"/>, one deadline). A PostgreSQL
    /// target answers <see cref="ViewerPerfCastPlanRisk.NotCollected"/> without reading. A throw or timeout answers
    /// <see cref="ViewerPerfCastPlanRisk.Failed"/> so the CPU projection still shows. Only the caller's cancellation propagates.
    /// <paramref name="failureWarning"/> takes the warning line, logged only when the pick answers with data (#11120).
    /// </summary>
    private async Task<ViewerPerfCastPlanRisk> ReadPerfCastPlanRiskAsync(DarlingServer server, DateTime end, int lookbackDays, bool spillsBeforePlans, DeferredWarning failureWarning, CancellationToken cancellationToken)
    {
        PlanRiskStartedOverride?.Invoke();
        if (MonitoredEngineKind.IsPostgres(server.EngineKind))
        {
            return new ViewerPerfCastPlanRisk(ViewerPerfCastPlanRisk.NotCollected,
                $"{server.DisplayName} runs {MonitoredEngineKind.DescribeEngineKind(server.EngineKind)}, which collects no SQL Server plans, so no plan risks are given.", null);
        }

        var timeoutSeconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(timeoutSeconds));
        var clock = Stopwatch.StartNew();
        try
        {
            /* The read parses up to 10 stored plans (ShowPlanParser), CPU work that would hold the dispatcher, so it runs off the UI thread
               as the CPU engine does. */
            var beforePlanParse = PlanRiskBeforePlanParseOverride;
            var beforeSpillsRead = PlanRiskBeforeSpillsReadOverride;
            var result = await Task.Run(
                () => DarlingPlanRiskRead.ComputeAsync(_dataSource, server.ServerId, end, lookbackDays, timeoutSeconds, null, beforePlanParse, deadline.Token,
                    beforePlansRead: PlanRiskBeforePlansReadOverride, beforeSpillsRead: beforeSpillsRead,
                    spillsReadDeadline: PlanRiskSpillsDeadline(timeoutSeconds), spillsBeforePlans: spillsBeforePlans),
                deadline.Token);
            return new ViewerPerfCastPlanRisk(result.State, result.Sentence, result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            failureWarning.Line = ViewerRefreshFailure.LogLine($"{server.DisplayName}: PerfCast", "plan risk read", clock.ElapsedMilliseconds, ex);
            return ViewerPerfCastPlanRisk.FailedFor(ex, timeoutSeconds);
        }
    }

    /// <summary>#11120: a warning line a side read of a PerfCast pick builds when it fails, written by the pick only if it answers with data.</summary>
    private sealed class DeferredWarning
    {
        internal volatile string? Line;
    }

    /// <summary>
    /// The CPU headroom projection for the query's server over the lookback ending at its as-of time, through
    /// <see cref="DarlingHeadroomReader"/> and <see cref="CpuHeadroomEngine"/> as <c>get_headroom_projection</c> does, with the saved
    /// guardrail read through <see cref="PerfCastGuardrailRead"/>. With no counted CPU hour the answer is <c>not_collected</c>, then
    /// <c>unavailable</c>, in the tool's order.
    /// </summary>
    public async Task<ViewerPerfCastRead> ReadPerfCastCpuAsync(ViewerPerfCastQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);

        /* The limits engine turns the applied multiplier into a decimal, which throws on NaN or infinity, so a multiplier the MCP tool
           refuses is refused here too, before any read. The pickers offer only 1x to 3x. */
        if (!double.IsFinite(query.QueriesMultiplier) || query.QueriesMultiplier <= 0 || query.QueriesMultiplier > CpuHeadroomEngine.MaxQueriesMultiplier)
        {
            return new ViewerPerfCastRead(ViewerPerfCastRead.Refused, string.Create(CultureInfo.InvariantCulture,
                $"Invalid queries multiplier '{query.QueriesMultiplier}'. Must be above 0 and at most {CpuHeadroomEngine.MaxQueriesMultiplier:0}."), null);
        }

        var server = query.Server;
        var end = DateTime.SpecifyKind(query.AsOfUtc, DateTimeKind.Utc);
        var start = end.AddDays(-query.LookbackDays);
        var timer = query.Timer;
        var timeoutSeconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;

        /* #11075: none of the store reads but the limits judge needs another's answer, so the CPU, guardrail, limits, server clock and plan
           risk reads start at once, each on its own pooled connection under its own deadline (the plan risk read on two of its own), and the
           pick waits for the slowest instead of their sum. The side reads take a token of their own, cancelled with the caller's or when the
           CPU read leaves nothing to project, so none outlives the read.
           The reads take permits from this data service's PerfCast gate, as wide as its store's pool allows
           (ViewerReadFanOut.ConcurrentReadsFor) and shared by overlapping picks, the plan risk read two for its two connections and the
           CPU read as many as the statements it runs at once (four with a gate that wide, else the gate's width, which it passes the
           reader as its parallelism, so the permits it holds are the connections it opens). A pool smaller than the reads runs them fewer
           at once instead of queueing them in Npgsql for a connection, with one permit the CPU read runs its statements one after the
           other and the plan risk read reads its spills and its plans one after the other. Each read's deadline and its phase on the clock start once it holds
           its permits, and a wait at the gate is booked as its own phase. No fan-out width is declared, so each read keeps the interactive
           deadline.
           #11120: nothing tells the tab before the CPU read whether the pick will answer unavailable, and waiting for it would undo the
           point of reading side by side, so the plan risk read starts with the others. A pick that answers unavailable cancels it and waits
           for it to stop (StopSideReadsAsync), and writes none of its warning lines. */
        var sideReads = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        /* #12862: a pick that returns before its plan risk read leaves the source to PendingPlanRisk, which disposes it. */
        var handedOff = false;
        try
        {
            var gate = PerfCastGate();
            var cpuStatements = Math.Min(DarlingHeadroomReader.FullParallelism, gate.Width);
            var cpuTask = PermittedAsync(gate, cpuStatements, timer, "perfcast cpu read",
                () => ReadPerfCastCpuHoursAsync(server.ServerId, start, end, timeoutSeconds, cpuStatements, cancellationToken), cancellationToken);

            /* #10653: the saved projection guardrail, read as of the window's end through the read get_headroom_projection takes, and a tripped
               one turns the quiet answer off. The Viewer reads no perfCast block of darling.json, so it judges at the default tolerance, the
               tolerance the tool uses when perfCast.guardrailToleranceCpuPoints is not set. A guardrail read that fails or times out is
               unavailable: the projection still shows, never quiet, and an assumption says why. */
            var guardrailRead = GuardrailReadOverride ?? ((serverId, asOf, ct) => PerfCastGuardrailRead.ReadAsync(
                _dataSource, serverId, asOf, PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, timeoutSeconds, ct));
            var guardrailTask = PermittedAsync(gate, 1, timer, "perfcast guardrail read",
                () => GuardrailOrUnavailableAsync(ct => guardrailRead(server.ServerId, end, ct), server.DisplayName, timeoutSeconds, sideReads.Token),
                sideReads.Token);
            var limitsFactsTask = PermittedAsync(gate, 1, timer, "perfcast sql limits read",
                () => ReadPerfCastLimitsFactsAsync(server, end, query.LookbackDays, timeoutSeconds, sideReads.Token), sideReads.Token);
            var clockTask = PermittedAsync(gate, 1, timer, "perfcast server clock read",
                () => ReadPerfCastClockAsync(server, sideReads.Token), sideReads.Token);

            /* The plan risk read asks the gate last, so a pool too small for every read runs the one-connection reads first, and its deadline
               and its phase start at its permits as the others' do. */
            var planRiskWarning = new DeferredWarning();
            var planRiskTask = PermittedAsync(gate, Math.Min(2, gate.Width), timer, "perfcast plan risk read",
                () => ReadPerfCastPlanRiskAsync(server, end, query.LookbackDays, spillsBeforePlans: gate.Width < 2, planRiskWarning, sideReads.Token), sideReads.Token);

            HeadroomCpuRead read;
            try
            {
                read = await cpuTask;
            }
            catch
            {
                await StopSideReadsAsync(sideReads, guardrailTask, limitsFactsTask, planRiskTask, clockTask);
                throw;
            }

            if (!read.CpuHours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes))
            {
                await StopSideReadsAsync(sideReads, guardrailTask, limitsFactsTask, planRiskTask, clockTask);
                var engineGap = ViewerServerTab.EngineGapNote(server.DisplayName, server.EngineEdition, server.EngineKind, "cpu_utilization", awsRdsKind: AwsRdsKind.None);
                if (engineGap is not null)
                {
                    return new ViewerPerfCastRead(ViewerPerfCastRead.NotCollected, engineGap, null);
                }

                return new ViewerPerfCastRead(ViewerPerfCastRead.Unavailable, read.CpuHours.Count == 0
                    ? string.Create(CultureInfo.InvariantCulture, $"No CPU sample in the {query.LookbackDays}-day window ending {ViewerTimeHelper.FormatForDisplay(end, "yyyy-MM-dd HH:mm")}, so there is nothing to project from. The cpu_utilization collector has not run in it.")
                    : string.Create(CultureInfo.InvariantCulture, $"No counted CPU hour in the {query.LookbackDays}-day window ending {ViewerTimeHelper.FormatForDisplay(end, "yyyy-MM-dd HH:mm")}: {CountText.Plural(read.CpuHours.Count, "hour")} {(read.CpuHours.Count == 1 ? "holds" : "hold")} CPU samples, but none has {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, so there is nothing to project from."),
                    null);
            }

            PerfCastGuardrailResult? guardrail;
            PerfCastAssumption? guardrailGap;
            try
            {
                (guardrail, guardrailGap) = await guardrailTask;
            }
            catch
            {
                await StopSideReadsAsync(sideReads, guardrailTask, limitsFactsTask, planRiskTask, clockTask);
                throw;
            }

            /* The engine is pure CPU work over up to 28 days of hours, so it runs off the UI thread. */
            var request = new CpuProjectionRequest(
                read.CpuHours, read.CpuCounts, read.LoadHours, end, query.LookaheadDays, query.QueriesMultiplier, query.LevelShift,
                CpuHeadroomEngine.DefaultLimitPercent, server.DisplayName, query.LookbackDays, read.ClockCaptures,
                AllowQuiet: guardrail is { Tripped: false });
            ViewerPerfCastLimits limits;
            ViewerPerfCastPlanRisk? planRisk = null;
            ServerClock clock;
            CpuProjection projection;
            try
            {
                /* The engine and the limits judge are booked on the load's clock by name, so a slow pick's line names their CPU time. */
                projection = await ViewerServerTab.Timed(timer, "perfcast projection engine", Task.Run(() => CpuHeadroomEngine.Project(request), cancellationToken));
                var limitsFacts = await limitsFactsTask;
                limits = await ViewerServerTab.Timed(timer, "perfcast limits judge",
                    JudgePerfCastLimitsAsync(server, limitsFacts, timeoutSeconds, request, projection, cancellationToken));
                if (!query.PlanRiskLater)
                {
                    planRisk = await planRiskTask;
                    LogPlanRiskWarning(planRiskWarning);
                }

                clock = await clockTask;
            }
            catch
            {
                await StopSideReadsAsync(sideReads, guardrailTask, limitsFactsTask, planRiskTask, clockTask);
                throw;
            }

            IReadOnlyList<PerfCastAssumption> readAssumptions = guardrailGap is null
                ? read.ReadAssumptions()
                : read.ReadAssumptions().Append(guardrailGap).ToList();
            var pending = query.PlanRiskLater ? PendingPlanRiskAsync(planRiskTask, planRiskWarning, sideReads) : null;
            handedOff = pending is not null;
            return new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, projection, readAssumptions, limits, guardrail, clock, planRisk, pending);
        }
        finally
        {
            if (!handedOff)
            {
                sideReads.Dispose();
            }
        }
    }

    /// <summary>#11120: the pick answers with data, so a plan risk read that failed shows its failure and logs its line.</summary>
    private static void LogPlanRiskWarning(DeferredWarning warning)
    {
        if (warning.Line is { } line)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, line);
        }
    }

    /// <summary>The plan risk read a <see cref="ViewerPerfCastQuery.PlanRiskLater"/> pick is still running.</summary>
    private static async Task<ViewerPerfCastPlanRisk> PendingPlanRiskAsync(
        Task<ViewerPerfCastPlanRisk> read, DeferredWarning warning, CancellationTokenSource sideReads)
    {
        using (sideReads)
        {
            var planRisk = await read;
            LogPlanRiskWarning(warning);
            return planRisk;
        }
    }

    /// <summary>#11075: cancels the side reads of a PerfCast read that ends early and waits for each, so no command of the read outlives
    /// it. Their own outcomes are not the read's.</summary>
    private static async Task StopSideReadsAsync(CancellationTokenSource sideReads, params Task[] reads)
    {
        await sideReads.CancelAsync();
        foreach (var task in reads)
        {
            await task.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>
    /// #10653: the read server's own clock, which the chart and the level step's dates are drawn on. A clock read that fails or times out
    /// logs one warning and answers the viewer machine's clock. Only the caller's own cancellation propagates.
    /// </summary>
    private async Task<ServerClock> ReadPerfCastClockAsync(DarlingServer server, CancellationToken cancellationToken)
    {
        var clockTimer = Stopwatch.StartNew();
        try
        {
            return await GetServerClockOrMachineAsync(server.ServerId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, ViewerRefreshFailure.LogLine($"{server.DisplayName}: PerfCast", "server clock read", clockTimer.ElapsedMilliseconds, ex));
            return ViewerTimeHelper.MachineClock();
        }
    }

    /// <summary>The CPU read of a PerfCast pick through <c>DarlingHeadroomReader.ReadAsync</c>, after
    /// <see cref="CpuReadBeforeOverride"/> when a test sets one, running at most <paramref name="parallelism"/> statements at once.</summary>
    private async Task<HeadroomCpuRead> ReadPerfCastCpuHoursAsync(int serverId, DateTime start, DateTime end, int timeoutSeconds, int parallelism, CancellationToken cancellationToken)
    {
        if (CpuReadBeforeOverride is { } before)
        {
            await before(cancellationToken);
        }

        return await DarlingHeadroomReader.ReadAsync(_dataSource, serverId, start, end, timeoutSeconds, null, parallelism, cancellationToken);
    }

    /// <summary>#11075: the PerfCast gate of this data service: <see cref="PerfCastReadGate.Width"/> permits, the reads its store's pool
    /// serves at once (<see cref="ViewerReadFanOut.ConcurrentReadsFor"/>), shared by every PerfCast pick on it, so overlapping picks never
    /// hold more pooled connections together than the pool has. Made at the first pick.</summary>
    private PerfCastReadGate PerfCastGate() =>
        LazyInitializer.EnsureInitialized(ref _perfCastGate, () => new PerfCastReadGate(
            ViewerReadFanOut.ConcurrentReadsFor(PerfCastPoolSizeOverride ?? ViewerStorePool.MaxPoolSizeOf(_dataSource.ConnectionString))));

    private PerfCastReadGate? _perfCastGate;

    /// <summary>The permits of a PerfCast gate, and the turnstile a read passes to take its permits, so a read that takes two takes them
    /// with no other read taking any in between, and two reads that each want two never hold one apiece waiting on the other.</summary>
    private sealed class PerfCastReadGate(int width)
    {
        internal int Width { get; } = width;
        internal SemaphoreSlim Permits { get; } = new(width, width);
        internal SemaphoreSlim Turnstile { get; } = new(1, 1);
    }

    /// <summary>#11075: runs <paramref name="read"/> once it holds <paramref name="count"/> of the gate's permits (the caller asks for no
    /// more than the gate holds), and gives them back when it ends however it ends. The read is booked on <paramref name="timer"/> as
    /// <paramref name="name"/> from the moment it holds its permits, and a wait at the gate as its own phase, "<paramref name="name"/> pool
    /// wait", so a quick read queued behind a slow one is not booked as slow.</summary>
    private async Task<T> PermittedAsync<T>(
        PerfCastReadGate gate, int count, ViewerLoadTimer? timer, string name, Func<Task<T>> read, CancellationToken cancellationToken)
    {
        var waitStarted = timer?.ElapsedMs ?? 0;
        var waited = false;
        var taken = 0;
        try
        {
            var turn = gate.Turnstile.WaitAsync(cancellationToken);
            waited |= !turn.IsCompleted;
            await turn;
            try
            {
                for (; taken < count; taken++)
                {
                    var permit = gate.Permits.WaitAsync(cancellationToken);
                    waited |= !permit.IsCompleted;
                    await permit;
                }
            }
            finally
            {
                gate.Turnstile.Release();
            }

            if (waited)
            {
                timer?.BookPhaseEndingNow(name + " pool wait", waitStarted);
            }

            return await ViewerServerTab.Timed(timer, name, PermittedReadAsync(name, read, cancellationToken));
        }
        finally
        {
            if (taken > 0)
            {
                gate.Permits.Release(taken);
            }
        }
    }

    /// <summary>The read itself, after <see cref="PerfCastReadPermittedOverride"/> when a test sets one.</summary>
    private async Task<T> PermittedReadAsync<T>(string name, Func<Task<T>> read, CancellationToken cancellationToken)
    {
        if (PerfCastReadPermittedOverride is { } permitted)
        {
            await permitted(name, cancellationToken);
        }

        return await read();
    }

    /// <summary>Runs once a PerfCast read holds its permits, before it starts, with the read's name and token (the tests' seam, #11075).
    /// Null in the product.</summary>
    internal Func<string, CancellationToken, Task>? PerfCastReadPermittedOverride { get; set; }

    /// <summary>The pool size a PerfCast pick's gate is sized for in place of the data source's own (the tests' seam, #11075). Null in
    /// the product.</summary>
    internal int? PerfCastPoolSizeOverride { get; set; }

    /// <summary>Runs just before the CPU read's store read, with its token (the tests' seam, #11075). Null in the product.</summary>
    internal Func<CancellationToken, Task>? CpuReadBeforeOverride { get; set; }

    /// <summary>Runs as the plan risk read starts, before its deadline is set (the tests' seam, #11075). Null in the product.</summary>
    internal Action? PlanRiskStartedOverride { get; set; }

    /// <summary>The saved projection guardrail read in place of the store's (the tests' seam): server id, as-of and the token.</summary>
    internal Func<int, DateTime, CancellationToken, Task<PerfCastGuardrailResult>>? GuardrailReadOverride { get; set; }

    /// <summary>Runs just before the plan risk read parses its plans, with the read's token (the tests' seam, #10977). Null in the
    /// product.</summary>
    internal Func<CancellationToken, Task>? PlanRiskBeforePlanParseOverride { get; set; }

    /// <summary>Runs at the start of the plan risk read's spills read, with the spills read's own token (the tests' seam, #11039). Null in
    /// the product.</summary>
    internal Func<CancellationToken, Task>? PlanRiskBeforeSpillsReadOverride { get; set; }

    /// <summary>Runs just before the plan risk read's plan read, with the read's token (the tests' seam, #11075). Null in the product.</summary>
    internal Func<CancellationToken, Task>? PlanRiskBeforePlansReadOverride { get; set; }

    /// <summary>
    /// #11039, #10977: the plan risk read's spills deadline in the PerfCast tab, half of <paramref name="timeoutSeconds"/> rounded up to a
    /// whole second, so the plan read and parse keep the other half and the spills_not_read sentence names the deadline taken. The MCP
    /// section takes <see cref="DarlingPlanRiskRead.SpillsReadSeconds"/> of its own deadline.
    /// </summary>
    internal static TimeSpan PlanRiskSpillsDeadline(int timeoutSeconds) =>
        TimeSpan.FromSeconds(Math.Max(1, Math.Ceiling(timeoutSeconds / 2.0)));

    /// <summary>The key of the assumption a projection carries when its guardrail could not be read (#10653).</summary>
    internal const string GuardrailUnavailableKey = "guardrail_unavailable";

    /// <summary>
    /// The saved projection guardrail through <paramref name="read"/> (#10653). When the read throws or times out the result is no
    /// guardrail and the assumption <see cref="GuardrailUnavailableKey"/>, and the projection is made with the quiet answer off. The failure
    /// logs one warning. Only the caller's own cancellation propagates.
    /// </summary>
    internal static async Task<(PerfCastGuardrailResult? Guardrail, PerfCastAssumption? Gap)> GuardrailOrUnavailableAsync(
        Func<CancellationToken, Task<PerfCastGuardrailResult>> read, string serverName, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(read);
        var clock = Stopwatch.StartNew();
        try
        {
            return (await read(cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, ViewerRefreshFailure.LogLine($"{serverName}: PerfCast", "guardrail read", clock.ElapsedMilliseconds, ex));
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
            return (null, new PerfCastAssumption(GuardrailUnavailableKey, timedOut
                ? string.Create(CultureInfo.InvariantCulture, $"The saved projection guardrail is not stated: its store read timed out after {timeoutSeconds} s, so the quiet answer is off.")
                : "The saved projection guardrail is not stated: its store read failed, so the quiet answer is off."));
        }
    }

    /// <summary>
    /// Store facts for the SQL Server and edition limits, server-wide, read before the projection so
    /// <see cref="JudgePerfCastLimitsAsync"/> can judge them (#11075). A throw or timeout answers <see cref="ViewerPerfCastLimits.Failed"/>
    /// (<see cref="ViewerPerfCastLimits.FailedFor"/>) with one warning (<see cref="ViewerRefreshFailure.LogLine"/>).
    /// Only the caller's cancellation propagates.
    /// </summary>
    private async Task<(SqlLimitsStoreFacts? Facts, ViewerPerfCastLimits? Failed)> ReadPerfCastLimitsFactsAsync(
        DarlingServer server, DateTime end, int lookbackDays, int timeoutSeconds, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        try
        {
            return (await DarlingSqlLimitsReader.ReadAsync(
                _dataSource, server.ServerId, server.DisplayName, end, lookbackDays * 24, timeoutSeconds,
                logger: ViewerStoreLogger.Instance, cancellationToken: cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, ViewerRefreshFailure.LogLine($"{server.DisplayName}: PerfCast", "sql limits read", clock.ElapsedMilliseconds, ex));
            return (null, ViewerPerfCastLimits.FailedFor(ex, timeoutSeconds));
        }
    }

    /// <summary>The limits of <see cref="ReadPerfCastLimitsFactsAsync"/>'s answer once the projection is made: its failure as it is, else
    /// the facts judged (<see cref="JudgeLimitsAsync"/>), a judge that throws answering <see cref="ViewerPerfCastLimits.Failed"/> with one
    /// warning line too. Only the caller's own cancellation propagates.</summary>
    private static async Task<ViewerPerfCastLimits> JudgePerfCastLimitsAsync(
        DarlingServer server, (SqlLimitsStoreFacts? Facts, ViewerPerfCastLimits? Failed) read, int timeoutSeconds,
        CpuProjectionRequest request, CpuProjection projection, CancellationToken cancellationToken)
    {
        if (read.Failed is not null || read.Facts is not { } facts)
        {
            return read.Failed ?? new ViewerPerfCastLimits(ViewerPerfCastLimits.Failed, ViewerPerfCastLimits.FailedMessage, Array.Empty<SqlLimitSummary>());
        }

        var clock = Stopwatch.StartNew();
        try
        {
            return await JudgeLimitsAsync(facts, request, projection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, ViewerRefreshFailure.LogLine($"{server.DisplayName}: PerfCast", "sql limits read", clock.ElapsedMilliseconds, ex));
            return ViewerPerfCastLimits.FailedFor(ex, timeoutSeconds);
        }
    }

    /// <summary>The tab's limits from the store facts (#10653): judged by <see cref="SqlLimitsJudge.Judge"/>, the step
    /// <c>get_headroom_projection</c>'s limits section takes, with the judged result's assumptions carried for the tab to list.</summary>
    internal static async Task<ViewerPerfCastLimits> JudgeLimitsAsync(
        SqlLimitsStoreFacts facts, CpuProjectionRequest request, CpuProjection projection, CancellationToken cancellationToken)
    {
        var judged = await Task.Run(() => SqlLimitsJudge.Judge(facts, request, projection, null), cancellationToken);
        return new ViewerPerfCastLimits(judged.Status, judged.Reason, judged.Summaries, judged.Result?.Assumptions);
    }
}
