/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// Moves the sweep gate to <paramref name="target"/> concurrent servers (#2170). Its width is <see cref="SweepGateCeiling"/>
    /// less the permits held out: narrowing absorbs them as bodies release, widening gives them back. At most one absorber
    /// runs, re-reading the desired count under <see cref="_gateLock"/>. Never blocks the caller or preempts a collection.
    /// </summary>
    private void ReconcileSweepGate(SemaphoreSlim gate, int target, CancellationToken stoppingToken)
    {
        int toRelease;
        bool startAbsorber;
        lock (_gateLock)
        {
            var desired = SweepGateCeiling - target;
            if (desired == _gateDesiredAbsorb && _gateAbsorbed == desired)
            {
                return;
            }

            _gateDesiredAbsorb = desired;
            toRelease = _gateAbsorbed > desired ? _gateAbsorbed - desired : 0;
            _gateAbsorbed -= toRelease;
            startAbsorber = _gateAbsorbed < desired && !_gateAbsorberRunning;
            if (startAbsorber)
            {
                _gateAbsorberRunning = true;
            }
        }

        if (toRelease > 0)
        {
            gate.Release(toRelease);
            _logger.LogInformation("Fleet sweep width widened to {Target} concurrent servers (#2170 knob)", target);
        }

        if (startAbsorber)
        {
            _logger.LogInformation(
                "Fleet sweep width narrowing to {Target} concurrent servers (#2170 knob) — permits retire as in-flight collections finish",
                target);
            _ = Task.Run(() => AbsorbSweepPermitsAsync(gate, stoppingToken), stoppingToken);
        }
    }

    /// <summary>
    /// The single sweep-gate absorber (#2170): takes permits out of circulation until the absorbed count reaches the desired
    /// count, re-checking the target around every wait so a permit granted after a widening is handed back.
    /// </summary>
    private async Task AbsorbSweepPermitsAsync(SemaphoreSlim gate, CancellationToken stoppingToken)
    {
        try
        {
            while (true)
            {
                lock (_gateLock)
                {
                    if (_gateAbsorbed >= _gateDesiredAbsorb)
                    {
                        _gateAbsorberRunning = false;
                        return;
                    }
                }

                await gate.WaitAsync(stoppingToken).ConfigureAwait(false);

                var giveBack = false;
                lock (_gateLock)
                {
                    if (_gateAbsorbed >= _gateDesiredAbsorb)
                    {
                        /* Widened while we waited — this permit is no longer surplus. */
                        _gateAbsorberRunning = false;
                        giveBack = true;
                    }
                    else
                    {
                        _gateAbsorbed++;
                    }
                }

                if (giveBack)
                {
                    gate.Release();
                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            /* Shutdown — the gate goes away with the process. */
            lock (_gateLock)
            {
                _gateAbsorberRunning = false;
            }
        }
    }

    /// <summary>
    /// The #2022 backfill tick: at most one Query Store backfill slice per connected server per interval, sequentially.
    /// Takes no per-server CollectionGate, so backfill never delays live collection.
    /// </summary>
    private async Task RunQueryStoreBackfillLoopAsync(QueryStoreBackfill backfill, List<ServerLoopState> servers, Func<bool> backfillEnabled, CancellationToken stoppingToken)
    {
        /* #2167: transition-logged so a store-config flip is visible in the log exactly once per state
           change, not once per idle cycle. */
        var lastEnabled = true;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(s_queryStoreBackfillInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            /* #2167: the off switch (config_service.query_store_backfill_enabled, V58) — read live each
               cycle via the store-reload seam, so an operator can stop a runaway drain (a freshly restored
               catalog on a cross-region server) without a restart and without touching plan capture. The
               loop keeps ticking while disabled: a re-enable takes effect on the next cycle. */
            var enabled = backfillEnabled();
            if (enabled != lastEnabled)
            {
                _logger.LogInformation(
                    enabled
                        ? "query_store backfill re-enabled via config — resuming on the next cycle"
                        : "query_store backfill DISABLED via config (config_service.query_store_backfill_enabled) — loop idling, in-flight slices finish and no new ones start");
                lastEnabled = enabled;
            }

            if (!enabled)
            {
                continue;
            }

            List<ServerRuntime> runtimes;
            lock (_serversLock)
            {
                runtimes = servers
                    .Where(s => s.Runtime is not null)
                    .Select(s => s.Runtime!)
                    .ToList();
            }

            foreach (var runtime in runtimes)
            {
                if (stoppingToken.IsCancellationRequested)
                {
                    return;
                }

                /* #2148 parity (review catch on the Lite fix): a slice that WEDGES — not throws — used
                   to hold this foreach forever, stalling backfill for the entire fleet with the
                   exception armor below intact. Per-SERVER abandonable steps, so one wedged server is
                   abandoned (loudly) and quarantined until its task actually dies, while every other
                   server's backfill continues. The deadline is a generous multiple of a healthy slice
                   (statement timeout 60s + store writes), so an abandonment is a defect signal. */
                /* #2165: the other half of the gate. Held for the WHOLE slice — which has to mean PAST an
                   abandonment, because that is the one outcome where the statement is genuinely still running
                   on the server and the tick must keep yielding to it. So the lease is HANDED to the step
                   (holdUntilStepEnds) rather than scoped here: a `using` in this loop body releases at the end
                   of the ITERATION, which opened the gate the instant the deadline handed control back and let
                   the tick start its own Query Store collection beside the still-running slice — the #2165
                   overlap, restored by the one case #2148 exists to survive. The step disposes the lease
                   exactly once on every outcome, the moment its own in-flight guard clears, so the gate and
                   the quarantine now open together. Zero-wait, so a tick already collecting simply defers this
                   server's slice to the next five-minute cycle. */
                var gate = _queryStoreGates.GetOrAdd(runtime.ServerId, static _ => new QueryStoreServerGate()).TryAcquire();
                if (gate is null)
                {
                    _logger.LogInformation(
                        "query_store backfill slice on '{Server}' deferred — the tick's Query Store collection is running (#2165)",
                        runtime.Config.DisplayName);
                    continue;
                }

                var step = _backfillSliceSteps.GetOrAdd(runtime.ServerId, static _ => new AbandonableStep());
                var result = await step.RunAsync(
                    () => backfill.RunServerSliceAsync(runtime, stoppingToken),
                    BackfillSliceDeadline,
                    onLateFault: ex => _logger.LogError(ex,
                        "query_store backfill slice on '{Server}' faulted AFTER being abandoned — this is the wedge's own exception (#2148)",
                        runtime.Config.DisplayName),
                    holdUntilStepEnds: gate,
                    cancellationToken: stoppingToken);

                switch (result.Outcome)
                {
                    case AbandonableStepOutcome.Cancelled:
                        return;
                    case AbandonableStepOutcome.Faulted when result.Exception is OperationCanceledException:
                        return;
                    case AbandonableStepOutcome.Faulted:
                        /* One server's slice failing (unreachable, permissions, a mid-tick disconnect) is
                           that server's problem for this tick; the loop and the rest of the fleet continue. */
                        _logger.LogWarning("query_store backfill slice on '{Server}' failed: {Message}",
                            runtime.Config.DisplayName, result.Exception!.Message);
                        break;
                    case AbandonableStepOutcome.Abandoned:
                        _logger.LogError(
                            "query_store backfill slice on '{Server}' exceeded {Deadline}s and was ABANDONED — " +
                            "the fleet's backfill continues; this server's backfill is quarantined until the " +
                            "wedged task ends. Defect signal: report with this log (#2148).",
                            runtime.Config.DisplayName, (int)BackfillSliceDeadline.TotalSeconds);
                        break;
                    case AbandonableStepOutcome.SkippedStillRunning:
                        /* Defence in depth since the gate started outliving abandonment: the guard is only
                           ever held by a run whose lease has not been released yet, so the acquire above
                           refuses first and this loop no longer reaches here. Kept because it is the honest
                           report if that ever stops being true. */
                        _logger.LogError(
                            "query_store backfill slice on '{Server}' skipped — a previously-abandoned slice is still wedged (#2148).",
                            runtime.Config.DisplayName);
                        break;
                }
            }
        }
    }

    /// <summary>
    /// #2165: per-server gates shared by the tick's Query Store pass and the backfill slice, so heavy QS text extraction never
    /// overlaps on one server. Both loops must resolve the same instance (pinned by a test).
    /// </summary>
    private readonly ConcurrentDictionary<int, QueryStoreServerGate> _queryStoreGates = new();

    /// <summary>#5003: which collector failures have already had their stack written to the service log since this
    /// process started. Read and written by every concurrent collector run, so it is a concurrent table inside.</summary>
    private readonly CollectorFaultStackLog _collectorFaultStacks = new();

    /// <summary>
    /// #2717: one <see cref="DetachedCollectorGate"/> per (server, collector) for collectors fired detached from
    /// <see cref="RunDueCollectorsAsync"/>, except query_store, which keeps <see cref="_queryStoreGates"/> to also exclude backfill.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string CollectorName), DetachedCollectorGate> _detachedCollectorGates = new();

    /// <summary>
    /// #4999: drops every slot in <see cref="_detachedCollectorGates"/> held under this server id on removal. An added-back server
    /// reuses the id, and a leftover slot would make its first daily run skip, costing a day. A run already past its slot is not
    /// stopped, so the new state's first run can overlap it once.
    /// </summary>
    private void ForgetDetachedRunSlots(int serverId)
    {
        foreach (var key in _detachedCollectorGates.Keys)
        {
            if (key.ServerId == serverId)
            {
                _detachedCollectorGates.TryRemove(key, out _);
            }
        }
    }

    /// <summary>
    /// #4938: the effective interval, in minutes, from which a collector counts as daily and runs detached from its server's
    /// sequential pass (<see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/>).
    /// </summary>
    internal const int DailyCollectorIntervalMinutes = SweepPressureReport.DailyCollectorIntervalMinutes;

    /// <summary>
    /// #4938: the most detached daily runs at once across the fleet. Each holds a monitored-server and a store connection for
    /// its whole run. A run over the cap waits and is never dropped. #4999: the store pool bounds it too, see
    /// <see cref="DailyRunCapFor"/>.
    /// </summary>
    internal const int MaxConcurrentDailyRuns = 16;

    /// <summary>
    /// #4999: store pool connections the daily-run cap leaves for MCP tools, web viewer and alert reads. A ruled round number,
    /// not a measured peak: a waiting daily run costs nothing, a read waiting for a connection is a visible stall.
    /// </summary>
    internal const int DailyRunPoolReserve = 8;

    /// <summary>
    /// #4999: how many detached daily runs may go at once: the smaller of <see cref="MaxConcurrentDailyRuns"/> and
    /// (pool size - sweep width - <see cref="DailyRunPoolReserve"/>), never below one. A null pool size (pooling off) gives the ceiling.
    /// </summary>
    internal static int DailyRunCapFor(int? poolMaxSize, int sweepWidth)
    {
        if (poolMaxSize is not { } poolMax)
        {
            return MaxConcurrentDailyRuns;
        }

        return (int)Math.Clamp((long)poolMax - sweepWidth - DailyRunPoolReserve, 1, MaxConcurrentDailyRuns);
    }

    /// <summary>
    /// #10164: the most servers the two alert passes evaluate at once between them.
    /// </summary>
    internal const int MaxAlertPassBudget = 16;

    /// <summary>
    /// #5479, #10164: how many servers the self-alert step and engine pass evaluate at once between them. Pool - sweep width -
    /// daily-run cap (<see cref="DailyRunCapFor"/>) - half of <see cref="DailyRunPoolReserve"/>, floored at that half, capped at
    /// <see cref="MaxAlertPassBudget"/> and the sweep width. A null pool size (pooling off) gives the sweep width capped at the floor.
    /// </summary>
    internal static int SelfAlertPassWidthFor(int? poolMaxSize, int sweepWidth)
    {
        var sweep = StoreConfigProvider.ClampConcurrentSweeps(sweepWidth);
        var share = DailyRunPoolReserve / 2;
        if (poolMaxSize is not { } poolMax)
        {
            return Math.Min(sweep, share);
        }

        var headroom = (long)poolMax - sweep - DailyRunCapFor(poolMax, sweep) - share;
        return (int)Math.Min(sweep, Math.Clamp(headroom, share, MaxAlertPassBudget));
    }

    /// <summary>
    /// #5642: how many servers the engine's alert reads (and the pileup finding) run at once. The two single-flight passes
    /// overlap when an engine pass outlasts a cadence, so they split the <see cref="SelfAlertPassWidthFor"/> budget: this takes
    /// half (at least one), <see cref="SelfAlertStepWidthFor"/> the rest.
    /// </summary>
    internal static int AlertEnginePassWidthFor(int? poolMaxSize, int sweepWidth) =>
        Math.Max(1, SelfAlertPassWidthFor(poolMaxSize, sweepWidth) / 2);

    /// <summary>#5642: how many servers the self-alert step (Collection Stopped and its siblings, the custom rules) runs
    /// at once: what <see cref="AlertEnginePassWidthFor"/> leaves of the <see cref="SelfAlertPassWidthFor"/> budget.</summary>
    internal static int SelfAlertStepWidthFor(int? poolMaxSize, int sweepWidth) =>
        Math.Max(1, SelfAlertPassWidthFor(poolMaxSize, sweepWidth) - AlertEnginePassWidthFor(poolMaxSize, sweepWidth));

    /// <summary>
    /// #4999: the most connections the store's data source will hold open, read from its connection string (the operator's
    /// <c>Maximum Pool Size</c>, else Npgsql's default). Null when the data source is null or pooling is off.
    /// </summary>
    internal static int? StorePoolMaxSize(NpgsqlDataSource? dataSource)
    {
        if (dataSource is null)
        {
            return null;
        }

        try
        {
            var builder = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
            return builder.Pooling ? builder.MaxPoolSize : null;
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    /// <summary>
    /// #4938, #4999: the permits behind the daily-run cap. A limiter of its own because <see cref="DetachedCollectorGate"/> is
    /// try-only (a held slot means skip this tick). A daily run takes its (server, collector) slot first and waits here second.
    /// <see cref="ApplyDailyRunCap"/> sets the cap the store pool allows.
    /// </summary>
    private readonly DailyRunLimiter _dailyRunPermits = new(MaxConcurrentDailyRuns);

    /// <summary>Test hook (#4999): how many detached daily runs may go at once right now.</summary>
    internal int DailyRunCap => _dailyRunPermits.Cap;

    /// <summary>Test hook (#4999): how many detached daily runs hold a permit right now.</summary>
    internal int DailyRunsHoldingPermits => _dailyRunPermits.InUse;

    /// <summary>
    /// #4999: whether <see cref="ApplyDailyRunCap"/> has logged the cap yet. The first call says what the cap is
    /// at start, every later one only when it moved.
    /// </summary>
    private bool _dailyRunCapLogged;

    /// <summary>
    /// #4999: sets the daily-run cap from the store pool and sweep width (<see cref="DailyRunCapFor"/>) and logs the effective cap
    /// at start and on each change. Runs already going keep their permits when the cap narrows, and a widening starts the waiting runs.
    /// </summary>
    internal void ApplyDailyRunCap(int? poolMaxSize, int sweepWidth)
    {
        _storePoolMaxSize = poolMaxSize;
        var cap = DailyRunCapFor(poolMaxSize, sweepWidth);
        var changed = _dailyRunPermits.SetCap(cap);
        if (_dailyRunCapLogged && !changed)
        {
            return;
        }

        _dailyRunCapLogged = true;
        _logger.LogInformation(
            "Daily collectors run at most {Cap} at a time: the smaller of {Ceiling} and the store's connection pool " +
            "({Pool}) minus the sweep width ({Width}) minus {Reserve} kept free for reads, and at least 1 (#4999)",
            cap, MaxConcurrentDailyRuns, poolMaxSize?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unbounded", sweepWidth, DailyRunPoolReserve);
    }

    /// <summary>
    /// #4938, #4999: the detached runs that have not finished, so a shutdown can wait for them as it does for the per-server
    /// bodies. A run removes itself when it ends.
    /// </summary>
    private readonly ConcurrentDictionary<Task, byte> _detachedRuns = new();

    /// <summary>Test hook and shutdown-drain input (#4938, #4999): the detached runs that have not finished, daily and by name.</summary>
    internal IReadOnlyCollection<Task> InFlightDetachedRuns => _detachedRuns.Keys.ToArray();

    /// <summary>
    /// #4999: the detached runs executing now, one per (server, collector), read by <see cref="WatchDailyRuns"/> each sweep tick.
    /// A daily run is added once it holds its permit, so queue time never counts as a hang (<see cref="ClassifySweepEpisode"/>).
    /// Added after the single-flight gate and removed before it releases.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string CollectorName), DailyRunWatch> _dailyRunWatches = new();

    /// <summary>
    /// #4999: starts watching one detached run that is now executing: a daily run that just took its permit
    /// (<paramref name="holdsPermit"/>), or a run detached by name, which takes none. Dispose the result when the run ends.
    /// </summary>
    private DailyRunWatch BeginDailyRunWatch(string serverName, int serverId, string collectorName, bool holdsPermit)
    {
        var watch = new DailyRunWatch(serverId, serverName, collectorName, holdsPermit, DateTime.UtcNow, EndDailyRunWatch);
        _dailyRunWatches[(serverId, collectorName)] = watch;
        return watch;
    }

    /// <summary>
    /// #4999: stops watching a detached run that ended, removing only that run's own entry, and says so when the
    /// watchdog had already warned about it, the way a sweep body's resolution is logged.
    /// </summary>
    private void EndDailyRunWatch(DailyRunWatch watch)
    {
        _dailyRunWatches.TryRemove(new KeyValuePair<(int ServerId, string CollectorName), DailyRunWatch>(
            (watch.ServerId, watch.CollectorName), watch));
        if (!watch.Warned)
        {
            return;
        }

        var elapsedSeconds = (DateTime.UtcNow - watch.StartedUtc).TotalSeconds;
        if (watch.HoldsPermit)
        {
            _logger.LogInformation(
                "[{Server}] {Collector} daily run completed after {Elapsed:F0}s of execution",
                watch.ServerName, watch.CollectorName, elapsedSeconds);
        }
        else
        {
            _logger.LogInformation(
                "[{Server}] {Collector} run completed after {Elapsed:F0}s of execution",
                watch.ServerName, watch.CollectorName, elapsedSeconds);
        }
    }

    /// <summary>
    /// #4999: seconds a detached run may execute before <see cref="WatchDailyRuns"/> reports it. Longer than
    /// <see cref="SweepWatchdogSeconds"/> because detached runs are the slow end of the catalog (database_config, query_store).
    /// No command deadline can measure it: a run issues many commands, each with its own deadline.
    /// </summary>
    internal const int DailyRunWatchdogSeconds = 15 * 60;

    /// <summary>
    /// #4999: the hang watchdog for detached runs, called once per sweep tick. A run executing for
    /// <see cref="DailyRunWatchdogSeconds"/> or more gets one Warning naming its server and collector.
    /// Returns how many runs it warned about, for the test.
    /// </summary>
    internal int WatchDailyRuns(DateTime nowUtc)
    {
        var warned = 0;
        foreach (var watch in _dailyRunWatches.Values)
        {
            var runningSeconds = (nowUtc - watch.StartedUtc).TotalSeconds;
            if (watch.Warned || runningSeconds < DailyRunWatchdogSeconds)
            {
                continue;
            }

            watch.MarkWarned();
            warned++;
            if (watch.HoldsPermit)
            {
                _logger.LogWarning(
                    "[{Server}] {Collector} daily run has not completed after {Elapsed:F0}s of execution - it keeps one of the {Cap} daily-run permits and its next run is skipped until it ends (#4999)",
                    watch.ServerName, watch.CollectorName, runningSeconds, _dailyRunPermits.Cap);
            }
            else
            {
                /* A run detached by name takes no daily-run permit, so the line does not say it keeps one. */
                _logger.LogWarning(
                    "[{Server}] {Collector} run has not completed after {Elapsed:F0}s of execution - its next run is skipped until it ends (#4999)",
                    watch.ServerName, watch.CollectorName, runningSeconds);
            }
        }

        return warned;
    }

    /// <summary>
    /// #4938: whether a collector with <paramref name="effectiveIntervalMinutes"/> is a daily one and runs detached
    /// (<see cref="DailyCollectorIntervalMinutes"/>). Takes the effective interval, where an on-load collector's 0 is its daily recapture.
    /// </summary>
    internal static bool IsDailyInterval(int effectiveIntervalMinutes) =>
        SweepPressureReport.IsDailyInterval(effectiveIntervalMinutes);

    /// <summary>
    /// #4938, #4999: whether a finished run's cost goes into the sweep body's peer high-water mark (#2864). A detached run ends
    /// long after its dispatching body and would make it read as slow peers. Keyed on <see cref="RanDetached"/>, not the budget.
    /// </summary>
    internal static bool FoldsIntoSweepPeerMark(string collectorName, bool detachedDaily) =>
        !RanDetached(collectorName, detachedDaily) && !CollectorCatalog.HasWallClockBudget(collectorName);

    /// <summary>
    /// #4999: whether this run ran detached from the sweep body: a daily collector's scheduled run
    /// (<paramref name="detachedDaily"/>) or one detached by name (<see cref="IsDetachedByName"/>).
    /// </summary>
    internal static bool RanDetached(string collectorName, bool detachedDaily) =>
        detachedDaily || IsDetachedByName(collectorName);

    /// <summary>
    /// #4999: folds a finished run's SQL time into the sweep body's peer high-water mark when
    /// <see cref="FoldsIntoSweepPeerMark"/> says it counts. Separate from the run so a test can watch the mark itself.
    /// </summary>
    internal static void FoldIntoSweepPeerMark(ServerLoopState server, string collectorName, bool detachedDaily, long sqlMs)
    {
        if (FoldsIntoSweepPeerMark(collectorName, detachedDaily))
        {
            server.SweepPeerMaxMs = (int)Math.Min(int.MaxValue, Math.Max(server.SweepPeerMaxMs, sqlMs));
        }
    }

    /// <summary>
    /// #4938, #4999: keeps a detached run in <see cref="InFlightDetachedRuns"/> until it ends. The removal is attached after the
    /// add, so a run that finished in between is still removed.
    /// </summary>
    private void TrackDetachedRun(Task run)
    {
        if (run.IsCompleted)
        {
            return;
        }

        _detachedRuns.TryAdd(run, 0);
        _ = run.ContinueWith(
            static (finished, state) => ((ConcurrentDictionary<Task, byte>)state!).TryRemove(finished, out _),
            _detachedRuns,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// #5985: the shutdown drain's query-tag step. Waits briefly for the map pass in flight, then flushes the buffer once more
    /// under <see cref="QueryTagSightingBuffer.ShutdownFlushLimit"/> because the service's token is already cancelled. Never
    /// throws. Sightings a store that is going down did not take go to <paramref name="stopNotice"/> (#9794).
    /// </summary>
    internal static async Task DrainQueryTagSightingsAsync(Task? mapPass, QueryTagSightingBuffer sightings, StoreStopNotice? stopNotice = null)
    {
        if (mapPass is { IsCompleted: false })
        {
            await Task.WhenAny(mapPass, Task.Delay(QueryTagSightingBuffer.ShutdownFlushLimit, CancellationToken.None));
        }

        await sightings.FlushOnShutdownAsync(QueryTagSightingBuffer.ShutdownFlushLimit, stopNotice);
    }

    /// <summary>
    /// The shutdown wait (#1553) for <paramref name="inFlight"/> plus the detached runs (#4938, #4999), already cancelled.
    /// Bounded by the drain budget so a hung run cannot hold shutdown open. A method of its own so a test can call it.
    /// </summary>
    internal async Task DrainInFlightAsync(List<Task> inFlight)
    {
        inFlight.AddRange(InFlightDetachedRuns);

        if (inFlight.Count > 0)
        {
            await Task.WhenAny(
                Task.WhenAll(inFlight),
                Task.Delay(s_shutdownDrainBudget, CancellationToken.None));
        }
    }

    /// <summary>
    /// #4938: takes one of the fleet's daily-run permits, waiting when all are in use. Waits on the service's own token, so only
    /// shutdown ends the wait. Logged once at Debug when the wait starts, so a tick that skips behind it adds no line.
    /// </summary>
    private async Task<IDisposable> AcquireDailyRunPermitAsync(ServerLoopState server, string collectorName, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_dailyRunPermits.TryAcquire())
        {
            _logger.LogDebug(
                "  [{Server}] {Collector} is waiting for one of {Cap} daily-run permits (#4938)",
                server.Config.DisplayName, collectorName, _dailyRunPermits.Cap);
            await _dailyRunPermits.AcquireAsync(cancellationToken);
        }

        return new DailyRunPermit(_dailyRunPermits);
    }

    /// <summary>
    /// #4938, #4999: what a detached daily run works on once it has its permit, or <c>null</c> when it must not run.
    /// The wait can last hours, so it re-asks the dispatch's questions against the server as it is now: not removed, connected,
    /// collector still applies (<see cref="CollectorCatalog.AppliesTo(string, CollectorTargetInfo)"/>), schedule enabled, collection
    /// not paused. A run skipped for the pause is put back to due, since nothing else moves its due time when collection resumes.
    /// </summary>
    private ServerRuntime? ReReadAfterPermitWait(ServerLoopState server, string collectorName)
    {
        if (server.Retired || server.Runtime is not { } current)
        {
            return null;
        }

        if (!CollectorCatalog.AppliesTo(collectorName, current.Target)
            || !StoreConfigProvider.ResolveSchedule(collectorName, current.ServerId, _scheduleOverrides).Enabled)
        {
            return null;
        }

        if (!ShouldRunCollection(_paused))
        {
            server.NextDue[collectorName] = DateTime.UtcNow;
            return null;
        }

        return current;
    }

    /// <summary>
    /// #4938: one held daily-run permit. Returns it once and only once, however many times it is disposed, so a
    /// double dispose can never hand a permit back that another run has since taken.
    /// </summary>
    private sealed class DailyRunPermit : IDisposable
    {
        private DailyRunLimiter? _permits;

        public DailyRunPermit(DailyRunLimiter permits) => _permits = permits;

        public void Dispose() => Interlocked.Exchange(ref _permits, null)?.Release();
    }

    /// <summary>
    /// #2219: whether this is the PostgreSQL statement-stats collector, whose success triggers a text refresh. Compares the
    /// collector's declared name, not a literal, so a rename cannot unhook the text path (as <see cref="IsQueryStoreCollector"/>).
    /// </summary>
    internal static bool IsPgStatementStatsCollector(string collectorName) =>
        string.Equals(collectorName, PgStatementStatsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #2165: whether a dispatched collector name is the Query Store collector the gate covers. Compares the collector's declared
    /// name, not a literal, so a rename cannot unhook the gate.
    /// </summary>
    internal static bool IsQueryStoreCollector(string collectorName) =>
        string.Equals(collectorName, QueryStoreCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #2717: whether a dispatched collector name is plan_correction, detached for the bimodal-cost reason of query_store (#2701).
    /// Compares the declared name, as <see cref="IsQueryStoreCollector"/>.
    /// </summary>
    internal static bool IsPlanCorrectionCollector(string collectorName) =>
        string.Equals(collectorName, PlanCorrectionCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #7643: whether a dispatched collector name is schema_objects, detached for the bimodal cost of #2700 (a first baseline
    /// or reconcile reads every database's catalog for minutes). A skipped tick drops nothing: the next pass reads from the stored position.
    /// </summary>
    internal static bool IsSchemaObjectsCollector(string collectorName) =>
        string.Equals(collectorName, SchemaObjectsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>#12809: whether a dispatched collector name is pg_schema_changes, detached like schema_objects: a baseline reads every database's catalog.</summary>
    internal static bool IsPgSchemaChangesCollector(string collectorName) =>
        string.Equals(collectorName, PgSchemaChangesCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>#8798: whether a dispatched collector name is column_stats, detached from the sequential body like schema_objects: a first baseline reads every statistic of every database for minutes. A skipped tick is safe, the next run re-reads whatever STATS_DATE says changed.</summary>
    internal static bool IsColumnStatsCollector(string collectorName) =>
        string.Equals(collectorName, ColumnStatsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>#5640 (H2): the permission fault the attention run records as PERMISSIONS, or null for any other collector and when the ensure was not denied.</summary>
    internal static string? AttentionPermissionFaultFor(string collectorName, ServerLoopState server) =>
        IsAttentionCollector(collectorName) ? server.AttentionXePermissionFault : null;

    /// <summary>
    /// #6893: the ensure failure the deadlock or blocked-process run records instead of reading a session that does not exist, or null for
    /// any other collector and when the last ensure left the session in place.
    /// </summary>
    internal static DarlingXeSessions.XeEnsureFailure? CaptureEnsureFaultFor(string collectorName, ServerLoopState server) =>
        string.Equals(collectorName, DeadlocksCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? server.CaptureEnsure.Deadlock
        : string.Equals(collectorName, BlockedProcessReportCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? server.CaptureEnsure.BlockedProcess
        : null;

    /// <summary>#6893, #7639: the partial note (Azure SQL Database, the create failed in some databases, or the XE session database list matches none) merged onto a successful deadlock, blocked-process or client-timeout run, or null.</summary>
    internal static string? CaptureEnsurePartialNoteFor(string collectorName, ServerLoopState server) =>
        string.Equals(collectorName, DeadlocksCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? server.CaptureEnsure.DeadlockPartialNote
        : string.Equals(collectorName, BlockedProcessReportCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? server.CaptureEnsure.BlockedProcessPartialNote
        : IsAttentionCollector(collectorName) ? server.CaptureEnsure.AttentionPartialNote
        : null;

    internal static bool IsDeadlocksCollector(string collectorName) =>
        string.Equals(collectorName, DeadlocksCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #8528: whether a dispatched collector reads one of the always-on capture sessions (deadlock, blocked process, client timeouts),
    /// the sessions <see cref="EnsureAlwaysOnXeSessionsAsync"/> keeps and the Capture Down self-alert watches.
    /// </summary>
    internal static bool IsCaptureSessionCollector(string collectorName) =>
        IsDeadlocksCollector(collectorName)
        || string.Equals(collectorName, BlockedProcessReportCollector.Instance.Name, StringComparison.OrdinalIgnoreCase)
        || IsAttentionCollector(collectorName);

    /// <summary>
    /// #6893, #7639: the run of a deadlock or blocked-process collector whose last ensure could not create the session. It always
    /// ends by throwing the ensure's failure (PERMISSIONS or SESSION_MISSING). On Azure SQL Database the deadlock read goes first
    /// because the durable telemetry arm needs no session (#2641). A read failure of its own is dropped: the ensure's is the cause.
    /// </summary>
    internal static async Task RaiseCaptureEnsureFaultAsync(
        string collectorName, bool isAzureSqlDb, DarlingXeSessions.XeEnsureFailure captureFault, Func<Task> read, ILogger logger, string serverName)
    {
        Exception captureFailure = captureFault.IsPermission
            ? new DarlingXeSessionDeniedException(captureFault.Message)
            : new DarlingXeSessionMissingException(captureFault.Message);

        if (IsDeadlocksCollector(collectorName) && isAzureSqlDb)
        {
            try
            {
                await read();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogDebug("[{Server}] Deadlock read after a failed ensure: {Message}", serverName, ex.Message);
            }
        }

        throw captureFailure;
    }

    internal static bool IsAttentionCollector(string collectorName) =>
        string.Equals(collectorName, AttentionCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #3754: whether a dispatched collector name is <c>long_query_completions</c>, the one collector whose XE session is
    /// reconciled outside its run (#1496), so only its run reads <see cref="ServerLoopState.LongQueryTraceFault"/>.
    /// </summary>
    internal static bool IsLongQueryCompletionsCollector(string collectorName) =>
        string.Equals(collectorName, LongQueryCompletionsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #3604: whether a dispatched collector name is <c>pg_wait_sampling</c>, detached because its sampler arm holds a connection
    /// for a 30 s window per cycle and would delay every other collector on the target (#2700). The generic gate skips a tick
    /// if a window is still running.
    /// </summary>
    internal static bool IsPgWaitSamplingCollector(string collectorName) =>
        string.Equals(collectorName, PgWaitSamplingCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #4999: whether a collector runs detached by name: query_store (#2700), plan_correction (#2717) and pg_wait_sampling (#3604).
    /// Daily collectors detach by cadence (<see cref="IsDailyInterval"/>), and together they are <see cref="RunsDetached"/>.
    /// The parameter is <c>name</c>: the Lite suite counts calls of the plan_correction predicate spelled with <c>collectorName</c>.
    /// </summary>
    internal static bool IsDetachedByName(string name) =>
        SweepPressureReport.IsDetachedByName(name);

    /// <summary>
    /// #4999: whether a collector's scheduled run leaves its server's sequential pass: detached by name or a daily collector by
    /// cadence over the effective interval. The pass dispatches by it and get_collection_health leaves these collectors out of
    /// its sweep-body roll-up by it.
    /// </summary>
    internal static bool RunsDetached(string name, int effectiveIntervalMinutes) =>
        SweepPressureReport.RunsDetached(name, effectiveIntervalMinutes);

    /// <summary>
    /// #4999: the (server, collector) slot an inline run of a daily collector takes (at-connect run, operator snapshot), so it
    /// never overlaps the detached scheduled run. Returns the lease, <c>null</c> when the slot is held (leave this one out), and
    /// <see cref="DetachedCollectorGate.NotGated"/> for a collector that is not detached or is detached by name, whose slot
    /// <see cref="RunOneAsync"/> takes itself.
    /// </summary>
    private IDisposable? TryTakeInlineDailySlot(int serverId, string collectorName, EffectiveSchedule effective) =>
        RunsDetached(collectorName, CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes))
        && !IsDetachedByName(collectorName)
            ? _detachedCollectorGates.GetOrAdd((serverId, collectorName), static _ => new DetachedCollectorGate()).TryAcquire()
            : DetachedCollectorGate.NotGated;

    /// <summary>
    /// #2219: refreshes this PostgreSQL server's statement text if it is due, and swallows every fault: it runs after the
    /// statistics were logged, so a failure logs once and leaves them intact. Due-ness comes from the store
    /// (<see cref="PgStatementText.IsDueSql"/>, the fetch marker #8988), so a restart does not re-fetch the fleet and two hosts
    /// on one store agree. PostgreSQL only: <c>aurora_stat_statements</c> does not exist elsewhere.
    /// </summary>
    private async Task TryRefreshPgStatementTextAsync(ServerRuntime runtime, CancellationToken cancellationToken)
    {
        if (runtime.Target.Engine != CollectorTargetEngine.PostgreSql)
        {
            return;
        }

        var fetchClock = Stopwatch.StartNew();
        try
        {
            var now = PgStatementText.Naive(DateTime.UtcNow);
            var due = now - PgStatementText.RefreshInterval;

            await using (var isDue = _postgres!.CreateCommand(PgStatementText.IsDueSql))
            {
                isDue.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                isDue.Parameters.AddWithValue(runtime.ServerId);
                isDue.Parameters.AddWithValue(PgStatementText.Naive(due));
                if (await isDue.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return;
                }
            }

            var (queryIds, texts, ownEntries, candidates) = await ReadPgStatementTextAsync(runtime, cancellationToken);
            if (queryIds.Count == 0)
            {
                return;
            }

            /* #8988: the upsert leaves an unchanged row's last_seen alone, so the fetch writes its own marker after it, and the due
               check above reads that marker. */
            var written = await PgStatementText.WriteFetchAsync(
                _postgres!, runtime.ServerId, queryIds, texts, ownEntries, candidates, now,
                ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken);

            _logger.LogInformation(
                "  [{Server}] pg_statement_text => {Fetched} statement text(s) fetched, {Written} written (#2219)",
                runtime.Config.DisplayName, queryIds.Count, written);

            /* #5320: a refresh that worked writes a SUCCESS row under the same name the failure row uses. Collection
               health bands a name from the counts of its rows and the age of its newest success, so a name that
               only ever wrote errors would read failing until the error aged out of the window, whatever the
               refreshes after it did. The row carries the rows fetched (not the rows written, which is 0 on a pass that finds
               every text unchanged: health reads three zero-row SUCCESS runs after a productive one as a collector that stopped,
               and this refresh runs hourly) and the fetch-plus-store time; a due check that finds nothing due, and a fetch that
               returns no statements, write none. */
            await DarlingObservability.LogCollectionAsync(
                _postgres!, runtime, PgStatementText.CollectorName, "SUCCESS", queryIds.Count, fetchClock.ElapsedMilliseconds, 0,
                errorMessage: null,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: null, _logger, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Deliberately broad — see the summary. The statistics for this cycle are already stored and logged;
               losing their text is not worth failing the sweep over. */
            _logger.LogWarning(
                "  [{Server}] pg_statement_text refresh failed, statistics are unaffected: {Message} (#2219)",
                runtime.Config.DisplayName, ex.Message);

            /* #5320: the failure is also an ERROR row in the collection log under the text fetch's own name, so a
               fetch that keeps timing out on the target shows in collection health instead of only in the service
               log. The statistics run's own row stays as it was written: its data was collected. */
            await DarlingObservability.LogCollectionAsync(
                _postgres!, runtime, PgStatementText.CollectorName, "ERROR", 0, fetchClock.ElapsedMilliseconds, 0,
                PgStatementText.DescribeFailure(ex),
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: null, _logger, cancellationToken);
        }
    }

    /// <summary>
    /// Reads <c>(queryid, query)</c> from the monitored PostgreSQL server with <c>showtext = true</c> (#2219), capped and ordered
    /// by total execution time so a catalog larger than the cap keeps the text of the queries people look at.
    /// #2651: the source is chosen by flavor, since off Aurora the text table is not populated.
    /// </summary>
    internal static async Task<(List<long> QueryIds, List<string> Texts, List<string?> OwnEntries, List<string?> Candidates)> ReadPgStatementTextAsync(
        ServerRuntime runtime, CancellationToken cancellationToken)
    {
        var queryIds = new List<long>();
        var texts = new List<string>();
        /* #7567: per queryid, the JSON list of {"u", "d"} entries whose text carries the service's marker or has the shape of its statements (#7681), or null. */
        var ownEntries = new List<string?>();
        /* #7681: per queryid, the {"u", "d"} pairs of the login's entries that are still unmarked in pg_stat_statements, so the upsert keeps a
           pair an earlier fetch learned while its entry is still there (the shape registry is empty after a restart). */
        var candidates = new List<string?>();

        /* The upsert keys on (server_id, queryid) and a batch carrying one queryid twice does not lose one
           row - PostgreSQL aborts the whole statement with 21000, so the non-duplicate rows are lost with
           it. Both source arms already dedupe in SQL, which is where it belongs: the fetch knows which
           duplicate is the costliest and can order for it. This is the backstop, here because the bug being
           fixed WAS a source arm missing that dedupe - #2651 added the vanilla arm with it and left the
           Aurora arm (#2284) without, and for a week every Aurora server stored no text at all. A third
           source can make the same omission; this is the one place all of them funnel through.

           Keep-first is deliberate rather than arbitrary: both arms rank costliest-first, so the first
           occurrence of a queryid is the row the SQL already chose. */
        var seen = new HashSet<long>();

        await using var connection = PostgresTargetProvider.CreatePinnedConnection(runtime.ConnectionString);
        await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);

        /* #6143: the view and the Aurora function are named by the schema read on this connection, as the collectors
           name them, never by public. */
        var schemas = new CollectorContext
        {
            ServerId = runtime.ServerId,
            ServerName = runtime.Config.DisplayName,
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = runtime.Target,
        };
        await DarlingCollectorRunner.ResolvePgExtensionSchemasAsync(
            schemas, PgStatementStatsCollector.Instance, connection, logger: null, cancellationToken);
        /* #9062: inside a transaction that starts with a local work_mem statement (see PgReadWorkMem), so the function's tuplestore, the
           sort and the windows stay in memory. This read runs hourly, so the BEGIN and ROLLBACK it adds to the target's statistics are
           two entries a call; the minute read sends its setting in its own command instead. The cap is a positional parameter, and
           Npgsql does not split a command that has one, so the setting cannot ride in the same command here. */
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var setting = new Npgsql.NpgsqlCommand(
            PerformanceMonitor.Collectors.PgOwnStatement.Mark(PgReadWorkMem.SetSql(PgReadWorkMem.StatementTextBytesPerEntry)),
            connection, transaction) { CommandTimeout = PgStatementText.FetchCommandTimeoutSeconds })
        {
            await setting.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var command = new Npgsql.NpgsqlCommand(
            PerformanceMonitor.Collectors.PgOwnStatement.Mark(
                PgStatementText.FetchSqlFor(runtime.Target.IsAurora, runtime.Target.PostgresMajorVersion, schemas)),
            connection, transaction) { CommandTimeout = PgStatementText.FetchCommandTimeoutSeconds };
        command.Parameters.AddWithValue(PgStatementTextRowCap);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1))
            {
                continue;
            }

            var queryId = reader.GetInt64(0);
            if (!seen.Add(queryId))
            {
                continue;
            }

            queryIds.Add(queryId);
            texts.Add(reader.GetString(1));
            /* #7681: an entry the old, unmarked statement created has no marker in its stored text; the fetch also returns the
               service's login's unmarked entries, and the ones whose text has the shape of a statement this process sends join. */
            var candidateEntries = reader.IsDBNull(3) ? null : reader.GetString(3);
            ownEntries.Add(PgStatementText.WithMatchedEntries(reader.IsDBNull(2) ? null : reader.GetString(2), candidateEntries));
            candidates.Add(PgStatementText.CandidatePairs(candidateEntries));
        }

        return (queryIds, texts, ownEntries, candidates);
    }

    /// <summary>#2219: the row cap for one text fetch — comfortably above PostgreSQL's default
    /// <c>pg_stat_statements.max</c> of 5,000, so a normally-configured instance is never truncated, while a
    /// pathologically raised setting cannot turn one fetch into an unbounded transfer.</summary>
    private const int PgStatementTextRowCap = 10_000;

    /// <summary>#2148: per-server abandonment guards for the backfill loop — keyed by ServerId so a
    /// removed-and-re-added server reuses its guard (harmless), and a wedged server never blocks its
    /// neighbors. Never pruned: one small object per server ever monitored, bounded by fleet size.</summary>
    private readonly ConcurrentDictionary<int, AbandonableStep> _backfillSliceSteps = new();

    /// <summary>#2148: the hard ceiling one server's backfill slice may hold the fleet loop — a healthy
    /// slice is one 60s-capped statement plus store writes.</summary>
    private static readonly TimeSpan BackfillSliceDeadline = TimeSpan.FromSeconds(300);

    /// <summary>
    /// #9392: runs one background pass and says whether its loop should go on. A pass that ends because the service is stopping
    /// (a cancelled token, or a dependency the host disposed first) returns false and logs nothing. Any other failure is logged
    /// at Warning with <paramref name="failureMessage"/> and the loop goes on.
    /// </summary>
    internal static async Task<bool> RunDaemonPassAsync(
        ILogger logger, Func<Task> pass, string failureMessage, CancellationToken stoppingToken)
    {
        try
        {
            await pass();
            return true;
        }
        catch (Exception ex) when (IsStopping(ex, stoppingToken))
        {
            return false;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "{Failure}", failureMessage);
            return true;
        }
    }

    /// <summary>
    /// #9392: what a stop leaves behind is not a fault: a cancellation, a disposed object (bare or wrapped one level, as Npgsql
    /// throws it), or the server going away (SQLSTATE 57P01, 57P02 or 57P03).
    /// </summary>
    internal static bool IsStopping(Exception ex, CancellationToken stoppingToken) =>
        AnalysisShutdown.IsExpectedAbandon(ex, stoppingToken);

    /// <summary>
    /// The command plane's poll loop, run beside the collection sweep. Each tick drains every pending command so a burst is not
    /// throttled to one per tick. The executor reports a per-command failure on the row.
    /// </summary>
    private async Task RunCommandLoopAsync(DarlingCommandExecutor executor, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                /* Robustness (Stage 2 follow-up): before draining the queue, reclaim any command left
                   in_progress by a crashed/restarted service instance so a Viewer polling it is not stranded
                   forever. Cheap (an indexed UPDATE matching nothing in the normal case) and safe to run
                   every tick — the 5-minute staleness margin can never catch a merely-slow live command. A
                   reclaimed row is marked terminal 'failed' (not re-queued), so the drain below never re-runs
                   a non-idempotent command; see DarlingCommandExecutor.ReclaimStaleCommandsSql. */
                await executor.ReclaimStaleCommandsAsync(stoppingToken);

                while (await executor.PollOnceAsync(stoppingToken))
                {
                    if (stoppingToken.IsCancellationRequested)
                    {
                        return;
                    }
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception ex) when (IsStopping(ex, stoppingToken))
            {
                return;
            }
            catch (Exception ex)
            {
                /* Belt-and-suspenders: PollOnceAsync already swallows its own failures, but a truly
                   unexpected throw must not kill the loop. */
                _logger.LogWarning("Command loop tick failed: {Message}", ex.Message);
            }

            try
            {
                await Task.Delay(s_commandPollInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// #5632: every <see cref="s_investigationSweepInterval"/>, expires lapsed leases and old requests through
    /// <see cref="InvestigationDispatchCore.SweepOnceAsync"/> (#5820). Honors the service pause.
    /// </summary>
    private async Task RunInvestigationSweepLoopAsync(InvestigationRequestStore store,
        PerformanceMonitor.Darling.Service.Investigations.InvestigationEventDelivery events,
        PerformanceMonitor.Darling.Service.Investigations.DarlingDeadlockRollup deadlockRollup,
        PerformanceMonitor.Darling.Service.ChangeWatch.ChangeWatchPass changeWatchPass, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (ShouldRunCollection(_paused))
            {
                /* #6234: its own try, like the passes below. */
                if (!await RunDaemonPassAsync(_logger, () => changeWatchPass.RunOnceAsync(stoppingToken),
                        "Change watch pass failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }

                /* #6005: the deadlock digest, once per 4-hour bucket; its own try, like the two below. */
                if (!await RunDaemonPassAsync(_logger, () => deadlockRollup.RunDigestAsync(stoppingToken),
                        "Deadlock digest failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }

                if (!await RunDaemonPassAsync(_logger, () => InvestigationDispatchCore.SweepOnceAsync(store, _logger, stoppingToken),
                        "Investigation sweep failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }

                /* #6003: its own try, so a failed sweep still delivers what is already journaled, and the reverse. */
                if (!await RunDaemonPassAsync(_logger, () => events.RunOnceAsync(stoppingToken),
                        "Investigation event delivery failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }
            }

            try
            {
                await Task.Delay(s_investigationSweepInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// #6001: every <see cref="s_investigationEvidenceInterval"/>, freezes the evidence of the High CPU requests that still need
    /// it, from the store's own rows. Honors the service pause, and a failed pass is logged and retried next tick.
    /// </summary>
    private async Task RunInvestigationEvidenceLoopAsync(
        PerformanceMonitor.Darling.Service.Investigations.InvestigationEvidenceCapture capture, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (ShouldRunCollection(_paused))
            {
                if (!await RunDaemonPassAsync(_logger, () => capture.CaptureOnceAsync(stoppingToken),
                        "Investigation evidence capture failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }
            }

            try
            {
                await Task.Delay(s_investigationEvidenceInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// #5654: the external alert drain's loop. While paused a tick does nothing, so rows that waited out a pause expire on the
    /// first pass after the resume. With the master switch off a pass still expires and reaps but claims and sends nothing.
    /// </summary>
    private async Task RunExternalAlertLoopAsync(ExternalAlertDrain drain, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            if (ShouldRunCollection(_paused))
            {
                if (!await RunDaemonPassAsync(_logger, async () =>
                    {
                        var pass = await drain.RunPassAsync(stoppingToken);
                        if (pass.Claimed > 0 || pass.Expired > 0)
                        {
                            _logger.LogInformation(
                                "External alerts: claimed {Claimed} (delivered {Delivered}, muted {Muted}, no channel {NoChannel}, retry {Retried}, failed {Failed}, ignored {Ignored}, interrupted {Interrupted}), expired {Expired}",
                                pass.Claimed, pass.Delivered, pass.Muted, pass.NoChannel,
                                pass.Retried, pass.Failed, pass.Ignored, pass.Interrupted, pass.Expired);
                        }
                    },
                    "External alert pass failed; it is tried again next pass", stoppingToken))
                {
                    return;
                }
            }

            try
            {
                await Task.Delay(s_externalAlertInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// #8978: sets both trigram index trackers to the options as resolved from <paramref name="config"/> (the store's value when its column
    /// holds one, else darling.json's) and records which, for get_store_metrics. Called after each store config load is applied.
    /// </summary>
    internal static void ConfigureTrigramIndexTrackers(DarlingConfig config)
    {
        QueryTextTrigramIndexTracker.Shared.Configure(
            config.QueryTextTrigramIndexResolved, DarlingConfig.TrigramIndexOptionSource(config.QueryTextTrigramIndexStoreValue));
        QueryStoreTextTrigramIndex.SharedTracker.Configure(
            config.QueryStoreTextTrigramIndexResolved, DarlingConfig.TrigramIndexOptionSource(config.QueryStoreTextTrigramIndexStoreValue));
    }

    /// <summary>
    /// Applies a control-plane reload at the top of a sweep, never mid-collection. An unreachable store is a no-op. Returns the
    /// applied <c>config_version</c>, or null so the caller holds the watermark back. <c>LoadViewAsync</c> is the atomic gate
    /// (all five <c>config</c> rows under one try/catch). Each later step isolates its failure, so a retry is idempotent.
    /// </summary>
    internal async Task<long?> ReloadFromStoreAsync(
        StoreConfigProvider provider, DarlingConfig config, List<ServerLoopState> servers,
        MuteRuleService muteRuleService, DarlingCollectorRunner runner, CancellationToken cancellationToken)
    {
        var view = await provider.LoadViewAsync(config, cancellationToken);
        if (view is null)
        {
            return null;
        }

        StoreConfigProvider.ApplyToConfig(config, view);
        _collectorState.SigningStatus.Publish(config.Webhooks, config.NotificationRoutes, DateTime.UtcNow); // #5998: presence and dates for the web page, no key text
        DarlingSmtpWarning.Log(config.Smtp, _logger); // the reloaded SMTP settings, same warning as at start
        /* #8978: a store write to a trigram index option shows in get_store_metrics now; the pass acts on it at its next pass. */
        ConfigureTrigramIndexTrackers(config);
        /* #1560/#1562: the MCP + web host supervisors pick these up within their poll interval — the viewer's
           Settings toggles round-trip to a live start/stop/rebind with no service restart. */
        _mcpState.Publish(config.Mcp.Enabled, config.Mcp.Port);
        _webState.Publish(config.Web.Enabled, config.Web.Port);

        /* #2918: the compose statement_timeout lives on the ROLES, not in a query, so unlike every other
           knob above it does not go live just by landing in the held config — a reload used to observe the
           new value and leave the roles on whatever the last service start wrote. Re-assert it here, but
           ONLY on a real change: a config_version bump fires on any config_service or schedule write, and
           this is a catalog write. Gated exactly as startup provisioning is (managed + Windows, or the compose
           store this process provisioned, #3914), because that is where these roles are known to exist — any
           other store provisions them out-of-band through tools/provision-roles.sql and names them itself, so
           ALTER ROLE viewer here would be guessing.
           The baseline advances only on SUCCESS, so a failed attempt retries on the next reload rather
           than being recorded as applied. */
        if (_postgres is not null
            && DarlingManagedRoles.ShouldReassertComposeStatementTimeout(
                view.ComposeStatementTimeoutSeconds, _appliedComposeStatementTimeoutSeconds,
                config.Postgres.Managed, OperatingSystem.IsWindows(), _composeStoreRolesProvisioned))
        {
            if (await DarlingManagedRoles.ReassertComposeStatementTimeoutAsync(
                    _postgres, view.ComposeStatementTimeoutSeconds, _logger, cancellationToken))
            {
                _appliedComposeStatementTimeoutSeconds = view.ComposeStatementTimeoutSeconds;
            }
        }

        /* #2298: re-publish the server set on every reload, so a server added through add_servers or the
           Viewer reaches the MCP host's plan-fetch resolver on its next resolution — no MCP restart. */
        _registryState.Publish(view.EnabledServers);
        PerformanceMonitor.Darling.Analysis.PgFactCollector.PlanRegressionCandidateCache.Shared.RetainServers(view.EnabledServers.Select(s => s.ServerId));
        _scheduleOverrides = view.ScheduleOverrides;
        /* Stage 2: honor a pause/resume issued through the store (config_service.paused) — the collection
           loop reads this on its next tick. Single writer (this reload), so no interlock needed. */
        _paused = view.Paused;

        /* Structural reconcile mutates the server list; the command loop reads it concurrently, so hold
           the lock across the add/remove. NextDue recompute mutates only per-server state (safe against a
           concurrent id lookup) so it stays outside the lock. */
        /* #7643: asked before the lock, which opens nothing. This reload is the list's only writer, so reading it here needs no lock. */
        var schemaSessions = await DarlingRemovedServerSessions.RecordedSchemaSessionsAsync(runner, servers, view.EnabledServers, _logger, cancellationToken);
        List<RemovedLongQueryServer> removedServers;
        lock (_serversLock)
        {
            /* #4961: the reconcile clears a removed server's runtime and drops its state in one synchronous step, so what the
               drop below needs (the definition, the runtime, the long-query latch) is taken first. */
            removedServers = DarlingRemovedServerSessions.Capture(servers, view.EnabledServers, runner, schemaSessions);
            ReconcileServers(servers, view.EnabledServers);

            /* #5452: an assumed-role session is kept only while an enabled server names its role and external ID. */
            runner.RetainAwsRoles(servers.Select(state => state.Config.AwsRoleKey).OfType<Targets.AwsRoleKey>());
        }

        /* #4961: a removed or moved server's sessions of this install's go with it, awaited here, after the lock is released: the
           servers' lock is never held across a connection. */
        await DropRemovedServerSessionsAsync(removedServers, runner, cancellationToken);

        await RecomputeNextDueAsync(servers, cancellationToken);

        /* Mirror the desired enable state onto the observed collect.servers registry so a disable_server
           flips its observed row FALSE even though the disabled server drops out of the loop (stops
           upserting), and an enable_server flips it back. */
        await DarlingObservability.SyncServerEnabledStatesAsync(_postgres!, _logger, cancellationToken);

        await LoadMuteRulesAsync(muteRuleService);
        await LoadThresholdOverridesAsync();

        /* view.ConfigVersion rather than _configWatermark.Applied: the watermark has not advanced yet
           (it advances from this method's RETURN value), so it still holds the PREVIOUS version
           here — and the returned version is this same one, so the log line and the watermark can never
           disagree about what was applied. */
        _logger.LogInformation(
            "Control-plane reload applied (config_version {Version}, {Servers} monitored server(s), paused: {Paused})",
            view.ConfigVersion, servers.Count, _paused);

        return view.ConfigVersion;
    }

    /// <summary>Whether the <c>schema_objects</c> collector is enabled for a registration, by store id: its own override or else the install's default (#7643).</summary>
    private bool SchemaObjectsOn(int serverId) =>
        StoreConfigProvider.ResolveSchedule(SchemaObjectsCollector.Instance.Name, serverId, _scheduleOverrides).Enabled;

    /// <summary>
    /// Drops this install's sessions on the servers a reload removed (#4961), one at a time, each in one attempt within
    /// <see cref="DarlingRemovedServerSessions.Timeout"/>. Logs its own failures and never stops the reload.
    /// </summary>
    internal async Task DropRemovedServerSessionsAsync(
        List<RemovedLongQueryServer> removedServers, DarlingCollectorRunner runner, CancellationToken stoppingToken)
    {
        if (removedServers.Count == 0)
        {
            return;
        }

        var remaining = _registryState.Read()?.Servers;
        bool TraceOn(int otherId) => StoreConfigProvider.ResolveSchedule("long_query_completions", otherId, _scheduleOverrides).Enabled;
        bool SchemaOn(int otherId) => SchemaObjectsOn(otherId);
        foreach (var removed in removedServers)
        {
            var serverId = removed.Runtime.ServerId;
            var kept = await DarlingRemovedServerSessions.KeptByEditAsync(
                removed,
                runner,
                collector => StoreConfigProvider.ResolveSchedule(collector, serverId, _scheduleOverrides).Enabled,
                carrier => runner.GetCollectorStateAsync(serverId, carrier, stoppingToken),
                _logger,
                stoppingToken);
            using var sessionDrop = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            sessionDrop.CancelAfter(DarlingRemovedServerSessions.Timeout);
            /* On premises the guard reads the other registrations' last-known instance names, inside the same timeout. */
            await DarlingRemovedServerSessions.DropAsync(
                removed,
                runner,
                remaining,
                TraceOn,
                token => LongQueryTraceInstanceGuardFor(
                    removed.Runtime.ServerId, remaining, TraceOn, (otherId, carrier) => runner.GetCollectorStateAsync(otherId, carrier, token)),
                _logger,
                sessionDrop.Token,
                SchemaOn,
                token => LongQueryTraceInstanceGuardFor(
                    removed.Runtime.ServerId, remaining, SchemaOn, (otherId, carrier) => runner.GetCollectorStateAsync(otherId, carrier, token)),
                token => LongQueryTraceInstanceGuardFor(
                    removed.Runtime.ServerId, remaining, AttentionOn, (otherId, carrier) => runner.GetCollectorStateAsync(otherId, carrier, token)),
                (reached, token) => AgentActivityInstanceGuardFor(removed.Runtime.ServerId, reached, remaining, runner, token),
                kept);
        }
    }

    /// <summary>
    /// The service's only route to <see cref="MuteRuleService.LoadAsync"/>, at startup and reload. A failed read keeps the cached
    /// rules, so suppression survives a store blip. A stale cache looks current, so the failure is logged and counted as a
    /// swallowed alerting read (#3013, null server key), then swallowed. False, and owed, until a read succeeds.
    /// </summary>
    internal async Task<bool> LoadMuteRulesAsync(MuteRuleService muteRuleService)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            await muteRuleService.LoadAsync();
            _muteRulesOwed = false;
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not reload mute rules after {ElapsedMs} ms — the {Rules} rule(s) already in force "
                + "stay in force until a read succeeds: {Message}",
                readClock.ElapsedMilliseconds, muteRuleService.GetRules().Count, ex.Message);
            _readFailures.RecordReadFailure(null, "mute-rule reload", readClock.ElapsedMilliseconds);
            _muteRulesOwed = true;
            return false;
        }
    }

    /// <summary>
    /// Reloads the threshold overrides (#5916). A failed read keeps the overrides already in force and is counted, as the
    /// mute-rule reload is, so a store blip never drops a tuned threshold back to the global one. False, and owed, until a read succeeds.
    /// </summary>
    internal async Task<bool> LoadThresholdOverridesAsync()
    {
        var postgres = _postgres;
        if (postgres is null)
        {
            return true;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await _thresholdOverrides.LoadAsync(postgres);
            _thresholdOverridesOwed = false;
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not reload threshold overrides after {ElapsedMs} ms - the {Overrides} override(s) already in force "
                + "stay in force until a read succeeds: {Message}",
                readClock.ElapsedMilliseconds, _thresholdOverrides.Count, ex.Message);
            _readFailures.RecordReadFailure(null, "threshold-override reload", readClock.ElapsedMilliseconds);
            _thresholdOverridesOwed = true;
            return false;
        }
    }

    /// <summary>
    /// One control-plane poll: runs <paramref name="reload"/> when the version moved. When nothing was applied, tries the loads that
    /// an earlier start or reload still owes, so a store blip costs one tick and not the time to the next config write (#14632).
    /// True when a reload applied.
    /// </summary>
    internal async Task<bool> PollControlPlaneAsync(long? configVersion, Func<Task<long?>> reload, MuteRuleService muteRuleService)
    {
        if (await _configWatermark.ReloadIfBumpedAsync(configVersion, reload))
        {
            return true;
        }

        if (_muteRulesOwed)
        {
            await LoadMuteRulesAsync(muteRuleService);
        }

        if (_thresholdOverridesOwed)
        {
            await LoadThresholdOverridesAsync();
        }

        return false;
    }

    /// <summary>The servers a reconcile removed whose open alerts are not closed yet.</summary>
    private readonly ConcurrentQueue<(int Id, string Name, DateTime LeftAtUtc)> _leftMonitoring = new();

    /// <summary>
    /// Closes the alerts of the servers that left monitoring. Runs only at the start of an engine pass: no earlier sweep of such a
    /// server is running then, and a server that was added again is not evaluated before its old alerts ended.
    /// </summary>
    private async Task EndRemovedServersAsync(AlertEngine? engine, CancellationToken cancellationToken)
    {
        while (_leftMonitoring.TryDequeue(out var left))
        {
            try
            {
                if (_selfAlerts is not null)
                {
                    await _selfAlerts.EndServerAsync(left.Id, left.Name, left.LeftAtUtc, cancellationToken);
                }

                if (engine is not null)
                {
                    await engine.EndServerAsync(left.Id.ToString(CultureInfo.InvariantCulture), left.Name, cancellationToken);
                }
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                _logger.LogError(ex, "[{Server}] closing the alerts of a server that left monitoring failed", left.Name);
            }
        }
    }

    /// <summary>
    /// Reconciles the live <see cref="ServerLoopState"/> set to the store's enabled set, keyed by server_id. ADD: connects on
    /// its next tick (<see cref="TryConnectAsync"/>). REMOVE: dropped. STAY: the held config is refreshed so a non-connection
    /// edit (cost, the #1236 alert-delivery override) goes live without churn, and the runtime is dropped to reconnect only when
    /// a connection or collection field changed (<see cref="ServerDefinitionEquals"/>).
    /// </summary>
    internal void ReconcileServers(List<ServerLoopState> servers, IReadOnlyList<MonitoredServer> desired)
    {
        var desiredById = new Dictionary<int, MonitoredServer>();
        foreach (var d in desired)
        {
            desiredById[d.ServerId] = d;
        }

        for (int i = servers.Count - 1; i >= 0; i--)
        {
            var state = servers[i];
            var id = state.Config.ServerId;
            if (!desiredById.TryGetValue(id, out var desiredServer))
            {
                _logger.LogInformation(
                    "[{Server}] Removed from the monitored set (disabled/deleted) — stopping collection",
                    state.Config.DisplayName);
                state.Runtime = null;
                state.LastKnownRuntime = null;
                /* Retired containment (#1553 D1): mark this state retired so any in-flight or gate-queued
                   fire-and-track body for it no-ops at its entry check (and its connect path bails before any
                   durable side-effect) instead of connecting / upserting / running XE DDL against a just-disabled
                   target, or re-writing self-alert edge state after the Forget below. Write-once; a re-add mints
                   a fresh ServerLoopState, so there is no reset and no ABA. */
                state.Retired = true;
                /* Drop the Stage 4 self-alert edge state so a later re-add starts from the Unknown baseline
                   (no stale "was online" / "was stopped" flag carried across a remove+re-add). */
                _selfAlerts?.Forget(id);
                _leftMonitoring.Enqueue((id, state.Config.DisplayName, DateTime.UtcNow));
                /* And its delta baselines + pass window (#3540 A4), for the same reason: a re-add mints a fresh
                   ServerLoopState, and its first pass must be a first pass, not a subtraction from whatever the
                   removed server's counters were. An in-flight body for the retired state can still make delta
                   calls after this and re-populate the server's cache for one pass; that is the same window the
                   Forget above tolerates, and a re-add inside it is the A5 epoch question, not this one. */
                _deltas?.ClearServer(id);
                /* The RDS endpoint verdict and fresh login held for this id go with the server: a re-add checks again. */
                _runner?.ForgetRdsVerdicts(id);
                /* #9743: and its blocked process threshold refusal, so a re-add is asked again. */
                _runner?.BlockedProcessThresholdBootstrap.Forget(id);
                /* #5518: and the backfill's cached database list and the fence's database names for it. */
                _queryStoreBackfill?.ForgetServer(id);
                /* #4999: and its single-flight slots. The id is the registration's, so a re-add carries the same one, and a
                   run of this removed state that is still going, or still queued for a permit (hours, behind other daily
                   runs), would hold the slot the re-added server's first daily run needs. That run would skip, and a
                   skipped daily run waits a day. The old run keeps the slot object it holds and gives it back harmlessly;
                   it ends at its own re-read (Retired) when it still waits for a permit. */
                ForgetDetachedRunSlots(id);
                servers.RemoveAt(i);
                continue;
            }

            /* Always refresh the held definition so a NON-connection edit — the FinOps cost, or the #1236
               alert-delivery override the deliverer's resolver reads live off state.Config — takes effect on
               this reload without connection churn. Only a connection/collection-affecting change (per
               ServerDefinitionEquals) drops the runtime to reconnect through the startup path. */
            var connectionChanged = !ServerDefinitionEquals(state.Config, desiredServer);
            state.Config = desiredServer;
            /* #6771: the plan-capture setting is not a connection field, so an edit must reach the next cycle without a reconnect.
               The collectors read the runtime (set at connect, init-only Config), so the new value goes onto the live runtime too. */
            if (state.Runtime is { } liveRuntime)
            {
                liveRuntime.CapturePlans = desiredServer.CapturePlans;
            }

            if (state.LastKnownRuntime is { } lastRuntime)
            {
                lastRuntime.CapturePlans = desiredServer.CapturePlans;
            }

            if (connectionChanged)
            {
                _logger.LogInformation(
                    "[{Server}] Definition changed — reconnecting with the new configuration; delta baselines forgotten, "
                    + "the first pass on the new connection re-baselines (#3653 A5)", desiredServer.DisplayName);
                state.Runtime = null;
                state.LastKnownRuntime = null;
                state.NextConnectAttempt = DateTime.MinValue;
                state.ConsecutiveConnectFailures = 0;
                state.NextDue.Clear();
                state.RefusedBackoff.Clear();
                /* #3653 A5 (the adjacency #3540 A4 named and left): a same-id reconnect is a new epoch. The
                   fields ServerDefinitionEquals compares are the ones that decide WHICH instance the
                   connection reaches (host, port, engine, database, auth, intent, subnet failover) or WHAT it collects
                   (excluded databases) — so a change here means the counters the next pass reads may be a
                   different instance's while the server_id, and every baseline cached under it, stays the
                   same. Left cached, the first pass after the reconnect would store one interval of
                   `new instance's total minus old instance's baseline` per key — the positive storm when the
                   new host is the busier one, and the reset branch's (0, 0) only when it is quieter. The
                   remove branch above already forgets for a remove+re-add; this is the same forget for the
                   edit that never removes. The cost is one re-baseline pass on every family after an operator
                   edits a connection field, which is the honest price of not knowing whether the host behind
                   the id changed. The persisted identity pair (collector_state, cpu_utilization) is left for
                   the carrier to compare on its next run: if the new connection reaches the same instance the
                   pair matches and nothing more happens; if it reaches a different one the carrier logs the
                   old/new pair and forgets again — and because the carrier runs after five delta families in
                   the schedule order, that second forget costs those five one more re-baseline pass. Paid once,
                   when an operator points a registration at a different instance, and named here rather than
                   avoided: avoiding it means a store write on this reload path to erase the persisted pair. */
                _deltas?.ClearServer(id);
                /* The RDS endpoint verdict and fresh login held for this id belong to the old definition (host, role,
                   credentials), so the next RDS read asks AWS and logs in again. */
                _runner?.ForgetRdsVerdicts(id);
            }

            desiredById.Remove(id);
        }

        foreach (var addition in desiredById.Values)
        {
            _logger.LogInformation(
                "[{Server}] Added to the monitored set — will connect on the next sweep", addition.DisplayName);
            /* #4757: a server enabled while the service is already running may carry collection_log rows from
               an earlier registration (it was disabled across a restart, so the removal Forget above never
               ran in this process). Start collection-stopped watching it from its first pass, not from the
               service start, or those old rows would page at once. Nothing else is held for a new server. */
            _selfAlerts?.Forget(addition.ServerId);
            servers.Add(new ServerLoopState { Config = addition });
        }
    }

    /// <summary>
    /// Recomputes each connected server's per-collector NextDue after a reload. A disabled collector is dropped. A newly enabled
    /// one (an on-load collector included, #3929/#3930) is seeded from its persisted watermark (<see cref="ComputeSeededNextDue"/>,
    /// #1575). An existing entry is pulled in to at most now + the effective interval. A server still connecting is seeded by
    /// <see cref="TryConnectAsync"/>.
    /// </summary>
    internal async Task RecomputeNextDueAsync(List<ServerLoopState> servers, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        foreach (var server in servers)
        {
            var runtime = server.Runtime;
            if (runtime is null)
            {
                continue;
            }

            /* #1575: the watermark map is read at most ONCE per server, and only if this reload actually
               introduces a NEW collector entry (a just-enabled collector) — a reload that only tweaks existing
               entries costs no extra store round-trip. Lazily populated on the first new entry below.
               #4938: it is also read, still once, when a reload sets, changes or clears a collector's run time and
               the last run is not already held in memory. */
            Dictionary<string, DateTime>? watermarks = null;
            var clock = server.Clock;

            foreach (var name in CollectorScheduleDefaults.All.Keys)
            {
                var effective = StoreConfigProvider.ResolveSchedule(name, runtime.ServerId, _scheduleOverrides);
                if (!effective.Enabled)
                {
                    /* ConcurrentDictionary has no Remove(key) — TryRemove is the drop-in for the old Remove. */
                    lock (server.ScheduleLock)
                    {
                        server.NextDue.TryRemove(name, out _);
                        server.RunTimeSlots.TryRemove(name, out _);
                    }

                    continue;
                }

                /* #3929/#3930: an on-load collector (frequency 0) is no longer dropped from the schedule here —
                   it ALSO reruns on OnLoadRecaptureMinutes, exactly like the connect-time seed and the
                   due-collector sweep below. */
                var interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes);
                RunTimeRule? rule = effective.RunAtMinute is int runAt ? new RunTimeRule(runAt, runtime.ServerId, clock.ToUtc) : null;
                var slot = ReadRunTimeSlot(server, name);

                if (server.NextDue.TryGetValue(name, out var existing))
                {
                    if (rule is { } kept && slot is not null
                        && slot.RunAtMinute == kept.RunAtMinute
                        && slot.IntervalMinutes == interval
                        && string.Equals(slot.ClockId, clock.Id, StringComparison.Ordinal))
                    {
                        /* #4938: the run time and the clock are the ones this stamp was computed from, so an edit to some
                           other row leaves it where it is. The cap below would pull a stamp that sits more than one
                           interval ahead (a 25-hour autumn day, or an interval that was just shortened) in to now plus
                           the interval, which moves the run to the time of day of the edit. */
                        continue;
                    }

                    if (rule is { } changed)
                    {
                        /* #4938: a run time that was just set or changed, or a clock that changed, computes the slot again,
                           from the last run held in memory when there is one and the persisted mark when not. */
                        watermarks ??= await ReadCollectorWatermarksAsync(_postgres!, runtime.ServerId, _scheduleOverrides, _logger, cancellationToken);
                        if (AfterRecomputeWatermarkReadForTest is { } afterRead)
                        {
                            await afterRead(server, name);
                        }
                        /* #5033: a run recorded while the watermarks were being read is in the slot now, not in the one read
                           above, so the slot is read again under the lock and the later last run wins. `now` is stale after
                           the await, so the time is taken again inside the lock. */
                        lock (server.ScheduleLock)
                        {
                            var nowLocked = DateTime.UtcNow;
                            server.RunTimeSlots.TryGetValue(name, out var currentSlot);
                            var changedLastRun = Newer(currentSlot?.LastRunUtc, slot?.LastRunUtc)
                                ?? (watermarks.TryGetValue(name, out var cw) ? cw : (DateTime?)null);
                            server.NextDue[name] = ComputeSeededNextDue(
                                changedLastRun, interval, nowLocked, SeedJitter(runtime.ServerId, interval * 60), changed);
                            server.RunTimeSlots[name] = new RunTimeSlot(changed.RunAtMinute, interval, clock.Id, changedLastRun);
                        }

                        continue;
                    }

                    if (slot is not null)
                    {
                        /* #4938: the run time was cleared, so the collector returns to the rule it had without one: its
                           last run plus the interval, or now plus the seed jitter when that has passed. */
                        watermarks ??= await ReadCollectorWatermarksAsync(_postgres!, runtime.ServerId, _scheduleOverrides, _logger, cancellationToken);
                        if (AfterRecomputeWatermarkReadForTest is { } afterRead)
                        {
                            await afterRead(server, name);
                        }
                        lock (server.ScheduleLock)
                        {
                            var nowLocked = DateTime.UtcNow;
                            server.RunTimeSlots.TryGetValue(name, out var currentSlot);
                            var clearedLastRun = Newer(currentSlot?.LastRunUtc, slot.LastRunUtc)
                                ?? (watermarks.TryGetValue(name, out var xw) ? xw : (DateTime?)null);
                            server.RunTimeSlots.TryRemove(name, out _);
                            server.NextDue[name] = ComputeSeededNextDue(
                                clearedLastRun, interval, nowLocked, SeedJitter(runtime.ServerId, interval * 60));
                        }

                        continue;
                    }

                    /* Existing entry KEEPS its already-applied phase, but is pulled in to at most now + the
                       (possibly shortened) interval so a frequency change takes effect promptly without
                       over-firing — unchanged from before. */
                    var capped = now.AddMinutes(interval);
                    /* #5033: the stamp is re-read and written under the schedule lock, so a run's record that lands
                       between the two cannot be overwritten by the older value. */
                    lock (server.ScheduleLock)
                    {
                        if (server.NextDue.TryGetValue(name, out var existingLocked))
                        {
                            server.NextDue[name] = existingLocked < capped ? existingLocked : capped;
                        }
                    }
                }
                else
                {
                    /* NEW entry — a collector this reload newly enables. Seed it from the persisted watermark
                       (the same #1575 policy as the connect-seed) so a newly-enabled long-frequency collector
                       resumes its real cadence instead of deferring up to a full interval; the small capped
                       jitter still de-clusters an overdue / never-run fleet-wide enable. With a run time (#4938)
                       the seed is the slot instead, so a collector enabled at noon waits for its run time. */
                    watermarks ??= await ReadCollectorWatermarksAsync(_postgres!, runtime.ServerId, _scheduleOverrides, _logger, cancellationToken);
                    if (AfterRecomputeWatermarkReadForTest is { } afterRead)
                    {
                        await afterRead(server, name);
                    }
                    var watermark = watermarks.TryGetValue(name, out var w) ? w : (DateTime?)null;
                    var jitter = SeedJitter(runtime.ServerId, interval * 60);
                    lock (server.ScheduleLock)
                    {
                        var nowLocked = DateTime.UtcNow;
                        server.RunTimeSlots.TryGetValue(name, out var currentSlot);
                        var lastRun = Newer(currentSlot?.LastRunUtc, watermark);
                        server.NextDue[name] = ComputeSeededNextDue(lastRun, interval, nowLocked, jitter, rule);
                        if (rule is { } seeded)
                        {
                            server.RunTimeSlots[name] = new RunTimeSlot(seeded.RunAtMinute, interval, clock.Id, lastRun);
                        }
                        else
                        {
                            server.RunTimeSlots.TryRemove(name, out _);
                        }
                    }
                }
            }
        }
    }

    /// <summary>
    /// #5452: the AWS role exception behind <paramref name="ex"/> when an operator can act on it (the role is not on the allow
    /// list, its partition is not the target's, STS refused it, the region is disabled), found through any wrapper, else null.
    /// </summary>
    internal static AwsRoleAssumeException? AwsRoleConfigurationFault(Exception ex)
        => AwsRoleAssumeException.Find(ex) is { IsConfiguration: true } found ? found : null;

    /// <summary>
    /// #5452: writes the warning line for a server whose AWS role cannot be used and returns the text for its <c>collection_log</c>
    /// row. Both are the exception's message, which names the role ARN and whether an external ID is set, never the ID.
    /// </summary>
    internal static string AwsRoleFaultNote(ILogger logger, string serverName, string collectorName, AwsRoleAssumeException fault)
    {
        logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: {Message}", serverName, collectorName, fault.Message);
        return fault.Message;
    }

    /// <summary>
    /// Whether two server definitions are identical for the collection loop: the connection fields, the AWS role and external ID
    /// (#5452), and the excluded databases. A difference reconnects on reconcile. <c>MonthlyCostUsd</c> is not compared:
    /// <see cref="DarlingObservability.SyncServerEnabledStatesAsync"/> mirrors it onto <c>collect.servers</c> without a reconnect.
    /// </summary>
    internal static bool ServerDefinitionEquals(MonitoredServer a, MonitoredServer b)
        => string.Equals(a.Name, b.Name, StringComparison.Ordinal)
        && string.Equals(a.Host, b.Host, StringComparison.OrdinalIgnoreCase)
        /* #13444: two databases can differ by case alone, as in ServerConnectionIdentity.Differ. */
        && string.Equals(a.Database, b.Database, StringComparison.Ordinal)
        && string.Equals(a.Auth, b.Auth, StringComparison.OrdinalIgnoreCase)
        && string.Equals(a.Username, b.Username, StringComparison.Ordinal)
        && string.Equals(a.EncryptedPassword, b.EncryptedPassword, StringComparison.Ordinal)
        && string.Equals(a.Password, b.Password, StringComparison.Ordinal)
        && string.Equals(a.EncryptMode, b.EncryptMode, StringComparison.OrdinalIgnoreCase)
        && a.TrustServerCertificate == b.TrustServerCertificate
        && a.ReadOnlyIntent == b.ReadOnlyIntent
        && a.MultiSubnetFailover == b.MultiSubnetFailover
        && !QueryStoreReplicaSetting.Differ(a.QueryStoreReplica, b.QueryStoreReplica)
        && a.Port == b.Port
        && a.TargetEngine == b.TargetEngine
        && a.AwsRoleKey == b.AwsRoleKey
        && a.ExcludedDatabases.SequenceEqual(b.ExcludedDatabases, StringComparer.OrdinalIgnoreCase)
        /* #7639: the Azure XE-session database list is read from the runtime's connect-time Config (the hourly ensure, the long-query creates and the long-query state key), and Config is init-only, so an edit has to reconnect the runtime to reach them. */
        && a.XeSessionDatabases.SequenceEqual(b.XeSessionDatabases, StringComparer.OrdinalIgnoreCase)
        /* #12299: the Azure resource id reaches CollectorTargetInfo and the runtime's Config only at connect (DarlingServerConnector), so an edit has to reconnect the runtime for the next Azure Monitor read to use it. Compared as the connector reads it (trimmed, blank is null). */
        && string.Equals(AzureResourceSettings.Normalize(a.AzureResourceId), AzureResourceSettings.Normalize(b.AzureResourceId), StringComparison.Ordinal)
        && string.Equals(GoogleResourceSettings.Normalize(a.GoogleResourceName), GoogleResourceSettings.Normalize(b.GoogleResourceName), StringComparison.Ordinal)
        /* #12844: the PgBouncer settings reach the collector through the runtime's Config, so an edit reconnects it. */
        && string.Equals(a.PgBouncer, b.PgBouncer, StringComparison.Ordinal)
        && string.Equals(a.PgBouncerUsername, b.PgBouncerUsername, StringComparison.Ordinal)
        && string.Equals(a.PgBouncerEncryptedPassword, b.PgBouncerEncryptedPassword, StringComparison.Ordinal)
        && string.Equals(a.PgBouncerEncryptMode, b.PgBouncerEncryptMode, StringComparison.OrdinalIgnoreCase)
        && a.PgBouncerEncryptedPasswordDeclaredByFile == b.PgBouncerEncryptedPasswordDeclaredByFile
        /* #12875: the Patroni addresses reach CollectorTargetInfo only at connect too. */
        && string.Equals(PatroniUrlsSetting.Normalize(a.PatroniUrls), PatroniUrlsSetting.Normalize(b.PatroniUrls), StringComparison.Ordinal);

    /// <summary>
    /// #4732: whether a runtime this body connected still describes the server it was installed on. False when the held
    /// definition differs from the one the connect used (<see cref="ServerDefinitionEquals"/>), or the runtime on the state is
    /// not this one (<see cref="ReconcileServers"/> replaced a definition mid-connect). A stale runtime would run on the
    /// connection string the edit replaced.
    /// </summary>
    internal static bool ConnectedRuntimeIsCurrent(
        MonitoredServer held, MonitoredServer attempted, ServerRuntime? installed, ServerRuntime connected)
        => ReferenceEquals(installed, connected) && ServerDefinitionEquals(held, attempted);

    /// <summary>
    /// #4732: drops a runtime the connect body found stale so the next pass connects with the new definition. The failure count
    /// and backoff are left alone: the edit's reconcile reset them, and a connect that succeeded must not put the new definition into backoff.
    /// </summary>
    private void DiscardStaleConnection(ServerLoopState server, ServerRuntime runtime)
    {
        _logger.LogInformation(
            "[{Server}] Definition changed or server removed while connecting - discarding the connection made with the old one; connecting again with the new one if the server is still monitored",
            server.Config.DisplayName);
        if (ReferenceEquals(server.Runtime, runtime))
        {
            server.Runtime = null;
            server.LastKnownRuntime = null;
        }

        server.NextConnectAttempt = DateTime.MinValue;
    }

    /// <summary>
    /// The deterministic, restart-stable per-server phase offset within a cadence period (#1553), forwarding to
    /// <see cref="CollectorCadence.CadencePhaseOffset"/> (#4938). Applied only at initial cadence stamps, never the steady-state advance.
    /// </summary>
    internal static TimeSpan CadencePhaseOffset(int serverId, int periodSeconds)
        => CollectorCadence.CadencePhaseOffset(serverId, periodSeconds);

    /// <summary>
    /// The bounded per-server seed jitter (#1575): <see cref="CadencePhaseOffset"/> capped at <c>min(frequencySeconds, 150)</c>,
    /// so overdue or never-run seeds de-cluster without deferring a run by up to a full interval. A recently run collector needs
    /// none, since its <c>lastRun + interval</c> stamps are already spread.
    /// </summary>
    internal static TimeSpan SeedJitter(int serverId, int frequencySeconds)
        => CadencePhaseOffset(serverId, Math.Min(frequencySeconds, 150));

    /// <summary>
    /// The #1581 cold-start launch time for one server's first sweep body: <paramref name="coldStartInstant"/> plus
    /// <see cref="CadencePhaseOffset"/> capped at <see cref="ColdStartSpreadSeconds"/>, so a restart does not launch every first
    /// body in one tick. <see cref="SeedJitter"/> staggers collectors within a body, not the launch. Pure, no <see cref="Random"/>.
    /// </summary>
    internal static DateTime ColdStartFirstSweepDue(DateTime coldStartInstant, int serverId)
        => coldStartInstant.Add(CadencePhaseOffset(serverId, ColdStartSpreadSeconds));

    /// <summary>
    /// #9696: whether the initial fleet's first launches are spread across <see cref="ColdStartSpreadSeconds"/>: only when the
    /// fleet is larger than the narrower of <paramref name="sweepWidth"/> and <paramref name="connectWidth"/> (which every first
    /// body passes first), since the spread keeps first bodies from queueing.
    /// </summary>
    internal static bool SpreadsColdStart(int initialServers, int sweepWidth, int connectWidth)
        => initialServers > Math.Min(sweepWidth, connectWidth);

    /// <summary>#4732: the longest a connect-retry stamp can sit ahead of now when it is written: the backoff cap plus
    /// its jitter (<see cref="ServerConnectBackoff"/>), so a stamp further out than this came from a clock that
    /// stepped backwards.</summary>
    private static readonly TimeSpan s_connectAttemptStampSpan =
        TimeSpan.FromSeconds(ServerConnectBackoff.CapSeconds * (1.0 + ServerConnectBackoff.JitterFraction));

    /// <summary>
    /// #4732: whether a per-server due stamp written as "then plus <paramref name="interval"/>" has come due at
    /// <paramref name="nowUtc"/>. A clock stepping backwards leaves stamps ahead, so a stamp more than one interval ahead
    /// counts as due (<see cref="CollectorCadence.ClampDue"/>).
    /// </summary>
    internal static bool StampIsDue(DateTime dueUtc, TimeSpan interval, DateTime nowUtc) =>
        nowUtc >= CollectorCadence.ClampDue(dueUtc, nowUtc, interval);

    /// <summary>
    /// #4652: the next due time for a stamp on a fixed grid: the first run (MinValue) anchors at now, then previous due plus the
    /// interval, skipping missed slots. #4732: a stamp more than one interval ahead (a clock that stepped back, see
    /// <see cref="StampIsDue"/>) is re-anchored at now, or it would fire on every pass.
    /// </summary>
    internal static DateTime NextGridStamp(DateTime currentDue, DateTime now, TimeSpan interval) =>
        currentDue == DateTime.MinValue
            ? now + interval
            : CollectorCadence.NextDue(CollectorCadence.ClampDue(currentDue, now, interval), now, interval);

    /// <summary>
    /// The pure #1575 seed policy for a collector's first post-connect or newly enabled due time, from the persisted last-run
    /// watermark: recently run waits out the remaining interval, overdue or never run goes at <c>now + jitter</c> (so a fresh
    /// daily collector does not wait 24h). The steady-state advance is grid-based (<see cref="CollectorCadence.NextDue"/>).
    /// Compares ticks, so callers pass matching UTC values.
    /// </summary>
    internal static DateTime ComputeSeededNextDue(DateTime? lastRunUtc, int frequencyMinutes, DateTime nowUtc, TimeSpan jitter,
        RunTimeRule? runTime = null)
    {
        /* #4938: a collector that has a run time replaces all three arms below. Its answer is a slot, the instant on the
           server's clock the run time falls on plus the server's spread (CollectorRunTime.NextDueFromStoredRun holds the rules): a
           last run at or after today's slot waits for the next one, a collector that never ran waits for its first, and
           only inside the hour after a slot does one run now. NextDue answers "now" for that case and the seed jitter is
           added here, so the inside-the-grace answer is the one place now + jitter survives. Outside the grace
           now + jitter would step on the quiet hour the run time exists to keep, so it is never returned there. */
        if (runTime is { } rule && CollectorRunTime.AllowsRunAt(frequencyMinutes))
        {
            var slot = CollectorRunTime.NextDueFromStoredRun(nowUtc, lastRunUtc, rule.RunAtMinute, frequencyMinutes, rule.ServerId, rule.LocalToUtc);
            return slot <= nowUtc ? nowUtc + jitter : slot;
        }

        if (lastRunUtc is DateTime lastRun)
        {
            var due = lastRun.AddMinutes(frequencyMinutes);
            return due <= nowUtc ? nowUtc + jitter : due;
        }

        return nowUtc + jitter;
    }

    /// <summary>
    /// #4938: the server pass's decision for a collector with a run time (<see cref="RunTimeAction"/>). A stamp ahead of now is
    /// not due, up to <see cref="CollectorRunTime.MaxStampAhead"/> (further ahead is a clock that stepped back). A stamp reached
    /// within the grace is handed off, and the next stamp is <c>interval / 1440</c> days on from that date's local time (adding
    /// 1440 minutes is an hour off across a daylight-saving change). Past the grace the day is skipped (#4636): the next stamp is
    /// the next day's slot, or now plus the seed jitter when a later slot's grace is running. A skip counts 1 skipped slot only when the
    /// loop ran through it (<paramref name="skipCreditFloor"/> is <see cref="SkipCreditFloor.Floor"/>). A handed-off run is
    /// delayed by the fleet cap, never dropped.
    /// </summary>
    internal static RunTimeStep StepRunTimeCollector(
        DateTime due, DateTime nowUtc, DateTime skipCreditFloor, int intervalMinutes, RunTimeRule rule, TimeSpan jitter)
    {
        due = CollectorCadence.ClampDue(due, nowUtc, CollectorRunTime.MaxStampAhead(intervalMinutes));
        if (nowUtc < due)
        {
            return new RunTimeStep(RunTimeAction.NotDue, due, 0);
        }

        if (nowUtc <= due + CollectorRunTime.Grace)
        {
            var next = CollectorRunTime.NextDue(nowUtc, nowUtc, rule.RunAtMinute, intervalMinutes, rule.ServerId, rule.LocalToUtc);
            return new RunTimeStep(RunTimeAction.HandOff, next, 0);
        }

        /* #13609: as after a missed slot at a start: the next day's slot, whatever the interval. */
        var following = CollectorRunTime.NextDue(nowUtc, null, rule.RunAtMinute, intervalMinutes, rule.ServerId, rule.LocalToUtc);
        return new RunTimeStep(
            RunTimeAction.SkipDay,
            following <= nowUtc ? nowUtc + jitter : following,
            skipCreditFloor <= due ? 1 : 0);
    }

    /// <summary>How far back <see cref="ReadCollectorWatermarksAsync"/> looks for every collector's last run (#4469). A collector
    /// with a longer interval gets a second look (<see cref="CollectorRunTime.LastRunFloor"/>).</summary>
    internal static readonly TimeSpan WatermarkFloorLookback = TimeSpan.FromDays(2);

    /// <summary>$1 server_id, $2 the floor, $3 collector names as a <c>text[]</c>
    /// (#4469/#4477). $2 is bound Unspecified to match the naive <c>timestamp</c> column, so TimescaleDB excludes old chunks with
    /// no cast, as <see cref="BindActualPlanResolveParameters"/> does.
    /// <para>One index-only descent per name (V150, <c>idx_collection_log_watermark</c>): TimescaleDB has no index for "newest row
    /// per collector", so a GROUP BY reads every row in the newest chunks.</para>
    /// </summary>
    internal const string ReadCollectorWatermarksSql = """
        SELECT c.name, (
            SELECT l.collection_time
            FROM collection_log l
            WHERE l.server_id = $1
            AND   l.collector_name = c.name
            AND   l.collection_time >= $2
            ORDER BY l.collection_time DESC
            LIMIT 1
        )
        FROM unnest($3::text[]) AS c(name)
        """;

    /// <summary>
    /// The newest <c>collection_time</c> per collector for a server (#1575), which <see cref="ComputeSeededNextDue"/> seeds from.
    /// Any status counts, since a failed attempt reset the cadence clock. The naive-UTC value is relabeled Kind=Utc, not shifted.
    /// A store error returns the runs read so far, so the other collectors seed as never-run and the connect goes on.
    /// <para>The read for every collector is bounded to <see cref="WatermarkFloorLookback"/> (#4469). Only an enabled collector whose
    /// interval needs more, and that has no run there, is looked up further back (#13428).</para>
    /// </summary>
    internal static async Task<Dictionary<string, DateTime>> ReadCollectorWatermarksAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ScheduleOverride> overrides, ILogger? logger, CancellationToken cancellationToken)
    {
        var watermarks = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
        try
        {
            var nowUtc = DateTime.UtcNow;
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            await ReadLogAsync(CollectorScheduleDefaults.All.Keys.ToArray(), WatermarkFloorLookback);

            var lookbacks = new Dictionary<string, TimeSpan>(StringComparer.OrdinalIgnoreCase);
            foreach (var name in CollectorScheduleDefaults.All.Keys)
            {
                var schedule = StoreConfigProvider.ResolveSchedule(name, serverId, overrides);
                var lookback = CollectorRunTime.LastRunFloor(
                    CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes));
                if (schedule.Enabled && lookback > WatermarkFloorLookback && !watermarks.ContainsKey(name))
                {
                    lookbacks[name] = lookback;
                }
            }

            if (lookbacks.Count > 0)
            {
                await ReadLogAsync(lookbacks.Keys.ToArray(), lookbacks.Values.Max());
                foreach (var (name, lookback) in lookbacks)
                {
                    if (!watermarks.TryGetValue(name, out var logged))
                    {
                        if (await CollectorRunTimeReads.ReadNewestCollectedRowAsync(
                                connection, serverId, name, lookback, nowUtc, ServiceCommandDeadlines.CollectionSweepSeconds, cancellationToken) is DateTime collected)
                        {
                            watermarks[name] = collected;
                        }
                    }
                    else if (logged < nowUtc - lookback)
                    {
                        watermarks.Remove(name);
                    }
                }
            }

            async Task ReadLogAsync(string[] names, TimeSpan lookback)
            {
                using var command = new NpgsqlCommand(ReadCollectorWatermarksSql, connection);
                command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.Add(new NpgsqlParameter<DateTime>
                {
                    TypedValue = DateTime.SpecifyKind(nowUtc - lookback, DateTimeKind.Unspecified),
                });
                command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (!reader.IsDBNull(1))
                    {
                        watermarks[reader.GetString(0)] = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
                    }
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Failure-isolated: fall back to never-run (prompt, jittered) seeds — an observability read must
               never break the connect / reload path. */
            logger?.LogDebug(
                "Observability: collector watermark read for server_id {ServerId} failed: {Message}", serverId, ex.Message);
        }

        return watermarks;
    }

    /// <summary>The newest server-scoped <c>TimeZone</c> setting of a PostgreSQL target (#4938). Session-scoped and per-database or
    /// per-role settings are left out, as in <c>PgTargetBaselineProvider</c>. $1 server_id, $2 the oldest snapshot to look at, naive UTC.
    /// <see cref="TryReadServerClockAsync"/> runs it up to twice with the bounds <see cref="PgTargetFactCollector.ConfigSnapshotLowerBounds"/>
    /// gives: the newest day first so TimescaleDB plans that day's chunks, then every retained snapshot only when that day held none.
    /// A target with no snapshot reads as UTC.</summary>
    internal const string ReadPgServerClockSql = DarlingServerClocksReader.PgServerClockSql;

    /// <summary>
    /// #4938: whether a collector's run puts a row carrying its server's clock in the store: <c>server_properties</c> for SQL Server,
    /// <c>pg_server_config</c> (<c>TimeZone</c>) for PostgreSQL. The worker reads the clock again after such a run, never on a tick.
    /// </summary>
    internal static bool CarriesServerClock(string collectorName, CollectorTargetEngine engine) =>
        engine == CollectorTargetEngine.SqlServer
            ? string.Equals(collectorName, ServerPropertiesCollector.Instance.Name, StringComparison.OrdinalIgnoreCase)
            : string.Equals(collectorName, PgServerConfigCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #4938: one server's wall clock from the store: the newest <c>server_properties</c> row for SQL Server
    /// (<see cref="DarlingServerClockReader"/>) or the newest <c>pg_server_config</c> <c>TimeZone</c> row for PostgreSQL
    /// (<see cref="ReadPgServerClockSql"/>), UTC when there is none yet. Null when the read failed, so the caller keeps the clock it
    /// holds: a store hiccup is not a clock change.
    /// </summary>
    internal static async Task<ServerClockStamp?> TryReadServerClockAsync(
        NpgsqlDataSource postgres, int serverId, CollectorTargetEngine engine, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            if (engine == CollectorTargetEngine.SqlServer)
            {
                return new ServerClockStamp(await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken));
            }

            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);

            /* The newest day first, then every retained snapshot only when that day held none: the bounds the analysis side
               reads the same row with. The day's newest qualifying row is the newest one the unbounded read would find, so
               the two steps cannot disagree; the first only keeps the planner off every retained chunk. A server whose
               snapshots stopped a week ago must not read as UTC, which would move its run-time slot by its offset. */
            foreach (var lowerBound in PgTargetFactCollector.ConfigSnapshotLowerBounds(DateTime.UtcNow))
            {
                using var command = new NpgsqlCommand(ReadPgServerClockSql, connection);
                command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lowerBound });

                if (await command.ExecuteScalarAsync(cancellationToken) is string zone && !string.IsNullOrWhiteSpace(zone))
                {
                    return ResolvePgServerClock(serverId, zone.Trim(), logger);
                }
            }

            return new ServerClockStamp(ServerClock.Utc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Observability: server clock read for server_id {ServerId} failed: {Message}", serverId, ex.Message);
            return null;
        }
    }

    /* Servers already warned about an unresolvable PostgreSQL TimeZone, keyed by server id and zone text, so the
       warning is logged once per server and zone rather than on every clock read. */
    private static readonly ConcurrentDictionary<(int ServerId, string Zone), byte> UnresolvedPgZonesWarned = new();

    /// <summary>
    /// #4938: the clock for a PostgreSQL server's <c>TimeZone</c> text. A zone this host cannot resolve (a POSIX string such as
    /// <c>EST5EDT,M3.2.0,M11.1.0</c>, or <c>localtime</c>) reads as UTC, logged as a warning once per server and zone text.
    /// </summary>
    internal static ServerClockStamp ResolvePgServerClock(int serverId, string zone, ILogger? logger)
    {
        var clock = ServerClock.Resolve(zone, null);
        if (ReferenceEquals(clock, ServerClock.Utc) && UnresolvedPgZonesWarned.TryAdd((serverId, zone), 0))
        {
            logger?.LogWarning(
                "Server {ServerId} reports the PostgreSQL TimeZone '{Zone}', which this host cannot resolve to a time zone; its collector run times use UTC.",
                serverId, zone);
        }

        return new ServerClockStamp(clock);
    }

    /// <summary>
    /// The store data source the MCP and web hosts open (#6630): the operator's string with the application name, then the
    /// session pin (UTC, and the collect/config search path when the string has none), as the worker builds its own. Without the
    /// path, a login that does not own a database with no default path fails every unqualified read with 42P01.
    /// </summary>
    internal static NpgsqlDataSource CreateHostStoreDataSource(string storeConnectionString, string applicationName, int minPoolSize = 0)
    {
        var connectionString = DarlingStoreConnection.WithApplicationName(storeConnectionString, applicationName);
        return PostgresTlsChainPolicy.CreateDataSource(
            DarlingStoreConnection.PinStoreSession(minPoolSize > 0 ? WithPoolFloor(connectionString, minPoolSize) : connectionString));
    }

    /// <summary>
    /// #11356: the connections the MCP host's pool keeps open. Npgsql closes a pooled connection idle for 300 s down to Minimum Pool
    /// Size (default 0), so a call after a quiet spell opened fresh connections. 8 covers the family slots, the anomaly read's
    /// detector slot and the opening reads, under the pool's maximum and the store's max_connections. Only the MCP host asks for it.
    /// </summary>
    internal const int McpPoolFloor = 8;

    /// <summary>
    /// #11356: <paramref name="connectionString"/> with Minimum Pool Size <paramref name="floor"/>, capped at Maximum Pool Size
    /// (Npgsql refuses more). The floor keeps idle connections past a network device's silent idle drop, so this also sets
    /// <see cref="NpgsqlConnectionStringBuilder.KeepAlive"/> to <see cref="McpKeepAliveSeconds"/>. A Minimum Pool Size or
    /// Keepalive above 0 already set stays.
    /// </summary>
    internal static string WithPoolFloor(string connectionString, int floor)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        if (builder.MinPoolSize > 0)
            return connectionString;

        builder.MinPoolSize = Math.Min(floor, builder.MaxPoolSize);
        if (builder.KeepAlive <= 0)
            builder.KeepAlive = McpKeepAliveSeconds;
        return builder.ConnectionString;
    }

    /// <summary>#11356: the Npgsql Keepalive, in seconds, the MCP host's pool carries with its floor. Under the idle limits network devices apply.</summary>
    internal const int McpKeepAliveSeconds = 30;
}
