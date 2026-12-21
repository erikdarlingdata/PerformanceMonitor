/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Background service that runs data collection on a 1-minute timer,
/// plus periodic archival and retention cleanup.
/// </summary>
public class CollectionBackgroundService : BackgroundService
{
    private readonly RemoteCollectorService _collectorService;
    private readonly DuckDbInitializer? _duckDb;
    private readonly ServerManager? _serverManager;

    /// <summary>#3896: the collector schedules, so a scheduled pass bounds each latest-value read by the
    /// cadence its collector runs at. Null bounds by the shipped defaults.</summary>
    private readonly ScheduleManager? _scheduleManager;
    private readonly ArchiveService? _archiveService;
    private readonly RetentionService? _retentionService;
    private readonly AnalysisNotificationService? _notificationService;
    private readonly ILogger<CollectionBackgroundService>? _logger;
    private readonly UsedDataReadRunLog _usedDataReadRun;

    private static readonly TimeSpan CollectionInterval = TimeSpan.FromMinutes(1);
    /* Archival starts at UtcNow so it does not fire on the very first cycle. */
    private DateTime _lastArchiveTime = DateTime.UtcNow;

    /* #2058: the Query Store backfill tick — one byte-budgeted slice per server per due-tick, on
       Lite's IfDue ladder (the archival/retention/analysis idiom) rather than a separate loop. */
    private DateTime _lastQueryStoreBackfill = DateTime.MinValue;

    /* #2167: last observed state of the backfill switch, so the log records each TRANSITION once instead of
       once per idle tick. Starts true to match the setting's default — a deployment that never touches the
       switch therefore logs nothing about it. */
    private bool _queryStoreBackfillWasEnabled = true;
    private DateTime _lastAnalysisTime = DateTime.UtcNow;

    /* The three daily cleanups start at MinValue, so each runs on the first housekeeping tick (one HousekeepingInterval
       after the first collection round) and daily from there. The stamps live only in memory, and a desktop session is
       usually shorter than the 24-hour interval, so a stamp seeded with the launch time leaves the findings table and
       the dismissed-alert sidecar growing until the size-triggered reset wipes them. Each step is a bounded parquet-file
       sweep or a few DELETEs, cheap enough to run that soon after startup. */
    private DateTime _lastRetentionTime = DateTime.MinValue;
    private DateTime _lastFindingsCleanupTime = DateTime.MinValue;
    private DateTime _lastDismissedAlertsCleanupTime = DateTime.MinValue;

    /* Server IDs whose scheduled analysis is currently running — prevents relaunching
       analysis for a server whose previous (possibly hung) pass has not finished. The value
       carries when the pass started and how loudly it has been reported, because #2412's defect
       was that a pass which never finishes leaves this marker set FOREVER and the server is then
       skipped in silence on every later cycle. */
    private readonly ConcurrentDictionary<int, AnalysisPassState> _analysisInFlight = new();

    /* #3467: per-server newest query_snapshots collection_time the pileup sweep has already
       evaluated, so the one-minute loop over a one-minute collector produces one evaluation per
       snapshot instant rather than re-persisting the same evidence. In-memory on purpose — after a
       restart the worst case is one repeated evaluation whose finding folds onto the same incident
       id and whose notification the cooldown suppresses. */
    private readonly ConcurrentDictionary<int, DateTime> _lastPileupSnapshotEvaluated = new();

    /* #5642: how often the same-statement-pileup check runs. It used to run once per collection cycle, behind the
       collectors, so a cycle held up by a slow server held the check up with it. It now has its own loop on this
       cadence, the same 30 seconds as Lite's alert timer; the evaluate-once-per-snapshot stamp above makes a pass
       that finds nothing new cheap. */
    internal static readonly TimeSpan PileupInterval = TimeSpan.FromSeconds(30);

    /* #5731: housekeeping (archival, retention, findings and alert purges, Query Store backfill, analysis) runs on its
       own loops, each ticking at this cadence, so a long archive or compaction no longer keeps the collection loop from
       its next slot. Every step keeps its own due check and its own stamp, so each still runs on its own interval; this
       is only how often a loop looks. */
    internal static readonly TimeSpan HousekeepingInterval = TimeSpan.FromMinutes(1);

    /* #5642: held while a pileup pass is running. One pass at a time: the loop awaits each pass before it waits for
       the next, and this gate refuses a second caller outright, so two passes can never interleave their reads and
       their per-server evaluated stamps. */
    private readonly SemaphoreSlim _pileupPassGate = new(1, 1);

    /// <summary>#5731: the housekeeping steps that took a second or more, for the skipped-slots report.</summary>
    private readonly HousekeepingLedger _housekeepingLedger = new();

    /// <summary>The ledger the skipped-slots report reads (a test records into it).</summary>
    internal HousekeepingLedger HousekeepingLedger => _housekeepingLedger;

    /* How far past its budget an in-flight pass must be before the loop starts reporting it. The
       ordinary overrun already gets the "exceeded Ns" warning; this is for the pass that ignored
       the cancellation raised at that budget — wedged inside a single store read, or waiting on
       the store's read lock behind a long archival, neither of which any token can reach. */
    private const int StuckAnalysisMultiple = 3;

    /* Reports back off by doubling. Scheduled analysis runs on a 30-minute default cadence, so a
       fixed repeat interval would either be slower than the cadence (useless) or produce one line
       per cycle forever (the spam that makes a log unreadable). Doubling gives eight lines in the
       first day against forty-eight cycles, and a handful per day after — loud enough to be noticed, quiet enough to
       stay noticed. Capped so the shift cannot run away on a long-lived process. */
    private const int StuckAnalysisMaxBackoffDoublings = 20;

    /* How long the loop gives a cancelled pass to unwind. It serves twice, and the two are not
       the same wait. On the TIMEOUT path it extends the loop's patience past the budget, so a pass
       that honours its cancellation is observed finishing rather than racing the loop's own timer.
       On SHUTDOWN it is the hold below that keeps a pass from being orphaned, which is a wait the
       loop's Task.Delay cannot provide because that delay observes the stopping token and so
       collapses the instant it fires. Same five seconds as the Darling twin's shutdown grace. */
    private static readonly TimeSpan AnalysisUnwindGrace = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Bookkeeping for one in-flight analysis pass. A class, not a struct, so the loop can update
    /// the report counters in place without a read-modify-write race against the completion
    /// continuation (which only ever removes the whole entry).
    /// </summary>
    private sealed class AnalysisPassState
    {
        public AnalysisPassState(DateTime startedUtc) => StartedUtc = startedUtc;

        public DateTime StartedUtc { get; }
        public int SkippedCycles { get; set; }
        public int ReportCount { get; set; }
    }

    /* Archive every hour, retention once per day */
    internal static readonly TimeSpan ArchiveInterval = TimeSpan.FromHours(1);

    /// <summary>The backfill worker's cadence (#2058) — Darling's worker ticks at the same 5
    /// minutes; the steady state (every tail drained, no holes) costs a candidate query and a few
    /// MIN() lookups per server.</summary>
    internal static readonly TimeSpan QueryStoreBackfillInterval = TimeSpan.FromMinutes(5);

    /* ── #2148: the ladder steps that could HOLD the loop with no bound, made abandonable. ──
       The field failure: one step wedged on an Azure elastic pool right after the 3.4.0 upgrade and
       ALL collection stopped permanently — every step's exception armor intact, because armor bounds
       throws and nothing bounded a hang. The connection check runs under the ladder's own
       analysis-timeout idiom (deadline + in-flight guard, extracted to AbandonableStep); the backfill
       tick's protection lives INSIDE the tick, per server (RemoteCollectorService), so one wedged
       server quarantines only itself. The deadline is a generous multiple of healthy behavior, so an
       abandonment is always a defect signal, never scheduling jitter, and it logs as ERROR. */
    private static readonly TimeSpan ConnectionCheckDeadline = TimeSpan.FromSeconds(90);
    private readonly AbandonableStep _connectionCheckStep = new();
    internal static readonly TimeSpan RetentionInterval = TimeSpan.FromHours(24);
    /* Analysis-findings retention purge — daily, matching the parquet-retention cadence
       above and Darling's daily findings-cleanup horizon. */
    internal static readonly TimeSpan FindingsCleanupInterval = TimeSpan.FromHours(24);
    /* dismissed_archive_alerts sidecar purge — the same daily cadence as its retention siblings. */
    internal static readonly TimeSpan DismissedAlertsCleanupInterval = TimeSpan.FromHours(24);

    /* Size-based trigger — when the database reaches the reset point, archive ALL data
       to parquet and reset the database. INSERT performance degrades badly with
       large tables (33x slower at 667MB in testing). Data remains fully queryable
       through the archive views (hot UNION parquet). The reset point is 512 MB unless
       settings.json sets hot_store_reset_mb (#9238), and every reader takes it from
       HotStoreResetLimit.Current so the check, the log line and Store Health agree. */
    internal HotStoreResetLimit HotStoreReset { get; set; } = HotStoreResetLimit.Current;

    /// <summary>How long the size check's data read waits for the store's read lock (#11410). A property so a test that holds the lock for a whole tick shortens it.</summary>
    internal TimeSpan UsedDataReadLockWait { get; set; } = DuckDbInitializer.HousekeepingReadLockWait;

    private bool _isPaused;

    /// <summary>
    /// Whether collection is paused. A change raises <see cref="PausedChanged"/> on the thread that set it, so the tray text
    /// follows a pause from the tray menu and from the Settings window alike (#9892). Setting the value it already has raises nothing.
    /// </summary>
    public bool IsPaused
    {
        get => _isPaused;
        set
        {
            if (_isPaused == value) return;
            _isPaused = value;
            PausedChanged?.Invoke(this, EventArgs.Empty);
        }
    }

    /// <summary>Raised after <see cref="IsPaused"/> changes. Both setters run on the UI thread, and the tray's handler touches WPF.</summary>
    public event EventHandler? PausedChanged;
    public DateTime? LastCollectionTime { get; private set; }

    /// <summary>
    /// #8533: raised on the loop's own thread when a cycle starts and when it ends, after <see cref="IsCollecting"/> has changed
    /// and, for a cycle that finished, after <see cref="LastCollectionTime"/> has. The status bar repaints its collection label
    /// from it. A listener that throws is logged and does not reach the loop.
    /// </summary>
    public event Action? CycleStateChanged;

    private volatile bool _isCollecting;

    public bool IsCollecting
    {
        get => _isCollecting;
        private set
        {
            _isCollecting = value;
            try
            {
                CycleStateChanged?.Invoke();
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "A cycle-state listener failed");
            }
        }
    }

    public CollectionBackgroundService(
        RemoteCollectorService collectorService,
        DuckDbInitializer? duckDb = null,
        ArchiveService? archiveService = null,
        RetentionService? retentionService = null,
        ServerManager? serverManager = null,
        AnalysisNotificationService? notificationService = null,
        ILogger<CollectionBackgroundService>? logger = null,
        ScheduleManager? scheduleManager = null)
    {
        _collectorService = collectorService;
        _duckDb = duckDb;
        _serverManager = serverManager;
        _scheduleManager = scheduleManager;
        _archiveService = archiveService;
        _retentionService = retentionService;
        _notificationService = notificationService;
        _logger = logger;
        _usedDataReadRun = new UsedDataReadRunLog(logger);
    }

    /// <summary>
    /// #8533: one cycle's collector pass, between its two cycle signals. <see cref="IsCollecting"/> is true while
    /// <paramref name="collect"/> runs. A pass that finishes sets <see cref="LastCollectionTime"/> before it clears
    /// <see cref="IsCollecting"/>, so a listener to the cycle-end signal reads the new time. A pass that fails or is cancelled
    /// clears <see cref="IsCollecting"/>, leaves the time as it was, and throws to the loop.
    /// </summary>
    internal async Task RunCollectorPassAsync(Func<Task> collect)
    {
        try
        {
            IsCollecting = true;
            await collect();
            LastCollectionTime = DateTime.UtcNow;
        }
        finally
        {
            IsCollecting = false;
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger?.LogInformation("Collection background service started");

        /* Seed delta calculator from DuckDB so restarts don't lose baselines */
        await _collectorService.SeedDeltaCacheAsync();

        /* Wait a few seconds before first collection to let the app initialize */
        await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);

        /* #4640: the logical cycle time sits on a fixed grid (CollectionInterval apart), independent of how long
           a cycle's work takes, so a collector's due check compares exact grid times. */
        var cycleStart = DateTime.UtcNow;

        /* #5643: each step of a cycle is timed, so a cycle that runs past its interval can say which step took the
           time. The previous cycle's stamp is what the next stamp is compared with to count skipped slots. */
        var steps = new List<CycleStep>();
        var cycleWatch = new Stopwatch();
        var stepWatch = new Stopwatch();
        void Lap(string name)
        {
            steps.Add(new CycleStep(name, stepWatch.ElapsedMilliseconds));
            stepWatch.Restart();
        }

        /* #5642: the pileup check runs on its own cadence beside the collection loop, not behind it. It keeps the
           loop's two gates (a paused service and a down local database) and ends with the stopping token. */
        var pileupLoop = RunPileupCadenceAsync(
            PileupInterval,
            () => !IsPaused && !_collectorService.LocalDatabaseIsDown(),
            token => RunExclusiveAsync(_pileupPassGate, () => RunPileupSweepAsync(token)),
            (wait, token) => Task.Delay(wait, token),
            ex => _logger?.LogWarning("Same-statement pileup pass faulted — the next pass re-evaluates: {Message}", ex.Message),
            stoppingToken);

        /* #5731: the housekeeping loops start beside the pileup loop and wait for the collection loop's first round
           before they tick, as housekeeping always has (nothing ran before the first round, and the Query Store
           backfill is due on cycle 1, after the live path has had its floor). */
        var firstRound = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var housekeepingLoops = StartHousekeepingLoops(
            BuildHousekeepingLoops(),
            HousekeepingInterval,
            () => !IsPaused && !_collectorService.LocalDatabaseIsDown(),
            firstRound.Task,
            (wait, token) => Task.Delay(wait, token),
            (loop, step, ex) => _logger?.LogWarning("Housekeeping step {Loop}/{Step} faulted — the next tick re-evaluates: {Message}",
                loop, step, ex.Message),
            stoppingToken,
            _housekeepingLedger);

        while (!stoppingToken.IsCancellationRequested)
        {
            var previousCycleStart = cycleStart;
            steps.Clear();
            cycleWatch.Reset();

            /* While Lite's local database is down after a fatal error, the whole cycle skips, housekeeping included:
               every step would fail against the invalidated database. The reopen does not need a cycle to run. */
            if (!IsPaused && !_collectorService.LocalDatabaseIsDown())
            {
                cycleWatch.Restart();
                stepWatch.Restart();

                /* Check all server connections before collecting */
                if (_serverManager != null)
                {
                    /* #2148: abandonable — a connection check wedged on one server (an Azure token
                       refresh that never returns, a network path that swallows packets) must not stop
                       every server's collection. */
                    var check = await _connectionCheckStep.RunAsync(
                        () => _serverManager.CheckAllConnectionsAsync(), ConnectionCheckDeadline,
                        onLateFault: ex => _logger?.LogError(ex,
                            "Connection check faulted AFTER being abandoned — this is the wedge's own exception (#2148)"),
                        cancellationToken: stoppingToken);
                    LogStepOutcome(check, "Connection check", ConnectionCheckDeadline);
                    Lap("connection_check");
                }

                try
                {
                    await RunCollectorPassAsync(() => _collectorService.RunDueCollectorsAsync(cycleStart, stoppingToken));
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger?.LogError(ex, "Collection cycle failed");
                }

                Lap("collectors");

                /* #5731: archival, retention, the findings and dismissed-alert purges, the Query Store backfill and the
                   scheduled analysis are no longer steps of this loop. They run on the housekeeping loops started above
                   (StartHousekeepingLoops), so a long archive or compaction does not hold the next collection slot.
                   #3467 / #5642: the same-statement-pileup check has its own loop too (RunPileupCadenceAsync). */

                /* Log process memory at the end of each cycle. Lets bug reporters
                   self-report memory without Task Manager, gives us a continuous
                   memory trace for diagnosis, and surfaces regressions in the log
                   that would otherwise need external sampling to detect. Three
                   property reads — negligible overhead at 1-minute cadence. */
                LogProcessMemory();
                cycleWatch.Stop();
            }

            /* #5731: the first round is over (run, or skipped by a pause or a down database): housekeeping may tick. */
            firstRound.TrySetResult();

            try
            {
                var waitStartedUtc = DateTime.UtcNow;
                cycleStart = await WaitForNextCycleAsync(cycleStart, CollectionInterval, () => DateTime.UtcNow,
                    (wait, token) => Task.Delay(wait, token), stoppingToken);

                /* #5643: the wait skips a missed grid slot and does not replay it; this is where that stops being silent. */
                await ReportSkippedSlotsAsync(previousCycleStart, cycleStart, cycleWatch.Elapsed,
                    DateTime.UtcNow - waitStartedUtc, steps, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        /* #5990: a round cancelled before its map pass never flushed the query-tag sightings; write them now, briefly. */
        _collectorService.FlushQueryTagSightingsAtShutdown(CancellationToken.None);

        /* A stop before the first round finished still releases the housekeeping loops, which end on the same token. */
        firstRound.TrySetResult();

        /* The pileup loop ends on the same token; wait for a pass still in flight to leave. */
        try
        {
            await pileupLoop;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Pileup loop ended with: {Message}", ex.Message);
        }

        /* #5731: so do the housekeeping loops. A step in flight (a parquet COPY is not interrupted) is waited for; the
           window closing waits only five seconds for this and then disposes the database, as it always has. */
        try
        {
            await Task.WhenAll(housekeepingLoops);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Housekeeping loops ended with: {Message}", ex.Message);
        }

        _logger?.LogInformation("Collection background service stopped");
    }

    /// <summary>
    /// #5643: after the wait returns the next cycle's stamp, says so when slots were skipped: one Warning line and one
    /// <c>collection_log</c> row per enabled server (<see cref="RemoteCollectorService.LogSkippedCycleAsync"/>). A cycle on
    /// time, a stamp a hair off the grid and #4732's backward clock step skip nothing and say nothing. Nothing here throws
    /// but a stop: a failed record is logged and the loop carries on.
    /// </summary>
    internal async Task ReportSkippedSlotsAsync(DateTime previousCycleStart, DateTime nextCycleStart, TimeSpan cycleElapsed,
        TimeSpan waitElapsed, IReadOnlyList<CycleStep> steps, CancellationToken cancellationToken)
    {
        var skipped = CollectionCycleSkip.CountSkippedSlots(previousCycleStart, nextCycleStart, CollectionInterval);

        /* #5731: housekeeping is off the collection loop, so the report names the housekeeping steps that overlapped the
           gap and, when one is known, the writer holding the store lock (a read of the lock registry, never a wait). */
        var housekeeping = skipped > 0 ? _housekeepingLedger.Overlapping(previousCycleStart, nextCycleStart) : null;
        var holder = housekeeping is { Count: > 0 }
            ? StoreLockHolders.Snapshot().FirstOrDefault(h => h.Write && h.Held >= HousekeepingLedger.MinimumLength)
            : null;
        var report = CollectionCycleSkip.Build(
            skipped, cycleElapsed, waitElapsed, steps, CollectionInterval, previousCycleStart, nextCycleStart,
            housekeeping, holder);
        if (report == null)
        {
            return;
        }

        _logger?.LogWarning("{Message}", report.Message);
        await _collectorService.LogSkippedCycleAsync(nextCycleStart, report, cancellationToken);
    }

    /// <summary>
    /// #5642: the pileup check's own loop. It waits <paramref name="interval"/>, runs one pass when
    /// <paramref name="canRun"/> says the service may, and waits again; the pass is awaited before the next wait
    /// starts, so passes never overlap. A pass that throws costs that pass (reported to <paramref name="onFault"/>),
    /// never the loop. Only the stopping token ends it, and a stop during the wait or the pass leaves quietly.
    /// Static, with the delay passed in, so a test drives it with a fake delay and no real waiting.
    /// </summary>
    internal static async Task RunPileupCadenceAsync(
        TimeSpan interval,
        Func<bool> canRun,
        Func<CancellationToken, Task> pass,
        Func<TimeSpan, CancellationToken, Task> delay,
        Action<Exception> onFault,
        CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await delay(interval, stoppingToken);
                if (stoppingToken.IsCancellationRequested)
                {
                    break;
                }

                if (!canRun())
                {
                    continue;
                }

                await pass(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                onFault(ex);
            }
        }
    }

    /// <summary>One housekeeping step: a name for the log and the call, which keeps its own due check and stamp.</summary>
    internal sealed record HousekeepingStep(string Name, Func<CancellationToken, Task> Run);

    /// <summary>One housekeeping loop: its name and its steps, run in this order on every tick.</summary>
    internal sealed record HousekeepingLoop(string Name, IReadOnlyList<HousekeepingStep> Steps);

    /// <summary>
    /// #5731: the three housekeeping loops. Maintenance runs archival, retention, the findings purge and the
    /// dismissed-alert purge in that order, because archival and retention both delete or merge parquet files and must
    /// not overlap, and the two purges follow archival (a size-triggered reset empties and restores the sidecar the
    /// dismissed-alert purge trims). The Query Store backfill and the scheduled analysis each get a loop of their own, so
    /// a long compaction does not hold either back; both carry their own per-server timeouts.
    /// </summary>
    internal IReadOnlyList<HousekeepingLoop> BuildHousekeepingLoops() =>
    [
        new HousekeepingLoop("maintenance",
        [
            /* #9994 part 2: first, so the newest-row table is fresh before archival moves rows out of the hot table. */
            new HousekeepingStep("query_store_interval_newest", token => RunQueryStoreIntervalNewestIfDueAsync(token)),
            new HousekeepingStep("archival", token => RunArchivalIfDueAsync(token)),
            new HousekeepingStep("retention", _ => RunRetentionIfDueAsync()),
            /* #12229: once per start, after the first tick's archival and retention (#12240). */
            new HousekeepingStep("archive_read_warm", token => RunArchiveReadWarmOnceAsync(token)),
            /* #12229: again when the archive changed since the last warm (#12240). */
            new HousekeepingStep("archive_read_warm_after_pass", token => RunArchiveReadWarmAfterPassAsync(token)),
            new HousekeepingStep("findings_cleanup", _ => RunFindingsCleanupIfDueAsync()),
            new HousekeepingStep("dismissed_alerts_cleanup", _ => RunDismissedAlertsCleanupIfDueAsync()),
            /* #11388: last, so the cheap steps above are not held behind it. */
            new HousekeepingStep("query_store_derived_startup", token => RunQueryStoreDerivedStartupOnceAsync(token)),
        ]),
        new HousekeepingLoop("query_store_backfill",
        [
            new HousekeepingStep("query_store_backfill", token => RunQueryStoreBackfillIfDueAsync(token)),
        ]),
        /* #6010: the evidence capture of Level 1 investigations: its own loop, so a long archival or analysis never holds back a
           request's evidence. It reads only Lite's own database (no monitored-server connection), freezes each section once, and
           never throws: a failed pass is logged and the next tick retries. */
        new HousekeepingLoop("investigation_evidence",
        [
            new HousekeepingStep("investigation_evidence", token => RunInvestigationEvidenceAsync(token)),
        ]),
        new HousekeepingLoop("analysis",
        [
            new HousekeepingStep("analysis", token => RunAnalysisIfDueAsync(token)),
        ]),
        /* #9596: the object usage chain get_object_usage reads. Its own loop, because a backfill of a large database is minutes of short
           steps and must not hold archival, analysis or the evidence capture back. It reads Lite's own database only. */
        new HousekeepingLoop("object_usage_chain",
        [
            new HousekeepingStep("object_usage_chain", token => RunObjectUsageChainIfDueAsync(token)),
            /* #9885: after the chain's first pass, the statement parse cache get_object_usage reads is filled once per start. */
            new HousekeepingStep("object_usage_warm", token => RunObjectUsageWarmOnceAsync(token)),
            /* #12402: the per-day sums get_object_usage takes in place of reading every snapshot. */
            new HousekeepingStep("object_usage_day_sums", token => RunObjectUsageDaySumsIfDueAsync(token)),
        ]),
    ];

    /// <summary>
    /// #5731: starts one <see cref="RunPileupCadenceAsync"/> loop per entry of <paramref name="loops"/>, each ticking at
    /// <paramref name="interval"/> behind the same gate and each running its steps in order. No loop ticks before
    /// <paramref name="firstRound"/> completes. A step that throws costs that step for that tick
    /// (<paramref name="onFault"/>), never the steps after it or the loop; only the stopping token ends a loop. The loops
    /// are independent of each other and of the collection loop, which is the point: a step that takes minutes holds up
    /// only its own loop. Static, with the delay passed in, so a test drives it with a fake delay and no real waiting.
    /// </summary>
    internal static Task[] StartHousekeepingLoops(
        IReadOnlyList<HousekeepingLoop> loops,
        TimeSpan interval,
        Func<bool> canRun,
        Task firstRound,
        Func<TimeSpan, CancellationToken, Task> delay,
        Action<string, string, Exception> onFault,
        CancellationToken stoppingToken,
        HousekeepingLedger? ledger = null)
    {
        return loops.Select(loop => RunHousekeepingLoopAsync(loop, interval, canRun, firstRound, delay, onFault, ledger, stoppingToken))
            .ToArray();
    }

    private static async Task RunHousekeepingLoopAsync(
        HousekeepingLoop loop,
        TimeSpan interval,
        Func<bool> canRun,
        Task firstRound,
        Func<TimeSpan, CancellationToken, Task> delay,
        Action<string, string, Exception> onFault,
        HousekeepingLedger? ledger,
        CancellationToken stoppingToken)
    {
        try
        {
            await firstRound.WaitAsync(stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }

        await RunPileupCadenceAsync(
            interval,
            canRun,
            async token =>
            {
                foreach (var step in loop.Steps)
                {
                    token.ThrowIfCancellationRequested();
                    try
                    {
                        /* #5731: a step of a second or more goes in the ledger (failed ones too), so a skipped-slots
                           report can name what overlapped its gap. */
                        if (ledger == null)
                        {
                            await step.Run(token);
                        }
                        else
                        {
                            await ledger.Time(step.Name, () => step.Run(token));
                        }
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        onFault(loop.Name, step.Name, ex);
                    }
                }
            },
            delay,
            ex => onFault(loop.Name, "pass", ex),
            stoppingToken);
    }

    /// <summary>
    /// #5642: runs <paramref name="body"/> only when <paramref name="gate"/> is free, holding it until the body
    /// leaves, and returns false without running when another call holds it. The pileup pass uses it so one pass
    /// runs at a time however it is reached.
    /// </summary>
    internal static async Task<bool> RunExclusiveAsync(SemaphoreSlim gate, Func<Task> body)
    {
        if (!await gate.WaitAsync(0))
        {
            return false;
        }

        try
        {
            await body();
            return true;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// #4728: waits for the next slot on the collector grid and returns the logical start of the cycle to run.
    /// The wait is normally one interval, and <paramref name="cycleStart"/> becomes the slot it waited for. After
    /// the computer sleeps and resumes, though, the delay returns long after that slot, and handing the collectors
    /// a slot from before the sleep would run every collector that was due then and run it again at the next slot
    /// a minute later. When the delay returns a whole interval or more past its slot, the cycle starts at the
    /// latest grid slot at or before now instead (the same arithmetic as Darling's ServedSlot): a slot missed
    /// during a stall is skipped, not replayed (<see cref="CollectorCadence.NextDue"/>). #4732: a wall clock that
    /// stepped backwards does not pause the loop or run a cycle twice. A cycle stamp more than one interval ahead of the
    /// clock at the start of the wait is a step between waits: there is no wait and the cycle starts at the clock's reading.
    /// A stamp up to one interval ahead (the delay returned a hair before its slot, or the clock stepped back by less than
    /// an interval) keeps its grid slot, and the wait is one interval from now, never longer, so the next cycle is one
    /// interval after the one that just ran instead of straight after it. A delay that returns more than one interval
    /// behind the slot it waited for (<see cref="CollectorCadence.ClampDue"/>) is a step during the wait: that cycle starts
    /// at the clock's reading too, so it runs once and the next one is a whole interval later. Static, with the clock
    /// and the delay passed in, so a test drives this path with a fake clock and a fake delay.
    /// </summary>
    internal static async Task<DateTime> WaitForNextCycleAsync(
        DateTime cycleStart,
        TimeSpan interval,
        Func<DateTime> utcNow,
        Func<TimeSpan, CancellationToken, Task> delay,
        CancellationToken cancellationToken)
    {
        var before = utcNow();

        /* #4732: a stamp more than one interval ahead of the clock can only be a wall clock that stepped backwards after
           the cycle was stamped; waiting for the next grid slot would pause every collector for as long as the step. The
           next cycle is due now and is stamped with the clock's reading, so the grid is re-anchored at the new clock. A
           stamp up to one interval ahead is a slot the last wait reached a hair early, or a step smaller than an
           interval: the next cycle keeps its grid slot (a slot a hair off the grid would skip a collector that is due on
           it), but the wait is one interval from now, never longer, so it starts an interval after the cycle that just
           ran instead of at once (the clock is behind the stamp, so the whole gap to the next slot would be more than
           an interval). A stamp at or behind the clock is the normal wait, unchanged. */
        var slot = cycleStart - before > interval
            ? before
            : CollectorCadence.NextDue(cycleStart, before, interval);
        var wait = slot - before;
        if (wait > interval)
        {
            wait = interval;
        }

        if (wait > TimeSpan.Zero)
        {
            await delay(wait, cancellationToken);
        }

        var now = utcNow();
        if (now >= slot + interval)
        {
            return CollectorCadence.NextDue(slot, now, interval) - interval;
        }

        /* #4732: the same test on the way out. A clock that stepped backwards while the delay ran reads the slot as more
           than one interval ahead, and the cycle is stamped with the clock instead of that slot: a cycle stamped ahead of
           the clock made the next wait see a stamp more than an interval ahead and run a second cycle straight after this
           one. A slot up to one interval ahead (the delay returned a hair early) stays the slot. */
        return CollectorCadence.ClampDue(slot, now, interval);
    }

    /// <summary>
    /// #4732: whether a housekeeping job (the Query Store backfill, archival, retention, the two cleanups and analysis)
    /// that last ran at <paramref name="lastRunUtc"/> is due at <paramref name="nowUtc"/>. The jobs used to decide from
    /// the elapsed time since their last run, so a wall clock that stepped backwards made it negative and each job waited
    /// out the step. A last run ahead of the clock can only be that step (a run is stamped with the clock at the time it
    /// runs), so it counts as due (<see cref="CollectorCadence.ClampDue"/>, the rule the collector schedule applies to
    /// <c>lastRun + interval</c>). A last run in the past decides exactly as "the interval has elapsed" did. One function for
    /// every job, with the clock passed in, so a test drives it without waiting.
    /// </summary>
    internal static bool HousekeepingIsDue(DateTime lastRunUtc, TimeSpan interval, DateTime nowUtc) =>
        CollectorCadence.IntervalElapsed(lastRunUtc, nowUtc, interval);

    /// <summary>#2058: fills the Query Store history the live path never takes — the 60-minute
    /// first-contact tail and clamp-bounded outage holes — newest-first, strictly behind the live
    /// path's floor, never past the resolved query_store retention. See
    /// RemoteCollectorService.QueryStoreBackfill for the worker itself.</summary>
    private async Task RunQueryStoreBackfillIfDueAsync(CancellationToken stoppingToken)
    {
        /* #2167: the off switch, checked BEFORE the due-time stamp so a disabled backfill does not quietly
           consume its own schedule — flipping it back on runs on the next due tick rather than waiting out
           an interval that elapsed while it was off. Read live from the setting (not captured), so the
           Settings window takes effect without restarting Lite, matching Darling's store-reload behavior. */
        if (!App.QueryStoreBackfillEnabled)
        {
            if (_queryStoreBackfillWasEnabled)
            {
                _queryStoreBackfillWasEnabled = false;
                _logger?.LogInformation("Query Store backfill disabled in settings — idling; in-flight slices finish and no new ones start");
            }

            return;
        }

        if (!_queryStoreBackfillWasEnabled)
        {
            _queryStoreBackfillWasEnabled = true;
            _logger?.LogInformation("Query Store backfill re-enabled in settings — resuming from the stored watermarks");
        }

        if (!HousekeepingIsDue(_lastQueryStoreBackfill, QueryStoreBackfillInterval, DateTime.UtcNow))
        {
            return;
        }

        _lastQueryStoreBackfill = DateTime.UtcNow;

        /* #2148: the hang protection lives INSIDE the tick, per server (see
           RemoteCollectorService.RunQueryStoreBackfillTickAsync) — a wedged slice is abandoned and
           quarantines only ITS server, so the tick itself is bounded by construction. A tick-level
           deadline here was the first cut and was wrong twice over (review catch, round 2): it stalled
           every server's backfill behind one wedge, and it would false-trip as fleet size grows
           because a shared deadline sized for one slice was applied to the sum of all of them. */
        try
        {
            await _collectorService.RunQueryStoreBackfillTickAsync(stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            /* Shutdown — quiet. */
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Query Store backfill tick failed");
        }
    }

    /// <summary>One log vocabulary for every abandonable ladder step (#2148): abandonment and
    /// still-wedged skips are ERRORS — the deadlines are generous multiples of healthy behavior, so
    /// either one is a defect signal, and this line is the difference between a diagnosable field
    /// report and "the charts just stopped".</summary>
    private void LogStepOutcome(AbandonableStepResult result, string stepName, TimeSpan deadline)
    {
        switch (result.Outcome)
        {
            case AbandonableStepOutcome.Faulted:
                _logger?.LogError(result.Exception, "{Step} failed", stepName);
                break;
            case AbandonableStepOutcome.Abandoned:
                _logger?.LogError(
                    "{Step} exceeded {Deadline}s and was ABANDONED — collection continues; the step is " +
                    "quarantined until the wedged task ends. This is a defect signal: please report it " +
                    "with this log file (#2148).",
                    stepName, (int)deadline.TotalSeconds);
                break;
            case AbandonableStepOutcome.SkippedStillRunning:
                _logger?.LogError(
                    "{Step} skipped — a previously-abandoned run is still wedged (#2148).", stepName);
                break;
            /* Completed and Cancelled are the quiet outcomes. */
        }
    }

    /// <summary>
    /// How soon a time-due archival pass that skipped a unit of work retries (#5731). The pass skips a table, a
    /// compaction group or a swap-journal replay when the store's write lock was not free within its budget; the
    /// rows stay where they were, so waiting out the whole <see cref="ArchiveInterval"/> would leave them there for
    /// an hour. Long enough that a retry does not hammer a lock a long read is holding.
    /// </summary>
    internal static readonly TimeSpan ArchiveRetryDelay = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The value <c>_lastArchiveTime</c> takes when an archival pass ends (#5731). A complete pass stamps the clock, so
    /// the next one is a full <see cref="ArchiveInterval"/> away. An incomplete one stamps
    /// <see cref="ArchiveRetryDelay"/> short of due: <see cref="HousekeepingIsDue"/> then reads it as due that long
    /// from now, through the same rule every other job uses.
    /// </summary>
    internal static DateTime ArchiveStampAfterRun(bool complete, DateTime nowUtc) =>
        complete ? nowUtc : nowUtc - (ArchiveInterval - ArchiveRetryDelay);

    private async Task RunArchivalIfDueAsync(CancellationToken cancellationToken = default)
    {
        if (_archiveService == null)
        {
            return;
        }

        var timeDue = HousekeepingIsDue(_lastArchiveTime, ArchiveInterval, DateTime.UtcNow);
        /* #9238: the data in the store (used blocks) counts, not the file length, because the file keeps its freed blocks. The data
           cannot exceed the file, so the used read (a connection under the read lock) is made only once the file has reached the
           reset point. #11410: the read waits UsedDataReadLockWait for the lock, not the UI's 100 ms budget, which long reads holding
           the lock outlasted at every tick. A null read leaves only the file's own ceiling (twice the reset point) to decide, and the
           next tick reads again. */
        var fileMb = _duckDb?.GetDatabaseSizeMb() ?? 0;
        double? usedMb = null;
        if (_duckDb != null && fileMb >= HotStoreReset.Mb)
        {
            /* #9250: a failed read leaves a trace: the first of a run, a periodic count, and the recovery. */
            var read = _duckDb.ReadUsedDataSize(UsedDataReadLockWait, cancellationToken);
            _usedDataReadRun.Record(read, fileMb, HotStoreReset);
            usedMb = read.Mb;
        }
        var sizeDue = _duckDb != null && HotStoreReset.IsReached(usedMb, fileMb);

        if (!timeDue && !sizeDue)
        {
            return;
        }

        var generationBefore = _duckDb?.ArchiveViewGeneration ?? 0;
        try
        {
            var complete = true;
            if (sizeDue)
            {
                if (usedMb is { } used && used >= HotStoreReset.Mb)
                {
                    _logger?.LogInformation("Store data ({UsedMb:F0} MB) reached the {Threshold:F0} MB reset point ({Source}), file {FileMb:F0} MB. Archiving all data and resetting the database",
                        used, HotStoreReset.Mb, HotStoreReset.Source, fileMb);
                }
                else
                {
                    _logger?.LogInformation("Store file ({FileMb:F0} MB) reached twice the {Threshold:F0} MB reset point ({Source}), data {UsedMb} MB or not read. Archiving all data and resetting the database",
                        fileMb, HotStoreReset.Mb, HotStoreReset.Source, usedMb is { } u ? u.ToString("F0", CultureInfo.InvariantCulture) : "not read");
                }
                /* #9250: the run ends only when the store was really reset. A deferred or failed reset leaves the
                   same failing reads in place, so their run (and its count) continues on the next tick. */
                if (await _archiveService.ArchiveAllAndResetAsync(cancellationToken))
                {
                    _usedDataReadRun.EndRunAfterReset();
                }
            }
            else
            {
                /* #5731: the housekeeping loop's stop token reaches the pass, so a service stop ends it between tables
                   instead of waiting out the whole pass. A stopped pass returns false and takes the retry stamp. */
                complete = await _archiveService.ArchiveOldDataAsync(hotDataDays: ArchiveService.HotDataDays, cancellationToken: cancellationToken);
            }
            _lastArchiveTime = ArchiveStampAfterRun(complete, DateTime.UtcNow);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Archival cycle failed");
            /* #8788: a pass that threw before it could record itself (the services record their own handled outcomes). */
            _archiveService.History?.Record(new StoreHousekeepingEvent(
                DateTime.UtcNow, sizeDue ? StoreHousekeepingHistory.KindSizeReset : StoreHousekeepingHistory.KindArchive,
                StoreHousekeepingHistory.OutcomeFailed, Message: ex.Message));
        }
        finally
        {
            /* #12229: the view generation goes up when a pass moved rows or files, which makes every archive span cold. The warm that follows
               retention in this tick reads them again. */
            if ((_duckDb?.ArchiveViewGeneration ?? 0) != generationBefore)
            {
                _archiveReadWarmPending = true;
            }
        }
    }

    private DateTime _lastQueryStoreIntervalNewestTime = DateTime.MinValue;

    private bool _queryStoreDerivedStartupDone;

    private bool _archiveReadWarmDone;

    /// <summary>The archive view generation as it was when the last warm began (#12240). Null until a warm ends.</summary>
    private long? _archiveReadWarmedGeneration;

    /// <summary>
    /// #12229: once per start, reads the archive footer ranges and spans the first analysis comparison would read cold
    /// (<see cref="ArchiveService.WarmArchiveReadsAsync"/>). It follows the first tick's archival and retention (#12240), so their changes to the
    /// archive leave the step after this one nothing to repeat. The stop token ends it quietly and leaves the step to run again.
    /// </summary>
    private async Task RunArchiveReadWarmOnceAsync(CancellationToken stoppingToken)
    {
        if (_archiveService == null || _archiveReadWarmDone)
        {
            return;
        }

        var generation = _duckDb?.ArchiveViewGeneration ?? 0;
        await _archiveService.WarmArchiveReadsAsync(stoppingToken);
        if (!stoppingToken.IsCancellationRequested)
        {
            _archiveReadWarmDone = true;
            _archiveReadWarmedGeneration = generation;
            _archiveReadWarmPending = false;
        }
    }

    /// <summary>Set when archival or retention changed the archive, so the step after retention reads the footers and spans again (#12229).</summary>
    private bool _archiveReadWarmPending;

    /// <summary>
    /// #12229: after retention, the last change in a tick that makes the spans cold, reads the archive footers and spans again when archival or retention
    /// changed the archive (<c>_archiveReadWarmPending</c>) or the view generation differs from the last warm's (#12240), which also catches a
    /// view rebuild outside this loop. A tick that changed nothing reads nothing. The stop token ends it quietly and leaves the warm due.
    /// </summary>
    private async Task RunArchiveReadWarmAfterPassAsync(CancellationToken stoppingToken)
    {
        if (_archiveService == null || !ArchiveReadWarmDue())
        {
            return;
        }

        var generation = _duckDb?.ArchiveViewGeneration ?? 0;
        await _archiveService.WarmArchiveReadsAsync(stoppingToken);
        if (!stoppingToken.IsCancellationRequested)
        {
            _archiveReadWarmedGeneration = generation;
            _archiveReadWarmPending = false;
        }
    }

    private bool ArchiveReadWarmDue() =>
        _archiveReadWarmPending || (_archiveReadWarmedGeneration is { } warmed && warmed != (_duckDb?.ArchiveViewGeneration ?? 0));

    /// <summary>
    /// #11388: once per start, on the maintenance loop's first tick, builds the Query Store derived files a format change left out. The
    /// archive pass is first due an hour after start, and until it runs the plan-regression cost read uses raw rows. The housekeeping
    /// loops wait for the first collection round to end and then one <see cref="HousekeepingInterval"/>, so the pass is never inside the first
    /// collection cycle or ahead of the first window. A derived-file build reads one source on a private connection and takes no store lock. The
    /// hot-day check and each hot-day build do take one hold of the store's read lock (#12219). The step shares the maintenance loop with archival and
    /// retention so it never overlaps them, and takes the same per-folder gate as the hourly pass.
    /// The stop token ends it quietly. A failed build is logged by the pass and left to the hourly pass, so the step is done either way.
    /// </summary>
    private async Task RunQueryStoreDerivedStartupOnceAsync(CancellationToken stoppingToken)
    {
        if (_archiveService == null || _queryStoreDerivedStartupDone)
        {
            return;
        }

        await _archiveService.ReconcileQueryStoreDerivedFilesAtStartupAsync(stoppingToken);
        if (!stoppingToken.IsCancellationRequested)
        {
            _queryStoreDerivedStartupDone = true;
        }
    }

    /// <summary>
    /// #9994 part 2: folds the Query Store rows committed since the last refresh into the newest-row table every
    /// <see cref="QueryStoreIntervalNewest.RefreshInterval"/>. A write lock busy for the whole budget skips the tick without a stamp, so the
    /// next tick retries. A failure is logged and the next tick retries too: a reader of a longer pending tail is slower, never wrong.
    /// </summary>
    private async Task RunQueryStoreIntervalNewestIfDueAsync(CancellationToken stoppingToken)
    {
        if (_duckDb == null || !HousekeepingIsDue(_lastQueryStoreIntervalNewestTime, QueryStoreIntervalNewest.RefreshInterval, DateTime.UtcNow))
        {
            return;
        }

        try
        {
            var outcome = await QueryStoreIntervalNewest.RefreshAsync(_duckDb, LocalDataService.WriteLockBudget, _logger, stoppingToken);
            if (outcome != QueryStoreIntervalNewest.RefreshOutcome.Skipped)
            {
                _lastQueryStoreIntervalNewestTime = DateTime.UtcNow;
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Query Store newest-row refresh failed; the next tick retries");
        }
    }

    private async Task RunRetentionIfDueAsync()
    {
        if (_retentionService == null || !HousekeepingIsDue(_lastRetentionTime, RetentionInterval, DateTime.UtcNow))
        {
            return;
        }

        try
        {
            /* The views must be rebuilt after a delete (see CleanupOldArchivesAndRefreshViewsAsync). */
            if (_duckDb != null)
            {
                /* #5731: null means the write lock stayed busy for the whole budget and nothing ran. Leave the stamp
                   alone so the next housekeeping tick retries instead of waiting out the interval. */
                var deleted = await _retentionService.CleanupOldArchivesAndRefreshViewsAsync(_duckDb, RetentionService.ArchiveRetentionMonths);
                if (deleted == null)
                    return;

                /* #12229: a delete rebuilt the views, which made every archive span cold; the warm step after this one reads them again. */
                if (deleted > 0)
                    _archiveReadWarmPending = true;

                /* #5820: the investigation tables' retention, as Darling's daily purge (a finished request and its
                   journal a year, a brief 90 days). They are not archived, so nothing else ages them out. Its own
                   catch: a busy lock or a failed purge is retried at the next pass and does not hold the archive
                   cleanup's stamp back. */
                try
                {
                    await new PerformanceMonitorLite.Database.DuckDbInvestigationStore(_duckDb).PurgeAsync();
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning(ex, "Investigation retention skipped; the next retention pass retries");
                }
            }
            else
                _retentionService.CleanupOldArchives(retentionMonths: RetentionService.ArchiveRetentionMonths);
            _lastRetentionTime = DateTime.UtcNow;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Retention cleanup failed");
            /* #8788: a cleanup that threw before it could record itself. */
            _retentionService.History?.Record(new StoreHousekeepingEvent(
                DateTime.UtcNow, StoreHousekeepingHistory.KindRetention, StoreHousekeepingHistory.OutcomeFailed, Message: ex.Message));
        }
    }

    /// <summary>
    /// Purges analysis findings past the shared retention horizon on a daily cadence.
    /// FindingStore has always declared CleanupOldFindingsAsync, but nothing scheduled it,
    /// so analysis_findings grew until a size-triggered ArchiveAllAndResetAsync incidentally
    /// wiped the WHOLE DuckDB (losing ALL findings, not just aged ones — analysis_findings is
    /// not in ArchiveService.ArchivableTables, so routine archival never touched it). This
    /// reads that horizon from the one place it is named (<see cref="AnalysisRetentionDefaults"/>)
    /// instead of a literal per site: the same rolling window the other editions intend, and the
    /// one Darling's daily purge rides. Gated on _duckDb — the dependency the cleanup needs —
    /// so it is independent of the parquet RetentionService. Never throws: logs and degrades
    /// like the archival/retention ticks above.
    /// </summary>
    private async Task RunFindingsCleanupIfDueAsync()
    {
        if (_duckDb == null || !HousekeepingIsDue(_lastFindingsCleanupTime, FindingsCleanupInterval, DateTime.UtcNow))
        {
            return;
        }

        try
        {
            await new AnalysisService(_duckDb).CleanupAsync(
                retentionDays: AnalysisRetentionDefaults.FindingsRetentionDays);
            _lastFindingsCleanupTime = DateTime.UtcNow;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Findings cleanup failed");
        }
    }

    /// <summary>#9596: how often the object usage chain pass looks for databases whose newest <c>index_object_stats</c> snapshot is ahead of their chain.
    /// The collector runs daily, so a pass within minutes of a collection leaves the chain behind for only that long, and a pass that finds nothing
    /// is one grouped read of the hot table.</summary>
    internal static readonly TimeSpan ObjectUsageChainInterval = TimeSpan.FromMinutes(5);

    private DateTime _lastObjectUsageChainTime = DateTime.MinValue;
    private ObjectUsageChainBuilder? _objectUsageChainBuilder;

    /// <summary>#12402: how often the per-day sums pass looks for closed days with no sums, and how many days one pass builds. Each day is one hold
    /// of the read lock, newest first, so a store from an earlier version fills its days over the passes while reads take the raw rows.</summary>
    internal static readonly TimeSpan ObjectUsageDaySumsInterval = TimeSpan.FromMinutes(10);

    internal const int ObjectUsageDaySumsDaysPerPass = 4;

    private DateTime _lastObjectUsageDaySumsTime = DateTime.MinValue;

    /// <summary>#12402: builds the sums of the closed days whose rows have no equal fingerprint in the catalog. Never throws but for a stop: a failed pass is logged and the next one retries.</summary>
    private async Task RunObjectUsageDaySumsIfDueAsync(CancellationToken stoppingToken)
    {
        if (_duckDb == null || !HousekeepingIsDue(_lastObjectUsageDaySumsTime, ObjectUsageDaySumsInterval, DateTime.UtcNow))
        {
            return;
        }

        try
        {
            var built = await ObjectUsageDaySums.BuildAsync(_duckDb, _logger, ObjectUsageDaySumsDaysPerPass, DateTime.UtcNow, stoppingToken);
            _lastObjectUsageDaySumsTime = DateTime.UtcNow;
            if (built > 0)
            {
                _logger?.LogInformation("Object usage day sums: built {Days} days", built);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Object usage day sums pass failed; the next pass retries");
        }
    }

    /// <summary>
    /// #9596: builds the chain of every database that is behind (a store from an earlier version backfills each database from its oldest stored
    /// snapshot here, in the background, while <c>get_object_usage</c> folds), then purges chain rows past their horizon. Never throws: a
    /// failed pass is logged and the next one retries.
    /// </summary>
    private async Task RunObjectUsageChainIfDueAsync(CancellationToken stoppingToken)
    {
        if (_duckDb == null || !HousekeepingIsDue(_lastObjectUsageChainTime, ObjectUsageChainInterval, DateTime.UtcNow))
        {
            return;
        }

        try
        {
            _objectUsageChainBuilder ??= new ObjectUsageChainBuilder(_duckDb);
            var built = await _objectUsageChainBuilder.BuildPassAsync(ObjectUsageChainBuilder.MaxStepsPerPass, stoppingToken);
            _lastObjectUsageChainTime = DateTime.UtcNow;
            _objectUsageChainPassEnded = true;
            if (built > 0)
            {
                _logger?.LogInformation("Object usage chain: built {Snapshots} snapshots", built);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _objectUsageChainPassEnded = true;
            _logger?.LogWarning(ex, "Object usage chain pass failed; the next pass retries");
        }
    }

    /// <summary>#9885: the most one server's warm spends reading and parsing statement texts. The parse is about 1 ms a text, so this is tens of thousands
    /// of texts; a store with more leaves the rest to the first reader, and what is parsed stays cached.</summary>
    internal static readonly TimeSpan ObjectUsageWarmBudget = TimeSpan.FromMinutes(2);

    private bool _objectUsageChainPassEnded;
    private readonly HashSet<int> _objectUsageWarmedServers = [];

    /// <summary>#9885: whether the MCP server is on. The warm runs only then, since only <c>get_object_usage</c> reads the cache it fills: a Lite with
    /// MCP off pays nothing. Set by the window that starts the MCP server; off until then.</summary>
    internal Func<bool> ObjectUsageWarmEnabled { get; set; } = static () => false;

    /// <summary>The parse cache the warm fills: the one <c>get_object_usage</c> reads, unless a test counts the parses in its own.</summary>
    internal PerformanceMonitor.Analysis.ObjectReferences.QueryTextScanCache ObjectUsageWarmCache { get; set; } = LocalDataService.ObjectUsageScanCache;

    /// <summary>The time budget of one server's warm. A test shortens it.</summary>
    internal TimeSpan ObjectUsageWarmBudgetPerServer { get; set; } = ObjectUsageWarmBudget;

    /// <summary>
    /// #9885: parses each enabled server's stored Query Store statement texts into the object usage parse cache, once per server per start, after
    /// the chain's first pass has ended (so the warm never competes with the first backfill) and only while the MCP server is on. It runs on this
    /// housekeeping loop, so no reader waits for it, ends with the loop's stop token, stops a server's warm at its time budget, and writes one
    /// Information line per server. A reader that arrives meanwhile is answered (the cache is thread-safe). Never throws apart from the stop:
    /// a failed server is logged and not retried until the next start.
    /// </summary>
    private async Task RunObjectUsageWarmOnceAsync(CancellationToken stoppingToken)
    {
        if (_duckDb == null || _serverManager == null || !_objectUsageChainPassEnded || !ObjectUsageWarmEnabled())
        {
            return;
        }

        var data = new LocalDataService(_duckDb);
        var windowStart = DateTime.UtcNow.AddDays(-PerformanceMonitorLite.Mcp.McpObjectUsageTools.MaxDaysBack);
        foreach (var server in _serverManager.GetEnabledServers())
        {
            stoppingToken.ThrowIfCancellationRequested();
            if (!ObjectUsageWarmEnabled())
            {
                return;
            }

            var serverName = RemoteCollectorService.GetServerNameForStorage(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(serverName);
            if (!_objectUsageWarmedServers.Add(serverId))
            {
                continue;
            }

            try
            {
                var warm = await data.WarmObjectUsageParseCacheAsync(serverId, windowStart, ObjectUsageWarmBudgetPerServer, ObjectUsageWarmCache, stoppingToken);
                _logger?.LogInformation(
                    "Object usage parse cache warmed for {Server}: {Parsed} of {Texts} statement texts parsed in {Elapsed} ms{Stopped}",
                    serverName, warm.Parsed, warm.Texts, (long)warm.Elapsed.TotalMilliseconds,
                    warm.StoppedByBudget ? " (stopped at the time budget; the first reader parses the rest)"
                        : warm.StoppedByCharCap ? " (stopped at the text size cap; the first reader parses the rest)" : "");
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Object usage parse cache warm failed for {Server}; the first reader parses its statements", serverName);
            }
        }
    }

    /// <summary>#6010: one evidence capture pass over Lite's database. A busy write lock or a failed read costs this tick only.</summary>
    private async Task RunInvestigationEvidenceAsync(CancellationToken token)
    {
        if (_duckDb == null)
        {
            return;
        }

        try
        {
            var requests = new PerformanceMonitorLite.Database.DuckDbInvestigationStore(_duckDb);
            var capture = new PerformanceMonitorLite.Investigations.LiteInvestigationEvidenceCapture(
                _duckDb, requests, _logger, collectorIntervalMinutes: (collector, serverId) =>
                    _scheduleManager is not null && _serverManager is not null
                        && _scheduleManager.GetFrequencyForStorageServer(_serverManager, serverId, collector) is { } minutes
                            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(minutes)
                            : -1);
            await capture.CaptureOnceAsync(token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Investigation evidence pass skipped; the next tick retries");
        }
    }

    /// <summary>
    /// Purges dismissed_archive_alerts rows past their retention horizon on a daily cadence. The
    /// sidecar was the one table in Lite with NO purge path at all (#1651): it is INSERT-only, and
    /// because it is in ArchiveService.PreservedConfigTables it is restored intact after the 512 MB
    /// emergency reset that incidentally bounds everything else — so it grew for the life of the
    /// install. It stays preserved (losing it resurrects every dismissal at once); this just gives it
    /// the age horizon it never had. Kept a SEPARATE tick from the findings cleanup above rather than
    /// folded into it so one purge failing cannot skip the other. Never throws: logs and degrades
    /// like the archival/retention ticks.
    /// </summary>
    private async Task RunDismissedAlertsCleanupIfDueAsync()
    {
        if (_duckDb == null || !HousekeepingIsDue(_lastDismissedAlertsCleanupTime, DismissedAlertsCleanupInterval, DateTime.UtcNow))
        {
            return;
        }

        var data = new LocalDataService(_duckDb);
        await RunDismissedAlertsPurgesAsync(
            () => data.PurgeOldDismissedArchiveAlertsAsync(),
            () => data.PurgeOldQueryTagSightingsAsync(),
            () => _lastDismissedAlertsCleanupTime = DateTime.UtcNow,
            _logger);
    }

    /// <summary>
    /// The two daily purges, each in its own try so neither can skip the other or hold back the gate. The
    /// dismissed-alerts gate advances as soon as that purge succeeds: a routine write-lock timeout in the
    /// sightings purge (#5989) must not turn the daily sweep into a per-tick one.
    /// </summary>
    internal static async Task RunDismissedAlertsPurgesAsync(Func<Task> purgeDismissedAlerts, Func<Task> purgeSightings, Action advanceGate, ILogger? logger)
    {
        try
        {
            await purgeDismissedAlerts();
            advanceGate();
        }
        catch (Exception ex)
        {
            LogPurgeFailure(logger, ex, "Dismissed-archive-alert cleanup", "nothing was purged and the next housekeeping tick retries");
        }

        /* #5989: the query-tag sightings age out on the same daily tick; only they are aged, the tags, assignments and rules are configuration. */
        try
        {
            await purgeSightings();
        }
        catch (Exception ex)
        {
            LogPurgeFailure(logger, ex, "Query-tag sightings cleanup", "nothing was purged and the next daily sweep retries");
        }
    }

    /// <summary>
    /// A failed daily purge. A write-lock timeout (#9196) is the routine outcome of a burst of reads holding the store, not a fault:
    /// one Warning line that names the holder, as the neighbouring passes write it, with no stack and no Error. Anything else keeps
    /// its Error with the exception.
    /// </summary>
    private static void LogPurgeFailure(ILogger? logger, Exception ex, string pass, string outcome)
    {
        if (ex is StoreLockTimeoutException timeout)
        {
            logger?.LogWarning("{Line}", StoreBusyReport.LogLine(pass, timeout, outcome));
            return;
        }

        logger?.LogError(ex, "{Pass} failed", pass);
    }

    /// <summary>
    /// Whether a finished analysis pass may route its findings to the notification channels: the master
    /// alerts switch AND the analysis family toggle — the same AND'd idiom Lite's connection edge already
    /// uses (<c>App.AlertsEnabled &amp;&amp; App.NotifyConnectionChanges</c>, MainWindow.xaml.cs) and the
    /// Darling twin of DarlingWorker.ShouldNotifyAnalysisFindings. #3464: the family toggle alone decided
    /// this on both SKUs, so an operator who flipped the master switch off still got analysis mail — the
    /// measured Darling incident delivered 38 minutes into a fleet-wide mute, and Lite's copy of the gate
    /// had the identical shape. The D0 split is unchanged: analysis still runs and persists regardless,
    /// so the Recommendations tab keeps filling while the channels stay silent. Static and pure over the
    /// live App statics so the truth table is testable without a background service.
    /// </summary>
    internal static bool ShouldNotifyAnalysisFindings() =>
        App.AlertsEnabled && App.AnalysisNotificationsEnabled;

    /// <summary>
    /// #3467: one same-statement-pileup evaluation per enabled server, per collection cycle — Lite's
    /// twin of the Darling worker's EvaluateSameStatementPileupAsync. Reads the newest active-query
    /// snapshot window (v_query_snapshots alone; the trigger must survive Query-Store-less
    /// deployments, #2296), hands it to the shared detector, and routes any detection through the
    /// SAME finding machinery the scheduled pass uses — mute-filter → materialize → drill-down →
    /// persist → notify-if-delivering — so the finding inherits the mute registry, the occurrence
    /// folding that makes episode two a recurrence on episode one's incident trail, notify_severity,
    /// and the incident-keyed cooldown, and adds no delivery SEMANTICS of its own. It is a new delivery
    /// call site, which is a different thing and is accounted for as one: the single NotifyAsync below
    /// sits under the ShouldNotifyAnalysisFindings local, carries its own #3465 census entry (Inline),
    /// and is pinned in both directions by AlertMasterSwitchSurfaceTests.
    ///
    /// <para>Production is gated by App.AnalysisEnabled (D0 — findings persist whatever the master
    /// switch says); delivery alone rides ShouldNotifyAnalysisFindings (#3464). The whole sweep is
    /// best-effort per cycle: a fault costs one log line and this cycle's evaluation, never the
    /// collection loop — a live pileup is re-derived by the next cycle for as long as it lasts.</para>
    /// </summary>
    private async Task RunPileupSweepAsync(CancellationToken stoppingToken)
    {
        if (!App.AnalysisEnabled || _duckDb == null || _serverManager == null || _notificationService == null)
        {
            return;
        }

        var notify = ShouldNotifyAnalysisFindings();
        var reader = new PileupSnapshotReader(_duckDb, _logger);
        var findingStore = new FindingStore(_duckDb);

        foreach (var server in _serverManager.GetEnabledServers())
        {
            if (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            var serverName = RemoteCollectorService.GetServerNameForStorage(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(serverName);

            try
            {
                /* Window floor: lookback + staleness margin behind "now", so the newest instant's
                   full baseline window is covered even when the newest snapshot is a few minutes
                   old. The detector applies the real staleness rule against the newest instant. */
                var floor = DateTime.UtcNow.AddMinutes(
                    -(SameStatementPileupDetector.BaselineLookbackMinutes + SameStatementPileupDetector.StaleSnapshotCutoffMinutes));
                var rows = await reader.ReadWindowAsync(serverId, floor, stoppingToken);
                if (rows.Count == 0)
                {
                    continue;
                }

                /* One evaluation per snapshot instant (see the field). The stamp advances only once
                   the instant's outcome is settled — evaluated clean, fully muted, or persisted —
                   never before the persist: stamped early, a transient InsertFindingsAsync fault
                   would mark a firing instant "done" and lose its finding for good if the episode
                   cleared before the next cycle. Left behind on a fault, the next cycle re-derives
                   instead, and the downstream machinery absorbs the replay — a duplicate persist
                   folds onto the same incident trail, a duplicate notify dies in the incident-keyed
                   cooldown (the Darling twin states the full argument). */
                var latest = DateTime.MinValue;
                foreach (var row in rows)
                {
                    if (row.CollectionTime > latest)
                    {
                        latest = row.CollectionTime;
                    }
                }

                if (_lastPileupSnapshotEvaluated.TryGetValue(serverId, out var evaluated) && latest <= evaluated)
                {
                    continue;
                }

                var detections = SameStatementPileupDetector.Evaluate(serverName, rows, DateTime.UtcNow);
                if (detections.Count == 0)
                {
                    _lastPileupSnapshotEvaluated[serverId] = latest;
                    continue;
                }

                /* The scheduled pass's two-phase persist, transplanted: mute-filter materializes the
                   survivors, drill-down evidence attaches between the phases, the insert commits the
                   set or nothing (#2448). */
                var context = new AnalysisContext
                {
                    ServerId = serverId,
                    ServerName = serverName,
                    TimeRangeStart = latest.AddMinutes(-SameStatementPileupDetector.BaselineLookbackMinutes),
                    TimeRangeEnd = latest,
                    /* #5558: the same-statement pileup is a node-local finding (queries that piled up on THIS node), so there is nothing to skip. */
                    SecondaryReplicaDatabases = SecondaryReplicaScope.NoneSkipped,
                    CancellationToken = stoppingToken,
                    ShutdownToken = stoppingToken,
                };

                var findings = await findingStore.FilterMutedFindingsAsync(
                    detections.Select(d => d.Story).ToList(), context);
                if (findings.Count == 0)
                {
                    _lastPileupSnapshotEvaluated[serverId] = latest;
                    continue;
                }

                var drillDownByHash = detections.ToDictionary(d => d.Story.StoryPathHash, d => d.DrillDown);
                foreach (var finding in findings)
                {
                    if (drillDownByHash.TryGetValue(finding.StoryPathHash, out var drillDown))
                    {
                        finding.DrillDown = drillDown;
                    }
                }

                await findingStore.InsertFindingsAsync(findings, context);
                _lastPileupSnapshotEvaluated[serverId] = latest;

                _logger?.LogWarning(
                    "Same-statement pileup detected on {Server}: {Count} finding(s) at snapshot {Snapshot:u}, peak severity {Severity:F2}",
                    serverName, findings.Count, latest, findings.Max(f => f.Severity));

                if (notify)
                {
                    await _notificationService.NotifyAsync(findings);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(
                    "Same-statement pileup evaluation failed for {Server} — skipped this cycle; the next cycle re-evaluates a fresher window: {Message}",
                    serverName, ex.Message);
            }
        }
    }

    /// <summary>
    /// Runs the triage engine for each enabled server on the independent
    /// AnalysisIntervalMinutes cadence and persists findings to DuckDB. Production is
    /// gated by App.AnalysisEnabled (default ON, D0); findings are only routed to the
    /// notification channels when the master alerts switch AND
    /// App.AnalysisNotificationsEnabled are both on (#3464).
    /// </summary>
    private async Task RunAnalysisIfDueAsync(CancellationToken stoppingToken)
    {
        /* Analysis production is gated by AnalysisEnabled, NOT by the notification toggle
           (D0). Skip when disabled, or when dependencies aren't injected in this path. */
        if (!App.AnalysisEnabled ||
            _duckDb == null || _serverManager == null || _notificationService == null)
        {
            return;
        }

        /* D0: deliver findings only when the master switch AND the notification toggle are both on
           (#3464 — the toggle alone let analysis mail through a fleet-wide mute). Analysis runs+persists
           regardless; this inner gate controls delivery alone. */
        var notify = ShouldNotifyAnalysisFindings();

        if (!HousekeepingIsDue(_lastAnalysisTime, TimeSpan.FromMinutes(App.AnalysisIntervalMinutes), DateTime.UtcNow))
        {
            return;
        }
        _lastAnalysisTime = DateTime.UtcNow;

        var timeout = TimeSpan.FromSeconds(App.AnalysisTimeoutSeconds);
        var planFetcher = new SqlPlanFetcher(_serverManager);

        foreach (var server in _serverManager.GetEnabledServers())
        {
            if (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            var serverName = RemoteCollectorService.GetServerNameForStorage(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(serverName);

            /* Skip a server whose previous analysis is still running — a hung
               connection that outlived its timeout would otherwise pile up tasks. The skip is
               still right; what was wrong is that it used to happen in silence. */
            if (!_analysisInFlight.TryAdd(serverId, new AnalysisPassState(DateTime.UtcNow)))
            {
                ReportStuckAnalysis(serverId, serverName, timeout);
                continue;
            }

            CancellationTokenSource? passCts = null;
            var passStarted = false;

            try
            {
                /* Fresh AnalysisService per server: IsAnalyzing is a single instance
                   flag, so a shared instance whose task is abandoned on timeout would
                   block analysis for every other server. */
                /* #3896: this server's collector cadences, so a collector an operator slowed past twice a
                   day keeps its latest-value facts between runs instead of flapping them pass to pass —
                   which would resolve, then re-fire, the findings and notifications built on them. */
                var schedules = _scheduleManager;
                var servers = _serverManager;
                /* #3941: the store's shared baseline tier — this service is fresh per pass, and without the tier every
                   pass recomputed every 30-day baseline; with it, a pass inside an analysis hour another pass (or the
                   MCP host, or the Recommendations tab) already computed reads none. */
                var analysisService = new AnalysisService(
                    _duckDb,
                    planFetcher,
                    collectorFrequencyMinutes: schedules is null
                        ? null
                        : (id, collector) => schedules.GetFrequencyForStorageServer(servers, id, collector),
                    baselineCache: BaselineCache.For(_duckDb));

                /* #2412: the TOKEN is the timeout now; the Task.Delay below is only this loop's
                   patience. Two things had to change for the budget to mean anything.

                   The pass has to leave this thread. DuckDB.NET implements no async execution —
                   every read completes synchronously on whichever thread called it — so an
                   AnalyzeAsync invoked here ran the whole fact-collection phase INLINE and handed
                   back an already-completed task. The race below could never fire for the phase
                   that would actually be slow, and a wedged read took the entire collection loop
                   down with it rather than just this server's analysis. Task.Run puts the pass on
                   the pool, which makes the race real and keeps collection alive regardless.

                   And something has to raise the cancellation. CancelAfter does it at the same
                   budget the loop waits on. Arming it BEFORE the task exists means Cancel can
                   never race the completion continuation's Dispose. */
                passCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                passCts.CancelAfter(timeout);

                var cts = passCts;
                var analyzeTask = Task.Run(
                    () => analysisService.AnalyzeAsync(serverId, serverName, hoursBack: 4, cts.Token, scheduledPass: true),
                    CancellationToken.None);

                /* Clear the in-flight marker only when the task truly finishes — not
                   when the timeout below moves us on — so a hung server is not relaunched. */
                _ = analyzeTask.ContinueWith(
                    completed =>
                    {
                        _analysisInFlight.TryRemove(serverId, out _);
                        cts.Dispose();
                    },
                    TaskScheduler.Default);

                /* From here the continuation owns the marker and the token source. Neither
                   Task.Run nor ContinueWith throws, so there is no window where the pass exists
                   without something committed to cleaning up after it. */
                passStarted = true;

                /* Wait the budget PLUS a short grace, so a pass that honours its cancellation is
                   seen finishing here. Losing that race now carries real information: the pass was
                   asked to stop and did not. Note this delay observes the stopping token and so
                   collapses the moment it fires — shutdown is handled by the hold below, not here. */
                var finished = await Task.WhenAny(
                    analyzeTask, Task.Delay(timeout + AnalysisUnwindGrace, stoppingToken));

                if (stoppingToken.IsCancellationRequested)
                {
                    /* Hold briefly for the pass to unwind instead of orphaning it (the Darling
                       twin's #2299 discipline). Offloading onto the pool is what makes this
                       necessary: the store work used to run inline on this thread and so could not
                       still be in flight at this line, and now it can — walking away from it
                       mid-InsertFindingsAsync leaves that write to be torn off by process
                       teardown. CancellationToken.None on purpose: stoppingToken has already
                       FIRED, so passing it here would cancel the wait instantly and defeat the
                       grace entirely. A pass that outlives the hold is left to the in-flight
                       marker, which keeps it from being relaunched either way. */
                    try
                    {
                        await analyzeTask.WaitAsync(AnalysisUnwindGrace, CancellationToken.None);
                    }
                    catch (OperationCanceledException)
                    {
                        /* Shutdown — quiet and expected. */
                    }
                    catch (TimeoutException)
                    {
                        _logger?.LogDebug(
                            "Analysis for {Server} did not unwind within {Grace}s of shutdown — it is abandoned in place",
                            serverName, (int)AnalysisUnwindGrace.TotalSeconds);
                    }

                    break;
                }

                if (finished != analyzeTask)
                {
                    _logger?.LogWarning(
                        "Scheduled analysis for {Server} exceeded {Timeout}s and has not unwound the cancellation raised at that budget — skipped this cycle. The server stays skipped while the pass remains in flight; it will be reported again if it stays that way.",
                        serverName, App.AnalysisTimeoutSeconds);
                    continue;
                }

                /* Analysis already persisted via SaveFindingsAsync inside AnalyzeAsync.
                   Only route findings to the notification channels when delivery is on. */
                var findings = await analyzeTask;

                /* A pass cut short at its budget unwound as asked and returned nothing, so there
                   is nothing to route — say that, rather than letting a cancelled cycle read as a
                   clean all-clear. Gated on the empty result as well as the token so that a pass
                   which genuinely finished in the last instant before the deadline still delivers
                   what it found; the only thing the two conditions can jointly mislabel is a real
                   run that found nothing, whose delivery would have been a no-op anyway. */
                if (findings.Count == 0 && cts.IsCancellationRequested)
                {
                    _logger?.LogWarning(
                        "Scheduled analysis for {Server} exceeded {Timeout}s and was cancelled — no findings this cycle; the next cycle recomputes them",
                        serverName, App.AnalysisTimeoutSeconds);
                    continue;
                }

                if (notify)
                {
                    await _notificationService.NotifyAsync(findings);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Scheduled analysis failed for {Server}", serverName);
                /* If the pass was never launched (e.g. the ctor threw), no continuation exists to
                   clear the marker or release the token source — do both here or this server is
                   skipped forever, which is the very defect this loop is being fixed for. Once the
                   pass IS running the continuation owns them, and clearing them here would both
                   pull the token out from under a live pass and re-admit it next cycle. */
                if (!passStarted)
                {
                    _analysisInFlight.TryRemove(serverId, out _);
                    passCts?.Dispose();
                }
            }
        }
    }

    /// <summary>
    /// #2412: reports a server whose analysis pass is still in flight from an earlier cycle. The
    /// in-flight guard is deliberately released only on true completion — that is what stops a hung
    /// server piling up tasks — but it also means a pass that never completes leaves the marker set
    /// for the life of the process, and every later cycle skipped that server with nothing said. A
    /// cancellation raised at the budget clears the great majority of those; what remains is the
    /// pass wedged where no token reaches, and this is what makes that visible instead of silent.
    /// </summary>
    private void ReportStuckAnalysis(int serverId, string serverName, TimeSpan timeout)
    {
        if (!_analysisInFlight.TryGetValue(serverId, out var state))
        {
            /* Finished between the TryAdd above and this read — it was never stuck. */
            return;
        }

        state.SkippedCycles++;

        var inFlightFor = DateTime.UtcNow - state.StartedUtc;
        var reportAfter =
            (timeout * StuckAnalysisMultiple) *
            Math.Pow(2, Math.Min(state.ReportCount, StuckAnalysisMaxBackoffDoublings));

        if (inFlightFor < reportAfter)
        {
            return;
        }

        state.ReportCount++;

        _logger?.LogError(
            "Scheduled analysis for {Server} has been in flight for {Minutes:F0} minutes — over {Multiple}x its {Timeout}s budget — and did not stop when cancelled at that budget. {Skipped} analysis cycle(s) have been skipped for this server since, and every later cycle is skipped too until the pass unwinds or the app restarts. Analysis for every other server is unaffected.",
            serverName, inFlightFor.TotalMinutes, StuckAnalysisMultiple, App.AnalysisTimeoutSeconds, state.SkippedCycles);
    }

    private void LogProcessMemory()
    {
        try
        {
            using var process = Process.GetCurrentProcess();
            var wsMiB = process.WorkingSet64 / 1024 / 1024;
            var privMiB = process.PrivateMemorySize64 / 1024 / 1024;
            var gcMiB = GC.GetTotalMemory(forceFullCollection: false) / 1024 / 1024;
            WriteProcessMemoryLine(_logger, wsMiB, privMiB, gcMiB);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Failed to read process memory stats");
        }
    }

    /// <summary>The once-a-minute process memory line's text.</summary>
    internal const string ProcessMemoryTemplate = "Process memory: WS={WorkingSetMiB} MiB, Private={PrivateMiB} MiB, GC heap={GcMiB} MiB";

    /// <summary>Writes the once-a-minute process memory line (#9994).</summary>
    internal static void WriteProcessMemoryLine(ILogger? logger, long wsMiB, long privMiB, long gcMiB) =>
        logger?.LogInformation(ProcessMemoryTemplate, wsMiB, privMiB, gcMiB);

}
