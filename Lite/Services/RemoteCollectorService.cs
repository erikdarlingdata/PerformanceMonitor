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
using System.Data;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;


namespace PerformanceMonitorLite.Services;

/// <summary>
/// Tracks the health state of an individual collector.
/// </summary>
public class CollectorHealthEntry
{
    public int ServerId { get; set; }
    public string CollectorName { get; set; } = "";
    public DateTime? LastSuccessTime { get; set; }
    public string? LastErrorMessage { get; set; }
    public int ConsecutiveErrors { get; set; }

    /*
     * Set when a collector hits a non-transient permission error
     * (SQL errors 229 / 297 / 300), cleared by its next success. While the
     * same denial repeats the scheduler tries the collector less often
     * (RefusedCollectorBackoff, #6186) so we don't churn the log with
     * identical denials every interval, and never stops trying for good:
     * a permission granted later is picked up at the next try.
     */
    public bool IsPermissionRestricted { get; set; }

    /*
     * Set when the collector's Extended Events session could not be
     * created or started (issue #1086). Distinct from a query failure:
     * capture is non-functional even though reads would "succeed" with
     * zero rows. Cleared on the next successful run. MainWindow raises
     * a one-time tray notification on the false→true transition.
     */
    public bool XeSessionUnavailable { get; set; }
    public string? XeSessionMessage { get; set; }
}

/// <summary>
/// Thrown when an Extended Events session a collector needs cannot be created or started, so a missing session
/// is never read as a zero-row success (#1086). The ring-buffer READS raise it too, through <see cref="ForFailedRead"/> (#4731).
/// </summary>
public class XeSessionEnsureException : Exception
{
    public string SessionKind { get; }

    /// <summary>
    /// True when this always-on ensure already failed and logged at full level on an earlier cycle with no success since (#4964),
    /// so <c>RunCollectorAsync</c> logs it at Debug. Classification is unchanged. The long-query trace carries its repeat on
    /// <see cref="RunTelemetry.TraceFaultRepeatsAtDebug"/> instead.
    /// </summary>
    public bool RepeatsAtDebug { get; internal set; }

    public XeSessionEnsureException(string sessionKind, SqlException inner)
        : this(sessionKind, inner, sessionMissing: !SaysNothingOfTheSession(inner))
    {
    }

    /// <param name="sessionMissing">Whether any database is known to have no session, whichever failure <paramref name="inner"/> is.</param>
    public XeSessionEnsureException(string sessionKind, SqlException inner, bool sessionMissing)
        : this(sessionKind, inner, !sessionMissing
            ? $"Could not connect to check the {sessionKind}{CollectorWatchRules.SessionFailedSubject}{inner.Message}"
            : $"{CollectorWatchRules.SessionEnsureFailed}{sessionKind}{CollectorWatchRules.SessionFailedSubject}{AlwaysOnXeSessions.DescribeFailure(inner)}")
    {
    }

    /// <summary>A connection that failed, dropped or timed out: the session can still be recording, so the watched range must not
    /// count the run as lost (#14254). SqlClient reports a broken connection with class 20 or higher.</summary>
    internal static bool SaysNothingOfTheSession(SqlException inner) =>
        inner.Class >= 20 || SqlErrorClassification.IsTransient(inner.Number);

    private XeSessionEnsureException(string sessionKind, SqlException inner, string message)
        : base(message, inner)
    {
        SessionKind = sessionKind;
    }

    /// <summary>
    /// The failure met on the ring-buffer READ instead of the ensure (#4731). Classified like the ensure failure,
    /// with a message that says the read failed.
    /// </summary>
    public static XeSessionEnsureException ForFailedRead(string sessionKind, SqlException inner)
        => new(sessionKind, inner, $"{CollectorWatchRules.SessionReadFailed}{sessionKind}{CollectorWatchRules.SessionFailedSubject}{inner.Message}");

    public new SqlException InnerException => (SqlException)base.InnerException!;
}

/// <summary>
/// Summary of collector health across all collectors.
/// </summary>
public class CollectorHealthSummary
{
    public int TotalCollectors { get; set; }
    public int ErroringCollectors { get; set; }
    public int LoggingFailures { get; set; }
    public List<CollectorHealthEntry> Errors { get; set; } = new();

    /*
     * Collectors whose XE session couldn't be created/started (#1086).
     * Tracked separately from Errors because a PERMISSIONS-classified
     * failure deliberately does not increment ConsecutiveErrors, so it
     * would otherwise be invisible here.
     */
    public List<CollectorHealthEntry> XeSessionFailures { get; set; } = new();
}

/// <summary>
/// Base service for collecting performance data from remote SQL Servers.
/// Partial class - individual collectors are in separate files.
/// </summary>
public partial class RemoteCollectorService
{
    private readonly DuckDbInitializer _duckDb;

    /// <summary>
    /// The archive-view answers to the watermark reads, per archive generation. See
    /// <see cref="ArchiveWatermarkCache"/> and <see cref="ReadArchiveViewAsync"/>.
    /// </summary>
    private readonly ArchiveWatermarkCache _archiveWatermarks = new();

    /// <summary>
    /// The shared limit on expensive archive reads (#5377); see <see cref="ArchiveReadLimiter"/> for the lock
    /// order. A test swaps in its own instance so it never holds a slot of the process-wide one.
    /// </summary>
    private ArchiveReadLimiter _archiveReadLimiter = ArchiveReadLimiter.Shared;

    /// <summary>Test seam (#5377): replaces the process-wide limiter for this service.</summary>
    internal ArchiveReadLimiter ArchiveReadLimiterForTests { set => _archiveReadLimiter = value; }

    /// <summary>Test seam (#5377): called with "limiter", "readlock", then "read" as an archive read reaches each step. Null in production.</summary>
    internal Action<string>? ArchiveReadStepForTests { get; set; }

    /// <summary>Test seam (#5377): called right after an archive read samples the archive generation, before the cache is consulted. Null in production.</summary>
    internal Action? ArchiveGenerationSampledForTests { get; set; }

    private int _archiveViewReads;

    /// <summary>Test seam (#5377): how many archive-view reads have run (cache misses that reached DuckDB).</summary>
    internal int ArchiveViewReadsForTests => Volatile.Read(ref _archiveViewReads);

    private readonly ServerManager _serverManager;
    private readonly ScheduleManager _scheduleManager;
    private readonly ILogger<RemoteCollectorService>? _logger;
    private readonly InstallIdStore? _installIdStore;

    /// <summary>
    /// This install's id (#4961), or null with no store or when the store cannot give one (see <see cref="InstallIdFailure"/>).
    /// Resolved on first use so parallel sweeps share one resolve. A cycle with no id creates, starts and drops no session.
    /// </summary>
    internal string? GetInstallId() => _installIdStore?.GetId();

    /// <summary>Why the store has no id right now, or null: there is none to explain (an id is held, or the service has no store).</summary>
    internal string? InstallIdFailure() => _installIdStore?.Failure;

    private readonly DeltaCalculator _deltaCalculator;
    public DeltaCalculator DeltaCalculator => _deltaCalculator;

    /* #9529: the estimated plans query_snapshots fetched recently, kept between runs so a statement that is still
       running is not asked for the same plan every minute. One per service, like the delta calculator. */
    private readonly QuerySnapshotPlanCache _snapshotPlanCache = new();

    /// <summary>
    /// Limits concurrent connection <em>opens</em> (login storm). A slot is held for one connect attempt and released when
    /// OpenAsync returns or fails, never across RetryHelper's backoff (#4722). It does not cap open connections.
    /// </summary>
    private static readonly SemaphoreSlim s_connectionThrottle = new(7, 7);

    /// <summary>
    /// Serializes MFA authentication attempts to prevent multiple popups.
    /// Only one MFA authentication can happen at a time.
    /// </summary>
    private static readonly SemaphoreSlim s_mfaAuthLock = new(1, 1);

    /// <summary>
    /// Command timeout for DMV queries in seconds.
    /// </summary>
    private const int CommandTimeoutSeconds = 30;

    /// <summary>
    /// Connection timeout for SQL Server connections in seconds. Read from App settings each call.
    /// </summary>
    private static int ConnectionTimeoutSeconds => App.ConnectionTimeoutSeconds;

    /// <summary>
    /// What one collector run hands its collection_log row: the fetch/store split (#1180) and the note a run that
    /// succeeded but collected nothing leaves (#1837). Read by <see cref="RunCollectorAsync"/>.
    /// </summary>
    internal sealed class RunTelemetry
    {
        public long SqlMs { get; set; }
        public long StorageMs { get; set; }

        /// <summary>
        /// The note the runner authored (empty enumeration, failed probe, whole-cycle budget abandonment).
        /// <see cref="Note"/> is the whole of what the collection_log row receives.
        /// </summary>
        public string? HostNote { get; set; }

        /// <summary>#6254: this run's <c>collection_log.read_source</c> (where Query Store was read); null when the server has no replica set.</summary>
        public string? ReadSource { get; set; }

        /// <summary>The labelled counts the definition measured this cycle (#3161), copied off <see cref="CollectorContext.Measurements"/> at the storage phase.</summary>
        public List<CollectorMeasurement> Measurements { get; } = new();

        /// <summary>
        /// What this run puts in <c>collection_log.error_message</c>: <see cref="HostNote"/> then <see cref="Measurements"/>, through the
        /// shared <see cref="CollectorMeasurementNote.Compose"/> that Darling's <c>CollectorRunResult.Note</c> also uses.
        /// Computed, not settable, so a definition-supplied count cannot be dropped by one host (CONTRIBUTING two-store parity).
        /// </summary>
        public string? Note => CollectorMeasurementNote.Compose(HostNote, Measurements);

        /// <summary>Clears both halves for a new run. Called at the top of every collector.</summary>
        public void ResetNote()
        {
            HostNote = null;
            ReadSource = null;
            Measurements.Clear();
        }

        /// <summary>True for a cycle the #2673 whole-server budget gave up on. A field, not parsed from <see cref="Note"/>. Darling's twin is CollectorRunResult.Abandoned.</summary>
        public bool Abandoned { get; set; }

        /// <summary>
        /// True when the collector rethrew a long-query trace failure already logged at full level, with no create since (#4964).
        /// <c>RunCollectorAsync</c> logs it at Debug. Classification is unchanged.
        /// </summary>
        public bool TraceFaultRepeatsAtDebug { get; set; }

        /// <summary>The per-database rollup for a run that fanned out, null for one that did not (#2472).
        /// Lives beside the fetch/store split for the same reason it does: both are things one run has to
        /// hand its own collection_log row, and both are meaningless once the next run resets the slot.</summary>
        public FanoutCost? Fanout { get; set; }
    }

    /// <summary>
    /// Per-run telemetry keyed by SERVER, because servers run in parallel and one server's reset must not blank another's timings or note.
    /// Sufficient only while collectors on one server never overlap, so the scheduled sweep, a new tab's run and its on-load
    /// re-collection are serialized per server by <see cref="AcquireServerRunAsync"/> (#7215). A collector that runs another
    /// inside itself does so under its caller's hold.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, RunTelemetry> _runTelemetry = new();

    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, SemaphoreSlim> _serverRunLocks = new();

    /// <summary>
    /// Waits for this server's turn to run collectors and returns the hold; dispose it when the loop ends. Servers do not
    /// wait for each other. Not re-entrant: take it only at an entry point, never inside <see cref="RunCollectorAsync"/>.
    /// </summary>
    public async Task<IDisposable> AcquireServerRunAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        var gate = _serverRunLocks.GetOrAdd(GetServerId(server), static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken);
        return new ServerRunHold(gate);
    }

    private sealed class ServerRunHold(SemaphoreSlim gate) : IDisposable
    {
        private int _released;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                gate.Release();
            }
        }
    }

    /// <summary>This server's telemetry slot, created on first use.</summary>
    internal RunTelemetry TelemetryFor(int serverId) =>
        _runTelemetry.GetOrAdd(serverId, static _ => new RunTelemetry());

    /// <summary>
    /// Tracks health state per collector per server.
    /// </summary>
    private readonly Dictionary<(int ServerId, string CollectorName), CollectorHealthEntry> _collectorHealth = new();
    private readonly object _healthLock = new();

    /// <summary>
    /// Tracks consecutive failures of the collection_log INSERT itself.
    /// </summary>
    private int _logInsertFailures;

    /// <summary>
    /// Per-server time of the last master-enumeration failure that looked like a permission problem, so database-scoped collectors
    /// use the connection's own catalog instead of re-probing master each cycle (Azure SQL DB, #857). A throttle, not a verdict:
    /// it expires after <see cref="AzureMasterRecheckInterval"/> and is dropped when the server returns from an outage (#1506).
    /// </summary>
    private readonly Dictionary<int, DateTime> _azureMasterInaccessibleSince = new();
    private readonly object _azureMasterLock = new();

    /// <summary>How long a master-inaccessible verdict stands before master is probed again (#857).</summary>
    private static readonly TimeSpan AzureMasterRecheckInterval = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Servers observed offline and not yet seen online again. A server coming back is the signal to
    /// drop cached judgements about it that its outage could have poisoned (#1506).
    /// </summary>
    private readonly HashSet<int> _serversSeenOffline = new();

    /// <summary>
    /// The reason last announced for each server the sweep skips (#9769), so a server that stays skipped for the same reason is
    /// named once rather than every cycle. A new reason announces again, and a server coming back online forgets its entry.
    /// </summary>
    private readonly Dictionary<int, string> _skipReasonsAnnounced = new();

    public RemoteCollectorService(
        DuckDbInitializer duckDb,
        ServerManager serverManager,
        ScheduleManager scheduleManager,
        ILogger<RemoteCollectorService>? logger = null,
        InstallIdStore? installIdStore = null)
    {
        _duckDb = duckDb;
        s_queryTagFlushDb = duckDb;
        _serverManager = serverManager;
        _scheduleManager = scheduleManager;
        _logger = logger;
        _installIdStore = installIdStore;
        _deltaCalculator = new DeltaCalculator(logger);
        _ignoredWaitTypes = new Lazy<HashSet<string>>(LoadIgnoredWaitTypes);
    }

    /// <summary>
    /// Seeds the delta calculator cache from DuckDB to survive application restarts.
    /// Should be called once during application startup.
    /// </summary>
    public Task SeedDeltaCacheAsync() => _deltaCalculator.SeedFromDatabaseAsync(_duckDb);

    /// <summary>
    /// Gets a summary of collector health for a specific server connection.
    /// </summary>
    public CollectorHealthSummary GetHealthSummary(ServerConnection server)
        => GetHealthSummary(GetServerId(server));

    /// <summary>
    /// Gets a summary of collector health. When serverId is provided, filters to that server only.
    /// </summary>
    public CollectorHealthSummary GetHealthSummary(int? serverId = null)
    {
        lock (_healthLock)
        {
            var summary = new CollectorHealthSummary
            {
                LoggingFailures = _logInsertFailures
            };

            foreach (var entry in _collectorHealth.Values)
            {
                if (serverId.HasValue && entry.ServerId != serverId.Value)
                    continue;

                summary.TotalCollectors++;

                if (entry.ConsecutiveErrors > 0)
                {
                    summary.ErroringCollectors++;
                    summary.Errors.Add(entry);
                }

                if (entry.XeSessionUnavailable)
                {
                    summary.XeSessionFailures.Add(entry);
                }
            }

            return summary;
        }
    }

    /// <summary>Clears collector health entries for a removed server, and its blocked process threshold refusal (#9743).</summary>
    public void ClearHealthForServer(int serverId)
    {
        BlockedProcessThresholdBootstrap.Forget(serverId);
        lock (_healthLock)
        {
            var keys = _collectorHealth.Keys.Where(k => k.ServerId == serverId).ToList();
            foreach (var key in keys)
                _collectorHealth.Remove(key);
            _refusedBackoffs.TryRemove(serverId, out _);
        }

        _skipNotice.Forget(serverId);
    }

    /// <summary>
    /// Clears collector health entries for all servers NOT in the provided set.
    /// Used after Manage Servers to purge stale entries for removed servers.
    /// </summary>
    public void ClearHealthExcept(HashSet<int> activeServerIds)
    {
        lock (_healthLock)
        {
            var keys = _collectorHealth.Keys
                .Where(k => !activeServerIds.Contains(k.ServerId))
                .ToList();
            foreach (var key in keys)
                _collectorHealth.Remove(key);
            foreach (var backedOffServer in _refusedBackoffs.Keys.Where(k => !activeServerIds.Contains(k)).ToList())
                _refusedBackoffs.TryRemove(backedOffServer, out _);
        }

        _skipNotice.ForgetExcept(activeServerIds);
    }

    /// <summary>
    /// Records a collector execution result for health tracking.
    /// </summary>
    internal void RecordCollectorResult(int serverId, string collectorName, string status, string? errorMessage = null, bool xeSessionUnavailable = false, bool timedOut = false)
    {
        lock (_healthLock)
        {
            var key = (serverId, collectorName);
            if (!_collectorHealth.TryGetValue(key, out var entry))
            {
                entry = new CollectorHealthEntry { ServerId = serverId, CollectorName = collectorName };
                _collectorHealth[key] = entry;
            }

            entry.XeSessionUnavailable = xeSessionUnavailable;
            entry.XeSessionMessage = xeSessionUnavailable ? errorMessage : null;

            if (status == "SUCCESS")
            {
                entry.LastSuccessTime = DateTime.UtcNow;
                entry.ConsecutiveErrors = 0;
                entry.IsPermissionRestricted = false;
                GetRefusedBackoff(serverId).Record(collectorName, refused: false, null, DateTime.UtcNow, TimeSpan.Zero);
            }
            else if (status == "PERMISSIONS")
            {
                /* Permission errors are not transient — don't count as failures
                   (which would show FAILING) but don't count as success either.
                   Record the error message so the user can see what's wrong,
                   and flag the collector so the scheduler backs off from it
                   (#6186): the same denial run after run is tried less often,
                   up to hourly, and the first success or a different answer
                   restores the normal interval. */
                entry.LastErrorMessage = errorMessage;
                entry.IsPermissionRestricted = true;
                GetRefusedBackoff(serverId).Record(
                    collectorName, refused: true, errorMessage, DateTime.UtcNow, RefusalInterval(serverId, collectorName));
            }
            else if (status == "YIELDED")
            {
                /* Deliberate 1s lock-timeout yield (#1805): evidence about the target's lock
                   contention, not the monitor — neither a success (a yield is not proof the
                   collector works, so the error streak is not reset) nor a failure (the guard
                   worked as designed, so the streak does not grow). The collection_log row is
                   the visible record. */
            }
            else if (status == EnumeratedCollectorDriver.AbandonedStatus)
            {
                /* #2801: a cycle the #2673 wall-clock budget abandoned. Exactly the YIELDED reasoning
                   above and for the same reason: the guard worked as designed, so the error streak must
                   not grow, and nothing was collected, so it is not proof the collector works and must
                   not reset the streak either. This arm is load-bearing rather than tidy -- the chain
                   ends in an ELSE, so without it a new status silently becomes an error here and shows
                   the collector FAILING. The message still reaches the collection_log row, which is the
                   visible record. */
            }
            else
            {
                entry.LastErrorMessage = errorMessage;
                entry.ConsecutiveErrors++;
                /* #8891: a statement that timed out extends its own streak under one fixed answer, so a collector that times out
                   run after run is tried less often instead of holding up the collectors after it in this server's sweep. Any
                   other error is a different answer from the server, and the streak ends. */
                var timeout = timedOut && status == "ERROR";
                GetRefusedBackoff(serverId).Record(
                    collectorName,
                    refused: timeout,
                    timeout ? RefusedCollectorBackoff.TimedOutAnswer : null,
                    DateTime.UtcNow,
                    timeout ? RefusalInterval(serverId, collectorName) : TimeSpan.Zero);
            }
        }
    }

    /* #6186: per server, the collectors the server keeps refusing with the same answer, or whose statement keeps timing out
       (#8891), and when each is tried next. In memory: a restart tries every collector once at its normal interval. */
    private readonly ConcurrentDictionary<int, RefusedCollectorBackoff> _refusedBackoffs = new();

    /* #9938: the target facts behind each gated collector's last skip line, so the line is written at INFO once and not every cycle. */
    private readonly CollectorSkipNotice _skipNotice = new();

    internal CollectorSkipNotice SkipNotice => _skipNotice;

    internal RefusedCollectorBackoff GetRefusedBackoff(int serverId) =>
        _refusedBackoffs.GetOrAdd(serverId, static _ => new RefusedCollectorBackoff());

    /// <summary>The collector's normal interval on this server, for its refusal backoff; one minute when the schedule does not say.</summary>
    private TimeSpan RefusalInterval(int serverId, string collectorName)
    {
        var minutes = _scheduleManager is not null && _serverManager is not null
            ? _scheduleManager.GetFrequencyForStorageServer(_serverManager, serverId, collectorName)
            : null;
        return TimeSpan.FromMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(minutes ?? 1));
    }

    /// <summary>
    /// #6186: true while a collector the server keeps refusing with the same answer, or whose statement keeps timing out (#8891),
    /// waits out its backoff. The sweep skips it with no run or log row.
    /// </summary>
    internal bool IsCollectorBackedOff(int serverId, string collectorName) =>
        _refusedBackoffs.TryGetValue(serverId, out var backoff)
        && backoff.Streak(collectorName) > RefusedCollectorBackoff.FreeRefusals
        && backoff.IsBackedOff(collectorName, DateTime.UtcNow, RefusalInterval(serverId, collectorName));

    /// <summary>
    /// Returns true if a collector's last run was a permission denial, until its next success.
    /// See <see cref="CollectorHealthEntry.IsPermissionRestricted"/>.
    /// </summary>
    private bool IsCollectorPermissionRestricted(int serverId, string collectorName)
    {
        lock (_healthLock)
        {
            return _collectorHealth.TryGetValue((serverId, collectorName), out var entry)
                && entry.IsPermissionRestricted;
        }
    }

    /* The database state the last "paused" or "resumes" line was written for, so each change logs one line however
       many runs skip. Read and written only under _localDatabaseStateLock. */
    private readonly object _localDatabaseStateLock = new();
    private LocalDatabaseState _loggedLocalDatabaseState = LocalDatabaseState.Healthy;

    /* Test seam: runs in LocalDatabaseIsDown between its health read and its compare, inside its lock. */
    internal Action? AfterLocalDatabaseHealthReadForTests { get; set; }

    /// <summary>
    /// True while Lite's local database is down after a fatal error (reopening, or failed for good). Collector runs, the Query Store
    /// backfill and housekeeping skip meanwhile: a run would keep the invalidated database alive and fail the reopen
    /// (<see cref="DuckDbInitializer.ReportFailure"/>). Logs one line per state change. The health read, compare and log are one
    /// step under a lock so changes never log backwards.
    /// </summary>
    internal bool LocalDatabaseIsDown()
    {
        lock (_localDatabaseStateLock)
        {
            var health = _duckDb.LocalDatabaseHealth;
            AfterLocalDatabaseHealthReadForTests?.Invoke();

            if (_loggedLocalDatabaseState != health.State)
            {
                _loggedLocalDatabaseState = health.State;

                if (health.CollectionStopped)
                {
                    _logger?.LogWarning("Collection is paused. {Status}", health.StatusLine);
                }
                else
                {
                    _logger?.LogInformation("Lite's local database is back, so collection resumes");
                }
            }

            return health.CollectionStopped;
        }
    }

    /// <summary>
    /// Runs all due collectors for all enabled servers.
    /// </summary>
    public Task RunDueCollectorsAsync(CancellationToken cancellationToken = default)
        => RunDueCollectorsAsync(DateTime.UtcNow, cancellationToken);

    /// <summary>Runs the collectors due at <paramref name="cycleStartUtc"/>, the logical time of this cycle on the
    /// fixed collection grid (#4640). Each run is recorded at that time, so the next due check compares grid times.</summary>
    public async Task RunDueCollectorsAsync(DateTime cycleStartUtc, CancellationToken cancellationToken)
    {
        /* Registered for the whole sweep, including the collection_log write at the end of each collector -
           that final write is the one that failed in the field when a reset landed mid-collection (#2594). */
        using var collectionScope = await CollectionResetGate.BeginCollectionAsync(cancellationToken);

        if (LocalDatabaseIsDown())
        {
            return;
        }

        var enabledServers = _serverManager.GetEnabledServers();

        if (enabledServers.Count == 0)
        {
            return;
        }

        int skippedOffline = 0;
        var onlineServers = new List<ServerConnection>();

        foreach (var server in enabledServers)
        {
            var serverStatus = _serverManager.GetConnectionStatus(server.Id);
            if (serverStatus.IsOnline == false)
            {
                skippedOffline++;
                NoteServerOffline(server);
                AnnounceSkippedServer(server, serverStatus.UnreachableReason ?? serverStatus.ErrorMessage);
                AppLogger.Debug("Scheduler", $"Skipping offline server '{server.DisplayName}'");
                continue;
            }

            /* A server whose host this user has not confirmed is not connected to at all: its status and the Edit dialog
               say why. Every connection string is refused for it anyway; skipping here keeps the cycle from logging one
               refusal per collector. */
            if (_serverManager.HostChange(server) is { } hostChange)
            {
                skippedOffline++;
                AnnounceSkippedServer(server, hostChange.Describe(server));
                AppLogger.Debug("Scheduler", $"Skipping server '{server.DisplayName}': its host is not confirmed");
                continue;
            }

            NoteServerOnline(server);
            onlineServers.Add(server);
        }

        if (onlineServers.Count == 0)
        {
            return;
        }

        AppLogger.Info("Scheduler", $"Checking per-server schedules for {onlineServers.Count}/{enabledServers.Count} servers ({skippedOffline} offline, skipped)");

        /* Run servers in parallel, but collectors within each server sequentially.
           DuckDB is single-writer; running all collectors in parallel causes spin-wait
           contention (50%+ CPU, multi-second stalls). Sequential per-server eliminates
           this while still allowing multi-server parallelism.
           Each server gets its own due-collector list from per-server schedules. */
        var serverTasks = onlineServers.Select(server => Task.Run(async () =>
        {
            /* #7215: this server's turn. A tab opened while the sweep is on the server waits here (or the sweep waits for
               it), so two runs never share the server's telemetry slot. */
            using var serverTurn = await AcquireServerRunAsync(server, cancellationToken);

            /* #7269: the clock when this sweep got the turn. A run that took the turn before this one (a tab-open or refresh run)
               has finished by now, so the runs recorded after cycleStartUtc and not after this time are the ones the due
               list skips. It is read here, not at the list: the XE reconcile and the last-runs read below can take a while, and
               a stamp written in that time is not a run that took the turn first. */
            var turnStartUtc = DateTime.UtcNow;

            /* Reconcile the opt-in long-query completion XE session to its enabled flag BEFORE the
               due-collector loop and regardless of whether it is due — a disabled collector is never
               dispatched, so the DROP-on-disable (#1496) has nowhere else to run. Cheap when nothing
               changed (state-tracked); creates on enable, drops on disable. */
            await ReconcileOwnXeSessionsAsync(server, cancellationToken);

            /* #4938: the last runs and the server's clock are read once before the first due check, so a restart does not
               make a daily collector due and a run time reads the server's clock. */
            await EnsureRunTimeReadyAsync(server, cancellationToken);

            var dueCollectors = _scheduleManager.GetDueCollectorsForServer(server.Id, cycleStartUtc, turnStartUtc);
            foreach (var collector in dueCollectors)
            {
                /* #14064: RunCollectorAsync logs a cancelled run and returns, so the loop itself ends the sweep. */
                cancellationToken.ThrowIfCancellationRequested();
                await RunCollectorAsync(server, collector.Name, scheduledAtUtc: cycleStartUtc, cancellationToken);
            }
        }, cancellationToken));

        await Task.WhenAll(serverTasks);

        /* A fatal error during the round leaves nothing to checkpoint: the database waits for its reopen, which
           runs once this round's registration above is released. */
        if (_duckDb.LocalDatabaseHealth.CollectionStopped)
        {
            return;
        }

        /* #5990: the query-tag map, once per round: rebuilt when the rules moved, otherwise extended for new sightings. */
        await RunQueryTagMapPassAsync(cancellationToken);

        /* #14023: a state write that found the lock busy is tried again before the round ends. */
        await SaveUnsavedCollectorStateAsync(LocalDataService.WriteLockBudget, cancellationToken);

        await RunPostCollectionCheckpointAsync(LocalDataService.WriteLockBudget, cancellationToken);
    }

    /// <summary>
    /// #11264: a post-collection CHECKPOINT that holds the write lock for at least this long writes one log line with the hold and the
    /// lock wait, so a field log says how long a store read or write could have waited behind it. A shorter hold writes nothing.
    /// </summary>
    internal static readonly TimeSpan CheckpointHoldLogThreshold = TimeSpan.FromMilliseconds(250);

    /// <summary>#12566: a CHECKPOINT whose lock wait passes this writes its line whatever its hold, and names the holders the wait queued behind.</summary>
    internal static readonly TimeSpan CheckpointLockWaitNamesHoldersAfter = TimeSpan.FromSeconds(1);

    /// <summary>Test seam (#11264): the clock the CHECKPOINT's lock wait and hold are timed on. Production leaves the system clock.</summary>
    internal TimeProvider CheckpointClockForTests { get; set; } = TimeProvider.System;

    /// <summary>
    /// Test seam (#11264): runs inside the CHECKPOINT's hold, with the lock taken and before the statement runs. It blocks the calling
    /// thread rather than awaiting: the lock is thread-affine, so a gate here must not resume on another thread. Null in the shipped app.
    /// </summary>
    internal Action? InsideCheckpointHoldForTests { get; set; }

    /// <summary>
    /// Runs CHECKPOINT after a round, after collector connections close, under the store's WRITE lock.
    /// <para>#12041: DuckDB 1.5.6 on Windows ends CHECKPOINT with SetFilePointer then SetEndOfFile on a shared handle,
    /// so a concurrent read can truncate the store (duckdb#29206). Only the write lock keeps reads out. DuckDB's own
    /// CHECKPOINTs stay exposed.</para>
    /// <para>#5371: the lock wait is bounded, because a waiting writer blocks new readers. Skips retry next round.</para>
    /// </summary>
    /// <returns>True when CHECKPOINT ran, false when skipped or failed.</returns>
    internal async Task<bool> RunPostCollectionCheckpointAsync(TimeSpan writeLockBudget, CancellationToken cancellationToken)
    {
        try
        {
            var clock = CheckpointClockForTests;
            /* #12566: the holders at the ask, so a wait past CheckpointLockWaitNamesHoldersAfter names who it queued behind. */
            var holdersAtAsk = StoreLockHolders.Snapshot();
            var waitStarted = clock.GetTimestamp();
            TimeSpan lockWait;
            TimeSpan hold;
            using (var checkpointLock = _duckDb.AcquireWriteLock(timeout: writeLockBudget))
            {
                var acquired = clock.GetTimestamp();
                lockWait = clock.GetElapsedTime(waitStarted, acquired);
                InsideCheckpointHoldForTests?.Invoke();
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = "CHECKPOINT";
                await cmd.ExecuteNonQueryAsync(cancellationToken);
                hold = clock.GetElapsedTime(acquired, clock.GetTimestamp());

                /* #12042: a CHECKPOINT that cut the file short (#12041) returns as if it worked. The file's length is checked against what DuckDB
                   reports, inside this hold: no writer is in flight, so no block is counted that is not yet written. The hold above is measured
                   before the check, so the logged hold is the CHECKPOINT's. A short file stops collection (DuckDbInitializer.CheckStoreLengthAfterCheckpoint). */
                _duckDb.CheckStoreLengthAfterCheckpoint(writeLockHeld: true);
            }

            var waitedLong = lockWait > CheckpointLockWaitNamesHoldersAfter;
            if (hold >= CheckpointHoldLogThreshold || waitedLong)
            {
                var queuedBehind = waitedLong ? StoreLockTimeoutException.FormatHolders(holdersAtAsk) : string.Empty;
                var holders = queuedBehind.Length == 0 ? string.Empty : $"When the wait began: {queuedBehind} ";
                AppLogger.Info("Collector", $"Post-collection CHECKPOINT held the database write lock for {hold.TotalMilliseconds:0} ms after waiting {lockWait.TotalMilliseconds:0} ms for it. {holders}Store reads and writes wait for the hold");
            }

            return true;
        }
        catch (TimeoutException)
        {
            AppLogger.Debug("Collector", $"Post-collection checkpoint skipped: the database lock was not free within {writeLockBudget.TotalSeconds:0.###}s (a store read or write is in flight); the next round retries");
            return false;
        }
        catch (Exception ex)
        {
            AppLogger.Debug("Collector", $"Post-collection checkpoint failed (non-critical): {ex.Message}");
            return false;
        }
    }

    /// <summary>
    /// Runs the collectors a newly opened server tab needs immediately: every enabled on-load and sub-daily collector, and a
    /// daily-or-rarer one only when due (#4938). A collector with a run time keeps its time unless it is on-load.
    /// See <see cref="ScheduleManager.GetCollectorsForTabOpen"/>.
    /// </summary>
    public async Task RunAllCollectorsForServerAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        /* #2594: a run a server tab starts is not in the background service's collect-then-archive order, so only this
           registration keeps a size-triggered reset away from it. */
        using var collectionScope = await CollectionResetGate.BeginCollectionAsync(cancellationToken);

        if (LocalDatabaseIsDown())
        {
            return;
        }

        /* #7215: this server's turn, so the tab-open run and the scheduled sweep never share the server's telemetry slot. */
        using var serverTurn = await AcquireServerRunAsync(server, cancellationToken);

        /* #4938: the tab-open run does not start a collector that has a run time or a daily collector that is not
           due; on-load collectors still run (their connect capture). The last runs are read first, so a tab opened
           at launch sees the same state as the scheduled sweep. */
        await EnsureRunTimeReadyAsync(server, cancellationToken);
        var enabledSchedules = _scheduleManager.GetCollectorsForTabOpen(server.Id, DateTime.UtcNow).ToList();

        AppLogger.Info("Collector", $"Running {enabledSchedules.Count} collectors for '{server.DisplayName}' (serverId={GetServerId(server)}, initial load)");

        /* Reconcile the opt-in long-query completion XE session (#1496) on tab-open too, so enabling it
           takes effect promptly rather than waiting for the next scheduled sweep. Unconditional — the
           DROP-on-disable path must run even though a disabled collector is absent from enabledSchedules. */
        await ReconcileOwnXeSessionsAsync(server, cancellationToken);

        await RunTabCollectorsAsync(server, enabledSchedules, cancellationToken);
    }

    /// <summary>Runs the on-load collectors again, for the Refresh button of a server tab.</summary>
    public async Task RunOnLoadCollectorsForServerAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        /* Registered with the reset gate for the whole run, as the sweep and the tab-open run are, so a size-triggered reset cannot
           delete the store under these collectors. Not in RunCollectorAsync: it also runs inside those registered runs. */
        using var collectionScope = await CollectionResetGate.BeginCollectionAsync(cancellationToken);

        /* #7215: this server's turn, so these runs never share its telemetry slot with a sweep or a tab-open run. */
        using var serverTurn = await AcquireServerRunAsync(server, cancellationToken);

        await RunTabCollectorsAsync(server, _scheduleManager.GetOnLoadCollectorsForServer(server.Id), cancellationToken);
    }

    /// <summary>
    /// Runs the collectors one after the other; a failed one does not stop the next. A stop ends the loop and throws, so the caller
    /// does not go on as if the data were complete (#14064).
    /// </summary>
    private async Task RunTabCollectorsAsync(ServerConnection server, IReadOnlyList<CollectorSchedule> schedules, CancellationToken cancellationToken)
    {
        foreach (var schedule in schedules)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await RunCollectorAsync(server, schedule.Name, cancellationToken);
            }
            catch (Exception ex)
            {
                AppLogger.Error("Collector", $"Collector '{schedule.Name}' failed for the open tab of server '{server.DisplayName}'", ex);
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    /// <summary>The runs server tabs started that have not ended. The background service does not know them (#14064).</summary>
    private readonly HashSet<Task> _tabRuns = [];

    /// <summary>Starts <see cref="RunAllCollectorsForServerAsync"/> off the caller's thread, known to <see cref="WaitForTabRunsAsync"/>.</summary>
    internal Task StartTabOpenRunAsync(ServerConnection server, CancellationToken closing) =>
        TrackTabRun(Task.Run(() => RunAllCollectorsForServerAsync(server, closing), closing));

    /// <summary>Starts <see cref="RunOnLoadCollectorsForServerAsync"/> off the caller's thread, known to <see cref="WaitForTabRunsAsync"/>.</summary>
    internal Task StartOnLoadRunAsync(ServerConnection server, CancellationToken closing) =>
        TrackTabRun(Task.Run(() => RunOnLoadCollectorsForServerAsync(server, closing), closing));

    private Task TrackTabRun(Task run)
    {
        lock (_tabRuns)
        {
            _tabRuns.RemoveWhere(static ended => ended.IsCompleted);
            _tabRuns.Add(run);
        }

        return run;
    }

    /// <summary>
    /// Waits until the runs of the server tabs have ended or <paramref name="limit"/> is cancelled. Never throws: false means a run
    /// is still going. How a run ended is its starter's to read.
    /// </summary>
    internal async Task<bool> WaitForTabRunsAsync(CancellationToken limit)
    {
        Task[] runs;
        lock (_tabRuns)
        {
            runs = [.. _tabRuns];
        }

        await Task.WhenAll(runs).WaitAsync(limit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return Array.TrueForAll(runs, static run => run.IsCompleted);
    }

    /// <summary>
    /// Runs a specific collector for a specific server.
    /// </summary>
    public Task RunCollectorAsync(ServerConnection server, string collectorName, CancellationToken cancellationToken = default)
        => RunCollectorAsync(server, collectorName, scheduledAtUtc: null, cancellationToken);

    /// <summary>Runs one collector; <paramref name="scheduledAtUtc"/> is the logical cycle time the run is recorded
    /// at (#4640), or null to record the time the run started.</summary>
    public async Task RunCollectorAsync(ServerConnection server, string collectorName, DateTime? scheduledAtUtc, CancellationToken cancellationToken)
    {
        /* #14274: the pass, a tab's run and a refresh all reach here, and each lists its collectors before the removal began. */
        if (IsRemovalBegun(server))
        {
            return;
        }

        /* Every way in reaches here, so a run that starts while the database is down skips, writes no
           collection_log row and stays due. */
        if (LocalDatabaseIsDown())
        {
            return;
        }

        var startTime = DateTime.UtcNow;
        var status = "SUCCESS";
        string? errorMessage = null;
        int rowsCollected = 0;
        bool xeSessionUnavailable = false;
        bool timedOut = false;

        /* Clear the per-call fields HERE, not only inside the definition runner: everything below can
           throw before the runner is ever entered — the XE session ensure for deadlocks /
           blocked_process_report is the live example — and the catches all fall through to the
           LogCollectionAsync at the end of this method. Reset only in the runner, such a row carried the
           PREVIOUS collector's sql/storage milliseconds as if they were its own. */
        var telemetry = TelemetryFor(GetServerId(server));
        telemetry.SqlMs = 0;
        telemetry.StorageMs = 0;
        telemetry.ResetNote();
        telemetry.Abandoned = false;
        telemetry.TraceFaultRepeatsAtDebug = false;

        try
        {
            /* Target-gate collectors through the shared AppliesTo — the single authoritative gate surface
               both SKUs consult. Darling's collector runner calls CollectorCatalog.AppliesTo(definition, target)
               — the COMPOSED overload, which also requires the definition's TargetEngine to match, so a
               PostgreSQL definition is never handed a SQL Server target or vice versa;
               here it drives Lite's clean pre-dispatch SKIPPED log (a genuine skip with no collection_log
               row, vs. the SUCCESS/0-rows a gated collector would otherwise record). The gate CONDITION
               lives ONLY in each definition's AppliesTo override — never re-encoded in the host — so Lite
               and Darling can't drift on it again (the RDS/msdb/Azure gating-drift class). */
            var serverStatus = _serverManager.GetConnectionStatus(server.Id);
            var engineEdition = serverStatus.SqlEngineEdition;
            var target = new CollectorTargetInfo
            {
                IsAzureSqlDb = engineEdition == 5,
                IsAzureManagedInstance = engineEdition == 8,
                IsAwsRds = serverStatus.IsAwsRds,
                IsAwsRdsWebOrExpress = serverStatus.IsAwsRdsWebOrExpress,
                IsCloudSql = serverStatus.IsCloudSql,
                SqlMajorVersion = serverStatus.SqlMajorVersion,
                HasMsdbAccess = serverStatus.HasMsdbAccess,
            };

            if (!CollectorCatalog.AppliesTo(collectorName, target))
            {
                /* #9938: the line describes the target (the gate's own condition stays in the definition); it is written at INFO
                   once per server and collector, and again when the target's facts change, and at DEBUG on every other cycle. */
                var skipLine = CollectorSkipNotice.Describe(collectorName, target, engineEdition);
                var serverId = GetServerId(server);
                if (_skipNotice.ShouldLogAtInfo(serverId, collectorName, skipLine))
                {
                    AppLogger.Info("Collector", $"  [{server.DisplayName}] {skipLine}");
                }
                else
                {
                    AppLogger.Debug("Collector", $"  [{server.DisplayName}] {skipLine}");
                }

                return;
            }

            /* Skip a server whose interactive sign-in the user already declined, so background
               collection does not keep raising the thing they dismissed. Asked about the MODE rather
               than tested against EntraMFA, for the reason ServerManager's gate gives: a new
               interactive mode must not inherit "keeps prompting" from an omission. Device code
               reaches this for a sharper reason than MFA does - its code expires in about three
               minutes, so a declined sign-in re-raised every cycle is a window the user closes over
               and over while the server never collects. */
            if (AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType) && serverStatus.UserCancelledMfa)
            {
                AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} SKIPPED - interactive authentication cancelled by user");
                return;
            }

            // Back off collectors the server keeps refusing with the same permission denial (#857, #6186), or whose statement
            // keeps timing out (#8891): tried less often, not every interval, and never stopped for good.
            if (IsCollectorBackedOff(GetServerId(server), collectorName))
            {
                AppLogger.Debug("Collector", $"Skipping collector '{collectorName}' for server '{server.DisplayName}' - refused or timed out repeatedly, backing off");
                return;
            }

            AppLogger.Debug("Collector", $"Running collector '{collectorName}' for server '{server.DisplayName}'");

            Exception? deadlockEnsureFailure = null;

            /* Ensure the backing XE session exists before reading its ring buffer.
               Runs on every cycle (cheap existence check when already present) so a
               failed first attempt self-heals instead of staying broken until a manual
               tab re-open (#1086). Throws XeSessionEnsureException on failure so the
               zero-row read below can never record a misleading SUCCESS. */
            if (collectorName == "blocked_process_report")
            {
                await EnsureBlockedProcessXeSessionAsync(server, engineEdition, cancellationToken);
            }
            else if (collectorName == "deadlocks")
            {
                /* #7639: on Azure SQL Database an ensure that failed in every database no longer ends the run before the read. The
                   read still has the logical server's durable telemetry arm (master, no session needed, #2641) and any session a
                   database already holds, so the failure is kept and raised after the read (CollectDeadlocksAsync), where the run
                   records it as before. Any other engine raises it here, as before. */
                try
                {
                    await EnsureDeadlockXeSessionAsync(server, engineEdition, cancellationToken);
                }
                catch (Exception ex) when (engineEdition == 5 && ex is not OperationCanceledException)
                {
                    /* A non-SQL failure in every database (a token or connection-open fault) comes out of the shared driver raw, and
                       Darling reads first for it too (it records it as an ensure failure), so it is held the same way. */
                    deadlockEnsureFailure = ex;
                }
            }
            else if (collectorName == "attention")
            {
                await EnsureAttentionXeSessionAsync(server, engineEdition, cancellationToken);
            }

            rowsCollected = collectorName switch
            {
                "wait_stats" => await CollectWaitStatsAsync(server, cancellationToken),
                "latch_stats" => await CollectLatchStatsAsync(server, cancellationToken),
                "spinlock_stats" => await CollectSpinlockStatsAsync(server, cancellationToken),
                "cpu_scheduler_stats" => await CollectCpuSchedulerStatsAsync(server, cancellationToken),
                "plan_cache_stats" => await CollectPlanCacheStatsAsync(server, cancellationToken),
                "cpu_utilization" => await CollectCpuUtilizationAsync(server, cancellationToken),
                "memory_stats" => await CollectMemoryStatsAsync(server, cancellationToken),
                "memory_clerks" => await CollectMemoryClerksAsync(server, cancellationToken),
                "memory_pressure_events" => await CollectMemoryPressureEventsAsync(server, cancellationToken),
                "file_io_stats" => await CollectFileIoStatsAsync(server, cancellationToken),
                "query_stats" => await CollectQueryStatsAsync(server, cancellationToken),
                "procedure_stats" => await CollectProcedureStatsAsync(server, cancellationToken),
                "query_snapshots" => await CollectQuerySnapshotsAsync(server, cancellationToken),
                "tempdb_stats" => await CollectTempDbStatsAsync(server, cancellationToken),
                "perfmon_stats" => await CollectPerfmonStatsAsync(server, cancellationToken),
                "deadlocks" => await CollectDeadlocksAsync(server, deadlockEnsureFailure, cancellationToken),
                "server_config" => await CollectServerConfigAsync(server, cancellationToken),
                "database_config" => await CollectDatabaseConfigAsync(server, cancellationToken),
                "database_states" => await CollectDatabaseStatesAsync(server, cancellationToken),
                "query_store" => await CollectQueryStoreAsync(server, cancellationToken),
                "memory_grant_stats" => await CollectMemoryGrantStatsAsync(server, cancellationToken),
                "waiting_tasks" => await CollectWaitingTasksAsync(server, cancellationToken),
                "dmv_blocking_snapshot" => await CollectDmvBlockingSnapshotAsync(server, cancellationToken),
                "blocked_process_report" => await CollectBlockedProcessReportsAsync(server, cancellationToken),
                "attention" => await CollectAttentionAsync(server, cancellationToken),
                "long_query_completions" => await CollectLongQueryCompletionsAsync(server, cancellationToken),
                "database_scoped_config" => await CollectDatabaseScopedConfigAsync(server, cancellationToken),
                "query_store_health" => await CollectQueryStoreHealthAsync(server, cancellationToken),
                "trace_flags" => await CollectTraceFlagsAsync(server, cancellationToken),
                "running_jobs" => await CollectRunningJobsAsync(server, cancellationToken),
                "database_size_stats" => await CollectDatabaseSizeStatsAsync(server, cancellationToken),
                "index_object_stats" => await CollectIndexObjectStatsAsync(server, cancellationToken),
                "server_properties" => await CollectServerPropertiesAsync(server, cancellationToken),
                "session_stats" => await CollectSessionStatsAsync(server, cancellationToken),
                "session_summary_stats" => await CollectSessionSummaryStatsAsync(server, cancellationToken),
                "system_health_events" => await CollectSystemHealthEventsAsync(server, cancellationToken),
                "default_trace_events" => await CollectDefaultTraceEventsAsync(server, cancellationToken),
                "job_history" => await CollectJobHistoryAsync(server, cancellationToken),
                "agent_status" => await CollectAgentStatusAsync(server, cancellationToken),
                "agent_permission_snapshots" => await CollectAgentPermissionSnapshotsAsync(server, cancellationToken),
                "ag_replica_states" => await CollectAgReplicaStatesAsync(server, cancellationToken),
                "ag_database_replica_states" => await CollectAgDatabaseReplicaStatesAsync(server, cancellationToken),
                "dag_link_states" => await CollectDagLinkStatesAsync(server, cancellationToken),
                "dag_link_db_states" => await CollectDagLinkDatabaseStatesAsync(server, cancellationToken),
                "plan_correction" => await CollectPlanCorrectionAsync(server, cancellationToken),
                "pvs_stats" => await CollectPvsStatsAsync(server, cancellationToken),
                "query_store_forced_plans" => await CollectQueryStoreForcedPlansAsync(server, cancellationToken),
                _ => throw new ArgumentException($"Unknown collector: {collectorName}")
            };

            _scheduleManager.MarkCollectorRunForServer(server.Id, collectorName, scheduledAtUtc ?? startTime);

            /* #9270: a database_config capture that holds a database still restoring or recovering is retaken in minutes, not a day. */
            if (string.Equals(collectorName, "database_config", StringComparison.Ordinal))
            {
                await ScheduleTransitionalRecaptureAsync(server, cancellationToken);
            }

            /* #4938: a new server_properties row is the server's clock arriving or changing; a run time reads it from the next check. */
            if (string.Equals(collectorName, "server_properties", StringComparison.Ordinal))
            {
                await RefreshRunTimeClockAsync(server, cancellationToken);
            }

            /* #10166: the identity moved (a restart or a failover), so the instance's on-load snapshots are read again on the next sweep. */
            if (telemetry.Measurements.Any(m => string.Equals(m.Label, ServerEpoch.IdentityChangesMeasurement, StringComparison.Ordinal) && m.Value > 0)
                && _scheduleManager.ScheduleInstanceSnapshotsAfterRestartForServer(server.Id, DateTime.UtcNow) > 0)
            {
                AppLogger.Info("Collector", $"  [{server.DisplayName}] The instance's identity moved (a restart or a failover): its build, settings and trace flags are read again on the next sweep (#10166)");
            }

            /* #3653 A5: the identity-epoch account, if this run's definition saw one — the twin of the drain
               in DarlingWorker.RunOneAsync, for the same reason: the definition composed the sentence (old
               and new start time, old and new @@SERVERNAME, what was forgotten) and has no logger; this is
               the host loop that does. Info, once, beside the run that observed it; the run's collection_log
               row carries identity_epoch_changes=1 as the marker in the store. Drained on every run so a
               carrier that observed and then failed at its write still gets its sentence logged by the next
               successful run on the server. */
            foreach (var discontinuity in _deltaCalculator.DrainDiscontinuities(GetServerId(server)))
            {
                AppLogger.Info("Collector", $"  [{server.DisplayName}] {discontinuity} (#3653 A5; drained after {collectorName})");
            }

            /* #4428: the wait-stats-clear account, queued by WaitStatsCollector.ReadAsync when it detects a
               server-wide DBCC SQLPERF(..., CLEAR)-shaped pass — drained the same way as the identity-epoch
               discontinuities above, but already throttled to once per server per day by the calculator, so
               no collector-name framing is added here. */
            foreach (var clearWarning in _deltaCalculator.DrainWaitStatsClearWarnings(GetServerId(server)))
            {
                AppLogger.Info("Collector", $"  [{server.DisplayName}] {clearWarning}");
            }

            /* Annotate a successful-but-empty run (#1837): errorMessage is provably null here — only the
               catches below assign it — so this carries the runner's note (an enumeration that listed
               zero databases, items whose enumeration probe failed) onto the collection_log row without
               touching the SUCCESS status. Health tracking and every band/count read key on status, never
               on error_message, so the note reaches the Collection Health Note column and the Collection
               Log detail grid, and is inert everywhere else. */
            errorMessage = telemetry.Note;

            /* ...with the ONE exception of a cycle the #2673 whole-server wall-clock budget abandoned, which
               arrives here on the same path because it returns normally rather than throwing. It stored
               nothing and advanced no watermark, so leaving it SUCCESS both claimed a collection that did not
               happen and put its message in the #1837 note channel, whose whole claim is that the run
               succeeded. Darling's twin is the same one-line branch in DarlingWorker. */
            if (telemetry.Abandoned)
            {
                status = EnumeratedCollectorDriver.ClassifyReturnedRun(abandoned: true);
            }

            var elapsed = (int)(DateTime.UtcNow - startTime).TotalMilliseconds;
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} => {rowsCollected} rows in {elapsed}ms (sql:{telemetry.SqlMs}ms, duck:{telemetry.StorageMs}ms)");
        }
        /* SqlClient can report a cancelled command as a SqlException, so this arm comes before every arm that classifies a fault.
           Only the app closing cancels this token: a command timeout leaves it uncancelled. */
        catch (Exception ex) when (ex is not OutOfMemoryException && cancellationToken.IsCancellationRequested)
        {
            status = CancelledStatus;
            errorMessage = "Collection cancelled";
            AppLogger.Debug("Collector", $"Collector '{collectorName}' cancelled for server '{server.DisplayName}'");

            /* A fatal DuckDB error is not the stop's doing, so it is reported here as in the general arm below. */
            _duckDb.ReportFailure(ex);
        }
        catch (XeSessionEnsureException ex)
        {
            /* XE session couldn't be created/started — capture is dead even though
               the ring-buffer read would "succeed" with zero rows. Classify like a
               direct SQL failure so the health indicator stops showing OK (#1086). */
            var sqlError = ex.InnerException;
            errorMessage = ex.Message;
            /* #2512: the shared set. This copy was the narrowest of the four — no 916, no 8189, no 262
               — for no stated reason beyond having been written before the others grew. The additions
               are inert or correct here rather than merely tolerable: 8189 is sys.traces and cannot
               arise from an XE session ensure at all, while 262 and 916 both mean the login was denied
               where it asked, which is the PERMISSIONS this arm already records for 229/297/300. */
            status = SqlServerPermissionErrors.IsPermissionDenied(sqlError.Number)
                ? "PERMISSIONS"
                : "ERROR";
            xeSessionUnavailable = true;

            /* Logged at the level the CLASSIFICATION implies, not always Error. A denied XE session is a
               least-privilege choice a customer is entitled to make (#1823), and the arm above already
               records it as PERMISSIONS and flags the collector so the scheduler stops retrying it for the
               session. Logging that at Error made a deliberate posture read as a fault: a field log showed
               three consecutive Error lines - two from the XE layer, one from here - for a login that was
               simply not granted ALTER ANY EVENT SESSION, while every other permission denial in this method
               logs at Warn. Only a genuine ERROR status stays at Error.

               #4964: the always-on ensures run on every cycle, so a session that cannot be ensured raises this on every
               cycle. The first failing cycle logs this line at the level above; the cycles after it log it at Debug, the
               same rule as the ensure's own lines (the ensure sets RepeatsAtDebug from its state; the long-query read, whose
               ensure runs outside the run, sets it on the run's telemetry). The classification, the run row and the health
               record above and below are the same on every cycle. */
            var ensureFailure = $"  [{server.DisplayName}] {collectorName} {ex.Message}";
            if (ex.RepeatsAtDebug || telemetry.TraceFaultRepeatsAtDebug)
            {
                AppLogger.Debug("Collector", ensureFailure);
            }
            else if (status == "PERMISSIONS")
            {
                AppLogger.Warn("Collector", ensureFailure);
            }
            else
            {
                AppLogger.Error("Collector", ensureFailure);
            }
        }
        catch (AzureDatabaseGrantMissingException ex)
        {
            /* #10202: every Azure database this per-database collector read answered empty because the monitoring user lacks VIEW DEFINITION
               there. The grant is the monitored server's to give and the next run uses it, so PERMISSIONS, with the sentence that names it.
               Darling's twin. */
            status = "PERMISSIONS";
            errorMessage = ex.Message;
            LogRunWarning(telemetry, $"Collector '{collectorName}' permission denied for server '{server.DisplayName}': {errorMessage}");
        }
        catch (SqlException ex) when (ex.Number == 1222 && CollectorCatalog.YieldsOnLockTimeout(collectorName))
        {
            /* The 1-second LOCK_TIMEOUT guard doing its job (#1805): the snapshot sweep stepped aside
               instead of joining a blocking chain on the monitored server. Not a collection failure —
               the next sweep sees current state and nothing cumulative or watermarked is lost — so it
               records as YIELDED: its own status, excluded from the error counts that feed collector
               health and the daily health band, and readable as evidence of lock contention on the
               TARGET rather than a monitoring fault. A 1222 from any collector without the guard flag
               falls through to the ERROR catch below, unchanged. */
            status = "YIELDED";
            errorMessage = $"Lock-timeout yield (SQL error #{ex.Number}): the short LOCK_TIMEOUT guard fired rather than waiting in a blocking chain. One snapshot sweep skipped; evidence of lock contention on the monitored server, not a monitoring failure.";
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} YIELDED - lock-timeout guard fired (target lock contention)");
        }
        catch (SqlException ex)
        {
            status = "ERROR";
            /* #8891: a command timeout counts toward the repeat-failure backoff. Lite opens the run's connection itself and a
               server it reads as offline is not swept at all, so every -2 that reaches here counts. */
            timedOut = ex.Number == -2;
            errorMessage = $"SQL Error #{ex.Number}: {ex.Message}"
                + AzureDmvPermissionHint.For(
                    ex.Number, _serverManager.GetConnectionStatus(server.Id).SqlEngineEdition == 5, ex.Message);
            /* #4964: a long-query trace failure that an earlier run already logged is logged again at Debug (LogRunError and
               LogRunWarning); every other run's lines are at the levels below. The classification does not depend on it. */
            /* #6859: classify first, so a denial the arm below records as PERMISSIONS writes only its Warning line. The
               Error line used to be written before the classification, and a login refused one collector logged
               an Error and a Warning on each run the backoff (#6186) still let through, about one pair an hour at its steady
               state, for a posture the customer chose (#1823), where Darling logs one Warning. A run that stays ERROR (transient, 207, unclassified) keeps its Error line. */
            var permissionDenied = !RetryHelper.IsTransient(ex)
                && ex.Number != 207
                && SqlServerPermissionErrors.IsPermissionDenied(ex.Number);
            if (!permissionDenied)
            {
                LogRunError(telemetry, $"  [{server.DisplayName}] {collectorName} SQL Error #{ex.Number}: {ex.Message}");
            }

            if (RetryHelper.IsTransient(ex))
            {
                LogRunWarning(telemetry, $"Collector '{collectorName}' transient SQL error #{ex.Number} for server '{server.DisplayName}': {ex.Message}");
            }
            else if (ex.Number == 207) /* Invalid column name - likely version incompatibility */
            {
                LogRunWarning(telemetry, $"Collector '{collectorName}' column not found for server '{server.DisplayName}' (possible version incompatibility): {ex.Message}");
            }
            else if (permissionDenied)
            {
                /* 8189 is sys.traces' own denial (ALTER TRACE missing) — a legitimate least-privilege
                   choice (#1823), so default_trace_events degrades as PERMISSIONS like every other
                   denied collector instead of erroring every cycle. #2512 moved the number set into
                   SqlServerPermissionErrors so this no longer MIRRORS Darling's classifier by
                   transcription — it IS Darling's classifier, and 262 (the tempdb denial behind the
                   collector's old Azure SQL DB gate) reaches both SKUs at once. */
                status = "PERMISSIONS";
                /* #6859: errorMessage carries the error number and the Azure hint, as Darling's line does, because this Warning is now the only log line for a denied run. */
                LogRunWarning(telemetry, $"Collector '{collectorName}' permission denied for server '{server.DisplayName}': {errorMessage}");
            }
            else
            {
                LogRunError(telemetry, $"Collector '{collectorName}' SQL error #{ex.Number} for server '{server.DisplayName}'", ex);
            }
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("MFA authentication cancelled"))
        {
            // User cancelled MFA - don't log as error, this is expected
            status = "SKIPPED";
            errorMessage = "MFA authentication cancelled by user";
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} SKIPPED - {errorMessage}");
        }
        catch (Exception ex)
        {
            status = "ERROR";
            errorMessage = ex.Message;

            /* #4964: the same rule as the SQL error arm above, for a long-query trace failure that is not a SQL error (an
               install with no id, a connection that would not open) and that an earlier run already logged. */
            LogRunError(telemetry, $"  [{server.DisplayName}] {collectorName} {ex.GetType().Name}: {ex.Message}");
            LogRunError(telemetry, $"Collector '{collectorName}' failed for server '{server.DisplayName}'", ex);

            /* A fatal DuckDB error invalidates the whole local database, and every later write fails until it is
               reopened. This starts the reopen; any other error is left alone. */
            _duckDb.ReportFailure(ex);
        }

        /* #14274: checked under the lock that ClearHealthForServer takes, so a result is either recorded before the
           removal's clear or not at all. */
        bool healthRecorded;
        lock (_healthLock)
        {
            healthRecorded = !IsRemovalBegun(server);
            if (healthRecorded)
            {
                RecordCollectorResult(GetServerId(server), collectorName, status, errorMessage, xeSessionUnavailable, timedOut);
            }
        }

        if (healthRecorded
            && timedOut
            && status == "ERROR"
            && GetRefusedBackoff(GetServerId(server)).Streak(collectorName) is var timeoutStreak
            && timeoutStreak == RefusedCollectorBackoff.FreeRefusals + 1)
        {
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} timed out {timeoutStreak} times in a row: it is tried less often (up to every {RefusedCollectorBackoff.MaxDelay}) until a run ends some other way (#8891)");
        }

        /* #4938: a run that did not succeed still wrote a collection_log row below, and the start-up read counts that
           row as the last run unless it is CANCELLED (#14060). For a daily-or-longer collector, with or without a run time, the
           session counts it too, so a failing collector runs once and waits for its next period instead of running on
           every sweep. A collector with a shorter interval keeps trying on the next sweep. A success was recorded
           above, right after its collection. An early return that wrote no row never reaches here, so it stays due. */
        if (status is not ("SUCCESS" or CancelledStatus))
        {
            _scheduleManager.MarkCollectorAttemptForServer(server.Id, collectorName, scheduledAtUtc ?? startTime);
        }

        // Log the collection attempt
        await LogCollectionAsync(GetServerId(server), server.DisplayName, collectorName, startTime, status, errorMessage, rowsCollected, telemetry.SqlMs, telemetry.StorageMs, telemetry.Fanout, telemetry.ReadSource);
    }

    /// <summary>
    /// A failed run's Error line, or Debug when it replays a long-query trace failure already logged in full
    /// (<see cref="RunTelemetry.TraceFaultRepeatsAtDebug"/>, #4964). The exception goes with the Error line only.
    /// </summary>
    private static void LogRunError(RunTelemetry telemetry, string message, Exception? exception = null)
    {
        if (telemetry.TraceFaultRepeatsAtDebug)
        {
            AppLogger.Debug("Collector", message);
        }
        else
        {
            AppLogger.Error("Collector", message, exception);
        }
    }

    /// <summary>A failed run's Warning line, or its Debug line for a repeated long-query trace failure (<see cref="LogRunError"/>).</summary>
    private static void LogRunWarning(RunTelemetry telemetry, string message)
    {
        if (telemetry.TraceFaultRepeatsAtDebug)
        {
            AppLogger.Debug("Collector", message);
        }
        else
        {
            AppLogger.Warn("Collector", message);
        }
    }

    /// <summary>
    /// Logs a collection attempt to the collection_log table.
    /// </summary>
    private Task LogCollectionAsync(int serverId, string serverName, string collectorName, DateTime startTime, string status, string? errorMessage, int rowsCollected, long sqlMs = 0, long duckDbMs = 0, FanoutCost? fanout = null, string? readSource = null)
        => WriteCollectionLogRowAsync(serverId, serverName, collectorName, startTime,
            (int)(DateTime.UtcNow - startTime).TotalMilliseconds, status, errorMessage, rowsCollected,
            (int)sqlMs, (int)duckDbMs, fanout, readSource);

    /// <summary>
    /// #5643: records skipped collection slots as one <c>collection_log</c> row per enabled server
    /// (<see cref="CollectionCycleSkip"/>). A failed write is logged and does not stop the cycle.
    /// </summary>
    /// <param name="cycleStampUtc">The late cycle's start, so a gap of any length stays on 24-hour surfaces for 24 hours
    /// after it ends.</param>
    internal async Task LogSkippedCycleAsync(DateTime cycleStampUtc, CycleSkipReport report, CancellationToken cancellationToken)
    {
        try
        {
            if (LocalDatabaseIsDown())
            {
                return;
            }

            /* Registered like a collection: the row is a collection_log write, and a reset landing under it would fail it
               the way #2594's did. */
            using var collectionScope = await CollectionResetGate.BeginCollectionAsync(cancellationToken);

            foreach (var server in _serverManager.GetEnabledServers())
            {
                await WriteCollectionLogRowAsync(GetServerId(server), server.DisplayName, CollectionCycleSkip.CollectorName,
                    cycleStampUtc, report.CycleMs, CollectionCycleSkip.Status, report.Message, 0, sqlMs: null, duckDbMs: null,
                    new FanoutCost(report.SlotsSkipped, report.SlowestStep, report.SlowestStepMs));
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            AppLogger.Warn("Collector", $"Could not record the skipped collection slots: {ex.GetType().Name}: {ex.Message}");
        }
    }

    private async Task WriteCollectionLogRowAsync(int serverId, string serverName, string collectorName, DateTime startTime, int durationMs, string status, string? errorMessage, int rowsCollected, int? sqlMs, int? duckDbMs, FanoutCost? fanout, string? readSource = null)
    {
        try
        {
            /* Read lock (#4343): a plain append of a new row with a generated id cannot collide with
               another writer (DuckDbInitializer's own rule), but this runs every collection cycle for
               every collector, so with the sentinel live an unlocked connection can attach to an instance
               ResetDatabaseAsync is tearing down mid-reset rather than merely reading stale data. */
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
                INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms, fanout_item_count, slowest_item, slowest_item_ms, read_source)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)";

            command.Parameters.Add(new DuckDBParameter { Value = GenerateCollectionId() });
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = serverName });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = durationMs });
            command.Parameters.Add(new DuckDBParameter { Value = status });
            command.Parameters.Add(new DuckDBParameter { Value = errorMessage ?? (object)DBNull.Value });
            command.Parameters.Add(new DuckDBParameter { Value = rowsCollected });
            command.Parameters.Add(new DuckDBParameter { Value = sqlMs.HasValue ? sqlMs.Value : (object)DBNull.Value });
            command.Parameters.Add(new DuckDBParameter { Value = duckDbMs.HasValue ? duckDbMs.Value : (object)DBNull.Value });

            /* All three NULL together or all three set (#2472): a slowest item with no count cannot be
               turned into the dominance ratio the columns exist for, so half an answer is worse than none.
               This INSERT names every column deliberately — it is a plain INSERT rather than the partial
               INSERT OR REPLACE that resets untouched columns elsewhere in this SKU, and it stays that way. */
            command.Parameters.Add(new DuckDBParameter { Value = fanout.HasValue ? fanout.Value.ItemCount : (object)DBNull.Value });
            command.Parameters.Add(new DuckDBParameter { Value = fanout.HasValue ? fanout.Value.SlowestItem : (object)DBNull.Value });
            command.Parameters.Add(new DuckDBParameter { Value = fanout.HasValue ? fanout.Value.SlowestItemMs : (object)DBNull.Value });

            command.Parameters.Add(new DuckDBParameter { Value = readSource ?? (object)DBNull.Value });

            await command.ExecuteNonQueryAsync();

            /* Reset failure counter on success */
            if (_logInsertFailures > 0)
            {
                AppLogger.Info("Collector", $"Collection logging recovered after {_logInsertFailures} failure(s)");
                _logInsertFailures = 0;
            }
        }
        catch (Exception ex)
        {
            /* Every collector run ends here, so this is where a fatal DuckDB error is seen even when the collector
               itself absorbed its own write failure. */
            _duckDb.ReportFailure(ex);

            _logInsertFailures++;

            if (_logInsertFailures <= 3)
            {
                /* First few failures: log at Error level with full detail */
                AppLogger.Error("Collector", $"COLLECTION LOGGING FAILED ({_logInsertFailures}x): {ex.GetType().Name}: {ex.Message}");
                AppLogger.Error("Collector", $"Failed to log collection for {collectorName} (failure #{_logInsertFailures})", ex);
            }
            else if (_logInsertFailures % 100 == 0)
            {
                /* Periodic reminder for ongoing failures */
                AppLogger.Error("Collector", $"COLLECTION LOGGING STILL BROKEN: {_logInsertFailures} consecutive failures. Last error: {ex.Message}", ex);
            }
        }
    }

    /// <summary>
    /// Records that a server is currently unreachable, so that its return can be recognised.
    /// </summary>
    internal void NoteServerOffline(ServerConnection server)
    {
        lock (_azureMasterLock)
        {
            _serversSeenOffline.Add(GetServerId(server));
        }
    }

    /// <summary>
    /// Names a server the sweep skips, with the reason (#9769), at Info: the "N offline, skipped" count says neither which nor why.
    /// Said once per state change (a different reason is announced) and <see cref="NoteServerOnline"/> clears the memory.
    /// </summary>
    internal void AnnounceSkippedServer(ServerConnection server, string? reason)
    {
        var text = string.IsNullOrWhiteSpace(reason) ? "no connection error is recorded for it" : reason;
        var serverId = GetServerId(server);

        lock (_azureMasterLock)
        {
            if (_skipReasonsAnnounced.TryGetValue(serverId, out var announced) && announced == text)
            {
                return;
            }

            _skipReasonsAnnounced[serverId] = text;
        }

        AppLogger.Info("Scheduler", $"[{server.DisplayName}] skipped, not collected from: {text}");
    }

    /// <summary>
    /// Drops the master-inaccessible verdict when a server comes back from an outage. A firewall rejection (40615) and a login
    /// failure (18456) look the same whether the login cannot read master or the server is unreachable, so a verdict formed
    /// during an outage is untrustworthy (#1506).
    /// </summary>
    internal void NoteServerOnline(ServerConnection server)
    {
        var serverId = GetServerId(server);

        bool returnedFromOutage;
        lock (_azureMasterLock)
        {
            _skipReasonsAnnounced.Remove(serverId);
            returnedFromOutage = _serversSeenOffline.Remove(serverId);
            if (returnedFromOutage)
            {
                _azureMasterInaccessibleSince.Remove(serverId);
            }
        }

        if (returnedFromOutage)
        {
            AppLogger.Info("Scheduler", $"[{server.DisplayName}] reachable again — re-probing master for database-scoped collectors.");
        }
    }

    /// <summary>
    /// The databases one Azure SQL DB registration's sweep covers. A registration naming a database sweeps only it and
    /// never touches <c>master</c> (#2220, #857). Naming none or <c>master</c> enumerates, without HAS_DBACCESS(), which
    /// is false for user databases from master, so callers catch inaccessible ones.
    /// </summary>
    protected Task<List<string>> GetAzureDatabaseListAsync(ServerConnection server, CancellationToken cancellationToken) =>
        GetAzureDatabaseListAsync(server, applyExclusions: true, cancellationToken);

    /// <summary>
    /// As <see cref="GetAzureDatabaseListAsync(ServerConnection, CancellationToken)"/>, choosing whether the server's excluded
    /// databases apply. The long-query trace's drop passes <paramref name="applyExclusions"/> false: a session created before a
    /// database was excluded must still be dropped there.
    /// </summary>
    protected async Task<List<string>> GetAzureDatabaseListAsync(ServerConnection server, bool applyExclusions, CancellationToken cancellationToken)
    {
        var serverId = GetServerId(server);
        var baseConnStr = _serverManager.CredentialResolver.GetConnectionString(server);
        var targetDb = new SqlConnectionStringBuilder(baseConnStr).InitialCatalog;

        /* #2220: a registration that NAMES a database is a registration OF that database, so its sweep
           covers exactly that one and never touches master. Before this, EVERY database-scoped collector
           enumerated master and swept every online database on the logical server, storing all of it under
           the one server_id of whichever registration ran the sweep — N registrations of N databases on one
           server meant N² collection with every registration's history contaminated by its siblings'.

           This also subsumes the #857 case it looks like it bypasses, and improves on it: a login granted
           access to one user database but not to master HAS a named database, so it now returns here without
           probing master at all, rather than probing, failing, forming a verdict and falling back. Master is
           reached only by a registration that names no database — the logical-server registration, which has
           nothing else to enumerate from. */
        var ownDatabase = AzureSweepScope.OwnDatabaseOrEmpty(targetDb);
        if (ownDatabase.Count > 0)
        {
            return ownDatabase;
        }

        /* NO throttle check here, and that is deliberate rather than an omission — restoring what the
           `hasFallback &&` guard used to achieve. This branch is reached ONLY when the registration names no
           database, so there is nothing to fall back TO: honouring the throttle would return
           FallbackDatabaseList, which throws immediately without probing, and would keep throwing for the
           whole recheck interval while never attempting the one thing that could recover. Probing master
           every cycle is the cheaper failure. (Review caught me reintroducing exactly this: I read
           `hasFallback &&` as a redundant condition when it was there to DISABLE the throttle.)

           The throttle machinery itself is left alone. It is tested behaviour from #857/#1506, and it is now
           unreachable in production for a different reason than this one: its whole purpose was to stop
           re-probing master for a registration that HAS a fallback, and such a registration no longer probes
           master at all. Retiring it is its own change, with those tests. */

        var connStr = new SqlConnectionStringBuilder(baseConnStr)
        {
            ConnectTimeout = ConnectionTimeoutSeconds,
            InitialCatalog = "master"
        }.ConnectionString;

        try
        {
            /* Retry transient failures so a blip costs a slower cycle instead of an ERROR row — this
               path had no retry at all before #1506. Note it cannot prevent a master-inaccessible
               verdict: RetryHelper only retries errors SqlErrorClassification calls transient, and that
               set is provably disjoint from the ones that form a verdict. The time-box and the
               reconnect-clear are what make a wrong verdict survivable; this just makes one less likely
               to be reached.

               The exclusion filter is rebuilt inside the lambda on purpose: a SqlParameter cannot be
               added to a second SqlCommand, so reusing one set across retries would throw on attempt 2. */
            return await RetryHelper.ExecuteWithRetryAsync(
                async () =>
                {
                    var (listSql, exclusionParams) = BuildAzureDatabaseListQuery(server, applyExclusions);

                    var databases = new List<string>();
                    using var conn = new SqlConnection(connStr);
                    await conn.OpenAsync(cancellationToken);
                    using var cmd = new SqlCommand(listSql, conn)
                    { CommandTimeout = CommandTimeoutSeconds };
                    foreach (var p in exclusionParams) cmd.Parameters.Add(p);
                    using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                    while (await reader.ReadAsync(cancellationToken))
                        databases.Add(reader.GetString(0));

                    ClearMasterInaccessible(serverId);
                    return databases;
                },
                _logger,
                $"enumerate databases on {server.DisplayName}",
                cancellationToken: cancellationToken);
        }
        catch (SqlException ex) when (ShouldFallBackToSingleDatabaseError(ex.Number))
        {
            MarkMasterInaccessible(serverId);

            return FallbackDatabaseList(
                server, targetDb, reason: $"master DB inaccessible (SQL error {ex.Number})",
                errorNumber: ex.Number, serverMessage: ex.Message);
        }
    }

    /// <summary>
    /// The enumeration query behind <see cref="GetAzureDatabaseListAsync(ServerConnection, bool, CancellationToken)"/>. Exclusions are
    /// in it only when <paramref name="applyExclusions"/> is true. Built fresh per call because a SqlParameter cannot be added to a
    /// second SqlCommand (the retry builds its own).
    /// </summary>
    internal static (string Sql, List<SqlParameter> Parameters) BuildAzureDatabaseListQuery(ServerConnection server, bool applyExclusions)
    {
        var (exclusionClause, exclusionParams) = BuildDatabaseExclusionFilter(applyExclusions ? server.ExcludedDatabases : null, "name");
        return (
            $"SELECT /* PerformanceMonitorLite */ name FROM sys.databases WHERE state_desc = N'ONLINE' AND database_id > 0 {exclusionClause} ORDER BY name;",
            exclusionParams);
    }

    /// <summary>True while a recent master-inaccessible verdict stands. It expires so a server whose access was restored recovers on its own (#1506).</summary>
    internal bool IsMasterProbeThrottled(int serverId)
    {
        lock (_azureMasterLock)
        {
            if (!_azureMasterInaccessibleSince.TryGetValue(serverId, out var deniedAt))
            {
                return false;
            }

            if (!CollectorCadence.IntervalElapsed(deniedAt, DateTime.UtcNow, AzureMasterRecheckInterval))
            {
                return true;
            }

            _azureMasterInaccessibleSince.Remove(serverId);
            return false;
        }
    }

    private void ClearMasterInaccessible(int serverId)
    {
        lock (_azureMasterLock)
        {
            _azureMasterInaccessibleSince.Remove(serverId);
        }
    }

    /// <summary>Records a master-inaccessible verdict, stamped now. Tests reach the expiry and reconnect logic through this same method.</summary>
    internal void MarkMasterInaccessible(int serverId, DateTime? deniedAtUtc = null)
    {
        lock (_azureMasterLock)
        {
            _azureMasterInaccessibleSince[serverId] = deniedAtUtc ?? DateTime.UtcNow;
        }
    }

    /// <summary>
    /// The database list to use when master cannot be enumerated: the connection's own catalog. With none it throws, so the failure
    /// lands in collection_log and not as SUCCESS with zero rows from every database-scoped collector (#1506). The message avoids the
    /// phrase RunCollectorAsync's MFA filter matches, so it is recorded as an ERROR and not a silent SKIPPED.
    /// </summary>
    /// <param name="quiet">Set on the throttled path, which runs per collector every cycle, so only forming the verdict logs and not each re-read (#857).</param>
    internal static List<string> FallbackDatabaseList(
        ServerConnection server, string? targetDb, string reason, bool quiet = false,
        int? errorNumber = null, string? serverMessage = null)
    {
        var fallback = SingleDbOrEmpty(targetDb);

        if (fallback.Count == 0)
        {
            /* #5498: the firewall comes first. #5647: 40615 means the server's firewall did not allow the
               client's IP address, which a missing Database setting never causes, so the message leads with the
               firewall and then offers the set-a-Database fix for a client allowed only by a database-level rule
               in a user database. Text only: the fallback itself is unchanged. */
            throw new InvalidOperationException(AzureMasterFallbackMessage.Build(
                reason, errorNumber, serverMessage, server.DisplayName, "Database"));
        }

        if (quiet)
        {
            AppLogger.Debug("Collector", $"  [{server.DisplayName}] {reason} — collecting from '{targetDb}' only.");
        }
        else
        {
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {reason} — collecting from '{targetDb}' only.");
        }

        return fallback;
    }

    /// <summary>
    /// Builds a SQL fragment and matching SqlParameters excluding the supplied database names. An empty list returns ("", []).
    /// Names are parameterized, so there is no STRING_SPLIT/OPENJSON compatibility-level dependency.
    /// </summary>
    /// <param name="excludedDatabaseNames">Names from server.ExcludedDatabases.</param>
    /// <param name="columnExpression">SQL column to filter, e.g. "d.name".</param>
    internal static (string Clause, List<SqlParameter> Parameters) BuildDatabaseExclusionFilter(
        IList<string>? excludedDatabaseNames, string columnExpression)
    {
        if (excludedDatabaseNames is null || excludedDatabaseNames.Count == 0)
            return (string.Empty, new List<SqlParameter>());

        /* #9050: one rule for what an entry means (a name, or a pattern holding *), so this copy delegates to the
           shared builder rather than keeping a second spelling. A list with no * produces the text and parameters
           this method always did. */
        var (clause, parameters) = DatabaseExclusionFilter.Build(excludedDatabaseNames.ToList(), columnExpression);
        var sqlParams = new List<SqlParameter>(parameters.Count);
        foreach (var parameter in parameters)
        {
            int size = parameter.Type == CollectorParameterType.NVarChar260 ? 260 : 128;
            sqlParams.Add(new SqlParameter(parameter.Name, System.Data.SqlDbType.NVarChar, size) { Value = parameter.Value });
        }
        return (clause, sqlParams);
    }

    /// <summary>
    /// Builds a SQL fragment with database names as literal N'...' values, for dynamic SQL where parameter binding is awkward.
    /// Names come from user-picked checklists and single quotes are escaped. forNestedDynamicSql=true doubles the escape for use
    /// inside an outer string that becomes a @sql variable.
    /// </summary>
    internal static string BuildDatabaseExclusionLiteralClause(
        IList<string>? excludedDatabaseNames, string columnExpression, bool forNestedDynamicSql = false)
    {
        if (excludedDatabaseNames is null || excludedDatabaseNames.Count == 0)
            return string.Empty;

        /* #9050: delegates to the shared builder, so a pattern (an entry holding *) means the same here. */
        return DatabaseExclusionFilter.BuildLiteralClause(excludedDatabaseNames.ToList(), columnExpression, forNestedDynamicSql);
    }

    /* #2220: delegates to the shared rule — see AzureSweepScope for why this is not duplicated per host. */
    private static List<string> SingleDbOrEmpty(string? targetDb) =>
        AzureSweepScope.OwnDatabaseOrEmpty(targetDb);

    /// <summary>
    /// Whether master enumeration failed in a way that sends database-scoped collectors to the connection's own catalog (#857).
    /// Broader than "cannot read master": a 40615 firewall rejection says nothing about rights, yet the fallback works because Azure
    /// evaluates DATABASE-level firewall rules first (#1631). The list is owned by <see cref="SqlErrorClassification"/>, shared with Darling.
    /// </summary>
    internal static bool ShouldFallBackToSingleDatabaseError(int errorNumber) =>
        SqlErrorClassification.ShouldFallBackToSingleDatabase(errorNumber);

    /// <summary>
    /// The connection string for one database on an Azure SQL DB logical server: the registration's own, so read-only intent carries
    /// over. <paramref name="withoutReadOnlyIntent"/> forces it off: the long-query trace creates its session definition over such a
    /// connection because a session cannot be created on a read-only replica (#4961).
    /// </summary>
    protected string AzureDatabaseConnectionString(ServerConnection server, string databaseName, bool withoutReadOnlyIntent = false)
    {
        var builder = new SqlConnectionStringBuilder(RegistrationConnectionString(server))
        {
            ConnectTimeout = ConnectionTimeoutSeconds,
            InitialCatalog = databaseName
        };

        if (withoutReadOnlyIntent)
        {
            builder.ApplicationIntent = ApplicationIntent.ReadWrite;
        }

        return builder.ConnectionString;
    }

    /// <summary>
    /// Opens a SQL connection to one database on an Azure SQL DB logical server. It runs per database per collector and the
    /// caller skips a database it cannot open, so there is no retry here, and SqlClient's own retry is off for a database whose last
    /// open failed (<see cref="FailedDatabaseOpens"/>, #13722). The next cycle is the retry.
    /// </summary>
    protected async Task<SqlConnection> OpenAzureDatabaseConnectionAsync(ServerConnection server, string databaseName, CancellationToken cancellationToken, bool withoutReadOnlyIntent = false)
    {
        var connStr = AzureDatabaseConnectionString(server, databaseName, withoutReadOnlyIntent);
        var builder = new SqlConnectionStringBuilder(connStr);
        if (FailedDatabaseOpens.Shared.SkipsRetry(
                server.Id, databaseName, () => new SqlConnectionStringBuilder(RegistrationConnectionString(server)).InitialCatalog))
        {
            builder.ConnectRetryCount = 0;
            connStr = builder.ConnectionString;
        }

        /* A registration that signs in interactively does so over this connection as it does over CreateConnectionAsync's
           (#4961). The long-query trace creates its session's definition over a connection with the read-only intent forced
           off, and any open here can be the first of a run to raise a prompt. So the opens get CreateConnectionAsync's
           treatment, asked of the mode and not of the connection string's keyword: the sign-in lock, so two opens starting
           together raise one window and not two, and a refusal once that server's sign-in was declined. Both interactive modes
           need it. Begin hands the prompt window its attempt and returns null for every mode but device code, which opens
           exactly as it did; for device code it also refuses a second sign-in while one is in flight. A mode that cannot show
           a window takes no lock. */
        var signsInInteractively = AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType);
        var signInLockHeld = false;

        try
        {
            if (signsInInteractively)
            {
                await s_mfaAuthLock.WaitAsync(cancellationToken);
                signInLockHeld = true;

                if (_serverManager.GetConnectionStatus(server.Id).UserCancelledMfa)
                {
                    throw new InvalidOperationException("Interactive authentication cancelled by user. Please connect to the server explicitly to retry.");
                }
            }

            using var deviceCode = EntraDeviceCodeAuth.Begin(builder);
            using var openCancellation = deviceCode is null
                ? null
                : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deviceCode.Token);

            var conn = new SqlConnection(connStr);
            try
            {
                await OpenSqlConnectionAsync(conn, openCancellation?.Token ?? cancellationToken);
                FailedDatabaseOpens.Shared.NoteOpened(server.Id, databaseName);
                return conn;
            }
            catch (Exception ex)
            {
                conn.Dispose();
                FailedDatabaseOpens.Shared.NoteFailed(server.Id, databaseName);

                /* A declined sign-in is flagged so the opens queued behind this one stop instead of each raising a prompt of
                   its own, and it is decided as CreateConnectionAsync decides it, by the same helper, for either interactive
                   mode: an Entra MFA sign-in the user cancelled in the browser is as much a decline as a closed code window. */
                if (signsInInteractively && UserDeclinedSignIn(ex, deviceCode, cancellationToken))
                {
                    _serverManager.GetConnectionStatus(server.Id).UserCancelledMfa = true;
                    AppLogger.Info("Collector", $"  [{server.DisplayName}] interactive authentication cancelled by user - flagging to abort other pending connections");
                }

                throw;
            }
        }
        finally
        {
            if (signInLockHeld)
            {
                s_mfaAuthLock.Release();
            }
        }
    }

    /// <summary>The open itself, a member of its own so a test sees the connection string and decides the outcome.</summary>
    protected virtual Task OpenSqlConnectionAsync(SqlConnection connection, CancellationToken cancellationToken) =>
        connection.OpenAsync(cancellationToken);

    /// <summary>
    /// The registration's own connection string, resolved beside the opens that handle a device-code sign-in so a partial reads it
    /// through here (#4961).
    /// </summary>
    protected string RegistrationConnectionString(ServerConnection server) =>
        _serverManager.CredentialResolver.GetConnectionString(server);

    /// <summary>
    /// Creates a SQL connection to a remote server.
    /// Throws InvalidOperationException if an interactive sign-in was cancelled by the user.
    /// </summary>
    protected async Task<SqlConnection> CreateConnectionAsync(ServerConnection server, CancellationToken cancellationToken, bool replica = false)
    {
        /* Serialize authentication for any mode that can put a window in front of the user, so two
           collectors starting together cannot raise two prompts. Asked about the mode, not tested
           against EntraMFA: both interactive modes need the same single-file treatment, and device
           code needs it more - two code windows at once are two codes, one of which is wrong. */
        bool isInteractiveServer = AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType);
        bool mfaLockAcquired = false;

        try
        {
            // Acquire the interactive-auth lock first (if applicable) to serialize authentication
            if (isInteractiveServer)
            {
                await s_mfaAuthLock.WaitAsync(cancellationToken);
                mfaLockAcquired = true;

                // Check if user already cancelled MFA for this server
                var serverStatus = _serverManager.GetConnectionStatus(server.Id);
                if (serverStatus.UserCancelledMfa)
                {
                    AppLogger.Info("Collector", $"  [{server.DisplayName}] interactive authentication already cancelled - aborting");
                    throw new InvalidOperationException("Interactive authentication cancelled by user. Please connect to the server explicitly to retry.");
                }
            }

            /* #6254: the Query Store replica connection is this same open with the replica host and read-only intent. */
            var connectionString = replica
                ? _serverManager.CredentialResolver.GetQueryStoreReplicaConnectionString(server)
                    ?? throw new InvalidOperationException("No Query Store replica is set for this server.")
                : _serverManager.CredentialResolver.GetConnectionString(server);

            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ConnectTimeout = ConnectionTimeoutSeconds
            };

            var connStr = builder.ConnectionString;

            /* The throttle is taken inside this call, once per attempt, so a server that is down holds a
               slot for one connect timeout at a time and none across the backoff between attempts
               (#4722). The interactive sign-in lock above stays outer and first, and the attempt body -
               the device-code prompt and the open - stays inside the throttle, so a slot is already held
               when a window shows. */
            return await ExecuteThrottledWithRetryAsync(s_connectionThrottle, async () =>
            {
                /* Inside the retry lambda, not outside it. A retried open needs a FRESH code -
                   the previous one may already be spent or expired - and disposing the previous
                   attempt is what closes the window showing it. Null for every mode but device
                   code. Linked so either side can end the wait: the collector's own token on
                   shutdown, the prompt window's Cancel when the user gives up. Which of the two
                   fired is read back below, because they mean different things. */
                using var deviceCode = EntraDeviceCodeAuth.Begin(builder);
                using var openCancellation = deviceCode is null
                    ? null
                    : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deviceCode.Token);

                /* Created after the prompt starts, so a Begin that throws leaves no connection behind. */
                var connection = new SqlConnection(connStr);
                try
                {
                    await connection.OpenAsync(openCancellation?.Token ?? cancellationToken);
                    return connection;
                }
                catch (Exception ex)
                {
                    if (isInteractiveServer)
                    {
                        /* Mark a user-declined sign-in immediately, so the other connections queued
                           behind the lock abort instead of each raising their own prompt. What counts
                           as a decline is decided in UserDeclinedSignIn, which the per-database open
                           asks too. */
                        if (UserDeclinedSignIn(ex, deviceCode, cancellationToken))
                        {
                            var serverStatus = _serverManager.GetConnectionStatus(server.Id);
                            serverStatus.UserCancelledMfa = true;
                            AppLogger.Info("Collector", $"  [{server.DisplayName}] interactive authentication cancelled by user - flagging to abort other pending connections");
                        }
                    }

                    /* Every attempt builds a connection of its own, so a failed one is disposed here instead
                       of being left to the finalizer, once per attempt: up to four per collector per cycle
                       against a server that is down. Success returns the open connection to the caller
                       undisposed. */
                    connection.Dispose();
                    throw;
                }
            }, _logger, $"Connect to {server.DisplayName}", cancellationToken);
        }
        finally
        {
            // Release MFA lock if we acquired it
            if (mfaLockAcquired)
            {
                s_mfaAuthLock.Release();
            }
        }
    }

    /// <summary>
    /// Whether an interactive open failed because the user declined the sign-in. Both opens that can prompt ask it here so a decline
    /// means the same in each (#4961). Entra MFA reports cancellation in the exception MESSAGE. Device code reports it as cancellation
    /// of the prompt's own token, and the collector's token is linked into the same source, so only a prompt token that fired without
    /// the collector's own counts. A shutdown is not a decline.
    /// </summary>
    private static bool UserDeclinedSignIn(Exception ex, EntraDeviceCodeAttempt? deviceCode, CancellationToken cancellationToken)
    {
        return MfaAuthenticationHelper.IsMfaCancelledException(ex) ||
            (deviceCode is not null
                && deviceCode.Token.IsCancellationRequested
                && !cancellationToken.IsCancellationRequested);
    }

    /// <summary>
    /// Runs one connect operation under <see cref="RetryHelper"/>, holding <paramref name="throttle"/> for each attempt only: taken
    /// at the top of an attempt and released in a <c>finally</c>, so the backoff never holds a slot (#4722). A cancelled wait hands
    /// nothing back. Split out of <see cref="CreateConnectionAsync"/> so tests can use a semaphore of their own.
    /// </summary>
    internal static async Task<T> ExecuteThrottledWithRetryAsync<T>(
        SemaphoreSlim throttle,
        Func<Task<T>> attempt,
        ILogger? logger,
        string operationName,
        CancellationToken cancellationToken)
    {
        return await RetryHelper.ExecuteWithRetryAsync<T>(async () =>
        {
            await throttle.WaitAsync(cancellationToken);
            try
            {
                return await attempt();
            }
            finally
            {
                throttle.Release();
            }
        }, logger, operationName, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Generates a unique collection ID — forwards to the shared generator so both SKUs stamp
    /// ids with the same idiom.
    /// </summary>
    protected static long GenerateCollectionId()
    {
        return PerformanceMonitor.Collectors.CollectionIdGenerator.Next();
    }

    /// <summary>Server name for DuckDB storage and hashing, via the shared <see cref="PerformanceMonitor.Common.ServerIdHelper.BuildStorageName"/> so every SKU derives the same server_id.</summary>
    internal static string GetServerNameForStorage(ServerConnection server)
    {
        return PerformanceMonitor.Common.ServerIdHelper.BuildStorageName(
            server.ServerName, server.DatabaseName, server.ReadOnlyIntent);
    }

    /// <summary>
    /// Gets the numeric server ID from the server connection.
    /// </summary>
    protected internal static int GetServerId(ServerConnection server)
    {
        return GetDeterministicHashCode(GetServerNameForStorage(server));
    }

    /// <summary>
    /// The latest value of a timestamp column from DuckDB for incremental collection, or null on first run or failure.
    /// <para>Deliberately UNBOUNDED (#2800): an unfiltered <c>MAX</c> reads zonemap metadata, and a predicate forces
    /// evaluation. DuckDB's CommandTimeout defaults to 0, so no timeout reads as a first run (#2795). Recheck that
    /// default before relying on it.</para>
    /// </summary>
    /// <remarks>
    /// The archive maximum (<see cref="ReadArchiveViewAsync"/>) is combined and the greater wins: a late row can leave
    /// the live maximum older than what archive-and-reset moved to Parquet.
    /// </remarks>
    protected async Task<DateTime?> GetLastCollectedTimeAsync(
        int serverId, string tableName, string columnName, CancellationToken cancellationToken)
    {
        try
        {
            DateTime? live;
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token. Its
            // scope ends before the archive read (#5377): that read takes the limiter first, then its own lock.
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT MAX({columnName}) FROM {tableName} WHERE server_id = $1";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                var result = await cmd.ExecuteScalarAsync(cancellationToken);
                live = result is DateTime dt ? dt : (DateTime?)null;
            }

            // The archive's maximum (cached per generation) always joins the live one: a hole fill or a late
            // row can leave live non-null but OLDER than what the reset moved into Parquet.
            var archived = await ReadArchivedMaximumsAsync(tableName, columnName, cancellationToken);
            return GreaterOf(live, archived.TryGetValue(serverId, out var archivedMaximum) ? archivedMaximum : null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* If DuckDB query fails, caller uses fallback window. A cancelled token must propagate
               instead of being read as "query failed, use the fallback window" — the caller cannot tell
               a real shutdown apart from an ordinary failure otherwise. */
            LogWatermarkReadFailure("Watermark read", tableName, serverId, ex);
        }
        return null;
    }

    /// <summary>
    /// One WARN for a failed watermark read. The read still returns "no watermark", so the collector uses its fallback window and can
    /// store events it already holds. The server id stands in for the display name when no server in the list matches.
    /// </summary>
    private void LogWatermarkReadFailure(string read, string tableName, int serverId, Exception ex)
    {
        var server = $"server_id {serverId}";
        try
        {
            foreach (var candidate in _serverManager?.GetAllServers() ?? [])
            {
                if (GetServerId(candidate) == serverId)
                {
                    server = candidate.DisplayName;
                    break;
                }
            }
        }
        catch (Exception)
        {
            /* The display name is a convenience: the id above still names the server. */
        }

        AppLogger.Warn("Watermark", $"[{server}] {read} on {tableName} failed ({ex.GetType().Name}); this cycle runs "
            + $"without a watermark and reads the collector's fallback window. {ex.Message}");
    }

    /// <summary>
    /// The watermark read for a definition with a UTC twin column (#3778): the twin's max if any row has it
    /// (<c>FromUtcColumn = true</c>), else the declared column's, else <c>(null, false)</c>. The dedup compares rows in that
    /// frame so the autumn repeated local hour is kept. Darling twin: <c>DarlingCollectorRunner.GetLastCollectedTimeWithFrameAsync</c>.
    /// <para>The twin wins without comparing the maxima, which would compare frames (NULL before Lite v63). Archive values
    /// are combined per column (<see cref="ReadArchiveViewAsync"/>).</para>
    /// </summary>
    protected async Task<(DateTime? Value, bool FromUtcColumn)> GetLastCollectedTimeWithFrameAsync(
        int serverId, string tableName, string columnName, string utcColumnName, CancellationToken cancellationToken)
    {
        try
        {
            DateTime? liveUtc = null, liveLocal = null;
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token. Its
            // scope ends before the archive read (#5377): that read takes the limiter first, then its own lock.
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT MAX({utcColumnName}), MAX({columnName}) FROM {tableName} WHERE server_id = $1";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken))
                {
                    liveUtc = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
                    liveLocal = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                }
            }

            // The archive's pair (cached per generation) joins the live pair column by column.
            var archived = await ReadArchivedFrameMaximumsAsync(tableName, columnName, utcColumnName, cancellationToken);
            var (archivedUtc, archivedLocal) = archived.TryGetValue(serverId, out var pair) ? pair : (null, null);

            var utc = GreaterOf(liveUtc, archivedUtc);
            if (utc is DateTime utcValue)
                return (utcValue, true);
            if (GreaterOf(liveLocal, archivedLocal) is DateTime localValue)
                return (localValue, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* If DuckDB query fails, caller uses fallback window — the sibling's contract. */
            LogWatermarkReadFailure("Watermark read with its UTC twin", tableName, serverId, ex);
        }
        return (null, false);
    }

    /// <summary>
    /// The watermark a Query Store read starts from. When the bounded one is NULL and time was skipped (#13932), it is the start of the
    /// skipped range, so the clamp records the hole.
    /// </summary>
    private async Task<DateTime?> GetQueryStoreWatermarkOrSkippedAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        DateTime readFloor, DateTime collectionTime, NewestQueryStoreRun newestRun, CancellationToken cancellationToken)
    {
        var bounded = await GetLastCollectedTimeForDatabaseAsync(
            serverId, tableName, columnName, databaseColumnName, databaseName, cancellationToken, readFloor);
        if (bounded is not null)
        {
            return bounded;
        }

        var weekAgo = collectionTime - WatermarkPolicy.WidenedWatermarkWindow;
        newestRun.Value ??= await ReadNewestQueryStoreRunAsync(serverId, null, weekAgo, cancellationToken);
        var lastRead = await newestRun.LastReadOfAsync(
            databaseName, ConsecutiveQueryStoreItemFailures(serverId, databaseName) > 0, _startedUtc,
            async () => (await ReadNewestQueryStoreRunAsync(serverId, databaseName, weekAgo, cancellationToken)).Start);
        if (!WatermarkPolicy.MayHaveSkipped(collectionTime, lastRead))
        {
            return null;
        }

        var stored = await GetLastCollectedTimeForDatabaseAsync(
            serverId, tableName, columnName, databaseColumnName, databaseName, cancellationToken, collectedSince: null);
        return WatermarkPolicy.SkippedFrom(stored, lastRead);
    }

    private readonly DateTime _startedUtc = DateTime.UtcNow;

    /// <summary>The newest good Query Store run after <paramref name="floor"/>, of those that surely read <paramref name="databaseName"/> when it is
    /// given. The log holds a run's start. The archive is asked when the live log has none, because the archive-and-reset empties it.
    /// A failed read counts as no run.</summary>
    private async Task<(DateTime? Start, string? Note)> ReadNewestQueryStoreRunAsync(
        int serverId, string? databaseName, DateTime floor, CancellationToken cancellationToken)
    {
        string Sql(string relation) => $@"
SELECT collection_time, error_message
FROM {relation}
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time > $2
AND   {CollectorWatchRules.GoodRunPredicateSql}
{(databaseName is null ? "" : "AND   " + PartialDatabaseFailureNote.SurelyReadSql("$3"))}
ORDER BY collection_time DESC
LIMIT 1";
        static (DateTime? Start, string? Note) Run(System.Data.Common.DbDataReader reader) =>
            (reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1));

        object[] parameters = databaseName is null ? [serverId, floor] : [serverId, floor, databaseName];
        try
        {
            using (_duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = Sql("collection_log");
                foreach (var value in parameters)
                {
                    cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
                }

                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken))
                {
                    return Run(reader);
                }
            }

            var archived = await ReadArchiveViewAsync(
                "collection_log", $"querystorerun|{serverId}|{databaseName}", Sql("v_collection_log"), parameters, cancellationToken, reader => Run(reader));
            return archived is ValueTuple<DateTime?, string?> run ? run : (null, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogWatermarkReadFailure("Newest Query Store run read", "collection_log", serverId, ex);
            return (null, null);
        }
    }

    /// <summary>
    /// The per-database twin of <see cref="GetLastCollectedTimeAsync"/> for definitions with a
    /// <see cref="PerformanceMonitor.Collectors.ICollectorDefinition{TRow}.PerDatabaseWatermarkColumn"/>. Null on first run
    /// or failure.
    /// <para><paramref name="collectedSince"/> bounds on <c>collection_time</c> (#2344). Pass
    /// <see cref="WatermarkPolicy.ReadFloor"/> only when the value is clamped. A database with no newer row then reads NULL.</para>
    /// <para>Archive side (#5377): one grouped read per column set and generation, cached as a map. When the map's max is at
    /// or below the floor, a row collected just after the floor can still carry an older value, so the view is read from
    /// the floor rounded down to the hour, cached, and the exact floor applied in memory.</para>
    /// </summary>
    protected async Task<DateTime?> GetLastCollectedTimeForDatabaseAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        CancellationToken cancellationToken, DateTime? collectedSince = null)
    {
        try
        {
            DateTime? live;
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token. Its
            // scope ends before the archive reads (#5377): they take the limiter first, then their own lock.
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = collectedSince is null
                    ? $"SELECT MAX({columnName}) FROM {tableName} WHERE server_id = $1 AND {databaseColumnName} = $2"
                    : $"SELECT MAX({columnName}) FROM {tableName} WHERE server_id = $1 AND {databaseColumnName} = $2 AND collection_time > $3";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
                if (collectedSince is DateTime floor)
                {
                    cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = floor });
                }

                var result = await cmd.ExecuteScalarAsync(cancellationToken);
                live = result is DateTime dt ? dt : (DateTime?)null;
            }

            // The archive side (#5377): this database's entry in the per-table map, one grouped archive read per
            // generation for every database. A database the map lacks has no archived row: NULL, as before.
            var map = await ReadArchivedDatabaseMapAsync(tableName, columnName, databaseColumnName, cancellationToken);
            map.TryGetValue((serverId, databaseName), out var entry);
            var archived = entry.Maximum;

            // A above the floor is exact: the row reaching A has collection_time >= A > floor. A NULL, or C at or below
            // the floor, means no archived row qualifies. Only A at or below the floor with a later row needs the
            // floored rows (see the method remarks).
            if (collectedSince is DateTime since && archived is not null && archived.Value <= since)
            {
                archived = entry.NewestCollection is DateTime newest && (newest > since)
                    ? await ReadFlooredArchiveAsync(serverId, tableName, columnName, databaseColumnName, databaseName, since, cancellationToken)
                    : null;
            }
            return GreaterOf(live, archived);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* If DuckDB query fails, caller uses fallback window */
            LogWatermarkReadFailure($"Watermark read for database {databaseName}", tableName, serverId, ex);
        }
        return null;
    }

    /// <summary>One database's archived watermark: its newest value and the newest collection time of its rows,
    /// plus the oldest of each, which the Query Store backfill's floor read takes from the same grouped read.</summary>
    private readonly record struct ArchivedDatabaseWatermark(
        DateTime? Maximum, DateTime? NewestCollection, DateTime? OldestCollection, DateTime? OldestValue);

    /// <summary>
    /// The per-table map behind <see cref="GetLastCollectedTimeForDatabaseAsync"/> (#5377): the maximum of the watermark column and the
    /// newest collection time for every (server, database) in <c>v_{table}</c>, from ONE grouped read per archive generation. Keys
    /// compare ordinally, like DuckDB's VARCHAR equality. A NULL database never matches a lookup, so it is not stored.
    /// </summary>
    private async Task<Dictionary<(int ServerId, string Database), ArchivedDatabaseWatermark>> ReadArchivedDatabaseMapAsync(
        string tableName, string columnName, string databaseColumnName, CancellationToken cancellationToken)
    {
        var map = await ReadArchiveAsync(
            tableName, $"dbmap|{tableName}|{columnName}|{databaseColumnName}", 0,
            async (conn, token) =>
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText =
                    $"SELECT server_id, {databaseColumnName}, MAX({columnName}), MAX(collection_time), MIN(collection_time), MIN({columnName}) FROM v_{tableName} GROUP BY server_id, {databaseColumnName}";
                var rows = new Dictionary<(int ServerId, string Database), ArchivedDatabaseWatermark>();
                using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    if (reader.IsDBNull(0) || reader.IsDBNull(1))
                        continue;
                    rows[(Convert.ToInt32(reader.GetValue(0)), reader.GetString(1))] = new ArchivedDatabaseWatermark(
                        reader.GetValue(2) is DateTime maximum ? maximum : null,
                        reader.GetValue(3) is DateTime newest ? newest : null,
                        reader.GetValue(4) is DateTime oldestCollection ? oldestCollection : null,
                        reader.GetValue(5) is DateTime oldestValue ? oldestValue : null);
                }

                return rows;
            }, cancellationToken);
        return (Dictionary<(int ServerId, string Database), ArchivedDatabaseWatermark>)map!;
    }

    /// <summary>
    /// The floored archive answer for the band the map cannot settle (#5377): the greatest value among the view's rows for this database
    /// collected after <paramref name="since"/>. The rows after the floor rounded down to the hour are cached per generation with the
    /// hour as the variant and filtered in memory by the exact floor, so the read runs once per database per hour and generation.
    /// </summary>
    private async Task<DateTime?> ReadFlooredArchiveAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        DateTime since, CancellationToken cancellationToken)
    {
        var bucket = new DateTime(since.Ticks - since.Ticks % TimeSpan.TicksPerHour, since.Kind);
        var rows = await ReadArchiveAsync(
            tableName, $"dbfloor|{tableName}|{columnName}|{databaseColumnName}|{serverId}|{databaseName}", bucket.Ticks,
            async (conn, token) =>
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText =
                    $"SELECT collection_time, MAX({columnName}) FROM v_{tableName} WHERE server_id = $1 AND {databaseColumnName} = $2 AND collection_time > $3 GROUP BY collection_time";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = bucket });
                var pairs = new List<(DateTime Collected, DateTime Value)>();
                using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    if (!reader.IsDBNull(0) && reader.GetValue(1) is DateTime value)
                        pairs.Add((reader.GetDateTime(0), value));
                }

                return pairs.ToArray();
            }, cancellationToken);

        DateTime? greatest = null;
        foreach (var (collected, value) in (rows as (DateTime Collected, DateTime Value)[]) ?? [])
        {
            if (collected > since && (greatest is null || value > greatest.Value))
                greatest = value;
        }
        return greatest;
    }

    /// <summary>
    /// The newest value of a monotonic bigint identity (job_history's <c>instance_id</c>), or null on first run or failure.
    /// <para>#4487: the newest BATCH's max, not the all-time max, or an identity reseed, msdb restore or failover would
    /// re-read the bounded window every cycle. Live and archive each report their newest batch, live winning a tie.</para>
    /// </summary>
    protected async Task<long?> GetLastCollectedInstanceIdAsync(
        int serverId, string tableName, string columnName, CancellationToken cancellationToken)
    {
        try
        {
            (DateTime BatchTime, long Id)? live = null;
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token. Its
            // scope ends before the archive read (#5377): that read takes the limiter first, then its own lock.
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT collection_time, MAX({columnName}) FROM {tableName} WHERE server_id = $1 "
                    + $"AND collection_time = (SELECT MAX(collection_time) FROM {tableName} WHERE server_id = $1) GROUP BY collection_time";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) && !reader.IsDBNull(1))
                    live = (reader.GetDateTime(0), Convert.ToInt64(reader.GetValue(1)));
            }

            // The archive's newest batch (cached per generation) competes with the live one on batch time.
            var archivedRow = await ReadArchiveViewAsync(
                tableName, $"id|{tableName}|{columnName}|{serverId}",
                $"SELECT collection_time, MAX({columnName}) FROM v_{tableName} WHERE server_id = $1 "
                    + $"AND collection_time = (SELECT MAX(collection_time) FROM v_{tableName} WHERE server_id = $1) GROUP BY collection_time",
                [serverId], cancellationToken, readRow: ReadBatchRow);
            (DateTime BatchTime, long Id)? archived = archivedRow is ValueTuple<DateTime, long> row ? row : null;

            if (live is null)
                return archived?.Id;
            if (archived is null)
                return live.Value.Id;
            return archived.Value.BatchTime > live.Value.BatchTime ? archived.Value.Id : live.Value.Id;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* If DuckDB query fails, caller uses fallback window */
            LogWatermarkReadFailure("Instance-id watermark read", tableName, serverId, ex);
        }
        return null;
    }

    /// <summary>
    /// Whether a prior SUCCESS row exists in collection_log for this collector+server (see
    /// <see cref="PerformanceMonitor.Collectors.CollectorContext.HasCollectedBefore"/>), consulted only when the watermark is null.
    /// Returns false on any failure, which errs toward the all-history first run. When the live count is 0 the same count runs against
    /// <c>v_collection_log</c>, because the archive-and-reset moves the log into Parquet (see <see cref="ReadArchiveViewAsync"/>).
    /// </summary>
    protected async Task<bool> HasPriorCollectorSuccessAsync(int serverId, string collectorName, CancellationToken cancellationToken)
    {
        try
        {
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token. Its
            // scope ends before the archive read (#5377): that read takes the limiter first, then its own lock.
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT COUNT(*) FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS'";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collectorName });
                var result = await cmd.ExecuteScalarAsync(cancellationToken);
                if (result is not null && result != DBNull.Value && Convert.ToInt64(result) > 0)
                    return true;
            }

            // No SUCCESS row in the live log: the reset archives collection_log too, so ask its view.
            var archived = await ReadArchiveViewAsync(
                "collection_log", $"success|{serverId}|{collectorName}",
                "SELECT COUNT(*) FROM v_collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS'",
                [serverId, collectorName], cancellationToken);
            return archived is not null && Convert.ToInt64(archived) > 0;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Fail toward first-run (all-history) — matches a fresh store with no log yet. */
            return false;
        }
    }

    /// <summary>
    /// Runs a watermark read against the archive view <c>v_{table}</c> and caches the answer per <see cref="DuckDbInitializer.ArchiveRowsGeneration"/>, so
    /// live reads include what the archive-and-reset moved to Parquet and archived events are not stored again.
    /// <para>Lock order (#5377): the caller holds NO lock. A miss takes an <see cref="ArchiveReadLimiter"/> slot FIRST,
    /// then the read lock, so a waiting read never stalls the CHECKPOINT writer. Every caller reads live FIRST: the reset
    /// moves rows and bumps the generation in ONE write lock, so reading live after this call would lose rows.
    /// <paramref name="readRow"/> turns the first row into the cached value.</para>
    /// </summary>
    private Task<object?> ReadArchiveViewAsync(
        string tableName, string cacheKey, string viewSql, object[] parameters,
        CancellationToken cancellationToken, Func<System.Data.Common.DbDataReader, object?>? readRow = null) =>
        ReadArchiveAsync(tableName, cacheKey, 0, async (conn, token) =>
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = viewSql;
            foreach (var value in parameters)
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
            if (readRow is not null)
            {
                // A multi-column read: the delegate turns the first row (or none) into the cached value.
                using var reader = await cmd.ExecuteReaderAsync(token);
                return await reader.ReadAsync(token) ? readRow(reader) : null;
            }

            var result = await cmd.ExecuteScalarAsync(token);
            return result == DBNull.Value ? null : result;
        }, cancellationToken);

    /// <summary>
    /// The cached core of <see cref="ReadArchiveViewAsync"/>: serves <paramref name="cacheKey"/> from the cache, or runs
    /// <paramref name="read"/> once through <see cref="RunArchiveReadAsync"/>. <paramref name="variant"/> is the
    /// bucket of a slowly moving bound the answer depends on (see <see cref="ArchiveWatermarkCache"/>).
    /// </summary>
    private async Task<object?> ReadArchiveAsync(
        string tableName, string cacheKey, long variant,
        Func<DuckDB.NET.Data.DuckDBConnection, CancellationToken, Task<object?>> read, CancellationToken cancellationToken)
    {
        /* The rows' number, not the views' (#13953): a merge of files changes no watermark, and one pass can run dozens. */
        var generation = _duckDb.ArchiveRowsGeneration(tableName);
        ArchiveGenerationSampledForTests?.Invoke();
        return await _archiveWatermarks.GetOrReadAsync(
            cacheKey, generation, () => RunArchiveReadAsync(read, cancellationToken), variant, cancellationToken);
    }

    /// <summary>One uncached archive read: a limiter slot, then the read lock, then an open connection. The caller holds no lock (#5377).</summary>
    private async Task<T> RunArchiveReadAsync<T>(
        Func<DuckDB.NET.Data.DuckDBConnection, CancellationToken, Task<T>> read, CancellationToken cancellationToken)
    {
        using var slot = await _archiveReadLimiter.EnterAsync(cancellationToken);
        ArchiveReadStepForTests?.Invoke("limiter");
        using var readLock = _duckDb.AcquireReadLock(cancellationToken);
        ArchiveReadStepForTests?.Invoke("readlock");
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        ArchiveReadStepForTests?.Invoke("read");
        Interlocked.Increment(ref _archiveViewReads);
        return await read(conn, cancellationToken);
    }

    /// <summary>
    /// The archive's maximum of <paramref name="columnName"/> for EVERY server in <c>v_{table}</c>, from ONE grouped read per archive
    /// generation, cached under a key with no server in it (#7256), so each monitored server does not reopen every Parquet file and hold
    /// the limiter slot and read lock. A server with no archived row has no entry and reads as null. Lock order is
    /// <see cref="ReadArchiveAsync"/>'s: the caller holds no lock.
    /// </summary>
    private async Task<Dictionary<int, DateTime>> ReadArchivedMaximumsAsync(
        string tableName, string columnName, CancellationToken cancellationToken)
    {
        var map = await ReadArchiveAsync(
            tableName, $"timemap|{tableName}|{columnName}", 0,
            async (conn, token) =>
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT server_id, MAX({columnName}) FROM v_{tableName} GROUP BY server_id";
                var rows = new Dictionary<int, DateTime>();
                using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    if (!reader.IsDBNull(0) && reader.GetValue(1) is DateTime maximum)
                        rows[Convert.ToInt32(reader.GetValue(0))] = maximum;
                }

                return rows;
            }, cancellationToken);
        return (Dictionary<int, DateTime>)map!;
    }

    /// <summary>The twin of <see cref="ReadArchivedMaximumsAsync"/> for a UTC column beside a local one: each server's
    /// (UTC maximum, declared column maximum), either of which may be null.</summary>
    private async Task<Dictionary<int, (DateTime? Utc, DateTime? Local)>> ReadArchivedFrameMaximumsAsync(
        string tableName, string columnName, string utcColumnName, CancellationToken cancellationToken)
    {
        var map = await ReadArchiveAsync(
            tableName, $"framemap|{tableName}|{columnName}|{utcColumnName}", 0,
            async (conn, token) =>
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT server_id, MAX({utcColumnName}), MAX({columnName}) FROM v_{tableName} GROUP BY server_id";
                var rows = new Dictionary<int, (DateTime? Utc, DateTime? Local)>();
                using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    if (!reader.IsDBNull(0))
                    {
                        rows[Convert.ToInt32(reader.GetValue(0))] = (
                            reader.GetValue(1) is DateTime utc ? utc : null,
                            reader.GetValue(2) is DateTime local ? local : null);
                    }
                }

                return rows;
            }, cancellationToken);
        return (Dictionary<int, (DateTime? Utc, DateTime? Local)>)map!;
    }

    /// <summary>Row shape for the newest-batch read: (batch time, the batch's maximum id), or null when either is NULL.</summary>
    private static object? ReadBatchRow(System.Data.Common.DbDataReader reader) =>
        reader.IsDBNull(0) || reader.IsDBNull(1) ? null : (reader.GetDateTime(0), Convert.ToInt64(reader.GetValue(1)));

    /// <summary>The later of two optional instants, treating null as absent.</summary>
    private static DateTime? GreaterOf(DateTime? a, DateTime? b) =>
        a is null ? b : b is null ? a : (a.Value >= b.Value ? a : b);

    /// <summary>
    /// The stored per-server state for one collector's declared keys (#1962), for state no MAX() over the collected rows can produce.
    /// An empty result on failure is the safe direction: every definition treats absent state as its conservative path
    /// (default_trace_events re-reads the whole rollover set), so a broken read costs time, never events.
    /// Darling twin: <c>DarlingCollectorRunner.GetCollectorStateAsync</c>.
    /// </summary>
    protected async Task<Dictionary<string, string>> GetCollectorStateAsync(
        int serverId, string collectorName, CancellationToken cancellationToken)
    {
        var state = new Dictionary<string, string>(StringComparer.Ordinal);
        /* Taken before the store is read: a value written and forgotten in between is then in both, never in neither. */
        var unsaved = UnsavedStateOf(serverId, collectorName);
        try
        {
            // Read lock (#4343): a plain SELECT, cancelable since this method already carries the token.
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT state_key, state_value FROM collector_state WHERE server_id = $1 AND collector_name = $2";
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collectorName });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(1))
                {
                    state[reader.GetString(0)] = reader.GetString(1);
                }
            }

            foreach (var (key, value) in unsaved)
            {
                state[key] = value;
            }
        }
        catch (Exception ex)
        {
            /* Fail toward "no state" — the definition's conservative path, never a wrong-but-plausible one. */
            _logger?.LogDebug(ex, "Reading collector state for {Collector} failed; using the no-state path", collectorName);
        }
        return state;
    }

    /// <summary>
    /// Upserts what the definition observed this cycle (<see cref="PerformanceMonitor.Collectors.CollectorContext.PendingState"/>) after
    /// the cycle completed, so a cycle that collected zero rows still records it. A write that fails or finds the lock busy keeps the
    /// values in memory (#14023): <see cref="GetCollectorStateAsync"/> returns them and the next save, round or close writes them.
    /// </summary>
    protected async Task SaveCollectorStateAsync(
        int serverId, string collectorName, IReadOnlyDictionary<string, string> state, CancellationToken cancellationToken)
    {
        if (state.Count == 0)
        {
            return;
        }

        var observedUtc = DateTime.UtcNow;
        lock (_unsavedStateGate)
        {
            foreach (var entry in state)
            {
                _unsavedState[(serverId, collectorName, entry.Key)] = new UnsavedState(entry.Value, observedUtc);
            }
        }

        await SaveUnsavedCollectorStateAsync(LocalDataService.WriteLockBudget, cancellationToken);
    }

    /// <summary>A collector's state value the store does not hold yet, and when the collector observed it.</summary>
    private sealed record UnsavedState(string Value, DateTime ObservedUtc);

    private readonly object _unsavedStateGate = new();

    /* #14023: the newest value of each state key until its write commits. */
    private readonly Dictionary<(int ServerId, string Collector, string Key), UnsavedState> _unsavedState = [];

    private List<(string Key, string Value)> UnsavedStateOf(int serverId, string collectorName)
    {
        lock (_unsavedStateGate)
        {
            return _unsavedState
                .Where(e => e.Key.ServerId == serverId && string.Equals(e.Key.Collector, collectorName, StringComparison.Ordinal))
                .Select(e => (e.Key.Key, e.Value.Value))
                .ToList();
        }
    }

    /// <summary>
    /// Writes every state value the store does not hold yet, whichever collector left it (#14023). A budgeted wait asks first and parks last,
    /// so page reads get in while it waits.
    /// Never throws: false means the values are not written and stay for the next call.
    /// </summary>
    internal async Task<bool> SaveUnsavedCollectorStateAsync(TimeSpan lockBudget, CancellationToken cancellationToken)
    {
        lock (_unsavedStateGate)
        {
            if (_unsavedState.Count == 0)
            {
                return true;
            }
        }

        try
        {
            /* Write lock (#4343): INSERT OR REPLACE is an upsert, which can collide with another writer of the same key. */
            using var writeLock = _duckDb.AcquireWriteLock(lockBudget);
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            using var transaction = conn.BeginTransaction();
            var written = await WriteUnsavedStateAsync(conn, transaction, cancellationToken);
            transaction.Commit();
            ForgetSavedState(written);
            return true;
        }
        catch (Exception ex)
        {
            _logger?.LogInformation("Storing collector state failed, the values stay in memory until the next write: {Reason}", ex.Message);
            return false;
        }
    }

    /// <summary>Writes the unsaved values in the caller's transaction and returns them for <see cref="ForgetSavedState"/> after its commit.
    /// The caller holds the write lock.</summary>
    private async Task<List<KeyValuePair<(int ServerId, string Collector, string Key), UnsavedState>>> WriteUnsavedStateAsync(
        DuckDBConnection conn, DuckDBTransaction transaction, CancellationToken cancellationToken)
    {
        List<KeyValuePair<(int ServerId, string Collector, string Key), UnsavedState>> unsaved;
        lock (_unsavedStateGate)
        {
            unsaved = _unsavedState.ToList();
        }

        foreach (var (id, entry) in unsaved)
        {
            using var cmd = conn.CreateCommand();
            cmd.Transaction = transaction;
            cmd.CommandText = @"
INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)";
            cmd.Parameters.Add(new DuckDBParameter { Value = id.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = id.Collector });
            cmd.Parameters.Add(new DuckDBParameter { Value = id.Key });
            cmd.Parameters.Add(new DuckDBParameter { Value = entry.Value });
            cmd.Parameters.Add(new DuckDBParameter { Value = entry.ObservedUtc });
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        return unsaved;
    }

    /// <summary>Drops the values a committed write stored. A newer value of the same key stays.</summary>
    private void ForgetSavedState(List<KeyValuePair<(int ServerId, string Collector, string Key), UnsavedState>> written)
    {
        lock (_unsavedStateGate)
        {
            foreach (var (id, entry) in written)
            {
                if (_unsavedState.TryGetValue(id, out var now) && ReferenceEquals(now, entry))
                {
                    _unsavedState.Remove(id);
                }
            }
        }
    }

    /// <summary>Deterministic hash code for a string, via the shared <see cref="PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode"/> so every SKU derives the same server id.</summary>
    internal static int GetDeterministicHashCode(string value) =>
        PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(value);

    /* IsCollectorSupported was deleted in the gate-surface collapse: every target gate it re-encoded
       (query_stats/query_store version, server_config/trace_flags on Azure SQL DB, and the
       running_jobs/job_history/agent_status Azure/RDS/msdb gates) now lives ONLY in each definition's
       shared AppliesTo override. RunCollectorAsync consults CollectorCatalog.AppliesTo(name, target)
       pre-dispatch for the clean SKIPPED log; Darling's runner calls the same AppliesTo. One gate
       surface, compiler-shared — no second layer to drift. */
}
