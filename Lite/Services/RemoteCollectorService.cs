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
/// Thrown when an Extended Events session required by a collector cannot
/// be created or started. Raised before the collect query runs so a missing
/// session can never be masked by a zero-row "successful" read (issue #1086).
/// The blocked process, deadlock and long-query ring-buffer READS raise it too, through
/// <see cref="ForFailedRead"/>, when the server refuses the read or cannot find
/// the session (#4731): the same zero-row "success", reached from the other side.
/// </summary>
public class XeSessionEnsureException : Exception
{
    public string SessionKind { get; }

    /// <summary>
    /// True when the always-on deadlock or blocked-process ensure that raised this had already failed, and logged its lines at
    /// their full levels, on an earlier cycle of that session on that server, with no success since (#4964). The ensure sets it
    /// from the state it keeps, so <c>RunCollectorAsync</c> logs its own line for the failure at Debug instead of Warning or
    /// Error. The type, the message and the inner error are the same either way, so the run is classified and recorded the
    /// same. False for every other raise: the first failing cycle, the reads (<see cref="ForFailedRead"/>) and the
    /// long-query trace. The trace's kept failure can be any type, so its repeat travels on the run's own telemetry
    /// (<see cref="RunTelemetry.TraceFaultRepeatsAtDebug"/>) rather than on this exception.
    /// </summary>
    public bool RepeatsAtDebug { get; internal set; }

    public XeSessionEnsureException(string sessionKind, SqlException inner)
        : this(sessionKind, inner, $"Failed to ensure {sessionKind} XE session: {PerformanceMonitor.Collectors.AlwaysOnXeSessions.DescribeFailure(inner)}")
    {
    }

    private XeSessionEnsureException(string sessionKind, SqlException inner, string message)
        : base(message, inner)
    {
        SessionKind = sessionKind;
    }

    /// <summary>
    /// The same failure met on the ring-buffer READ instead of the ensure (#4731): the session exists or was
    /// ensured, but the server refused this principal's read of it or could not find it. The type and the inner
    /// error are what <c>RunCollectorAsync</c> classifies on (PERMISSIONS or ERROR, with the XE session flagged
    /// unavailable), so this is the one the read arms raise; only the message differs, so a reader of the
    /// collection log is told the READ failed and not the ensure.
    /// </summary>
    public static XeSessionEnsureException ForFailedRead(string sessionKind, SqlException inner)
        => new(sessionKind, inner, $"Failed to read {sessionKind} XE session: {inner.Message}");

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

    /// <summary>
    /// Test seam (#5377): called with <c>"limiter"</c> once an archive read holds its slot, <c>"readlock"</c>
    /// once it also holds the database read lock, and <c>"read"</c> as its SQL is about to run. A test records
    /// the order to pin limiter-then-read-lock without reading source. Production leaves it null.
    /// </summary>
    internal Action<string>? ArchiveReadStepForTests { get; set; }

    /// <summary>
    /// Test seam (#5377, review F3): called right after an archive read samples the archive generation, on a
    /// cache hit as well as a miss and before the cache is consulted. A test runs the archive-and-reset here to
    /// pin that every caller's live read came BEFORE this point (see <see cref="ReadArchiveViewAsync"/>).
    /// Production leaves it null.
    /// </summary>
    internal Action? ArchiveGenerationSampledForTests { get; set; }

    private int _archiveViewReads;

    /// <summary>Test seam (#5377): how many archive-view reads have run (cache misses that reached DuckDB).</summary>
    internal int ArchiveViewReadsForTests => Volatile.Read(ref _archiveViewReads);

    private readonly ServerManager _serverManager;
    private readonly ScheduleManager _scheduleManager;
    private readonly ILogger<RemoteCollectorService>? _logger;
    private readonly InstallIdStore? _installIdStore;

    /// <summary>
    /// This install's id (#4961), or null when the service was built without a store, or its store cannot give one right now
    /// (its file exists and cannot be read, or a new id cannot be saved: <see cref="InstallIdFailure"/> says which). Resolved
    /// from the store on first use rather than at construction, so the first sweeps that need it, running in parallel, share
    /// one resolve. A cycle with no id creates, starts and drops no session; the store goes back to the disk on a later cycle.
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
    /// Limits how many SQL connections are <em>opened</em> at once, smoothing the login storm when many
    /// servers are polled together. A slot is held for one connect attempt - from the top of the attempt,
    /// through any sign-in token it acquires, until OpenAsync returns or fails - and is released then, not
    /// when the connection is later disposed. It is never held across the backoff RetryHelper waits out
    /// between attempts (#4722), so a server that is down cannot sit on a slot while it waits to be
    /// retried. It does not cap the number of open connections.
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
    /// What one collector run has to hand its own collection_log row: the #1180 fetch/store split each
    /// collector method sets, and the #1837 note a run that SUCCEEDED but collected nothing leaves behind
    /// (an enumeration that yielded 0 items, items whose enumeration probe failed). Read by
    /// <see cref="RunCollectorAsync"/> once the collector completes.
    /// </summary>
    internal sealed class RunTelemetry
    {
        public long SqlMs { get; set; }
        public long StorageMs { get; set; }

        /// <summary>
        /// The note the RUNNER authored — an enumeration that yielded 0 items, items whose enumeration
        /// probe failed, a whole-cycle budget abandonment. One half of what the collection_log row
        /// receives; <see cref="Note"/> is the whole of it. Named <c>HostNote</c> rather than <c>Note</c>
        /// so the compiler pointed at every site that used to assume the two were the same thing.
        /// </summary>
        public string? HostNote { get; set; }

        /// <summary>#6254: this run's <c>collection_log.read_source</c> (where Query Store was read); null when the server has no replica set.</summary>
        public string? ReadSource { get; set; }

        /// <summary>
        /// The labelled counts the DEFINITION measured on the target this cycle (#3161), copied off
        /// <see cref="CollectorContext.Measurements"/> when the run reaches its storage phase. Empty for
        /// every collector that measures nothing, and for a run that never got that far.
        /// </summary>
        public List<CollectorMeasurement> Measurements { get; } = new();

        /// <summary>
        /// What this run puts in <c>collection_log.error_message</c>: <see cref="HostNote"/> then
        /// <see cref="Measurements"/>, through the same shared
        /// <see cref="CollectorMeasurementNote.Compose"/> that Darling's <c>CollectorRunResult.Note</c>
        /// computes through — so the two SKUs cannot come to disagree about what a run note contains.
        ///
        /// <para><b>Computed rather than settable, and that is the parity guarantee.</b> There is no
        /// spelling of "the host note alone" for the read site to reach for, so a definition-supplied
        /// count cannot be dropped by a host that simply never learned about it. A shared seam wired into
        /// one runner reads as a permanently-empty value in the other SKU and nothing fails to build,
        /// which is the failure mode CONTRIBUTING's two-store parity rules name. Making this read-only is
        /// also what made the compiler enumerate the six sites that used to assign it.</para>
        /// </summary>
        public string? Note => CollectorMeasurementNote.Compose(HostNote, Measurements);

        /// <summary>Clears both halves for a new run. Called at the top of every collector.</summary>
        public void ResetNote()
        {
            HostNote = null;
            ReadSource = null;
            Measurements.Clear();
        }

        /// <summary>
        /// True only for a cycle the #2673 whole-server wall-clock budget gave up on. Its own field rather
        /// than an inference from <see cref="Note"/>'s text, so the collection_log status never depends on
        /// wording that exists to be reworded. Darling's twin is CollectorRunResult.Abandoned — parity is
        /// the point, since both hosts previously recorded this as SUCCESS.
        /// </summary>
        public bool Abandoned { get; set; }

        /// <summary>
        /// True when this run's collector rethrew a long-query trace failure that an earlier run on this server had already
        /// logged at its full level, with the trace not created since (#4964). <c>RunCollectorAsync</c> then logs its own
        /// lines for the failure at Debug instead of Warning or Error, whatever the failure's type. The long-query read sets
        /// it before it rethrows, from state kept per server beside the create's own; every run resets it. It changes
        /// nothing about how the run is classified or recorded.
        /// </summary>
        public bool TraceFaultRepeatsAtDebug { get; set; }

        /// <summary>The per-database rollup for a run that fanned out, null for one that did not (#2472).
        /// Lives beside the fetch/store split for the same reason it does: both are things one run has to
        /// hand its own collection_log row, and both are meaningless once the next run resets the slot.</summary>
        public FanoutCost? Fanout { get; set; }
    }

    /// <summary>
    /// Per-run telemetry keyed by SERVER, because a collection cycle runs the servers in PARALLEL (one
    /// task each, see RunCollectionCycleAsync) while the collectors within one server run sequentially.
    /// As plain instance fields these three were shared across those parallel tasks: server B's reset at
    /// the top of its run could blank server A's timings between A's write and A's collection_log read,
    /// and once #1837 gave every enumeration run a note, A's "enumeration yielded 0 items" could land on
    /// B's row for a collector that does not even enumerate. Keying by server is sufficient only while two
    /// collectors on one server never overlap. The scheduled sweep, the run a newly opened server tab starts and
    /// the tab's on-load re-collection are separate entry points, and the reset gate lets collections run together,
    /// so they are serialized per server by <see cref="AcquireServerRunAsync"/> (#7215): each holds it around its
    /// whole collector loop. A collector that runs another one inside itself (the blocked process ensure's
    /// server_config capture) does so under its caller's hold and does not take it again.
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
    /// Per-server timestamp of the last master-enumeration failure that looked like a permission
    /// problem, so database-scoped collectors fall back to the connection's own catalog instead of
    /// re-probing master every cycle. Used on Azure SQL DB where per-database logins may not have
    /// master access (e.g. Microsoft Dynamics 365 FO). See issue #857.
    ///
    /// This is a throttle, NOT a permanent verdict. It expires after <see cref="AzureMasterRecheckInterval"/>,
    /// and is dropped outright when a server returns from an outage. Both escape hatches exist because
    /// the original version latched until the process restarted: a login's rights can be granted after
    /// the fact, and — the reason this changed — a momentary failure must never be able to wedge
    /// database-scoped collection for the life of the app. See issue #1506.
    /// </summary>
    private readonly Dictionary<int, DateTime> _azureMasterInaccessibleSince = new();
    private readonly object _azureMasterLock = new();

    /// <summary>
    /// How long a master-inaccessible verdict stands before master is probed again. Short enough that
    /// a misjudged failure costs minutes of database-scoped collection rather than the whole session;
    /// long enough that a login which genuinely cannot see master (#857) retries only 4x/hour.
    /// </summary>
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

    /// <summary>
    /// Clears collector health entries for a server that has been removed.
    /// Prevents stale error counts from showing in the status bar. The server's blocked process threshold refusal goes with
    /// it (#9743), so a server removed and added again is asked again.
    /// </summary>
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
    /// #6186: true while a collector the server has refused with the same answer run after run, or whose statement has timed out
    /// run after run (#8891), is waiting out its backoff, so the sweep skips it without a run or a log row. False after the
    /// wait, and after a run that ends some other way.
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
    /// True while Lite's local database is down after a fatal error: reopening, or failed for good. Collector runs,
    /// the Query Store backfill and the collection loop's housekeeping skip meanwhile. A run on a database that a
    /// fatal error invalidated reads from its server and then cannot store anything, and its connection would keep
    /// the invalidated database alive and make the reopen fail (<see cref="DuckDbInitializer.ReportFailure"/>).
    /// Logs one line when the state changes, not one per skipped run.
    ///
    /// <para>The health read, the compare and the line are one step under a lock. Otherwise a caller that read the
    /// state before a change and compared after it would log the change backwards ("paused" after "resumes"), and the
    /// next caller would log "resumes" a second time.</para>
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
            await ReconcileLongQueryCompletionsXeSessionAsync(server, cancellationToken);

            /* #4938: the last runs and the server's clock are read once before the first due check, so a restart does not
               make a daily collector due and a run time reads the server's clock. */
            await EnsureRunTimeReadyAsync(server, cancellationToken);

            var dueCollectors = _scheduleManager.GetDueCollectorsForServer(server.Id, cycleStartUtc, turnStartUtc);
            foreach (var collector in dueCollectors)
            {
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

        await RunPostCollectionCheckpointAsync(LocalDataService.WriteLockBudget, cancellationToken);
    }

    /// <summary>
    /// #11264: a post-collection CHECKPOINT that holds the checkpoint lock for at least this long writes one log line with the hold and the
    /// lock wait, so a field log says how long a store writer could have waited behind it. A shorter hold writes nothing.
    /// </summary>
    internal static readonly TimeSpan CheckpointHoldLogThreshold = TimeSpan.FromMilliseconds(250);

    /// <summary>Test seam (#11264): the clock the CHECKPOINT's lock wait and hold are timed on. Production leaves the system clock.</summary>
    internal TimeProvider CheckpointClockForTests { get; set; } = TimeProvider.System;

    /// <summary>
    /// Test seam (#11264): runs inside the CHECKPOINT's hold, with the lock taken and before the statement runs. It blocks the calling
    /// thread rather than awaiting: the lock is thread-affine, so a gate here must not resume on another thread. Null in the shipped app.
    /// </summary>
    internal Action? InsideCheckpointHoldForTests { get; set; }

    /// <summary>
    /// #11264: how long the post-collection CHECKPOINT waits, with the checkpoint lock released, before it retries once after DuckDB refused
    /// it because a store writer at the read level was open. Test seam: a test shortens it. The shipped app leaves 1 second.
    /// </summary>
    internal TimeSpan CheckpointOverlapRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    private int _consecutiveSkippedCheckpoints;

    /// <summary>
    /// #11264: post-collection CHECKPOINTs skipped in a row because a read-level row writer was open on both tries. Reset when a CHECKPOINT
    /// runs. A run of skips lets the write-ahead log grow toward DuckDB's own automatic checkpoint, so the Info line carries this count.
    /// </summary>
    internal int ConsecutiveSkippedCheckpoints => Volatile.Read(ref _consecutiveSkippedCheckpoints);

    /// <summary>
    /// #11264: whether <paramref name="ex"/> is DuckDB refusing a plain CHECKPOINT because another connection holds an open write
    /// transaction. The text comes from the engine's transaction manager: "TransactionContext Error: Cannot CHECKPOINT: there are other
    /// write transactions active. Try using FORCE CHECKPOINT to wait until all active transactions are finished" (DuckDB.NET 1.5.5). The
    /// engine gives no error code for it, so the stable part of the message is matched, on the driver's own exception type only. A change of wording in a DuckDB upgrade turns this into
    /// the skipped-at-Debug handling of any other failure, and the test of this class fails first.
    /// </summary>
    internal static bool IsOtherWriteTransactionsActive(Exception ex) =>
        ex is DuckDBException
        && ex.Message.Contains("other write transactions active", StringComparison.OrdinalIgnoreCase);

    /// <summary>One hold of the checkpoint lock: take it within <paramref name="lockBudget"/>, run CHECKPOINT, release it.</summary>
    private async Task<(TimeSpan LockWait, TimeSpan Hold)> CheckpointOnceAsync(TimeSpan lockBudget, CancellationToken cancellationToken)
    {
        var clock = CheckpointClockForTests;
        var waitStarted = clock.GetTimestamp();
        using var checkpointLock = _duckDb.AcquireCheckpointLock(lockBudget);
        var acquired = clock.GetTimestamp();
        var lockWait = clock.GetElapsedTime(waitStarted, acquired);
        InsideCheckpointHoldForTests?.Invoke();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "CHECKPOINT";
        await cmd.ExecuteNonQueryAsync(cancellationToken);
        return (lockWait, clock.GetElapsedTime(acquired, clock.GetTimestamp()));
    }

    /// <summary>
    /// Runs CHECKPOINT after a collection round, once all collector connections are closed. It holds the store's checkpoint lock
    /// (<see cref="DuckDbInitializer.AcquireCheckpointLock"/>), which keeps every store-lock writer out for the statement and lets UI reads
    /// run beside it (#11264). A few writers run at the read level and can still be open: a plain DuckDB CHECKPOINT then fails with "other
    /// write transactions active". That failure releases the lock, waits <see cref="CheckpointOverlapRetryDelay"/> and retries once within
    /// what is left of the budget. A second failure of the same kind skips this round's CHECKPOINT and logs it at Info with the running
    /// count of skips, and the next round retries.
    ///
    /// <para>#5371: the wait for that lock is bounded by <paramref name="writeLockBudget"/> (the same budget every
    /// other store write uses). The process-wide lock is a <see cref="System.Threading.ReaderWriterLockSlim"/>, and a
    /// waiting writer makes every NEW reader wait, so an unbounded wait behind one slow writer parked every UI read and
    /// the next collector behind it. On a timeout this round's CHECKPOINT is skipped and the next round retries.</para>
    /// </summary>
    /// <returns>True when CHECKPOINT ran; false when it was skipped (lock budget spent, or a read-level writer open twice) or failed.</returns>
    internal async Task<bool> RunPostCollectionCheckpointAsync(TimeSpan writeLockBudget, CancellationToken cancellationToken)
    {
        try
        {
            var budgetStarted = Stopwatch.GetTimestamp();
            TimeSpan lockWait;
            TimeSpan hold;
            try
            {
                (lockWait, hold) = await CheckpointOnceAsync(writeLockBudget, cancellationToken);
            }
            catch (Exception ex) when (IsOtherWriteTransactionsActive(ex))
            {
                /* The lock was released on the way out of CheckpointOnceAsync, so the writer that was open can finish and so can any
                   store write queued behind the first hold. */
                await Task.Delay(CheckpointOverlapRetryDelay, cancellationToken);
                var left = writeLockBudget - Stopwatch.GetElapsedTime(budgetStarted);
                if (left < TimeSpan.Zero)
                {
                    left = TimeSpan.Zero;
                }

                try
                {
                    (lockWait, hold) = await CheckpointOnceAsync(left, cancellationToken);
                }
                catch (Exception retryEx) when (IsOtherWriteTransactionsActive(retryEx))
                {
                    var skipped = Interlocked.Increment(ref _consecutiveSkippedCheckpoints);
                    AppLogger.Info("Collector", $"Post-collection CHECKPOINT skipped: another write transaction stayed open on the store across a retry {CheckpointOverlapRetryDelay.TotalSeconds:0.###}s later ({skipped} skipped in a row). The next round retries");
                    return false;
                }
            }

            Interlocked.Exchange(ref _consecutiveSkippedCheckpoints, 0);

            if (hold >= CheckpointHoldLogThreshold)
            {
                AppLogger.Info("Collector", $"Post-collection CHECKPOINT held the database checkpoint lock for {hold.TotalMilliseconds:0} ms after waiting {lockWait.TotalMilliseconds:0} ms for it. Store writers wait for the hold, reads do not");
            }

            /* #12042: a CHECKPOINT that cut the file short (#12041) returns as if it worked. The file's length is checked against what DuckDB reports,
               outside the lock hold above, and a short file stops collection (DuckDbInitializer.CheckStoreLengthAfterCheckpoint). */
            _duckDb.CheckStoreLengthAfterCheckpoint();

            return true;
        }
        catch (TimeoutException)
        {
            AppLogger.Debug("Collector", $"Post-collection checkpoint skipped: the database lock was not free within {writeLockBudget.TotalSeconds:0.###}s (a store write is in flight); the next round retries");
            return false;
        }
        catch (Exception ex)
        {
            AppLogger.Debug("Collector", $"Post-collection checkpoint failed (non-critical): {ex.Message}");
            return false;
        }
    }

    /// <summary>
    /// Runs the collectors a newly opened server tab needs, immediately, for initial data population: every enabled
    /// on-load and sub-daily collector, and a collector that runs once a day or less often only when it is due (#4938).
    /// A collector with a run time is left to its time, so opening a tab does not run it; an on-load collector with a
    /// run time still runs, because the run time moves only its daily re-run, not its connect capture. See
    /// <see cref="ScheduleManager.GetCollectorsForTabOpen"/>.
    /// </summary>
    public async Task RunAllCollectorsForServerAsync(ServerConnection server, CancellationToken cancellationToken = default)
    {
        /* THE path from #2594. MainWindow.ConnectToServer calls this on a bare Task.Run when a server tab is
           opened, so unlike the scheduled sweep it was sequenced against nothing at all - and it runs EVERY
           collector for the server, which is how a 55-second index_object_stats came to straddle a reset. */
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
        await ReconcileLongQueryCompletionsXeSessionAsync(server, cancellationToken);

        foreach (var schedule in enabledSchedules)
        {
            try
            {
                await RunCollectorAsync(server, schedule.Name, cancellationToken);
            }
            catch (Exception ex)
            {
                AppLogger.Error("Collector", $"Initial collector '{schedule.Name}' failed for server '{server.DisplayName}'", ex);
            }
        }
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
                "ag_replica_states" => await CollectAgReplicaStatesAsync(server, cancellationToken),
                "ag_database_replica_states" => await CollectAgDatabaseReplicaStatesAsync(server, cancellationToken),
                "plan_correction" => await CollectPlanCorrectionAsync(server, cancellationToken),
                "pvs_stats" => await CollectPvsStatsAsync(server, cancellationToken),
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
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            status = "CANCELLED";
            errorMessage = "Collection cancelled";
            AppLogger.Debug("Collector", $"Collector '{collectorName}' cancelled for server '{server.DisplayName}'");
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

        // Track collector health
        RecordCollectorResult(GetServerId(server), collectorName, status, errorMessage, xeSessionUnavailable, timedOut);
        if (timedOut
            && status == "ERROR"
            && GetRefusedBackoff(GetServerId(server)).Streak(collectorName) is var timeoutStreak
            && timeoutStreak == RefusedCollectorBackoff.FreeRefusals + 1)
        {
            AppLogger.Info("Collector", $"  [{server.DisplayName}] {collectorName} timed out {timeoutStreak} times in a row: it is tried less often (up to every {RefusedCollectorBackoff.MaxDelay}) until a run ends some other way (#8891)");
        }

        /* #4938: a run that did not succeed still wrote a collection_log row below, and the start-up read counts that
           row as the last run whatever its status. For a daily-or-longer collector, with or without a run time, the
           session counts it too, so a failing collector runs once and waits for its next period instead of running on
           every sweep. A collector with a shorter interval keeps trying on the next sweep. A success was recorded
           above, right after its collection. An early return that wrote no row never reaches here, so it stays due. */
        if (status != "SUCCESS")
        {
            _scheduleManager.MarkCollectorAttemptForServer(server.Id, collectorName, scheduledAtUtc ?? startTime);
        }

        // Log the collection attempt
        await LogCollectionAsync(GetServerId(server), server.DisplayName, collectorName, startTime, status, errorMessage, rowsCollected, telemetry.SqlMs, telemetry.StorageMs, telemetry.Fanout, telemetry.ReadSource);
    }

    /// <summary>
    /// A failed run's Error line, or its Debug line when the run replayed a long-query trace failure that an earlier run
    /// already logged at its full level (<see cref="RunTelemetry.TraceFaultRepeatsAtDebug"/>, #4964). The exception is
    /// logged with the Error line only.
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
    /// #5643: records that the collection loop skipped slots, one <c>collection_log</c> row per enabled server, through
    /// the same writer every collector row uses. The row is not a collector run: <c>collector_name</c> is
    /// <see cref="CollectionCycleSkip.CollectorName"/>, <c>status</c> is <see cref="CollectionCycleSkip.Status"/>,
    /// <c>fanout_item_count</c> carries the slots skipped and <c>slowest_item</c> the slowest step. Both timing splits are
    /// NULL and no rows were collected. A failed write is the writer's own logged failure, and nothing here throws but a
    /// stop: a cycle that is already late must not be stopped by the record of it.
    /// </summary>
    /// <param name="cycleStampUtc">The late cycle's own start: the stamp the wait returned, when the loop noticed the gap. The row is stamped there, not at the previous cycle, so a gap of any length stays inside the 24-hour surfaces for 24 hours after it ends. The message carries the gap's other end.</param>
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
    /// Names a server the sweep skips, with the reason (#9769), at Info: the "N offline, skipped" count says how many servers were
    /// left out and not which or why. Said once per state change, so a server that stays down for the same reason adds no line per
    /// cycle: the same reason is not repeated, a different one is announced, and <see cref="NoteServerOnline"/> clears the memory so a
    /// later outage is announced again. The reason is the one the sidebar shows (the connection error, or the host confirmation rule).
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
    /// Handles a server coming back after an outage by dropping the master-inaccessible verdict.
    ///
    /// An outage and a permission problem are not distinguishable from the error number alone —
    /// Azure SQL DB reports a firewall rejection (40615) and a login failure (18456) the same way
    /// whether the cause is "this login may not read master" or "you cannot reach this server right
    /// now". So a verdict formed during an outage is untrustworthy by construction, and the moment
    /// the server answers again is the moment to throw it away and re-probe. Without this, a login
    /// that CAN read master gets permanently misfiled as one that cannot, and database-scoped
    /// collection stays broken until the app restarts (issue #1506).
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
    /// The databases one Azure SQL DB registration's per-database sweep covers.
    ///
    /// <para><b>A registration that names a database sweeps that database, and nothing else</b> (#2220) —
    /// the common case, since <c>server_id</c> hashes <c>host[:database][:RO]</c> and registering each
    /// database separately is how you get separate identities. That path returns immediately and never
    /// touches <c>master</c>. It also covers #857's own case better than #857 did: a login with access to one
    /// user database but not to master has a named database, so it no longer probes master, fails, and falls
    /// back — it simply never probes.</para>
    ///
    /// <para>Only a registration naming NO database — or naming <c>master</c>, where a catalog-less Azure
    /// connection lands — is a registration of the logical SERVER, and only that one enumerates.
    /// HAS_DBACCESS() returns false for user databases from master on Azure SQL DB, so that filter is
    /// skipped and inaccessible databases are handled by callers via try/catch. The re-probe throttle is
    /// deliberately NOT consulted on that path; see the comment at the call site.</para>
    ///
    /// <para>It read master unconditionally before #2220, sweeping every online database on the logical
    /// server into whichever registration ran the sweep — N registrations of N databases meant N² collection
    /// with every registration's history contaminated by its siblings'.</para>
    /// </summary>
    protected Task<List<string>> GetAzureDatabaseListAsync(ServerConnection server, CancellationToken cancellationToken) =>
        GetAzureDatabaseListAsync(server, applyExclusions: true, cancellationToken);

    /// <summary>
    /// <see cref="GetAzureDatabaseListAsync(ServerConnection, CancellationToken)"/>, with a choice about the server's
    /// excluded databases. The long-query trace's drop passes <paramref name="applyExclusions"/> false: a session
    /// created before a database was excluded must still be dropped there.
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
    /// The enumeration query behind <see cref="GetAzureDatabaseListAsync(ServerConnection, bool, CancellationToken)"/>, with its
    /// parameters. The server's excluded databases are in it only when <paramref name="applyExclusions"/> is true, so a drop that
    /// passes false lists the databases the registration excludes too. Built fresh on each call: a SqlParameter cannot be added
    /// to a second SqlCommand, so the retry builds its own. Its own member so a test reads the query, not a stand-in for the list.
    /// </summary>
    internal static (string Sql, List<SqlParameter> Parameters) BuildAzureDatabaseListQuery(ServerConnection server, bool applyExclusions)
    {
        var (exclusionClause, exclusionParams) = BuildDatabaseExclusionFilter(applyExclusions ? server.ExcludedDatabases : null, "name");
        return (
            $"SELECT /* PerformanceMonitorLite */ name FROM sys.databases WHERE state_desc = N'ONLINE' AND database_id > 0 {exclusionClause} ORDER BY name;",
            exclusionParams);
    }

    /// <summary>
    /// True while a recent master-inaccessible verdict still stands. The verdict expires so that a
    /// server whose access was restored (or whose login was granted master rights) recovers on its
    /// own, instead of collecting from a degraded database list until the app is restarted (#1506).
    /// </summary>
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

    /// <summary>
    /// Records a master-inaccessible verdict, stamped now. Used by the production catch path, and by
    /// tests to reach the expiry and reconnect logic without a live Azure SQL DB connection —
    /// deliberately the same method, so the tests exercise what actually ships.
    /// </summary>
    internal void MarkMasterInaccessible(int serverId, DateTime? deniedAtUtc = null)
    {
        lock (_azureMasterLock)
        {
            _azureMasterInaccessibleSince[serverId] = deniedAtUtc ?? DateTime.UtcNow;
        }
    }

    /// <summary>
    /// The database list to use when master cannot be enumerated: the connection's own catalog.
    ///
    /// When there isn't one, database-scoped collectors have nowhere to read from. That used to be a
    /// warning and an empty list, which made every one of them report SUCCESS with zero rows — the
    /// collection status bar kept saying "Running" while nothing at all was being collected. Throwing
    /// puts the failure in collection_log where it is visible and actionable (#1506).
    ///
    /// The message deliberately avoids the phrase RunCollectorAsync's MFA filter matches, so this
    /// lands in the general handler and is recorded as an ERROR rather than a silent SKIPPED.
    /// </summary>
    /// <param name="quiet">
    /// Set on the throttled path, which runs for every database-scoped collector on every cycle. The
    /// interesting event is forming the verdict, not re-reading it — logging both would put four lines
    /// a minute in the log of a #857 user whose setup is working exactly as intended.
    /// </param>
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
    /// Builds a SQL fragment and matching SqlParameters for excluding the supplied database names.
    /// When the list is empty, returns ("", []) so callers can splice without effect.
    /// Each name is parameterized — works on every supported SQL Server version (no STRING_SPLIT/OPENJSON
    /// compatibility-level dependency).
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
    /// Builds a SQL fragment with database names interpolated as literal N'...' values.
    /// Use this for dynamic SQL paths where parameter binding is awkward (e.g. inside
    /// a string passed to sp_executesql). Names come from user-picked checklists of
    /// existing databases, so literal interpolation with single-quote escaping is safe.
    /// When forNestedDynamicSql=true, doubles the escape for use inside an outer T-SQL
    /// string that itself becomes a dynamic-SQL @sql variable.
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
    /// Whether master enumeration failed in a way that means database-scoped collectors should fall back
    /// to the connection's own catalog (#857). Deliberately broader than "this login cannot read master":
    /// a 40615 firewall rejection at the logical server says nothing about the login's rights, but the
    /// fallback still works, because Azure evaluates DATABASE-level firewall rules first and a user
    /// database can be reachable while master is not (#1631). The list — and the reason a reachability
    /// error must never be read as a rights verdict (#1506) — is owned by
    /// <see cref="SqlErrorClassification"/>, shared with Darling so the two cannot drift.
    /// </summary>
    internal static bool ShouldFallBackToSingleDatabaseError(int errorNumber) =>
        SqlErrorClassification.ShouldFallBackToSingleDatabase(errorNumber);

    /// <summary>
    /// The connection string for one database on an Azure SQL DB logical server: the registration's own, so a registration
    /// with read-only intent opens a read-only connection. <paramref name="withoutReadOnlyIntent"/> forces the intent off:
    /// the long-query trace creates its session's definition over such a connection, because a session cannot be created on
    /// a read-only replica (#4961). The one place the string is built, so a test that reads it sees what is opened.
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
    /// Opens a SQL connection to a specific database on an Azure SQL DB logical server.
    ///
    /// Deliberately NOT retried. This runs once per database per database-scoped collector, and the
    /// caller already skips a database it cannot open. Backing off here would stall the whole cycle
    /// behind a single unavailable database — an auto-paused serverless database answers 40613, which
    /// is transient, so a retry would wait out the backoff on every paused database, every collector,
    /// every minute. The next cycle is the retry, and it costs one minute of that database's data
    /// rather than delaying every other server's.
    /// </summary>
    protected async Task<SqlConnection> OpenAzureDatabaseConnectionAsync(ServerConnection server, string databaseName, CancellationToken cancellationToken, bool withoutReadOnlyIntent = false)
    {
        var connStr = AzureDatabaseConnectionString(server, databaseName, withoutReadOnlyIntent);
        var builder = new SqlConnectionStringBuilder(connStr);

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
                await conn.OpenAsync(openCancellation?.Token ?? cancellationToken);
                return conn;
            }
            catch (Exception ex)
            {
                conn.Dispose();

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

    /// <summary>
    /// The registration's own connection string. It is resolved here, in the file whose opens handle a device-code sign-in, so a
    /// partial that needs the string beside a connection it does not open reads it through here instead of resolving it again
    /// (#4961). The long-query trace's test seam is one.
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
    /// Whether an interactive open that failed failed because the user declined the sign-in. Both opens that can raise a prompt,
    /// <see cref="CreateConnectionAsync"/> and <see cref="OpenAzureDatabaseConnectionAsync"/>, ask it here, so what counts as a
    /// decline cannot differ between them (#4961).
    ///
    /// Two detections, because the two interactive modes fail differently. Entra MFA reports cancellation in the exception
    /// MESSAGE, which is all the broker gives. Device code reports it as the cancellation of the prompt's own token - and the
    /// collector's own token is linked into the same source the open waits on, so the token the open threw on cannot say which
    /// side fired. A shutdown is not a decline: flagging one would leave the server skipped for the rest of the session over an
    /// app restart nobody chose.
    /// </summary>
    private static bool UserDeclinedSignIn(Exception ex, EntraDeviceCodeAttempt? deviceCode, CancellationToken cancellationToken)
    {
        return MfaAuthenticationHelper.IsMfaCancelledException(ex) ||
            (deviceCode is not null
                && deviceCode.Token.IsCancellationRequested
                && !cancellationToken.IsCancellationRequested);
    }

    /// <summary>
    /// Runs one connect operation under <see cref="RetryHelper"/>, holding <paramref name="throttle"/> for
    /// each attempt and for nothing else: a slot is taken at the top of every attempt and given back in a
    /// <c>finally</c> when that attempt returns or fails, so the backoff <see cref="RetryHelper"/> waits out
    /// between attempts never holds one (#4722). A wait for a slot that is cancelled hands nothing back,
    /// because the slot was never held. Split out of <see cref="CreateConnectionAsync"/> so the throttle can
    /// be exercised against a semaphore of a test's own, without a server.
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

    /// <summary>
    /// Gets the server name used for DuckDB storage and hashing — forwards to the shared
    /// <see cref="PerformanceMonitor.Common.ServerIdHelper.BuildStorageName"/> (database-name and
    /// :RO suffixing live there) so every SKU derives the same server_id for the same server.
    /// </summary>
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
    /// Gets the most recent value of a timestamp column from DuckDB for incremental collection.
    /// Returns null on first run or if the query fails (caller uses a fallback window).
    ///
    /// <para><b>This read is deliberately UNBOUNDED, unlike its per-database twin
    /// <see cref="GetLastCollectedTimeForDatabaseAsync"/> and unlike Darling's server-scoped
    /// equivalent.</b> That asymmetry looks like the oversight #2344 left on the Postgres side and
    /// #2795 later fixed there, and it was filed as such (#2800). It is not: measured on DuckDB, the
    /// bound does not pay here and in the common single-server shape it actively costs.</para>
    ///
    /// <para>Measured on DuckDB 1.5.5 (the version Lite ships) against this table's SHIPPED generated
    /// DDL, 50M rows / 4.7 GB — far past any realistic Lite store — with the connection already open so
    /// the figure is query cost, not connect cost:</para>
    ///
    /// <list type="bullet">
    /// <item><b>One monitored server</b> (the common Lite deployment, where <c>server_id</c> selects
    /// everything): unbounded <b>0.34 ms</b>, bounded <b>0.56 ms</b>. The bound is a 65% LOSS — DuckDB
    /// answers the unfiltered <c>MAX</c> from column zonemap metadata, and adding a
    /// <c>collection_time</c> predicate forces real evaluation instead.</item>
    /// <item><b>Five monitored servers</b>: unbounded 8.26 ms, bounded 0.84 ms — a real 9.8x, but it
    /// saves ~7 ms once per five-minute query_store cycle.</item>
    /// </list>
    ///
    /// <para>The per-database twin's bound IS earned and stays: 8.40 ms to 0.79 ms with one server and
    /// 10.42 ms to 0.93 ms with five — roughly 10x in BOTH shapes, because <c>database_name</c> is not
    /// in <c>idx_query_store_time(server_id, collection_time)</c>, so that <c>MAX</c> genuinely scans
    /// and genuinely prunes. The two reads have different cost structures in a columnar engine; in
    /// Postgres both scanned every chunk, which is why the shapes match there and diverge here.</para>
    ///
    /// <para><b>And the failure #2795 actually fixed cannot occur here.</b> Its mechanism was Npgsql's
    /// undocumented 30 s default <c>CommandTimeout</c> cancelling a 40-50 s read, the cancellation being
    /// swallowed, and the resulting null reading as a first run — silently downgrading the collector to
    /// its fallback window. <c>DuckDBCommand.CommandTimeout</c> defaults to <b>0</b>, meaning no limit,
    /// so there is no ceiling to exceed and nothing to cancel. Confirm that default still holds before
    /// concluding from this comment; it is what the whole argument rests on.</para>
    /// </summary>
    /// <remarks>
    /// The live SQL runs every cycle, exactly as above. The archive's maximum (the same statement on
    /// <c>v_{table}</c>, cached per archive generation) joins it and the GREATER of the two is returned, null
    /// counting as absent: a hole fill or a late row can leave the live maximum non-NULL but older than what the
    /// archive-and-reset moved into Parquet. See <see cref="ReadArchiveViewAsync"/> for why that is exact.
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
    /// One WARN for a watermark read that failed. The read still returns its "no watermark" value, so the
    /// collector reads its fallback window this cycle and can store again events it already holds. The line
    /// names the read, the table, the server and the exception type, so that cycle can be traced in the log.
    /// The reads take only the server's id, so its display name comes from a scan of the server list; the id
    /// stands in when no server matches.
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
    /// The watermark read for a definition that declares a UTC twin beside its watermark column (#3778):
    /// <c>MAX(utcColumnName)</c> and <c>MAX(columnName)</c> in one round trip, returning the twin's value with
    /// <c>FromUtcColumn = true</c> when the store holds at least one row carrying it, else the declared column's
    /// value with <c>false</c>, else <c>(null, false)</c> — the first-run fallback, exactly as
    /// <see cref="GetLastCollectedTimeAsync"/> signals it. The runner puts the pair on
    /// <see cref="PerformanceMonitor.Collectors.CollectorContext.Watermark"/> and
    /// <see cref="PerformanceMonitor.Collectors.CollectorContext.WatermarkFromUtcColumn"/>, and the definition's
    /// dedup compares each row IN THAT FRAME — the CPU collector's UTC twin against a UTC watermark, its local
    /// stamp against a local one — which is what lets the autumn fall-back's repeated local hour land instead
    /// of being dropped as already collected. Only <c>cpu_utilization</c> declares a twin today; every other
    /// definition still goes through <see cref="GetLastCollectedTimeAsync"/> and its unchanged SQL. The
    /// Darling twin is <c>DarlingCollectorRunner.GetLastCollectedTimeWithFrameAsync</c>.
    ///
    /// <para>The twin wins whenever it exists, without comparing the two maxima: it is NULL on every row written
    /// before Lite v63 and non-null on every row the collector has written since, so once any post-rung row
    /// exists the newest instant is a post-rung one. Comparing the two maxima to decide would itself be the
    /// cross-frame comparison this read exists to avoid. Both values come from ONE scan of the same rows, so
    /// "the twin is NULL, use the local stamp" is a statement about the store and not about a race between
    /// two reads.</para>
    ///
    /// <para>The pair is also read from <c>v_{table}</c> with the same SQL (cached per archive generation, see
    /// <see cref="ReadArchiveViewAsync"/>) and combined column by column: each column is the greater of its live
    /// and archived maximum, then the rule above picks the frame. An archive-and-reset therefore does not return
    /// the first-run fallback, and an older live row does not hide a newer archived instant.</para>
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
    /// The database-scoped twin of <see cref="GetLastCollectedTimeAsync"/>, for definitions that
    /// declare a <see cref="PerformanceMonitor.Collectors.ICollectorDefinition{TRow}.PerDatabaseWatermarkColumn"/>
    /// (Azure SQL DB per-database XE capture): the newest already-collected value for ONE database,
    /// so each database's ring buffer dedups against its own history. Null on first run for that
    /// database or on failure — the caller falls back to the definition's documented window.
    ///
    /// <para><paramref name="collectedSince"/> bounds the read on <c>collection_time</c> (#2344). Null
    /// keeps the unbounded behaviour, correct for any reader whose watermark is NOT clamped; pass
    /// <see cref="WatermarkPolicy.ReadFloor"/> only from a caller whose value is, and read that method's
    /// remarks for why the bound provably changes no answer. Unbounded, this is a <c>MAX</c> over the
    /// whole of a database's history every cycle — measured at multiple seconds per database on the
    /// Darling twin's larger store, and the same shape here. DuckDB does not partition the way the
    /// Postgres store's hypertables do, so the win is min-max index pruning and a smaller scan rather
    /// than chunk exclusion, but the predicate is the same and so is the argument for it.</para>
    ///
    /// <para>The floor is a SEMANTIC bound, not only a performance one: #2344's contract is that a database with
    /// no row newer than the floor reads NULL. The callers act on the raw value (a clamp warning and a recorded
    /// backfill hole whenever it differs from the clamped one), so an idle database must not return an old
    /// non-NULL value every cycle. The live read keeps the bound.</para>
    ///
    /// <para><b>The archive side (#5377).</b> One grouped read per (table, column, database column) and archive
    /// generation, <c>SELECT server_id, db, MAX(col), MAX(collection_time) FROM v_{table} GROUP BY server_id, db</c>,
    /// is cached as a map and serves every database of every server: N databases cost one archive scan, not N,
    /// and concurrent first callers share it. (It is whole-table rather than per-server because the scan reads
    /// the same columns either way and a store with several servers pays for it once instead of once each.) A
    /// database the map lacks reads NULL, exactly what the per-database MAX returned. Call the map's maximum A
    /// and its newest collection C. With no floor, or A above the floor, the GREATER of the live and A is
    /// returned, which is exact: the row reaching A has collection_time at or above last_execution_time = A,
    /// which is above the floor.</para>
    ///
    /// <para><b>The floored archive read cannot always be dropped.</b> When A is at or below the floor, the
    /// floored answer is the greatest value among archived rows with collection_time above the floor, and such a
    /// row can exist: a value is at or below its own collection_time, not the other way round, so a row
    /// collected just after the floor can carry an older value (A is below the floor, the row's value lower
    /// still), and the live read returns that same non-NULL value for a live row. Dropping the archive read
    /// would make the answer depend on whether the reset had run. It IS redundant in two cases, and those skip
    /// the read: A is NULL (no archived row carries a value at all, and Parquet only changes with the
    /// generation), and C is at or below the floor (no archived row is that recent). Only the remaining band
    /// reads (an archived row collected within the floor's window whose value is older than the floor, which a
    /// database that went idle shortly before an archive can leave for a few hours): the view's rows collected
    /// after the floor rounded down to the hour, as (collection_time, value) pairs, cached per generation with
    /// the hour as the entry's variant, so the entry is overwritten each hour rather than growing. The exact
    /// floor is then applied in memory, so the answer is exactly the floored one.</para>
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

            // A above the floor (or no floor) is exact for the floored question too: the row that reaches A has
            // collection_time >= last_execution_time = A > floor, so the floored MAX is A. A NULL, or a newest
            // archived collection at or below the floor, means no archived row can qualify (Parquet changes only
            // with the generation, and live rows are the live read's). Only A at or below the floor with a row
            // collected after it needs the floored rows; see the method remarks.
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
    /// The per-table map behind <see cref="GetLastCollectedTimeForDatabaseAsync"/> (#5377): for every (server,
    /// database) in <c>v_{table}</c>, the maximum of the watermark column and the newest collection time, from
    /// ONE grouped read per archive generation, cached under a key with no server or database in it. Keys compare
    /// ordinally, like DuckDB's VARCHAR equality; a NULL database never matches a lookup, so it is not stored.
    /// </summary>
    private async Task<Dictionary<(int ServerId, string Database), ArchivedDatabaseWatermark>> ReadArchivedDatabaseMapAsync(
        string tableName, string columnName, string databaseColumnName, CancellationToken cancellationToken)
    {
        var map = await ReadArchiveAsync(
            $"dbmap|{tableName}|{columnName}|{databaseColumnName}", 0,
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
    /// The floored archive answer for the one band the map cannot settle (#5377): the greatest value among the
    /// view's rows for this database collected after <paramref name="since"/>. The read takes the rows after the
    /// floor ROUNDED DOWN to the hour, as (collection_time, value) pairs, and caches them per generation under a
    /// key with no floor in it, the hour as the entry's variant; the exact floor then filters them in memory, so
    /// the answer is exactly what the floored view SQL returned each cycle, while the read itself runs once per
    /// database per hour and generation.
    /// </summary>
    private async Task<DateTime?> ReadFlooredArchiveAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        DateTime since, CancellationToken cancellationToken)
    {
        var bucket = new DateTime(since.Ticks - since.Ticks % TimeSpan.TicksPerHour, since.Kind);
        var rows = await ReadArchiveAsync(
            $"dbfloor|{tableName}|{columnName}|{databaseColumnName}|{serverId}|{databaseName}", bucket.Ticks,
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
    /// Gets the most recent value of a monotonic bigint identity column from DuckDB for incremental
    /// collection — the numeric twin of <see cref="GetLastCollectedTimeAsync"/> (job_history dedups on
    /// <c>instance_id</c>, sysjobhistory's IDENTITY bigint). Returns null on first run or if the query
    /// fails (caller uses its documented first-run/fallback path).
    ///
    /// <para><b>#4487: the newest BATCH's max, not the all-time max.</b> An all-time <c>MAX(instance_id)</c>
    /// survives an identity reseed (or an msdb restore, or a failover to a replica whose msdb carries a
    /// lower identity — the cause is not distinguishable from the rows alone) at whatever value the OLD
    /// epoch left behind, which sits above every id the new epoch will ever produce. The target's own max
    /// then never matches <c>jh.instance_id &gt; @last_instance_id</c> again, and the collector's bounded
    /// 24h regressed-arm re-read runs every cycle instead of the one time its own doc comment promises.
    /// Scoping the max to the newest <c>collection_time</c> for this server fixes that: the run right after
    /// a reseed stores the new epoch's ids, so the very next run's newest batch is that epoch's own max.</para>
    ///
    /// <para>Both sides report their newest batch's time with its max id: the live table every cycle, and
    /// <c>v_{table}</c> (newest-batch subquery included) cached per archive generation (see
    /// <see cref="ReadArchiveViewAsync"/>). The id comes from whichever side holds the later batch, live winning
    /// a tie, so a live row in an older batch cannot hide the archive's newest batch.</para>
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
                $"id|{tableName}|{columnName}|{serverId}",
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
    /// Whether a prior SUCCESS row exists in collection_log for this collector+server — the "has collected
    /// before" signal (see <see cref="PerformanceMonitor.Collectors.CollectorContext.HasCollectedBefore"/>),
    /// consulted only when the watermark is null. Returns false on any failure, which errs toward the
    /// all-history first run (correct for a genuinely fresh store).
    ///
    /// <para>Live first; when the live count is 0 the same count runs against <c>v_collection_log</c>, because
    /// the archive-and-reset moves the log into Parquet with everything else (see
    /// <see cref="ReadArchiveViewAsync"/>). A store that was reset therefore still reports that the collector
    /// has run before.</para>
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
                $"success|{serverId}|{collectorName}",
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
    /// Runs a watermark read's SQL against the archive view <c>v_{table}</c> and caches the answer, so the
    /// live read can be combined with what the archive-and-reset moved into Parquet: the greater maximum for a
    /// high-water mark, the lesser minimum for a floor, the live count first for a count. Used by the
    /// watermark reads on this class and by the Query Store backfill's stored-floor read.
    ///
    /// <para><b>Why:</b> the 512 MB archive-and-reset exports every archivable table to Parquet and
    /// recreates an empty live database, so a live-only read forgets everything the store ever held and the
    /// collector re-reads its fallback window (or all history) and stores already-archived events again.
    /// The view is the live table <c>UNION ALL BY NAME</c> the Parquet files.</para>
    ///
    /// <para><b>Why it is exact:</b> the reset exports <c>SELECT *</c>, so the view's maximum equals the
    /// maximum from before the reset. The live side is read every cycle and the cached archive value joins it
    /// (greater of two maxima, lesser of two minima). Within one generation live rows only grow, because any
    /// removal bumps the generation, so combining the live value now with the view's value at fill time equals
    /// combining it with the archive's value now.</para>
    ///
    /// <para><b>The generation rule:</b> the answer is cached per archive generation
    /// (<see cref="DuckDbInitializer.ArchiveViewGeneration"/>), including a null answer, so the Parquet files
    /// are not scanned every cycle. Callers key it by the read's identity, never by a moving bound, so the
    /// cache stays bounded. The generation is sampled before the view is queried.</para>
    ///
    /// <para><b>Lock order (#5377): the caller holds NO lock when it calls this.</b> A cache hit takes none. A
    /// miss takes a slot of the shared <see cref="ArchiveReadLimiter"/> FIRST, then the database read lock,
    /// opens its own connection, reads, and releases the read lock and then the slot. A read that waits for a
    /// slot therefore never holds the read lock, which a held read lock would turn into a stall for the
    /// CHECKPOINT writer and every reader parked behind it. Callers do their live read in a lock scope of its
    /// own and call this after it ends. <b>Every caller reads live FIRST</b> (the archive generation is sampled
    /// in here, after it): the archive-and-reset moves rows from the live table to Parquet and bumps the
    /// generation inside ONE write lock, so a move that lands before the live read has bumped the generation
    /// before the sample (the view is re-read and holds the rows), and a move that lands after the sample was
    /// already seen by the live read. No row is missing from both answers. Reading live AFTER this call loses
    /// that guarantee (the cache-hit path takes no lock). Concurrent misses on one key share one read (see
    /// <see cref="ArchiveWatermarkCache"/>).
    /// <paramref name="readRow"/> turns the first row of a multi-column read into the cached value.</para>
    /// </summary>
    private Task<object?> ReadArchiveViewAsync(
        string cacheKey, string viewSql, object[] parameters,
        CancellationToken cancellationToken, Func<System.Data.Common.DbDataReader, object?>? readRow = null) =>
        ReadArchiveAsync(cacheKey, 0, async (conn, token) =>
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
    /// The lock-taking core of <see cref="ReadArchiveViewAsync"/>: serves <paramref name="cacheKey"/> from the
    /// cache, or runs <paramref name="read"/> on an open connection once, under the limiter and then the read
    /// lock. <paramref name="variant"/> is the bucket of a slowly moving bound the answer depends on (see
    /// <see cref="ArchiveWatermarkCache"/>).
    /// </summary>
    private async Task<object?> ReadArchiveAsync(
        string cacheKey, long variant,
        Func<DuckDB.NET.Data.DuckDBConnection, CancellationToken, Task<object?>> read, CancellationToken cancellationToken)
    {
        var generation = _duckDb.ArchiveViewGeneration;
        ArchiveGenerationSampledForTests?.Invoke();
        return await _archiveWatermarks.GetOrReadAsync(cacheKey, generation, async () =>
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
        }, variant, cancellationToken);
    }

    /// <summary>
    /// The archive's maximum of <paramref name="columnName"/> for EVERY server in <c>v_{table}</c>, from ONE grouped read per
    /// archive generation, cached under a key with no server in it (#7256). A per-server read opened every Parquet file of the
    /// table once for each monitored server on each generation, so five servers cost five times the file opens and held the
    /// limiter slot and the read lock for all of them. One server's answer is what
    /// <c>SELECT MAX(col) FROM v_table WHERE server_id = $1</c> returned: a server with no archived row has no entry, which
    /// reads as null. The lock order is <see cref="ReadArchiveAsync"/>'s: the caller holds no lock.
    /// </summary>
    private async Task<Dictionary<int, DateTime>> ReadArchivedMaximumsAsync(
        string tableName, string columnName, CancellationToken cancellationToken)
    {
        var map = await ReadArchiveAsync(
            $"timemap|{tableName}|{columnName}", 0,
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
            $"framemap|{tableName}|{columnName}|{utcColumnName}", 0,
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
    /// The stored per-server state for one collector's declared keys (#1962) — the sibling of
    /// <see cref="GetLastCollectedTimeAsync"/> for state no MAX() over the collected rows can produce.
    /// Read only for the collectors that declare keys, so it costs the rest nothing. An empty result on
    /// failure is the SAFE direction: every definition treats absent state as its conservative path
    /// (default_trace_events re-reads the whole rollover set), so a broken read costs time, never events.
    /// Darling's twin is <c>DarlingCollectorRunner.GetCollectorStateAsync</c>.
    /// </summary>
    protected async Task<Dictionary<string, string>> GetCollectorStateAsync(
        int serverId, string collectorName, CancellationToken cancellationToken)
    {
        var state = new Dictionary<string, string>(StringComparer.Ordinal);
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
        }
        catch (Exception ex)
        {
            /* Fail toward "no state" — the definition's conservative path, never a wrong-but-plausible one. */
            _logger?.LogDebug(ex, "Reading collector state for {Collector} failed; using the no-state path", collectorName);
        }
        return state;
    }

    /// <summary>
    /// Upserts what the definition observed this cycle (<see cref="PerformanceMonitor.Collectors.CollectorContext.PendingState"/>),
    /// after the cycle completed — so a cycle that collected zero rows still records what it saw, which is
    /// the whole point of keeping this state off the payload. Best-effort: a failed write leaves the older
    /// value, and the next cycle re-derives from it or falls back.
    /// </summary>
    protected async Task SaveCollectorStateAsync(
        int serverId, string collectorName, IReadOnlyDictionary<string, string> state, CancellationToken cancellationToken)
    {
        if (state.Count == 0)
        {
            return;
        }

        try
        {
            /* Write lock (#4343): INSERT OR REPLACE is an upsert, which can collide with another writer of
               the same key (DuckDbInitializer's own rule). No cancelable write-lock overload exists, so
               this blocks like the class's other non-UI, best-effort writers — the whole call is already
               caught and logged as non-fatal below. */
            using var writeLock = _duckDb.AcquireWriteLock();
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            foreach (var entry in state)
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"
INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collectorName });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = entry.Key });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = entry.Value });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Storing collector state for {Collector} failed; next cycle uses the older value", collectorName);
        }
    }

    /// <summary>
    /// Deterministic hash code for a string. Forwards to the shared
    /// <see cref="PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode"/> so Lite,
    /// Dashboard, and the MCP paths all derive the same server id from a server name. Kept as a
    /// thin internal wrapper to avoid churning the many existing call sites.
    /// </summary>
    internal static int GetDeterministicHashCode(string value) =>
        PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(value);

    /* IsCollectorSupported was deleted in the gate-surface collapse: every target gate it re-encoded
       (query_stats/query_store version, server_config/trace_flags on Azure SQL DB, and the
       running_jobs/job_history/agent_status Azure/RDS/msdb gates) now lives ONLY in each definition's
       shared AppliesTo override. RunCollectorAsync consults CollectorCatalog.AppliesTo(name, target)
       pre-dispatch for the clean SKIPPED log; Darling's runner calls the same AppliesTo. One gate
       surface, compiler-shared — no second layer to drift. */
}
