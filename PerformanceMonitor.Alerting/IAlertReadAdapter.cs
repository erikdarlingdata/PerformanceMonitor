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

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Per-store read surface behind the shared alert engine. Each method mirrors Lite's alert-loop reads (windows,
/// LIMITs, wait lists, latest-snapshot scoping), and other stores must match them.
/// <para><c>serverKey</c> matches <see cref="IAlertStateStore"/>.</para>
/// <para>The failed-jobs feed is not here, being in no collected table: see <see cref="FailedJobsQuery"/>.</para>
/// </summary>
public interface IAlertReadAdapter
{
    /// <summary>
    /// Recent blocked-process events, newest first, capped at 200. Includes DMV snapshot fallback rows where no XE
    /// report covers that SPID pair that minute (AWS RDS and an unset threshold capture nothing via XE), per
    /// <see cref="BlockedProcessReportMerge.AppendDmvFallbackRows"/>.
    /// </summary>
    Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default);

    /// <summary>
    /// Current total blocked wait (#1839): the sum of each blocked session's longest real wait, and the distinct blocked SPIDs, in the latest
    /// <c>dmv_blocking_snapshots</c> snapshot, or null with none. A snapshot, not a rolling window.
    /// <para>Set <see cref="CurrentBlockingWaitResult.SnapshotIsFresh"/> false past
    /// <see cref="CurrentBlockingWaitResult.MaxSnapshotAge"/>, so an outage cannot hold the alert active (#1812).</para>
    /// </summary>
    Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Recent deadlock events for the deadlock alert, newest first, capped at 50. Excluded-database filtering
    /// happens in the builder (<see cref="AlertContextBuilders.IsDeadlockExcluded"/> parses the graph XML), not here.
    /// </summary>
    Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default);

    /// <summary>
    /// Accumulated wait per poison wait type over the last <paramref name="windowMinutes"/> (#3539), one row per type
    /// with any row in the window, under-bar ones too: a quiet row clears an alert while an empty list holds it.
    /// Do not filter on <c>delta_waiting_tasks &gt; 0</c>: a task waiting across an interval accrues with no completion.
    /// <para>
    /// <paramref name="windowMinutes"/> is passed so the read's cutoff and the engine's denominator are one number.
    /// </para>
    /// </summary>
    Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// Run-queue samples for the Runnable Queue alert (#5641), one per <c>collection_time</c> in
    /// <paramref name="lookbackMinutes"/>, newest first. Several rows for one time each cover a scheduler subset but
    /// report the full count, so use <c>SUM(total_runnable_tasks_count) / MAX(scheduler_count)</c> (#5710). Skip NULL
    /// averages and never use the node or offline-CPU columns (#5656).
    /// </summary>
    Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// What each of <paramref name="collectors"/> last read on the server (#13784), from the record its runs keep in this process, so it costs
    /// no store read. A collector that has not run since the start has no newest run.
    /// </summary>
    IReadOnlyList<CollectorReads> GetCollectorReads(string serverKey, IReadOnlyList<string> collectors);

    /// <summary>
    /// Client Timeouts read (#5640) over <c>attention_events</c> and the collection log. Returns successful
    /// <c>attention</c> run times (a quiet run writes no event row), <c>count</c> rows (exact totals), <c>sample</c>
    /// rows (detail only) and top 5 statements, databases and apps. Returns <see cref="AttentionWindow.Empty"/>, never
    /// null. <paramref name="lookbackMinutes"/> is <see cref="AttentionEvaluator.ReadLookbackMinutes"/>'s input.
    /// </summary>
    Task<AttentionWindow> GetAttentionWindowAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// Client Timeouts baseline (#5736): p99.9 of the 3-minute average attention rate over
    /// <see cref="AttentionBaselineMath.LookbackDays"/> before <paramref name="nowUtc"/> (naive UTC), with
    /// <see cref="AttentionBaseline.NoBaselineReason"/> when there is none. Heavy, so the engine caches it.
    /// </summary>
    Task<AttentionBaseline?> GetAttentionBaselineAsync(
        string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// Queries over <paramref name="thresholdMinutes"/> elapsed from the latest snapshot, only if under 10 minutes
    /// old. Mirrors Lite: user sessions (session_id &gt; 50), noise filters, <paramref name="excludedDatabases"/>
    /// removed, capped at <paramref name="maxResults"/> (1-1000).
    /// <para>
    /// <paramref name="exclusions"/> and the database list apply before the cap, since excluded sessions are the
    /// longest and would fill it (#3653, #3742).
    /// </para>
    /// <para>
    /// <paramref name="orderByCpu"/> ranks by CPU first, NULL last (#5641). It precedes the token (CA1068).
    /// </para>
    /// </summary>
    Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
        string serverKey,
        int thresholdMinutes,
        int maxResults,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        bool orderByCpu = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// What the last captures of an open Long-Running Query alert showed (#13779): the sessions <see cref="GetLongRunningQueriesAsync"/> would
    /// return if a capture had no age limit, from captures at or after <paramref name="openSince"/>, and the successful runs before
    /// <paramref name="now"/>. Asked only when an alert is open and that read is empty.
    /// </summary>
    Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
        string serverKey,
        DateTime openSince,
        DateTime now,
        int thresholdMinutes,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Latest free space per volume, lowest free % first. Files on a volume share a row (MAX total, MIN free). Volumes
    /// with no mount point are excluded, so Azure SQL DB is empty.
    /// </summary>
    Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Per-file size, growth over <paramref name="lookbackMinutes"/> and volume (#2349), one read for both the rise
    /// and level file-growth gates.
    /// </summary>
    Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The latest tempdb space snapshot, or null when the store has none for this server.
    /// Threshold evaluation (ReservedPercent) stays engine-side.
    /// </summary>
    Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The newest collection's tempdb files with growth settings and volume free space, for TempDB Growth Won't Fit
    /// (#8882).
    /// </summary>
    Task<List<TempDbFileInfo>> GetTempDbFilesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Per-database PVS state from the newest pvs_stats snapshot, ADR-ON only, highest PVS % first (#1984). Empty
    /// means nothing to evaluate.
    /// </summary>
    Task<List<PvsPressureInfo>> GetPvsPressureAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Running jobs at least <paramref name="multiplier"/>x their average, worst first, capped at 5. Jobs averaging
    /// under 60 seconds are excluded. A positive <paramref name="maxMinutes"/> also returns long runs of any multiple
    /// if the job has succeeded before (#10165).
    /// <para>A snapshot older than <see cref="AnomalousJobsResult.MaxSnapshotAge"/> returns
    /// <see cref="AnomalousJobsResult.Stale"/>, so a stopped collector cannot read as now (#1812).</para>
    /// </summary>
    Task<AnomalousJobsResult> GetAnomalousJobsAsync(
        string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// Databases whose effective state (STANDBY, else <c>state_desc</c>) differs from expected in both of the last two
    /// collections, which rides out restart and restore transients. <see cref="DatabaseStateTokens.Ignore"/> skips.
    /// <para>
    /// The read auto-seeds a missing baseline, except <see cref="DatabaseStateTokens.NeverBaselinedSqlList"/>. A seeded
    /// transient baseline heals to ONLINE (#2189), never overriding users or OFFLINE or STANDBY. Departed
    /// auto-baselines are pruned.
    /// </para>
    /// <para>
    /// Null means no verdict (Lite: under two or stale snapshots): the engine does nothing. An empty list resolves
    /// alerts. Darling never returns null. No freshness limit otherwise, since a bad state is standing.
    /// </para>
    /// </summary>
    Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Forced plans whose <c>force_failure_count</c> rose between the last two collections (#2157). A delta, because
    /// the counter is cumulative and travels with a restored database. Drops and first sightings are omitted. Not
    /// freshness-gated.
    /// </summary>
    Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Restart and memory dump rise for the alerts (#8884), from <c>collector_state</c>. A restart is a later start
    /// time with the same server name, so a failover or rename is not one. The engine judges age and repeats.
    /// <para>Never throws for an absent row, and Azure SQL Database is skipped unread.</para>
    /// </summary>
    Task<InstanceEventInfo> GetInstanceEventsAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Severe <c>error_reported</c> events (#8890) stored at or after <paramref name="collectedSinceUtc"/>, filtered by
    /// <see cref="SevereErrorAlertRule"/>, oldest first. Bounded on store time so a late event is still judged.
    /// <para>Never throws for an absent row: no stored event returns an empty list.</para>
    /// </summary>
    Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// The default trace's severity 19 errors (#14009) first stored at or after <paramref name="collectedSinceUtc"/>. A read of its own, so
    /// its failure cannot hold back an error of <see cref="GetSevereErrorsAsync"/>.
    /// </summary>
    Task<List<SevereErrorEventInfo>> GetSevereTraceErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// Wait Pile-up read (#10153): successful <c>query_snapshots</c> run times (an idle run writes no row) and waiting
    /// rows counted per time, wait type and database, without the monitor's sessions. Counts start at
    /// <see cref="WaitPileupEvaluator.CountsFloor"/>, none when null. Returns <see cref="WaitPileupWindow.Empty"/>,
    /// never null. <paramref name="now"/> and <paramref name="windowMinutes"/> put floor and runs on one clock.
    /// </summary>
    Task<WaitPileupWindow> GetWaitPileupWindowAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// Wait Pile-up card rows (#10153) for one collection (<paramref name="collectionTimeUtc"/>, naive UTC),
    /// longest first, capped per wait type. <paramref name="excludedDatabases"/> drop inside the read so the cap counts
    /// only showable rows (#10752).
    /// </summary>
    Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// The same rows (#13775) for only the wait type and database <paramref name="pairs"/> of an older collection, filtered
    /// inside the read so the cap counts no other database.
    /// </summary>
    Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupCaptureRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<WaitPileupPair> pairs, int maxRows, CancellationToken cancellationToken = default);
}
