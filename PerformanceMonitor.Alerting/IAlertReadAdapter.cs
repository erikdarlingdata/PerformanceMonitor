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
/// The per-store read surface behind the shared alert engine, so the engine itself is store-free.
/// Each method mirrors Lite's alert-loop reads exactly (windows, LIMITs, wait-type lists, latest-snapshot-only
/// scoping). Other stores (Darling's Postgres) must reproduce them query-for-query.
/// <para>
/// <c>serverKey</c> is the engine's per-server identity, matching <see cref="IAlertStateStore"/>
/// (Lite/Darling: the storage-name hash rendered as a string).
/// </para>
/// <para>
/// The failed-jobs feed is not here: failure outcomes are in no collected table, so hosts run
/// <see cref="FailedJobsQuery"/> live against msdb at alert-check time (see its remarks).
/// </para>
/// </summary>
public interface IAlertReadAdapter
{
    /// <summary>
    /// Recent blocked-process events for the blocking alert, newest first, capped at 200.
    /// The result includes the DMV blocking-snapshot fallback rows, merged with XE blocked-process-report rows
    /// preferred: a DMV row appears only where no BPR row covers the same (blocked, blocker) SPID pair in the same
    /// minute (AWS RDS and an unset blocked-process threshold capture nothing via XE). Implementations reproduce
    /// Lite's merge via <see cref="BlockedProcessReportMerge.AppendDmvFallbackRows"/>. DMV rows carry
    /// <see cref="BlockedProcessAlertRow.DmvSnapshotSource"/> and have no report XML.
    /// </summary>
    Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default);

    /// <summary>
    /// The current total blocked wait time (#1839): the sum of <c>wait_time_ms</c> across the rows of the latest
    /// <c>dmv_blocking_snapshots</c> snapshot for this server, with the distinct blocked-SPID count.
    /// Returns null when the store holds no snapshot for the server.
    /// <para>
    /// A snapshot sum, not a rolling window (see <see cref="CurrentBlockingWaitResult"/>). Select rows by
    /// <c>collection_time = MAX(collection_time)</c>, as the running-jobs and long-running-query reads do.
    /// </para>
    /// <para>
    /// Implementations set <see cref="CurrentBlockingWaitResult.SnapshotIsFresh"/> false when the snapshot is older
    /// than <see cref="CurrentBlockingWaitResult.MaxSnapshotAge"/> at the server's effective
    /// <c>dmv_blocking_snapshot</c> cadence (#1812), so a collector outage cannot hold the alert active on frozen rows.
    /// </para>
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
    /// Accumulated wait per poison wait type over the last <paramref name="windowMinutes"/> of collector rows (#3539):
    /// one <see cref="PoisonWaitAccumulation"/> per THREADPOOL / RESOURCE_SEMAPHORE / RESOURCE_SEMAPHORE_QUERY_COMPILE
    /// type with any wait_stats row in the window, whatever its sum. An accumulation, for the reason
    /// <see cref="IPostgresAlertReadAdapter.GetPoisonWaitPressureAsync"/> gives.
    /// <para>
    /// No threshold and no row filter beyond the wait-type list and the window: the engine grades against
    /// <see cref="PoisonWaitEvaluator"/>'s bars and needs the under-bar rows too, because "observed and quiet" and
    /// "not observed" differ (an empty list holds a standing alert open, a row under the bar clears it).
    /// Do not filter on <c>delta_waiting_tasks &gt; 0</c>: a task still waiting across an interval boundary accrues
    /// time with no completed task.
    /// </para>
    /// <para>
    /// <paramref name="windowMinutes"/> is passed so the read's cutoff and the engine's denominator are one number.
    /// </para>
    /// </summary>
    Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The scheduler run-queue samples for the Runnable Queue alert (#5641), from <c>cpu_scheduler_stats</c>:
    /// one <see cref="RunnableQueueSample"/> per <c>collection_time</c> in the last
    /// <paramref name="lookbackMinutes"/> minutes, newest first.
    /// <para>
    /// One sample per collection, not per row: the collector can write several rows for one collection_time, each
    /// covering a subset of the schedulers while every row says the full scheduler count (#5710). A single row uses
    /// its <c>avg_runnable_tasks_count</c>. Several use <c>SUM(total_runnable_tasks_count) / MAX(scheduler_count)</c>.
    /// Never use the node or offline-CPU columns (#5656).
    /// </para>
    /// <para>
    /// No threshold and no window rule here: the engine grades with <see cref="RunnableQueueEvaluator.Read"/>.
    /// A row with NULL <c>avg_runnable_tasks_count</c> is not counted. No samples comes back as an empty list.
    /// The floor uses the same naive-UTC parameter style as the poison-wait read. <paramref name="lookbackMinutes"/>
    /// is passed so the cutoff and the evaluator's fallback are one number
    /// (<see cref="RunnableQueueEvaluator.ReadLookbackMinutes"/>).
    /// </para>
    /// </summary>
    Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Client Timeouts alert's read (#5640) over <c>attention_events</c> and the collection log, for the last
    /// <paramref name="lookbackMinutes"/> minutes.
    /// <para>
    /// Returns (1) every successful attention collector run time from the collection log
    /// (<c>collector_name = 'attention'</c>, <c>status = 'SUCCESS'</c>), newest first: a quiet run writes no
    /// <c>attention_events</c> row, so the log is the only proof the collector ran. (2) The <c>count</c> rows with their
    /// own <c>collection_time</c>, each holding the exact attentions since the prior count row. (3) The <c>sample</c>
    /// rows counted per (collection_time, database_name, client_app_name): detail, never the total. (4) The top 5
    /// statement fingerprints (one sample text each), databases and client applications by sampled events.
    /// </para>
    /// <para>
    /// No threshold, covered span or window rule here: the engine grades with <see cref="AttentionEvaluator.Read"/>.
    /// No runs and no rows comes back as <see cref="AttentionWindow.Empty"/>, never null.
    /// <paramref name="lookbackMinutes"/> is passed so the cutoff and the evaluator's fallback are one number
    /// (<see cref="AttentionEvaluator.ReadLookbackMinutes"/>).
    /// </para>
    /// </summary>
    Task<AttentionWindow> GetAttentionWindowAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The server's Client Timeouts baseline (#5736): the p99.9 of its 3-minute average attention rate over the
    /// <see cref="AttentionBaselineMath.LookbackDays"/> days before <paramref name="nowUtc"/> (naive UTC). A server
    /// with none gets an answer that says why (<see cref="AttentionBaseline.NoBaselineReason"/>). Reads the per-minute buckets of <c>AttentionWindowSql.BaselineMinutes</c> and
    /// hands them to <see cref="AttentionBaselineMath.ComputeOrExplain"/>. Heavy: the engine caches the answer for
    /// <see cref="AttentionBaselineMath.RefreshHours"/> hours.
    /// </summary>
    Task<AttentionBaseline?> GetAttentionBaselineAsync(
        string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// Currently-running queries over <paramref name="thresholdMinutes"/> elapsed, longest first, from the latest
    /// collection snapshot only, and only if that snapshot is under 10 minutes old (a stale store must not alert).
    /// Mirrors Lite's read: user sessions only (session_id &gt; 50), the five opt-out noise filters, rows in
    /// <paramref name="excludedDatabases"/> removed (exact, case-insensitive, rows with no database name pass),
    /// capped at <paramref name="maxResults"/> (clamped 1-1000), in that order.
    /// <para>
    /// The <paramref name="exclusions"/> knob (#3653) and the database list (#3742) apply in the read, ahead of the
    /// row cap: the excluded sessions are the longest-running by construction and would otherwise fill the cap.
    /// The result carries how many candidates each removed (see <see cref="LongRunningQueryExclusions"/>).
    /// <see cref="LongRunningQueryExclusions.None"/> with an empty database list removes nothing.
    /// </para>
    /// <para>
    /// <paramref name="orderByCpu"/> (#5641): false is longest elapsed first. True ranks by CPU time first (NULL last),
    /// then elapsed, then session id, ahead of the cap, so the Runnable Queue card gets the heaviest CPU consumers
    /// even when longer-elapsed blocked requests would fill the cap. It sits ahead of the token (CA1068), so callers
    /// that pass the token positionally name it.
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
    /// The latest free space per distinct volume (mount point), lowest free % first, for the low-disk alert.
    /// Files on one volume share one row (MAX total / MIN free). Volumes with no mount point are excluded, so
    /// Azure SQL DB yields an empty list. Threshold evaluation stays engine-side
    /// (<see cref="AlertContextBuilders.GetBreachedVolumes"/>).
    /// </summary>
    Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Per-file size, growth over <paramref name="lookbackMinutes"/>, and the volume each file sits on (#2349).
    /// <para>One read serves both file-growth gates, a RISE (this file grew N MB) and a LEVEL (this file is N% of its
    /// volume): the store holds the time series, so the rise costs one more join instead of per-file engine state.</para>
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
    /// The tempdb files of the newest <c>database_size_stats</c> collection (database_id 2), with each file's growth
    /// settings and the volume's free space from the same collection, for the TempDB Growth Won't Fit alert (#8882).
    /// Empty when the store has no tempdb rows for this server.
    /// </summary>
    Task<List<TempDbFileInfo>> GetTempDbFilesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The newest pvs_stats snapshot's per-database persistent version store state, for the PVS-pressure alert (#1984):
    /// ADR-ON databases only, highest PVS % first. Empty when the server has no ADR databases or pvs_stats has not
    /// collected yet (the check treats both as nothing to evaluate, like the low-disk alert on Azure).
    /// Threshold evaluation stays engine-side (<see cref="AlertContextBuilders.GetBreachedPvsDatabases"/>).
    /// </summary>
    Task<List<PvsPressureInfo>> GetPvsPressureAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Currently-running Agent jobs whose duration is at least <paramref name="multiplier"/>x their historical
    /// average, highest % of average first, capped at 5, from the latest running_jobs snapshot only. Jobs averaging
    /// under 60 seconds are excluded (noise floor). Mirrors Lite's read.
    /// <para>#10165: when <paramref name="maxMinutes"/> is above zero, a running job whose current run is at least that
    /// many minutes is returned too, whatever its multiple, if it has a successful run in its history (an average above
    /// zero), which keeps a job that never ends out of the read. 0 is off.</para>
    /// <para>#1812: the latest snapshot is evidence only when fresh. Implementations compare MAX(collection_time)
    /// against <see cref="AnomalousJobsResult.MaxSnapshotAge"/> at the server's effective running_jobs cadence and
    /// return <see cref="AnomalousJobsResult.Stale"/> (no rows, not fresh) when older, so a stopped collector or store
    /// reset cannot let a historical snapshot read as now.</para>
    /// </summary>
    Task<AnomalousJobsResult> GetAnomalousJobsAsync(
        string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// The databases whose collected state deviates from their expected state in the two most recent collections,
    /// for the baseline-deviation database-state alert. Two samples, so a restart's RECOVERY_PENDING / RECOVERING
    /// transients (and a standby secondary's per-restore RESTORING flicker) fire only if the condition sticks.
    /// Compares the effective state (STANDBY for a log-shipping secondary, else <c>state_desc</c>) against the
    /// per-database expected-state table and returns the rows where <c>current != expected</c> in both samples and
    /// <c>expected</c> is not the <see cref="DatabaseStateTokens.Ignore"/> sentinel, each with both states.
    /// <para>
    /// The read also auto-seeds, heals and prunes. A database in the latest snapshot with no expected-state row gets
    /// its current effective state recorded as the baseline, except the states in
    /// <see cref="DatabaseStateTokens.NeverBaselinedSqlList"/>: the integrity ones stay pending so they alert, and the
    /// transient ones (RESTORING / RECOVERING) stay pending silently until the database settles. An auto-seeded
    /// baseline that records one of those states (re-baselined by hand mid-restore) is healed to ONLINE once the
    /// effective state reaches ONLINE (#2189). The heal never touches a user override or an OFFLINE or STANDBY
    /// baseline: those are steady states, and departing one is a real deviation. Auto-baselines for databases that
    /// left the newest snapshot are pruned (user overrides kept). Seeding is insert-if-absent.
    /// </para>
    /// <para>
    /// Null means no verdict: the store has too little current evidence. Lite returns it with fewer than two snapshots
    /// or a newest snapshot older than the age at which archival moves rows out of the hot tables. The engine then
    /// fires nothing, resolves nothing and records no read failure. An empty list is a verdict: nothing deviates, and
    /// an active database missing from it is resolved. Darling always has a verdict and never returns null.
    /// </para>
    /// <para>
    /// Apart from no-verdict, there is no freshness limit, unlike the anomalous-jobs read: a database-state problem
    /// is a standing condition, so a stale "still OFFLINE" snapshot keeps the alert active (cooldown throttles re-fires).
    /// </para>
    /// </summary>
    Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Forced Query Store plans whose <c>force_failure_count</c> rose between the two most recent collections that
    /// carried the plan (#2157), meaning the engine is failing to reproduce that plan.
    /// <para>The store computes the delta, as <see cref="GetDatabaseStatesAsync"/> returns only deviating rows. The
    /// counter is cumulative and travels with a restored database, so a level read would alert forever about failures
    /// on hardware the operator may have retired.</para>
    /// <para>A counter that dropped is an unforce/re-force cycle, not a failure, and is omitted. A plan seen for the
    /// first time has no previous sample and is omitted too (one cycle of delay, "new" is unknowable from one sample).</para>
    /// <para>Empty with fewer than two samples for every forced plan. Not freshness-gated, as for database state: a
    /// failing force is a standing condition, so a stale snapshot keeps it active.</para>
    /// </summary>
    Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The restart and the memory dump rise the store holds for the Instance Restarted and Memory Dumps alerts (#8884).
    /// One read of the server's <c>collector_state</c> rows the identity carriers and <c>cpu_utilization</c> persisted.
    /// A restart is a start time that moved later while the server name did not (a failover or rename is not one).
    /// A memory dump rise is a newest dump time later than the previous stamp's. A member is null when the store holds
    /// none. The adapter does not judge age or repeats: the engine does, so the two hosts cannot disagree.
    /// <para>Never throws for an absent row. An engine without the dump view leaves no stamp, and the engine skips
    /// Azure SQL Database without reading.</para>
    /// </summary>
    Task<InstanceEventInfo> GetInstanceEventsAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The severe engine errors the store holds for the Severe Error alert (#8890): the <c>error_reported</c> events the
    /// system_health collector stored at or after <paramref name="collectedSinceUtc"/>, shredded and filtered by the shared
    /// <see cref="SevereErrorAlertRule"/>, each once, oldest first. The bound is when the collector stored an event, not
    /// the event's own time, so a late-reached event is still judged. The adapter does not judge repeats: the engine does.
    /// <para>Never throws for an absent row: no stored event returns an empty list.</para>
    /// </summary>
    Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Wait Pile-up alert's read (#10153) over <c>query_snapshots</c> and the collection log: (1) every successful
    /// <c>query_snapshots</c> collector run that started in the last <paramref name="lookbackMinutes"/> minutes before
    /// <paramref name="now"/>, from the collection log (a run that found no active request writes no snapshot row, so the
    /// log is the only proof it ran). (2) The snapshot rows that were waiting, counted per
    /// (collection_time, trimmed wait_type, database_name), without the monitor's own sessions, from
    /// <see cref="WaitPileupEvaluator.CountsFloor"/> on, and none when it is null.
    /// <para>
    /// No bar, wait or database exclusion here: the engine grades with <see cref="WaitPileupEvaluator.Read"/>. No runs
    /// and no rows comes back as <see cref="WaitPileupWindow.Empty"/>, never null. <paramref name="lookbackMinutes"/>
    /// is passed so the floor and the evaluator's fallback are one number
    /// (<see cref="WaitPileupEvaluator.ReadLookbackMinutes"/>). <paramref name="now"/> and
    /// <paramref name="windowMinutes"/> put the counts floor and the judged runs on one clock.
    /// </para>
    /// </summary>
    Task<WaitPileupWindow> GetWaitPileupWindowAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Wait Pile-up card's requests (#10153): the rows of the one snapshot collection stamped
    /// <paramref name="collectionTimeUtc"/> (naive UTC) whose trimmed wait type is in <paramref name="waitTypes"/>, with the
    /// window read's session rules, longest elapsed first, at most <paramref name="maxRows"/> for each wait type. Rows in
    /// <paramref name="excludedDatabases"/> are dropped inside the read (the <see cref="PerformanceMonitor.Common.DatabaseNamePattern"/>
    /// rule the window read applies in C#), so the cap counts only showable rows and one wait type cannot crowd out
    /// another (#10752). Read only when the alert fires. The statement text is the alert's preview length.
    /// </summary>
    Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken = default);
}
