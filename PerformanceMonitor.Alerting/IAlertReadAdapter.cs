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
/// The per-store read surface behind the Phase-5 shared alert engine (slice B) — every collected
/// feed the engine sweep evaluates, so the engine itself (slice D) is store-free. Each method
/// mirrors the semantics and filters of Lite's alert-loop reads EXACTLY (windows, LIMITs, wait-type
/// lists, latest-snapshot-only scoping); implementations over other stores (Darling's Postgres)
/// must reproduce them query-for-query so the same server state produces the same alerts.
/// <para>
/// <c>serverKey</c> is the engine's stable per-server identity, matching
/// <see cref="IAlertStateStore"/>'s convention (Lite/Darling: the deterministic storage-name hash
/// rendered as a string; Dashboard, if it ever converges: its own id) — the engine carries ONE
/// identity type across all three seams.
/// </para>
/// <para>
/// The failed-jobs feed is deliberately NOT part of this adapter: failure outcomes are not in any
/// collected table — hosts run <see cref="FailedJobsQuery"/> live against the monitored server's
/// msdb at alert-check time, on their own connections with their own permission gating (see the
/// <see cref="FailedJobsQuery"/> remarks). A collected-store read surface cannot serve it.
/// </para>
/// </summary>
public interface IAlertReadAdapter
{
    /// <summary>
    /// Recent blocked-process events for the blocking alert, newest first, capped at 200.
    /// CONTRACT: the result INCLUDES the always-on DMV blocking-snapshot fallback rows, merged with
    /// XE blocked-process-report rows preferred — a DMV row appears only where no BPR row covers
    /// the same (blocked, blocker) SPID pair within the same minute (AWS RDS / unset
    /// blocked-process threshold capture nothing via XE). Implementations reproduce Lite's merge
    /// via <see cref="BlockedProcessReportMerge.AppendDmvFallbackRows"/>; DMV rows carry
    /// <see cref="BlockedProcessAlertRow.DmvSnapshotSource"/> and have no report XML.
    /// </summary>
    Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default);

    /// <summary>
    /// The CURRENT total blocked wait time (#1839): the sum of <c>wait_time_ms</c> across the rows of
    /// the LATEST <c>dmv_blocking_snapshots</c> snapshot for this server, with the distinct blocked-SPID
    /// count. Returns null when the store holds NO snapshot for the server at all.
    /// <para>
    /// A snapshot sum, deliberately — see <see cref="CurrentBlockingWaitResult"/> for why the alert is
    /// level-triggered on one snapshot rather than a rolling window. Implementations select rows by
    /// <c>collection_time = MAX(collection_time)</c> (the snapshot identity the running-jobs and
    /// long-running-query reads already key on), NOT by a time window.
    /// </para>
    /// <para>
    /// FRESHNESS: implementations set <see cref="CurrentBlockingWaitResult.SnapshotIsFresh"/> false when
    /// the snapshot is older than <see cref="CurrentBlockingWaitResult.MaxSnapshotAge"/> at the server's
    /// effective <c>dmv_blocking_snapshot</c> cadence — the #1812 rule, so a collector outage cannot hold
    /// a level-triggered alert active on frozen rows.
    /// </para>
    /// </summary>
    Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Recent deadlock events for the deadlock alert, newest (by deadlock time) first, capped
    /// at 50. Excluded-database filtering happens in the builder
    /// (<see cref="AlertContextBuilders.IsDeadlockExcluded"/> parses the graph XML), not here.
    /// </summary>
    Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default);

    /// <summary>
    /// Accumulated wait per poison wait type over the last <paramref name="windowMinutes"/> of collector
    /// rows (#3539 A4) — one <see cref="PoisonWaitAccumulation"/> per THREADPOOL / RESOURCE_SEMAPHORE /
    /// RESOURCE_SEMAPHORE_QUERY_COMPILE type that has ANY wait_stats row inside the window, whatever its
    /// sum. An ACCUMULATION, the one departure from this interface's "current state" convention, for the
    /// reason <see cref="IPostgresAlertReadAdapter.GetPoisonWaitPressureAsync"/> gives: the poison
    /// condition is defined by recent accrual, not a level.
    /// <para>
    /// <b>Dumb by contract.</b> No threshold is applied here and no row filter beyond the wait-type list
    /// and the window: the engine grades against <see cref="PoisonWaitEvaluator"/>'s shared bars, and it
    /// needs the under-bar rows too, because "observed and quiet" and "not observed" are different answers
    /// (an empty list holds a standing alert open; a row summing under the bar clears it). In particular
    /// the old read's <c>delta_waiting_tasks &gt; 0</c> filter is GONE — a task still waiting across an
    /// interval boundary accrues time with no completed task, and that time is evidence.
    /// </para>
    /// <para>
    /// <paramref name="windowMinutes"/> is passed rather than read from the constant so the read's cutoff
    /// and the engine's denominator are the same number by construction: the window IS what the bars
    /// normalize against, and a read over a different span would make "average tasks stuck" silently mean
    /// something else.
    /// </para>
    /// </summary>
    Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The scheduler run-queue samples for the Runnable Queue alert (#5641), from the <c>cpu_scheduler_stats</c> rows
    /// the collector already stores: one <see cref="RunnableQueueSample"/> per <c>collection_time</c> in the last
    /// <paramref name="lookbackMinutes"/> minutes, newest first.
    /// <para>
    /// <b>One sample per collection, not per row.</b> The collector can write several rows for one collection_time,
    /// each covering a subset of the schedulers while every row says the full scheduler count (#5710; old rows stay
    /// split). A sample with one row uses that row's <c>avg_runnable_tasks_count</c> exactly; a sample with several
    /// uses <c>SUM(total_runnable_tasks_count) / MAX(scheduler_count)</c>. Runnable tasks per visible online scheduler
    /// is the number the bars were measured on; never the node or offline-CPU columns (#5656).
    /// </para>
    /// <para>
    /// <b>Dumb by contract.</b> No threshold and no window rule is applied here: the engine grades against
    /// <see cref="RunnableQueueEvaluator.Read"/>. A row whose <c>avg_runnable_tasks_count</c> is NULL is not counted.
    /// No samples comes back as an empty list, never null. The read is bounded below on <c>collection_time</c> with
    /// the same naive-UTC parameter style the poison-wait read uses; both stores keep microseconds.
    /// <paramref name="lookbackMinutes"/> is passed so the read's cutoff and the evaluator's fallback are one number
    /// by construction (<see cref="RunnableQueueEvaluator.ReadLookbackMinutes"/>: long enough to hold the cadence-scaled fallback window and to show the cadence).
    /// </para>
    /// </summary>
    Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Client Timeouts alert's read (#5640) over <c>attention_events</c> and the collection log, for the last
    /// <paramref name="lookbackMinutes"/> minutes.
    /// <para>
    /// <b>What comes back.</b> (1) Every SUCCESSFUL attention collector run time, from the collection log
    /// (<c>collector_name = 'attention'</c>, <c>status = 'SUCCESS'</c>), newest first: a quiet run writes no row to
    /// <c>attention_events</c>, so the log is the only proof the collector ran. (2) The <c>count</c> rows with their own
    /// <c>collection_time</c>: each holds the exact attentions since the prior count row. (3) The <c>sample</c> rows
    /// counted per (collection_time, database_name, client_app_name): the ring buffer's kept events, detail and never the
    /// total. (4) The top 5 statement fingerprints (with one sample text each), databases and client applications by
    /// sampled events over the lookback.
    /// </para>
    /// <para>
    /// <b>Dumb by contract.</b> No threshold, no covered span and no window rule is applied here: the engine grades with
    /// <see cref="AttentionEvaluator.Read"/>. A server with no runs and no rows comes back as
    /// <see cref="AttentionWindow.Empty"/>, never null. The floor is the same naive-UTC parameter style the other reads use;
    /// both stores keep microseconds. <paramref name="lookbackMinutes"/> is passed so the read's cutoff and the evaluator's
    /// fallback are one number by construction (<see cref="AttentionEvaluator.ReadLookbackMinutes"/>).
    /// </para>
    /// </summary>
    Task<AttentionWindow> GetAttentionWindowAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The server's Client Timeouts baseline (#5736): the p99.9 of its 3-minute average attention rate over the
    /// <see cref="AttentionBaselineMath.LookbackDays"/> days before <paramref name="nowUtc"/> (naive UTC), or null when it has under a day of capture.
    /// Reads the per-minute buckets of <c>AttentionWindowSql.BaselineMinutes</c> (the definition of <c>tools/attention-rate-measure.sql</c>), bounded
    /// by server and time, and hands them to <see cref="AttentionBaselineMath.Compute"/>. A heavy read: the engine caches the answer for
    /// <see cref="AttentionBaselineMath.RefreshHours"/> hours, so this runs about once a day per server.
    /// </summary>
    Task<AttentionBaseline?> GetAttentionBaselineAsync(
        string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// Currently-running queries over <paramref name="thresholdMinutes"/> elapsed, longest first,
    /// from the LATEST collection snapshot only (and only if that snapshot is under 10 minutes
    /// old — a stale store must not alert). Mirrors Lite's read exactly: user sessions only
    /// (session_id &gt; 50), the five opt-out noise filters, rows in <paramref name="excludedDatabases"/>
    /// removed (exact, case-insensitive; rows with no database name always pass), capped at
    /// <paramref name="maxResults"/> (clamped 1–1000) — in that order.
    /// <para>
    /// Since #3653 (A5, Q5) the <paramref name="exclusions"/> knob is applied IN THE READ, ahead of the row
    /// cap, because the sessions it removes are the longest-running on the server by construction and would
    /// otherwise fill the cap on every sweep (see <see cref="LongRunningQueryExclusions"/>). Since #3742 the
    /// database list is applied the same way, in the same statement, for the same reason: it was dropped
    /// client-side AFTER the cap on both SKUs, so an excluded database whose sessions were the five longest
    /// consumed the page and the alert came back short or empty while matches existed. The result carries how
    /// many candidates each removed — the knob's two arms and the database list as a third count — so the fire
    /// payload can show what the page does not. <see cref="LongRunningQueryExclusions.None"/> with an empty
    /// database list reads exactly as the pre-knob read did.
    /// </para>
    /// <para>
    /// <b><paramref name="orderByCpu"/> (#5641, after review).</b> False (the default) is the long-running order,
    /// longest elapsed first. True ranks the same rows by CPU time first (NULL last), then elapsed, then session id,
    /// ahead of the cap, so a caller that wants the heaviest CPU consumers (the Runnable Queue card) gets them even when
    /// longer-elapsed blocked requests would fill the cap. It sits ahead of the token (CA1068); callers that pass the token positionally name it.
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
    /// The latest free space per distinct volume (mount point), worst (lowest free %) first, for
    /// the low-disk alert. Files on the same volume share one row (MAX total / MIN free); volumes
    /// with no mount point are excluded, so Azure SQL DB yields an empty list. Threshold
    /// evaluation stays engine-side (<see cref="AlertContextBuilders.GetBreachedVolumes"/>).
    /// </summary>
    Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Per-file size, growth over <paramref name="lookbackMinutes"/>, and the volume each file sits on (#2349).
    ///
    /// <para>One read serves both gates the file-growth alert applies — a RISE (this file grew N MB) and a
    /// LEVEL (this file is N% of its volume) — because the store already holds the time series and computing
    /// the rise there costs one more join rather than per-file state the engine would have to keep, persist
    /// and expire.</para>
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
    /// The tempdb files of the newest <c>database_size_stats</c> collection (database_id 2), with each file's growth settings and the
    /// volume's free space from the same collection, for the TempDB Growth Won't Fit alert (#8882). Empty when the store has no tempdb
    /// rows for this server.
    /// </summary>
    Task<List<TempDbFileInfo>> GetTempDbFilesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The newest pvs_stats snapshot's per-database persistent version store state, for the
    /// PVS-pressure alert (#1984) — ADR-ON databases only (a database that cannot have a PVS
    /// cannot breach), worst (highest PVS %) first. Empty when the server has no ADR databases or
    /// pvs_stats has not collected yet — the check treats both as nothing-to-evaluate, mirroring
    /// the low-disk alert's empty-on-Azure convention. Threshold evaluation stays engine-side
    /// (<see cref="AlertContextBuilders.GetBreachedPvsDatabases"/>).
    /// </summary>
    Task<List<PvsPressureInfo>> GetPvsPressureAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Currently-running Agent jobs whose duration is at least <paramref name="multiplier"/>x
    /// their historical average, worst (highest % of average) first, capped at 5, from the LATEST
    /// running_jobs snapshot only. Jobs averaging under 60 seconds are excluded (noise floor) —
    /// mirroring Lite's read exactly.
    ///
    /// <para>#10165: when <paramref name="maxMinutes"/> is above zero, a running job whose current run is at least that many minutes is returned
    /// too, whatever its multiple, provided it has at least one successful run in its history (an average above zero). That condition keeps a
    /// job that never ends, with no successful run to average, out of the read. 0 is off, and the read is then the multiplier's alone.</para>
    ///
    /// <para>#1812: the latest snapshot is only evidence when it is FRESH. Implementations compare
    /// MAX(collection_time) against <see cref="AnomalousJobsResult.MaxSnapshotAge"/> at the server's
    /// effective running_jobs cadence, and return <see cref="AnomalousJobsResult.Stale"/> (no rows,
    /// not fresh) when the snapshot is older — a stopped collector, missed cycles, lost msdb access,
    /// or a store reset must not let a historical snapshot read as NOW.</para>
    /// </summary>
    Task<AnomalousJobsResult> GetAnomalousJobsAsync(
        string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// The databases whose collected state DEVIATES from their expected state in the TWO most recent
    /// collections, for the baseline-deviation database-state alert: a two-sample rule so a restart's
    /// RECOVERY_PENDING / RECOVERING transients (and a standby secondary's per-restore RESTORING flicker)
    /// don't fire unless the condition sticks. The read compares the effective state (STANDBY for a
    /// log-shipping secondary, else <c>state_desc</c>) against the per-database expected-state table and
    /// returns the rows where <c>current != expected</c> in both samples and <c>expected</c> is not the
    /// <see cref="DatabaseStateTokens.Ignore"/> sentinel, each carrying both the current and expected state.
    /// <para>
    /// CONTRACT — the read also AUTO-SEEDS, HEALS and PRUNES: any database in the latest snapshot with no
    /// expected-state row yet gets its current effective state recorded as the first-observation baseline,
    /// EXCEPT the states in <see cref="DatabaseStateTokens.NeverBaselinedSqlList"/> — the integrity ones
    /// (which stay pending so they alert rather than learning the bad state as expected) and the transient
    /// ones (RESTORING / RECOVERING, which stay pending SILENTLY until the database settles, so onboarding
    /// mid-restore cannot learn a state nobody chose). An AUTO-seeded baseline that nonetheless records one
    /// of those states — written by an older build, or by re-baselining a database by hand while it was
    /// mid-something — is HEALED to ONLINE once the database's effective state reaches ONLINE, since such a
    /// row is not a baseline anyone chose and would otherwise make the database deviate by being healthy
    /// (#2189). The heal never touches a user override, and never touches an OFFLINE or STANDBY baseline:
    /// those are steady states, and departing one is a real deviation that must still fire. Auto-baselines
    /// for databases that have dropped off the newest snapshot are pruned (user overrides preserved).
    /// Seeding is idempotent (insert-if-absent) and never overwrites a user override or an existing baseline.
    /// </para>
    /// <para>
    /// Null means NO VERDICT: the store has too little current evidence to judge this pass. Lite returns it
    /// when it holds fewer than two snapshots to compare, or when its newest snapshot is older than the age at
    /// which archival moves rows out of the hot tables. The engine then fires nothing, resolves nothing and
    /// records no read failure, so a database that is active stays active. An empty list is a verdict:
    /// nothing deviates, and an active database that is missing from it is resolved. A host that always has a
    /// verdict (Darling) never returns null.
    /// </para>
    /// <para>
    /// Apart from that no-verdict case this read has no freshness limit, unlike the anomalous-jobs read: a
    /// database-state problem is a standing condition, so a stale "still OFFLINE" snapshot correctly keeps
    /// the alert active (cooldown throttles re-fires) rather than fabricating a recovery.
    /// </para>
    /// </summary>
    Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Forced Query Store plans whose <c>force_failure_count</c> ROSE between the two most recent
    /// collections that carried the plan (#2157) — i.e. the engine is failing to reproduce that plan now.
    ///
    /// <para>The store computes the delta, exactly as <see cref="GetDatabaseStatesAsync"/> returns only
    /// deviating rows: the engine must never see a level. The counter is cumulative AND travels with a
    /// restored database, so a level-based read would alert forever about failures that happened on
    /// hardware the operator may no longer own.</para>
    ///
    /// <para>A counter that DROPPED is an unforce/re-force cycle, not a failure, and is omitted (silent
    /// re-arm). A plan seen for the FIRST time carries no previous sample and is therefore omitted too —
    /// one cycle of delay, deliberately, because "new" is unknowable from a single observation.</para>
    ///
    /// <para>Empty when the store has fewer than two samples for every forced plan. Not freshness-gated,
    /// for the same reason as database state: a failing force is a standing condition, so a stale snapshot
    /// keeps it active rather than fabricating a recovery.</para>
    /// </summary>
    Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The restart and the memory dump rise the store holds for the Instance Restarted and Memory Dumps alerts (#8884). One read of the server's
    /// <c>collector_state</c> rows the identity carriers and <c>cpu_utilization</c> persisted: nothing new is collected for the restart, and the dump stamp
    /// rides the CPU collector's existing round trip. A restart is a start time that moved later while the server name did not (a failover or a
    /// rename is not one). A memory dump rise is a newest dump time later than the previous stamp's. Both are events, so a member is null when the store holds
    /// none. The adapter does not judge age or repeats: the engine does, so the two hosts cannot disagree on them.
    ///
    /// <para>Never throws for an absent row. An engine without the dump view leaves no stamp, and the engine skips Azure SQL Database without reading.</para>
    /// </summary>
    Task<InstanceEventInfo> GetInstanceEventsAsync(
        string serverKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// The severe engine errors the store holds for the Severe Error alert (#8890): the <c>error_reported</c> events the system_health collector stored at or
    /// after <paramref name="collectedSinceUtc"/>, shredded and filtered by the shared <see cref="SevereErrorAlertRule"/>, each event once, oldest first. The read
    /// is bounded by when the collector STORED an event, not by the event's own time, so an event the collector reached late is still judged. The adapter does
    /// not judge repeats: the engine does, so the two hosts cannot disagree on them.
    ///
    /// <para>Never throws for an absent row: a server with no stored event returns an empty list.</para>
    /// </summary>
    Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Wait Pile-up alert's read (#10153) over <c>query_snapshots</c> and the collection log: (1) every SUCCESSFUL <c>query_snapshots</c> collector
    /// run that started in the last <paramref name="lookbackMinutes"/> minutes before <paramref name="now"/>, from the collection log (a run that found no
    /// active request writes no snapshot row, so the log is the only proof it ran); (2) the snapshot rows that were waiting, counted per
    /// (collection_time, trimmed wait_type, database_name), with the monitor's own sessions left out, from <see cref="WaitPileupEvaluator.CountsFloor"/>
    /// on, and none when it is null.
    /// <para>
    /// <b>Dumb by contract.</b> No bar, no wait or database exclusion is applied here: the engine grades with <see cref="WaitPileupEvaluator.Read"/>,
    /// so the two hosts cannot disagree. A server with no runs and no rows comes back as <see cref="WaitPileupWindow.Empty"/>, never null.
    /// <paramref name="lookbackMinutes"/> is passed so the read's floor and the evaluator's fallback are one number
    /// (<see cref="WaitPileupEvaluator.ReadLookbackMinutes"/>). <paramref name="now"/> and <paramref name="windowMinutes"/> are the engine's evaluation
    /// time and window, so the counts floor and the runs <see cref="WaitPileupEvaluator.Read"/> judges are worked out on one clock.
    /// </para>
    /// </summary>
    Task<WaitPileupWindow> GetWaitPileupWindowAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// The Wait Pile-up card's requests (#10153): the rows of the one snapshot collection stamped <paramref name="collectionTimeUtc"/> (naive UTC, as the
    /// window read returned it) whose trimmed wait type is one of <paramref name="waitTypes"/>, with the window read's session rules, longest elapsed first,
    /// at most <paramref name="maxRows"/> for EACH wait type. Rows in <paramref name="excludedDatabases"/> are left out inside the read, with the
    /// <see cref="PerformanceMonitor.Common.DatabaseNamePattern"/> rule the window read applies in C#, so the cap counts only rows the card can show
    /// and one wait type's longest requests cannot crowd out another's (#10752). Read only when the alert fires; the counts on the card come from the
    /// window read. The statement text is the alert's preview length.
    /// </summary>
    Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken = default);
}
