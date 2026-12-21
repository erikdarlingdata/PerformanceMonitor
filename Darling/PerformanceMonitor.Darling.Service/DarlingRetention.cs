/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Daily retention purge for the Darling Postgres store: DELETE-based on any Postgres, <c>drop_chunks</c> on the collector
/// hypertables with TimescaleDB (<c>timescaleAvailable</c>). Horizons are the per-collector <see cref="CollectorScheduleDefaults"/>.
/// Expired rows are not archived.
/// <para>Each sweep writes one run-record to collection_log under <see cref="DarlingObservability.FleetServerId"/>.
/// The DELETE path drains in one-day slices (<see cref="TimeSlicedDeleteSql"/>), safe for compressed chunks.</para>
/// </summary>
public static partial class DarlingRetention
{
    /// <summary>
    /// The base retention window, kept on <see cref="DarlingRetentionHorizons"/> so both apps' daily-summary readers judge a
    /// day against the horizon this purge enforces (#3653).
    /// </summary>
    internal const int DataRetentionBaseDays = DarlingRetentionHorizons.DataRetentionBaseDays;

    /// <summary>collection_log is not a collector. Kept 2x the base window so a run-record outlives the rows it explains (#3653).</summary>
    internal const int CollectionLogRetentionDays = DarlingRetentionHorizons.CollectionLogRetentionDays;

    /// <summary>
    /// #1743: raw collectors whose hypertables serve baselines directly. Their horizon is floored at
    /// <see cref="BaselineMath.BaselineWindowDays"/>. BaselineSupplyTests pins membership (#3653, #3691).
    /// </summary>
    internal static readonly IReadOnlySet<string> BaselineServingRawCollectors = DarlingRetentionHorizons.BaselineServingRawCollectors;

    /// <summary>
    /// The horizon for one collector: clamped at one day (zero would drop the whole table), then floored at
    /// <see cref="BaselineMath.BaselineWindowDays"/> for <see cref="BaselineServingRawCollectors"/> (#1757, #3691).
    /// Pure so BaselineSupplyTests can drive it.
    /// </summary>
    internal static int EffectivePurgeRetentionDays(string collectorName, int resolvedDays)
    {
        var retentionDays = Math.Clamp(resolvedDays, 1, CollectorScheduleDefaults.MaxRetentionDays);
        return BaselineServingRawCollectors.Contains(collectorName)
            ? Math.Max(retentionDays, BaselineMath.BaselineWindowDays)
            : retentionDays;
    }

    /// <summary>True when the collector's target table is a raw relation that TimescaleDB may keep under the gated raw purge (#11043).</summary>
    internal static bool TargetsRawRelation(string collectorName) =>
        CollectorCatalog.All.Any(c => string.Equals(c.Name, collectorName, StringComparison.Ordinal)
            && TimescaleSupport.RawRelations.Contains(c.TargetTable));

    /// <summary>
    /// The days the store keeps this collector's raw rows when the gated raw purge applies (#11043), else null.
    /// <paramref name="gatedRawRelations"/> comes from <see cref="ProbeGatedRawRelationsAsync"/>.
    /// </summary>
    internal static int? RawKeptDays(string collectorName, IReadOnlySet<string> gatedRawRelations)
    {
        var definition = CollectorCatalog.All.FirstOrDefault(c => string.Equals(c.Name, collectorName, StringComparison.Ordinal));
        return definition is not null && gatedRawRelations.Contains(definition.TargetTable)
            ? (int)TimescaleSupport.RawRetentionSpan.TotalDays
            : null;
    }

    /// <summary>
    /// The days the purge keeps <c>query_store_stats</c> raw rows (#9221). The collector is named <c>query_store</c> and defaults
    /// are keyed by collector, so the table name would find none.
    /// </summary>
    internal static int QueryStoreStatsPurgeRetentionDays(IReadOnlyList<ScheduleOverride> overrides)
    {
        var collector = CollectorCatalog.All.Single(c => string.Equals(c.TargetTable, "query_store_stats", StringComparison.Ordinal)).Name;
        return EffectivePurgeRetentionDays(collector, StoreConfigProvider.ResolveFleetRetentionDays(collector, overrides));
    }

    /// <summary>
    /// config_alert_log is a plain <c>config</c> table purged by batched DELETE, kept 90 days with no operator setting.
    /// INSERT-only, so it grows unbounded without a horizon (#1471, #3653).
    /// </summary>
    internal const int AlertHistoryRetentionDays = DarlingRetentionHorizons.AlertHistoryRetentionDays;

    /// <summary>
    /// config.config_command terminal rows are forensics only. The base window, not 90 days, because every live-plan,
    /// actual-plan and active-queries fetch enqueues a row.
    /// </summary>
    internal const int CommandHistoryRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// collect.plan_force_actions, the auto force-plan bot's decision journal, has no other purge path. A year, the longest in
    /// the store: the audit trail of a bot writing to production servers must outlive the metrics behind each decision.
    /// No operator setting.
    /// </summary>
    internal const int PlanForceLedgerRetentionDays = 365;

    /// <summary>
    /// <c>collect.oversized_plan_backlog</c> (#3392) is kept the base window past its last sighting, not its creation, so a plan
    /// still being collected is never pruned. Nothing else prunes it and its rows carry plan XML. No operator setting.
    /// </summary>
    internal const int OversizedPlanBacklogRetentionDays = DataRetentionBaseDays;

    /// <summary>#6977: <c>collect.raw_chunk_interval_reconcile_runs</c> is never read back, so the base horizon is only an operator look-back.</summary>
    internal const int RawChunkIntervalReconcileRunsRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// #3953: the latest-snapshot interval table keeps the detector's 14-day window plus a day, on <c>first_execution_time</c>.
    /// Not a knob. It has no <c>bucket</c> column for the arming gate, so a held purge (#1759) does not hold it.
    /// </summary>
    internal const int QueryStoreIntervalLatestRetentionDays = 15;

    /// <summary>
    /// #3953 (V145): the wide interval table's own horizon, on <c>first_execution_time</c>. 10 days since #5809 so
    /// get_query_store_regressions can read it: the 7-day baseline plus window and the #5541 edge need 9 days 2 hours held.
    /// Not a knob.
    /// </summary>
    internal const int QueryStoreIntervalWideRetentionDays = QueryStoreIntervalPartitions.WideHorizonDays;

    /// <summary>
    /// #3466: fleet-sweep tables keep the base horizon so no sweep document outlives the data it summarizes. Runs and their
    /// children prune on <c>swept_at</c>. Watch items prune on <c>last_seen_at</c>, a sighting and never an evaluation.
    /// </summary>
    internal const int FleetSweepRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// The terminal-status filter for the command purge: the two states <c>ViewerDataService.IsTerminal</c> recognizes.
    /// A <c>pending</c> or <c>in_progress</c> row is never purged, the reaper owns old pending rows.
    /// </summary>
    internal const string TerminalCommandStatuses = "status IN ('succeeded', 'failed')";

    /// <summary>How long a dead personal MCP token (revoked, or past its expiry) stays in <c>config.mcp_personal_token</c> (#8737).</summary>
    internal const int PersonalTokenRetentionDays = DataRetentionBaseDays;

    /// <summary>How long a saved PerfCast projection (#10531), with its hours, consumers and headroom, and a mark of resolved past its last
    /// activity stay in the store. A year covers a projection's lookahead and the checks against it, and v2 reads a saved baseline that old.</summary>
    internal const int PerfCastSavedRetentionDays = 365;

    /// <summary>A token is dead from the earlier of its revocation and its expiry; every row dead before <c>$1</c> goes.</summary>
    internal const string PersonalTokenPurgeSql =
        "DELETE FROM config.mcp_personal_token WHERE least(coalesce(revoked_at, expires_at), expires_at) < $1";

    /// <summary>
    /// config.external_alert_pending (#5654) keeps finished rows the base window. Nothing else bounds it, since a source may
    /// submit up to its per-minute cap indefinitely.
    /// </summary>
    internal const int ExternalAlertRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// Finished-row filter for the external alert queue: all but <c>pending</c> (undelivered) and <c>claimed</c> (may still be
    /// sending). The reaper marks a dead run's claims <c>interrupted</c>, which makes them finished.
    /// </summary>
    internal const string FinishedExternalAlertStatuses = "status NOT IN ('pending', 'claimed')";

    /// <summary>
    /// The purge filter for config.external_alert_state (#5654): a subject that is not firing. A firing row is never purged.
    /// The age column is <c>last_fired_at</c>, which a clear does not move.
    /// </summary>
    internal const string ClearedExternalAlertState = "NOT firing";

    /// <summary>
    /// config.investigation_requests and config.investigation_journal (#5632) keep a year, like
    /// <see cref="PlanForceLedgerRetentionDays"/>, because they record what an agent was asked and answered.
    /// <para>config.investigation_feedback (#5909) cascades from the request. config.investigation_notes,
    /// config.agent_environment_profiles and config.config_threshold_overrides are configuration and never age.</para>
    /// </summary>
    internal const int InvestigationRetentionDays = 365;

    /// <summary>The brief of an investigation request is cleared this long after the request opened (#5632 Phase A); the
    /// rest of the row keeps <see cref="InvestigationRetentionDays"/>.</summary>
    internal const int InvestigationBriefRetentionDays = 90;

    /// <summary>The purge filter for investigation requests: a request that is still open or claimed is never deleted.
    /// Compile-time constant, never user input.</summary>
    internal const string FinishedInvestigationStates = "state NOT IN ('open', 'claimed')";

    /// <summary>Clears the brief of every request opened before the cutoff (<c>$1</c>). A second run clears nothing, so the
    /// purge loop stops.</summary>
    internal const string ClearInvestigationBriefSql =
        "UPDATE config.investigation_requests SET brief = NULL WHERE brief IS NOT NULL AND opened_at < $1";

    /// <summary>Evidence rows (config.investigation_evidence, #5997) are cleared with the brief at
    /// <see cref="InvestigationBriefRetentionDays"/>, except for a request still open or claimed (<see cref="FinishedInvestigationStates"/>).
    /// Capped at <see cref="InvestigationEvidenceBatchRows"/> rows a statement, the drain loop repeats. <c>$1</c> is the cutoff.</summary>
    internal static readonly string ClearInvestigationEvidenceSql =
        "DELETE FROM config.investigation_evidence WHERE evidence_id IN ("
        + "SELECT e.evidence_id FROM config.investigation_evidence AS e "
        + "JOIN config.investigation_requests AS r ON r.request_id = e.request_id "
        + "WHERE r.opened_at < $1 AND r." + FinishedInvestigationStates + $" LIMIT {InvestigationEvidenceBatchRows})";

    /// <summary>The row cap of <see cref="ClearInvestigationEvidenceSql"/>'s statement, also the batchSize the PurgeOneAsync call
    /// for it passes. Evidence is at most 32 KB a row.</summary>
    internal const int InvestigationEvidenceBatchRows = 5000;

    /// <summary>The daily deadlock signature counts (config.investigation_signature_days, V193, #5997) keep this many days: the
    /// 7-day average and the 24-hour count the gate compares need no more, and the rest is a count per day per signature.</summary>
    internal const int InvestigationSignatureDayRetentionDays = 30;

    /// <summary>Deletes every signature day before the cutoff's date (<c>$1</c>). A second run deletes nothing, so the drain loop
    /// stops. The table holds one small row per server, signature and day, so one statement is the whole purge.</summary>
    internal const string PurgeInvestigationSignatureDaysSql =
        "DELETE FROM config.investigation_signature_days WHERE day < $1::date";

    /// <summary>
    /// A change window (config.investigation_change_windows, #9485) goes when it ended before the cutoff (<c>$1</c>) and no
    /// request names it.
    /// </summary>
    internal const string PurgeInvestigationChangeWindowsSql =
        "DELETE FROM config.investigation_change_windows AS w WHERE w.ends_at < $1 "
        + "AND NOT EXISTS (SELECT 1 FROM config.investigation_requests AS r WHERE r.held_window_id = w.window_id)";

    /// <summary>
    /// Row cap for the <see cref="QueryStorePlanMap"/> and <see cref="QueryStoreTextStore"/> prune (#4250). A longer gap drains
    /// in committed batches, never one unbounded delete.
    /// </summary>
    internal const int LivenessTouchedTablePruneRowCap = 300_000;

    /* Each one-day slice is bounded work (see TimeSlicedDeleteSql); the generous 300s per-slice command
       timeout (well above Npgsql's 30s default) is belt-and-suspenders for a slow disk. Slicing is also what
       keeps a large first purge from ever hitting a timeout at all — a single unbounded DELETE could roll
       back on a long backlog and never catch up (retried tomorrow with a day MORE to delete). */
    private const int DeleteTimeoutSeconds = 300;

    /// <summary>
    /// Batch size for a purge statement that is neither time-sliced nor row-capped, so one execution is the whole purge. No real
    /// row count reaches it, so the drain loop does not re-run the statement just to observe zero rows (#3471).
    /// </summary>
    private const int SingleShotStatement = int.MaxValue;

    /// <summary>
    /// Purges every collector table past its <see cref="CollectorScheduleDefaults"/> RetentionDays, plus collection_log,
    /// config_alert_log, terminal config.config_command rows and collect.plan_force_actions past their own horizons.
    /// With <paramref name="timescaleAvailable"/> collector tables use <c>drop_chunks</c> (<see cref="DropChunksSqlFor"/>) with a
    /// DELETE fallback. One failed table is logged as a warning and the sweep continues.
    /// Returns a coarse activity count: rows deleted plus whole chunks dropped (a drop reports no row count).
    /// </summary>
    /// <param name="retentionDaysFor">
    /// Optional resolver for a collector's horizon (fleet-wide overrides). Null, or no override, uses the shared default.
    /// Per-server overrides cannot apply: the purge is per table.
    /// </param>
    /// <returns>
    /// A <see cref="PurgeSummary"/>: tables touched and the activity count, recorded in the sweep's collection_log run-record.
    /// <c>purge_now</c> answers "started" at once and does not return it (#4825).
    /// </returns>
    /// <param name="planContentRetentionDays">
    /// The plan-content horizon (#2316): days a payload-dimension row outlives its last sighting. 0 disables it.
    /// </param>
    /// <param name="livenessTouchedTablePruneRowCap">
    /// Test seam (#4250): the map/text prune row cap, so a live test can drain several batches cheaply.
    /// </param>
    /// <param name="paceWal">
    /// True paces the purge's WAL (#4823) through a <see cref="RetentionWalPacer"/> at half what the checkpoint schedule absorbs.
    /// The daily sweep and <c>purge_now</c> pass true (#4825). False never reads <c>pg_settings</c>.
    /// </param>
    /// <param name="runLabel">
    /// Names the run in its collection_log run-record (#4825). Null (the daily sweep) leaves the text unchanged.
    /// </param>
    /// <param name="collectionPressure">
    /// #5592: on a paced run the drain waits before each batch while collection is behind, pauses after each batch for its own
    /// run time, and stops at a batch boundary after <paramref name="wallBudget"/>. Null, or an unpaced run, does none of that.
    /// </param>
    /// <param name="wallBudget">
    /// Wall time a pass with a <paramref name="collectionPressure"/> may run. Null takes <see cref="RetentionCollectionYield.DefaultWallBudget"/>.
    /// </param>
    /// <param name="queryTextPruneGate">
    /// The once-per-24-hours rule for the <c>collect.query_store_text</c> prune. Null prunes on every pass.
    /// </param>
    /// <param name="livenessAdopt">
    /// Where the adopt step is in each liveness table (<see cref="LivenessAdoptState"/>), so a pass resumes from the last key,
    /// also after a restart. Null starts every table at its first key.
    /// </param>
    /// <param name="sightings">
    /// The query-tag sightings buffer (#10224). Its seen cache is cleared before the pass moves expired sightings and again when
    /// the move ends, so a moved identity is inserted again by its next sighting. Null clears nothing.
    /// </param>
    public static async Task<PurgeSummary> PurgeAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, ILogger? logger, CancellationToken cancellationToken,
        Func<string, int>? retentionDaysFor = null, int planContentRetentionDays = 0,
        int livenessTouchedTablePruneRowCap = LivenessTouchedTablePruneRowCap, bool paceWal = false,
        string? runLabel = null, ICollectionPressure? collectionPressure = null, TimeSpan? wallBudget = null,
        QueryTextPruneGate? queryTextPruneGate = null, LivenessAdoptState? livenessAdopt = null,
        QueryTagSightingBuffer? sightings = null)
    {
        /* #10112: the hourly relation-size measurement waits while a purge runs. */
        using var maintenanceBusy = StoreMaintenanceBusy.Enter();
        /* One pacer per run, its rate read once from the store's own checkpoint settings before the first
           table is touched. */
        var walPacer = paceWal ? await RetentionWalPacer.CreateAsync(postgres, logger, cancellationToken) : null;

        /* #5592: the pass's yield rule rides on the pacer, so every paced batch finds it. The budget starts here. */
        if (walPacer is not null && collectionPressure is not null)
        {
            walPacer.Yield = new RetentionCollectionYield(
                collectionPressure, wallBudget ?? RetentionCollectionYield.DefaultWallBudget, logger);
        }

        return await PurgeWithPacerAsync(
            postgres, timescaleAvailable, logger, cancellationToken, retentionDaysFor, planContentRetentionDays,
            livenessTouchedTablePruneRowCap, walPacer, runLabel, queryTextPruneGate, livenessAdopt, sightings);
    }

    /// <summary>
    /// The sweep behind <see cref="PurgeAsync"/> with its <see cref="RetentionWalPacer"/> supplied (null runs unpaced), so a test
    /// can pass a tiny rate and a delay that does not sleep (#4823). <paramref name="nowUtc"/> is the instant every cutoff is
    /// taken from (the wall clock when null).
    /// </summary>
    internal static async Task<PurgeSummary> PurgeWithPacerAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, ILogger? logger, CancellationToken cancellationToken,
        Func<string, int>? retentionDaysFor = null, int planContentRetentionDays = 0,
        int livenessTouchedTablePruneRowCap = LivenessTouchedTablePruneRowCap, RetentionWalPacer? walPacer = null,
        string? runLabel = null, QueryTextPruneGate? queryTextPruneGate = null, LivenessAdoptState? livenessAdopt = null,
        QueryTagSightingBuffer? sightings = null, DateTime? nowUtc = null)
    {
        /* No state handed in: one for this pass alone, from the first key of every table, kept in memory only. */
        livenessAdopt ??= new LivenessAdoptState(
            LivenessAdoptState.DefaultSliceKeys, LivenessAdoptState.DefaultSliceKeysFloor, LivenessAdoptState.DefaultBudget,
            LivenessAdoptState.DefaultSliceTimeoutSeconds);

        /* Clamp at the destructive sink, like retentionDaysFor's clamp below (review catch): the value
           arrives pre-clamped only when a store read succeeded and ApplyToConfig ran. On a
           store-unreachable boot the worker passes darling.json's RAW value, and a file value of 1-6
           would prune plan content below the [7,365] contract — the failure direction is data loss, so
           the sink does not trust its callers. */
        planContentRetentionDays = StoreConfigProvider.ClampPlanContentRetentionDays(planContentRetentionDays);

        var sw = Stopwatch.StartNew();
        var tablesPurged = 0;
        var totalRowsDeleted = 0;
        var totalChunksDropped = 0;
        var tablesFailed = 0;

        /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
        var utcNow = DateTime.SpecifyKind(nowUtc ?? DateTime.UtcNow, DateTimeKind.Unspecified);

        /* Decide which raw relations leave this sweep on what the store's own catalogs say, not on the worker's
           _timescaleAvailable latch: the raw relations that are HYPERTABLES here belong to the service-triggered
           gated purge (#4299), which drops their chunks and holds them for exactly the reason the gate exists.
           The latch can read false while those hypertables are present (setup failed after CREATE EXTENSION
           already succeeded elsewhere, or a prior pass's failure was transient), and a sweep that trusted it
           would DELETE held rows. A raw table that is a plain table, in a database that carries the extension
           row but never converted it (a store run without TimescaleDB whose database was cloned from a template
           that carries the extension, or a conversion that failed), has no chunks for that purge to drop, so it
           takes the DELETE below like any plain table: that DELETE is the only purge its rows ever get. Fail
           toward keeping rows: a probe that cannot answer keeps all three raw relations out of this pass rather
           than guessing, logged once (not once per table). */
        var gatedRawRelations = await ProbeGatedRawRelationsAsync(postgres, logger, cancellationToken);

        try
        {
            var queryStatsSummaryDays = EffectivePurgeRetentionDays(
                "query_stats",
                retentionDaysFor?.Invoke("query_stats")
                    ?? (CollectorScheduleDefaults.All.TryGetValue("query_stats", out var queryStatsSchedule) ? queryStatsSchedule.RetentionDays : DataRetentionBaseDays));
            /* #10030: the Query Heatmap's built hours that start before this pass's raw query_stats cutoff are marked not whole BEFORE the loop reaches
               raw query_stats and again right AFTER its delete (a build that committed while the delete ran). The purge's raw DELETE never touches the
               hour ledger (ninety days), so a built hour left standing would read as whole over raw rows that are gone, and the prune below is gated on the
               wall budget and time-bounded, so it may not run. The marks are direct statements outside that gate, kept out of the table counts, and run
               only where raw query_stats is a plain table (the condition of the prune). Failure-isolated like every sibling. */
            async Task MarkHeatmapHoursPurgedAsync()
            {
                if (gatedRawRelations.Contains("query_stats"))
                {
                    return;
                }

                try
                {
                    await QueryHeatmapHourly.MarkPurgedAsync(postgres, utcNow.AddDays(-queryStatsSummaryDays), cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogWarning(ex, "Retention purge: marking the query heatmap's purged hours failed: {Message}", ex.Message);
                    tablesFailed++;
                }
            }

            await MarkHeatmapHoursPurgedAsync();
            foreach (var definition in CollectorCatalog.All)
            {
                if (!CollectorScheduleDefaults.All.TryGetValue(definition.Name, out var schedule))
                {
                    /* Impossible while the retention coverage test holds — belt-and-suspenders so schedule
                       drift degrades to a loud warning (and a WARNING run-record) instead of killing the sweep. */
                    logger?.LogWarning("Retention purge: no schedule entry for '{Collector}' — {Table} was not purged",
                        definition.Name, definition.TargetTable);
                    tablesFailed++;
                    continue;
                }

                /* Clamp at the destructive sink (never purge with a horizon under 1 day), then the baseline
                   floor for the raw hypertables that SERVE BASELINES directly — SQL Server's cpu/file-io pair
                   (#1757's shape) and the PostgreSQL-target four (#3691). EffectivePurgeRetentionDays carries
                   the full argument; it is the seam the tests drive. */
                var retentionDays = EffectivePurgeRetentionDays(
                    definition.Name, retentionDaysFor?.Invoke(definition.Name) ?? schedule.RetentionDays);

                /* #1784: this sweep and the tiered retention POLICY drop the same chunks, but only the policy
                   was coverage-gated. On a store where the #1680 gate is deliberately holding that policy —
                   because the rollup does not reach back over raw's history — this path dropped those very
                   chunks at the catalog horizon anyway, destroying exactly the uncovered history the gate
                   exists to protect. The gate was not bypassed by a bug in the gate; it was bypassed by an
                   older path that never learned the invariant.

                   So the same predicate now guards both. It is binary rather than a clamped cutoff because
                   drop_chunks can only remove the OLDEST chunks, and when coverage lags those ARE the
                   uncovered ones — there is no cutoff that drops the covered tail while sparing the uncovered
                   head. NOT an outright exclusion of tiered tables either: the moment coverage reaches back,
                   the normal horizon applies again, so a never-armed policy cannot mean unbounded growth. */
                /* #4427: the three raw relations (membership from TimescaleSupport.RawRelations itself,
                   never a copied list) leave this sweep's drop path entirely where they are hypertables. The
                   floor-only check just BELOW (IsTieredDropSafeAsync/IsRawTierDropSafeAsync) compares each
                   rollup's OLDEST bucket against raw's oldest row, so it reads Covered even when a hole sits
                   INSIDE the covered span — an outage seam the repair hasn't reached, a range the repair
                   deferred, a failed repair. The service-triggered purge (#4299) already owns these three
                   tables with the full gate (a fresh Covered verdict, a current repair epoch, a resolvable
                   successor, and a clean interior-hole scan — DarlingWorker.TriggerRawPurgeCoreAsync); this
                   sweep must not re-decide the same drop with a weaker check, or it defeats the very gate the
                   hold exists to protect. Counted as neither purged nor failed — nothing here failed, and the
                   rows are exactly where the gated purge (or a still-running repair) means them to be; the
                   dimension GC below stays safe regardless, since its cutoff is measured from the oldest
                   surviving digest-carrying fact row. A raw relation the probe did not list is a plain table
                   by construction, whether or not the database carries the extension row: no rollup covers
                   it, so the coverage gate below would hold it for good (IsRawTierDropSafeAsync answers "not
                   safe" with no aggregate to measure), and it has no chunks for drop_chunks to drop. It goes
                   straight to the time-sliced DELETE, the way a catalog entry that stays a plain table does,
                   whichever way the worker's timescaleAvailable latch reads. Because the skip runs first, no
                   raw hypertable reaches the coverage gate or drop_chunks either, so IsTieredDropSafeAsync
                   sees only the non-raw tiered tables, and in plain-PostgreSQL mode it is skipped by its own
                   timescaleAvailable guard. */
                if (gatedRawRelations.Contains(definition.TargetTable))
                {
                    logger?.LogInformation(
                        "Retention purge for {Table} is owned by the service-triggered, gated raw purge (#4299); the sweep does not drop it.",
                        definition.TargetTable);
                    continue;
                }

                var plainRawRelation = TimescaleSupport.RawRelations.Contains(definition.TargetTable);

                /* The two hypertable steps, the coverage gate and drop_chunks, are for relations that can be hypertables; a plain
                   raw relation skips both and takes the DELETE below. */
                if (!plainRawRelation)
                {
                    if (timescaleAvailable && !await IsTieredDropSafeAsync(postgres, definition.TargetTable, logger, cancellationToken))
                    {
                        logger?.LogWarning(
                            "Retention purge SKIPPED for {Table}: its rollup does not yet cover the oldest rows, so dropping would delete history no aggregate holds. Resumes by itself once a backfill extends coverage.",
                            definition.TargetTable);

                        /* Those rows are still there past their horizon — which is fine for the dimension GC
                           below (#1795): its cutoff is MEASURED from the oldest surviving digest-carrying fact
                           row, so held history bounds the GC instead of deferring it. */
                        continue;
                    }

                    /* #5640: a catalog entry that stays a plain table has no chunks to drop, so on a TimescaleDB store it takes
                       the same time-sliced DELETE a plain-PostgreSQL store runs, straight away, instead of a drop_chunks call
                       that fails and warns once per sweep before falling back. The attention table is not one of them since
                       #8967: it is a hypertable on a TimescaleDB store, so it takes drop_chunks here, and it still falls back to
                       the DELETE below while it is a plain table. The swapped-out collect.attention_events_legacy table is not in
                       the catalog, so no sweep purges it: the copy that empties it drops it. */
                    if (timescaleAvailable && !definition.StaysPlainTable)
                    {
                        var (outcome, dropped) = await DropChunksOneAsync(
                            postgres, definition.TargetTable, retentionDays, logger, cancellationToken);
                        if (outcome == DropChunksOutcome.Dropped)
                        {
                            tablesPurged++;
                            totalChunksDropped += dropped;

                            /* #8549: the oldest-run rollup is dropped with the raw chunks it summarizes, at the same horizon. */
                            if (string.Equals(definition.TargetTable, "job_history", StringComparison.Ordinal))
                            {
                                await DropJobHistoryOldestDailyAsync(postgres, retentionDays, logger, cancellationToken);
                            }

                            continue;
                        }

                        if (outcome == DropChunksOutcome.GaveWay)
                        {
                            /* #9102: another session held a lock on one of the expired chunks through every try (warned). The
                               table is a hypertable and its chunks are whole, so the DELETE below is not for it: the next pass
                               drops them. Counted as neither purged nor failed. */
                            continue;
                        }

                        /* drop_chunks failed (warned) — most likely this one table failed hypertable
                           conversion and is still plain. Fall back to the extension-free DELETE so the
                           table still honors its horizon instead of growing unbounded. */
                    }
                }

                var deleted = await PurgeOneAsync(
                    postgres, definition.TargetTable, DeleteSqlFor(definition),
                    utcNow.AddDays(-retentionDays), logger, cancellationToken,
                    pacer: walPacer);
                if (string.Equals(definition.TargetTable, "query_stats", StringComparison.Ordinal))
                {
                    await MarkHeatmapHoursPurgedAsync();
                }

                if (deleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += deleted.Value;
                }
                else
                {
                    tablesFailed++;

                    /* Both paths failed for this table, so its rows are still there past their horizon.
                       The dimension GC below stays safe anyway (#1795): its cutoff is measured from the
                       oldest surviving digest-carrying fact row, which those rows ARE. */
                }
            }

            /* #9349: the object usage chain tables are derived from index_object_stats and follow ITS horizon, the one the loop above
               resolved for it (a per-collector override included), so a derived row never outlives the raw rows it was computed from.
               The closed rows of collect.object_usage_runs go in the same call (a plain table, so by the time-sliced DELETE). */
            var objectUsageChain = await PurgeObjectUsageChainAsync(
                postgres, timescaleAvailable, retentionDaysFor, utcNow, logger, cancellationToken, walPacer);
            tablesPurged += objectUsageChain.TablesPurged;
            totalRowsDeleted += objectUsageChain.RowsDeleted;
            totalChunksDropped += objectUsageChain.ChunksDropped;
            tablesFailed += objectUsageChain.TablesFailed;

            /* The widest effective fact retention of the two dim-feeding tables, resolved once for the pass through the same
               resolver the fact purge above uses. The sightings horizon below is never narrower than it, and the payload
               dimension GC at the end of the pass builds its cutoffs from it. */
            var widestFactRetentionDays = WidestDimensionFactRetentionDays(retentionDaysFor);

            /* collect.query_tag_sightings (#5977): a sighting is the record of a query key (or caller) seen in the rows of a
               collector that writes sightings, so it is kept as long as the longest raw retention of any such collector and no
               longer (#9705). The writers are the definitions that override DescribeQueryTagSightings (ICollectorSchemaInfo.
               WritesQueryTagSightings), not only the two with payload dimensions, and each retention resolves through the same
               resolver the fact purge uses, so a retention raised on any writer keeps its keys tagged as long as its rows. The
               horizon is never narrower than widestFactRetentionDays (QueryTagSightingsRetentionDays). last_seen is
               NOT NULL and defaulted, so no row can slip past the horizon by never being stamped. A plain re-sighting leaves the row
               as it is and moves the key's last-seen in collect.query_tag_sighting_stamps (QueryTagSightingStamps, #10099), so each
               slice first restamps its live keys, chunk by chunk (RestampLiveSightingsAsync): a row whose stamp is at or past the cutoff
               takes the stamp and leaves the range, and the move gives the slim row of any other key the later of its two times. A live
               key's stamp trails by at most QueryTagSightingWriter.ReSightingRefreshWidth (6 hours, #9456) plus its backdate, against a
               cutoff at least a day back, so a live key is never purged. A slice that moved rows then deletes the stamps below the point
               it moved through (PruneSql), which holds the stamp table to the keys that still have a sighting row. Only this table and its stamps are aged: the
               tags, assignments and rules are configuration and the map is rebuilt from them, so retention never touches
               them. The cutoff is bound like the external alert purge below (the store's sessions are pinned to UTC).
               Failure-isolated like every sibling. */
            /* #9705: the statement that deletes a slice of sightings also appends their slim rows (QueryTagSlimSightings.MoveSliceSql), one
               INSERT ... SELECT per slice over the rows the DELETE returned, so the move has the purge's pacing and time budget and no
               sighting is deleted without its slim row. A probe finds each slice and the move takes its bounds as parameters
               (ExecuteSightingsMoveSliceAsync), and the DELETE inside the move runs under #9796's scan setting so it plans as a bitmap heap
               scan. #9956: a drain starts where the last slice moved through while that bound holds (ReadSightingsDrainStartAsync), caps
               its slices by rows over a backlog, and stops at its share of the pass's budget (SightingsDrainBudgetShare). */
            /* #10224: the writer's seen cache holds identities whose sighting row it knows is there, so it is cleared before the pass
               moves any row and again when the move ends, however it ends: a move that finishes, one that fails (PurgeOneAsync reports
               it and returns null) and one that is cancelled or hits a fault the table's isolation does not catch all leave the cache
               empty, so an identity learned while the move ran is never held across it. A flush that straddles either clear learns
               nothing (QueryTagSightingSeenCache.Clear). An identity the pass moved out is then probed and inserted again by its next
               sighting. The clear reads and writes no store, so it cannot throw over the exception that ended the move. */
            sightings?.InvalidateSeen();
            int sightingsRetentionDays;
            int? sightingsDeleted;
            try
            {
                sightingsRetentionDays = QueryTagSightingsRetentionDays(widestFactRetentionDays, retentionDaysFor);
                sightingsDeleted = await PurgeOneAsync(
                    postgres, "collect.query_tag_sightings",
                    QueryTagSlimSightings.MoveSliceSql,
                    utcNow.AddDays(-sightingsRetentionDays), logger, cancellationToken,
                    pacer: walPacer,
                    sliceStatement: (sliceConnection, sliceCutoff, sliceLowerBound, sliceToken) =>
                        ExecuteSightingsMoveSliceAsync(sliceConnection, sliceCutoff, sliceLowerBound, logger, sliceToken),
                    sliceDrainStart: ReadSightingsDrainStartAsync,
                    sliceDrainBudgetShare: SightingsDrainBudgetShare);
            }
            finally
            {
                sightings?.InvalidateSeen();
            }

            if (sightingsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += sightingsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.query_tag_sightings_slim (#9705): a slim row goes when no usage row its key could tag is left
               (QueryTagSlimSightingsRetentionDays). It runs after the move above, so a row moved in this pass that is already past the
               slim horizon goes in this pass too. Failure-isolated like every sibling. */
            var slimSightingsDeleted = await PurgeOneAsync(
                postgres, QueryTagSlimSightings.Table,
                TimeSlicedDeleteSql(QueryTagSlimSightings.Table, "last_seen"),
                utcNow.AddDays(-QueryTagSlimSightingsRetentionDays(sightingsRetentionDays)), logger, cancellationToken,
                pacer: walPacer);
            if (slimSightingsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += slimSightingsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collection_log retention. Since V23 it is a TimescaleDB hypertable (converted DIRECTLY by the V23
               migration — it is NOT in CollectorCatalog.All, so the loop above skips it), so with Timescale it
               purges via drop_chunks in O(1) — no DELETE churn — at its own 2x horizon (CollectionLogRetentionDays).
               On plain PostgreSQL, or if its hypertable conversion failed, it falls back to the batched DELETE so
               the horizon is ALWAYS honored. Failure-isolated like every sibling. The FleetServerId=0 retention
               run-record sentinel is a genuine collection_log row and lives in a chunk normally. */
            var logTakesDelete = true;
            if (timescaleAvailable)
            {
                var (logOutcome, droppedLog) = await DropChunksOneAsync(
                    postgres, "collection_log", CollectionLogRetentionDays, logger, cancellationToken);
                if (logOutcome == DropChunksOutcome.Dropped)
                {
                    tablesPurged++;
                    totalChunksDropped += droppedLog;
                    logTakesDelete = false;
                }
                else if (logOutcome == DropChunksOutcome.GaveWay)
                {
                    /* #9102: a lock holder kept the expired chunks through every try (warned). They are whole chunks of a
                       hypertable, so the next pass drops them and no DELETE runs in their place. */
                    logTakesDelete = false;
                }

                /* drop_chunks failed (warned) — most likely collection_log's conversion failed and it is still
                   plain. Fall through to the extension-free DELETE so it still honors its horizon. */
            }

            if (logTakesDelete)
            {
                var logDeleted = await PurgeOneAsync(
                    postgres, "collection_log", TimeSlicedDeleteSql("collection_log", "collection_time"),
                    utcNow.AddDays(-CollectionLogRetentionDays), logger, cancellationToken,
                    pacer: walPacer);
                if (logDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += logDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }
            }

            /* #3953: the latest-snapshot interval table, at its own 15-day horizon on first_execution_time (the
               monitored clock the table partitions on). The row-capped batched DELETE (#5569); the
               table is a plain heap until its hypertable conversion lands, and drop_chunks joins this block then,
               in collection_log's shape above (the ctid row cap below is plain-heap only, #1564; a hypertable
               conversion has to retire it). Its pending-replay rows go at the same horizon: a batch still
               pending after 15 days can no longer reach a window the table serves, and a removed server's rows
               would otherwise stay forever. Failure-isolated like every sibling. */
            /* #5569: row-capped and adaptive, not one whole-day slice. A day of this table is millions of
               rows, so the slice form's single DELETE passed the command timeout on a large store, rolled
               back, and the next pass picked the same doomed day. The capped form commits per batch, halves
               its cap on a timeout, and orders by the first_execution_time btree (V153), so progress
               survives a timeout and the next pass resumes at the oldest remaining rows. The table is a
               plain heap, so the ctid cap is safe (the plan dimension's reasoning, RowCappedDeleteSql). */
            /* The statement below is illustrative: PurgeOneAsync's adaptive path ignores deleteSql and
               rebuilds the cursored form per attempt (CursoredRowCappedDeleteSql), against this same
               schema-qualified table. */
            /* #5571: the table is now PARTITIONED by day (V172), so the row-capped purge above targets the renamed
               pre-partitioning table `collect.query_store_interval_latest_legacy` BY NAME, never the parent: a ctid
               repeats across partitions, so `ctid IN (SELECT ctid ...)` against the parent can delete live rows of
               another day. Whole expired days (and the legacy table once it is bounded below the cutoff) are DROPPED,
               by the same code the hourly step runs, and the DEFAULT partition gets a plain DELETE. All of that is
               PurgeIntervalTableAsync. */
            var intervalLatestPartitions = await PurgeIntervalTableAsync(
                postgres, QueryStoreIntervalPartitions.Latest, utcNow, logger, walPacer, cancellationToken);
            tablesPurged += intervalLatestPartitions.Purged;
            totalRowsDeleted += intervalLatestPartitions.RowsDeleted;
            tablesFailed += intervalLatestPartitions.Failed;
            var intervalPendingDeleted = await PurgeOneAsync(
                postgres, QueryStoreIntervalLatest.PendingTableName,
                TimeSlicedDeleteSql("collect." + QueryStoreIntervalLatest.PendingTableName, "recorded_at"),
                utcNow.AddDays(-QueryStoreIntervalLatestRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (intervalPendingDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += intervalPendingDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* #3953 (V145): the WIDE interval table beside V143's, at its own 10-day horizon
               (QueryStoreIntervalWideRetentionDays) on first_execution_time — a shorter horizon than V143's 15
               days. Same batched-DELETE shape, same pending-replay horizon reasoning, failure-isolated like every
               sibling. The purge deletes row by row on first_execution_time, so the table floor the read gate
               checks (MIN(first_execution_time)) advances as it runs, and reads below raw's floor stop 26 h
               above it (L = max(window start, filled_since, table floor + 26 h, the purge-edge margin)). The floor
               read is not free right after a big row delete, though: it walks past every not-yet-marked dead index
               entry (#5581). After #5571 those entries live only in the legacy table and the DEFAULT partition
               (a dropped day partition takes its indexes with it), and QueryStoreIntervalFloorWarmUp pays the walk
               at the end of this pass when PurgeIntervalTableAsync's result says it deleted rows or failed. */
            /* #5569: the same row-capped adaptive drain as the latest table above, for the same reason (a
               whole day of the wide table timed out on every pass and removed nothing). */
            /* The statement below is illustrative: PurgeOneAsync's adaptive path ignores deleteSql and
               rebuilds the cursored form per attempt (CursoredRowCappedDeleteSql), against this same
               schema-qualified table. */
            /* #5571: partitioned by day (V171); see the latest table above. The legacy-named row-capped purge, the
               partition drops and the DEFAULT delete are PurgeIntervalTableAsync. */
            var intervalWidePartitions = await PurgeIntervalTableAsync(
                postgres, QueryStoreIntervalPartitions.Wide, utcNow, logger, walPacer, cancellationToken);
            tablesPurged += intervalWidePartitions.Purged;
            totalRowsDeleted += intervalWidePartitions.RowsDeleted;
            tablesFailed += intervalWidePartitions.Failed;
            var intervalWidePendingDeleted = await PurgeOneAsync(
                postgres, QueryStoreIntervalWide.PendingTableName,
                TimeSlicedDeleteSql("collect." + QueryStoreIntervalWide.PendingTableName, "recorded_at"),
                utcNow.AddDays(-QueryStoreIntervalWideRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (intervalWidePendingDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += intervalWidePendingDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config_alert_log (the fired-alert history) is a plain config-schema registry table, never a
               hypertable, so it purges via the same batched DELETE as collection_log — on its alert_time
               column, at the AlertHistoryRetentionDays horizon. INSERT-only (PgAlertHistoryStore) with no
               other purge path, so without this it grows unbounded (the #1471 findings-cleanup class of bug).
               Failure-isolated like every sibling: a failed statement is warned + counted, the sweep goes on. */
            var alertLogDeleted = await PurgeOneAsync(
                postgres, "config_alert_log", TimeSlicedDeleteSql("config_alert_log", "alert_time"),
                utcNow.AddDays(-AlertHistoryRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (alertLogDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += alertLogDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config.config_command (the imperative command queue) — the backstop the viewer's per-command
               cleanup already ASSUMED existed ("the service-side purge is the backstop",
               ViewerDataService.RunTestConnectAsync) but which nothing implemented (#1651). The viewer deletes
               its own row for exactly four self-cleaning flows, best-effort with the exception swallowed; every
               other command type (pause/resume, snapshot_now, analyze_now, purge_now, the enable/firewall
               verbs, collector toggles, anything from MCP or the CLI) left a terminal row and its result_json
               behind forever, as did those four whenever the delete failed or the viewer died mid-poll.
               SCHEMA-QUALIFIED deliberately: unlike collection_log / config_alert_log (created bare, so they
               live in `collect` under search_path = collect, config, public), this table really is in `config`,
               and a bare name here would resolve to a nonexistent collect.config_command — a purge that fails
               every night into a warning nobody reads. Keyed on created_at (NOT NULL, so no row can slip past
               the horizon by never being stamped) and filtered to terminal rows, never a live command.
               Failure-isolated like every sibling. */
            var commandsDeleted = await PurgeOneAsync(
                postgres, "config.config_command",
                TimeSlicedDeleteSql("config.config_command", "created_at", TerminalCommandStatuses),
                utcNow.AddDays(-CommandHistoryRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (commandsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += commandsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config.mcp_personal_token (#8737): a token stays PersonalTokenRetentionDays after it died, that is after the earlier of its
               revocation and its expiry, so the list still shows what ended and why. Live rows are never touched. One statement: the table
               holds a few rows per person. Schema-qualified like config.config_command. The owner-only triggers pass this, because the
               purge runs on the owner connection. Failure-isolated like every sibling. */
            var personalTokensDeleted = await PurgeOneAsync(
                postgres, "config.mcp_personal_token", PersonalTokenPurgeSql,
                utcNow.AddDays(-PersonalTokenRetentionDays), logger, cancellationToken,
                batchSize: SingleShotStatement, pacer: walPacer);

            /* config.perfcast_saved_projections and config.perfcast_problem_marks (V338, #10531): a saved projection goes
               PerfCastSavedRetentionDays after it was saved, its hours, consumers and headroom with it (ON DELETE CASCADE), and a mark goes
               that long after its last activity. One statement each: a server holds a few saved projections and marks. Failure-isolated
               like every sibling. Their columns are timestamptz, so the cutoff binds with a UTC kind (timestamptz), the way the slim
               sightings slice binds the bound it moved through: a naive cutoff binds as timestamp, which PostgreSQL reads in the session TimeZone. */
            var perfCastCutoff = DateTime.SpecifyKind(utcNow.AddDays(-PerfCastSavedRetentionDays), DateTimeKind.Utc);
            foreach (var (table, sql) in new[]
            {
                (PerfCastSavedProjectionStore.Table, PerfCastSavedProjectionStore.PurgeProjectionsSql),
                (PerfCastSavedProjectionStore.MarksTable, PerfCastSavedProjectionStore.PurgeMarksSql),
            })
            {
                var perfCastDeleted = await PurgeOneAsync(
                    postgres, table, sql, perfCastCutoff, logger, cancellationToken,
                    batchSize: SingleShotStatement, pacer: walPacer);
                if (perfCastDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += perfCastDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }
            }
            if (personalTokensDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += personalTokensDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config.external_alert_pending (#5654): the queue of alerts other services submit. Finished rows go at
               ExternalAlertRetentionDays; pending and claimed rows are never touched, however old (expiry and the
               reaper finish them, retention does not). SCHEMA-QUALIFIED like config.config_command: a bare name would
               resolve to nothing in `collect`. Keyed on submitted_at (NOT NULL, defaulted), so no row can slip past the
               horizon by never being stamped. The cutoff is bound as an unspecified-kind DateTime and the store's
               sessions are pinned to UTC (DarlingStoreConnection), so it compares against the timestamptz column as UTC.
               config.external_alert_state is purged below. external_alert_source is the registry and is not purged here.
               Failure-isolated like every sibling. */
            var externalAlertsDeleted = await PurgeOneAsync(
                postgres, "config.external_alert_pending",
                TimeSlicedDeleteSql("config.external_alert_pending", "submitted_at", FinishedExternalAlertStatuses),
                utcNow.AddDays(-ExternalAlertRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (externalAlertsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += externalAlertsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config.external_alert_state (#5654): one row per subject, and a subject is (source, alert_key, server_label),
               all free text a submitter chooses, so the row count is the number of distinct keys a source has used and a
               clear only sets firing = false. Rows that are not firing go ExternalAlertRetentionDays after the subject last
               fired (last_fired_at, set on every fire; a NULL one is never aged out, and a fire always sets it). A firing
               row stays however old: it is an open incident a clear still has to close. */
            var externalStateDeleted = await PurgeOneAsync(
                postgres, "config.external_alert_state",
                TimeSlicedDeleteSql("config.external_alert_state", "last_fired_at", ClearedExternalAlertState),
                utcNow.AddDays(-ExternalAlertRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (externalStateDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += externalStateDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* config.investigation_requests and config.investigation_journal (#5632 Phase A): a request and the journal of what
               happened to it are kept InvestigationRetentionDays (a year, like the plan-force ledger: an investigation is an
               audit of what an agent was asked and answered). A request that is still open or claimed is never deleted, however
               old (the sweep expires it first). Its alert rows and its report go with it (ON DELETE CASCADE). The brief, the
               largest column, is cleared at InvestigationBriefRetentionDays; the rest of the row stays. Each statement is
               failure-isolated like every sibling, and the cutoff is bound like the external alert purge above. */
            var investigationsDeleted = await PurgeOneAsync(
                postgres, "config.investigation_requests",
                TimeSlicedDeleteSql("config.investigation_requests", "opened_at", FinishedInvestigationStates),
                utcNow.AddDays(-InvestigationRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            var investigationJournalDeleted = await PurgeOneAsync(
                postgres, "config.investigation_journal",
                TimeSlicedDeleteSql("config.investigation_journal", "event_time"),
                utcNow.AddDays(-InvestigationRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            var investigationBriefsCleared = await PurgeOneAsync(
                postgres, "config.investigation_requests (brief)",
                ClearInvestigationBriefSql,
                utcNow.AddDays(-InvestigationBriefRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            /* config.investigation_evidence and config.investigation_signature_days (V193, #5997): the evidence is cleared with the
               brief at InvestigationBriefRetentionDays, except for a request still open or claimed; the daily signature counts
               are purged at InvestigationSignatureDayRetentionDays. config.investigation_signature_merges is a recorded decision
               and is never aged. Each is failure-isolated like the passes above. */
            var investigationEvidenceCleared = await PurgeOneAsync(
                postgres, "config.investigation_evidence",
                ClearInvestigationEvidenceSql,
                utcNow.AddDays(-InvestigationBriefRetentionDays), logger, cancellationToken,
                batchSize: InvestigationEvidenceBatchRows,
                pacer: walPacer);
            var investigationSignatureDaysDeleted = await PurgeOneAsync(
                postgres, "config.investigation_signature_days",
                PurgeInvestigationSignatureDaysSql,
                utcNow.AddDays(-InvestigationSignatureDayRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            /* config.investigation_change_windows (V318, #9485): a window is pruned a year after it ended, and only once no request names it, so
               it outlives the requests it held (the request purge runs first, above). Failure-isolated like its siblings. */
            var investigationChangeWindowsDeleted = await PurgeOneAsync(
                postgres, "config.investigation_change_windows",
                PurgeInvestigationChangeWindowsSql,
                utcNow.AddDays(-InvestigationRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            foreach (var investigationResult in new[]
            {
                investigationsDeleted, investigationJournalDeleted, investigationBriefsCleared,
                investigationEvidenceCleared, investigationSignatureDaysDeleted, investigationChangeWindowsDeleted,
            })
            {
                if (investigationResult is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += investigationResult.Value;
                }
                else
                {
                    tablesFailed++;
                }
            }

            /* collect.plan_force_actions (the force-plan bot's decision journal) purges on its own action_time
               column at PlanForceLedgerRetentionDays — the longest horizon in the store. NOT in
               CollectorCatalog.All (it is written by the service's post-analysis bot pass, not a collector), so
               the loop above skips it, and it is append-only with no other purge path, which makes this the
               only thing bounding it.
               A batched DELETE, never a hypertable: action_id is a PRIMARY KEY that related_action_id points
               back to (a self-review row references the force row it re-judges), and TimescaleSupport already
               excludes PK-bearing tables for exactly that reason — conversion would reject the key or force it
               onto the partition column, breaking the self-reference the append-only design is built on.
               The work bound is the one-day SLICE, not an index seek: idx_plan_force_actions_time leads with
               server_id and this DELETE has no server_id predicate, so that index cannot be seeked here. Same
               shape as config_alert_log's purge against idx_config_alert_log_time(server_id, metric_name,
               alert_time), and adequate for the same reason — the bot's per-query cooldown and per-server
               daily budget cap arrivals at a few rows per server per day, so there is never much to scan.
               SCHEMA-QUALIFIED to match the V107 DDL and PgPlanForceActionStore, which both name
               collect.plan_force_actions explicitly. Unlike config.config_command a bare name would also
               resolve here (search_path = collect, config, public), but naming the schema keeps the purge and
               the writer readable against each other.
               Failure-isolated like every sibling: a failed statement is warned + counted, the sweep goes on. */
            var forceLedgerDeleted = await PurgeOneAsync(
                postgres, "collect.plan_force_actions",
                TimeSlicedDeleteSql("collect.plan_force_actions", "action_time"),
                utcNow.AddDays(-PlanForceLedgerRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (forceLedgerDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += forceLedgerDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* #7643: collect.schema_objects (the schema versions) purges its CLOSED versions on valid_to at the schema_objects
               collector's retention, resolved like the catalog loop above (fleet-wide override, never under 1 day). NOT
               reachable from that loop: the collector's catalog table is collect.schema_capture_passes (the pass log, which the
               loop does purge), while the versions are keyed by valid_from/valid_to, not by a collection time. A CURRENT version
               has valid_to NULL and does not expire by age while a pass still sees its database: the predicate keeps it out of
               the DELETE and out of both min() subqueries of the time slice, so an old current row cannot anchor an empty slice.
               The four child tables (columns, indexes, constraints, triggers) go with their version by ON DELETE CASCADE, so
               nothing else purges them. A plain table, so the time-sliced DELETE on every store; idx_schema_objects_closed
               (valid_to) WHERE valid_to IS NOT NULL serves the slice.
               Then the histories no pass saw for the whole window (the v1 spec's rule): every version, current too, of a
               (history key, database) that no collect.schema_capture_state row of any server points at with a last_seen_in_scope_at
               inside the window. That is a dropped or renamed database, a removed server, a database that left the collector's
               scope. A history with a version closed inside the window stays until that version ages out: the old key of a database
               that joined or left an availability group, whose current versions the pass closed at the move, goes that way. An
               availability group's history stays while any of its servers still sees it. One statement each, and the stale database
               state rows after the versions, so a failed version purge is retried by the next sweep (no fresh row points at it).
               The server rows (empty database name) stay: they hold the event session's position, which the drop of a disabled
               collector's session reads. */
            var schemaCutoff = utcNow.AddDays(-EffectivePurgeRetentionDays(
                "schema_objects",
                retentionDaysFor?.Invoke("schema_objects") ?? CollectorScheduleDefaults.All["schema_objects"].RetentionDays));
            /* Each PurgeOneAsync is counted on its own, as every sibling's is: the wall budget's gate counts each call it keeps from
               starting (TablesNotReached), and that count is taken back out of tablesPurged below (#5592). */
            var schemaVersionsDeleted = await PurgeOneAsync(
                postgres, "collect.schema_objects",
                TimeSlicedDeleteSql("collect.schema_objects", "valid_to", "valid_to IS NOT NULL"),
                schemaCutoff, logger, cancellationToken, pacer: walPacer);
            if (schemaVersionsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += schemaVersionsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            var staleSchemaHistoriesDeleted = await PurgeOneAsync(
                postgres, "collect.schema_objects", StaleSchemaHistoryDeleteSql, schemaCutoff, logger, cancellationToken,
                batchSize: SingleShotStatement, pacer: walPacer);
            if (staleSchemaHistoriesDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += staleSchemaHistoriesDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            var staleSchemaStateDeleted = await PurgeOneAsync(
                postgres, "collect.schema_capture_state",
                "DELETE FROM collect.schema_capture_state WHERE database_name <> '' AND (last_seen_in_scope_at IS NULL OR last_seen_in_scope_at < $1)",
                schemaCutoff, logger, cancellationToken, batchSize: SingleShotStatement, pacer: walPacer);
            if (staleSchemaStateDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += staleSchemaStateDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* #8798: collect.column_stats (the current column statistics rows) is NOT purged by age. A row is replaced in place when its
               statistic is read again, and a statistic nobody has updated for months is still the current one, so its last_updated and
               read_at say nothing about whether the row is live. The schema histories' rule applies: the rows go only when no
               collect.column_stats_state row of ANY server points at their (history key, database) with a last_seen_in_scope_at inside
               the collector's retention horizon (ColumnStatsStaleCutoff): a dropped database, a removed or switched-off server, a
               database that left the collector's scope, once no run of any server has stamped it for that long. A server that cannot be
               reached for a day or two keeps its rows. An availability group's rows stay while any of its servers still sees the
               database. The run itself deletes a dropped or out-of-scope database's rows on a server it still reaches; this sweep is
               the backstop for what no run reaches. The rows go first, then the state rows: a failed row purge is retried by the next
               sweep, because the keep list counts only state stamped inside the window, so the stale state still leaves those rows
               unkept. collect.column_stats_runs is a catalogue table and is purged by the loop above. */
            var columnStatsCutoff = ColumnStatsStaleCutoff(utcNow, retentionDaysFor);
            var staleColumnStatsDeleted = await PurgeOneAsync(
                postgres, "collect.column_stats", StaleColumnStatsDeleteSql, columnStatsCutoff, logger, cancellationToken,
                batchSize: SingleShotStatement, pacer: walPacer);
            if (staleColumnStatsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += staleColumnStatsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            var staleColumnStatsStateDeleted = await PurgeOneAsync(
                postgres, "collect.column_stats_state",
                "DELETE FROM collect.column_stats_state WHERE last_seen_in_scope_at IS NULL OR last_seen_in_scope_at < $1",
                columnStatsCutoff, logger, cancellationToken, batchSize: SingleShotStatement, pacer: walPacer);
            if (staleColumnStatsStateDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += staleColumnStatsStateDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* #8784 follow-up, #9706: the daily lists of databases the server no longer has, dependencies and object inventory. The
               loop above keeps each database's newest list however old (DeleteSqlFor's ObjectListSliceDeleteSql), so this is the only
               way a dropped database's list goes. One statement per table; the horizon is that collector's own retention. */
            foreach (var (listTable, listCollector) in ObjectListTables)
            {
                var droppedDatabaseListDeleted = await PurgeOneAsync(
                    postgres, listTable, DroppedDatabaseObjectListDeleteSql(listTable),
                    utcNow.AddDays(-EffectivePurgeRetentionDays(
                        listCollector,
                        retentionDaysFor?.Invoke(listCollector) ?? CollectorScheduleDefaults.All[listCollector].RetentionDays)),
                    logger, cancellationToken, batchSize: SingleShotStatement, pacer: walPacer);
                if (droppedDatabaseListDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += droppedDatabaseListDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }
            }

            /* collect.query_stats_hour_ledger (#4605, V164): the hourly row-count ledger that the long-window count
               guard compares with the hourly rollup, in place of counting raw. NOT in CollectorCatalog.All (the
               collector runner's COPY transaction writes it, not a collector definition), so the loop above skips
               it, and the raw-relation skip in that loop is for raw tables only; nothing else prunes it.
               The horizon is the SUCCESSOR HOURLY ROLLUP's (TimescaleSupport.HourlyRetentionSpan, the same
               constant the successor's own retention policy and the read router derive from), NOT raw's four days
               and NOT a collector's retention: the guard compares the ledger with the rollup, which keeps ninety
               days, so a ledger pruned at raw's horizon would be missing hours the rollup still holds and the guard
               would fail every window past four days. A store without TimescaleDB has no rollup and no guard, and
               the same constant just bounds the table there.
               A plain table, so a plain DELETE: about one row per server per hour (servers x 24 x retention days),
               and the primary key leads with bucket, so the predicate is an index range scan. One execution IS the
               whole purge, so it dispatches single-shot, like the fleet-sweep children below.
               Failure-isolated like every sibling: a failed statement is warned + counted, the sweep goes on. */
            var hourLedgerDeleted = await PurgeOneAsync(
                postgres, QueryStatsHourLedger.LedgerTable,
                QueryStatsHourLedger.PruneSql,
                utcNow - TimescaleSupport.HourlyRetentionSpan, logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (hourLedgerDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += hourLedgerDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.procedure_stats_hour_ledger (#9357, V300): the same ledger for procedure_stats, pruned the same way and at the same
               horizon (the procedure hourly rollup keeps TimescaleSupport.HourlyRetentionSpan too), single-shot and failure-isolated. */
            var procedureHourLedgerDeleted = await PurgeOneAsync(
                postgres, ProcedureStatsHourLedger.LedgerTable,
                ProcedureStatsHourLedger.PruneSql,
                utcNow - TimescaleSupport.HourlyRetentionSpan, logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (procedureHourLedgerDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += procedureHourLedgerDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.query_store_watermarks (#5684, V178): the per-batch watermark side table of the Query Store per-database
               watermark read. NOT in CollectorCatalog.All (the collector runner's COPY transaction writes it), so the loop above skips it.
               A FIXED two days (QueryStoreWatermarks.RetentionDays), NOT Query Store's retention: the read never looks back more than
               three hours, so the table only has to clear that. A plain table and a plain DELETE served by its collection_time index;
               about one row per database per collection, so one execution IS the whole purge and dispatches single-shot, like the hour
               ledger above. The one-row coverage table beside it is never purged. Failure-isolated like every sibling. */
            var queryStoreWatermarksDeleted = await PurgeOneAsync(
                postgres, QueryStoreWatermarks.Table,
                QueryStoreWatermarks.PruneSql,
                utcNow.AddDays(-QueryStoreWatermarks.RetentionDays), logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (queryStoreWatermarksDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += queryStoreWatermarksDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.pg_io_stats_hourly (#5495, V170): the hourly rollup of pg_io_stats. NOT in CollectorCatalog.All (the hourly
               tick's builder writes it), so the loop above skips it. It keeps exactly the raw collector's retention (the same
               resolved days, so a per-collector override moves both): a rollup hour whose raw rows are gone makes the read's count guard
               differ and sends that read to raw, which holds nothing there either. A plain table, one row per combination per hour,
               and the unique index leads with server_id then hour_start; a plain DELETE is one execution. */
            var pgIoHourlyDays = EffectivePurgeRetentionDays(
                "pg_io_stats",
                retentionDaysFor?.Invoke("pg_io_stats")
                    ?? (CollectorScheduleDefaults.All.TryGetValue("pg_io_stats", out var pgIoSchedule) ? pgIoSchedule.RetentionDays : DataRetentionBaseDays));
            var pgIoHourlyDeleted = await PurgeOneAsync(
                postgres, PgIoStatsHourly.Table,
                PgIoStatsHourlyBuilder.PruneSql,
                utcNow.AddDays(-pgIoHourlyDays), logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (pgIoHourlyDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += pgIoHourlyDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.pg_statement_fingerprint_hourly (#12050, V371): the hourly rollup of pg_statement_stats by statement fingerprint. NOT in
               CollectorCatalog.All (the hourly tick's builder writes it), so the loop above skips it. It keeps the retention of the raw
               pg_statement_stats collector (the same resolved days, so a per-collector override moves both): a rollup hour whose raw rows are gone
               answers nothing the raw table could. A plain table whose unique index leads with server_id then hour_start; a plain DELETE is one
               execution. Failure-isolated like every sibling. */
            var pgFingerprintHourlyDays = EffectivePurgeRetentionDays(
                "pg_statement_stats",
                retentionDaysFor?.Invoke("pg_statement_stats")
                    ?? (CollectorScheduleDefaults.All.TryGetValue("pg_statement_stats", out var pgStatementSchedule) ? pgStatementSchedule.RetentionDays : DataRetentionBaseDays));
            var pgFingerprintHourlyDeleted = await PurgeOneAsync(
                postgres, PgStatementFingerprintHourly.Table,
                PgStatementFingerprintHourlyBuilder.PruneSql,
                utcNow.AddDays(-pgFingerprintHourlyDays), logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (pgFingerprintHourlyDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += pgFingerprintHourlyDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.overview_baseline_entries (#10435, V334): the stored Overview baselines. NOT in CollectorCatalog.All (the hourly tick's writer
               writes it), so the loop above skips it. A FIXED two key days (OverviewBaselineEntries.RetentionDays): the Viewer reads only today's key,
               so an older key day is past every window a reader asks for. A plain table of one row per server, lane and day; one execution is the
               whole purge. Failure-isolated like every sibling. */
            var overviewBaselinesDeleted = await PurgeOneAsync(
                postgres, OverviewBaselineEntries.Table,
                OverviewBaselineEntries.PruneSql,
                utcNow.AddDays(-OverviewBaselineEntries.RetentionDays), logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: walPacer);
            if (overviewBaselinesDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += overviewBaselinesDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.procedure_stats_totals (#5638, V176): the per-collection totals of procedure_stats. NOT in CollectorCatalog.All
               (the collector runner's COPY transaction writes it), so the loop above skips it. It ages with the raw collector it
               summarises: the same resolved days as procedure_stats (EffectivePurgeRetentionDays, so a per-collector override moves both),
               and a row is never purged before the procedure_stats rows of its age (ProcedureStatsTotals.PrunePredicate also keeps every
               totals row at or after the oldest raw row, because on TimescaleDB the raw chunks leave through the gated purge, which can
               hold them past the horizon). A plain table with a plain time-sliced DELETE on both store kinds; about one row per database
               per collection, so a slice is a small fraction of a raw slice. Failure-isolated like every sibling. */
            var procedureTotalsDays = EffectivePurgeRetentionDays(
                "procedure_stats",
                retentionDaysFor?.Invoke("procedure_stats")
                    ?? (CollectorScheduleDefaults.All.TryGetValue("procedure_stats", out var procedureSchedule) ? procedureSchedule.RetentionDays : DataRetentionBaseDays));
            /* The raw floor is measured ONCE, by PurgeOneAsync itself, and bound as $2 (review of #5706, #1815): the predicate used to
               carry an unbounded min() over procedure_stats that the slice statement expands three times, a whole-table scan each, and
               the chunk-catalog form is how the payload dimension GC's digest floor below survives compressed chunks. The measurement is a callback that runs
               on the purge's own connection AFTER PurgeOneAsync's #5592 wall-budget gate (round 2, L4), so a pass whose budget is spent
               opens no connection and runs no probe for this table. A floor that cannot be measured throws out of the callback, so the
               table counts failed and its purge is skipped for the cycle: without the floor the guard against deleting totals the raw
               trend still reads is unknown, and the totals only age out a sweep later. The procedure plan locator trim below binds the same
               floor: the first of the two purges to reach its factory measures it, and the other awaits that one measurement (its value, or the
               failure that skips its table too), so a sweep probes procedure_stats for its floor once. */
            Task<DateTime?>? procedureRawFloor = null;
            async Task<NpgsqlParameter> ProcedureRawFloorParameterAsync(NpgsqlConnection floorConnection, CancellationToken ct)
            {
                procedureRawFloor ??= ProcedureStatsTotals.MeasureRawFloorAsync(floorConnection, timescaleAvailable, DeleteTimeoutSeconds, ct);
                var floor = await procedureRawFloor;
                return new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor is { } floorValue ? floorValue : DBNull.Value };
            }

            var procedureTotalsDeleted = await PurgeOneAsync(
                postgres, ProcedureStatsTotals.Table,
                TimeSlicedDeleteSql(ProcedureStatsTotals.Table, "collection_time", ProcedureStatsTotals.PrunePredicate),
                utcNow.AddDays(-procedureTotalsDays), logger, cancellationToken,
                pacer: walPacer,
                secondParameterFactory: async (floorConnection, ct) => await ProcedureRawFloorParameterAsync(floorConnection, ct));
            if (procedureTotalsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += procedureTotalsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.procedure_plan_locator (#10442, V335): the newest plan row per (server, sql_handle). NOT in CollectorCatalog.All (the
               collector runner's COPY transaction writes it). It ages with procedure_stats at the same resolved days, and a row is kept until an
               hour after the raw floor passes it (ProcedurePlanLocator.PrunePredicate): a plan whose raw rows survive was refreshed within the
               hour, so the trim never drops one dev's walk would still find. It binds the raw floor the totals purge above measured in this
               sweep (ProcedureRawFloorParameterAsync), after its own wall-budget gate. The table holds one row per handle and its only index is
               the key, so a slice is a scan of a small table. Failure-isolated like every sibling. */
            var locatorDeleted = await PurgeOneAsync(
                postgres, ProcedurePlanLocator.Table,
                TimeSlicedDeleteSql(ProcedurePlanLocator.Table, "collection_time", ProcedurePlanLocator.PrunePredicate),
                utcNow.AddDays(-procedureTotalsDays), logger, cancellationToken,
                pacer: walPacer,
                secondParameterFactory: async (floorConnection, ct) => await ProcedureRawFloorParameterAsync(floorConnection, ct));
            if (locatorDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += locatorDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }
            /* collect.query_stats_collection (#9147, V286): the per-collection summary of query_stats that the duration trend reads for a window
               its oldest row covers. NOT in CollectorCatalog.All (the collector runner's COPY transaction writes it), so the loop above skips it.
               #11226: the Past week form of the trend reads this table, which ages at the query_stats days (30 by default), so it needs no floor.
               It ages with the raw collector it summarises, at the same resolved days as query_stats (EffectivePurgeRetentionDays, so a
               per-collector override moves both), in the same pass as the raw purge above, so the read never shows a collection raw has dropped:
               raw holds a chunk past that cutoff when a purge gate holds it, which only leaves raw with MORE than the summary, and a window the
               summary no longer covers reads raw. A plain table with a plain time-sliced DELETE on both store kinds; about one row per database per
               collection, so a slice is a small fraction of a raw slice. Failure-isolated like every sibling. */
            var queryStatsSummaryDeleted = await PurgeOneAsync(
                postgres, QueryStatsCollectionSummary.Table,
                TimeSlicedDeleteSql(QueryStatsCollectionSummary.Table, "collection_time"),
                utcNow.AddDays(-queryStatsSummaryDays), logger, cancellationToken,
                pacer: walPacer);
            if (queryStatsSummaryDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += queryStatsSummaryDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }
            /* collect.query_heatmap_hourly and its built table (#9993, V325): the Query Heatmap's cells, one per closed hour, built from raw query_stats.
               NOT in CollectorCatalog.All (the heatmap tick writes them), so the loop above skips them. The tick prunes them to the horizon raw is held
               to, but this sweep also deletes raw at a retention the caller names (purge_now with custom days), and an hour whose raw rows are gone
               would still read as whole from the table, so the sweep removes the hours that start before its own raw cutoff too, at the same resolved
               days as query_stats. Where raw query_stats is a hypertable (gatedRawRelations) the sweep drops none of it, so it prunes none of these.
               Sliced by hour and bounded in time inside PruneForPurgeAsync. Failure-isolated like every sibling. */
            if (!gatedRawRelations.Contains("query_stats"))
            {
                /* The same wall-budget gate every PurgeOneAsync has (#5592, #10030): a spent budget starts nothing and records the table as not
                   reached. tablesPurged counts it as its siblings do (they return 0 and the caller counts), and the summary takes it back out. */
                if (walPacer?.Yield is { } heatmapGate && heatmapGate.SkipTableOnBudget(QueryHeatmapHourly.Table))
                {
                    tablesPurged++;
                }
                else
                {
                    try
                    {
                        var heatmapDeleted = await QueryHeatmapHourly.PruneForPurgeAsync(postgres, utcNow.AddDays(-queryStatsSummaryDays), cancellationToken);
                        tablesPurged++;
                        totalRowsDeleted += (int)Math.Min(heatmapDeleted, int.MaxValue);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger?.LogWarning(ex, "Retention purge: pruning the query heatmap's hourly cells failed: {Message}", ex.Message);
                        tablesFailed++;
                    }
                }
            }
            /* collect.query_stats_io_daily_cnt (#11247, V358): the stored per-day unique-query count of the io daily's closed days. NOT in
               CollectorCatalog.All (the store-maintenance pass writes it). The io daily has no purge of its own, so the count follows the io daily's oldest
               chunk, read from chunk metadata: a row older than the oldest chunk is deleted, and every row when the io daily is missing or empty. Failure-isolated
               like every sibling. Runs only where TimescaleDB is available: the io daily is a continuous aggregate and the writer reads it, so a store without
               TimescaleDB has no io daily and no writer and the count table stays empty. */
            if (timescaleAvailable)
            {
                try
                {
                    var ioDailyCountDeleted = await QueryStatsIoDailyCount.PruneAsync(postgres, logger, cancellationToken);
                    tablesPurged++;
                    totalRowsDeleted += (int)Math.Min(ioDailyCountDeleted, int.MaxValue);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogWarning(ex, "Retention purge: pruning the io daily's stored unique-query counts failed: {Message}", ex.Message);
                    tablesFailed++;
                }
            }

            /* collect.oversized_plan_backlog (#3392) purges on last_seen_at at
               OversizedPlanBacklogRetentionDays. NOT in CollectorCatalog.All (it is written by the collector
               runner's post-write hook and by the backlog sweep, not by a collector definition), so the loop
               above skips it, and nothing else prunes it.
               A batched DELETE, never a hypertable: the table's PRIMARY KEY is the dm_exec_query_stats row
               identity, and a hypertable's unique constraint must include the partitioning column — which a
               handle-and-offsets key cannot, so conversion would reject the key that makes the upsert an
               upsert. TimescaleSupport excludes PK-bearing tables for the same reason.
               The work bound is the one-day SLICE, not an index seek: the primary key leads with server_id
               and this DELETE has no server_id predicate, so it cannot be seeked here — the same shape as
               the force ledger's purge above and adequate for the same reason. The measured arrival rate is a
               handful of long-lived plans per server, so there is never much to scan.
               Failure-isolated like every sibling: a failed statement is warned + counted, the sweep goes on. */
            var backlogDeleted = await PurgeOneAsync(
                postgres, OversizedPlanBacklog.TableName,
                TimeSlicedDeleteSql(OversizedPlanBacklog.TableName, "last_seen_at"),
                utcNow.AddDays(-OversizedPlanBacklogRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (backlogDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += backlogDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.raw_chunk_interval_reconcile_runs (#6977, V144): one row per reconcile run, pruned on run_at at
               RawChunkIntervalReconcileRunsRetentionDays. NOT in CollectorCatalog.All (the chunk-interval reconciler
               writes it, not a collector), so the loop above skips it and nothing else prunes it. A plain table with
               an index on run_at, so the one-day slice seeks. Failure-isolated like every sibling. */
            var reconcileRunsDeleted = await PurgeOneAsync(
                postgres, "collect.raw_chunk_interval_reconcile_runs",
                TimeSlicedDeleteSql("collect.raw_chunk_interval_reconcile_runs", "run_at"),
                utcNow.AddDays(-RawChunkIntervalReconcileRunsRetentionDays), logger, cancellationToken,
                pacer: walPacer);
            if (reconcileRunsDeleted is not null)
            {
                tablesPurged++;
                totalRowsDeleted += reconcileRunsDeleted.Value;
            }
            else
            {
                tablesFailed++;
            }

            /* collect.analysis_collection_caveats (#3691 part a1, V141): pruned on last_seen_utc at
               CollectionCaveatStore.PruneAfterDays, same cadence as the backlog purge just above rather than
               the catalog loop, for the same reason — the table is written by the analysis pass's own
               best-effort caveat writer, not by a collector definition, so it is absent from
               CollectorCatalog.All and nothing else prunes it. PruneAsync never throws (it logs + swallows and
               returns 0 on a failed prune, exactly like OversizedPlanBacklog's own writer path), so there is
               no tablesFailed arm here: a 0 either means nothing was stale or means the prune failed, and
               either way the sweep goes on. */
            var caveatsDeleted = await CollectionCaveatStore.PruneAsync(
                postgres, utcNow.AddDays(-CollectionCaveatStore.PruneAfterDays), logger, cancellationToken);
            tablesPurged++;
            totalRowsDeleted += caveatsDeleted;

            /* #3466: the fleet-sweep tables (V123), written by FleetSweepEngine and pruned at
               FleetSweepRetentionDays — see that constant for the horizon's reasoning. NOT in
               CollectorCatalog.All (they are the sweep's own state, not a collector's rows), so the
               catalog loop above skips them and nothing else prunes them; plain tables, never
               hypertables, per the store's own doc — hourly-cadence volume needs no chunking and the
               children's keys cannot carry a partition column.

               ORDER: children before runs, because the children have no time column of their own — they
               prune through their run's swept_at — and the tables carry no FKs (the writer's single
               transaction owns that invariant), so deleting runs first would strand children the join
               could never reach again. Each child's second arm sweeps up exactly that stranding from a
               purge that failed between statements on an earlier day: the price of no FKs, paid as one
               cheap NOT EXISTS over tables bounded at dozens of narrow rows per sweep, rather than as an
               ordering constraint on every future purge. Failure-isolated per table like every sibling. */
            /* The children's statements are neither time-sliced nor row-capped — one execution IS the
               whole purge — so they dispatch single-shot. Under the default batchSize the drain loop's
               "cleared >= cap means there may be more" contract inverts for an unsliced statement: any
               real work (>= 1 row) re-ran the full DELETE once more just to confirm emptiness, an extra
               whole-table statement on exactly the days the purge had something to do. */
            foreach (var (table, sql, batch) in new (string Table, string Sql, int Batch)[]
            {
                (FleetSweepStore.VerdictsTableName,
                    $"DELETE FROM {FleetSweepStore.VerdictsTableName} c"
                    + $" WHERE c.sweep_id IN (SELECT r.sweep_id FROM {FleetSweepStore.RunsTableName} r WHERE r.swept_at < $1)"
                    + $" OR NOT EXISTS (SELECT 1 FROM {FleetSweepStore.RunsTableName} r WHERE r.sweep_id = c.sweep_id)",
                    SingleShotStatement),
                (FleetSweepStore.WouldHavePagedTableName,
                    $"DELETE FROM {FleetSweepStore.WouldHavePagedTableName} c"
                    + $" WHERE c.sweep_id IN (SELECT r.sweep_id FROM {FleetSweepStore.RunsTableName} r WHERE r.swept_at < $1)"
                    + $" OR NOT EXISTS (SELECT 1 FROM {FleetSweepStore.RunsTableName} r WHERE r.sweep_id = c.sweep_id)",
                    SingleShotStatement),
                (FleetSweepStore.RunsTableName,
                    TimeSlicedDeleteSql(FleetSweepStore.RunsTableName, "swept_at"), 1),
                (FleetSweepStore.WatchItemsTableName,
                    TimeSlicedDeleteSql(FleetSweepStore.WatchItemsTableName, "last_seen_at"), 1),
            })
            {
                var sweepRowsDeleted = await PurgeOneAsync(
                    postgres, table, sql,
                    utcNow.AddDays(-FleetSweepRetentionDays), logger, cancellationToken,
                    batchSize: batch,
                    pacer: walPacer);
                if (sweepRowsDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += sweepRowsDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }
            }

            /* #9980: the payload dimension GC (the fact floor measurement, the PostgreSQL statement text, the Query Store plan
               map, the Query Store text with its self-statement keys, and the two dimensions, in that order) runs after every
               other table of the pass. Its cursored deletes work through a standing load and take whatever is left of the
               pass's wall budget, and each one goes on from the rows left on the next pass, so running it last costs it only
               the time the other tables take, and a pass that stops in it leaves no other table unreached. A pass that stops
               ahead of the GC names the first statement it did not reach in the stop line below. */
            /* #1767 payload dimensions. query_text_dim / query_plan_dim are plain tables holding one copy
               of each distinct query text / plan XML; the fact rows carry only a digest. They must be
               bounded or they re-create the very problem they solve — ~23 MB/hour of distinct plans on the
               measured field instance is ~200 GB/year if nothing ever expires.

               The obvious sweep (delete dim rows no live fact references) is an anti-join against two
               hypertables per dim row and is not affordable at this size. Instead the write path stamps
               last_seen on every cycle that references a digest, so last_seen is never older than the newest
               fact row pointing at it, and the GC is an index range scan on the stamp table's last_seen (V298, #9304:
               collect.{dim}_seen holds the stamp, the dimension row's own last_seen is no longer indexed) — run through a
               row-capped, cursored DELETE rather than one unbounded statement. That matters
               most on the FIRST sweep after an upgrade, which is the one with a whole retention window of
               expired content to clear: unsliced, that is a single transaction holding a lock and generating
               WAL proportional to the entire backlog, which is exactly what the slicing exists to bound.

               The horizon is the WIDEST effective fact retention of the two tables (widestFactRetentionDays, resolved
               before the sightings purge above, which reads it too) — resolved through the
               same resolver the fact purge above uses, so a raised per-collector override can never outlive
               the dims and orphan a reader — plus a margin covering the two ways a fact can outlive its
               nominal horizon: drop_chunks only drops a chunk once its WHOLE range is past the cutoff (up to
               one ChunkIntervalDays of extra rows), and last_seen is refreshed under a guard rather than on
               every sighting. Two guards write it and the WIDER one is what the margin has to absorb: the
               dim upsert's conflict arm at PayloadDimensions.LastSeenRefreshGuardHours hours (widened from 1
               to 6 by #4503 to cut non-HOT WAL on the then-indexed dimension last_seen column — measured at ~42 KB of
               WAL per touch on one production store; since V298 the touch writes the narrow stamp row instead), and the Query Store liveness touch at
               QueryStoreLivenessTouchGuard.GuardHours (12 hours today) — which is itself a stated share of
               this margin, so the two cannot drift apart. The one-day margin below covers both: 12 hours is
               already the wider of the two guards, so #4503's 6-hour width fits inside the SAME margin with
               no widening needed (PayloadDimensionGuardMarginTests, in Darling.Tests, pins guard <= margin so
               a future guard change that outgrows it fails loudly rather than silently). */

            /* That assumed cutoff embeds one assumption: facts older than their retention are GONE. Two
               legitimate mechanisms break it — a dim-feeding table whose purge FAILED (#1782), and one the
               coverage clamp above deliberately SKIPPED (#1784). The old response deferred the whole GC
               whenever either happened, which was correct but blunt: on a coverage-lagging store the clamp
               holds every sweep until a backfill lands, so the GC deferred every sweep and a 400-day-old
               orphan survived with nothing failed anywhere (#1795).

               The true safety boundary is MEASURED instead: content older than the oldest SURVIVING
               digest-carrying fact row cannot be referenced by anything, whatever the reason those facts
               are still there. Measure each dim-feeding table's floor once per sweep, take the MINIMUM
               across tables (same reasoning as the widest retention above), and clamp the assumed cutoff
               to it. The blunt guard becomes unnecessary rather than dormant: a store whose purges are
               blocked for weeks still reclaims dimension content for queries that stopped running long
               before, and held history bounds the GC instead of stopping it.

               HOW the floor is measured differs by store shape (#1815, from the first field run):
               - On a HYPERTABLE, the floor is the oldest surviving chunk's range_start, read from the
                 chunk catalog — one instant metadata row, immune to compression. The exact per-row probe
                 shipped first and timed out in the field: compressed chunks carry NO btree indexes, so
                 the V39 partial index only serves uncompressed chunks and months of compressed history
                 turned min() into a full decompress-scan. The chunk floor is CONSERVATIVE in the safe
                 direction — every surviving fact row sits at or above its chunk's range_start, so the
                 cutoff can only land older than strictly necessary: prunes less, never dangles. The
                 ancient-orphan pathology #1795 targeted still dies (those sit far below any surviving
                 chunk), and precision improves automatically as purges/backfill advance the chunk floor.
               - On a PLAIN table (a plain-PostgreSQL store, or a table whose hypertable conversion
                 failed — the catalog answers empty either way), the exact V39-indexed probe runs as
                 designed — small, uncompressed, index-edge — now with the sweep's own generous command
                 timeout instead of the driver's 30-second default that cancelled it in the field.

               A floor that cannot be MEASURED (the table missing/renamed/unreachable) is unchanged: the
               safety boundary is then unknown, so the GC defers for the cycle — fail toward the
               recoverable side, exactly as the old guard did. Bounded growth beats silently dangled
               digests. */
            DateTime? oldestSurvivingDigestFact = null;
            var floorUnmeasurable = false;
            foreach (var (factTable, digestPredicate) in PayloadDimensions.DigestPredicateByTable)
            {
                try
                {
                    await using var floorConnection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);

                    DateTime? floor = null;
                    if (timescaleAvailable)
                    {
                        /* AT TIME ZONE 'UTC' collapses the catalog's timestamptz to the naive-UTC
                           discipline every stored timestamp follows (see PgCollectorRowWriter). */
                        await using var chunkProbe = new NpgsqlCommand(
                            "SELECT range_start AT TIME ZONE 'UTC' FROM timescaledb_information.chunks " +
                            "WHERE hypertable_schema = 'collect' AND hypertable_name = $1 " +
                            "ORDER BY range_start LIMIT 1", floorConnection)
                        { CommandTimeout = DeleteTimeoutSeconds };
                        chunkProbe.Parameters.AddWithValue(factTable);
                        if (await chunkProbe.ExecuteScalarAsync(cancellationToken) is DateTime chunkFloor)
                        {
                            floor = chunkFloor;
                        }
                    }

                    if (floor is null)
                    {
                        /* Plain table, failed conversion, or an empty hypertable (no chunks) — all of
                           which the exact probe answers instantly or via the V39 partial index. */
                        await using var probe = new NpgsqlCommand(
                            $"SELECT min({PrefixTimeColumn(factTable)}) FROM {factTable} WHERE {digestPredicate}", floorConnection)
                        { CommandTimeout = DeleteTimeoutSeconds };
                        floor = await probe.ExecuteScalarAsync(cancellationToken) as DateTime?;
                    }

                    if (floor is DateTime floorTime
                        && (oldestSurvivingDigestFact is null || floorTime < oldestSurvivingDigestFact.Value))
                    {
                        oldestSurvivingDigestFact = floorTime;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    floorUnmeasurable = true;
                    logger?.LogWarning("Retention purge: could not measure {Table}'s digest-carrying fact floor: {Message}",
                        factTable, ex.Message);
                }
            }

            /* #11516: the plan content's effective retention in days, computed once and handed to the day-partition expiry and to the legacy
               drain. With the dedicated horizon on it is the knob. With it off (0) it follows the dimension cutoff, which needs the measured
               fact floor: a pass that cannot measure it (the GC deferral below) has no value, and the drain waits for a pass that does. */
            int? planContentEffectiveDays = planContentRetentionDays > 0 ? planContentRetentionDays : null;

            if (floorUnmeasurable)
            {
                /* One line, deliberately a fixed string never interpolated: the field signature an operator
                   greps for when the dimensions stop shrinking. The per-table warning above names which
                   table and why. */
                logger?.LogWarning("dimension GC deferred: a dim-feeding table's fact floor was unmeasurable this cycle; dimension content is retained until it can be measured");
            }
            else
            {
                var dimensionCutoff = ComputeDimensionCutoff(utcNow, widestFactRetentionDays, oldestSurvivingDigestFact);
                var planDimensionCutoff = ComputeDimensionCutoff(utcNow, widestFactRetentionDays, oldestSurvivingDigestFact, planContentRetentionDays);
                var effectivePlanContentDays = EffectivePlanContentDays(utcNow, planDimensionCutoff, planContentRetentionDays);
                planContentEffectiveDays = effectivePlanContentDays;
                if (dimensionCutoff < utcNow.AddDays(-(widestFactRetentionDays + TimescaleSupport.ChunkIntervalDays + 1)))
                {
                    /* Fixed string, same reasoning as the defer line: the greppable signature of a store
                       whose GC is bounded by held history (clamped or failed purges) rather than by the
                       nominal horizon. Informational — this state is the fix working, not a problem. */
                    logger?.LogInformation("dimension GC bounded by surviving facts: dimension content newer than the oldest digest-carrying fact row is retained");
                }

                /* #2210: the Query Store plan map goes FIRST, and its cutoff is deliberately LATER than the
                   dimension's — it prunes more aggressively, so the dim always outlives the map it points into.
                   The two bad end-states are not symmetric. A pruned map row whose dim row survives renders a
                   plan as "not collected" and leaves bytes unreclaimed until the dim's own horizon passes:
                   visible, self-correcting, no wrong answers. A pruned DIM row whose map row survives is a
                   reader resolving a live fact to absent content, silently, weeks after the cause. Ordering the
                   cutoffs makes the recoverable end-state the only reachable one, and
                   QueryStorePlanMap.MarginOrderingHolds is pinned against ChunkIntervalDays so shrinking that
                   constant cannot invert it unnoticed. */
                /* #2219: PostgreSQL statement text, on the same principle as the plan map below but with the
                   margin in the OPPOSITE direction, because the asymmetry is the other way round. Text is what a
                   fact row points AT, so it must OUTLIVE the statistics that reference it: text kept past its
                   facts is a few dead bytes, whereas facts kept past their text is a top-queries answer that
                   reads as a list of integers — the exact failure this table was added to fix. Hence a margin
                   ADDED to the fact horizon rather than subtracted from it. The horizon is the widest effective
                   retention of the collectors whose facts carry a queryid this table resolves
                   (PgStatementText.ReferencingCollectors): the dimension-feeding pair above holds no such facts, so its
                   widest figure says nothing about how long these rows are pointed at. */
                var textCutoff = ComputeStatementTextCutoff(
                    utcNow, WidestEffectiveRetentionDays(PgStatementText.ReferencingCollectors, retentionDaysFor));
                var textDeleted = await PurgeOneAsync(
                    postgres, PgStatementText.TableName,
                    PgStatementText.PruneSql(TimescaleSupport.ChunkIntervalDays),
                    textCutoff, logger, cancellationToken,
                    pacer: walPacer);
                if (textDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += textDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }

                /* #2316 review catch: the map must learn the plan-content horizon too, or the dedicated
                   dim cutoff overtakes this one and a live map row can point at deleted content — the
                   silent-missing-plans failure the margin ordering exists to prevent. ComputeMapCutoff
                   keeps the map's cutoff strictly NEWER than the plan dim's under every knob value, so
                   the only reachable end-state stays the recoverable one (map row gone first, plan
                   renders as not-collected). The visible consequence is deliberate: a Query Store plan
                   fetch for an interval older than the knob misses, exactly like the dim itself. */
                var mapCutoff = ComputeMapCutoff(utcNow, widestFactRetentionDays, planContentRetentionDays);
                var mapDeleted = await PurgeOneAsync(
                    postgres, QueryStorePlanMap.TableName,
                    UnorderedRowCappedDeleteSql(
                        QueryStorePlanMap.TableName, QueryStorePlanMap.LastSeenColumn, livenessTouchedTablePruneRowCap),
                    mapCutoff, logger, cancellationToken,
                    batchSize: livenessTouchedTablePruneRowCap,
                    pacer: walPacer);
                if (mapDeleted is not null)
                {
                    tablesPurged++;
                    totalRowsDeleted += mapDeleted.Value;
                }
                else
                {
                    tablesFailed++;
                }

                /* #2150: query_store statement text, the same direction of margin as the two above — it must
                   outlive the facts that reference it, because text retired early reads as a statement that
                   never had text rather than as one whose text expired. #9043: the prune reads the liveness
                   stamp from collect.query_store_text_seen and retires a text only when that stamp and the
                   text row's own are both behind the cutoff (QueryStoreTextSeen.PruneSql). The cascade of the
                   seen table's foreign key removes the seen row with the text row. */
                var tablesLeftBefore = walPacer?.Yield?.TablesLeft ?? 0;
                if (queryTextPruneGate is null || queryTextPruneGate.IsDue())
                {
                    var queryTextCutoff = utcNow.AddDays(
                        -(WidestEffectiveRetentionDays(QueryStoreTextStore.ReferencingCollectors, retentionDaysFor) + QueryStoreTextStore.PruneMarginDays));
                    /* A text row with no seen row gets one first, stamped with its own last_seen, so the prune below
                       judges it by that stamp instead of never finding it. Keys against keys, a slice of the key at a time,
                       no pass over the text heap (QueryStoreTextSeen.AdoptSlice). It inserts rows and deletes none, so it
                       is not one of the pass's purged tables and its rows are not rows deleted: only its failure is
                       counted. */
                    if (!await AdoptMissingSeenRowsAsync(
                            postgres, QueryStoreTextSeen.AdoptSlice, livenessAdopt, queryTextCutoff, logger, walPacer, cancellationToken))
                    {
                        tablesFailed++;
                    }

                    var queryTextDeleted = await PurgeOneAsync(
                        postgres, QueryStoreTextStore.TableName,
                        QueryStoreTextSeen.PruneSql(livenessTouchedTablePruneRowCap),
                        queryTextCutoff, logger, cancellationToken,
                        batchSize: livenessTouchedTablePruneRowCap,
                        pacer: walPacer);
                    if (queryTextDeleted is not null)
                    {
                        tablesPurged++;
                        totalRowsDeleted += queryTextDeleted.Value;

                        /* Counts as a run only when the pass's wall budget did not cut THIS table short (a spent budget skips
                           the table with a clean 0, and a stop part-way leaves rows behind): the next pass tries again. A stop
                           on a later table does not matter, this one had finished. */
                        if ((walPacer?.Yield?.TablesLeft ?? 0) == tablesLeftBefore)
                        {
                            queryTextPruneGate?.MarkRan();
                        }
                    }
                    else
                    {
                        tablesFailed++;
                    }

                    /* #6750 part 3: the self-statement keys whose text row the prune above retired. The key table is about 2% of
                       the text rows, so one anti-join is the whole purge (single-shot), at most once a day with the text prune. Its cutoff parameter is unused. */
                    var selfKeysDeleted = await PurgeOneAsync(
                        postgres, QueryStoreSelfKeys.TableName, QueryStoreSelfKeys.PruneSql, queryTextCutoff, logger, cancellationToken,
                        batchSize: SingleShotStatement, pacer: walPacer);
                    if (selfKeysDeleted is not null)
                    {
                        tablesPurged++;
                        totalRowsDeleted += selfKeysDeleted.Value;
                    }
                    else
                    {
                        tablesFailed++;
                    }
                }

                foreach (var dimTable in PayloadDimensions.DimTables)
                {
                    /* #2316 review catch: the dedicated horizon applies to PLAN content only. query_text_dim
                       is ~40 MB against the plan dim's 127 GB — shortening it buys nothing and would quietly
                       break "text stays analyzable for the facts' full retention", which is half the knob's
                       own justification. The router is pure so the scoping is pinned by tests. */
                    /* #9304: both dimensions are capped by ROWS, ordered by the stamp table's own index
                       (PayloadDimensions.CursoredDeleteSql), because the dimension row no longer carries an index on
                       last_seen. The same statement deletes the stamp row. #2386 is why a row cap and not a one-day slice:
                       the plan dim's TOAST payloads make a day that cannot be deleted inside the command timeout. */
                    var dimCutoff = ComputeDimTableCutoff(dimTable, dimensionCutoff, planDimensionCutoff);

                    /* A dimension row with no stamp row gets one first, stamped with its own last_seen, so the delete below
                       judges it by that stamp, a slice of the key at a time (PayloadDimensionSeen.AdoptSlice). */
                    if (!await AdoptMissingSeenRowsAsync(
                            postgres, PayloadDimensionSeen.AdoptSlice(dimTable), livenessAdopt,
                            dimCutoff, logger, walPacer, cancellationToken))
                    {
                        tablesFailed++;
                    }

                    var dimDeleted = await PurgeOneAsync(
                        postgres,
                        dimTable,
                        /* Illustrative at the CEILING cap: PurgeOneAsync rebuilds the statement per attempt at whatever cap
                           #4130's adaptive sizing has chosen, so this exact string is never the one executed. */
                        PayloadDimensions.CursoredDeleteSql(dimTable, PlanDimDeleteRowCap, hasCursor: false),
                        dimCutoff,
                        logger,
                        cancellationToken,
                        batchSize: PlanDimDeleteRowCap,
                        adaptiveRowCapTimeColumn: PayloadDimensions.LastSeenColumn,
                        pacer: walPacer,
                        cursoredSql: (attemptCap, hasCursor) => PayloadDimensions.CursoredDeleteSql(dimTable, attemptCap, hasCursor));
                    if (dimDeleted is not null)
                    {
                        tablesPurged++;
                        totalRowsDeleted += dimDeleted.Value;
                    }
                    else
                    {
                        tablesFailed++;
                    }

                    /* #11516: the plan dimension's stamps that name a content day are retired by the routed stamp GC, after the
                       legacy GC above (which reads only the stamps with a NULL content_day). Its content leaves with its day's partition. */
                    if (string.Equals(dimTable, PayloadDimensions.QueryPlanDimTable, StringComparison.Ordinal))
                    {
                        var routed = await RunRoutedStampGcAsync(
                            postgres, dimCutoff, logger, cancellationToken, walPacer);

                        /* The gated expiry of the day partitions, then the daily dangling-stamp sweep. With the dedicated horizon off (0), the
                           stamp GC runs on the fact-coupled cutoff, so the expiry follows that cutoff's age (EffectivePlanContentDays). */
                        var lifecycle = await RunPlanContentLifecycleAsync(
                            postgres, utcNow, effectivePlanContentDays, routed, logger, cancellationToken);
                        if (lifecycle.Failed)
                        {
                            tablesFailed++;
                        }

                        if (routed.Failed)
                        {
                            tablesFailed++;
                        }
                        else
                        {
                            tablesPurged++;
                            totalRowsDeleted += routed.Deleted;
                        }
                    }
                }
            }

            /* #11516: the legacy drain of the plan dimension moves the long-lived rows of query_plan_dim into plan_content once the store is old
               enough, then truncates the empty table. It runs every pass (an older build rolled back writes NULL-routed stamps again), paced and
               budgeted like the GCs above. It is handed the same effective retention days as the day-partition expiry, so the move is due
               when the legacy GC (which runs on the same cutoff) has left only the long-lived rest. */
            var drainGate = walPacer?.Yield;
            var drainNotReachedBefore = drainGate?.TablesNotReached ?? 0;
            if (planContentEffectiveDays is { } drainRetentionDays
                && (drainGate is null || !drainGate.SkipTableOnBudget(PlanContentLegacyDrain.LegacyIndexName)))
            {
                var legacyDrain = await PlanContentLegacyDrain.RunAsync(
                    postgres, utcNow, drainRetentionDays, logger, cancellationToken,
                    drainLoop: (drainBatch, drainCt) => DrainBatchesAsync(drainBatch, walPacer, drainCt),
                    readWal: walPacer is null ? null : (drainConn, drainCt) => walPacer.ReadWalPositionAsync(drainConn, drainCt),
                    walSince: walPacer is null ? null : (drainConn, drainBefore, drainCt) => walPacer.WalWrittenSinceAsync(drainConn, drainBefore, drainCt));
                walPacer?.Yield?.FinishTable(PlanContentLegacyDrain.LegacyIndexName, legacyDrain.Moved + legacyDrain.Dropped);
                if (legacyDrain.Failed)
                {
                    tablesFailed++;
                }
                else
                {
                    tablesPurged += legacyDrain.Moved > 0 || legacyDrain.Dropped > 0 || legacyDrain.Finish == PlanContentLegacyDrain.FinishOutcome.Truncated ? 1 : 0;
                    totalRowsDeleted += legacyDrain.Moved + legacyDrain.Dropped;
                }

                logger?.LogInformation(
                    "Plan content drain: due {Due}, {Moved} stamp(s) moved, {Dropped} stamp(s) with no legacy row deleted, legacy table {Finish}{CapNote}",
                    legacyDrain.Due, legacyDrain.Moved, legacyDrain.Dropped, legacyDrain.Finish,
                    legacyDrain.StoppedOnCap
                        ? string.Create(CultureInfo.InvariantCulture, $"; the pass stopped at its cap of {PlanContentLegacyDrain.DrainStampsPerPass:N0} stamps, so it made no finish attempt and the next pass goes on")
                        : string.Empty);
            }

            /* The gate records a drain it did not start, or stopped with nothing moved, as not reached, and the subtraction below takes every
               not-reached table out of tablesPurged. The drain adds to tablesPurged only for the work it did, so the step it did not do is
               counted here first and the subtraction nets it to zero: the count then holds the steps that ran and not one more or less. */
            tablesPurged += (drainGate?.TablesNotReached ?? 0) - drainNotReachedBefore;

            /* #5592: a table the spent budget kept from starting came back as "0 rows, fine" from PurgeOneAsync and was
               counted above; it was not purged, so it comes back out. A table stopped part-way did delete rows and stays. */
            var yieldGate = walPacer?.Yield;
            tablesPurged = Math.Max(0, tablesPurged - (yieldGate?.TablesNotReached ?? 0));
            var yieldNote = yieldGate?.Describe();

            var summary = new PurgeSummary(tablesPurged, totalRowsDeleted, totalChunksDropped, yieldGate?.TablesLeft ?? 0);
            if (yieldGate is { StoppedOnBudget: true })
            {
                /* The first table not reached is named when there is one, so the log says where the unreached set starts
                   without the pass order at hand. A pass that stops in its last statement after deleting rows has none. */
                logger?.LogInformation(
                    "Retention purge stopped at its {Budget:F0}-minute time budget {Place} with {NotReached} table(s) not reached{FirstNotReached}. The next pass continues from the rows left. Collection was waited for {WaitSeconds:F0} s and the drain paused {PauseSeconds:F0} s between batches",
                    yieldGate.WallBudget.TotalMinutes, yieldGate.StoppedPlace, yieldGate.TablesNotReached,
                    yieldGate.FirstTableNotReached is { } firstNotReached ? ", the first of them " + firstNotReached : string.Empty,
                    yieldGate.TotalWaitSeconds, yieldGate.TotalPauseSeconds);
            }

            if (walPacer is null)
            {
                logger?.LogInformation(
                    "Retention purge: {Tables} table(s) purged, {Rows} row(s) deleted, {Chunks} chunk(s) dropped, {Failed} failed, {ElapsedMs}ms",
                    tablesPurged, totalRowsDeleted, totalChunksDropped, tablesFailed, sw.ElapsedMilliseconds);
            }
            else
            {
                logger?.LogInformation(
                    "Retention purge: {Tables} table(s) purged, {Rows} row(s) deleted, {Chunks} chunk(s) dropped, {Failed} failed, {ElapsedMs}ms; store WAL during the purge's batches: {WalMb:F0} MB, paced {PacedSeconds:F0}s at {RateMb:F1} MB/s",
                    tablesPurged, totalRowsDeleted, totalChunksDropped, tablesFailed, sw.ElapsedMilliseconds,
                    walPacer.TotalWalBytes / 1_048_576.0, walPacer.TotalWaitSeconds, walPacer.RateBytesPerSecond / 1_048_576.0);
            }

            /* Auditable run-record: a clean sweep writes SUCCESS, a sweep where one or more tables failed
               their statement writes WARNING (the per-table failures were already logged + isolated above).
               Fleet-wide, so it lands under the sentinel server_id (DarlingObservability.LogRetentionRunAsync),
               which is failure-isolated and never breaks the loop. */
            var (status, message) = BuildRunRecordSummary(
                tablesPurged, totalRowsDeleted, totalChunksDropped, tablesFailed,
                paced: walPacer is not null,
                walBytes: walPacer?.TotalWalBytes ?? 0,
                pacedSeconds: walPacer?.TotalWaitSeconds ?? 0,
                runLabel: runLabel,
                yieldNote: yieldNote);
            await DarlingObservability.LogRetentionRunAsync(
                postgres, status, summary.TotalPurged, sw.ElapsedMilliseconds, message, logger, cancellationToken);

            /* #5581: the interval drains above removed the oldest rows of every server, and the read gate's floor
               read (MIN(first_execution_time) per server) walks the index from exactly that end, paying a heap
               fetch for each dead entry until a read marks it. Run the shipped floor reads once now, one server
               at a time, so the first real read after the drain finds the entries already marked. It runs here,
               after the last table's purge and after the run-record, so it never sits between two purges and the
               record's duration is the purge's own; it never throws and never counts as a failed purge. #5573
               partitioned both tables by day, so a table is warmed when its PurgeIntervalTableAsync result deleted
               rows (the legacy table's row-capped purge or the DEFAULT delete) or failed (a part that failed may
               have committed batches). A pass that only dropped whole day partitions skips it: a dropped partition
               takes its indexes with it, so no dead entry is left to walk past. */
            await QueryStoreIntervalFloorWarmUp.RunAfterDrainAsync(
                postgres, intervalWidePartitions, intervalLatestPartitions, logger, cancellationToken);

            return summary;
        }
        catch (OperationCanceledException)
        {
            /* Shutdown/cancellation — propagate exactly like the per-table helpers (no ERROR run-record; the
               purge simply didn't finish and retries on the next daily tick). */
            throw;
        }
        catch (Exception ex)
        {
            /* The per-table helpers isolate their own failures, so reaching here means something unexpected
               escaped the loop. Record an ERROR run-record for the audit trail and return what we managed to
               purge — PurgeAsync must never throw at the daily caller (it is not wrapped there), so a broken
               purge surfaces as an auditable ERROR row, not a crashed collection loop. */
            logger?.LogError(ex, "Retention purge failed: {Message}", ex.Message);
            await DarlingObservability.LogRetentionRunAsync(
                postgres, "ERROR", totalRowsDeleted + totalChunksDropped, sw.ElapsedMilliseconds,
                runLabel is null ? ex.Message : $"{runLabel}: {ex.Message}", logger, cancellationToken);
            return new PurgeSummary(tablesPurged, totalRowsDeleted, totalChunksDropped);
        }
    }

    /// <summary>
    /// The status and message for the run-record of a completed sweep: SUCCESS, or WARNING when <paramref name="tablesFailed"/>
    /// is above 0. A non-null <paramref name="runLabel"/> (the manual <c>purge_now</c>, #4825) leads the message.
    /// </summary>
    internal static (string Status, string Message) BuildRunRecordSummary(
        int tablesPurged, int totalRowsDeleted, int totalChunksDropped, int tablesFailed,
        bool paced = false, long walBytes = 0, double pacedSeconds = 0, string? runLabel = null, string? yieldNote = null)
    {
        var status = tablesFailed == 0 ? "SUCCESS" : "WARNING";
        var message = tablesFailed == 0
            ? $"Purged {CountText.Plural(tablesPurged, "table")}: {CountText.Plural(totalRowsDeleted, "row")} deleted, {CountText.Plural(totalChunksDropped, "chunk")} dropped"
            : $"Purged {CountText.Plural(tablesPurged, "table")}, {tablesFailed.ToString(CultureInfo.InvariantCulture)} failed (see prior warnings): {CountText.Plural(totalRowsDeleted, "row")} deleted, {CountText.Plural(totalChunksDropped, "chunk")} dropped";

        /* #4823: a paced run says how much WAL the store wrote during its batches and how long it waited, so a
           long purge reads as pacing rather than as a stall. The figure is the WHOLE store's WAL across those
           batches, collection included (RetentionWalPacer.WalWrittenSinceAsync), not the purge's own. */
        if (paced)
        {
            message += $"; store WAL during the purge's batches: {(walBytes / 1_048_576.0).ToString("F0", CultureInfo.InvariantCulture)} MB, paced {pacedSeconds.ToString("F0", CultureInfo.InvariantCulture)} s";
        }

        /* #5592: a pass that waited for collection, paused between batches or stopped on its time budget says so. Null
           (no signal passed, or nothing to report) leaves the text exactly as it was. A budget stop is not a failure,
           so the status stays SUCCESS. */
        if (!string.IsNullOrEmpty(yieldNote))
        {
            message += "; " + yieldNote;
        }

        if (!string.IsNullOrEmpty(runLabel))
        {
            message = $"{runLabel}: {message}";
        }

        return (status, message);
    }

    /// <summary>
    /// The label the on-demand <c>purge_now</c> run carries in its collection_log records (#4825), naming a custom horizon.
    /// </summary>
    internal static string BuildManualPurgeLabel(int? customRetentionDays)
        => customRetentionDays is int days
            ? $"Manual purge (purge_now, custom retention {CountText.Plural(days, "day")})"
            : "Manual purge (purge_now)";

    /// <summary>How long past the raw horizon a closed run is kept when the oldest raw chunk cannot be read (no TimescaleDB, no hypertable, no chunk, or the read failed): TimescaleDB's default chunk width, the safe side (a run kept longer never gives a wrong answer).</summary>
    internal static readonly TimeSpan RunsFallbackMargin = TimeSpan.FromDays(7);

    /// <summary>
    /// The daily per-database list tables with the collector that owns each (#9706): the tables <see cref="ObjectListSliceDeleteSql"/> and
    /// <see cref="DroppedDatabaseObjectListDeleteSql"/> run over, each at its own collector's retention.
    /// </summary>
    internal static readonly (string Table, string Collector)[] ObjectListTables =
    [
        (ObjectDependenciesTable, "object_dependencies"),
        (ObjectInventoryTable, "object_inventory"),
    ];

    /// <summary>The pause between two tries of one table's <c>drop_chunks</c> after a try gave way (#9102): long enough for a
    /// short read to finish, short enough that one table does not hold up a pass over all of them.</summary>
    internal static readonly TimeSpan DropChunksLockRetryPause = TimeSpan.FromSeconds(1);

    /// <summary>
    /// One table's batched DELETE, re-executed until a batch deletes nothing. Returns the rows deleted, or null when it failed
    /// (warned, the sweep continues). Batching bounds lock, WAL and dead-tuple growth on a large first purge.
    /// <para>With <paramref name="adaptiveRowCapTimeColumn"/> null, <paramref name="deleteSql"/> runs unchanged on one reused
    /// connection. When set (the plan dimension, #4130, and the interval tables, #5569), <paramref name="deleteSql"/> is ignored
    /// and each batch is <see cref="CursoredRowCappedDeleteSql"/> at the cap <see cref="NextPlanDimBatchCap"/> chose, and
    /// <see cref="RunPlanDimBatchAsync"/> retries a command-timeout batch at half its cap.</para>
    /// <para><paramref name="secondParameterFactory"/> (unsliced shape only) builds <c>$2</c> after the #5592 budget gate has
    /// passed, so no measurement is taken for a table the pass will not start. A throw from it fails the table.</para>
    /// <para><paramref name="sliceStatement"/> (#9705, collect.query_tag_sightings only) ignores <paramref name="deleteSql"/> and runs
    /// each slice as the caller's probe and statement (<see cref="ExecuteSightingsMoveSliceAsync"/>), each cursor the next lower
    /// bound. <paramref name="sliceDrainStart"/> gives the first bound, and <paramref name="sliceDrainBudgetShare"/>, above zero,
    /// is the share of the wall budget the drain may use (#9956).</para>
    /// </summary>
    private static async Task<int?> PurgeOneAsync(
        NpgsqlDataSource postgres,
        string tableName,
        string deleteSql,
        DateTime cutoff,
        ILogger? logger,
        CancellationToken cancellationToken,
        int batchSize = 1,
        string? adaptiveRowCapTimeColumn = null,
        RetentionWalPacer? pacer = null,
        Func<NpgsqlConnection, CancellationToken, Task<NpgsqlParameter>>? secondParameterFactory = null,
        Func<int, bool, string>? cursoredSql = null,
        Func<NpgsqlConnection, DateTime, SightingsSliceCursor?, CancellationToken, Task<(int Rows, SightingsSliceCursor? SliceEnd)>>? sliceStatement = null,
        Func<NpgsqlConnection, CancellationToken, Task<SightingsSliceCursor?>>? sliceDrainStart = null,
        double sliceDrainBudgetShare = 0)
    {
        /* #5592: a pass whose wall budget is already spent starts no further table: no connection, no statement.
           Every table's purge comes through here, so this is the one place that skips them. Nothing was deleted,
           and the run's summary takes the table back out of its purged count. */
        if (pacer?.Yield is { } yieldGate && yieldGate.SkipTableOnBudget(tableName))
        {
            return 0;
        }

        /* Accumulated OUTSIDE the try so the catch can report progress (#2386). Each statement
           autocommits, so a timeout on the fifth batch does not undo the first four — but the old
           catch returned null and threw the running total away, and the sweep's summary then said
           "0 row(s) deleted, 1 failed" for a purge that had removed 755k rows. That reads as total
           paralysis, which is what made this bug look worse than it was and hid that progress was
           being made one slice per sweep. */
        var deleted = 0;

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);

            /* Deleting a whole expired slice from a COMPRESSED chunk (the drop_chunks-failed fallback)
               decompresses every affected segment, and TimescaleDB caps that at 100k tuples per DML
               transaction by default — a rail against accidental bulk decompression, which a retention
               purge deliberately is. Lift it for this connection only. On a store without the extension
               the qualified name is accepted as a placeholder GUC, so this is safe everywhere. */
            using (var lift = new NpgsqlCommand(
                "SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
                connection) { CommandTimeout = DeleteTimeoutSeconds })
            {
                await lift.ExecuteNonQueryAsync(cancellationToken);
            }

            /* #4823: each batch's WAL is measured on THIS connection, from the position before to the position
               after. That counts the whole store's WAL across the batch, collection included, which is what
               the running checkpoint sees. The wait that follows a batch is never inside the measurement, so
               the purge always progresses. Null pacer (tests) reads nothing and waits for nothing. */
            async Task<long?> ReadWalAsync(CancellationToken ct) =>
                pacer is null ? null : await pacer.ReadWalPositionAsync(connection, ct);

            async Task<long> WalSinceAsync(long? before, CancellationToken ct) =>
                pacer is null ? 0 : await pacer.WalWrittenSinceAsync(connection, before, ct);

            /* batchSize 1 for the TIME-SLICED statement: it has no row cap, so "fewer than the cap"
               degenerates to "deleted zero rows" — a slice that clears anything means older slices may
               remain. A ROW-capped caller passes its cap instead, which restores the drain loop's real
               contract (a full-cap batch means there may be more). An UNSLICED caller — one statement
               that IS the whole purge — passes SingleShotStatement, under which no real row count can
               reach the cap and the one execution is terminal. */
            var batches = 0;
            int drained;

            if (adaptiveRowCapTimeColumn is null && sliceStatement is not null)
            {
                /* #9705: a slice the caller runs as a probe and a statement. Each slice hands its cursor to the next one as the probe's
                   lower bound. The first slice starts where sliceDrainStart says (#9956), or from the bottom of the index. deleteSql
                   is not run here. */
                var lowerBound = sliceDrainStart is null ? null : await sliceDrainStart(connection, cancellationToken);
                var startedAtStoredBound = lowerBound is not null;
                var slicesMoved = 0;
                var backlog = false;
                var shareYield = sliceDrainBudgetShare > 0 ? pacer?.Yield : null;
                shareYield?.BeginTableShare(sliceDrainBudgetShare);
                try
                {
                    drained = await DrainBatchesAsync(
                        async ct =>
                        {
                            batches++;
                            var walBefore = await ReadWalAsync(ct);
                            var sliceClock = Stopwatch.StartNew();
                            var (rows, sliceEnd) = await sliceStatement(connection, cutoff, lowerBound, ct);
                            deleted += rows;
                            if (rows > 0)
                            {
                                slicesMoved++;
                                backlog |= sliceEnd?.Backlog ?? false;
                                logger?.LogDebug(
                                    "Retention purge moved {Rows} row(s) of {Table} in {Seconds:F1} s, a slice up to {End:yyyy-MM-dd HH:mm:ss}Z",
                                    rows, tableName, sliceClock.Elapsed.TotalSeconds, sliceEnd?.Bound);
                            }

                            lowerBound = sliceEnd ?? lowerBound;
                            return (rows, batchSize, await WalSinceAsync(walBefore, ct));
                        },
                        pacer,
                        cancellationToken);

                    /* #9956: one line for a drain that moved rows or stopped before it was drained: the rows, the slices, their
                       kind and why it stopped. Read before FinishTable below takes the stop off the yield. */
                    var stopReason = shareYield is { ShareStopPending: true } share
                        ? string.Create(
                            CultureInfo.InvariantCulture,
                            $"it stopped at its {share.ShareSeconds / 60:F0}-minute share of the pass's time budget, and the next pass goes on from {lowerBound?.Bound:yyyy-MM-dd HH:mm:ss}Z")
                        : pacer?.Yield?.BudgetStopPending == true
                            ? string.Create(
                                CultureInfo.InvariantCulture,
                                $"the pass's time budget ran out, and the next pass goes on from {lowerBound?.Bound:yyyy-MM-dd HH:mm:ss}Z")
                            : null;
                    if (deleted > 0 || stopReason is not null)
                    {
                        logger?.LogInformation(
                            "Retention purge moved {Rows} row(s) of {Table} in {Slices} slice(s) of {SliceKind}, starting {Start}; {Reason}",
                            deleted, tableName, slicesMoved,
                            backlog
                                ? string.Create(CultureInfo.InvariantCulture, $"at most {QueryTagSlimSightings.MoveSliceRowCap:N0} rows (a backlog of more than {QueryTagSlimSightings.BacklogHours} hours)")
                                : "one day",
                            startedAtStoredBound ? "at the end of the last slice moved" : "at the oldest expired row",
                            stopReason ?? "no expired row is left");
                    }
                }
                finally
                {
                    shareYield?.EndTableShare();
                }
            }
            else if (adaptiveRowCapTimeColumn is null)
            {
                using var command = new NpgsqlCommand(deleteSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
                command.Parameters.AddWithValue(cutoff);
                if (secondParameterFactory is not null)
                {
                    command.Parameters.Add(await secondParameterFactory(connection, cancellationToken));
                }

                drained = await DrainBatchesAsync(
                    async ct =>
                    {
                        batches++;
                        var walBefore = await ReadWalAsync(ct);
                        var rows = await command.ExecuteNonQueryAsync(ct);
                        deleted += rows;
                        return (rows, batchSize, await WalSinceAsync(walBefore, ct));
                    },
                    pacer,
                    cancellationToken);
            }
            else
            {
                /* batchSize doubles as the CEILING here — the call site passes the table's row cap
                   (PlanDimDeleteRowCap, or IntervalDeleteRowCap for the interval tables). Each run starts
                   back at the ceiling (#4130): throughput is tonight's load, not a stored fact about the
                   table, so nothing carries a shrunk cap into tomorrow. */
                var cap = batchSize;

                /* #5569: the statement that runs is schema-qualified, the same as the one each call site
                   passes as deleteSql (which this path ignores), instead of leaning on the connection's
                   search_path to find the table. A name that already carries a schema is left alone. */
                var qualifiedTable = tableName.Contains('.', StringComparison.Ordinal)
                    ? tableName
                    : "collect." + tableName;

                /* The keyset cursor (#5569, the coordinator's O(n^2) point): the largest time value the previous
                   batch deleted. Without it every batch is "ORDER BY time LIMIT n" from the BOTTOM of the index,
                   and the index entries of the rows earlier batches deleted stay until vacuum removes them (they
                   cannot be marked dead while an older snapshot exists), so batch k re-reads the k-1 batches
                   before it: quadratic over a backlog of millions. The first batch starts at the bottom (that is
                   the one lower-bound lookup per pass); every later batch starts AT the cursor. A cursor equal
                   to the last value is correct, not a stall: the bound is inclusive, so rows tied at that value
                   that did not fit the previous cap are still taken, and a batch always deletes the rows it
                   returns, so the cursor can only move forward. A row inserted below the cursor mid-pass is
                   left for the next pass. A timed-out attempt rolls back and retries at half the cap from the
                   SAME cursor, because the cursor only advances after an attempt succeeds. */
                DateTime? cursor = null;

                drained = await DrainBatchesAsync(
                    async ct =>
                    {
                        var walBefore = await ReadWalAsync(ct);
                        var (rows, usedCap, elapsed) = await RunPlanDimBatchAsync(
                            async (attemptCap, attemptCt) =>
                            {
                                batches++;
                                var (affected, maxDeleted) = await ExecuteCursoredBatchAsync(
                                    connection, qualifiedTable, adaptiveRowCapTimeColumn, attemptCap, cutoff, cursor,
                                    attemptCt, cursoredSql);
                                deleted += affected;
                                if (maxDeleted is not null)
                                {
                                    cursor = maxDeleted;
                                }

                                return affected;
                            },
                            cap,
                            PlanDimDeleteRowFloor,
                            tableName,
                            ct,
                            logger);

                        var walBytes = await WalSinceAsync(walBefore, ct);
                        cap = NextPlanDimBatchCap(
                            usedCap, elapsed.TotalSeconds, PlanDimDeleteRowFloor, batchSize,
                            walBytes, pacer?.BatchWalTargetBytes ?? 0);
                        return (rows, usedCap, walBytes);
                    },
                    pacer,
                    cancellationToken);
            }

            /* #5592: a drain that ended on the pass's wall budget (the loop exits at a batch boundary) is recorded
               against this table; the rows it already deleted stay deleted, and the next pass continues from the rest. */
            pacer?.Yield?.FinishTable(tableName, drained);

            /* A row-capped drain reports the two facts the sweep summary cannot carry, because both are
               per-table and the summary is fleet-wide.

               The CUTOFF, because it is not the retention knob and reading it as the knob is a live trap:
               ComputeDimensionCutoff subtracts the configured days PLUS a one-day margin for the
               last_seen refresh guard (QueryStoreLivenessTouchGuard.GuardHours wide, itself a stated share
               of that margin), so counting rows older than the knob value overstates what is eligible by
               a full day of ingest — on this table that is hundreds of thousands of rows, which reads as a
               backlog retention is failing to clear when it is simply not due yet.

               And the BATCH COUNT, because rows-deleted alone cannot distinguish a drain from a peel. That
               is the #2386 failure mode exactly: a purge that removed one bounded slice and reported
               success looked identical in the log to one that cleared everything expired. One batch means
               the table was already inside its horizon; many means there was a backlog and it is gone. */
            if (batchSize > 1 && batchSize != SingleShotStatement)
            {
                logger?.LogInformation(
                    "Retention purge drained {Rows} row(s) from {Table} in {Batches} batch(es) (cap {Cap}), cutoff {Cutoff:yyyy-MM-dd HH:mm}Z",
                    drained, tableName, batches, batchSize, cutoff);
            }

            return drained;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Failure-isolated per table — one stuck DELETE must not stop the sweep. Reports what DID
               land, because those batches are committed and saying otherwise sends an operator looking
               for a stall that is really a throughput limit. The INNER exception is included (#4130): the
               field failure this fix exists for logged only the outer "Exception while reading from
               stream" — Npgsql's wrapper message for every read-side fault alike — which said nothing
               about which one this was; the inner TimeoutException is what actually names it. */
            logger?.LogWarning(
                "Retention purge failed for {Table} after removing {Rows} row(s): {Failure}",
                tableName, deleted, DescribePurgeFailure(ex));
            return null;
        }
    }
}

/// <summary>
/// The outcome of one <see cref="DarlingRetention.PurgeAsync"/> sweep: tables touched (<paramref name="TablesPurged"/>), DELETE
/// rows (<paramref name="RowsDeleted"/>) and dropped Timescale chunks (<paramref name="ChunksDropped"/>).
/// <see cref="TotalPurged"/> is the headline number the daily and <c>purge_now</c> logs report.
/// <paramref name="TablesLeftOnBudget"/> (#5592) counts tables that still have rows because the pass stopped on its wall budget.
/// </summary>
public readonly record struct PurgeSummary(int TablesPurged, int RowsDeleted, int ChunksDropped, int TablesLeftOnBudget = 0)
{
    /// <summary>True when the pass stopped on its wall budget with tables left (#5592).</summary>
    public bool StoppedOnBudget => TablesLeftOnBudget > 0;

    /// <summary>Rows deleted plus whole chunks dropped — the coarse "how much did this purge remove" count.</summary>
    public int TotalPurged => RowsDeleted + ChunksDropped;
}

/// <summary>
/// The once-per-24-hours rule for the <c>collect.query_store_text</c> prune. Each prune is a full serial scan of
/// <c>collect.query_store_text_seen</c>, because neither table has a <c>last_seen</c> index on purpose (it would stop the
/// liveness touch from updating in place). The gate holds the last finished prune's time in memory. A restart forgets it,
/// which costs one extra prune.
/// </summary>
public sealed class QueryTextPruneGate
{
    /// <summary>The least time between two prunes.</summary>
    public static readonly TimeSpan Interval = TimeSpan.FromHours(24);

    private readonly Func<DateTime> _utcNow;
    private DateTime? _lastRanUtc;

    public QueryTextPruneGate(Func<DateTime>? utcNow = null) => _utcNow = utcNow ?? (() => DateTime.UtcNow);

    /// <summary>True when no prune has finished yet, the last one was <see cref="Interval"/> or more ago, or the clock stepped back past it.</summary>
    public bool IsDue() => IsDue(_lastRanUtc, _utcNow());

    /// <summary>The rule on its own, so a test can pin the table.</summary>
    public static bool IsDue(DateTime? lastRanUtc, DateTime nowUtc) =>
        lastRanUtc is not { } last || nowUtc < last || nowUtc - last >= Interval;

    /// <summary>Records that a prune finished now.</summary>
    public void MarkRan() => _lastRanUtc = _utcNow();
}

/// <summary>
/// Where a slice of the sightings move ended (#9956): its end, the next probe's lower bound, and whether the drain counts as a
/// backlog, so each later probe caps its slice by rows too.
/// </summary>
internal sealed record SightingsSliceCursor(DateTime Bound, bool Backlog);
