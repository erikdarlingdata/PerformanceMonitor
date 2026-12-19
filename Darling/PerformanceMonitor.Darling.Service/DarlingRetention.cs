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
/// Daily retention purge for the Darling Postgres store. The extension-free baseline is
/// DELETE-based and works on any Postgres; when the worker detected TimescaleDB
/// (<c>timescaleAvailable</c> — see TimescaleSupport in Darling.Storage) the collector tables
/// purge via hypertable <c>drop_chunks</c> instead, which detaches whole expired chunks in O(1)
/// instead of scanning rows. collection_log — a hypertable since V23, though converted directly by the
/// V23 migration rather than the catalog loop — purges the SAME way (drop_chunks with a DELETE fallback for
/// a plain-PostgreSQL store). config_alert_log, config.config_command and collect.plan_force_actions stay
/// DELETE-based either way (never converted — the first two are plain config-side registry tables, and the
/// journal keeps an identity PRIMARY KEY its own rows reference), as do the analysis tables
/// (PgFindingStore.CleanupOldFindingsAsync owns those). Retention horizons are the shared
/// per-collector <see cref="CollectorScheduleDefaults"/> (identity-pinned to Lite's
/// ScheduleManager table), so both SKUs keep the same data horizons out of the box. NOTE: Lite
/// archives expired rows to parquet before deleting (ArchiveService); Darling deliberately
/// purges without archiving — with Timescale, the compression policy on old chunks IS the
/// archival tier (compressed chunks stay queryable), and the plain-PG story remains
/// purge-without-archive for now.
/// <para>Every sweep writes one AUDITABLE run-record to collection_log under a fleet-sentinel server_id
/// (<see cref="DarlingObservability.FleetServerId"/>, never a real server) — SUCCESS, WARNING (some
/// tables failed their statement, already logged + isolated), or ERROR — so a stalled or partial purge is
/// visible in the collection log, not just the service log. The DELETE path drains each table in
/// one-day time slices (<see cref="TimeSlicedDeleteSql"/> — the compressed-chunk-safe successor to the
/// Dashboard's DELETE TOP idiom); collection_log is kept 2x the base data-retention window so a
/// run-record outlives the metric rows it explains.</para>
/// </summary>
public static class DarlingRetention
{
    /// <summary>
    /// The base data-retention window the collection_log horizon is a multiple of. 30 days matches the
    /// dominant collector <see cref="CollectorScheduleDefaults"/> horizon and the Dashboard's
    /// <c>@effective_retention_days</c> default (config.data_retention).
    /// <para>#3653: the NUMBER lives on <see cref="DarlingRetentionHorizons"/> in Storage, where the daily-summary
    /// readers of both apps (the MCP health reader and the viewer's calendar, which cannot see this assembly)
    /// judge a day against the same horizon this purge enforces. This and the three aliases below keep the
    /// purge's own names; the values are read from one place.</para>
    /// </summary>
    internal const int DataRetentionBaseDays = DarlingRetentionHorizons.DataRetentionBaseDays;

    /// <summary>
    /// collection_log isn't a collector, so it has no <see cref="CollectorScheduleDefaults"/> entry to carry
    /// its horizon. It is kept at 2x the base window (mirrors the Dashboard's <c>retention_date x2</c> rule)
    /// so a collector run-record survives long enough to diagnose WHY a collector failed AFTER its metric
    /// rows have aged out — a 30-day metric row and its failure log would otherwise expire together, erasing
    /// the evidence. Effectively 60 days. Aliased from Storage (#3653, see <see cref="DataRetentionBaseDays"/>).
    /// </summary>
    internal const int CollectionLogRetentionDays = DarlingRetentionHorizons.CollectionLogRetentionDays;

    /// <summary>
    /// #1743 follow-up: the raw collectors whose hypertables serve baselines DIRECTLY (their
    /// retired sum/sumsq rollups could not produce a median). Their effective purge horizon is
    /// floored at <see cref="BaselineMath.BaselineWindowDays"/> regardless of the user-editable
    /// schedule — the product-controlled insulation the rollups' fixed retention used to provide.
    /// BaselineSupplyTests pins membership against the provider's raw-reading arms. Aliased from Storage
    /// (#3653, see <see cref="DataRetentionBaseDays"/>): the daily-summary horizon floors the same collectors.
    /// Since #3691 the set also carries the four <c>pg_*</c> hypertables the PostgreSQL-target baselines read
    /// directly; the Storage declaration says why.
    /// </summary>
    internal static readonly IReadOnlySet<string> BaselineServingRawCollectors = DarlingRetentionHorizons.BaselineServingRawCollectors;

    /// <summary>
    /// The horizon the purge ACTUALLY applies to one collector, given the days the schedule resolver produced:
    /// clamped at one day (a retention of 0/negative would flip the cutoff into the present/future and
    /// drop_chunks / DELETE the entire table — belt-and-suspenders with the resolver + the V17 CHECK), then
    /// floored at <see cref="BaselineMath.BaselineWindowDays"/> for the <see cref="BaselineServingRawCollectors"/>
    /// (#1743 follow-up / #1757, and #3691 for the PostgreSQL four) — the raw hypertables that serve baselines
    /// directly get a product-controlled floor at the baseline window, restoring at the purge itself the
    /// insulation the retired rollups' fixed retention used to provide by construction. Without it, lowering
    /// one of these collectors' user-editable retention below 30 days silently shortens that family's baseline
    /// supply; with it, the operator's shorter setting applies to nothing on these tables (their floor IS the
    /// product's baseline contract). Pure, and the ONLY place the two rules meet, so BaselineSupplyTests can
    /// drive a 7-day setting through the real seam for each member instead of reading the sweep's source.
    /// </summary>
    internal static int EffectivePurgeRetentionDays(string collectorName, int resolvedDays)
    {
        var retentionDays = Math.Clamp(resolvedDays, 1, CollectorScheduleDefaults.MaxRetentionDays);
        return BaselineServingRawCollectors.Contains(collectorName)
            ? Math.Max(retentionDays, BaselineMath.BaselineWindowDays)
            : retentionDays;
    }

    /// <summary>
    /// True when the collector's target table is one of the three raw relations, so a store that runs TimescaleDB may keep its raw rows
    /// under the gated raw purge instead of the schedule (#11043). A caller that only needs the answer for a store asks the probe
    /// (<see cref="ProbeGatedRawRelationsAsync"/>) only when this is true.
    /// </summary>
    internal static bool TargetsRawRelation(string collectorName) =>
        CollectorCatalog.All.Any(c => string.Equals(c.Name, collectorName, StringComparison.Ordinal)
            && TimescaleSupport.RawRelations.Contains(c.TargetTable));

    /// <summary>
    /// The days the store keeps this collector's RAW rows when that is not what the schedule says (#11043), or null when the schedule's
    /// days (<see cref="EffectivePurgeRetentionDays"/>) are the raw rows' too. A raw relation the sweep leaves to the gated raw purge
    /// (<paramref name="gatedRawRelations"/>, the set <see cref="ProbeGatedRawRelationsAsync"/> reads) loses its rows at
    /// <see cref="TimescaleSupport.RawRetentionSpan"/> whatever the schedule holds, and its rollups follow the store's own rollup policy
    /// (the hourly rollups drop at <see cref="TimescaleSupport.HourlyRetentionInterval"/>, the daily ones are kept), not the schedule. A
    /// plain store lists none, so every collector answers null there.
    /// </summary>
    internal static int? RawKeptDays(string collectorName, IReadOnlySet<string> gatedRawRelations)
    {
        var definition = CollectorCatalog.All.FirstOrDefault(c => string.Equals(c.Name, collectorName, StringComparison.Ordinal));
        return definition is not null && gatedRawRelations.Contains(definition.TargetTable)
            ? (int)TimescaleSupport.RawRetentionSpan.TotalDays
            : null;
    }

    /// <summary>
    /// The days the purge keeps <c>query_store_stats</c>' raw rows for (#9221): the retention of the collector whose target table it is,
    /// through <see cref="EffectivePurgeRetentionDays"/>, which is the argument <see cref="PurgeAsync"/> builds for that catalog entry. The
    /// collector is named <c>query_store</c> and its table <c>query_store_stats</c>, and the schedule rows and defaults are keyed by the
    /// collector, so a caller that passes the table name finds no default and throws. Taking the name from the catalog keeps the
    /// hourly clutter step on the purge's own horizon.
    /// </summary>
    internal static int QueryStoreStatsPurgeRetentionDays(IReadOnlyList<ScheduleOverride> overrides)
    {
        var collector = CollectorCatalog.All.Single(c => string.Equals(c.TargetTable, "query_store_stats", StringComparison.Ordinal)).Name;
        return EffectivePurgeRetentionDays(collector, StoreConfigProvider.ResolveFleetRetentionDays(collector, overrides));
    }

    /// <summary>
    /// config_alert_log (the fired-alert history: what alerted + delivery status, read by the viewer Alert
    /// History tab and the get_alert_history MCP tool) is a plain <c>config</c>-schema registry table — NOT a
    /// collector (so it has no <see cref="CollectorScheduleDefaults"/> horizon) and NOT a hypertable (so it
    /// purges via batched DELETE, never drop_chunks). It is INSERT-only (PgAlertHistoryStore) with no other
    /// purge path, so without a horizon it grows unbounded — the same class as the #1471 findings-cleanup gap.
    /// Kept 90 days (a quarter): alert history is low-volume and a valuable audit trail, so the horizon is
    /// generous, but it is BOUNDED. No operator setting governs this today (config_alert_settings carries the
    /// cooldown / lookback knobs, not an alert-history horizon), so this constant is the single source of truth
    /// — read from Storage since #3653 (see <see cref="DataRetentionBaseDays"/>).
    /// </summary>
    internal const int AlertHistoryRetentionDays = DarlingRetentionHorizons.AlertHistoryRetentionDays;

    /// <summary>
    /// config.config_command (the imperative command queue the Viewer/MCP/CLI enqueue into and the service
    /// executes) keeps its TERMINAL rows this long. Unlike config_alert_log this is not an audit surface
    /// anyone reads — nothing in the viewer or the MCP tools queries command HISTORY; a caller polls its own
    /// command_id for a terminal result and moves on — so the retained rows exist purely for post-hoc "what did
    /// the service actually do" forensics, which is worth exactly as long as the metric data they would be
    /// correlated against (<see cref="DataRetentionBaseDays"/>). It is also higher-volume than alert history:
    /// every viewer live-plan / actual-plan / active-queries fetch enqueues a row, which is why it gets the
    /// base window rather than the alert log's generous 90 days.
    /// </summary>
    internal const int CommandHistoryRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// collect.plan_force_actions (the auto force-plan bot's decision journal) keeps its rows this long. Like
    /// config_alert_log it is neither a collector (no <see cref="CollectorScheduleDefaults"/> horizon) nor a
    /// hypertable, and it is APPEND-ONLY with no other purge path — so this horizon is the only thing bounding
    /// it. The bot's own cooldowns bound the arrival RATE, which is not a size bound: a bounded rate over
    /// unbounded time is unbounded.
    /// <para>A full year — deliberately the longest horizon in the store, because this is the audit trail of a
    /// bot WRITING to production servers and it has to outlive the metrics that motivated each decision
    /// (<see cref="DataRetentionBaseDays"/>) by enough that "why did this plan change" is still answerable
    /// releases later. That is 4x the alert log's already-generous <see cref="AlertHistoryRetentionDays"/> and
    /// 12x the metric window, and it is nearly free: volume is capped by the bot's per-query cooldown and
    /// per-server daily force budget, so the ceiling is a few decisions per server per day rather than a
    /// sample per collection cycle. It also clears, by a wide margin, the longest window the bot itself reads
    /// back when judging eligibility (a week, for the two-taken-back-forces cooldown), so retention can never
    /// make the bot forget a decision it is still bound by. Generous, but BOUNDED — a monitoring store is
    /// sized for rolling windows, and "forever" is not a horizon. No operator setting governs this, so the
    /// constant is the single source of truth.</para>
    /// </summary>
    internal const int PlanForceLedgerRetentionDays = 365;

    /// <summary>
    /// <c>collect.oversized_plan_backlog</c> (#3392) keeps a row this long past its LAST SIGHTING — not past
    /// its creation, and not past its capture.
    ///
    /// <para><b>Why <c>last_seen_at</c> is the right column.</b> A backlog row exists to explain a
    /// <c>query_stats</c> / <c>procedure_stats</c> row whose plan XML was omitted for size. Once every fact
    /// row that could reference that plan has aged out, the backlog entry explains nothing and its content is
    /// a plan nobody can reach a row for. Keying the horizon on the sighting rather than the insert also
    /// means a plan that is STILL being collected is never pruned — a 144-day cache resident (measured on the
    /// fleet's outlier server) keeps its content for as long as it keeps recurring, which is the whole point
    /// of going back for it.</para>
    ///
    /// <para><see cref="DataRetentionBaseDays"/> rather than a literal of the same value, so the backlog stays
    /// worth exactly as long as the data it explains instead of holding at 30 on its own if that window ever
    /// moves. It is also the horizon <c>CollectorScheduleDefaults</c> gives both feeding collectors
    /// today.</para>
    ///
    /// <para>Like <see cref="AlertHistoryRetentionDays"/> and <see cref="PlanForceLedgerRetentionDays"/> this
    /// is neither a collector (no schedule entry) nor a hypertable, and nothing else prunes it — so this
    /// horizon is the only thing bounding a table whose rows carry megabytes of plan XML each. No operator
    /// setting governs it, so the constant is the single source of truth.</para>
    /// </summary>
    internal const int OversizedPlanBacklogRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// #6977: the reconcile-run log's horizon, <see cref="DataRetentionBaseDays"/> like the oversized-plan backlog and the
    /// fleet-sweep run records. <c>collect.raw_chunk_interval_reconcile_runs</c> is one row per reconcile run, written by
    /// <c>RawChunkIntervalReconciler</c> and never read back: the planner's "days since the last move" input comes from
    /// <c>raw_chunk_interval_rung_history</c>, not from this table. So no decision needs any of its history and the
    /// base horizon is only an operator-facing look-back. About one row a day plus one per service start, so it was never urgent, only unbounded.
    /// </summary>
    internal const int RawChunkIntervalReconcileRunsRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// #3953: the latest-snapshot interval table's horizon, on <c>first_execution_time</c>: the ruled 15 days, the
    /// detector's 14-day window plus a day. A named constant, not a knob, and in no collector schedule: the table's
    /// horizon is the detector's, not the store's, so a held purge (#1759) does not hold it. It is deliberately NOT a
    /// raw-tier coverage consumer and NOT in <c>RetentionPolicies</c>: it has no <c>bucket</c> column for the arming
    /// gate to measure, and joining the gate would hold raw's purge until the table covered raw's oldest row.
    /// </summary>
    internal const int QueryStoreIntervalLatestRetentionDays = 15;

    /// <summary>
    /// #3953 (V145): the WIDE interval table's own horizon, on <c>first_execution_time</c>, kept separately from
    /// <see cref="QueryStoreIntervalLatestRetentionDays"/> because the two tables serve different readers at
    /// different windows. The table keeps 10 days and deletes row by row on <c>first_execution_time</c>. A Query
    /// Store interval can span a day, so 8 days is exactly the edge for an interval that starts just past the
    /// horizon and closes inside a 7-day window; 9 days gave a day of margin. #5809 raised it to 10 so
    /// get_query_store_regressions can read this table: its span is the 7-day baseline plus the window (8 days for
    /// a 24-hour call), and the wide gate's #5541 edge (span start - 26 h at or above the table floor) needs
    /// 8 days + 26 h = 9 days 2 hours held, which 9 days never is. Windows up to about 46 hours now take the
    /// table; longer ones read raw. Reads use the table below raw's
    /// chunk floor, down to L = max(window start, filled_since, table floor + 26 h (the purge-edge margin)), where the table floor is
    /// the oldest <c>first_execution_time</c> the purge has left. Like <see cref="QueryStoreIntervalLatestRetentionDays"/>
    /// this is a named constant, not a knob, and in no collector schedule.
    /// </summary>
    internal const int QueryStoreIntervalWideRetentionDays = QueryStoreIntervalPartitions.WideHorizonDays;

    /// <summary>
    /// #3466 (lane 2): the fleet-sweep tables' horizon — the base data horizon, deliberately, because a
    /// sweep document is a summary OF the base data and a sweep outliving the rows it summarized explains
    /// nothing: its drill-downs dangle and its diffs cite evidence no reader can re-check. Runs and their
    /// two children prune on the run's <c>swept_at</c>; watch items prune on <c>last_seen_at</c> — the
    /// backlog's rule, and last-seen means SIGHTING, never evaluation (the engine carries the stamps
    /// through a miss unchanged) — so an episode still being carried never loses its row, however old
    /// its birth record is: an open item is at most one standing miss from its last sighting before the
    /// exit bar closes it, while a row nothing ever resights ages out on schedule. Wired HERE, in the
    /// lane that makes the engine write the tables, exactly as lane 1's rung doc promised — the backlog
    /// precedent of retention landing beside the writer rather than beside the DDL.
    /// </summary>
    internal const int FleetSweepRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// The terminal-status filter for the command purge — the two states
    /// <c>ViewerDataService.IsTerminal</c> recognizes, which are also the only two
    /// <c>DarlingCommandExecutor</c> ever writes (its report path and its stale-command reaper). A
    /// <c>pending</c> or <c>in_progress</c> row is NEVER purged no matter how old: deleting a live command
    /// would strand the caller polling it, and an ancient pending row means an operator queued something the
    /// service has not run yet — the reaper's job, not retention's.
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
    /// config.external_alert_pending (the queue of alerts other services submit, #5654) keeps its FINISHED rows this long.
    /// Like the command queue it is not an audit surface: the alert history row is the record of an alert, and the queue
    /// row only says what the drain did with the submission, which is worth as long as the metric data it sits beside
    /// (<see cref="DataRetentionBaseDays"/>). It is the only thing that bounds the table, because a source may submit up to
    /// its per-minute cap for as long as it runs.
    /// </summary>
    internal const int ExternalAlertRetentionDays = DataRetentionBaseDays;

    /// <summary>
    /// The finished-row filter for the external alert queue purge: every status except the two a live row holds. A
    /// <c>pending</c> row is never purged however old, because it has not been delivered or expired yet, and a
    /// <c>claimed</c> row belongs to a run that may still be sending (the reaper marks a dead run's claims
    /// <c>interrupted</c>, which makes them finished). Compile-time constant, never user input.
    /// </summary>
    internal const string FinishedExternalAlertStatuses = "status NOT IN ('pending', 'claimed')";

    /// <summary>
    /// The purge filter for config.external_alert_state (#5654): a subject that is not firing. A cleared subject's row only
    /// keeps the identity of its last episode, which the next fire overwrites, so deleting it changes nothing a clear or a
    /// fire reads (an absent row reads as not firing). A firing row is never purged, however old. Compile-time constant,
    /// never user input. The age column is <c>last_fired_at</c>, which a clear does not move, so it is the last time the
    /// subject fired and a row cleared long after its fire goes with the horizon too.
    /// </summary>
    internal const string ClearedExternalAlertState = "NOT firing";

    /// <summary>
    /// config.investigation_requests and config.investigation_journal (#5632 Phase A) keep their rows this long: a year, like
    /// <see cref="PlanForceLedgerRetentionDays"/>, because an investigation records what an agent was asked and answered.
    /// <para>config.investigation_feedback (V191, #5909) needs no pass of its own: it references its request with
    /// <c>ON DELETE CASCADE</c>, and the request purge below is a DELETE, so a report's feedback goes with the aged request
    /// and a younger request's stays. A practice request (<c>practice_of</c>) is a request and ages like any other.
    /// config.config_threshold_overrides is configuration and is never aged.</para>
    /// <para>config.investigation_notes and config.agent_environment_profiles get no retention pass: a person writes or
    /// approves them, so they are configuration, and a note already carries its own <c>expires_at</c>, past which no brief
    /// states it.</para>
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

    /// <summary>The evidence rows of a request (config.investigation_evidence, V193, #5997) are cleared with its brief, at
    /// <see cref="InvestigationBriefRetentionDays"/>, and the rest of the request keeps <see cref="InvestigationRetentionDays"/>.
    /// A request that is still open or claimed keeps its evidence however old (<see cref="FinishedInvestigationStates"/>, the
    /// request purge's own filter): an agent may still be reading it. Evidence also goes with its request at the year
    /// (<c>ON DELETE CASCADE</c>). The delete is capped at <see cref="InvestigationEvidenceBatchRows"/> rows a statement and
    /// the drain loop repeats it until a statement deletes nothing. Compile-time constant, never user input; <c>$1</c> is the
    /// cutoff.</summary>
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
    /// The planned change windows (config.investigation_change_windows, V318, #9485) a request still points at are never deleted, so a window
    /// ages out no earlier than the requests it held. A window goes when it ended before the cutoff (<c>$1</c>, the same year as the requests)
    /// and no request names it. A request that is still open or claimed is kept by the request purge, and so keeps its window here.
    /// </summary>
    internal const string PurgeInvestigationChangeWindowsSql =
        "DELETE FROM config.investigation_change_windows AS w WHERE w.ends_at < $1 "
        + "AND NOT EXISTS (SELECT 1 FROM config.investigation_requests AS r WHERE r.held_window_id = w.window_id)";

    /// <summary>
    /// The row cap for <see cref="QueryStorePlanMap"/>'s and <see cref="QueryStoreTextStore"/>'s prune
    /// (#4250 item 3), shared by both tables rather than sized per table, because both clear it in ONE
    /// batch at every measured rate and a single named constant is easier to keep correct than two.
    ///
    /// <para><b>Sizing (read-only field histogram of <c>last_seen</c> age, <c>collect.query_store_plan_map</c>
    /// / <c>collect.query_store_text</c>).</b> Map rows retire only up to age 14 days, at roughly 180k-255k
    /// rows/day; text rows retire up to age 32 days, at roughly 150k-220k rows/day. The purge runs twice a
    /// day (<see cref="CollectorScheduleDefaults"/>'s cadence), so a normal, on-schedule run's due backlog
    /// is about half a day's worth — map ≈90k-130k, text ≈75k-110k — and even ONE missed run (the whole
    /// day's retirement landing on the next one) is at most the single busiest day observed: map 255k, text
    /// 220k. 300,000 clears every one of those in a single batch (no second, empty-batch statement), while
    /// still bounding a real backlog — a 10-day gap drains in roughly 7-9 batches per table (10 days ×
    /// ~200k ÷ 300k), each its own committed transaction, never one unbounded delete.</para>
    ///
    /// <para><b>Transaction size per batch, worst case (one missed run).</b> Map: 255,000 rows × ≈175 B/row
    /// (709 MB / 4.04 M rows, field-measured) ≈ 45 MB. Text: 220,000 rows × ≈1.4 KB/row (4,992 MB main +
    /// 4,355 MB TOAST / 6.86 M rows, field-measured, TOAST included) ≈ 300 MB. Both are single-slice-sized
    /// or smaller against the old shape's own one-day slice, which already deleted comparable row counts
    /// per statement — this is not a new order of magnitude of transaction size, only a cheaper way to find
    /// the same rows.</para>
    /// </summary>
    internal const int LivenessTouchedTablePruneRowCap = 300_000;

    /* Each one-day slice is bounded work (see TimeSlicedDeleteSql); the generous 300s per-slice command
       timeout (well above Npgsql's 30s default) is belt-and-suspenders for a slow disk. Slicing is also what
       keeps a large first purge from ever hitting a timeout at all — a single unbounded DELETE could roll
       back on a long backlog and never catch up (retried tomorrow with a day MORE to delete). */
    private const int DeleteTimeoutSeconds = 300;

    /// <summary>
    /// Batch size for a purge statement that is neither time-sliced nor row-capped — one execution IS the
    /// whole purge. No real row count reaches this cap, so the drain loop's "cleared >= cap means there may
    /// be more" test is never true and the single execution is terminal. Under the default batchSize of 1
    /// an unsliced statement that did any real work re-ran in full once more just to observe zero rows — an
    /// extra whole-table DELETE on exactly the days the purge had something to do (found by review on #3471).
    /// </summary>
    private const int SingleShotStatement = int.MaxValue;

    /// <summary>
    /// Purges every collector table past its shared <see cref="CollectorScheduleDefaults"/>
    /// RetentionDays, plus collection_log past <see cref="CollectionLogRetentionDays"/>,
    /// config_alert_log past <see cref="AlertHistoryRetentionDays"/>, terminal
    /// config.config_command rows past <see cref="CommandHistoryRetentionDays"/>, and
    /// collect.plan_force_actions past <see cref="PlanForceLedgerRetentionDays"/>.
    /// When <paramref name="timescaleAvailable"/> (the worker's startup detection), the
    /// collector tables purge via <c>drop_chunks</c> (<see cref="DropChunksSqlFor"/>) with a
    /// per-table DELETE fallback so a table that failed hypertable conversion still honors its
    /// horizon; when false, the extension-free DELETE path runs unchanged. collection_log — a
    /// hypertable since V23 — follows that same two-path shape at its own 2x horizon.
    /// Failure-isolated per table: one failed statement is logged as a
    /// warning and the sweep continues (that table is retried on the next purge). Safe on a
    /// fresh/empty store — a purge that matches nothing removes nothing. Returns a coarse
    /// activity count: rows deleted by the DELETE paths plus whole chunks dropped by
    /// drop_chunks (Timescale doesn't report per-row counts for dropped chunks).
    /// </summary>
    /// <param name="retentionDaysFor">
    /// Optional resolver for a collector's effective retention horizon (control-plane fleet-wide overrides
    /// layered on <see cref="CollectorScheduleDefaults"/>). Null (or a value it does not override) uses the
    /// shared default. A per-server override cannot apply here — the purge is per shared table, not per server.
    /// The on-demand <c>purge_now</c> command passes a <c>_ =&gt; customDays</c> resolver for its custom-N mode.
    /// </param>
    /// <returns>
    /// A <see cref="PurgeSummary"/>: how many tables were touched and the coarse activity count (DELETE rows
    /// plus dropped chunks). The daily caller and the on-demand <c>purge_now</c> command both log it and record
    /// it in the sweep's collection_log run-record; neither returns it to a client (#4825: <c>purge_now</c> answers
    /// "started" at once, and the totals land in the run-record).
    /// </returns>
    /// <param name="planContentRetentionDays">
    /// The V75 plan-content horizon (#2316): days a payload-dimension row outlives its last sighting
    /// before the GC may take it, independent of the fact-coupled horizon. 0 (the default here, for
    /// callers and tests that predate the knob) disables it — the fact-coupled horizon stands alone.
    /// </param>
    /// <param name="livenessTouchedTablePruneRowCap">
    /// TEST SEAM ONLY (#4250 item 3's live loop test): the row cap the map/text prune uses in place of
    /// <see cref="LivenessTouchedTablePruneRowCap"/>. Every real caller (<see cref="DarlingWorker"/>'s daily
    /// sweep and its on-demand <c>purge_now</c> command) omits this, so production always runs the shipped
    /// 300,000 constant; a live test can pass a small cap (e.g. 1,000) to exercise a multi-batch drain
    /// without seeding hundreds of thousands of rows.
    /// </param>
    /// <param name="paceWal">
    /// True paces the purge's WAL (#4823): each batch's WAL is measured and the purge waits, through a
    /// <see cref="RetentionWalPacer"/>, so the WAL rate stays at half of what the store's own checkpoint
    /// schedule absorbs. The daily sweep passes true, and so does the on-demand <c>purge_now</c> command since it
    /// runs in the daily purge's own background slot rather than on the command loop (#4825). The default false
    /// is for tests: it never reads <c>pg_settings</c> and never waits.
    /// </param>
    /// <param name="runLabel">
    /// Names the run in its collection_log run-record (#4825): the on-demand <c>purge_now</c> command passes
    /// <see cref="BuildManualPurgeLabel"/> so the record reads as a manual purge and names a custom horizon
    /// when one was asked for. Null (the daily sweep) leaves the record's text exactly as it always was.
    /// </param>
    /// <param name="collectionPressure">
    /// #5592: the in-process read of whether collection is keeping up. When set on a paced run
    /// (<paramref name="paceWal"/> true), the drain waits before each batch while collection is behind, pauses after
    /// each batch for the batch's own run time, and stops at the next batch boundary once the pass has run for
    /// <paramref name="wallBudget"/>. Null (every test, and any caller that does not pass one) leaves today's
    /// behavior: no waiting, no pause, no budget. An unpaced run ignores it.
    /// </param>
    /// <param name="wallBudget">
    /// The wall time a pass with a <paramref name="collectionPressure"/> may run before it stops at a batch boundary;
    /// null takes <see cref="RetentionCollectionYield.DefaultWallBudget"/>.
    /// </param>
    /// <param name="queryTextPruneGate">
    /// The once-per-24-hours rule for the <c>collect.query_store_text</c> prune. The scheduled pass hands in the worker's
    /// gate, so the prune runs at most once in 24 hours even when budget-stopped passes follow each other within the hour.
    /// Null (the on-demand <c>purge_now</c> command, and every test that predates the rule) prunes on every pass.
    /// </param>
    /// <param name="livenessAdopt">
    /// Where the adopt step is in each liveness table (<see cref="LivenessAdoptState"/>). The worker hands in its own, so
    /// a pass goes on from the key the pass before it stopped at, and after a restart from the key the last finished pass
    /// stopped at. Null starts every table at its first key and keeps no cursor in the store.
    /// </param>
    /// <param name="sightings">
    /// The service's query-tag sightings buffer (#10224). The pass clears its seen cache before it moves the expired sightings and again
    /// when the move ends, whether it finishes, fails or is cancelled, so an identity the pass moved out is probed, and inserted again,
    /// by its next sighting. Null (every test that does not hold a buffer) leaves nothing to clear.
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
    /// The sweep behind <see cref="PurgeAsync"/>, with its <see cref="RetentionWalPacer"/> supplied instead of
    /// built: null runs unpaced. Split out so a test can hand it a pacer with a tiny rate and a delay that
    /// does not sleep (#4823's live test) while the public entry point keeps one simple switch. <paramref name="nowUtc"/> is the
    /// instant every cutoff is taken from, the wall clock when null, so a test can seed rows against the same instant the sweep cuts at.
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
    /// The status + human message for the auditable run-record of a completed sweep (not the exception path,
    /// which writes a literal ERROR): SUCCESS when every table purged cleanly, WARNING when
    /// <paramref name="tablesFailed"/> &gt; 0 (some table's statement failed — already logged + isolated).
    /// Pure so the SUCCESS/WARNING branch and the message text are unit-testable without a live store.
    /// A non-null <paramref name="runLabel"/> (the manual <c>purge_now</c>, #4825) leads the message, so the
    /// record says which run it describes; null leaves the text exactly as the daily sweep has always written it.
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
    /// The label the on-demand <c>purge_now</c> run carries in its collection_log records (#4825), so a manual
    /// purge reads as one beside the daily sweep's records, and a custom horizon is named rather than lost with
    /// the command's result. The service log carries the same words.
    /// </summary>
    internal static string BuildManualPurgeLabel(int? customRetentionDays)
        => customRetentionDays is int days
            ? $"Manual purge (purge_now, custom retention {CountText.Plural(days, "day")})"
            : "Manual purge (purge_now)";

    /// <summary>
    /// The retention horizon of the object usage chain tables (#9349): the one <see cref="PurgeWithPacerAsync"/> resolves for
    /// <c>index_object_stats</c>, from the same per-collector retention and the same clamp, so the chain never keeps a day the raw table
    /// has dropped. A store whose collector set has no <c>index_object_stats</c> schedule gets the clamp floor, which keeps no derived day
    /// beyond a day the source could not have either.
    /// </summary>
    internal static int ObjectUsageChainRetentionDays(Func<string, int>? retentionDaysFor)
    {
        var source = ObjectUsageChain.SourceCollector;
        var configured = retentionDaysFor?.Invoke(source)
            ?? (CollectorScheduleDefaults.All.TryGetValue(source, out var schedule) ? schedule.RetentionDays : 1);
        return EffectivePurgeRetentionDays(source, configured);
    }

    /// <summary>
    /// Purges <c>collect.object_usage_snapshots</c> and <c>collect.object_usage_deltas</c> at <see cref="ObjectUsageChainRetentionDays"/> (#9349):
    /// <c>drop_chunks</c> where the table is a hypertable on a TimescaleDB store (the chunk width is the one <c>index_object_stats</c> has, so the same
    /// days go), and the time-sliced DELETE of a plain table otherwise, or where the drop failed. A table that is not there yet (a store behind V300)
    /// fails its statement, is warned about by the helper it runs through, and counts as failed for the pass. The closed rows of
    /// <c>collect.object_usage_runs</c> (<c>last_time</c> set and older than both the horizon and the oldest raw chunk still stored) are deleted in the same call, and so are the
    /// open runs of a pair with no raw row left; the open runs of a live pair never are.
    /// </summary>
    internal static async Task<(int TablesPurged, int RowsDeleted, int ChunksDropped, int TablesFailed)> PurgeObjectUsageChainAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, Func<string, int>? retentionDaysFor, DateTime utcNow, ILogger? logger,
        CancellationToken cancellationToken, RetentionWalPacer? walPacer = null)
    {
        var retentionDays = ObjectUsageChainRetentionDays(retentionDaysFor);
        var tablesPurged = 0;
        var rowsDeleted = 0;
        var chunksDropped = 0;
        var tablesFailed = 0;
        foreach (var bare in ObjectUsageChain.PerSnapshotTables)
        {
            var table = "collect." + bare;
            if (timescaleAvailable)
            {
                var (outcome, dropped) = await DropChunksOneAsync(postgres, table, retentionDays, logger, cancellationToken);
                if (outcome == DropChunksOutcome.Dropped)
                {
                    tablesPurged++;
                    chunksDropped += dropped;
                    continue;
                }

                if (outcome == DropChunksOutcome.GaveWay)
                {
                    continue;
                }

                /* drop_chunks failed (warned): the table is most likely still plain, so the DELETE below keeps its horizon. */
            }

            var deleted = await PurgeOneAsync(
                postgres, table, TimeSlicedDeleteSql(table, ObjectUsageChain.TimeColumn),
                utcNow.AddDays(-retentionDays), logger, cancellationToken, pacer: walPacer);
            if (deleted is null)
            {
                tablesFailed++;
            }
            else
            {
                tablesPurged++;
                rowsDeleted += deleted.Value;
            }
        }

        /* The runs table is plain: a run is not a per-snapshot row, so it has no chunk to drop. A closed run (last_time set) goes once its last
           snapshot is older than the horizon AND older than the oldest raw chunk still stored. The second bound is load-bearing: drop_chunks keeps
           a raw chunk until ALL of its range is past the horizon, so a chunk that straddles the horizon keeps raw rows past it, and the full fold
           still reads them. How far past depends on that chunk's own width, and a table narrowed from 24 h to 6 h keeps its older 24 h chunks, so
           no single interval gives the bound. The oldest surviving range_start does, whatever the interval history and whether or not the raw drop
           ran earlier in this pass: a closed run that ended before every surviving raw row covers none of them. A run purged earlier would leave
           those rows with no run, an answer with no fallback. The statement is sliced on last_time. */
        var horizon = utcNow.AddDays(-retentionDays);
        var oldestRawChunkStart = await ReadOldestRawChunkStartAsync(postgres, timescaleAvailable, logger, cancellationToken);
        var runsCutoff = oldestRawChunkStart is DateTime chunkStart ? (chunkStart < horizon ? chunkStart : horizon) : horizon - RunsFallbackMargin;
        var runsDeleted = await PurgeOneAsync(
            postgres, ObjectUsageChain.RunsTable, TimeSlicedDeleteSql(ObjectUsageChain.RunsTable, "last_time", "last_time IS NOT NULL"),
            runsCutoff, logger, cancellationToken, pacer: walPacer);
        if (runsDeleted is null)
        {
            tablesFailed++;
        }
        else
        {
            tablesPurged++;
            rowsDeleted += runsDeleted.Value;
        }

        /* A run still open (last_time NULL) means the index is present through the pair's newest snapshot, so it stays while the pair has
           raw rows. A pair collected no longer has none left once its raw chunks are dropped, and nothing closes its runs: they go here. */
        var deadPairRunsDeleted = await PurgeOneAsync(
            postgres, ObjectUsageChain.RunsTable, OpenRunsOfDeadPairsDeleteSql,
            utcNow.AddDays(-retentionDays), logger, cancellationToken, batchSize: SingleShotStatement, pacer: walPacer);
        if (deadPairRunsDeleted is null)
        {
            tablesFailed++;
        }
        else
        {
            /* Counted like the runs purge above: the pass takes every table the spent budget kept from starting back out of the count
               (TablesNotReached, one per paced statement), so a paced statement that is not counted here makes the count too low. */
            tablesPurged++;
            rowsDeleted += deadPairRunsDeleted.Value;
        }

        return (tablesPurged, rowsDeleted, chunksDropped, tablesFailed);
    }

    /// <summary>
    /// The open runs (<c>last_time</c> NULL) of every (server, database) pair that has no <c>index_object_stats</c> row left (#9349). <c>$1</c> is the
    /// raw horizon: a run first seen after it belongs to a pair whose raw rows the horizon cannot have dropped, so it is never looked at. Each pair is
    /// probed once, on the prefix of <c>idx_index_object_stats_object</c> (<c>server_id, database_name</c>): a live pair stops at its first row and a
    /// dead pair has no row to find, so the probe costs one index descent per pair and not one per run. The probe is a <c>LATERAL</c> with <c>LIMIT 1</c> on purpose:
    /// written as <c>NOT EXISTS</c> the planner chose a hash anti join that read every raw row of the table.
    /// </summary>
    internal const string OpenRunsOfDeadPairsDeleteSql = @"
WITH open_pairs AS
(
    SELECT DISTINCT
        r.server_id,
        r.database_name
    FROM collect.object_usage_runs AS r
    WHERE r.last_time IS NULL
    AND   r.first_time < $1
),
dead_pairs AS
(
    SELECT
        p.server_id,
        p.database_name
    FROM open_pairs AS p
    LEFT JOIN LATERAL
    (
        SELECT
            1 AS present
        FROM collect.index_object_stats AS s
        WHERE s.server_id = p.server_id
        AND   s.database_name = p.database_name
        LIMIT 1
    ) AS probe
      ON true
    WHERE probe.present IS NULL
)
DELETE FROM collect.object_usage_runs AS r
USING dead_pairs AS d
WHERE r.last_time IS NULL
AND   r.server_id = d.server_id
AND   r.database_name = d.database_name";

    /// <summary>How long past the raw horizon a closed run is kept when the oldest raw chunk cannot be read (no TimescaleDB, no hypertable, no chunk, or the read failed): TimescaleDB's default chunk width, the safe side (a run kept longer never gives a wrong answer).</summary>
    internal static readonly TimeSpan RunsFallbackMargin = TimeSpan.FromDays(7);

    /// <summary>
    /// The <c>range_start</c> of the oldest chunk <c>collect.index_object_stats</c> still has (#9349), as naive UTC, read from
    /// <c>timescaledb_information.chunks</c>: no raw row is older than it. Null where the store has no TimescaleDB, the table is no hypertable or has no
    /// chunk, or the read fails (warned); the caller then keeps closed runs <see cref="RunsFallbackMargin"/> past the raw horizon.
    /// </summary>
    internal static async Task<DateTime?> ReadOldestRawChunkStartAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, ILogger? logger, CancellationToken cancellationToken)
    {
        if (!timescaleAvailable)
        {
            return null;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            /* AT TIME ZONE 'UTC' collapses the catalog's timestamptz to the naive-UTC every stored timestamp follows. */
            using var command = new NpgsqlCommand(@"
SELECT
    min(c.range_start) AT TIME ZONE 'UTC'
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = 'collect'
AND   c.hypertable_name = $1", connection) { CommandTimeout = DeleteTimeoutSeconds };
            command.Parameters.AddWithValue(ObjectUsageChain.SourceCollector);
            return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Retention purge could not read the oldest chunk of {Table}; its object usage runs are kept {Days} days past the raw horizon instead.",
                ObjectUsageChain.SourceCollector, RunsFallbackMargin.TotalDays);
            return null;
        }
    }

    /// <summary>
    /// The batched purge statement for one collector table — deletes expired rows one time slice at a time
    /// on the definition's own prefix time column ("collection_time" almost everywhere; the config snapshots
    /// purge on "capture_time"), executed in a loop until the table is drained (<see cref="PurgeOneAsync"/>).
    /// Table and column names come from the shared catalog constants, never from user input, so
    /// interpolation is safe here — the same reasoning as the runner's watermark read
    /// (DarlingCollectorRunner.GetLastCollectedTimeAsync).
    /// </summary>
    internal static string DeleteSqlFor(ICollectorSchemaInfo schema)
        => schema switch
        {
            AttentionCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            ResourceGovernorStatsCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            SsrsExecutionLogCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            ObjectDependenciesCollector => ObjectListSliceDeleteSql(ObjectDependenciesTable),
            ObjectInventoryCollector => ObjectListSliceDeleteSql(ObjectInventoryTable),
            _ => TimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
        };

    /// <summary>The dependency list table (#8784 part 2), as <see cref="DeleteSqlFor"/> and <see cref="DroppedDatabaseObjectListDeleteSql"/> name it.</summary>
    internal const string ObjectDependenciesTable = "collect.object_dependencies";

    /// <summary>The object list table (#8784), as <see cref="DeleteSqlFor"/> and <see cref="DroppedDatabaseObjectListDeleteSql"/> name it.</summary>
    internal const string ObjectInventoryTable = "collect.object_inventory";

    /// <summary>
    /// The daily per-database list tables with the collector that owns each (#9706): the tables <see cref="ObjectListSliceDeleteSql"/> and
    /// <see cref="DroppedDatabaseObjectListDeleteSql"/> run over, each at its own collector's retention.
    /// </summary>
    internal static readonly (string Table, string Collector)[] ObjectListTables =
    [
        (ObjectDependenciesTable, "object_dependencies"),
        (ObjectInventoryTable, "object_inventory"),
    ];

    /// <summary>
    /// #8784 follow-up, #9706: the time-sliced purge of a daily per-database list table, <see cref="ObjectDependenciesTable"/> or
    /// <see cref="ObjectInventoryTable"/>. Every read takes only a database's NEWEST capture: a view a database's dependency list names
    /// counts as used, and a database's object list is what <c>get_object_usage</c> reports. A list must not age out while it is still the
    /// newest one: a database whose capture fails for longer than the retention (a lost grant, the database leaving
    /// <c>index_object_stats</c>'s scope, a collector failing there) would otherwise read as having no list, and another database's view that
    /// only it named would read "Not used in window". So an expired row goes only while a newer capture of the same (server, database)
    /// exists. A dropped database's list goes through <see cref="DroppedDatabaseObjectListDeleteSql"/>. A removed server's last lists stay,
    /// one capture per database: no read looks at them, and the same server added again (the same server_id) finds them until its first
    /// capture replaces them.
    /// <para>Each (server_id, database_name) pair is listed with a skip scan over the table's <c>(server_id, database_name, collection_time)</c>
    /// index (<c>idx_object_dependencies_database</c>, <c>idx_object_inventory_database</c>), and its newest capture is one backward seek on
    /// the same index. Written as <c>EXISTS (newer capture)</c> inside <see cref="TimeSlicedDeleteSql"/>, the planner turns the test into a
    /// hash semi join on (server_id, database_name) with the time test as a join filter, so every row the EXISTS rejects walks its whole hash
    /// bucket, and a kept list of R rows costs about R squared checks (a 150,000-row list runs past 180 s, and a list can reach 200,000 rows,
    /// <c>MaxRowsPerDatabase</c>). Here the newest time is found once per pair.</para>
    /// <para>The slice is the shape <see cref="TimeSlicedDeleteSql"/> writes: the oldest expired day that has a row to delete, one
    /// <see cref="TimescaleSupport.ChunkIntervalDays"/> wide, per execution. <c>slice_start</c> is taken over the deletable rows only, so a
    /// kept row never anchors an empty slice. When none is left it is NULL, every comparison is unknown, nothing is deleted, and the drain
    /// loop stops as it does for every other table. <c>$1</c> is the cutoff.</para>
    /// </summary>
    /// <param name="table">One of <see cref="ObjectListTables"/>' tables, schema-qualified. A catalog constant, never user input, so
    /// interpolating it is safe.</param>
    internal static string ObjectListSliceDeleteSql(string table) => $@"
WITH RECURSIVE
    pairs AS
(
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE o.database_name IS NOT NULL
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    )
    UNION ALL
    SELECT nx.server_id, nx.database_name
    FROM pairs AS p
    CROSS JOIN LATERAL
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE (o.server_id, o.database_name) > (p.server_id, p.database_name)
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    ) AS nx
),
    newest AS MATERIALIZED
(
    SELECT
        p.server_id,
        p.database_name,
        (
            SELECT max(o.collection_time)
            FROM {table} AS o
            WHERE o.server_id = p.server_id
            AND   o.database_name = p.database_name
        ) AS newest_time
    FROM pairs AS p
),
    slice AS MATERIALIZED
(
    SELECT min(d.collection_time) AS slice_start
    FROM {table} AS d
    JOIN newest AS n ON n.server_id = d.server_id AND n.database_name = d.database_name
    WHERE d.collection_time < $1
    AND   d.collection_time < n.newest_time
)
DELETE FROM {table} AS d
USING newest AS n, slice AS s
WHERE n.server_id = d.server_id
AND   n.database_name = d.database_name
AND   d.collection_time < $1
AND   d.collection_time < n.newest_time
AND   d.collection_time >= s.slice_start
AND   d.collection_time < s.slice_start + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";

    /// <summary>
    /// #8784 follow-up, #9706: the rows of a database the server no longer has, in a daily per-database list table
    /// (<see cref="ObjectDependenciesTable"/> or <see cref="ObjectInventoryTable"/>). A kept newest list (<see cref="ObjectListSliceDeleteSql"/>)
    /// of a dropped database would stay for good, and a dependency list would keep its references alive, so it goes once both hold: it is
    /// past the retention cutoff ($1), and the server's newest <c>collect.database_states</c> capture (an unfiltered <c>sys.databases</c>
    /// read, every minute by default) is newer than the list and does not name the database. The cutoff keeps a database that is briefly
    /// gone (detached and attached again, renamed and renamed back) until its next capture replaces the list.
    /// <para>Each server's newest <c>database_states</c> capture is found with one backward seek on the (server_id, collection_time) index.
    /// Its names are read once, behind the MATERIALIZED and <c>OFFSET 0</c> fence. The keep or drop decision is made per (server_id,
    /// database_name) pair, never per row, and only the dropped pairs' rows are deleted, by a range on the table's
    /// <c>(server_id, database_name, collection_time)</c> index. Testing NOT EXISTS against <c>database_states</c> for every expired row
    /// makes the planner build a hash anti join over every <c>database_states</c> row (millions on a large store, decompressed and spilled
    /// to disk on TimescaleDB).</para>
    /// <para>The <c>u</c> EXISTS keeps every list on a server whose newest capture names no user database (<c>database_id</c> above 4).
    /// That is what a login that lost VIEW ANY DATABASE sees: <c>sys.databases</c> then shows only master, tempdb and the databases the
    /// login owns, and without the check every list on that server would drop once it passed the cutoff, the lost-grant case this purge
    /// exists to survive. A server with no <c>database_states</c> rows (that collector off, or Azure SQL Database, where it does not run)
    /// has no <c>newest</c> row, so it keeps its lists too: that errs toward "used".</para>
    /// </summary>
    /// <param name="table">One of <see cref="ObjectListTables"/>' tables, schema-qualified. A catalog constant, never user input, so
    /// interpolating it is safe.</param>
    internal static string DroppedDatabaseObjectListDeleteSql(string table) => $@"
WITH RECURSIVE
    pairs AS
(
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE o.database_name IS NOT NULL
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    )
    UNION ALL
    SELECT nx.server_id, nx.database_name
    FROM pairs AS p
    CROSS JOIN LATERAL
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE (o.server_id, o.database_name) > (p.server_id, p.database_name)
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    ) AS nx
),
    newest AS MATERIALIZED
(
    SELECT sv.server_id, s.collection_time
    FROM (SELECT DISTINCT p.server_id FROM pairs AS p) AS sv
    CROSS JOIN LATERAL
    (
        SELECT st.collection_time
        FROM collect.database_states AS st
        WHERE st.server_id = sv.server_id
        ORDER BY st.collection_time DESC
        LIMIT 1
    ) AS s
),
    named AS MATERIALIZED
(
    SELECT n.server_id, st.database_name, st.database_id
    FROM newest AS n
    CROSS JOIN LATERAL
    (
        SELECT st.database_name, st.database_id
        FROM collect.database_states AS st
        WHERE st.server_id = n.server_id
        AND   st.collection_time = n.collection_time
        OFFSET 0
    ) AS st
),
    gone AS MATERIALIZED
(
    SELECT p.server_id, p.database_name, n.collection_time AS state_time
    FROM pairs AS p
    JOIN newest AS n ON n.server_id = p.server_id
    WHERE EXISTS (SELECT 1 FROM named AS u WHERE u.server_id = n.server_id AND u.database_id > 4)
    AND   NOT EXISTS (SELECT 1 FROM named AS m WHERE m.server_id = p.server_id AND m.database_name = p.database_name)
)
DELETE FROM {table} AS d
USING gone AS g
WHERE d.server_id = g.server_id
AND   d.database_name = g.database_name
AND   d.collection_time < $1
AND   d.collection_time < g.state_time";

    /// <summary>
    /// #8719: <see cref="TimeSlicedDeleteSql"/> for a plain table whose only index is <c>(server_id, {col})</c> and whose
    /// rows are scattered through the heap (the attention table: a large field store holds tens of millions of rows,
    /// and inserts reuse freed pages, so one day of rows sits on most of the heap). It deletes exactly the same rows
    /// as <see cref="TimeSlicedDeleteSql"/>, one oldest day per execution, ended by the same empty-slice rule.
    /// <para>What changes is how the oldest expired time is found. Each <c>min({col})</c> in the plain shape is a scan of
    /// every expired index entry, and once a purge has deleted rows from a page that page is no longer all-visible
    /// until autovacuum reaches it, so the next day's two <c>min()</c> scans fetch most of those heap pages: the DELETE
    /// then reads the heap three times instead of once. Here the server ids are listed with a loose index scan (one
    /// index probe per server), each server's oldest expired time is one index probe on <c>(server_id, {col})</c>,
    /// and the smallest of those is the same global minimum, computed once for both bounds.</para>
    /// <para>Needs <c>(server_id, {col})</c> as an index: only the attention table (V179) and the plain
    /// resource_governor_stats (V344, #10539) and ssrs_execution_log (V363, #1119) tables are routed here, and the loose scan is unsafe on a table without that index. Table and column come from catalog constants (never user
    /// input), so interpolation is safe.</para>
    /// </summary>
    internal static string ServerIndexedTimeSlicedDeleteSql(string table, string timeColumn)
        => $"WITH RECURSIVE server_ids(server_id) AS ("
         + $" SELECT min(server_id) FROM {table}"
         + $" UNION ALL"
         + $" SELECT (SELECT min(a.server_id) FROM {table} AS a WHERE a.server_id > server_ids.server_id)"
         + $" FROM server_ids WHERE server_ids.server_id IS NOT NULL),"
         + $" oldest AS ("
         + $" SELECT min((SELECT min(a.{timeColumn}) FROM {table} AS a WHERE a.server_id = server_ids.server_id AND a.{timeColumn} < $1)) AS slice_start"
         + $" FROM server_ids WHERE server_ids.server_id IS NOT NULL)"
         + $" DELETE FROM {table} WHERE {timeColumn} < $1"
         + $" AND {timeColumn} >= (SELECT slice_start FROM oldest)"
         + $" AND {timeColumn} < (SELECT slice_start FROM oldest) + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";

    /// <summary>
    /// The batched purge statement: delete the OLDEST one-day slice of expired rows per execution —
    /// <c>WHERE {col} &lt; $1 AND {col} in [min expired, min expired + 1 day)</c> — repeated until a slice
    /// deletes nothing. This replaced a <c>ctid IN (SELECT ctid … LIMIT 10000)</c> row-cap idiom (#1564):
    /// reading the <c>ctid</c> system column through TimescaleDB's transparent decompression is unsupported
    /// ("transparent decompression only supports tableoid system column" — reproduced on the pinned 2.28.1),
    /// so the moment ANY in-range chunk was compressed the whole statement errored and the table silently
    /// kept its expired rows. A plain time-range predicate instead rides TimescaleDB's DML decompression,
    /// which IS supported on compressed chunks — and is a no-op cost on plain tables.
    /// <para>The slice width doubles as the work bound: one day of arrival volume per statement — exactly
    /// what a steady-state daily purge deletes in total, so a long backlog is drained in day-sized units the
    /// store already sustains daily (the old 10k row cap served the same goal; a day is also precisely one
    /// chunk on a hypertable, <see cref="TimescaleSupport.ChunkIntervalDays"/>). Both <c>min({col})</c>
    /// subqueries evaluate against the same statement snapshot, so they are always equal; when no expired
    /// rows remain, <c>min</c> is NULL, every comparison is unknown, zero rows delete, and the drain loop
    /// stops. In production the hypertables purge via <c>drop_chunks</c>, so this path runs on plain tables
    /// (a plain-PostgreSQL store, config_alert_log) or as the fallback when a hypertable's
    /// <c>drop_chunks</c> failed — where compressed chunks are LIKELY, which is what makes the
    /// compressed-safe shape load-bearing. <c>$1</c> is bound once and referenced by all three positions.
    /// Table/column come from catalog constants (never user input), so interpolation is safe.</para>
    /// <para><paramref name="extraPredicate"/> narrows WHICH rows are eligible — currently only
    /// <see cref="TerminalCommandStatuses"/>, so the command purge cannot touch a live command. It is
    /// applied to the DELETE <b>and to both <c>min()</c> subqueries</b>, which is load-bearing, not cosmetic:
    /// with the predicate on the DELETE alone, a slice anchored on an INELIGIBLE row's timestamp would
    /// delete zero rows, and the drain loop's "a slice that clears nothing means we are done" termination
    /// would stop the purge with older eligible rows still in the table. Like the table and column it is a
    /// compile-time constant, never user input.</para>
    /// </summary>
    internal static string TimeSlicedDeleteSql(string table, string timeColumn, string? extraPredicate = null)
    {
        var and = extraPredicate is null ? string.Empty : $" AND {extraPredicate}";
        var expired = $"{timeColumn} < $1{and}";

        return $"DELETE FROM {table} WHERE {expired}"
             + $" AND {timeColumn} >= (SELECT min({timeColumn}) FROM {table} WHERE {expired})"
             + $" AND {timeColumn} < (SELECT min({timeColumn}) FROM {table} WHERE {expired}) + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";
    }

    /* #9796: the slice DELETE of a table whose expired rows are scattered through the heap runs with the plain index
       scan off. SET LOCAL lasts to the end of the transaction, and that transaction holds the one DELETE, so the
       bounds probe and every other statement of the purge keep their plans. With the setting on, the planner costs an
       Index Scan cheapest for the slice and reads the heap in index order, one random page for each row. With it off
       the DELETE is a Bitmap Heap Scan, which reads the same pages in heap order with read-ahead. On a lab copy of
       collect.query_tag_sightings (13.5M rows, one day is 450k rows on 416k heap pages, cold cache) the DELETE of one
       day takes about 50 s as a Bitmap Heap Scan against about 300 s as an Index Scan. The planner picks the Index Scan
       even with the slice's real bounds as parameters, because last_seen follows heap position closely over the whole table
       (a correlation of 0.98 on a lab store) while the rows of one expired day lie all over the heap, so it prices one
       random read a row as if the rows were neighbours. The sightings move (#9705, ExecuteSightingsMoveSliceAsync) runs its
       DELETE under this same setting through WithSliceDeleteScanSettingAsync, so the two never carry a setting of their own. */
    internal const string SliceDeleteScanSettingSql = "SET LOCAL enable_indexscan = off";

    /// <summary>
    /// #9796: runs a slice probe (already bound to its parameters) that selects the slice's start and end, and returns them, or null
    /// when the start is NULL because no expired row is left.
    /// </summary>
    internal static async Task<(DateTime Start, DateTime End)?> ReadSliceBoundsAsync(NpgsqlCommand probe, CancellationToken cancellationToken)
    {
        await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken))
        {
            return null;
        }

        return (reader.GetDateTime(0), reader.GetDateTime(1));
    }

    /// <summary>
    /// #9796: runs <paramref name="body"/> in a transaction of its own on <paramref name="connection"/> under
    /// <see cref="SliceDeleteScanSettingSql"/>, commits, and returns what the body returned. A throw out of the body rolls
    /// the transaction back, which also ends the setting.
    /// </summary>
    internal static async Task<T> WithSliceDeleteScanSettingAsync<T>(
        NpgsqlConnection connection,
        Func<NpgsqlTransaction, CancellationToken, Task<T>> body,
        CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        using (var setting = new NpgsqlCommand(SliceDeleteScanSettingSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
        {
            await setting.ExecuteNonQueryAsync(cancellationToken);
        }

        var result = await body(transaction, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return result;
    }

    /// <summary>
    /// #7643: every schema version of a (history key, database) that no capture-state row points at with a <c>last_seen_in_scope_at</c>
    /// at or after <c>$1</c>, and none of whose versions closed at or after <c>$1</c>: a history moved to another key (the pass closed its
    /// current versions at the move) ages out over the window through the closed-version purge. The key is written as
    /// <c>SchemaHistoryReader</c> writes it (a server key has no group, a group key no server). Children go by ON DELETE CASCADE.
    /// </summary>
    /* The histories to keep are listed once, then every version is anti-joined against that list on plain equality, so the planner can
       hash it: a per-row probe of schema_objects for a stale history scanned every version of that history for each of its versions.
       The key is one text value per kind ('g' and the group id, or 's' and the server id): the CHECK on schema_objects makes exactly one
       of the two set, and a state row names the group when it has one. The closed versions inside the window are found through
       idx_schema_objects_closed (valid_to). */
    internal const string StaleSchemaHistoryDeleteSql = @"
WITH keep AS
(
    SELECT
        CASE WHEN s.history_ag_group_id IS NOT NULL THEN 'g' || s.history_ag_group_id::text ELSE 's' || s.history_server_id::text END AS history_key,
        s.database_name
    FROM collect.schema_capture_state AS s
    WHERE s.last_seen_in_scope_at >= $1
    AND   (s.history_ag_group_id IS NOT NULL OR s.history_server_id IS NOT NULL)
    UNION
    SELECT
        CASE WHEN v.ag_group_id IS NOT NULL THEN 'g' || v.ag_group_id::text ELSE 's' || v.server_id::text END,
        v.database_name
    FROM collect.schema_objects AS v
    WHERE v.valid_to >= $1
)
DELETE FROM collect.schema_objects AS o
WHERE NOT EXISTS
(
    SELECT
        1
    FROM keep AS k
    WHERE k.database_name = o.database_name
    AND   k.history_key = CASE WHEN o.ag_group_id IS NOT NULL THEN 'g' || o.ag_group_id::text ELSE 's' || o.server_id::text END
)";

    /// <summary>
    /// #8798: <c>$1</c> for the column statistics sweep, the rule the schema histories use: now less the <c>column_stats</c> retention
    /// (<paramref name="retentionDaysFor"/>, the fleet override or the shipped default, through <see cref="EffectivePurgeRetentionDays"/>, so
    /// never under one day). A database no run of any server stamped since then is out of every server's scope.
    /// </summary>
    internal static DateTime ColumnStatsStaleCutoff(DateTime utcNow, Func<string, int>? retentionDaysFor) =>
        utcNow.AddDays(-EffectivePurgeRetentionDays(
            "column_stats", retentionDaysFor?.Invoke("column_stats") ?? CollectorScheduleDefaults.All["column_stats"].RetentionDays));

    /// <summary>
    /// #8798: every current column statistics row of a (history key, database) that no <c>collect.column_stats_state</c> row of any server
    /// points at with a <c>last_seen_in_scope_at</c> at or after <c>$1</c>. Both tables carry the same <c>history_key</c> text (the run
    /// log's: 'server:' and the server id, or 'ag:' and the group id), and the rows are keyed by it, so the join is the primary key's prefix.
    /// </summary>
    internal const string StaleColumnStatsDeleteSql = @"
DELETE FROM collect.column_stats AS o
WHERE NOT EXISTS
(
    SELECT
        1
    FROM collect.column_stats_state AS s
    WHERE s.history_key = o.history_key
    AND   s.database_name = o.database_name
    AND   s.last_seen_in_scope_at >= $1
)";

    /// <summary>
    /// The CEILING on rows per statement for the plan dimension's purge (#2386, reframed by #4130) — not a
    /// fixed batch size any more. <see cref="NextPlanDimBatchCap"/> adapts the actual cap toward
    /// <see cref="PlanDimBatchTargetSeconds"/> between <see cref="PlanDimDeleteRowFloor"/> and this value,
    /// every run starting back here.
    ///
    /// <para><b>Why a constant ceiling wasn't enough (#4130).</b> Originally measured on the use2 store
    /// (133 GB / 12.4 M rows) at ~1,000 rows/sec, worst observed 834 rows/sec — 50 k costing ~50 s against
    /// the 300 s timeout, "about 5x margin". A large field store's first-start purge instead averaged
    /// 152.7 s per batch (max 195.8 s, ~330 rows/sec) — a ~2x margin, not 5x — and its sixth batch passed
    /// 300 s, was cancelled by the client, and failed the whole table for the day. That store's
    /// <c>query_plan_dim</c> is 67 GB, 63 GB of it TOAST, with autovacuum debt on the TOAST relation at the
    /// time. A different field store, by contrast, averaged 30.7 s per 50 k batch (max 43.2 s) — comfortably
    /// under target, needing no shrink at all. The ceiling stays sized for that fast case; the adaptive
    /// floor below protects the slow one.</para>
    /// </summary>
    internal const int PlanDimDeleteRowCap = 50_000;

    /// <summary>
    /// The CEILING on rows per statement for the two Query Store interval tables' purges (#5569), the same
    /// adaptive drain the plan dimension uses (<see cref="NextPlanDimBatchCap"/> grows it on fast batches and
    /// halves it on a timeout, between <see cref="PlanDimDeleteRowFloor"/> and this). Their rows have no TOAST
    /// (~1.1 KB each), so a batch at this ceiling is far cheaper than a plan-dim batch; the adaptive sizing
    /// finds the real rate on each store.
    /// </summary>
    internal const int IntervalDeleteRowCap = PlanDimDeleteRowCap;

    /// <summary>What <see cref="PurgeIntervalTableAsync"/> adds to the sweep's tallies.</summary>
    internal readonly record struct IntervalPartitionPurge(int Purged, int RowsDeleted, int Failed);

    /// <summary>
    /// The plain DELETE on a table's DEFAULT partition (#5571): rows older than the cutoff. Normally 0 rows, because
    /// create-ahead keeps DEFAULT empty. Named by table, never the parent, so it never touches a daily partition.
    /// </summary>
    internal static string DefaultPartitionDeleteSql(QueryStoreIntervalPartitions.IntervalTable table) =>
        $"DELETE FROM {table.Default} WHERE first_execution_time < $1";

    /// <summary>
    /// The 24 h retention for one day-partitioned Query Store interval table (#5571), in three independent parts, each
    /// failure-isolated so one never stops the next:
    /// <list type="number">
    /// <item><description><b>Drops.</b> <see cref="QueryStoreIntervalPartitions.DropExpiredAsync"/>, the same code the
    /// hourly step runs: every whole expired day, and the legacy table only when promotion is DONE and its bound S is
    /// at or below the cutoff. Before promotion the legacy table holds every row and is never dropped. A lock timeout
    /// is retried by the next hourly pass, not an error.</description></item>
    /// <item><description><b>The legacy table's row-capped purge (#5569).</b> It names <c>X_legacy</c>, never the
    /// parent: a <c>ctid</c> repeats across partitions, so <c>ctid IN (SELECT ctid ...)</c> against the parent could
    /// delete live rows of another day. Skipped, with no warning, when the legacy table no longer exists. Also skipped once
    /// the parent is promoted and the legacy table has a bound S: the drops above take the whole table when S reaches the
    /// cutoff, so deleting its expired rows until then is wasted work.</description></item>
    /// <item><description><b>The DEFAULT partition</b>, a plain DELETE of rows older than the cutoff, skipped when
    /// DEFAULT does not exist.</description></item>
    /// </list>
    /// The cutoff is <c>utcNow - HorizonDays</c>, the same value the drops use.
    /// </summary>
    internal static async Task<IntervalPartitionPurge> PurgeIntervalTableAsync(
        NpgsqlDataSource postgres,
        QueryStoreIntervalPartitions.IntervalTable table,
        DateTime utcNow,
        ILogger? logger,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        var purged = 0;
        var rows = 0;
        var failed = 0;
        var cutoff = utcNow.AddDays(-table.HorizonDays);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await QueryStoreIntervalPartitions.DropExpiredAsync(
                connection, table, utcNow, logger ?? NullLogger.Instance, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failed++;
            logger?.LogWarning(
                "Retention could not drop expired partitions of {Table}: {Failure}", table.Parent, DescribePurgeFailure(ex));
        }

        /* After the drops: a legacy table that was just dropped has nothing left to row-delete. */
        var legacyExists = await RelationExistsAsync(postgres, table.Legacy, logger, cancellationToken);
        if (legacyExists is null)
        {
            failed++;
        }
        else if (legacyExists.Value && !await LegacyDropsWholeAsync(postgres, table, logger, cancellationToken))
        {
            /* Not promoted (or no readable bound S): the legacy table holds live data and is never dropped, so its expired rows
               are row-purged by name. Once promoted with a bound S, DropExpiredAsync drops the whole table when S is at or
               before the cutoff, and row-deleting its expired rows until then is wasted WAL, index work and vacuum (the
               production store spent about 4 minutes a day on it). Every reader of these tables filters at its own analysis
               window, so an expired legacy row left until the drop is never read as a wrong answer. */
            var legacyDeleted = await PurgeOneAsync(
                postgres, table.Legacy,
                RowCappedDeleteSql(table.Legacy, "first_execution_time", IntervalDeleteRowCap),
                cutoff, logger, cancellationToken,
                batchSize: IntervalDeleteRowCap,
                adaptiveRowCapTimeColumn: "first_execution_time",
                pacer: pacer);
            if (legacyDeleted is not null)
            {
                purged++;
                rows += legacyDeleted.Value;
            }
            else if (await RelationExistsAsync(postgres, table.Legacy, logger, cancellationToken) != false)
            {
                /* A failed purge counts, unless the hourly step dropped the legacy table between the probe above and the
                   purge (#5571 review L3): its DELETE then fails with 42P01, and there is nothing left to purge. */
                failed++;
            }
        }

        var defaultExists = await RelationExistsAsync(postgres, table.Default, logger, cancellationToken);
        if (defaultExists is null)
        {
            failed++;
        }
        else if (defaultExists.Value)
        {
            var defaultDeleted = await PurgeOneAsync(
                postgres, table.Default, DefaultPartitionDeleteSql(table), cutoff, logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: pacer);
            if (defaultDeleted is not null)
            {
                purged++;
                rows += defaultDeleted.Value;
            }
            else
            {
                failed++;
            }
        }

        return new IntervalPartitionPurge(purged, rows, failed);
    }

    /// <summary>
    /// True when the legacy table's rows are left for <see cref="QueryStoreIntervalPartitions.DropExpiredAsync"/> to drop whole:
    /// the parent is promoted and the legacy table carries a bound S the drop can read. An unpromoted store, a bound that does
    /// not parse (the drop never takes such a table) and a state read that fails all return false, so the row purge runs as
    /// it did before.
    /// </summary>
    private static async Task<bool> LegacyDropsWholeAsync(
        NpgsqlDataSource postgres, QueryStoreIntervalPartitions.IntervalTable table, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            var state = await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, cancellationToken);
            return state.Promoted && state.LegacyExists && state.LegacyUpper.HasValue;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Retention could not read the partition state of {Table}: {Failure}", table.Parent, DescribePurgeFailure(ex));
            return false;
        }
    }

    /// <summary>Whether a schema-qualified relation exists: true or false, or null (warned) when the probe itself failed.</summary>
    private static async Task<bool?> RelationExistsAsync(
        NpgsqlDataSource postgres, string qualifiedName, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection) { CommandTimeout = 30 };
            command.Parameters.AddWithValue(qualifiedName);
            return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Retention could not probe for {Table}: {Failure}", qualifiedName, DescribePurgeFailure(ex));
            return null;
        }
    }

    /// <summary>
    /// The plan dimension's purge statement: capped by ROW COUNT rather than by a time slice (#2386).
    ///
    /// <para><b>Why the time slice cannot work here.</b> <see cref="TimeSlicedDeleteSql"/> bounds work at
    /// one day, justified as "exactly what a steady-state daily purge deletes in total". True, and that is
    /// the problem for this table: a day is ~755 k rows whose gzipped plan XML averages ~9.5 KB, so one
    /// statement must remove <b>~7 GB of TOAST</b>. Measured, that needs ~755 s against a 300 s command
    /// timeout — 2.5x over, not borderline. It times out, the statement rolls back, nothing is deleted,
    /// and the next sweep retries the identical doomed slice. Retention on the largest table in the store
    /// stops permanently, and the table only grows. No choice of horizon avoids it: the slice width is set
    /// by the data at the old end, not by where the cutoff sits, so stepping the horizon down one day at a
    /// time meets the same full day at the first step.</para>
    ///
    /// <para><b>Why a row cap is available here specifically.</b> The <c>ctid</c> row-cap idiom was
    /// abandoned in #1564 because reading the <c>ctid</c> system column through TimescaleDB's transparent
    /// decompression is unsupported, so it errored the moment any in-range chunk was compressed.
    /// <c>query_plan_dim</c> is a PLAIN table, never a hypertable — that constraint has never applied to
    /// it, and the fact tables that do need the compressed-safe shape keep
    /// <see cref="TimeSlicedDeleteSql"/>.</para>
    ///
    /// <para><c>ORDER BY {timeColumn}</c> keeps the delete oldest-first, which the index on that column
    /// serves directly (measured: the planner takes an index-only scan, and the sibling <c>min()</c> probe
    /// costs 0.364 ms — the scan was never the expense). Oldest-first matters because progress has to be
    /// monotonic: an unordered cap would nibble arbitrary rows and leave the floor where it was.</para>
    /// </summary>
    internal static string RowCappedDeleteSql(string table, string timeColumn, int cap) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + $"ORDER BY {timeColumn} LIMIT {cap})";

    /// <summary>
    /// <see cref="RowCappedDeleteSql"/> with a forward-moving keyset cursor and <c>RETURNING</c> the time column
    /// (#5569), the statement the adaptive drain runs. With <paramref name="hasCursor"/> the subquery adds
    /// <c>AND {timeColumn} &gt;= $2</c> so the ordered index scan starts at the cursor instead of the bottom of
    /// the index, where the entries of rows earlier batches deleted still sit until vacuum (batch k would
    /// otherwise re-read the k-1 batches before it: O(n^2) over a large backlog). The first batch of a pass
    /// has no cursor and starts at the bottom. <c>RETURNING</c> hands back the deleted rows' time values so the
    /// caller can take their maximum as the next cursor.
    /// </summary>
    internal static string CursoredRowCappedDeleteSql(string table, string timeColumn, int cap, bool hasCursor) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + (hasCursor ? $"AND {timeColumn} >= $2 " : string.Empty)
      + $"ORDER BY {timeColumn} LIMIT {cap}) RETURNING {timeColumn}";

    /// <summary>
    /// Runs one <see cref="CursoredRowCappedDeleteSql"/> batch and returns the rows it deleted and the largest
    /// time value among them (null when it deleted nothing), the next batch's cursor. The statement autocommits,
    /// so a batch that completes is durable; one that times out rolls back whole.
    /// </summary>
    internal static async Task<(int Deleted, DateTime? MaxDeleted)> ExecuteCursoredBatchAsync(
        NpgsqlConnection connection, string table, string timeColumn, int cap, DateTime cutoff, DateTime? cursor,
        CancellationToken cancellationToken, Func<int, bool, string>? cursoredSql = null)
    {
        using var command = new NpgsqlCommand(
            cursoredSql is null
                ? CursoredRowCappedDeleteSql(table, timeColumn, cap, cursor is not null)
                : cursoredSql(cap, cursor is not null),
            connection)
        { CommandTimeout = DeleteTimeoutSeconds };
        command.Parameters.AddWithValue(cutoff);
        if (cursor is not null)
        {
            command.Parameters.AddWithValue(cursor.Value);
        }

        var count = 0;
        DateTime? max = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            count++;
            var value = reader.GetDateTime(0);
            if (max is null || value > max)
            {
                max = value;
            }
        }

        return (count, max);
    }

    /// <summary>
    /// A row-capped purge with NO <c>ORDER BY</c> (#4250 item 3) — the sibling of
    /// <see cref="RowCappedDeleteSql"/> for a table with no <c>last_seen</c> btree
    /// (<see cref="QueryStorePlanMap"/>, whose V149 migration dropped it): with no
    /// index, <c>ORDER BY {timeColumn}</c> forces a sort of every row under the cutoff before the
    /// <c>LIMIT</c> can apply, which is a second full pass over exactly the rows the seq scan already read.
    /// Dropping it removes that pass; the row cap and the drain contract are unchanged.
    /// <see cref="QueryStoreTextStore"/>'s prune (<see cref="QueryStoreTextSeen.PruneSql"/>) is capped and
    /// unordered for the same reason, over its narrow seen table.
    ///
    /// <para><b>Why dropping the ordering is still correct here, unlike the case
    /// <see cref="RowCappedDeleteSql"/>'s own doc warns against.</b> That doc's "an unordered cap would
    /// nibble arbitrary rows and leave the floor where it was" describes a MOVING cutoff recomputed from
    /// the table's own remaining minimum each call — nibbling from the middle there really can strand old
    /// rows below a floor that never advances. This builder's cutoff is FIXED: it is the caller's own
    /// <c>$1</c>, computed once from wall time before the drain starts (<see cref="ComputeMapCutoff"/> for
    /// the map, the fact-horizon-plus-margin sum for text), not from what happened to survive the last
    /// batch. Every row the predicate matches is expired by that same fixed cutoff regardless of which ones
    /// a given batch happens to take, and each batch deletes rows the predicate matched, so the matching set
    /// strictly shrinks every round. A drain that keeps taking rows from a strictly shrinking set reaches
    /// empty in a bounded number of rounds — arbitrary selection changes WHICH rows go in which round, never
    /// WHETHER the drain terminates or converges on the same fixed floor. "Leave the floor where it was" is
    /// exactly what cannot happen: there is no floor to leave behind, only a set that only ever gets
    /// smaller.</para>
    ///
    /// <para>The #2316 margin ordering (<see cref="ComputeMapCutoff"/>, the text-outlives-facts margin on
    /// <see cref="QueryStoreTextStore.PruneMarginDays"/>) is about which CUTOFF each table's caller computes
    /// relative to the others — map's cutoff stays strictly newer than the plan dim's, text's stays older
    /// than the facts that reference it — never about the order rows are removed WITHIN one table's own
    /// delete. Dropping the intra-table ordering touches none of that: the cutoffs the callers pass in are
    /// unchanged, and every row this builder can touch in either table is already past its own table's
    /// cutoff no matter which order the batch takes them in.</para>
    ///
    /// <para>The <c>ctid</c> idiom itself requires a plain table — reading <c>ctid</c> through
    /// TimescaleDB's transparent decompression is unsupported (#1564) — and both
    /// <see cref="QueryStorePlanMap.TableName"/> and <see cref="QueryStoreTextStore.TableName"/> (which
    /// <see cref="QueryStoreTextSeen.PruneSql"/> deletes from by <c>ctid</c>) are plain
    /// tables, never hypertables (no <c>create_hypertable</c> call anywhere in their migrations), so that
    /// constraint never applies to either.</para>
    /// </summary>
    internal static string UnorderedRowCappedDeleteSql(string table, string timeColumn, int cap) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + $"LIMIT {cap})";


    /// <summary>
    /// The prune cutoff for <c>collect.pg_statement_text</c> (#2219, #7567). The text outlives the facts that point at it
    /// by <see cref="PgStatementText.PruneMarginDays"/>, and since #7567 it also feeds the baseline: the own-statement
    /// exclusion (<c>PgOwnStatement.NotOwnOnStats</c>) reads it for every <c>pg_statement_stats</c> row in the 30-day
    /// baseline window, and <c>pg_statement_stats</c> itself is floored at that window in
    /// <see cref="EffectivePurgeRetentionDays"/>. With every retention shortened to 7 days an unfloored widest-fact figure
    /// would send the text at 9 while its statistics rows stay for 30, and the service's own rows between day 9 and day 30
    /// would come back into the baseline. The table is not a collector (no schedule row, so it cannot join
    /// <see cref="BaselineServingRawCollectors"/>); this is its floor.
    /// </summary>
    internal static DateTime ComputeStatementTextCutoff(DateTime utcNow, int widestFactRetentionDays) =>
        utcNow.AddDays(-(Math.Max(widestFactRetentionDays, BaselineMath.BaselineWindowDays) + PgStatementText.PruneMarginDays));

    /// <summary>
    /// The widest raw retention of the collectors whose tables carry payload dimensions (<c>query_stats</c> and <c>procedure_stats</c>
    /// today), at least one day, each resolved through <paramref name="retentionDaysFor"/> and falling back to
    /// <see cref="CollectorScheduleDefaults"/>. It is the horizon the dimension, map and statement-text cutoffs assume their facts
    /// reach. Pure, so a test can drive a raised override through it.
    /// </summary>
    internal static int WidestDimensionFactRetentionDays(Func<string, int>? retentionDaysFor)
    {
        var widest = 1;
        foreach (var definition in CollectorCatalog.All)
        {
            if (PayloadDimensions.ForTable(definition.TargetTable).Count == 0)
            {
                continue;
            }

            var factRetentionDays = Math.Max(1, retentionDaysFor?.Invoke(definition.Name)
                ?? (CollectorScheduleDefaults.All.TryGetValue(definition.Name, out var dimSchedule)
                    ? dimSchedule.RetentionDays
                    : 1));
            widest = Math.Max(widest, factRetentionDays);
        }

        return widest;
    }

    /// <summary>
    /// The collectors that write query-tag sightings (#9705): every catalog definition whose
    /// <see cref="ICollectorSchemaInfo.WritesQueryTagSightings"/> is true, which the definition derives from overriding
    /// <c>DescribeQueryTagSightings</c>, so a new writer is counted without anyone editing a list here.
    /// </summary>
    internal static IReadOnlyList<string> QueryTagSightingFeeders() =>
        CollectorCatalog.All.Where(definition => definition.WritesQueryTagSightings).Select(definition => definition.Name).ToList();

    /// <summary>
    /// The days the purge keeps a <c>collect.query_tag_sightings</c> row after its <c>last_seen</c> (#9705): the widest horizon
    /// the purge applies to any collector that writes sightings (<see cref="QueryTagSightingFeeders"/>, through
    /// <see cref="WidestEffectiveRetentionDays"/>), and never less than <paramref name="widestFactRetentionDays"/>, the widest
    /// retention of the payload-dimension collectors. A key's tags read against rows that live as long as their collector's
    /// retention, so a sighting that ages out sooner leaves those rows untagged. At the shipped defaults every feeder keeps 30
    /// days except <c>query_snapshots</c> (7), so the result equals <paramref name="widestFactRetentionDays"/>. Pure, so a test
    /// can drive a raised override through it.
    /// </summary>
    internal static int QueryTagSightingsRetentionDays(int widestFactRetentionDays, Func<string, int>? retentionDaysFor) =>
        Math.Max(widestFactRetentionDays, WidestEffectiveRetentionDays(QueryTagSightingFeeders(), retentionDaysFor));

    /// <summary>
    /// One slice of the sightings purge (#9705): the probe finds the oldest expired <c>last_seen</c> and the slice's end, and
    /// <see cref="QueryTagSlimSightings.MoveSliceSql"/> deletes the expired sightings of that range and appends their slim rows.
    /// Returns the rows moved and a cursor with the point the slice moved through, its end clamped to the cutoff, which the drain
    /// passes back as <paramref name="lowerBound"/> of its next slice. A probe that finds no expired row moves nothing, and the
    /// drain ends. The move runs through <see cref="WithSliceDeleteScanSettingAsync"/> (#9796), the same transaction and scan setting the plain time-sliced
    /// DELETE of a table with scattered expired rows runs under: the DELETE inside the move plans as a Bitmap Heap Scan,
    /// and the setting ends with the commit or with the rollback of a failed move, so it reaches neither the probe nor any
    /// other statement of the purge. The setting's comment has the lab medians: a day that lies all over the heap moves 9.6
    /// times faster with it, a day in heap order 1.29 times slower. A probe with a lower bound starts at it
    /// (<see cref="QueryTagSlimSightings.NextSliceProbeSql"/>), because nothing vacuums the table between two slices and a probe
    /// from the bottom of the index would visit the dead entry of every row the slices before deleted. A drain whose oldest
    /// expired sighting is more than <see cref="QueryTagSlimSightings.BacklogHours"/> below the cutoff caps each of its slices at
    /// <see cref="QueryTagSlimSightings.MoveSliceRowCap"/> rows (#9956), and the cursor carries that to the later probes. The
    /// probe and the move read two snapshots, so a slice whose every row the sighting writer moves past the cutoff between
    /// them moves 0 rows and ends the drain early, and the next sweep goes on from there. A slice that moved rows stores that
    /// point once the move has committed (<see cref="QueryTagSlimSightings.RecordMovedThroughSql"/>), where the next pass's
    /// first probe starts (<see cref="ReadSightingsDrainStartAsync"/>). A row written below a bound is moved by a probe with no
    /// bound: the first slice of a drain that has no stored bound it can trust.
    /// </summary>
    /// <param name="lowerBound">Null for a probe from the bottom of the index, else the cursor of the slice before.</param>
    internal static async Task<(int Rows, SightingsSliceCursor? SliceEnd)> ExecuteSightingsMoveSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        SightingsSliceCursor? lowerBound,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        DateTime start, end;
        bool backlog;
        using (var probe = new NpgsqlCommand(
            lowerBound is null ? QueryTagSlimSightings.FirstSliceProbeSql : QueryTagSlimSightings.NextSliceProbeSql,
            connection) { CommandTimeout = DeleteTimeoutSeconds })
        {
            probe.Parameters.AddWithValue(cutoff);
            if (lowerBound is not null)
            {
                probe.Parameters.AddWithValue(lowerBound.Bound);
                probe.Parameters.AddWithValue(lowerBound.Backlog);
            }

            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken))
            {
                return (0, null);
            }

            start = reader.GetDateTime(0);
            end = reader.GetDateTime(1);
            backlog = reader.GetBoolean(2);
        }

        var stampBound = await TakeRestampBarrierAsync(connection, RestampBarrierLockTimeoutSeconds, cancellationToken);
        if (stampBound is null)
        {
            logger?.LogInformation(
                "sightings move: the stamp barrier waited {Seconds} s for a stamp transaction to finish and gave up, so the move restamps its whole slice under its lock",
                RestampBarrierLockTimeoutSeconds);
        }

        await RestampLiveSightingsAsync(connection, cutoff, start, end, cancellationToken);

        var rows = await MoveSightingsSliceAsync(connection, cutoff, start, end, stampBound, cancellationToken);

        /* The slice moved every row below its end whose last_seen is under the cutoff, and no row at or past the cutoff. A one-day
           slice, or a backlog slice with fewer rows left than the cap, ends a day after its start, which can lie past the cutoff:
           the rows between the cutoff and that end have not expired and stay. So the point the slice moved through is its end
           clamped to the cutoff, and that is the bound the next probe and the next pass start from. The cutoff is a UTC time of
           kind Unspecified (PurgeWithPacerAsync), sent as timestamptz like the end the probe returned. */
        var movedThrough = end < cutoff ? end : DateTime.SpecifyKind(cutoff, DateTimeKind.Utc);
        if (rows > 0)
        {
            using var record = new NpgsqlCommand(QueryTagSlimSightings.RecordMovedThroughSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
            record.Parameters.AddWithValue(DarlingObservability.FleetServerId);
            record.Parameters.AddWithValue(movedThrough);
            await record.ExecuteNonQueryAsync(cancellationToken);

            /* #10099: every sighting below that point was moved out or folded to a later stamp, so a stamp below it serves no row. */
            using var prune = new NpgsqlCommand(QueryTagSightingStamps.PruneSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
            prune.Parameters.AddWithValue(movedThrough);
            await prune.ExecuteNonQueryAsync(cancellationToken);
        }

        return (rows, new SightingsSliceCursor(movedThrough, backlog));
    }

    /// <summary><see cref="ExecuteSightingsMoveSliceAsync(NpgsqlConnection, DateTime, SightingsSliceCursor?, ILogger?, CancellationToken)"/> with no logger.</summary>
    internal static Task<(int Rows, SightingsSliceCursor? SliceEnd)> ExecuteSightingsMoveSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        SightingsSliceCursor? lowerBound,
        CancellationToken cancellationToken) =>
        ExecuteSightingsMoveSliceAsync(connection, cutoff, lowerBound, null, cancellationToken);

    /// <summary>
    /// #10099: the move of one slice, the statement that deletes the expired sightings of <c>[start, end)</c> and appends their slim
    /// rows (<see cref="QueryTagSlimSightings.MoveSliceSql"/>), in a transaction of its own under the scan setting and the join
    /// settings, so its slim insert reads the stamps once, hashed. A key whose last plain re-sighting came after its sighting row was
    /// written leaves with that later time. The transaction first takes <see cref="QueryTagSightingStamps.MoveLockSql"/>, which
    /// waits for the stamp transactions of the sighting writer in flight and keeps the writer from stamping until the move commits,
    /// and then restamps the stamps at or past <paramref name="stampBound"/>, the clock the pass's barrier read
    /// (<see cref="TakeRestampBarrierAsync"/>, <see cref="QueryTagSightingStamps.RestampSinceSql"/>): a key a flush stamped after the
    /// chunk that covered its row is lifted out of the slice here and so is not deleted. A null bound is a barrier that timed out, and
    /// the move then restamps the whole slice (<see cref="QueryTagSightingStamps.RestampLiveSql"/> under the join settings), which
    /// assumes nothing about when a stamp was written. Every stamp there will be for a row of the slice is committed when the restamp
    /// reads, and none is written for a row the delete removes. Returns the rows moved.
    /// </summary>
    internal static async Task<int> MoveSightingsSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        DateTime start,
        DateTime end,
        DateTime? stampBound,
        CancellationToken cancellationToken) =>
        await WithSliceDeleteScanSettingAsync(
            connection,
            async (transaction, token) =>
            {
                using (var moveLock = new NpgsqlCommand(QueryTagSightingStamps.MoveLockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                {
                    await moveLock.ExecuteNonQueryAsync(token);
                }

                if (stampBound is not null)
                {
                    using (var sinceSettings = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await sinceSettings.ExecuteNonQueryAsync(token);
                    }

                    using (var lift = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        lift.Parameters.AddWithValue(cutoff);
                        lift.Parameters.AddWithValue(start);
                        lift.Parameters.AddWithValue(end);
                        lift.Parameters.AddWithValue(stampBound.Value);
                        await lift.ExecuteNonQueryAsync(token);
                    }

                    using (var sinceSettingsEnd = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSettingsEndSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await sinceSettingsEnd.ExecuteNonQueryAsync(token);
                    }
                }

                using (var joinSettings = new NpgsqlCommand(QueryTagSightingStamps.SliceJoinSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                {
                    await joinSettings.ExecuteNonQueryAsync(token);
                }

                if (stampBound is null)
                {
                    using var liftAll = new NpgsqlCommand(QueryTagSightingStamps.RestampLiveSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                    liftAll.Parameters.AddWithValue(cutoff);
                    liftAll.Parameters.AddWithValue(start);
                    liftAll.Parameters.AddWithValue(end);
                    await liftAll.ExecuteNonQueryAsync(token);
                }

                using var move = new NpgsqlCommand(QueryTagSlimSightings.MoveSliceSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                move.Parameters.AddWithValue(cutoff);
                move.Parameters.AddWithValue(start);
                move.Parameters.AddWithValue(end);
                return await move.ExecuteNonQueryAsync(token);
            },
            cancellationToken);

    /// <summary>
    /// How long the pass's barrier (<see cref="TakeRestampBarrierAsync"/>) waits for the move lock: a tenth of the wait the move itself
    /// allows its lock statement (<see cref="DeleteTimeoutSeconds"/>). A stamp transaction is a few milliseconds long, so a wait of
    /// this length means the writer is stalled, and the pass goes on with the whole-slice restamp and does not wait on it twice.
    /// </summary>
    internal const int RestampBarrierLockTimeoutSeconds = DeleteTimeoutSeconds / 10;

    /// <summary>
    /// #10099: the pass's barrier, a transaction of its own that runs before the chunked restamp of a slice. It takes the move lock
    /// exclusively (<see cref="QueryTagSightingStamps.MoveLockSql"/>, waiting at most <paramref name="lockTimeoutSeconds"/>), reads the
    /// store's wall clock less the writer's backdate (<see cref="QueryTagSightingStamps.RestampBarrierClockSql"/>) and commits, which
    /// releases the lock. The returned bound is the lower edge of the stamps the move's restamp reads, and it is enough without any
    /// limit on how long a stamp transaction lives. A stamp transaction that was granted the gate before the barrier holds the gate to
    /// its commit and the barrier waits for it, so it committed before the barrier read its clock and the chunked restamp, which starts
    /// after the barrier, reads its stamp. One granted after the barrier committed runs its stamp statement after that grant, so
    /// its stamp, the statement's start less the backdate, is at or past the bound. While the barrier waits, a gate is refused (a
    /// shared request conflicts with a waiting exclusive one) and the batch writes no stamp. Returns null when the lock was not granted
    /// in time (SQLSTATE 55P03), which leaves the move to restamp its whole slice.
    /// </summary>
    internal static async Task<DateTime?> TakeRestampBarrierAsync(NpgsqlConnection connection, int lockTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            using (var setting = new NpgsqlCommand(QueryTagSightingStamps.RestampBarrierSettingSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                setting.Parameters.AddWithValue(string.Create(CultureInfo.InvariantCulture, $"{lockTimeoutSeconds}s"));
                await setting.ExecuteScalarAsync(cancellationToken);
            }

            using (var barrier = new NpgsqlCommand(QueryTagSightingStamps.MoveLockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                await barrier.ExecuteNonQueryAsync(cancellationToken);
            }

            DateTime bound;
            using (var clock = new NpgsqlCommand(QueryTagSightingStamps.RestampBarrierClockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                clock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryTagSightingWriter.ReSightingBackdate });
                bound = (DateTime)(await clock.ExecuteScalarAsync(cancellationToken))!;
            }

            await transaction.CommitAsync(cancellationToken);
            return bound;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            await transaction.RollbackAsync(CancellationToken.None);
            return null;
        }
    }

    /// <summary>
    /// #10099: lifts the rows of the live keys out of a purge slice before the move reads it: a sighting in <c>[start, end)</c> whose
    /// stamp is at or past the cutoff takes the stamp (<see cref="QueryTagSightingStamps.RestampLiveSql"/>). One chunk of
    /// <see cref="QueryTagSightingStamps.RestampChunkHours"/> hours a statement, each in a transaction of its own under the scan
    /// setting and the join settings, so a statement stays short, the row locks of keys the writer touches every flush are held for
    /// one chunk, and a chunk that fails leaves the earlier ones restamped (a restamped row is out of the slice for good, so the next
    /// pass has less to do and the purge moves forward). Returns the rows restamped.
    /// </summary>
    internal static async Task<long> RestampLiveSightingsAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        DateTime start,
        DateTime end,
        CancellationToken cancellationToken)
    {
        long restamped = 0;
        var chunk = TimeSpan.FromHours(QueryTagSightingStamps.RestampChunkHours);
        for (var chunkStart = start; chunkStart < end; chunkStart += chunk)
        {
            var chunkEnd = chunkStart + chunk < end ? chunkStart + chunk : end;
            restamped += await WithSliceDeleteScanSettingAsync(
                connection,
                async (transaction, token) =>
                {
                    using (var joinSettings = new NpgsqlCommand(QueryTagSightingStamps.SliceJoinSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await joinSettings.ExecuteNonQueryAsync(token);
                    }

                    using var restamp = new NpgsqlCommand(QueryTagSightingStamps.RestampLiveSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                    restamp.Parameters.AddWithValue(cutoff);
                    restamp.Parameters.AddWithValue(chunkStart);
                    restamp.Parameters.AddWithValue(chunkEnd);
                    return (long)await restamp.ExecuteNonQueryAsync(token);
                },
                cancellationToken);
        }

        return restamped;
    }

    /// <summary>
    /// Where a sightings drain starts (#9956): the stored point the last slice moved through while it is a bound the probe can
    /// trust (<see cref="QueryTagSlimSightings.DrainStartBoundSql"/>), as a cursor that has not decided the backlog yet, or null
    /// for a probe from the bottom of the index. After a pass that moved a backlog the dead entries of its rows lie below that point
    /// until the table is vacuumed, and a probe from the bottom visits every one of them.
    /// </summary>
    internal static async Task<SightingsSliceCursor?> ReadSightingsDrainStartAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(QueryTagSlimSightings.DrainStartBoundSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
        read.Parameters.AddWithValue(DarlingObservability.FleetServerId);
        var value = await read.ExecuteScalarAsync(cancellationToken);
        return value is DateTime bound ? new SightingsSliceCursor(bound, false) : null;
    }

    /// <summary>
    /// The share of a pass's wall budget the sightings drain may use (#9956), counted from its first slice, its waits for
    /// collection and its WAL pacing included. A backlog paced at the WAL rate otherwise takes the rest of the pass: in a lab,
    /// one 500,000-row slice wrote 2,930 MB and was paced 1,213 s at 2.4 MB/s, and 36 tables after it waited for the next pass.
    /// At the share the drain stops at a slice boundary and counts as a table left, so the worker schedules the continuation
    /// pass, and the pass goes on to the tables after it. The payload dimension GC is the last of them and uses whatever
    /// budget is left, so the share also bounds what the drain takes from the GC. A third of the 30-minute budget is about 8 to 10 slices of
    /// <see cref="QueryTagSlimSightings.MoveSliceRowCap"/> rows at that lab's rate (130 MB and 55 s of pacing a slice).
    /// </summary>
    internal const double SightingsDrainBudgetShare = 1.0 / 3;

    /// <summary>
    /// The days the purge keeps a <c>collect.query_tag_sightings_slim</c> row after its <c>last_seen</c> (#9705): as long as the
    /// longest-kept usage row a tag read joins the key to. Those are the raw rows of the collectors that write sightings, and the
    /// Query Store hash hourly and daily tables, which share the <c>query_store</c> collector's horizon
    /// (<paramref name="sightingsRetentionDays"/>, from <see cref="QueryTagSightingsRetentionDays"/>, covers both), and the hourly IO
    /// tiers of <c>query_stats</c> and <c>procedure_stats</c>, which keep <see cref="TimescaleSupport.HourlyRetentionSpan"/>. On top
    /// comes <see cref="TimescaleSupport.ChunkIntervalDays"/>, because a chunk is dropped only when all of it is past its horizon, and
    /// one day for a Query Store day that straddles its floor and for the sighting's own refresh lag. At the shipped defaults that
    /// is 90 days plus the margin. Pure, so a test can drive it.
    /// </summary>
    internal static int QueryTagSlimSightingsRetentionDays(int sightingsRetentionDays) =>
        Math.Max(sightingsRetentionDays, (int)Math.Ceiling(TimescaleSupport.HourlyRetentionSpan.TotalDays)) + TimescaleSupport.ChunkIntervalDays + 1;

    /// <summary>
    /// The widest horizon the purge applies to any of <paramref name="collectorNames"/>: each one's resolved retention,
    /// through <see cref="EffectivePurgeRetentionDays"/>, so a text store whose facts belong to these collectors is pruned no
    /// sooner than the last of those facts (<see cref="PgStatementText.ReferencingCollectors"/>,
    /// <see cref="QueryStoreTextStore.ReferencingCollectors"/>). A name with no schedule row contributes nothing. Pure, so
    /// a test can drive a raised override through it.
    /// </summary>
    internal static int WidestEffectiveRetentionDays(IEnumerable<string> collectorNames, Func<string, int>? retentionDaysFor)
    {
        var widest = 1;
        foreach (var name in collectorNames)
        {
            if (!CollectorScheduleDefaults.All.TryGetValue(name, out var schedule))
            {
                continue;
            }

            widest = Math.Max(widest, EffectivePurgeRetentionDays(name, retentionDaysFor?.Invoke(name) ?? schedule.RetentionDays));
        }

        return widest;
    }

    /// <summary>
    /// The dimension GC's cutoff (#1795): the ASSUMED horizon (widest dim-feeding fact retention +
    /// <see cref="TimescaleSupport.ChunkIntervalDays"/> drop_chunks granularity + 1 day for the
    /// <c>last_seen</c> refresh guard), CLAMPED to one day before the oldest surviving digest-carrying
    /// fact row when that measured floor reaches further back — held history bounds the GC instead of
    /// deferring it. The measured side carries the SAME one-day margin, for the same reason: a dim row's
    /// <c>last_seen</c> can trail its newest referencing fact by up to the WIDER of the two guards that
    /// write it — <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> hours (the dim upsert's own
    /// conflict guard) or <see cref="QueryStoreLivenessTouchGuard.GuardHours"/> hours (the Query Store
    /// liveness touch, a stated share of this very margin — see <see cref="QueryStoreLivenessTouchGuard"/>)
    /// — so pruning right AT the floor could take content the floor row still references. Both guards stay
    /// well inside the one-day margin (<c>PayloadDimensionGuardMarginTests</c> pins it), so neither
    /// can outgrow it silently. A null floor (no
    /// digest-carrying facts anywhere — a fresh or fully-aged store) leaves the assumed horizon alone:
    /// with no facts, nothing can dangle, and last_seen still bounds what is old enough to take.
    /// </summary>
    internal static DateTime ComputeDimensionCutoff(DateTime utcNow, int widestFactRetentionDays, DateTime? oldestSurvivingDigestFact, int planContentRetentionDays = 0)
    {
        var assumed = utcNow.AddDays(-(widestFactRetentionDays + TimescaleSupport.ChunkIntervalDays + 1));
        var coupled = assumed;
        if (oldestSurvivingDigestFact is not null)
        {
            var measured = oldestSurvivingDigestFact.Value.AddDays(-1);
            coupled = measured < assumed ? measured : assumed;
        }

        /* #2316: the dedicated plan-content horizon DELIBERATELY overrides both safeties above for
           content past its window — that is its entire point. The coupled horizon guarantees no fact
           ever references deleted content, which also means a store younger than the fact retention
           has an UNBOUNDED dimension (measured: 127 GB in the dim's first 22 days, with the coupled
           GC unable to fire until a month after projected disk-full). With the knob enabled, a fact
           older than the window keeps its metrics, hashes and text but renders a MISSING plan — the
           null every reader already handles — in exchange for a bounded store. The same one-day
           margin as the measured side covers the last_seen refresh guard, whose width is a stated
           share of it (QueryStoreLivenessTouchGuard). Disabled (0 or
           below) returns the coupled cutoff before any dedicated value is computed, so the old
           behavior is reproduced exactly rather than approximated through a comparison. */
        if (planContentRetentionDays <= 0)
        {
            return coupled;
        }

        var dedicated = utcNow.AddDays(-(planContentRetentionDays + 1));
        return dedicated > coupled ? dedicated : coupled;
    }

    /// <summary>
    /// The plan content's effective retention in whole days (#11516), the one value the day-partition expiry and the legacy drain share. With
    /// the dedicated horizon on it is <paramref name="planContentRetentionDays"/>. With it off (0) the legacy and routed stamp GCs run on the
    /// fact-coupled cutoff, so it is that cutoff's age rounded up, at least one day.
    /// </summary>
    internal static int EffectivePlanContentDays(DateTime utcNow, DateTime planDimensionCutoff, int planContentRetentionDays) =>
        planContentRetentionDays > 0
            ? planContentRetentionDays
            : Math.Max(1, (int)Math.Ceiling((utcNow - planDimensionCutoff).TotalDays));

    /// <summary>
    /// Routes each payload dimension to its cutoff (#2316 review catch): the dedicated plan-content
    /// horizon governs <c>query_plan_dim</c> ONLY — every other dimension (query text today) keeps the
    /// fact-coupled cutoff, so text stays resolvable for the facts' full retention. Pure so the scoping
    /// decision is pinned by tests rather than living as an inline ternary nothing exercises.
    /// </summary>
    internal static DateTime ComputeDimTableCutoff(string dimTable, DateTime coupledCutoff, DateTime planDimensionCutoff) =>
        string.Equals(dimTable, PayloadDimensions.QueryPlanDimTable, StringComparison.Ordinal)
            ? planDimensionCutoff
            : coupledCutoff;

    /// <summary>
    /// The Query Store plan map's prune cutoff, knob-aware (#2316 review catch). The invariant
    /// (<see cref="QueryStorePlanMap.MarginOrderingHolds"/>): the DIMENSION must outlive the MAP, so the
    /// only reachable end-state is the recoverable one — a map row pruned while its content survives
    /// renders "not collected" and self-corrects; content pruned while a map row survives is a live fact
    /// resolving to absent XML, silently. The coupled pair keeps that gap at ChunkIntervalDays; the
    /// dedicated pair keeps it at one day (map at knob, dim at knob + 1 — the same one-day stamp-skew
    /// margin as everywhere else). What that margin covers is the touch guard: <c>TouchAndProbeSql</c>
    /// guards the map's stamp and the dim's at the SAME width — <see cref="QueryStoreLivenessTouchGuard"/>
    /// is the one place it is written, deliberately, because two copies could diverge and the map row and
    /// the dim row must not be able to age out at different times. So EITHER stamp can trail its newest
    /// referencing fact by up to that width, and the margin is sized to absorb it. Both components are
    /// strictly ordered, so the max-of-newer composition preserves the ordering under every knob value —
    /// pinned in PlanContentRetentionTests across the full age sweep.
    /// </summary>
    internal static DateTime ComputeMapCutoff(DateTime utcNow, int widestFactRetentionDays, int planContentRetentionDays = 0)
    {
        var coupled = utcNow.AddDays(-(widestFactRetentionDays + QueryStorePlanMap.PruneMarginDays));
        if (planContentRetentionDays <= 0)
        {
            return coupled;
        }

        var dedicated = utcNow.AddDays(-planContentRetentionDays);
        return dedicated > coupled ? dedicated : coupled;
    }

    /// <summary>
    /// The prefix time column of a dim-feeding fact table, resolved from the catalog so the floor probe
    /// can never disagree with the table's actual schema (both current dim-feeding tables use
    /// <c>collection_time</c>; the resolver keeps that true by construction rather than by assertion).
    /// </summary>
    private static string PrefixTimeColumn(string factTable) =>
        CollectorCatalog.All.First(c => string.Equals(c.TargetTable, factTable, StringComparison.Ordinal)).PrefixTimeColumnName;

    /// <summary>
    /// The Timescale purge statement for one collector table — <c>drop_chunks</c> detaches every
    /// chunk wholly older than the horizon (validated live on TimescaleDB 2.28.1; the partition
    /// column is implicit in the hypertable's dimension, so no time column appears here). An
    /// accepted coarseness: drop_chunks only drops WHOLE chunks, so rows inside a
    /// partially-expired chunk survive until the entire chunk ages past the horizon (with Darling's
    /// 1-day chunk interval — <see cref="!:TimescaleSupport.ChunkIntervalDays"/> — up to ~1 day of grace) —
    /// the trade for a metadata-only purge that never scans or rewrites rows. RetentionDays comes from the shared
    /// <see cref="CollectorScheduleDefaults"/> constants, never from user input, so
    /// interpolation is safe here — the same reasoning as <see cref="DeleteSqlFor"/>.
    /// </summary>
    internal static string DropChunksSqlFor(ICollectorSchemaInfo schema, int retentionDays)
        => DropChunksSqlFor(schema.TargetTable, retentionDays);

    /// <summary>
    /// The <c>drop_chunks</c> statement for a hypertable by raw table name — the collection_log path (a
    /// hypertable since V23 but outside the collector catalog, so it has no <see cref="ICollectorSchemaInfo"/>).
    /// Same shape as the schema overload; the table name comes from a compile-time constant, never user input,
    /// so interpolation is safe.
    /// </summary>
    internal static string DropChunksSqlFor(string table, int retentionDays)
        => $"SELECT drop_chunks('{table}', older_than => make_interval(days => {retentionDays}))";

    /// <summary>
    /// How long one <c>drop_chunks</c> waits for a lock before it gives way, in milliseconds (#9102). The expired chunks' own
    /// locks are taken without waiting (<see cref="DropChunksGivingWaySql"/>); this bounds the wait for any other lock the drop
    /// needs while it holds them. It is half of PostgreSQL's default <c>deadlock_timeout</c> (one second), so a drop that is
    /// the first to wait leaves before its deadlock check runs. A store whose <c>deadlock_timeout</c> is set below this value
    /// can still pick the drop as the victim, which <see cref="ExecuteDropChunksWithDeadlockRetryAsync"/> retries.
    /// </summary>
    internal const int DropChunksLockTimeoutMilliseconds = 500;

    /// <summary>How many times one pass tries a table's <c>drop_chunks</c> when each try gives way to a lock holder (#9102).</summary>
    internal const int DropChunksLockAttempts = 3;

    /// <summary>The pause between two tries of one table's <c>drop_chunks</c> after a try gave way (#9102): long enough for a
    /// short read to finish, short enough that one table does not hold up a pass over all of them.</summary>
    internal static readonly TimeSpan DropChunksLockRetryPause = TimeSpan.FromSeconds(1);

    /// <summary>What <see cref="DropChunksGivingWaySql"/> answers when the drop gave way to a lock holder and dropped nothing.</summary>
    internal const int DropChunksGaveWay = -1;

    /// <summary>The transaction-local setting that carries <see cref="DropChunksGivingWaySql"/>'s answer from its block to the read after it.</summary>
    private const string DropChunksAnswerSetting = "performance_monitor.drop_chunks";

    /// <summary>
    /// One table's <c>drop_chunks</c> (<see cref="DropChunksSqlFor(string, int)"/>) as one command of two statements that gives
    /// way to a lock holder instead of waiting behind it (#9102). A read through a hypertable holds AccessShare on its chunks,
    /// and <c>drop_chunks</c> takes AccessExclusive on each expired chunk in turn and keeps the ones it has until it commits. A
    /// drop that waits for one chunk while it holds another closes a lock cycle with a reader that holds the first and asks for
    /// the second, and PostgreSQL cancels whichever of the two began waiting first. So the block takes AccessExclusive on every
    /// expired chunk with <c>NOWAIT</c> before it drops any (<c>show_chunks</c> with the drop's own arguments names them): it
    /// never waits for a chunk's lock, so it never waits for one while it holds another. Any other lock the drop needs is
    /// waited for at most <see cref="DropChunksLockTimeoutMilliseconds"/>. Either refusal is <c>lock_not_available</c>, which the
    /// block catches: that undoes the block and releases every lock it took. The read after it answers the number of chunks
    /// dropped (<c>drop_chunks</c> returns one row per chunk), or <see cref="DropChunksGaveWay"/>. The refusal is caught in the
    /// block because giving way is not a failure, and an error PL/pgSQL catches writes no ERROR to the store's own log. Every
    /// other error leaves the block as it would leave the bare statement. Both settings are transaction-local, and the command
    /// is one implicit transaction.
    /// </summary>
    internal static string DropChunksGivingWaySql(string table, int retentionDays) => $@"DO $do$
DECLARE
    expired regclass;
    dropped integer;
BEGIN
    PERFORM pg_catalog.set_config('lock_timeout', '{DropChunksLockTimeoutMilliseconds}ms', true);
    FOR expired IN SELECT show_chunks('{table}', older_than => make_interval(days => {retentionDays})) LOOP
        EXECUTE pg_catalog.format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE NOWAIT', expired);
    END LOOP;
    SELECT count(*) INTO dropped FROM ({DropChunksSqlFor(table, retentionDays)}) AS chunk;
    PERFORM pg_catalog.set_config('{DropChunksAnswerSetting}', dropped::text, true);
EXCEPTION WHEN lock_not_available THEN
    PERFORM pg_catalog.set_config('{DropChunksAnswerSetting}', '{DropChunksGaveWay}', true);
END
$do$;
SELECT pg_catalog.current_setting('{DropChunksAnswerSetting}')::integer";

    /// <summary>What one table's <c>drop_chunks</c> came to in a pass.</summary>
    private enum DropChunksOutcome
    {
        /// <summary>The statement ran; the count is the chunks it dropped, zero when none had expired.</summary>
        Dropped,

        /// <summary>Every try met a lock another session holds (warned). Nothing was dropped.</summary>
        GaveWay,

        /// <summary>The statement failed for any other reason (warned).</summary>
        Failed,
    }

    /// <summary>
    /// <c>drop_chunks</c> for <c>collect.job_history_oldest_daily</c> (#8549), at <c>job_history</c>'s own horizon, so the rollup keeps no
    /// bucket the raw table has aged out of for long (its reader does not trust the bucket on raw's oldest day, but the rollup should not grow
    /// past the table it summarizes). A no-op where the relation is absent or the plain view a store without a hypertable carries: the DO block
    /// asks the catalog first, as <see cref="TimescaleSupport.DropBaselineFallbackViewSql"/> does, so a plain store logs no failed drop on every
    /// sweep. A failure is logged and never fails the purge: a bucket kept longer is never read past raw's edge day.
    /// </summary>
    private static async Task DropJobHistoryOldestDailyAsync(
        NpgsqlDataSource postgres, int retentionDays, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            using var command = new NpgsqlCommand(DropJobHistoryOldestDailySql(retentionDays), connection) { CommandTimeout = DeleteTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Could not drop the aged buckets of {View} (#8549): {Message}", TimescaleSupport.JobHistoryOldestDailyView, ex.Message);
        }
    }

    /// <summary>The statement <see cref="DropJobHistoryOldestDailyAsync"/> runs. <paramref name="retentionDays"/> is the clamped integer the raw
    /// purge's own <see cref="DropChunksSqlFor(string, int)"/> interpolates.</summary>
    internal static string DropJobHistoryOldestDailySql(int retentionDays) => $@"DO $do$
DECLARE
    is_continuous_aggregate boolean := false;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL
    THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = ''collect'' AND view_name = ''{TimescaleSupport.JobHistoryOldestDailyView}'')'
        INTO is_continuous_aggregate;
    END IF;

    IF is_continuous_aggregate
    THEN
        PERFORM drop_chunks('collect.{TimescaleSupport.JobHistoryOldestDailyView}', older_than => make_interval(days => {retentionDays}));
    END IF;
END
$do$";

    /// <summary>
    /// One table's drop_chunks, run through <see cref="DropChunksGivingWaySql"/> so it gives way to a lock holder instead of
    /// waiting behind it (#9102). A try that gives way is tried again after
    /// <see cref="DropChunksLockRetryPause"/>, <see cref="DropChunksLockAttempts"/> tries in all; a reader's statement is over
    /// long before that. <see cref="DropChunksOutcome.Dropped"/> carries the number of chunks dropped.
    /// <see cref="DropChunksOutcome.GaveWay"/> means a session held its lock through every try: the caller leaves the table
    /// for the next pass and does not fall back to DELETE, which is for a table that has no chunks.
    /// <see cref="DropChunksOutcome.Failed"/> is any other failure (warned); the caller falls back to DELETE for that table.
    /// </summary>
    private static async Task<(DropChunksOutcome Outcome, int ChunksDropped)> DropChunksOneAsync(
        NpgsqlDataSource postgres,
        string tableName,
        int retentionDays,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        var givingWaySql = DropChunksGivingWaySql(tableName, retentionDays);
        for (var attempt = 1; ; attempt++)
        {
            var dropped = await ExecuteDropChunksWithDeadlockRetryAsync(async () =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
                using var command = new NpgsqlCommand(givingWaySql, connection) { CommandTimeout = DeleteTimeoutSeconds };
                var answer = await command.ExecuteScalarAsync(cancellationToken);
                if (answer is null or DBNull)
                {
                    /* No answer is not "dropped nothing": say it failed, so the caller does not count a drop that may not have run. */
                    throw new InvalidOperationException("the drop_chunks command returned no answer.");
                }

                return Convert.ToInt32(answer, CultureInfo.InvariantCulture);
            }, tableName, logger);

            if (dropped is null)
            {
                return (DropChunksOutcome.Failed, 0);
            }

            if (dropped.Value != DropChunksGaveWay)
            {
                return (DropChunksOutcome.Dropped, dropped.Value);
            }

            if (attempt >= DropChunksLockAttempts)
            {
                logger?.LogWarning(
                    "Retention purge (drop_chunks) for {Table} gave way to another session's lock {Attempts} times; its expired chunks stay until the next retention pass.",
                    tableName, DropChunksLockAttempts);
                return (DropChunksOutcome.GaveWay, 0);
            }

            logger?.LogInformation(
                "Retention purge (drop_chunks) for {Table} met a lock another session holds and gave way; try {Attempt} of {Attempts}, the next in {PauseMilliseconds} ms.",
                tableName, attempt, DropChunksLockAttempts, (int)DropChunksLockRetryPause.TotalMilliseconds);
            await Task.Delay(DropChunksLockRetryPause, cancellationToken);
        }
    }

    /// <summary>
    /// Runs one table's drop_chunks with a SINGLE immediate retry on deadlock (#2143). 40P01 is transient
    /// by definition — the deadlock partner (in the field: a TimescaleDB background job holding chunk
    /// locks, caught live by the nightly's purge e2e) commits or aborts within milliseconds of the abort,
    /// so one retry converts a wasted purge cycle into a completed one. Exactly ONE retry: a second
    /// deadlock in a row means the contention is standing, and the DELETE fallback plus next cycle's
    /// sweep — the behavior this wraps — is the right posture, not a retry loop camped on a lock queue.
    /// Any non-deadlock failure keeps the original single-shot behavior. Internal, delegate-seamed, so
    /// the retry/give-up/no-retry arms pin without a store.
    /// </summary>
    internal static async Task<int?> ExecuteDropChunksWithDeadlockRetryAsync(
        Func<Task<int>> dropChunks, string tableName, ILogger? logger)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await dropChunks();
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DeadlockDetected && attempt == 1)
            {
                logger?.LogWarning(
                    "Retention purge (drop_chunks) deadlocked for {Table} — retrying once (the partner clears in milliseconds): {Message}",
                    tableName, ex.Message);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Failure-isolated per table — warned here, then the caller's DELETE fallback runs. */
                logger?.LogWarning("Retention purge (drop_chunks) failed for {Table} — falling back to DELETE: {Message}",
                    tableName, ex.Message);
                return null;
            }
        }
    }

    /// <summary>
    /// The raw relations (<see cref="TimescaleSupport.RawRelations"/>) this sweep leaves to the service-triggered, gated raw purge
    /// (#4299): the ones that are hypertables in this store, read from the extension's own catalog on a connection of the sweep's
    /// own. That purge drops CHUNKS, so it owns exactly the raw relations that have them. A raw table that is a plain table, in a
    /// database that carries the extension row but never converted it, has no chunks for it to drop, and this sweep's DELETE is
    /// the only purge its rows ever get, so it is not in the set. Decided on the store's catalogs, never on the worker's
    /// <c>timescaleAvailable</c> latch, which can read false while the raw hypertables are present and held by the gate. A store
    /// without the extension has no hypertables: the empty set. A probe that cannot answer returns all three, logged once: the
    /// failure direction is deleting held history, so the sweep keeps the rows rather than guessing.
    /// </summary>
    internal static async Task<IReadOnlySet<string>> ProbeGatedRawRelationsAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        var read = await TryProbeGatedRawRelationsAsync(postgres, logger, cancellationToken);
        return read ?? new HashSet<string>(TimescaleSupport.RawRelations, StringComparer.Ordinal);
    }

    /// <summary>The note the MCP tool and the CLI read-back give when <see cref="ReadGatedRawForDisplayAsync"/> could not read the catalog (#11043).</summary>
    internal const string GatedRawUnreadableNote = "could not read which raw tables the gated purge owns, so no raw figure is shown";

    /// <summary>
    /// The set a display of the raw days reads (#11043): the confirmed gated raw relations, or <c>Unreadable</c> true with an empty set when
    /// the catalog read failed, so a plain store whose read failed prints no raw figure instead of the TimescaleDB store's.
    /// </summary>
    internal static async Task<(IReadOnlySet<string> Relations, bool Unreadable)> ReadGatedRawForDisplayAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var read = await TryProbeGatedRawRelationsAsync(postgres, null, cancellationToken);
        return read is null ? (new HashSet<string>(StringComparer.Ordinal), true) : (read, false);
    }

    /// <summary>
    /// The read <see cref="ProbeGatedRawRelationsAsync"/> makes, with a failed read left as null instead of turned into all three
    /// relations (#11043). The sweep needs the all-three answer to fail toward keeping rows. A display of the raw days needs to tell a
    /// catalog it could not read from a confirmed set, or a plain store whose read failed would print the TimescaleDB store's raw span.
    /// </summary>
    internal static async Task<IReadOnlySet<string>?> TryProbeGatedRawRelationsAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            return await TimescaleSupport.ReadRawHypertablesAsync(connection, DeleteTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not read this store's TimescaleDB state ({Message}) — keeping the three raw tables out of this sweep's drop path rather than deleting on a guess.",
                ex.Message);
            return null;
        }
    }

    /// <summary>
    /// True when every raw relation leaves this sweep's DELETE and drop paths: each is a hypertable the gated purge owns, or the
    /// store's TimescaleDB state could not be read (<see cref="ProbeGatedRawRelationsAsync"/>, which fails toward keeping rows).
    /// </summary>
    internal static async Task<bool> ProbeRawSkipSafeAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken) =>
        (await ProbeGatedRawRelationsAsync(postgres, logger, cancellationToken)).Count == TimescaleSupport.RawRelations.Count;

    /// <summary>
    /// May this table's expired chunks be dropped, per the #1680 coverage gate (#1784)? Delegates to
    /// <see cref="TimescaleSupport.IsRawTierDropSafeAsync"/> so the sweep and the tiered policy cannot judge
    /// the same drop differently; non-tiered tables are always safe.
    ///
    /// <para>A connection failure answers "not safe" — for a DROP the fail-closed direction is to leave the
    /// data alone and re-judge next cycle, which is the same instinct the gate itself follows. That does mean
    /// a store that cannot reach its own catalogs stops purging these three tables; the skip is logged every
    /// cycle, and the alternative is deleting history on a guess.</para>
    /// </summary>
    private static async Task<bool> IsTieredDropSafeAsync(
        NpgsqlDataSource postgres,
        string tableName,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        /* Membership first: the sweep calls this for EVERY catalog table, and only the three raw tiers are
           gated. Opening a pooled connection just to have the predicate return true for the other thirty is
           avoidable work on a path that already runs per table per day. */
        if (!TimescaleSupport.IsCoverageGatedRelation(tableName))
        {
            return true;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            return await TimescaleSupport.IsRawTierDropSafeAsync(connection, tableName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not establish rollup coverage for {Table} ({Message}) — skipping its drop this cycle rather than deleting history on an assumption.",
                tableName, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// What an adopt slice reports as its cap to <see cref="DrainBatchesAsync"/> while slices are left for this pass: no
    /// row count is under it, so the drain runs the next slice. The last slice of a pass reports
    /// <see cref="SingleShotStatement"/>, which no row count reaches, and the drain ends.
    /// </summary>
    private const int AdoptSliceGoesOn = 0;

    /// <summary>
    /// The adopt step of a liveness table (the Query Store text's seen table and the two payload dimensions' stamp tables):
    /// gives every source row with no liveness row one, a keyset slice of the key at a time
    /// (<see cref="LivenessAdoptSlice"/>), from the cursor <paramref name="state"/> holds for the table. Returns false when
    /// it failed (warned, and the pass goes on to the prune, which cannot find a row with no liveness row until a later pass
    /// adopts it).
    ///
    /// <para><b>How far one pass goes.</b> Slices run until the end of the keys or until their own run time reaches
    /// <see cref="LivenessAdoptState.Budget"/>. A pass that stops on the budget leaves the cursor where it is and the next
    /// pass goes on from it. A pass that reaches the end clears the cursor, so the next one starts at the first key, unless
    /// the cycle that ended adopted no row in any of its passes: then the table rests for <see cref="LivenessAdoptState.DefaultRest"/>
    /// and its passes in that time run no slice and log one Debug line. The worker's state also keeps the cursor, the rows
    /// the cycle has adopted and the rest in <c>collect.collector_state</c>, read once after a restart and written after
    /// every pass whose slices moved them, so a restart goes on from where the last finished pass stopped and keeps a rest.
    /// A pass cut short by a service stop writes nothing, because a stop does not wait on the store: the slices it ran are
    /// run again by the next start, at most one pass of <see cref="LivenessAdoptState.Budget"/> per table.</para>
    ///
    /// <para><b>A slice that times out.</b> Each statement of a slice has <see cref="LivenessAdoptState.SliceTimeoutSeconds"/>
    /// as its command timeout. A slice that runs into it is not a failure: the cursor stays, the next slice is half the
    /// size, and the pass goes on while the budget lasts. Any other error ends the step with a warning and counts as a
    /// failed table.</para>
    ///
    /// <para>It deletes nothing, so it is kept out of the purge's table accounting: the caller does not count it as a
    /// purged table, its rows are logged as adopted, and the wall budget's gate never records it as a table not reached or
    /// left. A pass whose wall budget is spent does not start it, and the prune that follows records the stop at its own
    /// entry. Every slice is a batch of the drain loop, so it waits for collection, pauses and pays for its WAL like any
    /// purge batch, and stops at a slice boundary when the pass's wall budget runs out.</para>
    /// </summary>
    private static async Task<bool> AdoptMissingSeenRowsAsync(
        NpgsqlDataSource postgres,
        LivenessAdoptSlice slice,
        LivenessAdoptState state,
        DateTime cutoff,
        ILogger? logger,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        if (pacer?.Yield is { BudgetSpent: true })
        {
            return true;
        }

        var tableName = slice.LivenessTable;
        var keysRead = 0L;
        var slices = 0;
        var timedOut = 0;
        var reachedEnd = false;
        var sliceSeconds = 0.0;
        NpgsqlConnection? connection = null;
        if (state.KeepsCursorInStore && !state.CursorLoaded(tableName))
        {
            state.NoteProgressLoaded(tableName, await ReadAdoptProgressAsync(postgres, slice, logger, cancellationToken));
        }

        if (state.RestEndsUtc(tableName) is { } restEnds)
        {
            logger?.LogDebug(
                "Retention's adopt of {Table} rests until {RestEnds} UTC because its last cycle adopted no row",
                tableName, restEnds.ToString("u", CultureInfo.InvariantCulture));

            /* A rest the last pass could not write is written now, so a restart keeps it. */
            if (state.KeepsCursorInStore && state.WritePending(tableName))
            {
                await WriteAdoptProgressAsync(postgres, tableName, state, logger, cancellationToken);
            }

            return true;
        }

        try
        {
            var adopted = await DrainBatchesAsync(
                async ct =>
                {
                    connection ??= await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, ct);
                    var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, ct);
                    var sliceKeys = state.SliceKeysOf(tableName);
                    var cursor = state.CursorOf(tableName);
                    var started = state.NowSeconds;
                    var rows = 0;
                    try
                    {
                        var (upperKey, keys) = await ReadAdoptSliceUpperKeyAsync(
                            connection, slice, cursor, sliceKeys, state.SliceTimeoutSeconds, ct);
                        if (upperKey is not null)
                        {
                            rows = await InsertAdoptSliceAsync(
                                connection, slice, cursor, upperKey, cutoff, state.SliceTimeoutSeconds, ct);
                        }

                        var seconds = state.NowSeconds - started;
                        sliceSeconds += seconds;
                        slices++;
                        keysRead += keys;
                        reachedEnd = keys < sliceKeys;
                        state.NoteSliceRan(tableName, reachedEnd ? null : upperKey, seconds, rows);
                    }
                    catch (Exception ex) when (IsPlanDimBatchTimeout(ex, ct))
                    {
                        sliceSeconds += state.NowSeconds - started;
                        timedOut++;
                        state.NoteSliceTimedOut(tableName);
                        logger?.LogDebug(
                            "Retention's adopt slice of {Table} at {Keys} key(s) hit its {Timeout} s command timeout ({Failure}); the next slice is {NextKeys} key(s)",
                            tableName, sliceKeys, state.SliceTimeoutSeconds, DescribePurgeFailure(ex), state.SliceKeysOf(tableName));

                        /* The connection of a command that timed out is not used again: the next slice opens its own. */
                        await connection.DisposeAsync();
                        connection = null;
                        return (0, sliceSeconds < state.Budget.TotalSeconds ? AdoptSliceGoesOn : SingleShotStatement, 0L);
                    }

                    var walBytes = pacer is null ? 0 : await pacer.WalWrittenSinceAsync(connection, walBefore, ct);
                    var goesOn = !reachedEnd && sliceSeconds < state.Budget.TotalSeconds;
                    return (rows, goesOn ? AdoptSliceGoesOn : SingleShotStatement, walBytes);
                },
                pacer,
                cancellationToken);

            logger?.LogInformation(
                "Retention's adopt of {Table} read {Keys} key(s) in {Slices} slice(s) and adopted {Rows} row(s) that had no liveness row; {TimedOut} slice(s) timed out; {Place}",
                tableName, keysRead, slices, adopted, timedOut,
                !reachedEnd
                    ? "it stopped before the end of the keys, and the next pass goes on from there"
                    : state.RestEndsUtc(tableName) is { } ends
                        ? "it reached the end of the keys with no row adopted in the whole cycle, and the table rests until "
                            + ends.ToString("u", CultureInfo.InvariantCulture) + " UTC"
                        : "it reached the end of the keys, and the next pass starts at the first key");

            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Retention could not write the missing liveness rows of {Table}; a row with none is kept until a later pass adopts it: {Failure}",
                tableName, DescribePurgeFailure(ex));
            return false;
        }
        finally
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            /* A slice that ran moved the cursor, a pass that failed part way included. */
            if (state.KeepsCursorInStore && state.WritePending(tableName))
            {
                await WriteAdoptProgressAsync(postgres, tableName, state, logger, cancellationToken);
            }
        }
    }

    /// <summary>The command timeout of the cursor's read and write in <c>collect.collector_state</c>, in seconds.</summary>
    private const int AdoptCursorTimeoutSeconds = 10;

    /// <summary>
    /// Reads where the table's adopt is back from <c>collect.collector_state</c> (<see cref="LivenessAdoptState.DecodeProgress"/>).
    /// The start of a cycle, with no rest, when there is none, it does not fit the key, or the read fails: a lost cursor costs
    /// a pass over keys already adopted, and a lost rest costs a cycle that finds nothing, never the table.
    /// </summary>
    private static async Task<LivenessAdoptState.AdoptProgress> ReadAdoptProgressAsync(
        NpgsqlDataSource postgres, LivenessAdoptSlice slice, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
                connection) { CommandTimeout = AdoptCursorTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DarlingObservability.FleetServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = LivenessAdoptState.CursorStateCollectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = slice.LivenessTable });
            var text = await command.ExecuteScalarAsync(cancellationToken) as string;
            var progress = LivenessAdoptState.DecodeProgress(text, slice.KeyColumnCount);
            if (progress == LivenessAdoptState.AdoptProgress.Start && !string.IsNullOrEmpty(text))
            {
                logger?.LogDebug("Retention's adopt cursor of {Table} in the store does not fit its key; the adopt starts at the first key", slice.LivenessTable);
            }

            return progress;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(
                "Retention could not read the adopt cursor of {Table} from the store ({Failure}); the adopt starts at the first key",
                slice.LivenessTable, DescribePurgeFailure(ex));
            return LivenessAdoptState.AdoptProgress.Start;
        }
    }

    /// <summary>
    /// Writes where the table's adopt is to <c>collect.collector_state</c> (<see cref="LivenessAdoptState.EncodeProgress"/>:
    /// an empty value when a cycle starts at the first key, the time the cycle ended while the table rests). A failed write is
    /// logged and left with the state marked unwritten: it still holds the cursor and the rest, and the next pass writes them
    /// again, a resting pass included. Progress the form does not hold is not written and not retried.
    /// </summary>
    private static async Task WriteAdoptProgressAsync(
        NpgsqlDataSource postgres, string tableName, LivenessAdoptState state, ILogger? logger, CancellationToken cancellationToken)
    {
        var text = LivenessAdoptState.EncodeProgress(state.ProgressOf(tableName));
        if (text is null)
        {
            state.NoteWritten(tableName);
            return;
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand(
                @"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at",
                connection) { CommandTimeout = AdoptCursorTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DarlingObservability.FleetServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = LivenessAdoptState.CursorStateCollectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = tableName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = text });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
            });
            await command.ExecuteNonQueryAsync(cancellationToken);
            state.NoteWritten(tableName);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(
                "Retention could not write the adopt cursor of {Table} to the store ({Failure}); the next pass writes it again",
                tableName, DescribePurgeFailure(ex));
        }
    }

    /// <summary>
    /// Runs <see cref="LivenessAdoptSlice.UpperKeySql"/>: the key the next slice ends at and how many keys it holds, or no
    /// key and zero when no key is left after <paramref name="cursor"/>.
    /// </summary>
    private static async Task<(IReadOnlyList<object>? UpperKey, long Keys)> ReadAdoptSliceUpperKeyAsync(
        NpgsqlConnection connection,
        LivenessAdoptSlice slice,
        IReadOnlyList<object>? cursor,
        int sliceKeys,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(slice.UpperKeySql(cursor is not null), connection) { CommandTimeout = timeoutSeconds };
        AddKeyParameters(command, cursor);
        command.Parameters.AddWithValue(sliceKeys);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, 0);
        }

        var upperKey = new object[slice.KeyColumnCount];
        for (var i = 0; i < upperKey.Length; i++)
        {
            upperKey[i] = reader.GetValue(i);
        }

        return (upperKey, reader.GetInt64(slice.KeyColumnCount));
    }

    /// <summary>Runs <see cref="LivenessAdoptSlice.InsertSql"/> for the keys after <paramref name="cursor"/> up to <paramref name="upperKey"/>.</summary>
    private static async Task<int> InsertAdoptSliceAsync(
        NpgsqlConnection connection,
        LivenessAdoptSlice slice,
        IReadOnlyList<object>? cursor,
        IReadOnlyList<object> upperKey,
        DateTime cutoff,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(slice.InsertSql(cursor is not null), connection) { CommandTimeout = timeoutSeconds };
        command.Parameters.AddWithValue(cutoff);
        AddKeyParameters(command, cursor);
        AddKeyParameters(command, upperKey);
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static void AddKeyParameters(NpgsqlCommand command, IReadOnlyList<object>? key)
    {
        if (key is null)
        {
            return;
        }

        foreach (var value in key)
        {
            command.Parameters.AddWithValue(value);
        }
    }

    /// <summary>
    /// One table's batched DELETE, re-executed until a batch deletes nothing — i.e. the table is drained.
    /// Returns the total rows deleted across all batches, or null when it failed (warned, sweep continues).
    /// Batching bounds lock/WAL/dead-tuple growth on a large first purge; a small steady-state purge
    /// finishes in one batch.
    ///
    /// <para>Two shapes, chosen by <paramref name="adaptiveRowCapTimeColumn"/>. Null — every table but the
    /// plan dimension and the two Query Store interval tables (#5569) — runs <paramref name="deleteSql"/> (a <see cref="TimeSlicedDeleteSql"/> or
    /// single-shot statement) unchanged, with the connection and command — a single bound cutoff parameter
    /// — reused across the whole drain. Set (the plan dimension, #4130, and the interval tables, #5569) ignores <paramref name="deleteSql"/>
    /// and rebuilds each batch from <see cref="CursoredRowCappedDeleteSql"/> (the row-capped form with a
    /// keyset cursor, #5569) at whatever cap <see cref="NextPlanDimBatchCap"/> has chosen, with <see cref="RunPlanDimBatchAsync"/> retrying a
    /// COMMAND-TIMEOUT batch at half its cap instead of failing the table outright — the field failure this
    /// exists for was one 50k-row batch passing the 300 s command timeout under first-start load, on a
    /// store whose steady-state margin was ~2x rather than the cap's designed 5x.</para>
    ///
    /// <para><paramref name="secondParameterFactory"/> (the unsliced shape only) builds the statement's <c>$2</c> from the purge's own
    /// connection once the #5592 budget gate has passed, so a measurement the second parameter needs (the procedure totals' raw
    /// floor) is never taken for a table the pass will not start. A throw out of it fails the table like any other fault.</para>
    ///
    /// <para><paramref name="sliceStatement"/> (#9705, collect.query_tag_sightings only) ignores <paramref name="deleteSql"/> and
    /// runs each slice as the caller's probe and statement (<see cref="ExecuteSightingsMoveSliceAsync"/>), handing each slice's
    /// cursor to the next as its lower bound. The statement's DELETE already runs under <see cref="WithSliceDeleteScanSettingAsync"/>.
    /// <paramref name="sliceDrainStart"/> gives the first slice's lower bound, and <paramref name="sliceDrainBudgetShare"/>, above
    /// zero, is the share of the pass's wall budget the drain may use (#9956).</para>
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

    /// <summary>What <see cref="RunRoutedStampGcAsync"/> did: the stamps it deleted, whether the pass emptied what was due, and whether it failed.</summary>
    /// <param name="Deleted">The stamps deleted.</param>
    /// <param name="Finished">True when the last batch returned fewer stamps than its cap, so no stamp behind the cutoff is left. False when
    /// the pass stopped on a full batch (its wall budget, or a batch limit) or failed. The partition expiry step waits for it (#11516).</param>
    /// <param name="Failed">True when a batch failed; the stamps of earlier batches stay deleted.</param>
    internal readonly record struct RoutedStampGcResult(int Deleted, bool Finished, bool Failed);

    /// <summary>The name the retention pass's wall budget and logs give the routed stamp GC (the statement after the plan dimension's legacy GC).</summary>
    internal const string RoutedStampGcName = "collect.query_plan_dim_seen (routed)";

    /// <summary>
    /// The routed stamp GC of the plan dimension (#11516): runs <see cref="PayloadDimensions.RoutedStampDeleteSql"/> in keyset batches of
    /// <paramref name="cap"/> stamps behind <paramref name="cutoff"/>, the way the legacy dimension GC drains, and reports whether the last
    /// batch returned fewer than its cap. A batch that passes the command timeout is retried at half its cap from the same cursor.
    /// <paramref name="maxBatches"/> stops the drain after that many batches (a test seam; the pass is otherwise bounded by the wall budget
    /// of <paramref name="pacer"/>), leaving <c>Finished</c> false when the last batch was full.
    /// </summary>
    internal static async Task<RoutedStampGcResult> RunRoutedStampGcAsync(
        NpgsqlDataSource postgres,
        DateTime cutoff,
        ILogger? logger,
        CancellationToken cancellationToken,
        RetentionWalPacer? pacer = null,
        int cap = PlanDimDeleteRowCap,
        int maxBatches = int.MaxValue)
    {
        const string name = RoutedStampGcName;
        if (pacer?.Yield is { } yieldGate && yieldGate.SkipTableOnBudget(name))
        {
            return new RoutedStampGcResult(0, false, false);
        }

        var deleted = 0;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            DateTime? cursor = null;
            var batches = 0;
            var lastRows = 0;
            var lastCap = 0;
            var drained = await DrainBatchesAsync(
                async ct =>
                {
                    if (batches >= maxBatches)
                    {
                        return (0, cap, 0L);
                    }

                    var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, ct);
                    var (rows, usedCap, _) = await RunPlanDimBatchAsync(
                        async (attemptCap, attemptCt) =>
                        {
                            batches++;
                            var (affected, maxDeleted) = await ExecuteCursoredBatchAsync(
                                connection, PayloadDimensionSeen.TableName(PayloadDimensions.QueryPlanDimTable), PayloadDimensions.LastSeenColumn,
                                attemptCap, cutoff, cursor, attemptCt,
                                (batchCap, hasCursor) => PayloadDimensions.RoutedStampDeleteSql(batchCap, hasCursor));
                            deleted += affected;
                            if (maxDeleted is not null)
                            {
                                cursor = maxDeleted;
                            }

                            return affected;
                        },
                        cap,
                        Math.Min(PlanDimDeleteRowFloor, cap),
                        name,
                        ct,
                        logger);
                    lastRows = rows;
                    lastCap = usedCap;
                    var walBytes = pacer is null ? 0 : await pacer.WalWrittenSinceAsync(connection, walBefore, ct);
                    return (rows, usedCap, walBytes);
                },
                pacer,
                cancellationToken);

            pacer?.Yield?.FinishTable(name, drained);
            var finished = lastCap > 0 && lastRows < lastCap;
            return new RoutedStampGcResult(drained, finished, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Retention purge failed for {Table} after removing {Rows} row(s): {Failure}",
                name, deleted, DescribePurgeFailure(ex));
            return new RoutedStampGcResult(deleted, false, true);
        }
    }

    /// <summary>What <see cref="RunPlanContentLifecycleAsync"/> did: the expiry's result, the stamps the sweep deleted (null when it did not run), and whether a step failed.</summary>
    internal readonly record struct PlanContentLifecycleResult(
        PlanContentPartitions.ExpiryResult Expiry, int? DanglingDeleted, bool Failed);

    /// <summary>
    /// The plan content lifecycle of the retention pass (#11516), after <see cref="RunRoutedStampGcAsync"/>: the gated partition expiry
    /// (<see cref="PlanContentPartitions.ExpireAsync"/>, which reads <paramref name="planContentRetentionDays"/> each pass and keeps every
    /// partition while the routed GC did not finish, except a partition two or more days behind the edge), then, once a day and after the
    /// DROPs, the dangling-stamp sweep. The held count and the sweep's count are handed to the self-alerts through
    /// <see cref="PlanContentLifecycleReadings"/>. A failure is logged and reported, never thrown: the rest of the pass runs.
    /// </summary>
    internal static async Task<PlanContentLifecycleResult> RunPlanContentLifecycleAsync(
        NpgsqlDataSource postgres,
        DateTime utcNow,
        int planContentRetentionDays,
        RoutedStampGcResult routed,
        ILogger? logger,
        CancellationToken cancellationToken,
        PlanContentPartitions.DanglingStampSweepGate? sweepGate = null,
        TimeSpan? dropLockTimeout = null,
        Func<DateOnly, Task>? beforeDrop = null)
    {
        var gate = sweepGate ?? PlanContentPartitions.SweepGate;
        var expiry = default(PlanContentPartitions.ExpiryResult);
        int? dangling = null;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            expiry = await PlanContentPartitions.ExpireAsync(
                connection, utcNow, planContentRetentionDays, routed.Finished && !routed.Failed, logger, cancellationToken, dropLockTimeout, beforeDrop);
            /* A walk that stopped on a lock timeout counted only the days before the one that timed out, so its held count is partial and
               is not published: the last complete reading, and the alert that reads it, stand until a full walk replaces it. */
            if (!expiry.RetryLater)
            {
                PlanContentLifecycleReadings.NoteExpiryHeld(expiry.Held);
                if (expiry.Held > 0)
                {
                    logger?.LogWarning(
                        "Plan content expiry held {Held} partition(s) past their edge: the routed stamp GC did not finish. Each is expired anyway once it is {Days} days behind the edge.",
                        expiry.Held, PlanContentPartitions.HeldPassOverrideDays);
                }
            }

            if (!expiry.RetryLater && gate.IsDue())
            {
                dangling = await PlanContentPartitions.SweepDanglingStampsAsync(connection, logger, cancellationToken);
                gate.MarkRan();
                PlanContentLifecycleReadings.NoteDanglingDeleted(dangling.Value);
            }

            return new PlanContentLifecycleResult(expiry, dangling, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Plan content lifecycle failed: {Failure}", DescribePurgeFailure(ex));
            return new PlanContentLifecycleResult(expiry, dangling, true);
        }
    }

    /// <summary>
    /// Repeatedly runs <paramref name="executeBatch"/> (one capped batched-DELETE execution, returning both
    /// its rows-affected AND the cap THAT EXECUTION used) and sums the rows, stopping when a batch clears
    /// fewer rows than its OWN cap — i.e. no expired rows remain and the table is drained. A full-cap batch
    /// means there may be more, so it goes again; an exact multiple of the cap terminates on the following
    /// empty batch.
    ///
    /// <para>The cap is read back from each execution rather than fixed once for the whole drain (#4130): the
    /// plan-dim purge resizes its cap between batches to hold near a time target, so a batch's take can be
    /// full at a SMALLER cap than the drain started with. Comparing against the starting cap instead would
    /// stop the drain the moment a batch shrinks — a shrunk batch's full take is, by construction, below the
    /// original cap even when the table is nowhere near drained. A fixed-size caller (the time-sliced and
    /// single-shot statements) reports the same cap every time, so this is exactly the old behavior for
    /// them.</para>
    ///
    /// <para>Pure over the injected executor so the loop-again + termination is unit-testable without a live
    /// store.</para>
    /// </summary>
    internal static Task<int> DrainBatchesAsync(
        Func<CancellationToken, Task<(int Deleted, int Cap)>> executeBatch, CancellationToken cancellationToken)
    {
        return DrainBatchesAsync(
            async ct =>
            {
                var (deleted, cap) = await executeBatch(ct);
                return (deleted, cap, 0L);
            },
            pacer: null,
            cancellationToken);
    }

    /// <summary>
    /// The drain loop with pacing (#4823): the executor also reports the store's WAL during its batch, and
    /// <paramref name="pacer"/> waits after EVERY batch, the last one of a table included, so the debt of a
    /// table's final batch is paid before the next table starts writing. A null pacer never waits. The wait
    /// comes after the executor returns, so the WAL the executor measured never includes it.
    ///
    /// <para>#5592: when the pacer carries a <see cref="RetentionCollectionYield"/>, every batch also waits for
    /// collection before it runs and pauses for its own run time after it, and a pass whose wall budget is spent
    /// stops here, at the batch boundary, returning what it deleted. This loop is the one place every paced batch
    /// goes through (<c>PurgeOneAsync</c>'s time-sliced and row-capped branches both call it), so no call site
    /// changes. The pause comes before the WAL wait on purpose: the WAL bucket refills by elapsed time, so the two
    /// overlap instead of adding.</para>
    /// </summary>
    internal static async Task<int> DrainBatchesAsync(
        Func<CancellationToken, Task<(int Deleted, int Cap, long WalBytes)>> executeBatch,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        var totalDeleted = 0;
        var yield = pacer?.Yield;
        while (true)
        {
            var batchStarted = 0.0;
            if (yield is not null)
            {
                if (!await yield.BeforeBatchAsync(cancellationToken))
                {
                    yield.NoteBudgetStop();
                    break;
                }

                batchStarted = yield.NowSeconds;
            }

            int deleted, cap;
            long walBytes;
            try
            {
                (deleted, cap, walBytes) = await executeBatch(cancellationToken);
            }
            catch (Exception) when (yield is not null && !cancellationToken.IsCancellationRequested)
            {
                /* #5595: a batch that throws (a timeout under heavy I/O) was the heaviest one of all. Give the pause
                   its turn before the error reaches the caller, whose next table would otherwise start at once. */
                await yield.AfterBatchAsync(batchStarted, cancellationToken);
                throw;
            }

            totalDeleted += deleted;

            if (yield is not null)
            {
                await yield.AfterBatchAsync(batchStarted, cancellationToken);
            }

            if (pacer is not null)
            {
                await pacer.AfterBatchAsync(walBytes, cancellationToken);
            }

            if (deleted < cap)
            {
                break;
            }
        }

        return totalDeleted;
    }

    /// <summary>
    /// Floor for the plan dimension's adaptive batch cap (#4130): a batch that still times out at this cap
    /// stops being retried and fails the table for the day, exactly as every batch did before this fix. At
    /// the slowest rate the field failure measured (~330 rows/sec, see <see cref="PlanDimDeleteRowCap"/>'s
    /// remarks), 1,000 rows costs ~3 s — nowhere near <see cref="DeleteTimeoutSeconds"/>, so a table that
    /// cannot clear even the floor inside the timeout has stopped being a batch-sizing problem.
    /// </summary>
    internal const int PlanDimDeleteRowFloor = 1_000;

    /// <summary>
    /// What the plan-dim adaptive sizing (#4130) aims each batch's duration at: comfortably inside
    /// <see cref="DeleteTimeoutSeconds"/>'s 300 s even under load well past the field failure's ~2x margin,
    /// and short enough that a timed-out batch's retry-at-half-cap converges in a couple of rounds rather
    /// than creeping down one shrink at a time.
    /// </summary>
    internal const double PlanDimBatchTargetSeconds = 60;

    /// <summary>
    /// The plan-dim purge's next batch cap (#4130): a batch slower than <see cref="PlanDimBatchTargetSeconds"/>
    /// halves (floored at <paramref name="floorCap"/>), a batch faster than half that target doubles
    /// (ceilinged at <paramref name="ceilingCap"/>), and a batch inside that band holds. Nothing persists
    /// between purge runs — each run starts back at the ceiling — because throughput is a property of
    /// TONIGHT's load, not a fact about the table: the field failure's store ran at ~2x the cap's designed
    /// 5x margin under first-start catch-up load, while a store's own steady state (measured: 30.7 s mean at
    /// the 50k ceiling) never needs to shrink at all. Pure so the shrink/grow/hold arithmetic is testable
    /// without a timer or a store.
    ///
    /// <para>#4823 adds the batch's WAL (<paramref name="lastBatchWalBytes"/>) against
    /// <paramref name="walTargetBytes"/>, 30 s of the pacer's rate: the next cap is the smaller of the time
    /// rule's and <c>lastCap * walTargetBytes / lastBatchWalBytes</c>, both within the floor and ceiling.
    /// Zero for either leaves the time rule alone.</para>
    /// </summary>
    internal static int NextPlanDimBatchCap(
        int lastCap, double lastBatchSeconds, int floorCap, int ceilingCap,
        long lastBatchWalBytes = 0, long walTargetBytes = 0)
    {
        int timeCap;
        if (lastBatchSeconds > PlanDimBatchTargetSeconds)
        {
            timeCap = Math.Clamp(lastCap / 2, floorCap, ceilingCap);
        }
        else if (lastBatchSeconds < PlanDimBatchTargetSeconds / 2.0)
        {
            timeCap = Math.Clamp(lastCap * 2, floorCap, ceilingCap);
        }
        else
        {
            timeCap = Math.Clamp(lastCap, floorCap, ceilingCap);
        }

        /* #4823: one statement's WAL cannot be paced from inside it, so the batch size bounds the burst the
           checkpoint sees. A batch that wrote WAL scales the cap to what would have written exactly the
           target (the pacer's rate times RetentionWalPacer.BatchTargetSeconds), so a batch over the target
           shrinks the next one in proportion and a batch under it can grow only up to the target. The time
           rule above still applies; the smaller of the two wins. No measured WAL (an unpaced run, or a
           batch that wrote none) leaves the time rule alone. */
        if (lastBatchWalBytes > 0 && walTargetBytes > 0)
        {
            var walCap = (int)Math.Clamp(lastCap * (double)walTargetBytes / lastBatchWalBytes, floorCap, ceilingCap);
            return Math.Min(timeCap, walCap);
        }

        return timeCap;
    }

    /// <summary>
    /// True when <paramref name="exception"/> is the plan-dim batch's OWN command timeout expiring, rather
    /// than a service shutdown's cancel or some unrelated fault (#4130's field failure). The field evidence
    /// surfaced as a bare <see cref="NpgsqlException"/> ("Exception while reading from stream") wrapping a
    /// <see cref="TimeoutException"/> — Npgsql giving up on the socket read before the server's cancel
    /// acknowledgement arrived — which is the first arm. The second covers the race where that
    /// acknowledgement DOES arrive first: a <see cref="PostgresException"/> at SQLSTATE 57014 ("canceling
    /// statement due to user request") is what the client's own <see cref="DeleteTimeoutSeconds"/> cancel
    /// looks like when the server answers before the client's read gives up — but ONLY when
    /// <paramref name="cancellationToken"/> was not itself the reason: a service shutdown cancels the same
    /// statement the same way, and that must propagate untouched rather than be read as "shrink and retry",
    /// or a stop would sit shrinking batches instead of exiting. An
    /// <see cref="OperationCanceledException"/> is never in this predicate's domain — the caller retries in
    /// a loop rather than a single catch filter, so the check is repeated here rather than trusted to the
    /// filter alone.
    /// </summary>
    internal static bool IsPlanDimBatchTimeout(Exception exception, CancellationToken cancellationToken)
    {
        if (exception is OperationCanceledException)
        {
            return false;
        }

        if (exception is NpgsqlException { InnerException: TimeoutException })
        {
            return true;
        }

        return exception is PostgresException { SqlState: CollectorFaultCancelOrigin.QueryCanceled }
            && !cancellationToken.IsCancellationRequested;
    }

    /// <summary>
    /// Outer type and message, plus the INNER exception's type and message when there is one (#4130). The
    /// field failure that motivated this logged only "Exception while reading from stream" — Npgsql's own
    /// wrapper message for a command-timeout read abort — indistinguishable in the log from a dropped
    /// connection or any other read fault. The inner <see cref="TimeoutException"/> is the one exception in
    /// the chain that actually says what happened, and the old catch never logged it.
    /// </summary>
    private static string DescribePurgeFailure(Exception ex)
    {
        var description = $"{ex.GetType().Name}: {ex.Message}";
        return ex.InnerException is { } inner
            ? $"{description} ({inner.GetType().Name}: {inner.Message})"
            : description;
    }

    /// <summary>
    /// One row-capped purge batch (#4130; the plan dimension, and since #5569 the two Query Store interval
    /// tables): runs <paramref name="executeAttempt"/> at <paramref name="cap"/>,
    /// and on a COMMAND TIMEOUT specifically (<see cref="IsPlanDimBatchTimeout"/>) retries the SAME slice at
    /// half the cap, floored at <paramref name="floorCap"/>, instead of failing the whole table for the day
    /// the way every batch did before this fix. A batch that still times out AT the floor is not retried
    /// again — that failure propagates unchanged, and <see cref="PurgeOneAsync"/>'s catch fails the table
    /// exactly as before. <paramref name="tableName"/> is required: it labels the timeout warning, and a
    /// default would mislabel any caller that forgot it.
    ///
    /// <para>Returns the cap and elapsed time of the SUCCESSFUL attempt, not the batch's total wall time —
    /// a timed-out first attempt's ~300 s is dead time at a cap that just proved too large, and folding it
    /// into the next cap's sizing would shrink the batch a second time for the same slow stretch. The caller
    /// adapts the NEXT cap from the successful attempt's own throughput only.</para>
    /// </summary>
    internal static async Task<(int Deleted, int Cap, TimeSpan Elapsed)> RunPlanDimBatchAsync(
        Func<int, CancellationToken, Task<int>> executeAttempt,
        int cap,
        int floorCap,
        string tableName,
        CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        while (true)
        {
            var stopwatch = Stopwatch.StartNew();
            try
            {
                var rows = await executeAttempt(cap, cancellationToken);
                return (rows, cap, stopwatch.Elapsed);
            }
            catch (Exception ex) when (cap > floorCap && IsPlanDimBatchTimeout(ex, cancellationToken))
            {
                var retryCap = Math.Max(floorCap, cap / 2);
                logger?.LogWarning(
                    "Purge batch of {Table} at cap {Cap} hit the command timeout after {Elapsed:F0}s ({Failure}); retrying at {RetryCap}",
                    tableName, cap, stopwatch.Elapsed.TotalSeconds, DescribePurgeFailure(ex), retryCap);
                cap = retryCap;
            }
        }
    }
}

/// <summary>
/// The outcome of one <see cref="DarlingRetention.PurgeAsync"/> sweep: how many tables were touched
/// (<paramref name="TablesPurged"/>) and the coarse activity count split into DELETE rows
/// (<paramref name="RowsDeleted"/>) and dropped Timescale chunks (<paramref name="ChunksDropped"/> —
/// drop_chunks doesn't report per-row counts). <see cref="TotalPurged"/> is the single headline number the
/// daily log and the on-demand <c>purge_now</c> log line report.
/// <paramref name="TablesLeftOnBudget"/> (#5592) is how many tables still have rows because the pass stopped on its wall
/// budget (never started, or stopped part-way); zero for a pass that drained every table, failed, or had no budget.
/// </summary>
public readonly record struct PurgeSummary(int TablesPurged, int RowsDeleted, int ChunksDropped, int TablesLeftOnBudget = 0)
{
    /// <summary>True when the pass stopped on its wall budget with tables left (#5592).</summary>
    public bool StoppedOnBudget => TablesLeftOnBudget > 0;

    /// <summary>Rows deleted plus whole chunks dropped — the coarse "how much did this purge remove" count.</summary>
    public int TotalPurged => RowsDeleted + ChunksDropped;
}

/// <summary>
/// The once-per-24-hours rule for the <c>collect.query_store_text</c> prune. Each prune statement is a full serial scan of
/// <c>collect.query_store_text_seen</c>, the narrow table that holds the liveness stamp (about 1/28 of the text heap: 209 MB
/// against 5,958 MB at 3.45 million texts), because neither table has a <c>last_seen</c> index on purpose (it would stop the
/// liveness touch from updating in place). A retention pass is due daily,
/// but a pass the wall budget stops brings the next one forward to within the hour, and each service start runs one at once, so
/// the passes themselves are not a daily cadence. The gate holds the time of the last prune that finished, in memory, so the
/// worker's passes share it. A restart forgets it, which costs one extra prune. A day's backlog is far under the prune's
/// 300,000-row cap, so one run a day clears it. The prune's cutoff, including <see cref="QueryStoreTextStore.PruneMarginDays"/>,
/// is unchanged.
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
