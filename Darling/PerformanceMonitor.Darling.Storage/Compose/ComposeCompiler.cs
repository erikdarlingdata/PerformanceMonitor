/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The server scope + window + variable bindings a <see cref="PanelPlan"/> compiles against. The
/// window is naive UTC (Kind=Unspecified is stamped when bound, matching every other Darling read).
/// <see cref="NowUtc"/> is the actual wall-clock now, DECOUPLED from <see cref="EndUtc"/> (#1606): the
/// window binds $1/$2 and the bucket ceiling, but retention-tier routing and the partial-window notice
/// measure AGE from now — an absolute (zoomed/historical) window can end long before now.
/// <see cref="Servers"/> is the resolved <c>$server</c> scope (Erik's Decision 1 fleet axis): null/empty =
/// the WHOLE FLEET (no server predicate); one or many server names = a bound name list ($n) that the read turns into
/// <c>server_id = ANY(ARRAY(SELECT ... FROM collect.servers WHERE server_name = ANY($n)))</c> (#5525), never interpolated (the compile-run endpoint resolves the $server variable to this). Group-by-server
/// and a per-panel server filter are separate and flow through the normal dimension path.</summary>
/// <see cref="Coverage"/> is the #1759 companion to <see cref="Rollups"/>: existence is not enough, because a
/// rollup created over pre-existing history serves only what it materialized, so the router also needs each
/// tier's measured floor to avoid answering an old window with silence.
/// <see cref="HourlyEdges"/> is an optional count-guard verdict for the hourly-raw-edges route: the compiler takes
/// that route only when the verdict equals <see cref="ComposeSourceRouter.HourlyRawEdgesCandidate"/> for this run;
/// null (the default) leaves every compile on its existing route.
/// <see cref="ModuleMapThrough"/> is the module map's watermark (naive UTC, <see cref="DateTimeKind.Unspecified"/>): the
/// largest procedure_stats <c>collection_time</c> the last map refresh read. The runner supplies it for every panel that
/// joins modules (#5811, ruling C); on a raw or hourly-raw-edges route the module CTE then reads procedure_stats only from
/// the watermark less the refresh slack (or each server's last collection, when that is older) and takes every older handle
/// from the map. Null (the default), or a watermark older than the window start, reads the whole window's procedure_stats.
/// <see cref="ModuleMapMissing"/> (#5811) is the runner's finding that <c>collect.module_map</c> does not exist in this store (its
/// startup ensure failed). Then a raw-route module join ranks the whole window of procedure_stats, as it did before #5811, because
/// the map-first CTE would fail on the missing relation. False (the default) compiles the map-first CTE.
/// <see cref="UnregisteredServers"/> (#5525) is the part of <see cref="Servers"/> that names no <c>collect.servers</c> row, found by
/// the runner (<c>ComposeServerScope.FindUnregisteredAsync</c>) before it compiles. The compiler scopes a read by
/// <c>server_id</c>, resolved from the registry by name; a name with no registry row resolves to no id, so those names alone are
/// also matched on the row's stored <c>server_name</c>, exactly as the old scope matched them. Null or empty (the default, and
/// every run whose names are all registered) adds nothing to the SQL or to the parameters.
/// <see cref="QueryStoreGroupMembers"/> (#5582) is the runner's count of the members of a Query Store RankedTimeSeries panel's group
/// dimension(s), the product when there are several: the servers in scope for <c>server</c>, and <c>pg_stats.n_distinct</c> of the
/// wide parent for <c>database_name</c> and <c>module_name</c>, each times <see cref="QueryStoreGroupMembers.NDistinctSafetyFactor"/>
/// (a sampled estimate runs low for a long-tailed column). Null (the default, and
/// every run that could not count) means unknown, and unknown compiles the two-scan text: the single-scan base CTE holds buckets x
/// members rows, which only a known count can bound by <see cref="ComposeLimits.MaxSingleScanBaseRows"/>.
/// <see cref="QueryStoreStampThrough"/> (#5582, part 3) is the instant below which the Query Store compose rollup answers a wide-route read
/// (naive UTC, <see cref="DateTimeKind.Unspecified"/>); the runner sets it from the rollup's build state. When it is later than the wide read's
/// start, and every partial the panel needs has a rollup column, the compile reads the rollup for <c>[start, StampThrough)</c> and the
/// wide table from <c>StampThrough</c>; otherwise (null, the default, or earlier) it compiles the wide-table text unchanged.
/// <see cref="QueryStoreRawServerIds"/> (#6115) is the split: the <c>server_id</c>s the runner's gate refused, which a Query Store
/// panel on the wide route reads from raw <c>collect.query_store_stats</c> while every other server in scope reads the interval table.
/// Each server reads from exactly one source. Null or empty (the default, and every run whose servers all passed) compiles the
/// all-wide text unchanged, with no new parameter.
/// <see cref="ScopeByResolvedIds"/> (#10279) is the runner's statement that it resolves <see cref="Servers"/> to registry ids on the
/// read's own connection, in the read's own transaction and before the fact statement, and binds them to
/// <see cref="ComposeCompiled.ServerIdsParameter"/>. The compile then scopes every fact read as <c>server_id = ANY($ids)</c> (an
/// <c>int[]</c> parameter, so the planner knows the ids when it plans the fact scan) where the default scopes it with a sub-select on
/// the registry, whose ids come from an InitPlan the planner cannot see. False (the default) compiles the sub-select text and binds no
/// ids parameter. It binds nothing when <see cref="Servers"/> is empty (a fleet run, or one scoped by <see cref="AuthorizedServerIds"/> alone).
/// <see cref="ProcedureNameCatalogReady"/> (#11583) is the runner's statement that the store has the procedure name index and both catalog
/// tables. A raw-route <c>procedure_stats</c> panel with an <c>object_name</c> eq or like filter then compiles its fact relation as the
/// three-arm union (<see cref="ComposeCompiler.ProcedureNameCatalogRelation"/>). False (the default) compiles the statement dev compiles.
public sealed record ComposeRunContext(
    IReadOnlyList<string>? Servers,
    DateTime StartUtc,
    DateTime EndUtc,
    IReadOnlyDictionary<string, string?> Variables,
    RollupAvailability Rollups,
    DateTime NowUtc,
    RollupCoverage Coverage,
    bool QueryStoreWideEligible = false,
    DateTime? QueryStoreWideStart = null,
    ComposeHourlyEdgesVerdict? HourlyEdges = null,
    DateTime? ModuleMapThrough = null,
    IReadOnlyList<string>? UnregisteredServers = null,
    long? QueryStoreGroupMembers = null,
    DateTime? QueryStoreStampThrough = null,
    bool ModuleMapMissing = false,
    IReadOnlyList<int>? QueryStoreRawServerIds = null,
    bool QueryStoreFleetReady = false,
    IReadOnlyList<int>? AuthorizedServerIds = null,
    bool ScopeByResolvedIds = false,
    bool ProcedureNameCatalogReady = false)
{
    public static readonly IReadOnlyDictionary<string, string?> NoVariables =
        new Dictionary<string, string?>(StringComparer.Ordinal);
}

/// <summary>The compiled SQL + its bound parameters (in <c>$1..$n</c> order), and the source route the
/// compiler actually took (<see cref="ComposeRoute.Raw"/> for annotation queries, whose event tables have no
/// rollups) — the runner reads the route to tell the user when a raw/hourly fallback cannot retain the whole
/// requested window on a retention-active store (#1665).</summary>
public sealed record ComposeCompiled(string Sql, IReadOnlyList<NpgsqlParameter> Parameters, ComposeRoute Route)
{
    /// <summary>#9960: the statement folds the ad hoc handles of its module pre-aggregate, an uncorrelated IN over m's keys that
    /// PostgreSQL hashes only when it estimates the key set fits <c>work_mem</c> times <c>hash_mem_multiplier</c>. The panel runner
    /// raises that limit for this statement alone (<c>ComposePanelRunner.RaiseModuleKeyHashLimitAsync</c>).</summary>
    public bool FoldsAdHocHandles { get; init; }

    /// <summary>#10279: the <c>int[]</c> parameter that holds the registry ids of <see cref="ServerScopeNames"/>, or null when the statement
    /// does not scope by resolved ids (a fleet run, or a context whose <see cref="ComposeRunContext.ScopeByResolvedIds"/> is false). It is
    /// created without a value: the runner sets it with <see cref="ComposePanelRunner.BindServerIdsAsync"/> on the connection and in the
    /// transaction the statement runs in, and a statement run with it unset fails in the driver instead of reading no rows.</summary>
    public NpgsqlParameter? ServerIdsParameter { get; init; }

    /// <summary>#10279: the scoped server names the <see cref="ServerIdsParameter"/> resolves; null when it is null.</summary>
    public IReadOnlyList<string>? ServerScopeNames { get; init; }
}

/// <summary>
/// Compiles a validated <see cref="PanelPlan"/> into a parameterized Postgres query. IRON RULES, all
/// upheld by construction because every identifier comes from <see cref="MeasureCatalog"/> (never the
/// caller):
/// <list type="bullet">
/// <item>Table/column/aggregate/time-column identifiers are catalog constants, emitted schema-qualified
/// <c>collect.&lt;table&gt;</c> — the composed query can NEVER name a <c>config</c> table or an
/// off-catalog column, and never relies on search_path.</item>
/// <item>Every VALUE is a bound parameter: <c>$1</c>/<c>$2</c> the naive-UTC window, then (when the run is
/// scoped to specific servers) a bound server-name list ($n, resolved to <c>server_id</c> in the SQL, #5525), then filter values as <c>= ANY($n)</c>
/// (with the array bound), <c>LIKE $n</c>, threshold <c>$n</c>, and <c>LIMIT $n</c> for topN.</item>
/// <item>Aggregation is archetype-gated (SUM on the delta of a cumulative, on the column of a delta; AVG/
/// MIN/MAX on the gauge/per-event column; <c>percentile_cont</c> only on per-event); a ratio is
/// <c>SUM(a)::float / NULLIF(SUM(b), 0)</c>.</item>
/// <item>The #1568 <c>object_name</c> module join is bounded by the same window (the DoS fix over the
/// viewer's currently-unbounded stitch), and its NULL misses are folded at <see cref="ColumnRef"/>
/// (#2737) so ad-hoc rows are labeled and filterable rather than a null-named blob that
/// <c>&lt;&gt; ALL</c> silently drops.</item>
/// </list>
/// The compiler assumes its input is a <see cref="PanelPlan"/> that <see cref="ComposeSpec.TryParsePanel"/>
/// already validated; the only failure it can still surface is the window×resolution ceiling (which needs
/// the run window, so it cannot be checked at write time).
/// </summary>
public static class ComposeCompiler
{
    /// <summary>The prefix time column per source (the collector's <c>PrefixTimeColumnName</c> — usually
    /// <c>collection_time</c>), resolved from the catalog so the compiler buckets/windows on the SAME
    /// column the pin test asserts each measure's time column is.</summary>
    private static readonly Dictionary<string, string> s_timeColumnByTable =
        CollectorCatalog.All.ToDictionary(c => c.TargetTable, c => c.PrefixTimeColumnName, StringComparer.Ordinal);

    /// <summary>The fact-table alias every composed query uses, so fact columns qualify unambiguously
    /// against the <c>m</c> module-join alias.</summary>
    private const char FactAlias = 'f';

    private const char ModuleAlias = 'm';

    /// <summary>The alias of the module CTE where the pre-aggregate reads only its keys (#9960, the ad hoc fold).</summary>
    private const string ModuleKeyAlias = "mk";

    /// <summary>The one source table whose RAW rows need a per-interval dedup before aggregation (#1841).</summary>
    private const string QueryStoreTable = "query_store_stats";
    private const string DefaultTraceTable = "default_trace_events";

    /// <summary>The source table whose raw rows are combined to one row per (server, collection_time) before aggregation (#5710).</summary>
    internal const string CpuSchedulerTable = "cpu_scheduler_stats";

    /// <summary>The residual series label a <see cref="PanelMode.RankedTimeSeries"/> panel emits when the
    /// spec sets <c>includeOther</c> (#2734). Parenthesized-lowercase matches the product's sentinel family
    /// (<see cref="MeasureCatalog.AdHocLabel"/>, "(unknown)", "(none)") — distinct from every member of it —
    /// and is a value no engine-constant dimension (wait types, clerk types, lock modes, event names, hex
    /// hashes) can ever carry. An identifier dimension COULD in principle hold a database/object literally
    /// named "(other)" — that member's own series would then merge with the residual, a visible labeling
    /// ambiguity whose per-bucket arithmetic still sums to the window total — accepted over inventing an
    /// escaping scheme for one pathological name.</summary>
    public const string OtherSeriesLabel = "(other)";

    /// <summary>The rank CTE's name in a <see cref="PanelMode.RankedTimeSeries"/> statement (#2734).</summary>
    private const string RankCte = "topn";

    /// <summary>The CTE that holds the fact rows aggregated once to one row per (bucket, group) in a single-scan
    /// <see cref="PanelMode.RankedTimeSeries"/> statement (#5582), and the alias its readers use.</summary>
    private const string RankBaseCte = "rank_base";

    private const char RankBaseAlias = 'b';

    /// <summary>
    /// The hourly-raw-edges FROM item (#4605): the successor rollup for the whole-hour middle <c>[edgeStart, edgeEnd)</c> and raw for the
    /// edges outside it, one SELECT list for every arm. The window, scope, filters and module join stay outside, on the caller's alias.
    ///
    /// <para><c>query_stats</c> has a third arm: the raw restart rows (<c>sample_interval_seconds = 0</c>) the rollup excludes, so a group
    /// or bucket holding only restart rows stays in the result with a NULL value, as the raw read gives it.</para>
    ///
    /// <para><c>procedure_stats</c> has no restart arm (#9357). The route accepts only a Cumulative delta measure
    /// (<see cref="ComposeSourceRouter"/>'s IsHourlyEdgesMeasure) under SUM, MAX or MIN (HourlyRawEdgesCandidate's aggregate check), and
    /// every one of them compiles with <c>FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0)</c> (MeasuredDeltaFilter, because
    /// procedure_stats is in CollectorDeltaCalculator.DeltaFamilyCollectors). A restart row therefore never adds a value to an
    /// aggregate. It can only add a group or a bucket whose value is NULL, and the arm-less read leaves that group or bucket out. The arm
    /// was measured to dominate the cold read of this source: its restart rows sit on scattered heap pages, one random read each, so
    /// dropping it is the point of the route here. A line panel drops NULL points before it draws (charts.js), so a missing bucket and a NULL
    /// bucket draw the same line.</para>
    ///
    /// <para><b>The raw arms cast each SUM measure to numeric (#9960).</b> The rollup's <c>&lt;base&gt;_sum</c> is numeric (the sum of a
    /// bigint), so UNION ALL coerces the raw arms' bigint deltas to numeric anyway. An implicit coercion inside a UNION arm stops the planner
    /// from building a Partial Aggregate over the Append, and the panel's aggregate then runs serially in one HashAggregate. The same cast
    /// written out in the arm leaves the union's column types as they were and lets the planner choose Partial HashAggregate under Gather
    /// Merge. MAX and MIN of a bigint are bigint in the rollup, so those arms already match and carry no cast. The other way round, casting
    /// the mid arm to bigint, also goes parallel but measured slower and adds an overflow path for a sum past the bigint range.
    /// A panel whose pre-join aggregate keys on the module CTE (the object_name group) stays serial, because a CTE scan is
    /// parallel-restricted.</para>
    ///
    /// <para><b>The middle can be read by time, not by the hash covering index (#11932).</b> A fleet panel that groups by query hash reads
    /// every hour of the window from the rollup, and the rollup's <c>(query_hash, bucket DESC)</c> covering indexes hold every column that
    /// panel references. The planner then answers the arm with an Index Only Scan that walks every leaf in hash order, a random read on a
    /// cold store, where a read by time (a sequential scan of the chunk, or the bucket index) is sequential. With
    /// <paramref name="readMiddleByTime"/> the arm also names <c>sample_count</c>, a column of the rollup that no index carries, so an
    /// index-only scan is not possible and the planner costs the by-time reads against the index walk with a heap fetch per row. The
    /// predicate keeps every row: <c>sample_count</c> is a <c>count(*)</c> and is never NULL. The raw arms and the restart arm are untouched.</para>
    /// </summary>
    internal static string HourlyRawEdgesRelation(
        string sourceTable, string successorRelation, ComposeAggregate aggregate,
        string startParam, string endParam, string edgeStartParam, string edgeEndParam, bool readMiddleByTime = false)
    {
        var groups = ComposeHybridColumns.GroupColumns[sourceTable];
        var mid = ComposeRoute.HybridMidAlias;
        var suffix = aggregate switch
        {
            ComposeAggregate.Max => "max",
            ComposeAggregate.Min => "min",
            _ => "sum",
        };
        var midCols = string.Join(", ", groups.Select(c => $"{mid}.{c}"))
            + $", {mid}.bucket AS collection_time, "
            + string.Join(", ", ComposeHybridColumns.Measures.Select(kv => $"{mid}.{kv.Value}_{suffix} AS {kv.Key}"))
            + ", 1 AS sample_interval_seconds";
        var rawMeasures = suffix == "sum"
            ? ComposeHybridColumns.Measures.Keys.Select(c => $"CAST({c} AS numeric) AS {c}")
            : ComposeHybridColumns.Measures.Keys;
        var rawCols = string.Join(", ", groups) + ", collection_time, "
            + string.Join(", ", rawMeasures) + ", sample_interval_seconds";
        var restartArm = ComposeHybridColumns.ReadsRestartRows(sourceTable)
            ? $"UNION ALL SELECT {rawCols} FROM {PgSchemaGenerator.CollectSchema}.{sourceTable} "
                + $"WHERE collection_time >= {edgeStartParam} AND collection_time < {edgeEndParam} AND sample_interval_seconds = 0 "
            : "";
        var midByTime = readMiddleByTime ? $"AND {mid}.sample_count IS NOT NULL " : "";
        return $"(SELECT {midCols} FROM {PgSchemaGenerator.CollectSchema}.{successorRelation} AS {mid} WHERE {mid}.bucket >= {edgeStartParam} AND {mid}.bucket < {edgeEndParam} {midByTime}"
            + restartArm
            + $"UNION ALL SELECT {rawCols} FROM {PgSchemaGenerator.CollectSchema}.{sourceTable} "
            + $"WHERE collection_time >= {startParam} AND collection_time <= {endParam} AND (collection_time < {edgeStartParam} OR collection_time >= {edgeEndParam}))";
    }

    /// <summary>
    /// The relation the panel aggregates: the routed CAGG, or the raw source table — except
    /// <c>query_store_stats</c> on the RAW route, which is wrapped in a per-interval dedup first (#1841).
    ///
    /// <para>Its rows are CUMULATIVE per-Query-Store-interval snapshots and the collector re-fetches the OPEN
    /// interval every cycle, so <c>qs_executions</c> (SUM) and the weighted <c>qs_avg_*</c> ratios would count
    /// one interval's work once per collection. The dedup keeps the LATEST snapshot per interval — the same
    /// ROW_NUMBER convention the analysis collectors and both apps' Query Store readers use. When the panel
    /// filters on a dimension of this table, the dedupe ranks only the partitions that hold a matching row
    /// (<see cref="QueryStorePartitionRestriction"/>); the filter itself stays outside, so a mid-window rename
    /// cannot change which snapshot survives.</para>
    ///
    /// <para><c>server_id</c> is in the partition because a composed panel spans the fleet, not one server —
    /// and <c>server_name</c> is there too, which is NOT redundant: Postgres can push a qual through a
    /// subquery containing a window function only when the qual's columns appear in EVERY window's
    /// PARTITION BY, and the panel's server scope is expressed as <c>server_id = ANY(...)</c> in the outer
    /// WHERE. Without it a fleet store would rank every server's rows before narrowing to the panel's. It is
    /// 1:1 with <c>server_id</c>, so it only ever makes the partition finer, never over-collapses. The
    /// grouped/filtered dimensions (<c>database_name</c>) push down for the same reason.</para>
    ///
    /// <para>The window is pushed INSIDE so "latest" means latest within the panel's window (the outer WHERE
    /// re-applies it harmlessly). <c>SELECT *</c> keeps every dimension and filter column available, which a
    /// compiler that may reference any catalog column needs; the extra <c>qs_rn</c> column is never selected
    /// or grouped. The cost is that unreferenced columns ride through the window sort — acceptable here
    /// because the raw route only ever covers the raw retention tier and the result is row-capped, and the
    /// alternative is hardcoding a column list a new measure would silently outgrow. Composed SQL still names
    /// only catalog identifiers, and every value is one of the two already-bound window parameters.</para>
    ///
    /// <para><b>The CAGG route is repaired since #1849, but only where the corrected rollups reach.</b> The
    /// original <c>query_store_stats_hourly</c>/<c>_daily</c> materialized their sums from UN-DEDUPED raw
    /// rows, and no read-side edit can undo that — the duplicates are gone once materialized and the CAGG
    /// output carries no interval identity to key on. #1849 therefore added a corrected family
    /// (<c>query_store_stats_interval_hourly</c> dedups at interval grain;
    /// <c>query_store_stats_corrected_hourly</c>/<c>_daily</c> collapse it to these composer dims) and
    /// <see cref="ComposeSourceRouter"/> prefers it. The old pair is KEPT — a CAGG cannot be reshaped in
    /// place, and rebuilding would destroy the entire retained hourly tier and all daily history (#1759/#1793) — so a
    /// window older than the corrected rollups have materialized still reads INFLATED numbers, with a
    /// visible step at that boundary. <c>--backfill-rollups</c> is what moves the boundary; retention aging
    /// out the old rows is what eventually removes it.</para>
    ///
    /// <para><b>A SECOND, permanent understatement sits underneath all of that, from before #1907.</b> Query
    /// Store returns the flushed and the still-in-memory slice of one interval as two ADDITIVE rows, and
    /// builds before #1907 stored both; every rollup materialized from them therefore carries ONE SLICE of
    /// each split interval rather than the sum. On the live evidence that was 8 executions where 94 was true.
    /// <c>--collapse-legacy-slices</c> (#1912) repairs the stored rows and re-materializes what they fed, but
    /// only as far back as RAW still reaches — a few days — because a rollup cannot be rebuilt from raw that
    /// retention has already dropped, and re-materializing a range raw no longer covers DESTROYS the rollup
    /// there rather than correcting it. So Query Store numbers older than the raw window at the moment that
    /// verb was run are understated PERMANENTLY, and the daily tiers keep them indefinitely. That is a
    /// disclosure, not a to-do: no ordering of these operations reaches it, which is why the release notes say
    /// so plainly and why the verb is worth running promptly after upgrading, while raw still covers the
    /// period the collector was getting wrong. Nothing about it is visible in a panel — the numbers are simply
    /// low — which is precisely why it is written down here beside the boundary it shares.</para>
    ///
    /// <para><b>At the DAILY tier there is one more rung since #1869.</b> The corrected daily dedups each
    /// interval within a collection HOUR, so an interval straddling an hour boundary lands in it about twice
    /// (measured 1.97x); <c>query_store_stats_daygrain_daily</c> dedups across the whole DAY and counts it
    /// once. It is a newer, shallower aggregate, so the router prefers it only where it has materialized the
    /// window — three dailies, best-first, each rung the same comparative rule. The hourly tier has no such
    /// rung because the residual is irreducible there.</para>
    ///
    /// <para>The dedup partition below is the SAME key the corrected L1 groups on, and it has to stay that
    /// way — raw and rollup answering one panel with different notions of "an interval" is the class of
    /// defect #1784 records. L1 additionally groups <c>module_name</c>/<c>query_hash</c> because it projects
    /// them; both are functionally dependent on <c>query_id</c>, so they add no groups.</para>
    /// </summary>
    private static string BuildFactRelation(
        string sourceTable, ComposeRoute route, string timeColumn, string startParam, string endParam, ComposeRunContext context, string? wideStartParam = null,
        IReadOnlyList<string>? dimensionFilters = null, string? serverScopeSql = null, bool restrictDedupe = false,
        string? edgeStartParam = null, string? edgeEndParam = null, ComposeAggregate aggregate = ComposeAggregate.Sum,
        StampRelation? stamp = null, string? splitRawParam = null, string? sumPerCaptureColumn = null, string? sharedQueryStoreRelation = null,
        bool readMiddleByTime = false)
    {
        if (route.Tier == ComposeSourceTier.HourlyRawEdges)
        {
            return HourlyRawEdgesRelation(sourceTable, route.CaggRelation!, aggregate, startParam, endParam, edgeStartParam!, edgeEndParam!, readMiddleByTime);
        }

        if (route.IsCagg)
        {
            /* #3653 A6: CaggFromClause is the FROM-clause item (decision 2) — either
               "collect.<relation> AS f" unchanged, or RollupCoverage.StitchedRelationSql's stitched form.
               AppendFactBody appends " AS f" itself for the raw/QueryStore branches below, but a CAGG
               FROM-clause item is already a complete, aliased relation, so BuildFactRelation returns it
               whole and AppendFactBody's own " AS f" suffix applies to it as a no-op repeat of the SAME
               alias the clause already carries — see the guard in DarlingComposeTests pinning that shape. */
            return route.CaggFromClause ?? $"{PgSchemaGenerator.CollectSchema}.{route.CaggRelation!}";
        }

        /* #5710: a cpu_scheduler_stats collection written before the collector fix is split across several rows that share a
           collection_time, each covering some of the schedulers (runnable tasks 83 + 18 for one 101-task reading). The panel's time
           aggregate must run over COLLECTIONS, so the relation is the shared per-collection combine (CpuSchedulerCollectionSql: sums
           for the counts, MAX for the repeated columns), grouped per server too because a panel can span servers. The window is
           the panel's own (the outer WHERE repeats it on the combined rows, with the server scope and any filters); every row of
           one collection shares its collection_time, so the window never cuts a collection in half. */
        if (string.Equals(sourceTable, CpuSchedulerTable, StringComparison.Ordinal))
        {
            return $"(SELECT server_id, server_name, {PerformanceMonitor.Common.CpuSchedulerCollectionSql.CombinedColumns} "
                + $"FROM {PgSchemaGenerator.CollectSchema}.{CpuSchedulerTable} "
                + $"WHERE {timeColumn} >= {startParam} AND {timeColumn} <= {endParam} "
                + "GROUP BY server_id, server_name, collection_time)";
        }

        /* #5738: the Default Trace readers (MCP get_default_trace_events, the viewer, Lite) collapse stored copies of one event by
           s_defaultTracePartitionKey, so a measure over default_trace_events counts a copy once too. Same shape as the Query Store raw
           dedupe below: one ROW_NUMBER per key inside the window, EARLIEST collection first (first wins, #5742): the same rule as the stored-copy
           dedupe in Lite (StoredEventCopies keeps the first batch that stored each identity), and the survivor's collection_time is
           the x position every time-bucketed panel gives the event, so the earliest copy, the one closest to the event's real
           time, keeps it in its own bucket rather than moving it to the hour a state reset re-stored it. The id breaks a tie
           between copies stored in one batch. (The Query Store dedupe below ranks DESC because its rows are cumulative snapshots.) Every key column is a partition column, so
           the outer server scope and dimension filters (event_name, database_name, object_name, login_name, server) push into this
           subquery, below the WindowAgg, and no partition restriction is needed. */
        if (string.Equals(sourceTable, DefaultTraceTable, StringComparison.Ordinal))
        {
            return "(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY "
                + string.Join(", ", s_defaultTracePartitionKey)
                + $" ORDER BY {timeColumn} ASC, default_trace_event_id ASC) AS dte_rn "
                + $"FROM {PgSchemaGenerator.CollectSchema}.{DefaultTraceTable} "
                + $"WHERE {timeColumn} >= {startParam} AND {timeColumn} <= {endParam}"
                + ") AS dte_ranked WHERE dte_rn = 1)";
        }

        /* #8573: a SumPerCapture measure (the connected-backend count) is a level held one row per database, so a capture's figure
           is the sum across its rows, and the panel's aggregate must run over those per-capture sums. Summing within each
           (server, collection_time) first keeps avg and max from ever adding captures together. The group columns are the ones the
           outer server scope and window filter on, so both push into this subquery. A capture whose every row is NULL (a row written
           before the column existed) sums to NULL and stays out of the aggregate. */
        if (sumPerCaptureColumn is not null)
        {
            return $"(SELECT server_id, server_name, {timeColumn}, SUM({sumPerCaptureColumn}) AS {sumPerCaptureColumn} "
                + $"FROM {PgSchemaGenerator.CollectSchema}.{sourceTable} "
                + $"WHERE {timeColumn} >= {startParam} AND {timeColumn} <= {endParam} "
                + $"GROUP BY server_id, server_name, {timeColumn})";
        }

        if (!string.Equals(sourceTable, QueryStoreTable, StringComparison.Ordinal))
        {
            /* #7676: memory_grant_stats keeps the small-query semaphore (id 1) beside the regular one (id 0), two rows per
               pool and collection. Compose aggregates rows, so over both, AVG(granted_memory_mb) would average the two
               semaphores and MAX(waiter_count) would take the larger where the pool's figure is the sum. A panel reads
               id 0 only, the grain it had before id 1 was collected. */
            if (string.Equals(sourceTable, "pg_statement_stats", StringComparison.Ordinal))
            {
                /* #12088: the statement measures (pg_stmt_exec_time_ms, pg_stmt_calls, pg_stmt_rows) leave out the wait sampler's own
                   sleep, idle time that pg_stat_statements books as execution time and that outweighs the application on most Aurora
                   targets. Every other service statement stays, as it does in get_pg_top_queries. The window and server scope push
                   into this subquery, so the anti-join runs over the window's rows only. */
                return $"(SELECT * FROM {PgSchemaGenerator.CollectSchema}.{sourceTable} "
                    + $"WHERE {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats(sourceTable)})";
            }

            return string.Equals(sourceTable, "memory_grant_stats", StringComparison.Ordinal)
                ? $"(SELECT * FROM {PgSchemaGenerator.CollectSchema}.{sourceTable} WHERE COALESCE(resource_semaphore_id, 0) = 0)"
                : $"{PgSchemaGenerator.CollectSchema}.{sourceTable}";
        }

        /* #4605: query_store_interval_wide (V145) already holds the latest snapshot per
           interval, every outcome — exactly what the raw ROW_NUMBER dedupe below computes — so an eligible
           run reads it directly instead of re-sorting every raw snapshot in the window. Eligibility
           (QueryStoreIntervalWide.UseTable, per server in scope; clause 6's legacy-row probe is not asked for, the table holds the same newest-snapshot-per-interval rows) is decided by the runner
           BEFORE compiling (ComposeRunContext.QueryStoreWideEligible), never here: the compiler stays pure
           and never opens a connection. The table has no server_name column, so the relation joins the
           registry (collect.servers, server_id PRIMARY KEY / server_name NOT NULL — 1:1) to restore it,
           the same column every downstream WHERE/GROUP BY/partition on this fact body reads.

           This route deliberately carries no first_execution_time floor (#4605). With a BRIN index on
           collection_time and random_page_cost 1.1, the floor made the planner read the window plus 26 h of rows
           through idx_query_store_interval_wide_first_exec instead of that index, about 4x slower. Fleet-wide
           windows of 12 h or more rely on that index and that setting; without them this read scans the table. */
        if (context.QueryStoreWideEligible)
        {
            /* #6115: the split. The servers the gate refused (splitRawParam, a bound int[] of server_id) read raw, deduped as the all-raw
               text dedupes, and every other server in scope reads the interval table, so each server is read from exactly one source and
               no row is counted twice. Null (every server passed) emits the all-wide text below, unchanged. */
            if (splitRawParam is not null)
            {
                var rawRelation = QueryStoreRawDedupe(timeColumn, startParam, endParam, dimensionFilters, serverScopeSql, restrictDedupe, splitRawParam);
                if (stamp is not null)
                {
                    return BuildStampRelation(stamp, wideStartParam ?? startParam, endParam, dimensionFilters, rawRelation, startParam, serverScopeSql);
                }

                /* One column list for both arms: every column any Query Store measure or dimension reads. A UNION ALL needs the same
                   columns in the same order, and the wide table and raw hold different sets (wide has no server_name, raw has the
                   dedupe's own qs_rn). The registry's name rides the wide arm, as it does in the all-wide text. */
                var wideColumns = string.Join(", ", s_splitColumns.Select(c => c == "server_name" ? "s.server_name" : "w." + c));
                var rawColumns = string.Join(", ", s_splitColumns);
                return $"(SELECT {wideColumns} FROM {PgSchemaGenerator.CollectSchema}.query_store_interval_wide AS w "
                    + $"JOIN {PgSchemaGenerator.CollectSchema}.servers AS s ON s.server_id = w.server_id "
                    + $"WHERE w.{timeColumn} >= {wideStartParam ?? startParam} AND w.{timeColumn} <= {endParam} AND w.server_id <> ALL({splitRawParam}) "
                    + $"UNION ALL SELECT {rawColumns} FROM {rawRelation} AS qs_raw_half)";
            }

            if (stamp is not null)
            {
                return BuildStampRelation(stamp, wideStartParam ?? startParam, endParam, dimensionFilters);
            }

            return $"(SELECT w.*, s.server_name FROM {PgSchemaGenerator.CollectSchema}.query_store_interval_wide AS w "
                + $"JOIN {PgSchemaGenerator.CollectSchema}.servers AS s ON s.server_id = w.server_id "
                + $"WHERE w.{timeColumn} >= {wideStartParam ?? startParam} AND w.{timeColumn} <= {endParam})";
        }

        /* #9151: a RankedTimeSeries panel reads the deduped rows from the shared CTE the caller built once (QueryStoreSharedDedupeCte). */
        return sharedQueryStoreRelation ?? QueryStoreRawDedupe(timeColumn, startParam, endParam, dimensionFilters, serverScopeSql, restrictDedupe, null);
    }

    /// <summary>
    /// The Query Store raw dedupe (one row per interval identity, the newest snapshot): the all-raw relation, and (#6115) the raw half
    /// of a split panel. With <paramref name="rawServersParam"/> it reads only those servers, by a <c>server_id = ANY(..)</c> predicate
    /// inside the window (and inside the partition restriction), so the index on (server_id, collection_time) bounds the read to the
    /// refused servers and its cost follows them alone. Null is the text every all-raw panel compiled before #6115, byte for byte.
    /// </summary>
    private static string QueryStoreRawDedupe(
        string timeColumn, string startParam, string endParam, IReadOnlyList<string>? dimensionFilters, string? serverScopeSql, bool restrictDedupe,
        string? rawServersParam) =>
        "(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY "
            + $"server_id, server_name, database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role "
            + $"ORDER BY {timeColumn} DESC, execution_count DESC) AS qs_rn "
            + $"FROM {PgSchemaGenerator.CollectSchema}.{QueryStoreTable} "
            + $"WHERE {timeColumn} >= {startParam} AND {timeColumn} <= {endParam}"
            + (rawServersParam is null ? string.Empty : $" AND server_id = ANY({rawServersParam})")
            + QueryStorePartitionRestriction(timeColumn, startParam, endParam, dimensionFilters, serverScopeSql, restrictDedupe, rawServersParam)
            + ") AS qs_ranked WHERE qs_rn = 1)";

    /// <summary>#6115: the columns both halves of a split Query Store panel select, in one order: every column a Query Store measure
    /// (its value, weighted-value, weight and delta columns) or dimension reads, plus the key and the time. Taken from the catalog, so a
    /// measure added later is covered without a second list.</summary>
    private static readonly string[] s_splitColumns = MeasureCatalog.Measures
        .Where(m => string.Equals(m.SourceTable, QueryStoreTable, StringComparison.Ordinal))
        .SelectMany(m => new[] { m.Column, m.WeightedValueColumn, m.WeightColumn, m.DeltaColumn })
        .Concat(MeasureCatalog.Dimensions
            .Where(d => string.Equals(d.SourceTable, QueryStoreTable, StringComparison.Ordinal) && !d.ViaModuleJoin)
            .Select(d => d.Column))
        .Concat(new[] { "server_id", "server_name", "collection_time" })
        .Where(c => c is not null)
        .Select(c => c!)
        .Distinct(StringComparer.Ordinal)
        .ToArray();

    /* #5738: the key a stored copy of one Default Trace event shares: the server, then the readers' 16 columns (the 15 fields of
       DarlingDefaultTraceReader.DefaultTraceEventRow plus event_sequence). A row stored before event_sequence existed has a NULL one
       and PARTITION BY groups NULLs together, so it keeps the column-only key, as the readers do. server_name rides with server_id
       as in the Query Store key, so a server_name scope filter pushes below the window function. A census test pins this list equal
       to the MCP reader's key. */
    internal static readonly string[] s_defaultTracePartitionKey =
    {
        "server_id", "server_name", "event_time", "event_name", "event_class", "spid", "database_name", "login_name", "host_name",
        "application_name", "object_name", "filename", "text_data", "error_number", "severity", "duration_us", "integer_data", "event_sequence",
    };

    /* The partition key the restriction joins on. The dedupe's PARTITION BY text above spells the same list as a literal (the tie-break
       source guard reads it there); a test pins the two equal. */
    internal static readonly string[] s_queryStorePartitionKey =
    {
        "server_id", "server_name", "database_name", "query_id", "plan_id", "runtime_stats_interval_id", "first_execution_time", "execution_type_desc", "replica_role",
    };

    /// <summary>
    /// The raw dedupe's input restriction when the panel carries dimension filters (#4605): only the partitions
    /// holding at least one in-window row that matches those filters are ranked. Every kept partition keeps ALL
    /// of its window rows, so <c>qs_rn = 1</c> picks the same survivor as the unrestricted dedupe, and the outer
    /// filter still decides which survivors count. A partition with no matching row cannot yield a matching
    /// survivor. Moving the predicate itself inside the dedupe would NOT be exact: a module renamed mid-window
    /// leaves one partition with rows under two names, and the filter would change which row survives.
    ///
    /// <para>The restriction is a hashable NULL-safe semi-join: <c>EXISTS</c> over a <c>DISTINCT</c> key subquery,
    /// joined on <c>coalesce(col, sentinel)</c> equality for every key column (the hash keys) plus an
    /// <c>IS NOT DISTINCT FROM</c> residual. <c>PARTITION BY</c> groups NULLs together and a plain <c>IN</c> does
    /// not match them, but <c>IS NOT DISTINCT FROM</c> alone cannot be hashed. <c>replica_role</c> is NULL on every
    /// standalone server, so on such a store the NULL-safe comparison covers every row and must stay hashable (a
    /// first shape, <c>IN … OR (null AND correlated EXISTS)</c>, timed out there). The residual keeps the result
    /// exact even when a real value equals a sentinel (<c>''</c>, <c>-1</c>, <c>-infinity</c>).</para>
    ///
    /// <para>Only filters on the fact's own columns reach here; a module-joined dimension is not a column of this
    /// table. The restriction is added only when at least one filter is on a NON-partition column
    /// (<c>module_name</c>, <c>query_hash</c>): a filter on <c>server_name</c> or <c>database_name</c> is a
    /// partition column and Postgres already pushes it through the window subquery, so restricting on it would add
    /// a second scan, a DISTINCT and a semi-join for no change in the ranked rows. With no such filter the text is
    /// empty and the dedupe is unchanged. When it is added, the inner WHERE still carries every pushable filter.</para>
    /// </summary>
    private static string QueryStorePartitionRestriction(
        string timeColumn, string startParam, string endParam, IReadOnlyList<string>? dimensionFilters, string? serverScopeSql, bool restrictDedupe,
        string? rawServersParam = null, string outerRef = QueryStoreTable)
    {
        if (!restrictDedupe || dimensionFilters is not { Count: > 0 })
        {
            return string.Empty;
        }

        var table = $"{PgSchemaGenerator.CollectSchema}.{QueryStoreTable}";
        var window = $"{FactAlias}.{timeColumn} >= {startParam} AND {FactAlias}.{timeColumn} <= {endParam}"
            + (serverScopeSql is null ? string.Empty : " AND " + serverScopeSql)
            + (rawServersParam is null ? string.Empty : $" AND {FactAlias}.server_id = ANY({rawServersParam})")
            + string.Concat(dimensionFilters.Select(c => " AND " + c));
        var keys = s_queryStorePartitionKey;
        string Sentinel(string c) => c switch
        {
            "server_id" => throw new InvalidOperationException("server_id is never NULL and is compared directly; it has no sentinel."),
            "query_id" or "plan_id" or "runtime_stats_interval_id" => "-1",
            "first_execution_time" => "'-infinity'::timestamp",
            _ => "''",
        };
        var hashKey = string.Concat(keys.Select(c => c == "server_id"
            ? $" AND k.server_id = {outerRef}.server_id"
            : $" AND coalesce(k.{c}, {Sentinel(c)}) = coalesce({outerRef}.{c}, {Sentinel(c)})"));
        var residual = string.Concat(keys.Where(c => c != "server_id").Select(c => $" AND k.{c} IS NOT DISTINCT FROM {outerRef}.{c}"));
        return $" AND EXISTS (SELECT 1 FROM (SELECT DISTINCT {string.Join(", ", keys.Select(c => FactAlias + "." + c))}"
            + $" FROM {table} AS {FactAlias} WHERE {window}) AS k WHERE true{hashKey}{residual})";
    }

    /// <summary>The columns the shared Query Store dedupe CTE carries (#9151): every column a Query Store measure or dimension reads
    /// (<see cref="s_splitColumns"/>), the dedupe's own key, and the tie-break column. Not <c>SELECT *</c>: the text and plan columns
    /// of a wide row would ride through the sort and the materialization for nothing.</summary>
    private static readonly string[] s_sharedDedupeColumns = s_splitColumns
        .Concat(s_queryStorePartitionKey)
        .Concat(new[] { "execution_count" })
        .Distinct(StringComparer.Ordinal)
        .ToArray();

    /// <summary>
    /// The shared dedupe CTE of an all-raw Query Store RankedTimeSeries panel (#9151). The rank CTE and the series query each read the
    /// deduped rows, and each used to build them (the window ranked twice, plus the partition restriction's scan twice: four heap passes
    /// of the window). This is the same dedupe, built once as a MATERIALIZED CTE of the columns the panel reads, which both read. Same
    /// window, same key, same ORDER BY, same partition restriction as <see cref="QueryStoreRawDedupe"/>.
    ///
    /// <para>The outer query's server scope and the filters on a partition column (server, database) are repeated inside, because
    /// Postgres pushed them through the old subquery's window function and cannot push them into a MATERIALIZED CTE. That is exact: every
    /// row of a partition has one value of its partition columns, so keeping or dropping a partition before the ranking picks the same
    /// survivors. A filter on a non-partition column (module_name, query_hash) stays outside, and the restriction decides which partitions
    /// are ranked, exactly as before. The outer query repeats the scope and every filter, as it always did.</para>
    ///
    /// <para>The table is aliased <c>f</c> here (as the restriction's own scan is) so the scope and filter text, which is spelled
    /// <c>f.column</c>, applies unchanged; the restriction's inner <c>f</c> hides it inside its derived table, and the correlation
    /// to this scan is its <c>outerRef</c>.</para>
    /// </summary>
    private static string QueryStoreSharedDedupeCte(
        string timeColumn, string startParam, string endParam, IReadOnlyList<string> dimensionFilters, IReadOnlyList<string> partitionFilters,
        string? serverScopeSql, bool restrictDedupe)
    {
        var f = FactAlias.ToString();
        return $"{QueryStoreSharedCte} AS MATERIALIZED (\n"
            + $"    SELECT {string.Join(", ", s_sharedDedupeColumns)} FROM (SELECT {string.Join(", ", s_sharedDedupeColumns.Select(c => f + "." + c))}, "
            + $"ROW_NUMBER() OVER (PARTITION BY {string.Join(", ", s_queryStorePartitionKey.Select(c => f + "." + c))} "
            + $"ORDER BY {f}.{timeColumn} DESC, {f}.execution_count DESC) AS qs_rn\n"
            + $"        FROM {PgSchemaGenerator.CollectSchema}.{QueryStoreTable} AS {f}\n"
            + $"        WHERE {f}.{timeColumn} >= {startParam} AND {f}.{timeColumn} <= {endParam}"
            + (serverScopeSql is null ? string.Empty : " AND " + serverScopeSql)
            + string.Concat(partitionFilters.Select(c => " AND " + c))
            + QueryStorePartitionRestriction(timeColumn, startParam, endParam, dimensionFilters, serverScopeSql, restrictDedupe, null, f)
            + ") AS qs_ranked WHERE qs_rn = 1\n)\n";
    }

    private const string QueryStoreSharedCte = "qs_dedup";

    /// <summary>The raw sources whose only usable index is (server_id, collection_time): they have no index on collection_time alone
    /// (#9151). A fleet read of a short window on them, with no server predicate, makes the planner read the whole day's chunk and
    /// throw most of it away (measured: 128 thousand blocks for a 4 hour window, because the plan never picks the index's skip scan).</summary>
    private static readonly HashSet<string> s_noTimeOnlyIndexSources = new(StringComparer.Ordinal) { "procedure_stats", "query_stats" };

    /// <summary>
    /// Every server_id the raw table holds a row for inside the panel's window, read with one index probe per server (a loose index scan
    /// over (server_id, collection_time)). An unscoped panel adds <c>server_id = ANY(this)</c> so the planner has a server list to drive
    /// the (server_id, collection_time) index with and reads only the window, as a scoped panel always did. Both arms of the walk carry the
    /// window, so TimescaleDB leaves only the chunks the window touches: unbounded, the walk probed every chunk of the table, which a cold
    /// store with many chunks paid for on every panel run (#9151). A server with no row in the window adds nothing to the panel, and
    /// the panel's own predicate follows the list, so the answer is the same; a server missing from the registry (a removed server's
    /// history, #5525) is still in the list when it has rows in the window. server_id is NOT NULL. The bounds are the panel's exact
    /// bounds (<paramref name="startParam"/> inclusive, <paramref name="endParam"/> inclusive, as the WHERE below it).
    /// The table and column names are compile-time catalog constants, never caller strings.
    /// </summary>
    private static string DistinctServerIdsSql(string sourceTable, string timeColumn, string startParam, string endParam, string? unprefixedScope = null)
    {
        var table = $"{PgSchemaGenerator.CollectSchema}.{sourceTable}";
        var window = $"{timeColumn} >= {startParam} AND {timeColumn} <= {endParam}" + (unprefixedScope is null ? "" : $" AND {unprefixedScope}");
        return $"ARRAY(WITH RECURSIVE ids(id) AS (SELECT min(server_id) FROM {table} WHERE {window} UNION ALL SELECT (SELECT min(server_id) FROM {table} WHERE server_id > ids.id AND {window}) FROM ids WHERE ids.id IS NOT NULL) SELECT id FROM ids WHERE id IS NOT NULL)";
    }

    private const string ProcedureStatsTable = "procedure_stats";

    /// <summary>#11583: the filters the procedure name catalog can answer: <c>object_name</c> on <c>procedure_stats</c>, equal to a value list
    /// or like a pattern. A panel with none of them compiles dev's relation.</summary>
    private static bool IsCatalogFilter(ComposeFilter filter) =>
        !filter.Dimension.ViaModuleJoin
        && string.Equals(filter.Dimension.SourceTable, ProcedureStatsTable, StringComparison.Ordinal)
        && string.Equals(filter.Dimension.Column, "object_name", StringComparison.Ordinal)
        && filter.Op is ComposeFilterOp.Eq or ComposeFilterOp.Like;

    /// <summary>#11583: true when the panel reads <c>procedure_stats</c> with an <c>object_name</c> filter the catalog answers. The runner asks
    /// the store for its readiness only for such a panel.</summary>
    internal static bool UsesProcedureNameCatalog(PanelPlan plan) =>
        string.Equals(plan.Measure.SourceTable, ProcedureStatsTable, StringComparison.Ordinal) && plan.Filters.Any(IsCatalogFilter);

    /// <summary>
    /// #11583: the fact relation of a raw-route <c>procedure_stats</c> panel with an <c>object_name</c> filter, on a store with the procedure
    /// name catalog. A UNION ALL of three arms that partition the rows of the window by server, so the rows are dev's rows:
    /// <list type="bullet">
    /// <item>(a) a server whose coverage holds from the window start (<c>covered_from &lt;= start</c>), collection times from the start through
    /// the lesser of the end and <c>covered_through</c>: the server's catalog keys whose name matches the filter and whose <c>[first_seen, last_seen + 1 hour]</c>
    /// reaches the window are folded into two arrays (their databases and their full names), and the server's rows are read in ONE LATERAL probe on
    /// <see cref="ProcedureStatsNameIndex"/> (<c>server_id = cv.server_id AND database_name = ANY(dbs) AND full name = ANY(names)</c>, with OFFSET 0 so the
    /// planner keeps a nested loop of probes and never flattens the probe into a join it may hash). One probe per server and not one per key (#11583
    /// round 2): a compressed chunk has no name index and is segmented by server_id alone, so each probe decompresses every batch of its server, and a probe
    /// per key did that once per key. A server with no matching key has no group, so it reads nothing. Every row of a covered server has its key in the
    /// catalog, so no matching row is missed. The database x name cross product can name a pair that is no key: a row read through it still carries the
    /// panel's object_name filters (the fact clauses below), is a row of the server in the window, and so is a row dev returns, and each row is read once.</item>
    /// <item>(b) the same servers, collection times after <c>covered_through</c> up to the end: the plain predicate, a short tail on
    /// (server_id, collection_time).</item>
    /// <item>(c) every other server id with a row in the window, a server the registry no longer lists included: the plain predicate, on the
    /// walk's server list less the covered servers, so an index probe is never spent on a covered server's rows. A one-time gate skips the arm when that list is empty.</item>
    /// </list>
    /// A row is in exactly one arm: arm (c) takes the servers arms (a) and (b) do not (<c>covered_from &gt; start</c> or no coverage row), and
    /// the two coverage arms split the window at <c>covered_through</c>. Every arm re-applies the object_name filters and the server scope, and
    /// the statement's own predicates follow the relation unchanged, so a catalog that over-names a key adds no row. Two keys that spell one qualified
    /// name fold into one name in the array, so their rows are read once.
    /// </summary>
    internal static string ProcedureNameCatalogRelation(
        string startParam, string endParam, string timeColumn, string? factScope, string? unprefixedScope, string? coverageScope,
        IReadOnlyList<string> factClauses, IReadOnlyList<string> keyClauses)
    {
        var schema = PgSchemaGenerator.CollectSchema;
        var table = $"{schema}.{ProcedureStatsTable}";
        var coverage = $"{schema}.procedure_name_catalog_coverage";
        var catalog = $"{schema}.procedure_name_catalog";
        string FullName(string alias) => DurationTrendRouting.ProcedureFullNameSql
            .Replace("schema_name", alias + ".schema_name", StringComparison.Ordinal)
            .Replace("object_name", alias + ".object_name", StringComparison.Ordinal);
        var factWhere = (factScope is null ? "" : $"\n          AND {factScope}")
            + string.Concat(factClauses.Select(c => $"\n          AND {c}"));
        var covered = $"ARRAY(SELECT cov.server_id FROM {coverage} AS cov WHERE cov.covered_from <= {startParam})";
        var walk = DistinctServerIdsSql(ProcedureStatsTable, timeColumn, startParam, endParam, unprefixedScope);

        var keyWhere = string.Concat(keyClauses.Select(c => $"\n          AND {c}"));
        var tail = coverageScope is null ? "" : $"\n      AND {coverageScope}";
        /* Arm (c)'s server list, spelled twice: once as the filter and once as the gate that skips the arm when the list is empty. Each copy is an
           uncorrelated InitPlan the planner runs once. */
        var uncovered = $"ARRAY(SELECT w.id FROM unnest({walk}) AS w(id) WHERE w.id <> ALL({covered}))";
        return "(\n"
            /* (a) covered servers, the covered part of the window: one probe per server, over the server's matching keys. The GROUP BY gives a
               server with no matching key no row, so no probe runs for it. */
            + $"    SELECT f.* FROM {coverage} AS cv\n"
            + "    CROSS JOIN LATERAL (\n"
            + $"        SELECT array_agg(DISTINCT k.database_name) AS dbs, array_agg(DISTINCT {FullName("k")}) AS names FROM {catalog} AS k\n"
            + "        WHERE k.server_id = cv.server_id\n"
            + $"          AND k.last_seen >= {startParam} - interval '1 hour' AND k.first_seen <= {endParam}{keyWhere}\n"
            + "        GROUP BY k.server_id\n"
            + "    ) AS ks\n"
            + "    CROSS JOIN LATERAL (\n"
            + $"        SELECT f.* FROM {table} AS f\n"
            + "        WHERE f.server_id = cv.server_id AND f.database_name = ANY(ks.dbs)\n"
            + $"          AND {FullName("f")} = ANY(ks.names)\n"
            /* The plain `<= end` beside the LEAST is implied by it and changes no row (#11583). A bound that holds a lateral column
               (cv.covered_through) is not a constant, so TimescaleDB's compressed scan cannot turn it into a batch filter on _ts_meta, and on
               the chunk that holds the window it decompresses every batch of the server after the window start, for each server loop. The plain
               parameter bound gives the batch filter a constant upper edge. A compressed 4-hour window measured 363 of 369 ms in this arm,
               35 server loops of about 10 ms with 158,982 rows removed per loop, and 29.6 ms with the plain bound (0.68 ms a loop, 12,696 rows removed). */
            + $"          AND f.{timeColumn} >= {startParam} AND f.{timeColumn} <= {endParam} AND f.{timeColumn} <= LEAST({endParam}, cv.covered_through){factWhere}\n"
            + "        OFFSET 0\n"
            + "    ) AS f\n"
            + $"    WHERE cv.covered_from <= {startParam} AND cv.covered_through >= {startParam}{tail}\n"
            + "    UNION ALL\n"
            /* (b) the same servers, after covered_through: a short tail on (server_id, collection_time) */
            + $"    SELECT f.* FROM {coverage} AS cv\n"
            + "    CROSS JOIN LATERAL (\n"
            + $"        SELECT f.* FROM {table} AS f\n"
            + "        WHERE f.server_id = cv.server_id\n"
            /* The plain `>= start` beside the GREATEST is implied by it and changes no row (#11583): the same constant-edge reason as arm (a),
               here for the lower edge, since the GREATEST holds a lateral column too. */
            + $"          AND f.{timeColumn} >= {startParam} AND f.{timeColumn} >= GREATEST(cv.covered_through + interval '1 microsecond', {startParam}) AND f.{timeColumn} <= {endParam}{factWhere}\n"
            + "        OFFSET 0\n"
            + "    ) AS f\n"
            + $"    WHERE cv.covered_from <= {startParam}{tail}\n"
            + "    UNION ALL\n"
            /* (c) every other server with a row in the window: dev's predicate on the servers the two arms above do not read. The read is a subquery
               under OFFSET 0 and the cardinality gate sits outside it: the gate holds no column, so the planner makes it a one-time filter on the
               subquery's scan, ABOVE the subquery's own Gather. A gate inside the same query level lands below that Gather, which still starts its
               workers (#11583 round 2). */
            + $"    SELECT f.* FROM (\n"
            + $"        SELECT f.* FROM {table} AS f\n"
            + $"        WHERE f.{timeColumn} >= {startParam} AND f.{timeColumn} <= {endParam}\n"
            + $"          AND f.server_id = ANY({uncovered}){factWhere}\n"
            + "        OFFSET 0\n"
            + "    ) AS f\n"
            + $"    WHERE cardinality({uncovered}) > 0\n"
            + ")";
    }

    /// <summary>True when two normalized server scopes are the same set under ordinal comparison (the case rule of
    /// SQL <c>= ANY</c>); both null is the fleet matching the fleet.</summary>
    private static bool SameServerScope(IReadOnlyList<string>? proved, IReadOnlyList<string>? run)
    {
        if (proved is null || run is null)
        {
            return proved is null && run is null;
        }

        return new HashSet<string>(proved, StringComparer.Ordinal).SetEquals(run);
    }

    /// <summary>
    /// Compiles <paramref name="plan"/> against <paramref name="context"/>. Returns the parameterized SQL,
    /// or a caller-facing error for the one runtime-only check (the window×resolution bucket ceiling).
    /// </summary>
    public static (ComposeCompiled? Compiled, string? Error) Compile(PanelPlan plan, ComposeRunContext context) =>
        CompileCore(plan, context, singleScanRankedTimeSeries: true);

    /// <summary>
    /// <see cref="Compile"/> with the #5582 single-scan RankedTimeSeries shape switchable. <c>false</c> compiles exactly the
    /// text every route emitted before that change (the rank CTE and the outer query each scan the fact rows). It is the
    /// live exactness oracle in <c>ComposeQueryStoreRankedSingleScanLiveTests</c> and the plan test's two-scan baseline;
    /// no product path passes <c>false</c>. <paramref name="sharedQueryStoreDedupe"/> is the same kind of switch for #9151: <c>false</c>
    /// compiles the all-raw Query Store RankedTimeSeries statement that builds the deduped rows twice, the live oracle's baseline.
    /// <paramref name="moduleJoinPreAggregate"/> is the switch for #9960: <c>false</c> compiles the module-join statement that joins
    /// every fact row to the module rows before it aggregates, the live oracle's baseline in <c>ComposeModulePreAggregateLiveTests</c>.
    /// </summary>
    internal static (ComposeCompiled? Compiled, string? Error) CompileCore(
        PanelPlan plan, ComposeRunContext context, bool singleScanRankedTimeSeries, Func<string, string?>? stampColumns = null,
        bool sharedQueryStoreDedupe = true, bool moduleJoinPreAggregate = true)
    {
        if (plan is null)
        {
            throw new ArgumentNullException(nameof(plan));
        }

        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        /* Source routing: read a CAGG rollup instead of raw when the window's oldest point is past the raw
           horizon (ComposeSourceRouter). Age is measured from NowUtc, NOT EndUtc (#1606): an absolute zoomed
           window can end well in the past, and retention drops by actual wall-clock now — a purely historical
           window must reach the tier that still retains it. Fall back to raw when a value expression can't be
           remapped to the CAGG columns (CanRemap; the overlay AND-gate below). */
        var route = ResolveFactRoute(plan, context.NowUtc, context.StartUtc, context.Rollups, context.Coverage);

        /* A count-guard verdict that equals the router's candidate for this run swaps a raw route to the
           hourly-raw-edges route. IsCagg stays false, so everything but the FROM item stays on its raw path. */
        if (context.HourlyEdges is { } verdict
            && route.Tier == ComposeSourceTier.Raw
            && ComposeSourceRouter.HourlyRawEdgesCandidate(plan, context.NowUtc, context.StartUtc, context.EndUtc, context.Rollups, context.Coverage, ComposeSourceRouter.IsFleetScope(context.Servers), out _) is { } candidate
            && string.Equals(verdict.SourceTable, candidate.SourceTable, StringComparison.Ordinal)
            && verdict.HourStartUtc == candidate.HourStartUtc
            && verdict.HourEndUtc == candidate.HourEndUtc
            && SameServerScope(ComposeSourceRouter.NormalizeServerScope(verdict.Servers), ComposeSourceRouter.NormalizeServerScope(context.Servers))
            && string.Equals(verdict.RollupView ?? IntervalRollupCountGuard.IntervalViewFor(verdict.SourceTable), candidate.SuccessorView, StringComparison.Ordinal))
        {
            route = new ComposeRoute(ComposeSourceTier.HourlyRawEdges, candidate.SuccessorView, null, null, candidate.HourStartUtc, candidate.HourEndUtc);
        }

        /* Auto resolves to a concrete grain from the window and the run's scope before anything downstream (ceiling + date_trunc):
           a fleet read of 12 hours or more on a source the hourly rollup serves is hour (#9883, ComposeSourceRouter.ResolvePanelBucket),
           and the candidate above resolves the same way. A non-Auto bucket passes through unchanged, so a panel with an explicit
           bucket compiles byte-for-byte the same. */
        var effectiveBucket = plan.TimeBucket;
        var windowBuckets = 0d;
        if (plan.Mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries)
        {
            var windowSeconds = (context.EndUtc - context.StartUtc).TotalSeconds;
            effectiveBucket = ComposeSourceRouter.ResolvePanelBucket(plan, windowSeconds, ComposeSourceRouter.IsFleetScope(context.Servers));
            /* A CAGG can't render finer than its own bucket — clamp the display grain up to the tier's grain
               (hourly -> at least hour, daily -> at least day) so date_trunc re-aggregates, never under-reads. */
            if (route.IsCagg)
            {
                effectiveBucket = CoarserBucket(
                    effectiveBucket, route.Tier == ComposeSourceTier.Daily ? ComposeTimeBucket.Day : ComposeTimeBucket.Hour);
            }
            var bucketSeconds = MeasureCatalog.BucketSeconds(effectiveBucket);
            if (bucketSeconds > 0)
            {
                var buckets = Math.Ceiling(windowSeconds / bucketSeconds);
                windowBuckets = buckets;
                if (buckets > ComposeLimits.MaxBuckets)
                {
                    return (null,
                        $"the window and '{MeasureCatalog.WireName(effectiveBucket)}' bucket would produce {buckets:0} points " +
                        $"(max {ComposeLimits.MaxBuckets}); choose a coarser bucket or a shorter window.");
                }
            }
        }

        var p = new ParamList();
        /* $1 start, $2 end — the naive-UTC window prelude. The server scope is OPTIONAL/multi: null/empty
           $server => the whole fleet (no predicate); one/many servers => a bound name list resolved to server_id in the SQL (ServerScope, #5525), never
           interpolated (the compile-run endpoint resolves the $server variable to this). */
        var startParam = p.AddTimestamp(context.StartUtc);
        var endParam = p.AddTimestamp(context.EndUtc);
        var hasServerScope = context.Servers is { Count: > 0 } || context.AuthorizedServerIds is not null;
        var namesScoped = context.Servers is { Count: > 0 };
        /* The scoped names bind here when every scope cites them (the default spelling, a sub-select on the registry). A run that scopes
           by resolved ids (#10279) cites its names in one place only, the map-first module CTE's read of collect.module_map, so it binds
           them there (ScopedNamesParam binds once, on first use) and a statement with no such CTE binds no names at all. */
        string? boundNames = null;
        string? ScopedNamesParam() => boundNames ??= namesScoped ? p.AddTextArray(context.Servers!) : null;
        var serverScopeParam = context.ScopeByResolvedIds ? null : ScopedNamesParam();
        var authorizedParam = context.AuthorizedServerIds is not null ? p.AddIntArray(context.AuthorizedServerIds) : null;
        var unregisteredParam = hasServerScope && context.UnregisteredServers is { Count: > 0 } ? p.AddTextArray(context.UnregisteredServers) : null;
        /* #10279: the registry ids of the scoped names, one int[] parameter the runner binds on the statement's own connection before it
           runs (ComposePanelRunner.BindServerIdsAsync). Every scope below then reads `server_id = ANY($n)`, so the planner plans the fact scan
           with the ids in hand. Bound only for a run that names servers and whose runner resolves them. */
        var serverIdsParam = namesScoped && context.ScopeByResolvedIds ? p.AddServerIds() : null;
        string FactScope() => ServerScope($"{FactAlias}.", serverScopeParam, unregisteredParam, authorizedParam, serverIdsParam);

        /* The hourly-raw-edges route binds its two edge instants here and no other route binds anything, so every
           other compile keeps its parameters. wideStartParam below is Query Store only and the hybrid route never
           serves Query Store, so the two binds never co-occur. */
        string? edgeStartParam = null, edgeEndParam = null;
        if (route.Tier == ComposeSourceTier.HourlyRawEdges)
        {
            edgeStartParam = p.AddTimestamp(route.EdgeStartUtc!.Value);
            edgeEndParam = p.AddTimestamp(route.EdgeEndUtc!.Value);
        }

        /* #11932: a fleet read of query_stats reads most of the rollup's chunk for its middle, and a panel that names no hash filter has no use for
           the rollup's hash-led covering indexes. It reads the middle by time (see HourlyRawEdgesRelation). A panel scoped to servers, or filtered to a
           query hash, keeps the index it can use. procedure_stats has no hash-led covering index, so its middle needs nothing. */
        var readMiddleByTime = route.Tier == ComposeSourceTier.HourlyRawEdges
            && !hasServerScope
            && ComposeHybridColumns.HasHashCoveringIndex(plan.Measure.SourceTable)
            && !plan.Filters.Any(f => string.Equals(f.Dimension.Column, "query_hash", StringComparison.Ordinal)
                || string.Equals(f.Dimension.FallbackColumn, "query_hash", StringComparison.Ordinal));

        /* The overlay floor of the #5811 module CTE (ruling C), on every raw route that joins modules (raw and hourly-raw-edges): the later
           of the window start and the map's watermark less the refresh slack. Bound only when that is later than the start, so a compile
           with no watermark (or a stale one, older than the window) binds nothing new and compiles the window ranking (see the module
           CTE below). A watermark later than the run's now (written ahead of the clock by an older build) counts as no watermark. */
        string? moduleOverlayFloorParam = null;
        if (!route.IsCagg && plan.UsesModuleJoin && !context.ModuleMapMissing && context.AuthorizedServerIds is null
            && context.ModuleMapThrough is DateTime moduleMapThrough && moduleMapThrough <= context.NowUtc
            && moduleMapThrough - DarlingModuleMap.WatermarkSlack > context.StartUtc)
        {
            moduleOverlayFloorParam = p.AddTimestamp(moduleMapThrough - DarlingModuleMap.WatermarkSlack);
        }

        /* #4689: below raw's floor the interval table is exact only from the runner's common start
           (ComposeRunContext.QueryStoreWideStart, the latest per-server read start), so an eligible Query Store
           read binds the later of that and the window start, in the same collection_time column the window
           uses. Bound once, so the rank CTE and the outer query share it. */
        var wideStartParam = context.QueryStoreWideEligible
            && context.QueryStoreWideStart is DateTime wideStart && wideStart > context.StartUtc
            && string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal)
                ? p.AddTimestamp(wideStart)
                : null;

        /* #5582 part 3: the stamp route. Decided here, before any later parameter is bound, so $stampThrough sits right after the
           wide start in every mode; null (the default) compiles the wide-table text above byte for byte. */
        var stampPlan = TryPlanStamp(plan, route, context, stampColumns ?? StampColumnFor);
        var stampThroughParam = stampPlan is null ? null : p.AddTimestamp(context.QueryStoreStampThrough!.Value);

        /* #6115: the servers the gate refused, bound once (after every earlier parameter, so an all-pass compile binds nothing new). */
        var splitRawParam = context.QueryStoreWideEligible
            && context.QueryStoreRawServerIds is { Count: > 0 } splitRawServers
            && string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal)
                ? p.AddIntArray(splitRawServers)
                : null;

        /* Filter predicates are built — and their values BOUND — once, in filter order, so the parameter
           order is identical for every mode (window, scope, filters, then topN). RankedTimeSeries (#2734)
           reuses the same clause TEXT in both its rank CTE and its series query, which reuses the same $n
           placeholders rather than double-binding each value. */
        var filterClauses = new List<string>(plan.Filters.Count);
        var pushableFilterClauses = new List<string>();
        var partitionFilterClauses = new List<string>();
        var factFilterClauses = new List<string>();
        var moduleFilterClauses = new List<string>();
        var restrictDedupe = false;
        /* #11583: the object_name eq and like clauses the procedure name catalog answers, spelled on the fact row and on the catalog key. The key
           spelling is the same clause with its column swapped, so both read the one bound parameter. */
        var catalogFactClauses = new List<string>();
        var catalogKeyClauses = new List<string>();
        foreach (var filter in plan.Filters)
        {
            var clause = BuildFilterClause(filter, context, p);
            filterClauses.Add(clause);
            if (IsCatalogFilter(filter))
            {
                catalogFactClauses.Add(clause);
                catalogKeyClauses.Add(clause.Replace(ColumnRef(filter.Dimension), "k.object_name", StringComparison.Ordinal));
            }

            (filter.Dimension.ViaModuleJoin ? moduleFilterClauses : factFilterClauses).Add(clause);
            if (!filter.Dimension.ViaModuleJoin
                && string.Equals(filter.Dimension.SourceTable, QueryStoreTable, StringComparison.Ordinal))
            {
                pushableFilterClauses.Add(clause);
                var onPartitionColumn = s_queryStorePartitionKey.Contains(filter.Dimension.Column, StringComparer.Ordinal);
                restrictDedupe |= !onPartitionColumn;
                if (onPartitionColumn)
                {
                    partitionFilterClauses.Add(clause);
                }
            }
        }

        var timeColumn = route.IsCagg ? ComposeRoute.CaggTimeColumn : s_timeColumnByTable[plan.Measure.SourceTable];
        var sql = new StringBuilder();

        /* #11583: the catalog relation replaces the raw procedure_stats table when the store has the catalog and the panel filters object_name.
           Its arms carry their own server lists, so the statement drops the outer server list the walk would add. */
        var catalogRoute = context.ProcedureNameCatalogReady
            && !route.IsCagg
            && route.Tier == ComposeSourceTier.Raw
            && !plan.UsesModuleJoin
            && string.Equals(plan.Measure.SourceTable, ProcedureStatsTable, StringComparison.Ordinal)
            && catalogFactClauses.Count > 0;

        /* #5582: the single-scan RankedTimeSeries shape. The rank and the series used to each scan the fact rows (a
           one-day, 43-server read of the Query Store wide table is 8.5 million rows, so a RankedTimeSeries panel read
           them twice and timed out). Here the fact body runs ONCE, into a CTE of one row per (bucket, group) that holds
           the partial sums, counts and extremes the panel's aggregate needs; the rank is a re-aggregation of that CTE over
           the groups alone, and the series a re-aggregation over (bucket, group). Only the Query Store wide route takes
           it: every other route, and an aggregate that does not decompose (percentile_cont), compiles today's text. */
        PartialColumns? partials = null;
        string? partialValue = null;
        if (singleScanRankedTimeSeries && plan.Mode == PanelMode.RankedTimeSeries && CanSingleScan(plan, route, context, windowBuckets))
        {
            partials = stampPlan is null ? new PartialColumns() : new PartialColumns(stampColumns ?? StampColumnFor, direct: false);
            partialValue = TryBuildPartialValueExpr(plan.Measure, plan.Aggregate, plan.Unit, partials);
        }

        var singleScan = partialValue is not null;

        /* #9151: an all-raw Query Store RankedTimeSeries panel (the wide route has its own single scan above) builds the deduped rows once,
           into the qs_dedup CTE below, and the rank CTE and the series query both read it. Every other statement is unchanged. */
        var sharedQsDedupe = sharedQueryStoreDedupe
            && !singleScan
            && plan.Mode == PanelMode.RankedTimeSeries
            && !route.IsCagg
            && route.Tier == ComposeSourceTier.Raw
            && !context.QueryStoreWideEligible
            && !plan.UsesModuleJoin
            && string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal);

        /* The stamp relation's inputs: its partial columns, $stampThrough, and the server scope the three arms share, spelled on the
           fact row (`f.`, the rollup rows and the wide rows both carry server_id) and, for the stale arm's ledger probe, on the ledger
           row (`b.`). A server predicate on the registry row (`s.`) lets the planner start from the registry and walk the stamp index once
           per ledger hour (#11777). The unregistered names take no part here: every arm joins the registry, so a name with no registry row
           matches nothing there. The outer fact predicate keeps them for the raw arm, which reads stored names. */
        var stampRelation = stampPlan is null
            ? null
            : new StampRelation(stampPlan.Partials, stampThroughParam!,
                AndScope(hasServerScope ? ServerScope("f.", serverScopeParam, null, authorizedParam, serverIdsParam) : null, splitRawParam is null ? null : $"f.server_id <> ALL({splitRawParam})"),
                AndScope(hasServerScope ? ServerScope("b.", serverScopeParam, null, authorizedParam, serverIdsParam) : null, splitRawParam is null ? null : $"b.server_id <> ALL({splitRawParam})"),
                ReadsFleetRollup(plan, context, hasServerScope, splitRawParam is not null));

        /* #9960: the module pre-aggregate, on every raw route that joins modules (raw and hourly-raw-edges, with either module CTE).
           m holds each (server_name, sql_handle) once, so every fact row of one pair joins the same module row (or none). The fact
           rows are therefore aggregated first, to one row per (server_name, sql_handle, the other fact columns the statement names,
           and the bucket of a series), holding the partials of the panel's aggregate (a handle with no row in m folds into one
           NULL-handle row per remaining key, see AppendPreAggregatedFactBody); the join runs over those rows and the outer
           aggregate combines the partials (TryBuildPartialValueExpr). On a field-size fleet the fact rows outnumber the module rows
           by far, and joining them row by row sorts every fact row by the join key. An aggregate that does not decompose
           (percentile_cont, the weighted and gauge ratios) compiles the join over the fact rows. The overlay shares the fact rows,
           so both values decompose or neither is rewritten. Binds no parameter. */
        PartialColumns? modulePartials = null;
        string? modulePrimaryValue = null;
        string? moduleOverlayValue = null;
        if (moduleJoinPreAggregate && plan.UsesModuleJoin && !route.IsCagg && !singleScan && stampPlan is null)
        {
            var candidatePartials = new PartialColumns(FactAlias);
            var primary = TryBuildPartialValueExprOver(plan.Measure, plan.Aggregate, plan.Unit, candidatePartials, beforeModuleJoin: true);
            var second = plan.Overlay is ComposeOverlay moduleOverlay
                ? TryBuildPartialValueExprOver(moduleOverlay.Measure, moduleOverlay.Aggregate, moduleOverlay.Unit, candidatePartials, beforeModuleJoin: true)
                : null;
            if (primary is not null && (plan.Overlay is null || second is not null))
            {
                modulePartials = candidatePartials;
                modulePrimaryValue = primary;
                moduleOverlayValue = second;
            }
        }

        /* The fact columns the pre-aggregated rows keep for the statement outside the join: the join key, each group's fact column
           (a module dimension's fallback column, when it has one), and the fallback column of a module filter. A filter on a fact
           column runs inside the pre-aggregate and needs no column outside. */
        var moduleKeyColumns = new List<string> { "server_name", "sql_handle" };
        var handleReadOutsideJoin = false;
        var adHocFold = false;
        if (modulePartials is not null)
        {
            void Keep(string? column)
            {
                handleReadOutsideJoin |= string.Equals(column, "sql_handle", StringComparison.Ordinal);
                if (column is not null && !moduleKeyColumns.Contains(column, StringComparer.Ordinal))
                {
                    moduleKeyColumns.Add(column);
                }
            }

            foreach (var dim in plan.GroupBy)
            {
                Keep(dim.ViaModuleJoin ? dim.FallbackColumn : dim.Column);
            }

            foreach (var filter in plan.Filters)
            {
                if (filter.Dimension.ViaModuleJoin)
                {
                    Keep(filter.Dimension.FallbackColumn);
                }
            }
        }

        /* In stamp mode every value is the combine form over the relation's partial columns (single scan: over rank_base's);
           a pre-aggregated module join combines its own partials. */
        string PrimaryValue() => modulePrimaryValue is not null
            ? modulePrimaryValue
            : singleScan
            ? partialValue!
            : stampPlan is not null ? stampPlan.PrimaryValue : BuildValueExpr(plan.Measure, plan.Aggregate, plan.Unit, route);

        /* The fact FROM + (optional) module join + WHERE window/scope/filters — one emitter because the
           RankedTimeSeries rank CTE and the outer query must aggregate the SAME fact rows; two hand-kept
           copies would drift into ranking one population and charting another (#2734). Since #5582 a
           single-scan RankedTimeSeries calls it once, into the base CTE, and the rank and the series both read that
           CTE: they still aggregate the same fact rows, by construction. `indent` nests the text
           inside the CTE without changing the outer query's byte-for-byte shape. */
        var factBodyHasWhere = true;
        void AppendFactBody(string indent, bool bucketed = false)
        {
            if (modulePartials is not null)
            {
                AppendPreAggregatedFactBody(indent, bucketed);
                return;
            }

            factBodyHasWhere = true;
            sql.Append(indent).Append("FROM ").Append(catalogRoute
                ? ProcedureNameCatalogRelation(startParam, endParam, timeColumn, hasServerScope ? FactScope() : null,
                    hasServerScope ? ServerScope("", serverScopeParam, unregisteredParam, authorizedParam, serverIdsParam) : null,
                    hasServerScope && unregisteredParam is null ? ServerScope("cv.", serverScopeParam, null, authorizedParam, serverIdsParam) : null,
                    catalogFactClauses, catalogKeyClauses)
                : BuildFactRelation(plan.Measure.SourceTable, route, timeColumn, startParam, endParam, context, wideStartParam, pushableFilterClauses, hasServerScope ? FactScope() : null, restrictDedupe, edgeStartParam, edgeEndParam, plan.Aggregate, stampRelation, splitRawParam, plan.Measure.SumPerCapture ? plan.Measure.Column : null,
                sharedQsDedupe ? QueryStoreSharedCte : null, readMiddleByTime));

            /* #3653 A6: a CAGG route's FROM-clause item (route.CaggFromClause) is already a complete, aliased
               relation — "collect.<x> AS f" or a stitched "(... UNION ALL ...) AS f" — so it must NOT get a
               second " AS f" appended here (that would be a syntax error). The raw/QueryStore branches in
               BuildFactRelation still return a bare relation, so they still need the alias appended below. */
            if (!route.IsCagg || route.CaggFromClause is null)
            {
                sql.Append(" AS ").Append(FactAlias);
            }

            sql.Append('\n');

            if (plan.UsesModuleJoin)
            {
                /* Raw joins the window-bounded CTE (m); a CAGG route joins the retained collect.module_map directly
                   (its raw procedure_stats is gone at 4d, but the CAGG carries sql_handle). Same alias + join keys, so
                   object_name resolves as m.object_name either way. */
                if (route.IsCagg)
                {
                    sql.Append(indent).Append("LEFT JOIN ").Append(PgSchemaGenerator.CollectSchema).Append(".module_map AS ").Append(ModuleAlias)
                        .Append(" ON ").Append(ModuleAlias).Append(".sql_handle = ").Append(FactAlias).Append(".sql_handle AND ")
                        .Append(ModuleAlias).Append(".server_name = ").Append(FactAlias).Append(".server_name\n");
                }
                else
                {
                    sql.Append(indent).Append("LEFT JOIN ").Append(ModuleAlias).Append(" ON ").Append(ModuleAlias)
                        .Append(".sql_handle = ").Append(FactAlias).Append(".sql_handle AND ").Append(ModuleAlias)
                        .Append(".server_name = ").Append(FactAlias).Append(".server_name\n");
                }
            }

            /* A rollup bucket is stamped at its START, so a CAGG route's window end is EXCLUSIVE: with the end
               exactly on a bucket start, `bucket <= end` would also take the whole hour (or, on the daily tier,
               the whole day) that begins there, which lies after the window. A raw route stamps a sample when it
               was taken, so a sample at the end still counts and it keeps `<=`. */
            var endOperator = route.IsCagg ? " < " : " <= ";
            sql.Append(indent).Append("WHERE ").Append(FactAlias).Append('.').Append(timeColumn).Append(" >= ").Append(startParam).Append('\n');
            sql.Append(indent).Append("  AND ").Append(FactAlias).Append('.').Append(timeColumn).Append(endOperator).Append(endParam).Append('\n');
            if (hasServerScope)
            {
                sql.Append(indent).Append("  AND ").Append(FactScope()).Append('\n');
            }
            else if (!catalogRoute && route.Tier == ComposeSourceTier.Raw && s_noTimeOnlyIndexSources.Contains(plan.Measure.SourceTable))
            {
                sql.Append(indent).Append("  AND ").Append(FactAlias).Append(".server_id = ANY(").Append(DistinctServerIdsSql(plan.Measure.SourceTable, timeColumn, startParam, endParam)).Append(")\n");
            }

            foreach (var clause in filterClauses)
            {
                sql.Append(indent).Append("  AND ").Append(clause).Append('\n');
            }
        }

        /* #9960: the same fact rows as AppendFactBody, aggregated before the module join. The inner query is the fact relation
           under the fact alias with the window, the server scope and the fact-column filters, grouped by the kept columns (and
           the bucket of a series, named as the time column so the outer date_trunc reads it unchanged: date_trunc of a truncated
           value is that value). The outer alias is the fact alias too, so the join, the group references and the module filters
           read it by the same names. A module filter stays outside the join: it compares the joined name, which is the same for
           every fact row of one pre-aggregated row because the join key and the fallback column are both kept. */
        void AppendPreAggregatedFactBody(string indent, bool bucketed)
        {
            var inner = indent + "    ";
            var keys = moduleKeyColumns.Select(column => FactAlias + "." + column).ToList();
            var selects = new List<string>(keys);
            if (!handleReadOutsideJoin)
            {
                /* The ad hoc fold. A handle with no row in m joins nothing, so its rows need no group of their own: the handle key
                   is the fact's handle only when m holds its (server_name, sql_handle), and NULL otherwise. The join then matches
                   the kept handles exactly as before, and a NULL handle matches no m row, as an unmatched handle does, so every
                   folded row reads the same '(ad hoc)' name and the same fallback columns (each is a kept column of its own). On a
                   field-size fleet nearly every handle is ad hoc, so the pre-aggregated rows drop from one per handle to about one
                   per module handle plus one per (server, other kept columns).

                   The membership test is an uncorrelated IN over m's keys, which the planner runs as a hashed SubPlan (one hash
                   probe per fact row) only when it estimates the key set fits its hash limit (work_mem times hash_mem_multiplier),
                   and otherwise as a per-row scan of the materialized keys for every fact row. No statement shape makes the planner
                   hash; only that size test decides. m holds one row per (server_name, module handle) with a procedure_stats row in
                   the window: it grows with servers times stored modules, never with ad hoc traffic, and on a field-size fleet the
                   key set can pass the limit of a small work_mem. The compiled statement says it carries the fold
                   (ComposeCompiled.FoldsAdHocHandles), and the panel runner raises hash_mem_multiplier for that statement alone so
                   the limit is at least 64 MB, never lowering it. m is read twice (here and by the join), so the planner
                   materializes it and computes it once.

                   A statement that reads the fact's handle outside the join (a group, a filter or a fallback column on
                   sql_handle) keeps the raw handle; no catalog dimension does. */
                var folded = $"CASE WHEN ({FactAlias}.server_name, {FactAlias}.sql_handle) IN (SELECT {ModuleKeyAlias}.server_name, {ModuleKeyAlias}.sql_handle FROM {ModuleAlias} AS {ModuleKeyAlias}) THEN {FactAlias}.sql_handle END";
                keys[1] = folded;
                selects[1] = folded + " AS sql_handle";
                adHocFold = true;
            }

            if (bucketed)
            {
                keys.Add(BucketOfFact());
                selects.Add(BucketOfFact() + " AS " + timeColumn);
            }

            selects.AddRange(modulePartials!.Columns.Select(column => column.Expression + " AS " + column.Name));
            sql.Append(indent).Append("FROM (\n");
            sql.Append(inner).Append("SELECT ").Append(string.Join(", ", selects)).Append('\n');
            sql.Append(inner).Append("FROM ").Append(BuildFactRelation(plan.Measure.SourceTable, route, timeColumn, startParam, endParam, context, wideStartParam, pushableFilterClauses, hasServerScope ? FactScope() : null, restrictDedupe, edgeStartParam, edgeEndParam, plan.Aggregate, stampRelation, splitRawParam, plan.Measure.SumPerCapture ? plan.Measure.Column : null,
                null, readMiddleByTime)).Append(" AS ").Append(FactAlias).Append('\n');
            sql.Append(inner).Append("WHERE ").Append(FactAlias).Append('.').Append(timeColumn).Append(" >= ").Append(startParam).Append('\n');
            sql.Append(inner).Append("  AND ").Append(FactAlias).Append('.').Append(timeColumn).Append(" <= ").Append(endParam).Append('\n');
            if (hasServerScope)
            {
                sql.Append(inner).Append("  AND ").Append(FactScope()).Append('\n');
            }
            else if (route.Tier == ComposeSourceTier.Raw && s_noTimeOnlyIndexSources.Contains(plan.Measure.SourceTable))
            {
                sql.Append(inner).Append("  AND ").Append(FactAlias).Append(".server_id = ANY(").Append(DistinctServerIdsSql(plan.Measure.SourceTable, timeColumn, startParam, endParam)).Append(")\n");
            }

            foreach (var clause in factFilterClauses)
            {
                sql.Append(inner).Append("  AND ").Append(clause).Append('\n');
            }

            sql.Append(inner).Append("GROUP BY ").Append(string.Join(", ", keys)).Append('\n');
            sql.Append(indent).Append(") AS ").Append(FactAlias).Append('\n');
            sql.Append(indent).Append("LEFT JOIN ").Append(ModuleAlias).Append(" ON ").Append(ModuleAlias)
                .Append(".sql_handle = ").Append(FactAlias).Append(".sql_handle AND ").Append(ModuleAlias)
                .Append(".server_name = ").Append(FactAlias).Append(".server_name\n");
            factBodyHasWhere = moduleFilterClauses.Count > 0;
            for (var i = 0; i < moduleFilterClauses.Count; i++)
            {
                sql.Append(indent).Append(i == 0 ? "WHERE " : "  AND ").Append(moduleFilterClauses[i]).Append('\n');
            }
        }

        /* The #1568 module CTE (window-bounded from procedure_stats) — only on the RAW path. A CAGG route joins the
           retained module_map instead (procedure_stats raw is dropped at 4d, so the CTE can't cover old windows). */
        if (plan.UsesModuleJoin && !route.IsCagg)
        {
            /* #5811, ruling C: one module CTE on both raw routes (raw, hourly-raw-edges). Each server's overlay is its procedure_stats rows
               from min(its last collection in the window, the overlay floor) to the window end, one row per (server_name, sql_handle), and
               collect.module_map covers every other handle (AppendMapFirstModuleCte). With a fresh map the overlay is about the last
               refresh's slack.
               A store without the map (ModuleMapMissing) ranks the whole window with ROW_NUMBER, as every raw route did before #5811,
               because the map CTE would fail on the missing relation.

               Each (server_name, sql_handle) appears once in m: the overlay keeps one row per pair, the map's primary key is that pair,
               and the NOT EXISTS drops a map row the overlay already carries, so the outer LEFT JOIN and the group references are
               unchanged. A map row with last_seen more than DarlingModuleMap.LastSeenWidth before the window start is skipped, so a handle
               with no procedure_stats row in the window still reads '(ad hoc)'. The map is forward-only, so a handle renamed before the floor reads its newest name from the
               map and one renamed after it reads the overlay's. A rename inside the last minute (the gap between the window end and now)
               can show the newer name, and so can a handle whose only procedure_stats row is in that minute (it can show a name where
               the window-wide ranking shows (ad hoc)).

               With no floor bound (a stale, missing or future watermark) the overlay would be the whole window, and the map-first
               shape reads it through a per-server LATERAL that the planner sorts serially for the DISTINCT ON: on the plant (10
               servers, 2.88 million rows) that was 12 to 16 s against the window ranking's 5 to 14 s, which sorts in parallel. So that
               case compiles the window ranking itself, the same text a store without the map compiles, and costs what it cost before
               #5811. */
            if (!context.ModuleMapMissing && context.AuthorizedServerIds is null && moduleOverlayFloorParam is not null)
            {
                AppendMapFirstModuleCte(sql, startParam, endParam, moduleOverlayFloorParam, hasServerScope ? ScopedNamesParam() : null, unregisteredParam, serverIdsParam);
            }
            else
            {
                sql.Append("WITH ").Append(ModuleAlias).Append(" AS (\n");
                sql.Append("    SELECT server_name, sql_handle, object_name, schema_name, database_name\n");
                sql.Append("    FROM (\n");
                sql.Append("        SELECT server_name, sql_handle, object_name, schema_name, database_name,\n");
                sql.Append("               ROW_NUMBER() OVER (PARTITION BY server_name, sql_handle ORDER BY collection_time DESC) AS rn\n");
                sql.Append("        FROM ").Append(PgSchemaGenerator.CollectSchema).Append(".procedure_stats\n");
                sql.Append("        WHERE collection_time >= ").Append(startParam).Append('\n');
                sql.Append("          AND collection_time <= ").Append(endParam).Append('\n');
                if (hasServerScope)
                {
                    sql.Append("          AND ").Append(ServerScope(string.Empty, serverScopeParam, unregisteredParam, authorizedParam, serverIdsParam)).Append('\n');
                }

                sql.Append("          AND sql_handle IS NOT NULL\n");
                sql.Append("          AND sql_handle <> ''\n");
                sql.Append("    ) ranked_modules\n");
                sql.Append("    WHERE rn = 1\n");
                sql.Append(")\n");
            }
        }

        if (sharedQsDedupe)
        {
            sql.Append(sql.Length == 0 ? "WITH " : ", ")
                .Append(QueryStoreSharedDedupeCte(timeColumn, startParam, endParam, pushableFilterClauses, partitionFilterClauses, hasServerScope ? FactScope() : null, restrictDedupe));
        }

        /* The #2734 rank pass: RankedTimeSeries prepends a CTE that IS the Ranked query minus the time
           column — the same fact rows, filters, and value expression, grouped by the dims alone, ordered
           by the window-total aggregate, LIMIT topN. The outer query then buckets ONLY those members.
           Since #5582 a Query Store wide-route panel whose base CTE is bounded (PlanTakesSingleScan) reads the fact rows once:
           the rank re-aggregates the one-row-per-(bucket, group) rank_base CTE over the groups alone and the series
           re-aggregates the same CTE over (bucket, group). Every other panel scans the fact rows twice, as before.
           Ranking by the WINDOW TOTAL is the decided semantic (#2734 option 1): membership is stable
           across the window, so the chart reads as N lines. Per-bucket re-ranking is a non-goal — see the
           PanelMode doc. */
        string BucketOfFact() => $"date_trunc('{MeasureCatalog.DateTruncField(effectiveBucket)}', {FactAlias}.{timeColumn})";

        /* A single-scan statement reads the group columns of the base CTE by name; every other statement reads the
           fact column. */
        string DimRef(ComposeDimension dim) => singleScan ? $"{RankBaseAlias}.{dim.Name}" : GroupRef(dim);

        if (singleScan)
        {
            /* The base CTE: the fact body, once, to one row per (bucket, group). The group columns are named as the rank CTE
               names them; the partials are the sums, counts and extremes the aggregate re-combines (exactly: integer sums
               and counts, min and max, never a double). The bucket and the group are the SAME expressions the series groups
               on, so a series row is the combination of the base rows of its (bucket, group), and the rank row of its
               group. Never the raw fact rows: at millions of them those would not fit the store's temp-file limit. */
            sql.Append(sql.Length == 0 ? "WITH " : ", ").Append(RankBaseCte).Append(" AS (\n");
            var baseSelects = new List<string> { BucketOfFact() + " AS bucket" };
            baseSelects.AddRange(plan.GroupBy.Select(dim => GroupRef(dim) + " AS " + dim.Name));
            baseSelects.AddRange(partials!.Columns.Select(column => column.Expression + " AS " + column.Name));
            sql.Append("    SELECT ").Append(string.Join(", ", baseSelects)).Append('\n');
            AppendFactBody("    ");
            sql.Append("    GROUP BY ").Append(string.Join(", ", new[] { BucketOfFact() }.Concat(plan.GroupBy.Select(GroupRef)))).Append('\n');
            sql.Append(")\n");
        }

        if (plan.Mode == PanelMode.RankedTimeSeries)
        {
            sql.Append(sql.Length == 0 ? "WITH " : ", ").Append(RankCte).Append(" AS (\n");
            var rankSelects = new List<string>();
            foreach (var dim in plan.GroupBy)
            {
                rankSelects.Add(DimRef(dim) + " AS " + dim.Name);
            }

            rankSelects.Add(PrimaryValue() + " AS value");
            sql.Append("    SELECT ").Append(string.Join(", ", rankSelects)).Append('\n');
            if (singleScan)
            {
                sql.Append("    FROM ").Append(RankBaseCte).Append(" AS ").Append(RankBaseAlias).Append('\n');
            }
            else
            {
                AppendFactBody("    ");
            }

            sql.Append("    GROUP BY ").Append(string.Join(", ", plan.GroupBy.Select(DimRef))).Append('\n');
            /* NULLS LAST, because Postgres's DESC default is NULLS FIRST: a group whose aggregate is NULL
               (every in-window row's delta column NULL — a counter's first-ever collection, say) would
               otherwise outrank every REAL winner and silently occupy a series slot. Worse here than in
               the plain Ranked arm below (where the NULL row is at least visible): this ordering decides
               MEMBERSHIP for the whole chart. */
            sql.Append("    ORDER BY value DESC NULLS LAST").Append(RankTieBreak(plan)).Append('\n');
            sql.Append("    LIMIT ").Append(p.AddInt(plan.TopN)).Append('\n');
            sql.Append(")\n");
        }

        /* Where the CTEs (if any) end and the real statement begins. A capped time-series query is wrapped
           in a subquery below, and the wrapper has to open HERE so the WITH stays at the top level rather
           than being swallowed into the subquery. */
        var bodyStart = sql.Length;

        /* Whether one fact row's group key is in the rank CTE. IS NOT DISTINCT FROM, not '=': a NULL
           dimension value is a real, rankable group (GROUP BY collects it), and '=' would knock it out of
           its own series the moment it won a top-N slot. The CTE is referenced more than once under
           includeOther, so Postgres materializes it — the rank runs once, the probes hit <= topN rows. */
        string? memberOfTopN = null;
        if (plan.Mode == PanelMode.RankedTimeSeries)
        {
            var comparisons = plan.GroupBy.Select(d => $"t.{d.Name} IS NOT DISTINCT FROM {DimRef(d)}");
            memberOfTopN = $"EXISTS (SELECT 1 FROM {RankCte} AS t WHERE {string.Join(" AND ", comparisons)})";
        }

        /* SELECT list + the matching GROUP BY expressions. */
        var selectExprs = new List<string>();
        var groupExprs = new List<string>();

        if (plan.Mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries)
        {
            /* The base CTE already holds the bucket (and groups on the fact column it truncates), so a single-scan
               statement reads it by name. */
            var bucketExpr = singleScan ? $"{RankBaseAlias}.bucket" : BucketOfFact();
            selectExprs.Add(bucketExpr + " AS bucket");
            groupExprs.Add(bucketExpr);
        }

        foreach (var dim in plan.GroupBy)
        {
            /* includeOther (#2734): the residual fold. Every non-top-N row keeps contributing, relabeled
               into the one "(other)" series (all its dim columns take the label), so the chart's buckets
               still sum to the window total. Without it, non-members are filtered out below instead. */
            var expr = plan.Mode == PanelMode.RankedTimeSeries && plan.IncludeOther
                ? $"CASE WHEN {memberOfTopN} THEN {DimRef(dim)} ELSE '{OtherSeriesLabel}' END"
                : DimRef(dim);
            selectExprs.Add(expr + " AS " + dim.Name);
            groupExprs.Add(expr);
        }

        selectExprs.Add(PrimaryValue() + " AS value");
        if (plan.Overlay is ComposeOverlay overlay)
        {
            /* The second measure (#1606): one more select expression over the SAME fact rows — never a join,
               never a parameter, never a second query. Same route as the primary (the AND-gate above). */
            selectExprs.Add((moduleOverlayValue ?? (stampPlan is not null ? stampPlan.OverlayValue! : BuildValueExpr(overlay.Measure, overlay.Aggregate, overlay.Unit, route))) + " AS value2");
        }

        sql.Append("SELECT ").Append(string.Join(", ", selectExprs)).Append('\n');
        if (singleScan)
        {
            sql.Append("FROM ").Append(RankBaseCte).Append(" AS ").Append(RankBaseAlias).Append('\n');
        }
        else
        {
            AppendFactBody(string.Empty, bucketed: plan.Mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries);
        }

        if (plan.Mode == PanelMode.RankedTimeSeries && !plan.IncludeOther)
        {
            /* No residual requested: non-top-N rows are filtered out entirely (the chart under-reports the
               window total by exactly what they did — the includeOther fold is the honest-total option). The
               single-scan statement has no WHERE of its own (the window, scope and filters are in the base CTE). */
            sql.Append(singleScan || !factBodyHasWhere ? "WHERE " : "  AND ").Append(memberOfTopN).Append('\n');
        }

        if (groupExprs.Count > 0)
        {
            sql.Append("GROUP BY ").Append(string.Join(", ", groupExprs)).Append('\n');
        }

        switch (plan.Mode)
        {
            case PanelMode.TimeSeries:
            case PanelMode.RankedTimeSeries:
                /* The cap keeps the NEWEST buckets, not the oldest (#1687). A plain
                   "ORDER BY bucket LIMIT n" silently returns the EARLIEST n rows, so a grouped
                   minute-grain panel over 24h rendered its first ~87 minutes as though that were the
                   whole window — numbers right, window wrong, and nothing on screen said so. Recent
                   data is the point of a monitoring chart, so the cap is applied DESC inside a
                   subquery and the survivors re-sorted ascending for the renderer, which consumes
                   buckets in order.

                   No parameter-ordering hazard: this LIMIT is a literal (only the Ranked arm and the
                   RankedTimeSeries rank CTE bind a LIMIT parameter, and the CTE's is appended before the
                   wrapper exists), and the wrapper only brackets text whose parameters were already
                   appended in the same order, so $n positions are untouched. */
                sql.Insert(bodyStart, "SELECT * FROM (\n");
                sql.Append("ORDER BY bucket DESC\n");
                sql.Append("LIMIT ").Append(ComposeLimits.HardRowCap).Append('\n');
                sql.Append(") AS capped\n");
                sql.Append("ORDER BY bucket");
                break;
            case PanelMode.Ranked:
                /* NULLS LAST for the same reason as the rank CTE above: DESC's default NULLS FIRST put a
                   NULL-aggregate group at the TOP of the ranking, ahead of every real value — and under
                   the LIMIT it evicted a legitimate member. */
                sql.Append("ORDER BY value DESC NULLS LAST").Append(RankTieBreak(plan)).Append('\n');
                sql.Append("LIMIT ").Append(p.AddInt(plan.TopN));
                break;
            default: /* Scalar — a single aggregate row. */
                sql.Append("LIMIT 1");
                break;
        }

        return (new ComposeCompiled(sql.ToString(), p.Parameters, route)
        {
            FoldsAdHocHandles = adHocFold,
            ServerIdsParameter = p.ServerIds,
            ServerScopeNames = p.ServerIds is null ? null : context.Servers,
        }, null);
    }

    /// <summary>
    /// Compiles the panel's event-annotation overlays (design D5) into one bounded parameterized query per
    /// requested source — the SAME discipline as <see cref="Compile"/>: identifiers come ONLY from the annotation
    /// catalog (schema-qualified <c>collect.&lt;table&gt;</c>, never a caller string); the window and the (optional)
    /// server scope are the SAME bound parameters the measure query uses (never interpolated); and each query is
    /// capped at <see cref="ComposeLimits.MaxAnnotationEvents"/> and ordered by event time. Returns one
    /// <c>(sourceKey, compiled)</c> pair per requested source (empty when the panel requests none). Annotations
    /// never change the measure query — the endpoint runs these separately and returns their events alongside it.
    ///
    /// <para><paramref name="serverClocks"/> is what <see cref="ReadServerClocksAsync"/> returned for
    /// <see cref="CompileServerClockRead"/>, keyed by server name. Only a
    /// <see cref="AnnotationClockFrame.ServerLocal"/> source uses it; pass <see cref="NoServerClocks"/> when the
    /// panel has none. A server missing from it reads as UTC.</para>
    /// </summary>
    public static IReadOnlyList<(string Source, ComposeCompiled Compiled)> CompileAnnotations(
        PanelPlan plan, ComposeRunContext context, IReadOnlyDictionary<string, ServerClock> serverClocks)
    {
        if (plan is null)
        {
            throw new ArgumentNullException(nameof(plan));
        }

        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        if (serverClocks is null)
        {
            throw new ArgumentNullException(nameof(serverClocks));
        }

        if (plan.Annotations.Count == 0)
        {
            return Array.Empty<(string, ComposeCompiled)>();
        }

        var results = new List<(string, ComposeCompiled)>(plan.Annotations.Count);
        foreach (var source in plan.Annotations)
        {
            results.Add((source.Key, CompileAnnotation(source, context, serverClocks)));
        }

        return results;
    }

    /// <summary>No server clock at all: every server-local marker reads as UTC. For a panel with no
    /// server-local annotation source, which needs no clock read.</summary>
    public static readonly IReadOnlyDictionary<string, ServerClock> NoServerClocks =
        new Dictionary<string, ServerClock>(StringComparer.Ordinal);

    /// <summary>
    /// The #5811 module CTE of a raw-route <c>object_name</c> join (the raw and hourly-raw-edges routes, ruling C): an overlay of each
    /// server's procedure_stats rows from <c>LEAST(its last collection in the window, the overlay floor)</c> to the window end, and
    /// <c>collect.module_map</c> for every other handle. The floor is the later of the window start and the map's watermark less
    /// <see cref="DarlingModuleMap.WatermarkSlack"/>; with no usable watermark the caller compiles the window ranking instead. Before #5811 the CTE ranked
    /// every procedure_stats row of the window per (server, handle) with <c>ROW_NUMBER</c>, a sort of the whole wide table before the
    /// fact scan started (on a 10-server plant of 2.88 million rows: an external merge of about 120 MB, 2.5 to 5.6 s of a 6.8 to 15.5 s
    /// panel).
    ///
    /// <para>With a fresh map the overlay is the rows since the map's last refresh, less the slack (about an hour of rows at most), or
    /// the server's last collection when that is older, so a server that stopped collecting still reads the names it last had.
    /// The overlay is deduplicated per (server_name, sql_handle), newest row first, the map's primary key is that pair, and the NOT
    /// EXISTS drops a map row the overlay already carries, so each pair appears once and the outer LEFT JOIN and the group references are
    /// unchanged. A map row with <c>last_seen</c> more than <see cref="DarlingModuleMap.LastSeenWidth"/> before the window start is skipped, so a handle
    /// with no procedure_stats row in the window still reads '(ad hoc)'. The refresh stamps <c>last_seen</c> only when it is more than that width
    /// behind the newest time seen for the handle, so a handle seen inside the window carries a stamp no earlier than the window start less that
    /// width, and the bound keeps every such handle. A handle whose newest row is inside that width before the window start is kept too and reads
    /// its module name where the window-wide ranking reads '(ad hoc)'.</para>
    ///
    /// <para>What can read differently from the window-wide ranking with a fresh map: a handle older than the overlay reads the map's
    /// name, its newest, which can be newer than the window's end (a rename the map has seen). The overlay is read per registered server,
    /// by id. A removed or disabled server keeps its registry row (removal flips <c>is_enabled</c> and never deletes the row, see
    /// <c>DarlingObservability.DisableOrphanedServersSql</c>), so its history reads the overlay like any other server's. A scoped name
    /// with no registry row (a renamed server's old name, or a name never registered) reads <c>m_unreg</c>: its stored rows over the
    /// whole window by name, as before #5811, because the map (never purged) still lacks whatever arrived after its last refresh. A
    /// scope over a renamed server's current name reads its old-name handles from the overlay, but from the map only when the map row
    /// carries a scoped name.</para>
    /// </summary>
    internal static void AppendMapFirstModuleCte(StringBuilder sql, string startParam, string endParam, string overlayFloorParam, string? serverScopeParam,
        string? unregisteredParam, string? serverIdsParam = null)
    {
        var schema = PgSchemaGenerator.CollectSchema;

        /* m_last holds each server's overlay: one short backward index scan per server finds its last collection in the window, and a
           LATERAL range read by (server_id, collection_time) from LEAST(that collection, the floor) takes the rows. The OFFSET 0 keeps
           that read a LATERAL subquery the planner cannot flatten into a join, and MATERIALIZED keeps the anti-join on the map over
           m_last's rows only. Measured on the plant (10 servers, 2.88 million rows): flattened, the planner hash-joined a seq scan of the
           window's whole procedure_stats (0.9 s for 2.88 million rows when collect.servers had no statistics), and with the anti-join
           inlined it estimated that at one row and seq-scanned the window before joining (0.52 to 0.70 s). The window-start bound is
           repeated beside the LEAST so the planner can exclude chunks before the window when it plans the read.

           #9960: the range read holds every collection of every handle in the overlay (on a large store about 27 rows per handle
           over a 55-minute overlay), and one global DISTINCT ON over all of it sorted that whole set and spilled to disk. Each
           server's read now keeps only its newest row per (server_name, sql_handle) before it joins the rest. The outer DISTINCT ON
           stays over the much smaller result: two registry rows that share a historical server_name still collapse to one row per
           pair, newest first, so m_last holds the same rows as before. */
        sql.Append("WITH m_last AS MATERIALIZED (\n");
        sql.Append("    SELECT DISTINCT ON (rows_ps.server_name, rows_ps.sql_handle)\n");
        sql.Append("           rows_ps.server_name, rows_ps.sql_handle, rows_ps.object_name, rows_ps.schema_name, rows_ps.database_name\n");
        sql.Append("    FROM ").Append(schema).Append(".servers AS srv\n");
        sql.Append("    CROSS JOIN LATERAL (\n");
        sql.Append("        SELECT p.collection_time\n");
        sql.Append("        FROM ").Append(schema).Append(".procedure_stats AS p\n");
        sql.Append("        WHERE p.server_id = srv.server_id\n");
        sql.Append("          AND p.collection_time >= ").Append(startParam).Append('\n');
        sql.Append("          AND p.collection_time <= ").Append(endParam).Append('\n');
        sql.Append("        ORDER BY p.collection_time DESC\n");
        sql.Append("        LIMIT 1\n");
        sql.Append("    ) AS last_ps\n");
        sql.Append("    CROSS JOIN LATERAL (\n");
        sql.Append("        SELECT DISTINCT ON (ps.server_name, ps.sql_handle)\n");
        sql.Append("               ps.server_name, ps.sql_handle, ps.object_name, ps.schema_name, ps.database_name, ps.collection_time\n");
        sql.Append("        FROM ").Append(schema).Append(".procedure_stats AS ps\n");
        sql.Append("        WHERE ps.server_id = srv.server_id\n");
        sql.Append("          AND ps.collection_time >= LEAST(last_ps.collection_time, ").Append(overlayFloorParam).Append(")\n");
        sql.Append("          AND ps.collection_time >= ").Append(startParam).Append('\n');
        sql.Append("          AND ps.collection_time <= ").Append(endParam).Append('\n');
        sql.Append("          AND ps.sql_handle IS NOT NULL\n");
        sql.Append("          AND ps.sql_handle <> ''\n");
        sql.Append("        ORDER BY ps.server_name, ps.sql_handle, ps.collection_time DESC\n");
        sql.Append("        OFFSET 0\n");
        sql.Append("    ) AS rows_ps\n");
        if (serverScopeParam is not null)
        {
            /* The registry rows in scope, by id like every fact read (#5525), so an out-of-scope server gets no per-server read. A scoped
               name with no registry row matches no srv row; its handles resolve from m_unreg and the map, both scoped by name below. */
            sql.Append("    WHERE ").Append(ServerScope("srv.", serverScopeParam, unregisteredParam, null, serverIdsParam)).Append('\n');
        }

        sql.Append("    ORDER BY rows_ps.server_name, rows_ps.sql_handle, rows_ps.collection_time DESC\n");
        sql.Append("),\n");
        if (unregisteredParam is not null)
        {
            /* A scoped name with no registry row (a renamed server's old name, or a name never registered; a removed server keeps its
               row, see DarlingObservability.DisableOrphanedServersSql) has no srv row, so m_last never reads its rows. The map holds
               its handles only up to the map's last refresh, so with a stale map they would read '(ad hoc)' where the window-wide
               ranking named them. These names read the whole window by their stored server_name, newest row per pair, as before
               #5811. The arm exists only when the run's scope names such a server. */
            sql.Append("m_unreg AS MATERIALIZED (\n");
            sql.Append("    SELECT DISTINCT ON (pu.server_name, pu.sql_handle)\n");
            sql.Append("           pu.server_name, pu.sql_handle, pu.object_name, pu.schema_name, pu.database_name\n");
            sql.Append("    FROM ").Append(schema).Append(".procedure_stats AS pu\n");
            sql.Append("    WHERE pu.server_name = ANY(").Append(unregisteredParam).Append(")\n");
            sql.Append("      AND pu.collection_time >= ").Append(startParam).Append('\n');
            sql.Append("      AND pu.collection_time <= ").Append(endParam).Append('\n');
            sql.Append("      AND pu.sql_handle IS NOT NULL\n");
            sql.Append("      AND pu.sql_handle <> ''\n");
            sql.Append("      AND NOT EXISTS (SELECT 1 FROM m_last AS r WHERE r.server_name = pu.server_name AND r.sql_handle = pu.sql_handle)\n");
            sql.Append("    ORDER BY pu.server_name, pu.sql_handle, pu.collection_time DESC\n");
            sql.Append("),\n");
        }

        sql.Append(ModuleAlias).Append(" AS (\n");
        sql.Append("    SELECT server_name, sql_handle, object_name, schema_name, database_name FROM m_last\n");
        sql.Append("    UNION ALL\n");
        if (unregisteredParam is not null)
        {
            sql.Append("    SELECT server_name, sql_handle, object_name, schema_name, database_name FROM m_unreg\n");
            sql.Append("    UNION ALL\n");
        }

        sql.Append("    SELECT mm.server_name, mm.sql_handle, mm.object_name, mm.schema_name, mm.database_name\n");
        sql.Append("    FROM ").Append(schema).Append(".module_map AS mm\n");
        sql.Append("    WHERE mm.last_seen >= ").Append(startParam).Append(" - ").Append(DarlingModuleMap.LastSeenWidthSql).Append('\n');
        if (serverScopeParam is not null)
        {
            sql.Append("      AND mm.server_name = ANY(").Append(serverScopeParam).Append(")\n");
        }

        sql.Append("      AND NOT EXISTS (SELECT 1 FROM m_last AS r WHERE r.server_name = mm.server_name AND r.sql_handle = mm.sql_handle)\n");
        if (unregisteredParam is not null)
        {
            sql.Append("      AND NOT EXISTS (SELECT 1 FROM m_unreg AS u WHERE u.server_name = mm.server_name AND u.sql_handle = mm.sql_handle)\n");
        }

        sql.Append(")\n");
    }

    /// <summary>
    /// The server scope predicate every fact read shares (#5525): <c>&lt;prefix&gt;server_id = ANY(ARRAY(SELECT reg.server_id FROM
    /// collect.servers AS reg WHERE reg.server_name = ANY($names))))</c>. Every collector hypertable and every rollup compresses
    /// segmented by <c>server_id</c>, which also leads the time index, and <c>server_name</c> is neither, so the old
    /// <c>server_name = ANY($n)</c> read every compressed chunk in full and discarded most of it. The uncorrelated sub-select
    /// is an InitPlan: Postgres evaluates it once, pushes the id list into each compressed chunk's segment filter (and through
    /// the Query Store dedupe window, whose PARTITION BY carries <c>server_id</c>), and keeps this compiler free of a connection
    /// and the parameter list unchanged. The text is <see cref="ServerScopeSql.Predicate"/>, shared with the hourly-edges count guard.
    ///
    /// <para><b>Resolved ids (#10279).</b> A run whose runner resolves the names itself (<see cref="ComposeRunContext.ScopeByResolvedIds"/>)
    /// passes <paramref name="resolvedIdsParam"/>, an <c>int[]</c> parameter holding the registry ids of the scoped names, and the scope is
    /// <see cref="ServerScopeSql.ResolvedPredicate"/>: <c>&lt;prefix&gt;server_id = ANY($ids)</c>. The InitPlan above keeps the ids from the
    /// planner when it plans the fact scan, and a bound array does not. The rows are the same ones, and the unregistered arm is unchanged.
    /// That scope cites no names, so <paramref name="namesParam"/> is null for it, and a statement binds the names only where it reads
    /// the name-keyed module map.</para>
    ///
    /// <para><b>Stamp arms (#11777).</b> The stamp relation scopes its arms on the fact row (<c>f.</c>) and its ledger probe on the ledger row
    /// (<c>b.</c>), never on the registry row it joins for the name. A server predicate on the registry row, bound or through an InitPlan, lets
    /// the planner start from the registry and walk the stamp index once per ledger hour. The arms pass no <paramref name="unregisteredParam"/>:
    /// each joins the registry, so a name with no registry row has no rows there.</para>
    ///
    /// <para><b>Semantics.</b> A scoped name means the server or servers the registry (<c>collect.servers</c>) holds under that name
    /// NOW, with all of their rows. The registry holds one current <c>server_name</c> per <c>server_id</c> (a re-connect rewrites it),
    /// and its only key is <c>server_id</c>, so a name can be held by two rows. Fact rows keep the name they were written under, so:
    /// a renamed server's whole history is in the scope of its current name, where the old filter matched only the rows written under
    /// that exact spelling; a name that a NEW server took over after a rename means the new server, and the old server's rows stored
    /// under that name are no longer in that name's scope (they are in the scope of the old server's current name); a name held by
    /// two registry rows means both servers, with every row of each, under every name it was written under. A scoped name with NO
    /// registry row resolves to no id (the runner finds those, <see cref="ComposeRunContext.UnregisteredServers"/>), so those
    /// names alone also match on the row's stored <c>server_name</c> through <paramref name="unregisteredParam"/>.</para>
    /// </summary>
    internal static string ServerScope(
        string prefix, string? namesParam, string? unregisteredParam, string? authorizedParam = null, string? resolvedIdsParam = null)
    {
        var requested = resolvedIdsParam is not null
            ? ServerScopeSql.ResolvedPredicate(prefix, resolvedIdsParam, unregisteredParam)
            : namesParam is null ? null
            : ServerScopeSql.Predicate(prefix, namesParam, unregisteredParam);
        var authorized = authorizedParam is null ? null : $"{prefix}server_id = ANY({authorizedParam})";
        if (requested is null && authorized is null)
        {
            /* A call site that forgot the ids parameter of a resolved run would otherwise spell no scope and read every server. */
            throw new InvalidOperationException("The server scope was asked for with no names, no resolved ids and no authorized ids to spell it from.");
        }

        return requested is null ? authorized!
            : authorized is null ? requested : $"({requested} AND {authorized})";
    }

    /// <summary>
    /// The read that runs before a panel's <see cref="AnnotationClockFrame.ServerLocal"/> annotation query
    /// (#4821): each server's newest <c>server_properties</c> row that has an offset, with the
    /// <c>time_zone_id</c> from that SAME row, the row <c>DarlingServerClockReader</c> reads for one server.
    ///
    /// <para><c>server_properties</c> is indexed <c>(server_id, collection_time)</c> and NOT on
    /// <c>server_name</c>, so the <c>DISTINCT ON</c> sort has no index to ride. When the panel names its
    /// servers, the same list the annotation query filters on bounds it (by <c>server_id</c> since #5525, see
    /// <see cref="ServerScope"/>; a renamed server then also yields its old-name rows), so the sort covers the requested
    /// servers instead of the whole fleet's retained history. A fleet-wide panel names none and reads every
    /// server, as the old in-query join did.</para>
    /// </summary>
    public static ComposeCompiled CompileServerClockRead(ComposeRunContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        var p = new ParamList();
        var sql = new StringBuilder();
        sql.Append("SELECT DISTINCT ON (server_name) server_name, time_zone_id, utc_offset_minutes\n");
        sql.Append("FROM ").Append(PgSchemaGenerator.CollectSchema).Append(".server_properties\n");
        sql.Append("WHERE utc_offset_minutes IS NOT NULL\n");
        if (context.Servers is { Count: > 0 } || context.AuthorizedServerIds is not null)
        {
            var namesScoped = context.Servers is { Count: > 0 };
            var scopeParam = namesScoped && !context.ScopeByResolvedIds ? p.AddTextArray(context.Servers!) : null;
            var unregisteredParam = context.UnregisteredServers is { Count: > 0 } ? p.AddTextArray(context.UnregisteredServers) : null;
            var authorizedParam = context.AuthorizedServerIds is not null ? p.AddIntArray(context.AuthorizedServerIds) : null;
            var serverIdsParam = namesScoped && context.ScopeByResolvedIds ? p.AddServerIds() : null;
            sql.Append("AND   ").Append(ServerScope(string.Empty, scopeParam, unregisteredParam, authorizedParam, serverIdsParam)).Append('\n');
        }

        sql.Append("ORDER BY server_name, collection_time DESC");

        return new ComposeCompiled(sql.ToString(), p.Parameters, ComposeRoute.Raw)
        {
            ServerIdsParameter = p.ServerIds,
            ServerScopeNames = p.ServerIds is null ? null : context.Servers,
        };
    }

    /// <summary>
    /// One <see cref="ServerClock"/> per server from the rows of <see cref="CompileServerClockRead"/>, through
    /// <see cref="ServerClock.Resolve"/>: the zone where the server reports one (SQL Server 2022 and later) and
    /// it resolves on this machine, else the fixed offset. Servers with the same zone and offset share one
    /// clock, so <see cref="ServerLocalRanges"/> works each distinct clock out once.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, ServerClock>> ReadServerClocksAsync(
        DbDataReader reader, CancellationToken cancellationToken)
    {
        if (reader is null)
        {
            throw new ArgumentNullException(nameof(reader));
        }

        var clocks = new Dictionary<string, ServerClock>(StringComparer.Ordinal);
        var shared = new Dictionary<(string?, int), ServerClock>();
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(2))
            {
                continue;
            }

            var key = (reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetInt32(2));
            if (!shared.TryGetValue(key, out var clock))
            {
                clock = ServerClock.Resolve(key.Item1, key.Item2);
                shared[key] = clock;
            }

            clocks[reader.GetString(0)] = clock;
        }

        return clocks;
    }

    /// <summary>One stretch of a server's local time over which <see cref="ServerClock.ToUtc"/> subtracts one
    /// offset: <c>[LocalFrom, LocalTo)</c>.</summary>
    internal readonly record struct ServerLocalRange(string ServerName, DateTime LocalFrom, DateTime LocalTo, int UtcOffsetMinutes);

    /// <summary>
    /// Every server's clock as stretches of its local time, each with the ONE offset
    /// <see cref="ServerClock.ToUtc"/> subtracts across it (#4821), in server-name order. A zone gets a new
    /// stretch at each daylight saving change; a fixed offset gets one stretch.
    ///
    /// <para>Each stretch boundary is where <see cref="ServerClock.ToUtc"/> itself changes offset, found by
    /// stepping a day at a time and halving to the tick, so the stretches reproduce it exactly, including the
    /// repeated hour (first occurrence) and the skipped hour (read forward by the gap). Stepping a day at a
    /// time would miss two changes less than a day apart; no zone has them.</para>
    ///
    /// <para>The stretches cover <c>[start - 1 day, end + 1 day)</c> of local time. No zone is more than 14
    /// hours from UTC, so that holds every local time that can land in the window; a row outside it matches
    /// no stretch and falls back to UTC, which leaves it outside the window as well.</para>
    /// </summary>
    internal static IReadOnlyList<ServerLocalRange> ServerLocalRanges(
        IReadOnlyDictionary<string, ServerClock> serverClocks, DateTime startUtc, DateTime endUtc)
    {
        var from = ShiftDays(startUtc, -1);
        var to = ShiftDays(endUtc, 1);
        var byClock = new Dictionary<ServerClock, List<(DateTime From, DateTime To, int Offset)>>();
        var ranges = new List<ServerLocalRange>();
        foreach (var (server, clock) in serverClocks.OrderBy(c => c.Key, StringComparer.Ordinal))
        {
            if (!byClock.TryGetValue(clock, out var stretches))
            {
                stretches = Stretches(clock, from, to);
                byClock[clock] = stretches;
            }

            foreach (var (stretchFrom, stretchTo, offset) in stretches)
            {
                ranges.Add(new ServerLocalRange(server, stretchFrom, stretchTo, offset));
            }
        }

        return ranges;
    }

    private static List<(DateTime From, DateTime To, int Offset)> Stretches(ServerClock clock, DateTime from, DateTime to)
    {
        var stretches = new List<(DateTime, DateTime, int)>();
        var stretchFrom = from;
        var offset = LocalOffsetMinutes(clock, from);
        var probe = from;
        while (probe < to)
        {
            var next = to - probe > TimeSpan.FromDays(1) ? probe.AddDays(1) : to;
            if (LocalOffsetMinutes(clock, next) == offset)
            {
                probe = next;
                continue;
            }

            /* The first tick in (probe, next] on the new offset. */
            long before = probe.Ticks, after = next.Ticks;
            while (after - before > 1)
            {
                var middle = before + (after - before) / 2;
                if (LocalOffsetMinutes(clock, new DateTime(middle, DateTimeKind.Unspecified)) == offset)
                {
                    before = middle;
                }
                else
                {
                    after = middle;
                }
            }

            var change = new DateTime(after, DateTimeKind.Unspecified);
            stretches.Add((stretchFrom, change, offset));
            stretchFrom = change;
            offset = LocalOffsetMinutes(clock, change);
            probe = change;
        }

        if (stretchFrom < to)
        {
            stretches.Add((stretchFrom, to, offset));
        }

        return stretches;
    }

    /// <summary>The offset <see cref="ServerClock.ToUtc"/> subtracts from this local time, in minutes.</summary>
    private static int LocalOffsetMinutes(ServerClock clock, DateTime local) =>
        (int)((local.Ticks - clock.ToUtc(local).Ticks) / TimeSpan.TicksPerMinute);

    /// <summary>A naive time moved by whole days, held at the ends of the calendar instead of throwing.</summary>
    private static DateTime ShiftDays(DateTime value, int days) =>
        new(Math.Clamp(value.Ticks + (days * TimeSpan.TicksPerDay), DateTime.MinValue.Ticks, DateTime.MaxValue.Ticks), DateTimeKind.Unspecified);

    /// <summary>The <see cref="ServerLocalRanges"/> stretches as bound arrays, joined in for a
    /// <see cref="AnnotationClockFrame.ServerLocal"/> source on the row's server AND its own local time, so
    /// each row takes the offset in force on its own date. Every value is bound and every identifier is a
    /// compiler constant. The stretches do not overlap, so a row joins at most one and no row is repeated.</summary>
    private static string ServerLocalRangeJoin(ParamList p, string timeColumn, IReadOnlyList<ServerLocalRange> ranges)
    {
        var servers = p.AddTextArray(ranges.Select(r => r.ServerName).ToArray());
        var localFrom = p.AddTimestampArray(ranges.Select(r => r.LocalFrom).ToArray());
        var localTo = p.AddTimestampArray(ranges.Select(r => r.LocalTo).ToArray());
        var offsets = p.AddIntArray(ranges.Select(r => r.UtcOffsetMinutes).ToArray());

        return "LEFT JOIN unnest(" + servers + "::text[], " + localFrom + "::timestamp[], " + localTo + "::timestamp[], "
            + offsets + "::integer[]) AS o(server_name, local_from, local_to, utc_offset_minutes)\n"
            + "        ON  o.server_name = " + FactAlias + ".server_name\n"
            + "        AND " + FactAlias + "." + timeColumn + " >= o.local_from\n"
            + "        AND " + FactAlias + "." + timeColumn + " < o.local_to\n";
    }

    /// <summary>Compiles one annotation source into its bounded, catalog-only, schema-qualified event query:
    /// <c>SELECT &lt;ts&gt; AS ts, f.&lt;labelCol&gt; AS label FROM collect.&lt;table&gt; AS f WHERE
    /// &lt;ts&gt; BETWEEN $1 AND $2 [AND f.server_id = ANY(ARRAY(SELECT ... WHERE server_name = ANY($3)))] ORDER BY ts LIMIT
    /// &lt;MaxAnnotationEvents&gt;</c>. Every identifier is a catalog constant; every value is bound.
    ///
    /// <para><c>&lt;ts&gt;</c> is the bare <c>f.&lt;timeCol&gt;</c> for a UTC source and the de-skewed
    /// <c>f.&lt;timeCol&gt; - make_interval(mins =&gt; COALESCE(o.utc_offset_minutes, 0))</c> for a
    /// <see cref="AnnotationClockFrame.ServerLocal"/> one, and the SAME expression both returns and bounds —
    /// the measure query it decorates buckets on naive-UTC <c>collection_time</c>, so a server-local marker
    /// would be selected from the wrong slice and drawn at the wrong x-position. <c>o</c> is
    /// <see cref="ServerLocalRangeJoin"/>: the offset in force at the row's own local time (#4821), where it
    /// used to be the server's one newest offset, which put a marker from before the last daylight saving
    /// change an hour off. <c>LEFT JOIN</c> with <c>COALESCE(..., 0)</c> keeps a server whose
    /// <c>server_properties</c> has not been collected yet: treating its clock as UTC is the same fallback the
    /// reader-side de-skews take, and it beats dropping the server's markers with no explanation.</para></summary>
    private static ComposeCompiled CompileAnnotation(
        ComposeAnnotationSource source, ComposeRunContext context, IReadOnlyDictionary<string, ServerClock> serverClocks)
    {
        var p = new ParamList();
        var startParam = p.AddTimestamp(context.StartUtc);
        var endParam = p.AddTimestamp(context.EndUtc);
        var hasServerScope = context.Servers is { Count: > 0 } || context.AuthorizedServerIds is not null;
        var namesScoped = context.Servers is { Count: > 0 };
        var serverScopeParam = namesScoped && !context.ScopeByResolvedIds ? p.AddTextArray(context.Servers!) : null;
        var authorizedParam = context.AuthorizedServerIds is not null ? p.AddIntArray(context.AuthorizedServerIds) : null;
        var unregisteredParam = hasServerScope && context.UnregisteredServers is { Count: > 0 } ? p.AddTextArray(context.UnregisteredServers) : null;
        var serverIdsParam = namesScoped && context.ScopeByResolvedIds ? p.AddServerIds() : null;
        var serverLocal = source.Frame == AnnotationClockFrame.ServerLocal;

        var ts = serverLocal
            ? $"{FactAlias}.{source.TimeColumn} - make_interval(mins => COALESCE(o.utc_offset_minutes, 0))"
            : $"{FactAlias}.{source.TimeColumn}";

        var sql = new StringBuilder();
        sql.Append("SELECT ").Append(ts).Append(" AS ts, ")
            .Append(FactAlias).Append('.').Append(source.LabelColumn).Append(" AS label\n");
        sql.Append("FROM ").Append(PgSchemaGenerator.CollectSchema).Append('.').Append(source.SourceTable)
            .Append(" AS ").Append(FactAlias).Append('\n');
        if (serverLocal)
        {
            var ranges = ServerLocalRanges(serverClocks, context.StartUtc, context.EndUtc);
            sql.Append("      ").Append(ServerLocalRangeJoin(p, source.TimeColumn, ranges));
        }

        sql.Append("WHERE ").Append(ts).Append(" >= ").Append(startParam).Append('\n');
        sql.Append("  AND ").Append(ts).Append(" <= ").Append(endParam).Append('\n');
        if (hasServerScope)
        {
            sql.Append("  AND ").Append(ServerScope($"{FactAlias}.", serverScopeParam, unregisteredParam, authorizedParam, serverIdsParam)).Append('\n');
        }

        sql.Append("ORDER BY ts\n");
        sql.Append("LIMIT ").Append(ComposeLimits.MaxAnnotationEvents);

        return new ComposeCompiled(sql.ToString(), p.Parameters, ComposeRoute.Raw)
        {
            ServerIdsParameter = p.ServerIds,
            ServerScopeNames = p.ServerIds is null ? null : context.Servers,
        };
    }

    /// <summary>The qualified reference for a dimension column: <c>f.</c> for a fact column; for a
    /// module-join dimension, the <c>m.</c> column with its NULL misses FOLDED (#2737) — never the bare
    /// joined column.
    ///
    /// <para>The module LEFT JOIN misses every ad-hoc statement, and a bare <c>m.object_name</c> made
    /// those NULLs the dimension's value: <c>GROUP BY</c> collapsed all ad-hoc SQL into one null-named
    /// row, <c>neq</c> (<c>&lt;&gt; ALL</c>) silently excluded the whole ad-hoc population, and nothing
    /// could filter TO it. Folding here — the ONE place both the grouped expression and every filter
    /// compile through — gives the dimension a never-NULL value with ordinary text semantics for every
    /// operator: <c>neq 'X'</c> now INCLUDES ad-hoc rows ("everything except X" means the rest of the
    /// workload, not "every other procedure"), <c>eq/neq AdHocLabel</c> select/exclude the bucket
    /// explicitly, and LIKE patterns match the label like any other value. The fallback is the
    /// dimension's own <c>FallbackColumn</c> when declared (<c>statement</c> → per-hash identity), else
    /// the AdHocLabel sentinel — a compile-time catalog constant emitted as a literal, never a caller
    /// string.</para></summary>
    private static string ColumnRef(ComposeDimension dimension)
    {
        if (!dimension.ViaModuleJoin)
        {
            return FactAlias + "." + dimension.Column;
        }

        var fallback = dimension.FallbackColumn is not null
            ? FactAlias + "." + dimension.FallbackColumn
            : "'" + MeasureCatalog.AdHocLabel + "'";
        return $"COALESCE({ModuleAlias}.{dimension.Column}, {fallback})";
    }

    /// <summary>The expression a dimension GROUPS on: <see cref="ColumnRef"/>, trimmed for a
    /// <see cref="ComposeDimension.TrailingSpaceHistory"/> dimension so both stored spellings of a wait name are
    /// one group under the clean name. Filters never use it: they keep the column bare and widen the value
    /// instead (<see cref="BuildFilterClause"/>).</summary>
    private static string GroupRef(ComposeDimension dimension) =>
        dimension.TrailingSpaceHistory ? $"rtrim({ColumnRef(dimension)})" : ColumnRef(dimension);

    /// <summary>The coarser of two buckets (None &lt; Minute &lt; Hour &lt; Day) — clamps a display grain up to a
    /// CAGG tier's own grain, since a rollup can never be rendered finer than it was materialized.</summary>
    private static ComposeTimeBucket CoarserBucket(ComposeTimeBucket a, ComposeTimeBucket b) =>
        (ComposeTimeBucket)Math.Max((int)a, (int)b);

    /// <summary>Builds the <c>value</c> expression: the archetype/kind-gated aggregate, cast to double, then
    /// scaled by the requested unit's conversion factor (a compile-time family constant). Parameterized on
    /// (measure, aggregate, unit) rather than the whole plan (#1606) so the overlay's <c>value2</c> compiles
    /// through the SAME expression builder — the two can never drift. Binds ZERO parameters (the percentile
    /// and unit factors are literals), so a second call cannot shift the $n order.</summary>
    private static string BuildValueExpr(ComposeMeasure measure, ComposeAggregate aggregate, string unit, ComposeRoute route)
    {
        /* A CAGG route reads the pre-aggregated rollup columns instead of the raw delta (the route gate guarantees
           the measure + aggregate is remappable — CanRemap); unit-scaled exactly like the raw paths below. */
        if (route.IsCagg)
        {
            return ApplyUnitConversion(
                ComposeCaggValueMapper.BuildCaggNativeExpr(measure, aggregate), measure.UnitFamily, measure.NativeUnit, unit);
        }

        if (measure.Kind == MeasureKind.Ratio)
        {
            string native;
            if (measure.RatioMode == MeasureRatioMode.Weighted)
            {
                /* Weighted mode (a pre-aggregated per-interval average weighted by its execution count): the
                   execution-weighted mean SUM(value * weight) / NULLIF(SUM(weight), 0) across intervals — the
                   correct average of averages (design §2), not a plain avg-of-avgs. Both operands are raw source
                   columns, not numerator/denominator measures. */
                native = $"(CAST(SUM({FactAlias}.{measure.WeightedValueColumn} * {FactAlias}.{measure.WeightColumn}) AS double precision) " +
                         $"/ NULLIF(SUM({FactAlias}.{measure.WeightColumn}), 0))";
            }
            else if (measure.RatioMode == MeasureRatioMode.WeightedSum)
            {
                /* WeightedSum (#2732): the Weighted numerator with no denominator — SUM(value * weight) is the
                   window TOTAL, because avg * execution_count is each interval's total consumption. No NULLIF:
                   there is no division, and SUM over zero rows is already NULL. */
                native = $"CAST(SUM({FactAlias}.{measure.WeightedValueColumn} * {FactAlias}.{measure.WeightColumn}) AS double precision)";
            }
            else
            {
                var numerator = MeasureCatalog.Measure(measure.NumeratorKey)!;
                var denominator = MeasureCatalog.Measure(measure.DenominatorKey)!;
                /* Sum mode (cumulative/delta operands): SUM(delta) / NULLIF(SUM(delta), 0). Avg mode (gauge operands,
                   whose AggregationColumn is null — a gauge is never summable): AVG(col) / NULLIF(AVG(col), 0). */
                native = measure.RatioMode == MeasureRatioMode.Avg
                    ? $"(CAST(AVG({FactAlias}.{numerator.Column}) AS double precision) " +
                      $"/ NULLIF(AVG({FactAlias}.{denominator.Column}), 0))"
                    : $"(CAST(SUM({FactAlias}.{numerator.AggregationColumn}) AS double precision) " +
                      $"/ NULLIF(SUM({FactAlias}.{denominator.AggregationColumn}), 0))";
            }

            return ApplyUnitConversion(native, measure.UnitFamily, measure.NativeUnit, unit);
        }

        /* COUNT is a plain, unitless row count. */
        if (aggregate == ComposeAggregate.Count)
        {
            return "CAST(COUNT(*) AS double precision)";
        }

        /* The aggregated column: the delta for a cumulative counter, the column itself otherwise. */
        var aggColumn = measure.Archetype == MeasureArchetype.Cumulative ? measure.DeltaColumn! : measure.Column!;
        var qualified = FactAlias + "." + aggColumn;
        var measured = MeasuredDeltaFilter(measure);

        var nativeExpr = aggregate switch
        {
            ComposeAggregate.Sum => $"CAST(SUM({qualified}){measured} AS double precision)",
            ComposeAggregate.Avg => $"CAST(AVG({qualified}){measured} AS double precision)",
            ComposeAggregate.Min => $"CAST(MIN({qualified}){measured} AS double precision)",
            ComposeAggregate.Max => $"CAST(MAX({qualified}){measured} AS double precision)",
            ComposeAggregate.PercentileCont =>
                $"percentile_cont({FormatDouble(ComposeLimits.DefaultPercentile)}) WITHIN GROUP (ORDER BY {qualified})",
            _ => throw new InvalidOperationException($"Unhandled aggregate {aggregate}"),
        };

        return ApplyUnitConversion(nativeExpr, measure.UnitFamily, measure.NativeUnit, unit);
    }

    /// <summary>
    /// The predicate every row's <c>sample_interval_seconds</c> must pass before its delta joins an aggregate
    /// (#3653, the Compose Cumulative-archetype item; #2234 / #3540 for the contract it enforces). Emitted as
    /// the aggregate's own <c>FILTER (WHERE …)</c> clause — parameter-free, so it cannot shift the $n order the
    /// filter clauses bind in.
    /// </summary>
    private const string MeasuredDeltaPredicate = "sample_interval_seconds IS DISTINCT FROM 0";

    /// <summary>
    /// The <c>FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0)</c> clause a raw-tier aggregate over a
    /// per-interval DELTA column carries, or the empty string when the measure is not one.
    ///
    /// <para><b>Why a row filter at all.</b> A delta-family collector stores, beside every row's <c>delta_*</c>
    /// columns, the interval those deltas were measured over — and stores <c>0</c> for a row it could NOT
    /// difference (first sighting, counter reset, a gap past the delta policy; in practice a service restart),
    /// with a <c>0</c> delta beside it. That pair is a marker meaning "nothing knowable", not a measurement of
    /// nothing (the #2234 contract: 0 is the unknowable marker, NULL a pre-upgrade row, <c>n</c> measured).
    /// <c>SUM(delta)</c> is indifferent to it (adding 0), but <c>AVG(delta)</c> averaged the marker in as a
    /// measured zero — a per-sample mean dragged toward 0 by every restart in the window — and <c>MIN(delta)</c>
    /// read 0 at exactly the sample that measured nothing, every time a restart sat inside the window. The
    /// rest of the read layer already excludes the marker (<c>NULLIF(sample_interval_seconds, 0)</c> in the
    /// rate reads, <c>IS DISTINCT FROM 0</c> in the file-IO and PG trend aggregates); since V128 all ten
    /// delta families carry the column, so the Compose compiler can say it once for every delta aggregate.</para>
    ///
    /// <para><b>Which measures.</b> Any scalar measure whose aggregated column is a per-interval delta on a
    /// source that stores the interval: the <see cref="MeasureArchetype.Cumulative"/> measures (their
    /// <c>DeltaColumn</c> is the delta) and the <see cref="MeasureArchetype.Delta"/> measures that read a
    /// <c>delta_*</c> column as a first-class measure on the SAME tables (<c>wait_time_delta_ms</c> compiles to
    /// the very column <c>wait_time_ms</c> does — filtering one and not the other would have two names for one
    /// column disagree about one row). "Stores the interval" is <see cref="CollectorDeltaCalculator.IsDeltaFamily"/>
    /// — the collector set the delta calculator stamps, which <c>DeltaFamilyIntervalColumnTests</c> pins carries
    /// <c>sample_interval_seconds</c> in both directions — rather than a second list here that could drift from
    /// it. Query Store's <c>qs_executions</c> is a Delta measure on a table OUTSIDE that set (a per-interval
    /// snapshot with no interval column), so it compiles unfiltered, as it must: naming an absent column fails
    /// at parse time. Gauges, PerEvent columns, ratios and <c>COUNT(*)</c> are untouched — a gauge read at a
    /// restart pass is a real reading, and a row is a row.</para>
    ///
    /// <para><b>Why the aggregate's FILTER and not the statement's WHERE.</b> One compiled statement aggregates
    /// its primary measure and its overlay (#1606) over the SAME fact rows, and a Cumulative primary can sit
    /// beside a Gauge overlay on one table (<c>memory_grant_stats</c>: <c>grant_timeouts</c> beside
    /// <c>grant_waiters</c>). A WHERE would drop the restart row from BOTH — the gauge's valid reading with the
    /// delta's marker — and a Gauge primary beside a Cumulative overlay would filter neither. The FILTER clause
    /// is scoped to the one aggregate whose column the marker poisons, and the RankedTimeSeries rank CTE
    /// inherits it through the same expression builder, so membership is ranked over measured rows only.</para>
    ///
    /// <para><b>Raw tier only.</b> A CAGG route reads pre-aggregated <c>_sum</c>/<c>_min</c>/<c>_max</c> columns
    /// through <see cref="ComposeCaggValueMapper"/>; the row is gone by then, and excluding the marker from a
    /// continuous aggregate is the aggregate definition's job (#3653's A6 item: a new aggregate with the
    /// predicate baked in, because a CAGG cannot be altered in place).</para>
    /// </summary>
    private static string MeasuredDeltaFilter(ComposeMeasure measure)
    {
        var aggregatesADelta = measure.Archetype switch
        {
            MeasureArchetype.Cumulative => true,
            MeasureArchetype.Delta => true,
            _ => false,
        };

        return aggregatesADelta && CollectorDeltaCalculator.IsDeltaFamily(measure.SourceTable)
            ? $" FILTER (WHERE {FactAlias}.{MeasuredDeltaPredicate})"
            : "";
    }

    /* ───────────────────────── the Query Store stamp route (#5582 part 3) ───────────────────────── */

    private const string StampTable = "query_store_compose_stamp";
    private const string StampBuiltTable = "query_store_compose_stamp_built";
    private const string FleetTable = "query_store_compose_fleet";

    /// <summary>The rollup column for <paramref name="partialExpression"/> (the partial's fact-form text, for example
    /// <c>SUM(f.execution_count)</c>), or null when the rollup does not hold it, in which case the panel compiles the wide-table
    /// text. Reads <see cref="QueryStoreComposeStamp.PartialColumnMap"/>, the one map the builder, the V173 DDL and this compiler
    /// share (#5582). <c>COUNT(*)</c> is the rollup's <c>wide_rows</c>.</summary>
    internal static string? StampColumnFor(string partialExpression) =>
        QueryStoreComposeStamp.ColumnFor(partialExpression)?.Column;

    /// <summary>The columns of the fact relation a stamp-mode panel may name: the rollup's key (the registry's name rides the
    /// join). A group or filter on anything else compiles the wide-table text.</summary>
    private static readonly string[] s_stampDimensionColumns = { "server_name", "database_name", "module_name", "query_hash" };

    /// <summary>What a stamp-mode compile reads: the rollup columns (once each), and the primary and overlay values as the
    /// combine form over them.</summary>
    private sealed record StampPlan(IReadOnlyList<StampPartial> Partials, string PrimaryValue, string? OverlayValue);

    /// <summary>The names the stamp relation is spelled with: its partial columns, the bound <c>$stampThrough</c>, and the server
    /// scope predicate over the fact alias <c>f</c>, and the same scope over the ledger alias <c>b</c> (null for the fleet).</summary>
    private sealed record StampRelation(IReadOnlyList<StampPartial> Partials, string ThroughParam, string? ScopeSql, string? LedgerScopeSql, bool Fleet = false);

    /// <summary>
    /// Whether this compile reads the Query Store rollup (#5582 part 3), and the combine-form values it reads it with. Null (the
    /// wide-table text, unchanged) unless ALL of these hold: the run is the Query Store wide route (not a rollup tier, not the
    /// hourly-raw-edges route, no module join); the runner supplied a <see cref="ComposeRunContext.QueryStoreStampThrough"/> later
    /// than the wide read's start (the later of the window start and <see cref="ComposeRunContext.QueryStoreWideStart"/>); every
    /// group and filter column is one the rollup keeps; and every partial the primary measure (and the overlay, if any) needs
    /// has a rollup column (<paramref name="stampColumns"/>), which also rules out an aggregate that does not decompose.
    /// </summary>
    private static StampPlan? TryPlanStamp(PanelPlan plan, ComposeRoute route, ComposeRunContext context, Func<string, string?> stampColumns)
    {
        if (!context.QueryStoreWideEligible
            || context.QueryStoreStampThrough is not DateTime through
            || route.IsCagg
            || route.Tier == ComposeSourceTier.HourlyRawEdges
            || plan.UsesModuleJoin
            || !string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal))
        {
            return null;
        }

        var wideStart = context.QueryStoreWideStart is DateTime start && start > context.StartUtc ? start : context.StartUtc;
        if (through <= wideStart)
        {
            return null;
        }

        foreach (var dimension in plan.GroupBy.Concat(plan.Filters.Select(f => f.Dimension)))
        {
            if (dimension.ViaModuleJoin || dimension.TrailingSpaceHistory
                || !s_stampDimensionColumns.Contains(dimension.Column, StringComparer.Ordinal))
            {
                return null;
            }
        }

        var partials = new PartialColumns(stampColumns, direct: true);
        var primary = TryBuildPartialValueExpr(plan.Measure, plan.Aggregate, plan.Unit, partials);
        if (primary is null)
        {
            return null;
        }

        string? overlayValue = null;
        if (plan.Overlay is ComposeOverlay overlay)
        {
            if (!string.Equals(overlay.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal))
            {
                return null;
            }

            overlayValue = TryBuildPartialValueExpr(overlay.Measure, overlay.Aggregate, overlay.Unit, partials);
            if (overlayValue is null)
            {
                return null;
            }
        }

        return partials.Unmapped || partials.Stamped.Count == 0 ? null : new StampPlan(partials.Stamped, primary, overlayValue);
    }

    /// <summary>
    /// The route <see cref="Compile"/> reads a panel's fact rows from, before the hourly-raw-edges swap: the router's answer
    /// (<see cref="ComposeSourceRouter.Resolve"/>), dropped to raw when either value expression cannot be remapped to the rollup's
    /// columns. One route serves BOTH value expressions: if either cannot remap, the whole panel reads raw (#1606: the overlay AND-gate).
    /// The runner asks this before it decides how to size a Query Store read (#6807), so it never sizes a table the compile will not read.
    /// </summary>
    internal static ComposeRoute ResolveFactRoute(
        PanelPlan plan, DateTime nowUtc, DateTime windowStartUtc, RollupAvailability rollups, RollupCoverage coverage)
    {
        var route = ComposeSourceRouter.Resolve(plan, nowUtc, windowStartUtc, rollups, coverage);
        if (route.IsCagg
            && (!ComposeCaggValueMapper.CanRemap(plan.Measure, plan.Aggregate)
                || (plan.Overlay is ComposeOverlay o && !ComposeCaggValueMapper.CanRemap(o.Measure, o.Aggregate))))
        {
            return ComposeRoute.Raw;
        }

        return route;
    }

    /// <summary>
    /// Whether arm 1 of a stamp-mode compile reads the fleet rollup (<see cref="QueryStoreComposeStamp.FleetTable"/>, V239, #7146) in place of
    /// the stamp (the caller has already established that the compile is a stamp plan, so every measure is read from the stamp's partials).
    /// All of these hold: the store has the table (<see cref="ComposeRunContext.QueryStoreFleetReady"/>); no server scope; no server on the
    /// raw route; no filter of any kind (server, database, module, tag, hash); and the only grouping column is <c>query_hash</c> or none,
    /// because the fleet table keeps no server, database or module. The per-hour validity check is in the statement itself
    /// (<see cref="BuildStampRelation"/>), so it is decided for the hours the read really takes. The two-argument overload (#7285) asks
    /// the same of the runner's context, so the size guard counts the fleet hours only for a panel whose text really reads the table.
    /// </summary>
    internal static bool ReadsFleetRollup(PanelPlan plan, ComposeRunContext context) =>
        ReadsFleetRollup(plan, context, context.Servers is { Count: > 0 },
            context.QueryStoreWideEligible
            && context.QueryStoreRawServerIds is { Count: > 0 }
            && string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal));

    private static bool ReadsFleetRollup(PanelPlan plan, ComposeRunContext context, bool hasServerScope, bool hasRawServers) =>
        context.QueryStoreFleetReady
        && !hasServerScope
        && !hasRawServers
        && plan.Filters.Count == 0
        && plan.GroupBy.All(d => string.Equals(d.Column, "query_hash", StringComparison.Ordinal));

    /// <summary>
    /// The second sort of a top-N rank (#7146): the group key columns, ascending, after <c>value DESC NULLS LAST</c>. Without it, several groups that
    /// tie at the Nth value left the choice of members to the plan, so the fleet path, the stamp path and two runs of the same path could keep
    /// different members. The names are the select list's own aliases, so the tie-break is the same on every route. Empty when there is no grouping.
    /// </summary>
    private static string RankTieBreak(PanelPlan plan) =>
        plan.GroupBy.Count == 0 ? string.Empty : ", " + string.Join(", ", plan.GroupBy.Select(d => d.Name));

    /// <summary>Whether <see cref="Compile"/> would read the Query Store rollup for this panel and context (#5582 part 3). The runner asks
    /// before the guard, so the guard weights the rollup hours only for a panel whose text really reads them: a panel the rollup cannot
    /// serve (a partial with no rollup column, a module-join group) compiles to the wide-table text and counts every hour at 1.0.</summary>
    internal static bool ReadsStampRollup(PanelPlan plan, ComposeRunContext context) =>
        TryPlanStamp(plan, ComposeSourceRouter.Resolve(plan, context.NowUtc, context.StartUtc, context.Rollups, context.Coverage), context, StampColumnFor) is not null;

    /// <summary>One wide row as the partial <paramref name="partial"/> would be over just that row (the stale and tail arms):
    /// the count is 1, a sum is the value as numeric, a count of a column is whether it is non-NULL, and the minimum and the
    /// maximum are the value. Combining these over any set of rows gives the aggregate over those rows, exactly.</summary>
    private static string PerRowPartial(StampPartial partial) => partial.Kind switch
    {
        PartialKind.CountStar => "1",
        PartialKind.Sum => $"CAST({partial.Operand!(FactAlias)} AS numeric)",
        PartialKind.Count => $"CAST(({partial.Operand!(FactAlias)} IS NOT NULL) AS integer)",
        _ => partial.Operand!(FactAlias),
    };

    /// <summary>
    /// The stamp-mode fact relation (#5582 part 3): ONE FROM item of partial rows with one column list (server_id, the three
    /// dimensions, collection_time, server_name, then the partial columns), in three <c>UNION ALL</c> arms that together cover
    /// <c>[wideStart, end]</c> exactly once:
    /// <list type="number">
    /// <item><b>rollup</b>: the rollup's rows in <c>[wideStart, $stampThrough)</c> of hours whose (server, hour) was built and has had no
    /// late write since (<c>built_seq = late_seq</c>, a semi-join on the build ledger);</item>
    /// <item><b>stale</b>: for each hour of <c>[date_trunc('hour', wideStart), $stampThrough)</c> that has a ledger pair whose build is behind its
    /// late writes (<c>built_seq IS DISTINCT FROM late_seq</c>), the wide rows of those servers in that hour inside the same bounds, each as
    /// the partials of the one row (<c>CROSS JOIN LATERAL</c> over the stale hours, with <c>server_id = ANY(...)</c>: the wide table is probed once
    /// per stale HOUR, not once per pair, #7762). A stale pair no longer ends the rollup at its hour: the rollup arm leaves exactly the stale pairs
    /// out and this arm reads exactly them, so every row is read once whatever <c>$stampThrough</c> is;</item>
    /// <item><b>tail</b>: the wide rows from <c>$stampThrough</c> (never the window start) through the window end, as partials.</item>
    /// </list>
    /// Every arm applies the server scope and the pushable dimension filters, over the registry join <c>s</c> and the fact-row alias
    /// <c>f</c>, so the outer query's own WHERE finds nothing left to remove. The outer query keeps its window predicate as before.
    /// </summary>
    private static string BuildStampRelation(
        StampRelation stamp, string wideStartParam, string endParam, IReadOnlyList<string>? dimensionFilters,
        string? rawRelation = null, string? startParam = null, string? factScopeSql = null)
    {
        var schema = PgSchemaGenerator.CollectSchema;
        var through = stamp.ThroughParam;
        var wide = $"{schema}.query_store_interval_wide";
        var servers = $"{schema}.servers";
        var built = $"{schema}.{StampBuiltTable}";
        const string Head = "f.server_id, f.database_name, f.module_name, f.query_hash, f.collection_time, s.server_name";

        var scopeAndFilters = (stamp.ScopeSql is null ? string.Empty : " AND " + stamp.ScopeSql)
            + string.Concat((dimensionFilters ?? Array.Empty<string>()).Select(c => " AND " + c.Replace("f.server_name", "s.server_name", StringComparison.Ordinal)));
        var rollupPartials = string.Concat(stamp.Partials.Select(x => $", f.{x.Column}"));
        var rowPartials = string.Concat(stamp.Partials.Select(x => $", {PerRowPartial(x)} AS {x.Column}"));

        var rollup = $"SELECT {Head}{rollupPartials} FROM {schema}.{StampTable} AS f JOIN {servers} AS s ON s.server_id = f.server_id "
            + $"WHERE f.collection_time >= {wideStartParam} AND f.collection_time < {through} "
            + $"AND EXISTS (SELECT 1 FROM {built} AS b WHERE b.server_id = f.server_id AND b.hour = date_trunc('hour', f.collection_time) AND b.built_seq = b.late_seq)"
            + scopeAndFilters;

        /* #7146: the fleet read. Arm 1 takes an hour's rows from the fleet table when NO pair of that hour is unfit for it, and from the
           stamp, as above, when one is. A pair is unfit when its build is behind its late writes (the stamp path reads that pair from the
           wide table in the stale arm), when the fleet table was not built against its current late_seq (fleet_built_seq: NULL on every hour
           built before V239 until the ordinary tick rebuilds it, so those hours are never read from a table that does not hold them). A removed
           server needs no clause: removal flips is_enabled and deletes no registry, stamp, ledger or fleet row, so both paths keep its history
           alike. An hour with no ledger row at all is not read from the fleet table either, as the stamp reads nothing of it (rows left by a build that retired the hour). The check is per hour, so one bad pair costs that hour the stamp path and no other. The hours it sends to the stamp are driven from the ledger,
           by a lateral probe behind an optimisation fence as the stale arm is, so a store with no unfit pair reads no stamp rows at all.
           The fleet arm names the same columns as the others; the three it has no value for are NULL, which no group, filter or measure of a
           fleet-eligible panel reads. */
        if (stamp.Fleet)
        {
            string Unfit(string alias) =>
                $"({alias}.built_seq IS DISTINCT FROM {alias}.late_seq OR {alias}.fleet_built_seq IS DISTINCT FROM {alias}.late_seq)";
            var fleetRows = $"SELECT CAST(NULL AS integer) AS server_id, CAST(NULL AS text) AS database_name, CAST(NULL AS text) AS module_name, f.query_hash, f.collection_time, CAST(NULL AS text) AS server_name{rollupPartials} "
                + $"FROM {schema}.{FleetTable} AS f "
                + $"WHERE f.collection_time >= {wideStartParam} AND f.collection_time < {through} "
                + $"AND EXISTS (SELECT 1 FROM {built} AS y WHERE y.hour = date_trunc('hour', f.collection_time)) "
                + $"AND NOT EXISTS (SELECT 1 FROM {built} AS x WHERE x.hour = date_trunc('hour', f.collection_time) AND {Unfit("x")})";
            var unfitHoursRollup = $"SELECT {Head}{rollupPartials} FROM "
                + $"(SELECT DISTINCT x.hour FROM {built} AS x WHERE x.hour >= date_trunc('hour', {wideStartParam}) AND x.hour < {through} AND {Unfit("x")}) AS ih "
                + $"CROSS JOIN LATERAL (SELECT st.* FROM {schema}.{StampTable} AS st WHERE st.collection_time >= ih.hour AND st.collection_time < ih.hour + interval '1 hour' "
                + $"AND st.collection_time >= {wideStartParam} AND st.collection_time < {through} "
                + $"AND EXISTS (SELECT 1 FROM {built} AS b WHERE b.server_id = st.server_id AND b.hour = ih.hour AND b.built_seq = b.late_seq) OFFSET 0) AS f "
                + $"JOIN {servers} AS s ON s.server_id = f.server_id";
            rollup = $"{fleetRows} UNION ALL {unfitHoursRollup}";
        }

        /* OFFSET 0 is an optimisation fence (#5582 part 3, found on a live plan): without it the planner pulls the lateral subquery up
           into a plain join and may start from the wide table, scanning every wide row of the window and probing the ledger once per
           row, which is the read this rollup exists to avoid. With it the ledger's stale pairs drive, and the wide table is probed once
           per stale pair, so no stale pair means no wide read at all. */
        /* #7762: one probe per stale HOUR, with the hour's stale servers in an array, not one per stale pair. At 210 servers a late write that touches many
           servers of one hour made one wide-table probe per server; the array probe is one per hour, and it reads the same rows. */
        var stale = $"SELECT {Head}{rowPartials} FROM "
            + $"(SELECT b.hour, array_agg(b.server_id) AS server_ids FROM {built} AS b "
            + $"WHERE b.hour >= date_trunc('hour', {wideStartParam}) AND b.hour < {through} AND b.built_seq IS DISTINCT FROM b.late_seq"
            /* The server scope on the LEDGER row too (#5582 part 3, found on a live plan): spelled only over the fact row it is applied
               after the lateral, so every stale pair of every server cost a wide-table probe and a scoped panel paid for servers it never
               asked about. On b it is applied before the lateral. */
            + (stamp.LedgerScopeSql is null ? string.Empty : " AND " + stamp.LedgerScopeSql)
            + " GROUP BY b.hour) AS sh "
            + $"CROSS JOIN LATERAL (SELECT w.* FROM {wide} AS w WHERE w.server_id = ANY(sh.server_ids) AND w.collection_time >= sh.hour AND w.collection_time < sh.hour + interval '1 hour' "
            + $"AND w.collection_time >= {wideStartParam} AND w.collection_time < {through} OFFSET 0) AS f "
            + $"JOIN {servers} AS s ON s.server_id = f.server_id "
            + $"WHERE TRUE{scopeAndFilters}";

        var tail = $"SELECT {Head}{rowPartials} FROM {wide} AS f JOIN {servers} AS s ON s.server_id = f.server_id "
            + $"WHERE f.collection_time >= {through} AND f.collection_time <= {endParam}"
            + scopeAndFilters;

        /* #6115: a split panel adds a fourth arm, the servers the gate refused, read raw (deduped) as the partials of each row, so the
           outer query combines them with the other three. The three arms above already carry `server_id <> ALL(refused)` in their scope. */
        if (rawRelation is not null)
        {
            var rawScopeAndFilters = (factScopeSql is null ? string.Empty : " AND " + factScopeSql)
                + string.Concat((dimensionFilters ?? Array.Empty<string>()).Select(c => " AND " + c));
            var rawArm = $"SELECT f.server_id, f.database_name, f.module_name, f.query_hash, f.collection_time, f.server_name{rowPartials} FROM {rawRelation} AS f "
                + $"WHERE f.collection_time >= {startParam} AND f.collection_time <= {endParam}"
                + rawScopeAndFilters;
            return $"({rollup} UNION ALL {stale} UNION ALL {tail} UNION ALL {rawArm})";
        }

        return $"({rollup} UNION ALL {stale} UNION ALL {tail})";
    }

    /// <summary>Two server-scope predicates ANDed; null when neither exists, the one that does when only one does.</summary>
    private static string? AndScope(string? first, string? second) =>
        first is null ? second : second is null ? first : first + " AND " + second;

    private enum PartialKind { Sum, Count, CountStar, Min, Max }

    /// <summary>One rollup column a stamp-mode panel reads: its name, what it aggregates, and the operand over a fact alias
    /// (<c>w.execution_count</c>), which the wide arms spell as one row's partial.</summary>
    private sealed record StampPartial(string Column, PartialKind Kind, Func<char, string>? Operand);

    /// <summary>The partial aggregates a single-scan RankedTimeSeries base CTE computes (#5582): each is an aggregate
    /// over fact columns (<c>SUM(f.execution_count)</c>) under a generated name (<c>p0</c>, <c>p1</c>, ...) the rank and the
    /// series re-combine with <c>SUM</c>, <c>MIN</c> or <c>MAX</c>. An expression asked for twice is computed once.
    ///
    /// <para>In stamp mode (#5582 part 3) the fact rows are already partials, so each is read from its rollup column instead
    /// (<paramref name="stampColumns"/> names it): the single-scan base CTE combines that column
    /// (<c>SUM(f.ec_sum)</c>), and the direct form (<paramref name="direct"/>) is referenced as <c>f.ec_sum</c> by the value
    /// expression itself. A partial with no rollup column sets <see cref="Unmapped"/>.</para></summary>
    private sealed class PartialColumns
    {
        private readonly Dictionary<string, string> _nameByExpression = new(StringComparer.Ordinal);
        private readonly Func<string, string?>? _stampColumns;
        private readonly bool _direct;

        public PartialColumns()
        {
            Alias = RankBaseAlias;
        }

        /// <summary>Partials read through <paramref name="alias"/> (the pre-aggregated module join reads them through the fact alias, #9960).</summary>
        public PartialColumns(char alias)
        {
            Alias = alias;
        }

        public PartialColumns(Func<string, string?> stampColumns, bool direct)
        {
            _stampColumns = stampColumns;
            _direct = direct;
            Alias = direct ? FactAlias : RankBaseAlias;
        }

        /// <summary>The alias the combining expression reads its partials through: the base CTE's, or the fact relation's.</summary>
        public char Alias { get; }

        public List<(string Name, string Expression)> Columns { get; } = new();

        /// <summary>The rollup columns asked for, once each, in first-use order.</summary>
        public List<StampPartial> Stamped { get; } = new();

        public bool Unmapped { get; private set; }

        /// <summary>The name <paramref name="kind"/> over <paramref name="operand"/> is read under, registered on first use.
        /// <paramref name="filter"/> is the aggregate's own <c>FILTER (WHERE ...)</c> clause (with its leading space), or empty.</summary>
        public string Add(PartialKind kind, Func<char, string>? operand, string filter = "")
        {
            var expression = kind switch
            {
                PartialKind.CountStar => "COUNT(*)",
                PartialKind.Sum => $"SUM({operand!(FactAlias)})",
                PartialKind.Count => $"COUNT({operand!(FactAlias)})",
                PartialKind.Min => $"MIN({operand!(FactAlias)})",
                _ => $"MAX({operand!(FactAlias)})",
            } + filter;

            if (_stampColumns is null)
            {
                return NameFor(expression);
            }

            var column = _stampColumns(expression);
            if (column is null)
            {
                Unmapped = true;
                return "unmapped";
            }

            if (!Stamped.Exists(x => string.Equals(x.Column, column, StringComparison.Ordinal)))
            {
                Stamped.Add(new StampPartial(column, kind, operand));
            }

            if (_direct)
            {
                return column;
            }

            var combine = kind switch { PartialKind.Min => "MIN", PartialKind.Max => "MAX", _ => "SUM" };
            return NameFor($"{combine}({FactAlias}.{column})");
        }

        private string NameFor(string expression)
        {
            if (!_nameByExpression.TryGetValue(expression, out var name))
            {
                name = "p" + Columns.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
                _nameByExpression[expression] = name;
                Columns.Add((name, expression));
            }

            return name;
        }
    }

    /// <summary>
    /// Whether this RankedTimeSeries compile may use the single-scan shape (#5582): the Query Store WIDE route, a plain
    /// raw-tier FROM item (no CAGG, no hourly-raw-edges arms), every group a plain fact column (no module join, no trimmed
    /// history spelling), and no overlay (a RankedTimeSeries panel never carries one; this is a guard, not a feature).
    /// Everything else compiles today's two-scan text. The plan-level half of the test is <see cref="PlanTakesSingleScan"/>.
    /// </summary>
    private static bool CanSingleScan(PanelPlan plan, ComposeRoute route, ComposeRunContext context, double windowBuckets) =>
        context.QueryStoreWideEligible
        && !route.IsCagg
        && route.Tier != ComposeSourceTier.HourlyRawEdges
        && PlanTakesSingleScan(plan, windowBuckets, context.QueryStoreGroupMembers);

    /// <summary>
    /// The plan-level half of <see cref="CanSingleScan"/>, and the half the Query Store read guard asks before any context
    /// exists (<see cref="RankedTimeSeriesScansFactRowsTwice"/>): a Query Store RankedTimeSeries plan whose single-scan base
    /// CTE is BOUNDED and whose aggregate decomposes.
    ///
    /// <para><b>Why a bound at all (#5582).</b> The base CTE holds one row per (bucket, group). A large production store measured
    /// 436 bytes of temp file per base row with every fact row its own group (the materialized CTE, the sort or hash spill that
    /// builds it, and the rank's re-aggregation over it), against the compose session's 1 GB <c>temp_file_limit</c>, where the
    /// two-scan text writes only what its rank aggregate over the groups spills. So the single scan is taken only when the number of rows is bounded by the plan:
    /// buckets x groups, with at most <see cref="ComposeLimits.MaxSingleScanBuckets"/> buckets and no group dimension that is
    /// as large as the fact rows. <c>query_hash</c> is that dimension (one member per statement), and it is the one the
    /// "top N queries over time" panel groups by, so that panel keeps the two-scan text and the guard counts its second
    /// scan. <c>database_name</c>, <c>module_name</c> and <c>server</c> are bounded by the fleet's databases, modules and
    /// servers, and the runner counts them: <paramref name="groupMembers"/> is that count (null: unknown, so two scans).</para>
    ///
    /// <para><b>The bound is buckets x members (#5582).</b> A large production store measured 436 bytes of temp file per base row
    /// (the rig's 150 to 180 was wrong), so 100 buckets x 30,000 module names, 3 million rows, would write about 1.3 GB against the
    /// 1 GB limit. The single scan is taken only when <c>buckets x members</c> is at most
    /// <see cref="ComposeLimits.MaxSingleScanBaseRows"/> (about 436 MB), and the bucket cap stays as the series-length bound.</para>
    /// </summary>
    private static bool PlanTakesSingleScan(PanelPlan plan, double windowBuckets, long? groupMembers) =>
        plan.Mode == PanelMode.RankedTimeSeries
        && string.Equals(plan.Measure.SourceTable, QueryStoreTable, StringComparison.Ordinal)
        && plan.Overlay is null
        && !plan.UsesModuleJoin
        && windowBuckets > 0
        && windowBuckets <= ComposeLimits.MaxSingleScanBuckets
        && groupMembers.HasValue
        && groupMembers.Value >= 0
        && windowBuckets * groupMembers.Value <= ComposeLimits.MaxSingleScanBaseRows
        && plan.GroupBy.All(dim => !dim.ViaModuleJoin && !dim.TrailingSpaceHistory && !s_unboundedGroupColumns.Contains(dim.Column))
        && TryBuildPartialValueExpr(plan.Measure, plan.Aggregate, plan.Unit, new PartialColumns()) is not null;

    /// <summary>The Query Store group columns with as many members as the fact rows have (#5582), which a single-scan base CTE
    /// cannot bound: <c>query_hash</c> (one per statement). See <see cref="PlanTakesSingleScan"/>.</summary>
    private static readonly string[] s_unboundedGroupColumns = { "query_hash" };

    /// <summary>
    /// Whether a Query Store RankedTimeSeries panel read through the wide table scans the fact rows twice (#5582): the rank and
    /// the series each read them. The Query Store read guard counts that second scan against the statement timeout, so it asks
    /// before the context exists, from the plan and the window alone. Any panel that is not a RankedTimeSeries reads them once.
    /// Exact for a run on the wide route, the only route the guard checks; <see cref="CompileCore"/> takes the same decision.
    /// <paramref name="groupMembers"/> is the same count the compile reads from <see cref="ComposeRunContext.QueryStoreGroupMembers"/>
    /// (null: unknown, so two scans), so the guard's limit matches what compiles.
    /// </summary>
    internal static bool RankedTimeSeriesScansFactRowsTwice(PanelPlan plan, DateTime startUtc, DateTime endUtc, long? groupMembers)
    {
        if (plan is null)
        {
            throw new ArgumentNullException(nameof(plan));
        }

        if (plan.Mode != PanelMode.RankedTimeSeries)
        {
            return false;
        }

        var windowSeconds = (endUtc - startUtc).TotalSeconds;
        /* Auto resolves from the window alone here: this asks about a Query Store panel on the wide route, and the fleet rule
           (#9883) covers only the sources the hourly rollup serves, which Query Store is not, so CompileCore resolves the same bucket. */
        var bucketSeconds = MeasureCatalog.BucketSeconds(MeasureCatalog.ResolveBucket(plan.TimeBucket, windowSeconds));
        var buckets = bucketSeconds > 0 ? Math.Ceiling(windowSeconds / bucketSeconds) : 0d;
        return !PlanTakesSingleScan(plan, buckets, groupMembers);
    }

    /// <summary>
    /// <see cref="BuildValueExpr"/> over the base CTE's partial columns (#5582): the same <c>value</c>, built from partials
    /// that combine exactly, or null when the aggregate does not decompose (the caller then compiles today's two-scan text).
    /// The partials are computed over the fact rows of one (bucket, group); this expression re-combines them over any
    /// set of those rows, so the rank (all buckets of a group) and the series (the rows of a bucket) read the same numbers
    /// the fact-row aggregates did. Exactness, aggregate by aggregate:
    /// <list type="bullet">
    /// <item><c>SUM(bigint)</c> is numeric: a sum of numeric partial sums is the same numeric.</item>
    /// <item><c>AVG(bigint)</c> is numeric division of the numeric sum by the non-null count. The partials are that sum and
    /// <c>COUNT(col)</c> (not <c>COUNT(*)</c>: a NULL is not averaged); the combination divides the summed partials in numeric,
    /// by the same division, and casts to double only at the end. A slice whose column is all NULL has a NULL sum and a zero
    /// count and drops out; a group with no non-null value is NULL, as <c>AVG</c> is (the <c>NULLIF</c> keeps the zero
    /// count from dividing).</item>
    /// <item><c>MIN</c> and <c>MAX</c> of the partial minima and maxima; a NULL partial (every value NULL) is ignored.</item>
    /// <item>The execution-weighted ratio and total: the per-row product <c>avg * execution_count</c> is summed (numeric) in
    /// the partial exactly as the fact-row aggregate sums it, then summed again; the cast to double is at the same place.</item>
    /// <item><c>COUNT(*)</c> is summed. <c>percentile_cont</c> has no partial: null.</item>
    /// </list>
    /// </summary>
    private static string? TryBuildPartialValueExpr(ComposeMeasure measure, ComposeAggregate aggregate, string unit, PartialColumns partials) =>
        TryBuildPartialValueExprOver(measure, aggregate, unit, partials, beforeModuleJoin: false);

    /// <summary>The body of <see cref="TryBuildPartialValueExpr"/>. With <paramref name="beforeModuleJoin"/> the partials are
    /// computed over the fact rows of one (server_name, sql_handle) and its kept group columns, before the module join
    /// (#9960): the measured-delta filter rides on each partial, a Sum-mode ratio combines two SUM partials, and
    /// <c>COUNT(*)</c> combines to 0, not NULL, over no rows.</summary>
    private static string? TryBuildPartialValueExprOver(ComposeMeasure measure, ComposeAggregate aggregate, string unit, PartialColumns partials, bool beforeModuleJoin)
    {
        string P(string name) => $"{partials.Alias}.{name}";

        if (measure.Kind == MeasureKind.Ratio)
        {
            if (beforeModuleJoin)
            {
                /* The Sum-mode ratio of two delta columns: both sums are partials, summed again, and the cast and the division
                   are where BuildValueExpr has them. The weighted and gauge ratios are not query_stats measures and keep the join
                   over the fact rows. */
                if (measure.RatioMode != MeasureRatioMode.Sum)
                {
                    return null;
                }

                var numeratorColumn = MeasureCatalog.Measure(measure.NumeratorKey)!.AggregationColumn;
                var denominatorColumn = MeasureCatalog.Measure(measure.DenominatorKey)!.AggregationColumn;
                var numerator = partials.Add(PartialKind.Sum, a => $"{a}.{numeratorColumn}");
                var denominator = partials.Add(PartialKind.Sum, a => $"{a}.{denominatorColumn}");
                return ApplyUnitConversion(
                    $"(CAST(SUM({P(numerator)}) AS double precision) / NULLIF(SUM({P(denominator)}), 0))", measure.UnitFamily, measure.NativeUnit, unit);
            }

            if (measure.RatioMode is not (MeasureRatioMode.Weighted or MeasureRatioMode.WeightedSum))
            {
                return null;
            }

            var product = partials.Add(PartialKind.Sum, a => $"{a}.{measure.WeightedValueColumn} * {a}.{measure.WeightColumn}");
            string ratio;
            if (measure.RatioMode == MeasureRatioMode.Weighted)
            {
                var weight = partials.Add(PartialKind.Sum, a => $"{a}.{measure.WeightColumn}");
                ratio = $"(CAST(SUM({P(product)}) AS double precision) / NULLIF(SUM({P(weight)}), 0))";
            }
            else
            {
                ratio = $"CAST(SUM({P(product)}) AS double precision)";
            }

            return ApplyUnitConversion(ratio, measure.UnitFamily, measure.NativeUnit, unit);
        }

        if (aggregate == ComposeAggregate.Count)
        {
            /* Before the module join a statement with no group (Scalar) can combine zero pre-aggregated rows, where COUNT(*)
               over the fact rows is 0 and a SUM is NULL, so the sum falls back to 0. A grouped row always has a partial.
               No module-join source has a count measure today; the arm serves a future one. */
            var counted = $"SUM({P(partials.Add(PartialKind.CountStar, null))})";
            return beforeModuleJoin ? $"CAST(COALESCE({counted}, 0) AS double precision)" : $"CAST({counted} AS double precision)";
        }

        /* The measured-delta filter rides on each partial before the module join, so a partial holds measured rows only and the
           combine needs none. The single-scan base CTE serves Query Store alone, which has no such filter (MeasuredDeltaFilter is
           empty for it), so it refuses a filtered measure rather than guess. */
        var measured = MeasuredDeltaFilter(measure);
        if (measured.Length > 0 && !beforeModuleJoin)
        {
            return null;
        }

        var columnName = measure.Archetype == MeasureArchetype.Cumulative ? measure.DeltaColumn! : measure.Column!;
        string Column(char a) => $"{a}.{columnName}";
        string native;
        switch (aggregate)
        {
            case ComposeAggregate.Sum:
                native = $"CAST(SUM({P(partials.Add(PartialKind.Sum, Column, measured))}) AS double precision)";
                break;
            case ComposeAggregate.Avg:
                {
                    var sum = partials.Add(PartialKind.Sum, Column, measured);
                    var count = partials.Add(PartialKind.Count, Column, measured);
                    native = $"CAST(SUM({P(sum)}) / NULLIF(SUM({P(count)}), 0) AS double precision)";
                    break;
                }

            case ComposeAggregate.Min:
                native = $"CAST(MIN({P(partials.Add(PartialKind.Min, Column, measured))}) AS double precision)";
                break;
            case ComposeAggregate.Max:
                native = $"CAST(MAX({P(partials.Add(PartialKind.Max, Column, measured))}) AS double precision)";
                break;
            default:
                return null;
        }

        return ApplyUnitConversion(native, measure.UnitFamily, measure.NativeUnit, unit);
    }

    /// <summary>Scales <paramref name="expr"/> (already a double) from <paramref name="nativeUnit"/> to
    /// <paramref name="requestedUnit"/> within <paramref name="familyName"/>: <c>value * factorNative /
    /// factorRequested</c>. A no-op when the units match. Factors are compile-time family constants.</summary>
    private static string ApplyUnitConversion(string expr, string familyName, string nativeUnit, string requestedUnit)
    {
        var family = MeasureCatalog.Family(familyName);
        var from = family?.Unit(nativeUnit);
        var to = family?.Unit(requestedUnit);
        if (from is null || to is null || from.BaseFactor == to.BaseFactor)
        {
            return expr;
        }

        return $"({expr}) * {FormatDouble(from.BaseFactor)} / {FormatDouble(to.BaseFactor)}";
    }

    /// <summary>Builds one filter's SQL predicate, binding every value as a parameter.
    ///
    /// <para>On a <see cref="ComposeDimension.TrailingSpaceHistory"/> dimension the predicate answers as if it
    /// compared the clean name, with the column kept bare: <c>eq</c>/<c>neq</c> also list each value plus one
    /// space, <c>like</c> also tries the pattern plus one space (<c>not_like</c> negates that pair), <c>gt</c> leaves out the spaced spelling of the
    /// bound, and <c>lte</c> takes it in. <c>gte</c> and <c>lt</c> need nothing, because a name with one
    /// trailing space sorts directly after its clean form.</para></summary>
    private static string BuildFilterClause(ComposeFilter filter, ComposeRunContext context, ParamList p)
    {
        var column = ColumnRef(filter.Dimension);
        var values = ResolveValues(filter.Value, context);
        var spaced = filter.Dimension.TrailingSpaceHistory;

        switch (filter.Op)
        {
            case ComposeFilterOp.Eq:
                return $"{column} = ANY({p.AddTextArray(spaced ? WithTrailingSpace(values) : values)})";
            case ComposeFilterOp.Neq:
                return $"{column} <> ALL({p.AddTextArray(spaced ? WithTrailingSpace(values) : values)})";
            case ComposeFilterOp.Like:
            {
                var pattern = p.AddText(First(values));
                return spaced
                    ? $"({column} LIKE {pattern} OR {column} LIKE {pattern} || ' ')"
                    : $"{column} LIKE {pattern}";
            }
            case ComposeFilterOp.NotLike:
            {
                /* The exact negation of like on both forms (#10165). A NULL column stays NULL and drops the row, as neq does. */
                var pattern = p.AddText(First(values));
                return spaced
                    ? $"NOT ({column} LIKE {pattern} OR {column} LIKE {pattern} || ' ')"
                    : $"{column} NOT LIKE {pattern}";
            }
            case ComposeFilterOp.Gt:
            {
                var bound = p.AddText(First(values));
                return spaced
                    ? $"({column} > {bound} AND {column} <> {bound} || ' ')"
                    : $"{column} > {bound}";
            }
            case ComposeFilterOp.Gte:
                return $"{column} >= {p.AddText(First(values))}";
            case ComposeFilterOp.Lt:
                return $"{column} < {p.AddText(First(values))}";
            case ComposeFilterOp.Lte:
            {
                var bound = p.AddText(First(values));
                return spaced
                    ? $"({column} <= {bound} OR {column} = {bound} || ' ')"
                    : $"{column} <= {bound}";
            }
            default:
                throw new InvalidOperationException($"Unhandled filter op {filter.Op}");
        }
    }

    /// <summary>Each value as given, then each value with one trailing space: the two spellings a wait name can
    /// be stored under (<see cref="ComposeDimension.TrailingSpaceHistory"/>).</summary>
    private static string[] WithTrailingSpace(IReadOnlyList<string> values) =>
        values.Concat(values.Select(v => v + " ")).ToArray();

    /// <summary>Resolves a filter value to concrete strings: a literal set as-is, or a declared variable's
    /// run value (its request binding or default; a missing binding resolves to an empty string).</summary>
    private static IReadOnlyList<string> ResolveValues(ComposeFilterValue value, ComposeRunContext context)
    {
        if (value.VariableRef is not null)
        {
            var resolved = context.Variables.TryGetValue(value.VariableRef, out var v) ? v : null;
            return new[] { resolved ?? "" };
        }

        return value.Literals ?? Array.Empty<string>();
    }

    private static string First(IReadOnlyList<string> values) => values.Count > 0 ? values[0] : "";

    /// <summary>Formats an (always integral) factor / the percentile as a double literal so Postgres never
    /// does integer division (e.g. <c>1048576.0</c>, <c>0.95</c>).</summary>
    private static string FormatDouble(double value)
    {
        if (value == Math.Floor(value) && !double.IsInfinity(value))
        {
            return ((long)value).ToString(CultureInfo.InvariantCulture) + ".0";
        }

        return value.ToString("0.0###############", CultureInfo.InvariantCulture);
    }

    /// <summary>Accumulates bound parameters and hands back their <c>$n</c> placeholders in order.</summary>
    private sealed class ParamList
    {
        private readonly List<NpgsqlParameter> _parameters = new();

        public IReadOnlyList<NpgsqlParameter> Parameters => _parameters;

        public string AddInt(int value)
        {
            _parameters.Add(new NpgsqlParameter<int> { TypedValue = value });
            return Placeholder();
        }

        public string AddTimestamp(DateTime value)
        {
            _parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
            return Placeholder();
        }

        public string AddText(string value)
        {
            _parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = value ?? "" });
            return Placeholder();
        }

        public string AddTextArray(IReadOnlyList<string> values)
        {
            _parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = values.ToArray() });
            return Placeholder();
        }

        public string AddTimestampArray(IReadOnlyList<DateTime> values)
        {
            _parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                Value = values.Select(v => DateTime.SpecifyKind(v, DateTimeKind.Unspecified)).ToArray(),
            });
            return Placeholder();
        }

        public string AddIntArray(IReadOnlyList<int> values)
        {
            _parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = values.ToArray() });
            return Placeholder();
        }

        /// <summary>The <c>int[]</c> parameter of the resolved server ids (#10279), added without a value; the runner sets it before the
        /// statement runs. Null until <see cref="AddServerIds"/> adds it.</summary>
        public NpgsqlParameter? ServerIds { get; private set; }

        public string AddServerIds()
        {
            ServerIds = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer };
            _parameters.Add(ServerIds);
            return Placeholder();
        }

        private string Placeholder() => "$" + _parameters.Count.ToString(CultureInfo.InvariantCulture);
    }
}
