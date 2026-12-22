/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The count guard of a long-window read that takes its middle hours from the hourly interval rollup of
/// <c>collect.query_stats</c> (#4605) or <c>procedure_stats</c> (#9357). The rollup may serve a span only when it
/// holds every raw row, hour by hour: per (server, hour) it compares the hour ledger
/// (<see cref="QueryStatsHourLedger"/>, added in the COPY's transaction) with the rollup's
/// <c>sum(sample_count)</c>, without scanning raw.
/// <para>0 passes. <see cref="UncoveredResult"/> means the ledger does not cover the window. Any other result or a
/// fault keeps the read on raw. Not run below <see cref="QueryStatsHourLedger.RungVersion"/>.</para>
/// <para>A restart row (<c>sample_interval_seconds = 0</c>) is in neither side (read live,
/// <see cref="IntervalRollupRestartRows"/>), a NULL-interval row in both. Guard and panel read one REPEATABLE READ
/// snapshot. The FULL JOIN keeps one-sided pairs, so a stale rollup or a missing ledger pair fails safe.</para>
/// <para>Unsafe: rows the ledger does not count and the rollup lacks. An hour never materialized whose raw rows
/// all came from an older service returns 0 and reads nothing. An in-place UPDATE changes no count, so the route
/// relies on append-only COPY and whole-row retention (#4605). A DELETE shows only after a refresh.</para>
/// <para><c>$1</c> start inclusive, <c>$2</c> end exclusive, naive UTC. <c>$3</c> is server names or NULL (registry
/// ids in <see cref="SqlFor(string, bool, bool, bool)"/>). Both sides use the panel's scope, so a renamed
/// server's earlier hours are proven too (#5525, #10279). <c>$4</c> (<see cref="SqlFor"/>) is names the registry
/// lacks. A window starting at <c>counted_since</c> is covered, and a missing state row reads as uncovered.</para>
/// </summary>
public static class IntervalRollupCountGuard
{
    /// <summary>The result that says the ledger does not cover the window (<c>counted_since</c> is after its start, or the state row is missing): the guard cannot pass it and the read stays on raw. It is not a mismatch count, so the caller notes it apart from a failed comparison.</summary>
    public const long UncoveredResult = -1;

    /// <summary>The number of (server, hour) pairs in <c>[$1, $2)</c> whose ledger count differs from the hourly rollup's <c>sum(sample_count)</c>, or <see cref="UncoveredResult"/> when the ledger does not cover the window; 0 means the guard passed. The scope binds <c>$3</c> only: use <see cref="SqlFor"/> when the run has unregistered names (<c>$4</c>).</summary>
    public static readonly string QueryStatsSql = SqlFor(withUnregisteredServers: false);

    /// <summary>The <c>collect.procedure_stats</c> guard (#9357), in the plain form: the statement of <see cref="QueryStatsSql"/> over the procedure ledger, its state table and <c>collect.procedure_stats_interval_hourly</c>.</summary>
    public static readonly string ProcedureStatsSql = SqlFor("procedure_stats", withUnregisteredServers: false);

    /// <summary>The store schema version of the rung that creates the source's ledger tables, which the runner checks before it runs the guard. Throws for a source the guard does not serve.</summary>
    public static int RungVersionFor(string source) => Tables(source).RungVersion;

    /// <summary>The hourly sample-count child (<see cref="IntervalHourlySampleCounts"/>) of the source's rollup, without its schema, which the runner probes for before it compiles the form that reads it. Throws for a source the guard does not serve.</summary>
    public static string SampleCountViewFor(string source) => Tables(source).CountView;

    /// <summary>
    /// The hourly sample-count child of <paramref name="rollupView"/>, the source's interval hourly (<see cref="IntervalHourlySampleCounts"/>, V323) or its
    /// io hourly (<see cref="IoHourlySampleCounts"/>, V331), without its schema. Throws for a source the guard does not serve and for any other relation.
    /// </summary>
    public static string SampleCountViewFor(string source, string rollupView)
    {
        var tables = Tables(source);
        if (string.Equals(rollupView, tables.RollupView, StringComparison.Ordinal))
        {
            return tables.CountView;
        }

        if (string.Equals(rollupView, TimescaleSupport.IoSuccessorOf(tables.RollupView), StringComparison.Ordinal))
        {
            return IoHourlySampleCounts.ChildOf(rollupView)!;
        }

        throw new ArgumentException($"The count guard of '{source}' proves {tables.RollupView} or its io hourly, not '{rollupView}'.", nameof(rollupView));
    }

    /// <summary>The store schema version of the rung that creates the sample-count child of <paramref name="rollupView"/>: V323 for the interval hourly, V331 for its io hourly. The runner reads the child only on a store at or above it. Throws for a relation the guard does not prove.</summary>
    public static int SampleCountRungVersionFor(string source, string rollupView) =>
        string.Equals(SampleCountViewFor(source, rollupView), Tables(source).CountView, StringComparison.Ordinal)
            ? IntervalHourlySampleCounts.Version
            : IoHourlySampleCounts.Version;

    private readonly record struct GuardTables(string Ledger, string State, string Rollup, int RungVersion, string RollupView, string CountView);

    private static GuardTables Tables(string source) => source switch
    {
        "query_stats" => new GuardTables(QueryStatsHourLedger.LedgerTable, QueryStatsHourLedger.StateTable, "collect.query_stats_interval_hourly", QueryStatsHourLedger.RungVersion, TimescaleSupport.QueryStatsIntervalHourlyView, IntervalHourlySampleCounts.QueryStatsView),
        "procedure_stats" => new GuardTables(ProcedureStatsHourLedger.LedgerTable, ProcedureStatsHourLedger.StateTable, "collect.procedure_stats_interval_hourly", ProcedureStatsHourLedger.RungVersion, TimescaleSupport.ProcedureStatsIntervalHourlyView, IntervalHourlySampleCounts.ProcedureStatsView),
        _ => throw new ArgumentException($"The count guard has no ledger for source '{source}'.", nameof(source)),
    };

    /// <summary><see cref="QueryStatsSql"/>, with the unregistered-name arm (<c>$4</c>, a <c>text[]</c>) when <paramref name="withUnregisteredServers"/> is true. The FULL JOIN keys on (server_id, server_name, bucket) in both forms, so a pair whose rows sit under an earlier name is compared on its own.</summary>
    public static string SqlFor(bool withUnregisteredServers) => SqlFor("query_stats", withUnregisteredServers);

    /// <summary><see cref="SqlFor(bool)"/> for the named source (<c>query_stats</c> or <c>procedure_stats</c>): that source's ledger, state table and hourly interval rollup, and the same statement otherwise.</summary>
    public static string SqlFor(string source, bool withUnregisteredServers) => SqlFor(source, withUnregisteredServers, withSampleCounts: false);

    /// <summary>The interval hourly rollup (<c>query_stats_interval_hourly</c> or <c>procedure_stats_interval_hourly</c>) the source's guard proves when no relation is named, without its schema. Throws for a source the guard does not serve.</summary>
    public static string IntervalViewFor(string source) => Tables(source).RollupView;

    /// <summary>The io hourly sibling (<see cref="TimescaleSupport.IoSupersededHourlyRollups"/>) of <see cref="IntervalViewFor"/>, which the guard also proves when the router names it. Throws for a source the guard does not serve.</summary>
    public static string IoViewFor(string source) => TimescaleSupport.IoSuccessorOf(Tables(source).RollupView)!;

    /// <summary><see cref="SqlFor(string, bool, bool, string, bool)"/> over the source's interval hourly, scoped by names.</summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts) =>
        SqlFor(source, withUnregisteredServers, withSampleCounts, Tables(source).RollupView, byResolvedIds: false);

    /// <summary>
    /// <see cref="SqlFor(string, bool, bool)"/>. With <paramref name="byResolvedIds"/>, <c>$3</c> is registry ids (NULL
    /// for all, empty scopes no registered row). Resolve them once in the snapshot's transaction and bind the same
    /// array to guard and panel.
    /// </summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts, bool byResolvedIds) =>
        SqlFor(source, withUnregisteredServers, withSampleCounts, Tables(source).RollupView, byResolvedIds);

    /// <summary><see cref="SqlFor(string, bool, bool, string, bool)"/> over <paramref name="rollupView"/>, scoped by names.</summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts, string rollupView) =>
        SqlFor(source, withUnregisteredServers, withSampleCounts, rollupView, byResolvedIds: false);

    /// <summary>
    /// The guard over <paramref name="rollupView"/>: the source's interval hourly (<see cref="IntervalViewFor"/>) or io
    /// sibling (<see cref="IoViewFor"/>), no other (#10226). They are separate materializations, so a count proven for
    /// one says nothing about the other. With <paramref name="withSampleCounts"/> (only at
    /// <see cref="SampleCountRungVersionFor"/>'s rung) hours the child has materialized read
    /// <see cref="SampleCountViewFor(string, string)"/>.
    /// <para>The child serves an hour below both its <c>cagg_watermark</c> and the parent's invalidation threshold
    /// (writes at or above it are not logged) and with no pending invalidation in either log. A missing or non-finite mark is
    /// minus infinity. The three arms read disjoint hours. An unreadable catalog faults and the read stays on raw.</para>
    /// <para>A parent hour that loses rows without a logged write keeps the child's count until rebuilt. Only parent
    /// retention drops chunks, and the guard's window starts inside raw's shorter retention.</para>
    /// </summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts, string rollupView, bool byResolvedIds)
    {
        var tables = TablesOver(source, rollupView);
        var unregistered = withUnregisteredServers ? "$4" : null;
        var scope = ScopeSql(byResolvedIds, unregistered);
        if (withSampleCounts)
        {
            /* #11356: the mark and the pending hours come from the statement's own CTEs here. SqlForBound takes them as parameters instead. */
            var counts = CountsCte(tables, scope, "least($2, (SELECT mark FROM w))", "greatest($1, (SELECT mark FROM w))", "ARRAY(SELECT h FROM b)");
            return $@"
WITH {LedgerCte(tables, scope)},
     {MarkCte(tables)},
     {InvalidationCte(tables)},
     {PendingHoursCte},
     {counts},
     {MismatchCte}
{ResultSelect(tables)}";
        }

        return $@"
WITH {LedgerCte(tables, scope)},
     c AS (SELECT server_id, server_name, bucket, sum(sample_count) AS n FROM {tables.Rollup}
           WHERE bucket >= $1 AND bucket < $2 AND ({scope}) GROUP BY 1, 2, 3),
     {MismatchCte}
{ResultSelect(tables)}";
    }

    /// <summary>
    /// #11356: <see cref="SqlFor(string, bool, bool, string, bool)"/>'s sample-count form with the mark and pending
    /// hours bound. Computed inside the statement the planner cannot see them, so TimescaleDB opens every compressed
    /// chunk. <c>$4</c> is <c>greatest($1, least($2, mark))</c>, <c>$5</c> the pending hours, both from
    /// <see cref="BoundGateSql"/> in the same snapshot. Throws with <paramref name="withUnregisteredServers"/>, which
    /// needs <c>$4</c>.
    /// </summary>
    public static string SqlForBound(string source, bool withUnregisteredServers, string rollupView, bool byResolvedIds)
    {
        if (withUnregisteredServers)
        {
            throw new ArgumentException("The bound count guard does not serve the unregistered-name arm: it needs $4 for the mark.", nameof(withUnregisteredServers));
        }

        var tables = TablesOver(source, rollupView);
        var scope = ScopeSql(byResolvedIds, unregistered: null);
        var counts = CountsCte(tables, scope, "$4", "$4", "$5");
        return $@"
WITH {LedgerCte(tables, scope)},
     {counts},
     {MismatchCte}
{ResultSelect(tables)}";
    }

    /// <summary>
    /// #11356: reads what <see cref="SqlForBound"/> takes as <c>$4</c> and <c>$5</c>: one row of the clamped mark and the
    /// pending hours (a <c>timestamp[]</c>, empty when none), from the same CTEs as the unbound statement. <c>$1</c> and
    /// <c>$2</c> are the guard's window. It reads catalog rows and the mark's two watermarks, never the rollup.
    /// </summary>
    public static string BoundGateSql(string source, string rollupView)
    {
        var tables = TablesOver(source, rollupView);
        return $@"
WITH {MarkCte(tables)},
     {InvalidationCte(tables)},
     {PendingHoursCte}
SELECT greatest($1, least($2, (SELECT mark FROM w))), ARRAY(SELECT h FROM b);";
    }

    private static GuardTables TablesOver(string source, string rollupView)
    {
        var tables = Tables(source);
        if (!string.Equals(rollupView, tables.RollupView, StringComparison.Ordinal))
        {
            if (!string.Equals(rollupView, TimescaleSupport.IoSuccessorOf(tables.RollupView), StringComparison.Ordinal))
            {
                throw new ArgumentException($"The count guard of '{source}' proves {tables.RollupView} or its io hourly, not '{rollupView}'.", nameof(rollupView));
            }

            /* The interval hourly's child says nothing about the io hourly, which is a separate materialization: the io hourly reads its own child (V331). */
            tables = tables with { Rollup = "collect." + rollupView, RollupView = rollupView, CountView = IoHourlySampleCounts.ChildOf(rollupView)! };
        }

        return tables;
    }

    private static string ScopeSql(bool byResolvedIds, string? unregistered) =>
        byResolvedIds
            ? "$3::int[] IS NULL OR " + ServerScopeSql.ResolvedPredicate(string.Empty, "$3", unregistered)
            : "$3::text[] IS NULL OR " + ServerScopeSql.Predicate(string.Empty, "$3", unregistered);

    private static string LedgerCte(GuardTables tables, string scope) => $@"l AS (SELECT server_id, server_name, bucket, n FROM {tables.Ledger}
           WHERE bucket >= $1 AND bucket < $2 AND ({scope}))";

    private static string MarkCte(GuardTables tables) => $@"w AS (SELECT least(
               coalesce((SELECT CASE WHEN isfinite(x) AND x >= '2000-01-01'::timestamp THEN x END
                         FROM (SELECT _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(mat_hypertable_id)) AS x
                               FROM _timescaledb_catalog.continuous_agg
                               WHERE user_view_schema = 'collect' AND user_view_name = '{tables.CountView}') AS y), '-infinity'::timestamp),
               coalesce((SELECT CASE WHEN isfinite(x) AND x >= '2000-01-01'::timestamp THEN x END
                         FROM (SELECT _timescaledb_functions.to_timestamp_without_timezone(t.watermark) AS x
                               FROM _timescaledb_catalog.continuous_aggs_invalidation_threshold AS t
                               JOIN _timescaledb_catalog.continuous_agg AS p ON p.mat_hypertable_id = t.hypertable_id
                               WHERE p.user_view_schema = 'collect' AND p.user_view_name = '{tables.RollupView}') AS y), '-infinity'::timestamp)) AS mark)";

    private static string InvalidationCte(GuardTables tables) => $@"i AS (SELECT g.lowest_modified_value AS lo, g.greatest_modified_value AS hi
           FROM _timescaledb_catalog.continuous_aggs_materialization_invalidation_log AS g
           JOIN _timescaledb_catalog.continuous_agg AS k ON g.materialization_id = k.mat_hypertable_id
           WHERE k.user_view_schema = 'collect' AND k.user_view_name = '{tables.CountView}'
           UNION ALL
           SELECT g.lowest_modified_value, g.greatest_modified_value
           FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log AS g
           JOIN _timescaledb_catalog.continuous_agg AS p ON g.hypertable_id = p.mat_hypertable_id
           WHERE p.user_view_schema = 'collect' AND p.user_view_name = '{tables.RollupView}')";

    private const string PendingHoursCte = @"b AS (SELECT h FROM generate_series(date_trunc('hour', $1), $2 - interval '1 microsecond', interval '1 hour') AS h
           WHERE h < (SELECT mark FROM w)
           AND EXISTS (SELECT 1 FROM i WHERE i.lo < (extract(epoch FROM h + interval '1 hour') * 1000000)::bigint
                                         AND i.hi >= (extract(epoch FROM h) * 1000000)::bigint))";

    /// <summary>
    /// The three arms of the rollup half: the child below <paramref name="childEnd"/> less the <paramref name="pending"/>
    /// hours, the rollup from <paramref name="rollupStart"/> on, and the rollup for the pending hours.
    /// </summary>
    private static string CountsCte(GuardTables tables, string scope, string childEnd, string rollupStart, string pending) => $@"c AS (SELECT server_id, server_name, bucket, n FROM collect.{tables.CountView}
           WHERE bucket >= $1 AND bucket < {childEnd} AND bucket <> ALL ({pending}) AND ({scope})
           UNION ALL
           SELECT server_id, server_name, bucket, sum(sample_count) AS n FROM {tables.Rollup}
           WHERE bucket >= {rollupStart} AND bucket < $2 AND ({scope}) GROUP BY 1, 2, 3
           UNION ALL
           SELECT server_id, server_name, bucket, sum(sample_count) AS n FROM {tables.Rollup}
           WHERE bucket >= $1 AND bucket < $2 AND bucket = ANY ({pending}) AND ({scope}) GROUP BY 1, 2, 3)";

    private const string MismatchCte = "m AS (SELECT count(*) AS n FROM l FULL JOIN c USING (server_id, server_name, bucket) WHERE l.n IS DISTINCT FROM c.n)";

    private static string ResultSelect(GuardTables tables) => $@"SELECT CASE WHEN (SELECT counted_since FROM {tables.State} WHERE id = 1) <= $1
            THEN (SELECT n FROM m) ELSE -1 END;";
}
