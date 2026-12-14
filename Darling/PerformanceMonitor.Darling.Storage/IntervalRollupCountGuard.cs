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
/// <c>collect.query_stats</c> and its edges from raw (#4605). It serves <c>collect.procedure_stats</c> the same way (#9357): the
/// source picks the ledger (<see cref="ProcedureStatsHourLedger"/>), its state table and the rollup
/// (<c>collect.procedure_stats_interval_hourly</c>), and nothing else in the statement differs. The read may use the rollup for a span only when the
/// rollup holds every raw row the span has, hour by hour. The guard proves that without scanning raw: it compares, per
/// (server, hour), the hour ledger (<see cref="QueryStatsHourLedger"/>, a row count the collector adds in the same
/// transaction as its COPY) with the rollup's <c>sum(sample_count)</c>, and returns the number of pairs that disagree.
/// The guard it replaces counted every raw row of the window; on a large store that ran past its 15 s cap and the route
/// was never taken. The ledger half of this guard reads one row per (server, hour). On a store at V323 with the rollup's hourly
/// sample-count child (<see cref="IntervalHourlySampleCounts"/>), the rollup half reads that child, one row per (server, hour), for the
/// hours the child holds current, and sums the rollup's rows only for the rest (<see cref="SqlFor(string, bool, bool)"/>). Without the
/// child it sums every rollup row of the window (one per server, database, query_hash, sql_handle and hour), the same rows the panel's
/// middle-hours read scans next. Neither form reads a raw row.
/// <para>A result of 0 means the guard passed. <see cref="UncoveredResult"/> (-1) means the ledger does not cover the
/// window: the state row's <c>counted_since</c> is after the window start, or the state row is missing, so the hours
/// before it were never counted and no comparison says anything. Any other result, or a fault, means the read stays on
/// raw. A store before V164 has no ledger table, so the runner reads the store's schema version first and does not run the
/// guard below <see cref="QueryStatsHourLedger.RungVersion"/>: the read stays on raw with no fault. A ledger table that is missing
/// on a store at the rung is a fault like any other.</para>
/// <para><b>What a pass proves.</b> The ledger counts the rollup's population: a restart row
/// (<c>sample_interval_seconds = 0</c>) is in neither, and a row with a NULL interval is in both, because the rollup's
/// own <c>count(*)</c> sits under <c>WHERE sample_interval_seconds IS DISTINCT FROM 0</c>
/// (<see cref="TimescaleSupport.CreateQueryStatsIntervalHourlySql"/>). Restart rows need no guard: the route reads them
/// live from raw (<see cref="IntervalRollupRestartRows"/>). The collector writes the ledger in its COPY's own transaction, so
/// the guard and the panel read one REPEATABLE READ snapshot in which the ledger, raw and the rollup are all the state
/// after the same set of commits. A drift the ledger saw makes the counts differ, and a difference fails safe: a rollup
/// that has not refreshed over a counted row is below the ledger, and a (server, hour) the ledger lacks leaves the rollup
/// above it (the FULL JOIN keeps a pair that only one side has). The unsafe case is a writer of <c>collect.query_stats</c>
/// that the ledger does not count, whose rows the rollup also lacks (a late row below the watermark, before the next
/// refresh, is one). The writer census pin (<c>QueryStatsWriterCensusPins</c>) sees this build's code only. It cannot see an
/// older service that still writes raw rows into a V164 store (a rolling upgrade, or a downgrade): the guard catches those
/// rows wherever the rollup holds them, and misses them in one known case, an hour the rollup never materialized (a hole)
/// whose raw rows all came from an older service. That hour has no ledger row and no rollup row, so no pair disagrees, the
/// guard returns 0, and the route reads nothing for that hour while raw has rows. A row-by-row DELETE of raw shows only after
/// the rollup refreshes over it, which retention never does inside a window the route takes (its window starts inside raw's
/// retention). An in-place UPDATE of a raw row changes no count and passes unseen, so the route also relies on the
/// collector's append-only COPY writes and its whole-row retention; a live pin in the runner change records that dependency
/// (#4605).</para>
/// <para>Every instant is bound: <c>$1</c> is the start, inclusive, and <c>$2</c> the end, exclusive, both naive UTC
/// <c>timestamp</c>; <c>$3</c> is a <c>text[]</c> of server names, or NULL for every server (in the form that takes resolved ids,
/// <see cref="SqlFor(string, bool, bool, bool)"/>, an <c>int[]</c> of registry ids, or NULL). Both sides take the scope the
/// panel read takes (<see cref="ServerScopeSql.Predicate"/>, or <see cref="ServerScopeSql.ResolvedPredicate"/> over the ids the read
/// resolved, #5525, #10279): the <c>server_id</c> of every registry row that carries one of
/// the names, so a renamed server's hours under its earlier name are proven too, not only the hours stored under its current name.
/// When the runner found scoped names that the registry does not hold, <see cref="SqlFor"/> adds <c>$4</c>, a <c>text[]</c> of them,
/// and each side also matches those on the row's stored <c>server_name</c>. The coverage test compares the store-wide <c>counted_since</c> with <c>$1</c>, so a window that
/// starts exactly at <c>counted_since</c> is covered; a missing state row yields NULL, which is not <c>&lt;= $1</c>, so it reads as
/// uncovered. The comparison sits in the branch taken only for a covered window, so an uncovered window never runs it.</para>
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
    /// <see cref="SqlFor(string, bool, bool)"/>, and when <paramref name="byResolvedIds"/> is true <c>$3</c> is an <c>int[]</c> of registry
    /// <c>server_id</c>s (NULL for every server) instead of a <c>text[]</c> of names, and every scope in the statement is
    /// <see cref="ServerScopeSql.ResolvedPredicate"/>. The run resolves the names once, in the snapshot's transaction
    /// (<see cref="ServerScopeSql.ResolveIdsSql"/>), and binds the same array to the guard and to the panel statement it vouches for, so the
    /// guard counts exactly the rows the read takes. An empty array scopes no registered row, and <c>$4</c> (the unregistered names) still
    /// matches on the stored name. Nothing else in the statement differs.
    /// </summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts, bool byResolvedIds) =>
        SqlFor(source, withUnregisteredServers, withSampleCounts, Tables(source).RollupView, byResolvedIds);

    /// <summary><see cref="SqlFor(string, bool, bool, string, bool)"/> over <paramref name="rollupView"/>, scoped by names.</summary>
    public static string SqlFor(string source, bool withUnregisteredServers, bool withSampleCounts, string rollupView) =>
        SqlFor(source, withUnregisteredServers, withSampleCounts, rollupView, byResolvedIds: false);

    /// <summary>
    /// The guard over <paramref name="rollupView"/>, the relation the panel's middle hours read: the source's interval hourly
    /// (<see cref="IntervalViewFor"/>) or its io hourly sibling (<see cref="IoViewFor"/>), and no other (#10226). The io hourly holds the interval
    /// hourly's rows and sample counts, but it is a separate materialization, so a count proven for one says nothing about the other: the
    /// statement compares the ledger with the named relation's own <c>sum(sample_count)</c>, and its sample-count child is the named relation's own
    /// (the interval hourly's V323 child, the io hourly's V331 child), so the child form of one never proves the other.
    /// <see cref="SqlFor(string, bool)"/>, and when <paramref name="withSampleCounts"/> is true the rollup half reads the named relation's hourly
    /// sample-count child (<see cref="SampleCountViewFor(string, string)"/>) for the hours it has materialized and the rollup itself for the rest.
    /// The caller passes true only on a store at the child's rung (<see cref="SampleCountRungVersionFor"/>) where the child exists.
    /// <paramref name="byResolvedIds"/> scopes both sides by registry ids, as <see cref="SqlFor(string, bool, bool, bool)"/> says.
    /// <para><b>Which hours read the child.</b> An hour reads the child when it lies below the mark and no pending invalidation reaches it. The
    /// mark is the lower of the child's watermark (<c>cagg_watermark</c>, with the finite-sentinel guard of
    /// <see cref="RollupMaterializationWatermark.WatermarkSql"/>) and the invalidation threshold TimescaleDB keeps on the parent's
    /// materialization: a parent write at or above the threshold is not logged, so no hour there can be proven current. A missing or
    /// non-finite value is minus infinity, so a child that has never refreshed reads no hour and the statement reads the rollup for the whole
    /// window, the same rows as the plain form. The pending invalidations are the child's own materialization log (creation writes one
    /// entry over all time, and each refresh cuts its window out of it, so an hour the child never materialized still has an entry) and the
    /// parent materialization's hypertable log (a parent refresh that rewrites an hour after the child's last refresh logs the hour there
    /// until the child's next refresh moves it). Each entry is closed at both ends in microseconds since the Unix epoch.</para>
    /// <para><b>Why the counts are the rollup's.</b> The child groups the parent's rows by (server_id, server_name, hour) and sums
    /// <c>sample_count</c>, the statement the plain form runs, so for an hour the child holds current it returns the same pairs and counts. The
    /// three arms read disjoint hours: the child below the mark minus the pending hours, the rollup from the mark on, and the rollup for the
    /// pending hours below the mark. The FULL JOIN with the ledger is the plain form's. A catalog that cannot be read faults the statement and
    /// the read stays on raw.</para>
    /// <para><b>What it does not see.</b> A parent hour that loses rows without a logged write (its chunk dropped, or its materialization
    /// truncated) keeps the child's count until the child is rebuilt. Only the parent's retention drops its chunks, after
    /// <see cref="TimescaleSupport.HourlyRetentionInterval"/>, and the guard's window starts inside raw's retention, which is shorter.</para>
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
    /// #11356: the sample-count form of <see cref="SqlFor(string, bool, bool, string, bool)"/> with the two facts the planner cannot see through a
    /// subquery handed to it as parameters. In <see cref="SqlFor(string, bool, bool, string, bool)"/> the mark (<c>(SELECT mark FROM w)</c>) and the
    /// pending hours (<c>ARRAY(SELECT h FROM b)</c>) are computed inside the statement, so TimescaleDB cannot exclude a chunk of the rollup, its
    /// child or the ledger at plan time and the planner opens every compressed chunk of the relation (hundreds of milliseconds on a store with many).
    /// Here <c>$4</c> is the mark already clamped into the window, <c>greatest($1, least($2, mark))</c>, and <c>$5</c> is a <c>timestamp[]</c> of the
    /// pending hours, both read by <see cref="BoundGateSql"/> in the same snapshot. With the clamped mark the three arms read disjoint hours as before:
    /// the child over <c>[$1, $4)</c> less the pending hours, the rollup over <c>[$4, $2)</c>, and the rollup for the pending hours. A mark before the
    /// window clamps to <c>$1</c> (the rollup reads the whole window and the child none), and a mark after it clamps to <c>$2</c> (the child reads the
    /// whole window and the rollup none), which are the same sets <c>least</c> and <c>greatest</c> give in the unbound statement. <c>$1</c>, <c>$2</c>
    /// and <c>$3</c> mean what they mean there. The unregistered-name arm is not served: it needs <c>$4</c> for itself, so this throws when
    /// <paramref name="withUnregisteredServers"/> is true and the caller uses <see cref="SqlFor(string, bool, bool, string, bool)"/>.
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
    /// #11356: the statement that reads what <see cref="SqlForBound"/> takes as <c>$4</c> and <c>$5</c>: one row of the clamped mark
    /// (<c>greatest($1, least($2, mark))</c>, a <c>timestamp</c>) and the pending hours (a <c>timestamp[]</c>, empty when none). <c>$1</c> and <c>$2</c>
    /// are the guard's window. It is built from the same CTEs as <see cref="SqlFor(string, bool, bool, string, bool)"/>, so the mark and the hours are the
    /// ones the unbound statement computes for itself. It reads catalog rows and the mark's two watermarks only, never the rollup.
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
    /// The three arms of the rollup half, which read disjoint hours: the child below <paramref name="childEnd"/> less the <paramref name="pending"/> hours,
    /// the rollup from <paramref name="rollupStart"/> on, and the rollup for the pending hours. The unbound and the bound statement differ only in the three
    /// expressions they pass.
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
