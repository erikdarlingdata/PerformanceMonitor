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
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #6073: the store read behind <c>get_query_store_aborts</c>. For one server and window it counts each query's Query Store
/// runs by outcome (Regular, Aborted for a client timeout or cancel, Exception) and ranks the queries by aborted plus exception
/// runs, then by their share of the query's own runs.
///
/// <para><b>Same source and window logic as <c>get_query_store_top</c>.</b> The raw read dedupes the open interval's repeated
/// snapshots exactly as <c>DarlingDataReader.QueryStoreTopSql</c> does (same partition, newest snapshot wins), and the table read
/// takes <c>query_store_interval_wide</c> under the same gate, the same read-only REPEATABLE READ snapshot, the same
/// <c>first_execution_time</c> floor and ceiling (#4605, #5523, the start-placed margin of #7814) and the same narrowed edge margin (#5882), so the two reads count
/// one query's runs the same way. It does NOT read the daily summary: it always counts the interval rows, so its totals are never
/// the daily summary's approximate ones.</para>
///
/// <para>Rows are grouped by (database, query_id, query_hash), so a query's plans, replica roles and outcome rows fold into one
/// line. $1 server_id, $2 window start, $3 window end (naive UTC; the window is <c>[$2, $3)</c> by the interval's start, so the interval that starts at $3 belongs to the next window), $4 row cap, $5 databases (<c>text[]</c>, NULL for all).</para>
/// </summary>
internal static class DarlingQueryStoreAbortsReader
{
    internal readonly record struct AbortRow(
        string DatabaseName, long QueryId, string QueryHash, long RegularRuns, long AbortedRuns, long ExceptionRuns, long TotalRuns,
        double? AvgAbortedDurationMs, DateTime? LastFailedTime, string? QueryText);

    /// <summary>The rows, the interval-table plan when that table served them (null when the raw tier did), and whether the raw tier
    /// answered in place of a table read that faulted (#10687): the gate failed, or it chose the table and the table read faulted, a
    /// timeout included. Raw then holds only what it still retains, so its empty page is not a measured zero.</summary>
    internal readonly record struct AbortsRead(List<AbortRow> Rows, QueryStoreIntervalWide.WideReadPlan? Table, bool TableFaulted = false);

    /// <summary>The raw window both steps of <see cref="RawPrefix"/> read: the server, the interval's start placed in the window, the
    /// collection_time slack and ceiling, and the database list. Columns are unqualified, so the join's own columns carry other names.</summary>
    private const string RawWindowWhere = $$"""
            WHERE server_id = $1
            /* #7814: placed by the interval's start and bounded by collection_time for chunk exclusion only, as the top read's raw dedupe is
               (DarlingDataReader.QueryStoreTopSql), so this read and get_query_store_top list the same intervals for one window. */
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   collection_time >= $2 - {{QueryStoreIntervalWide.CollectionFloorSlackSql}}
            AND   collection_time <= $3 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>The raw dedupe: <c>DarlingDataReader.QueryStoreTopSql</c>'s own, with no outcome filter (the denominator needs the Regular rows).
    /// <para>#11774: two phases over the raw window. Phase 1 (<c>failing</c>) dedupes the Aborted and Exception rows only, <c>groups</c> sums their runs
    /// per (database, query id, query hash) as the tail's <c>failed_runs</c>, <c>elig</c> drops the monitor's own statements by the tail's test,
    /// and <c>thr</c> is the <c>$4</c>-th largest <c>failed_runs</c> (0 when fewer groups, or when a group has a NULL key). <c>cand</c> keeps the
    /// pairs at or above it, ties included, so the tail's share tie-break stays exact. Phase 2 (<c>deduped</c>) numbers every row, the Regular
    /// ones too (the denominator), of the candidate pairs only, through one join. The join is NULL-safe: a NULL database or query id joins its own
    /// kind. The COALESCE also matches a NULL database name to '' and a NULL query id to -1, which only adds whole groups the tail ranks as it does
    /// over the full window.</para></summary>
    private const string RawPrefix = $$"""
        WITH failing AS MATERIALIZED (
            SELECT
                database_name, query_id, query_hash, execution_count,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
        {{RawWindowWhere}}
            AND   execution_type_desc IN ('Aborted', 'Exception')
        ),
        groups AS MATERIALIZED (
            SELECT database_name, query_id, query_hash, CAST(COALESCE(SUM(execution_count), 0) AS bigint) AS failed_runs
            FROM failing
            WHERE rn = 1
            GROUP BY database_name, query_id, query_hash
            HAVING COALESCE(SUM(execution_count), 0) > 0
        ),
        elig AS MATERIALIZED (
            SELECT g.database_name, g.query_id, g.query_hash, g.failed_runs
            FROM groups AS g
            WHERE NOT EXISTS (SELECT 1 FROM query_store_text AS x
                              WHERE x.server_id = $1
                              AND   x.database_name = g.database_name
                              AND   x.query_id = g.query_id
                              AND   {{QueryStoreSelfStatement.SelfOfStoredText}})
        ),
        thr AS (
            SELECT CASE
                       WHEN EXISTS (SELECT 1 FROM groups WHERE database_name IS NULL OR query_id IS NULL) THEN 0
                       ELSE COALESCE((SELECT e.failed_runs FROM elig AS e ORDER BY e.failed_runs DESC OFFSET ($4 - 1) LIMIT 1), 0)
                   END AS t
        ),
        cand AS MATERIALIZED (
            SELECT DISTINCT e.database_name AS cand_database_name, e.query_id AS cand_query_id
            FROM elig AS e
            WHERE e.failed_runs >= (SELECT t FROM thr)
        ),
        deduped AS (
            SELECT
                database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            JOIN cand
              ON COALESCE(cand_database_name, '') = COALESCE(database_name, '')
             AND COALESCE(cand_query_id, -1) = COALESCE(query_id, -1)
        {{RawWindowWhere}}
        ),
        """;

    /// <summary>The interval table's head: one row per interval identity already, with the top read's own first_execution_time bounds.</summary>
    private static readonly string TablePrefix = $$"""
        WITH deduped AS (
            SELECT
                database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time,
                1 AS rn
            FROM query_store_interval_wide
            WHERE server_id = $1
            /* #7814: placed by the interval's start, as the top read's table head is (DarlingDataReader.QueryStoreTopTablePrefix). */
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        ),
        """;

    /// <summary>The columns <see cref="TableSplitPrefix"/>'s <c>deduped</c> arms project, the ones <see cref="Tail"/> reads.</summary>
    private const string TableSplitColumns =
        "database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time, 1 AS rn";

    /// <summary>The database list ($5), repeated in every arm of <see cref="TableSplitPrefix"/>.</summary>
    private const string TableSplitDatabases = "            AND   ($5::text[] IS NULL OR database_name = ANY($5))";

    /// <summary>
    /// <see cref="TablePrefix"/> as the top read's split (#9276, <see cref="DarlingDataReader.QueryStoreTopTableSplitSql"/>): two arms, each
    /// with the <c>first_execution_time</c> floor that holds for its rows, for a store whose
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> is built. The same rows and parameters.
    /// <para>#10565, #11472: the read has two phases, so it fetches the rows of the few pairs that can reach the page, not of every pair with a
    /// failed run. Phase 1 (<c>nonreg</c>) reads the non-Regular rows of the window through the same two arms with
    /// <see cref="QueryStoreRegressionBaseline.NonRegularPredicate"/> added (the predicate of
    /// <see cref="QueryStoreBackgroundIndexes.WideNonRegularFirstExec"/>, so that index can serve it), with the columns the failed-run tally needs.
    /// <c>groups</c> sums the Aborted and Exception runs per (database, query id, query hash), which is exactly the tail's <c>failed_runs</c>
    /// because every such run is a non-Regular row of the same window. <c>elig</c> drops the monitor's own statements by the tail's test, and
    /// <c>thr</c> is the <c>$4</c>-th largest <c>failed_runs</c> of the rest (0 when there are fewer groups). A group below it cannot be on the
    /// page, so <c>cand</c> keeps the pairs of the groups at or above it. Every group tied at the cut is kept, so the tail's share tie-break
    /// stays exact.</para>
    /// <para>Phase 2 (<c>deduped</c>) probes the interval table once per candidate pair and reads all its rows, the Regular ones too, because
    /// they are the denominator. So the tail computes every column of a kept pair as it would over every row of the window. The probe reads one
    /// range per pair through <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/>, which the background task builds right after
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/>. The read does not wait for that index, because <see cref="TableSql"/>,
    /// its only other statement, reads more than that.</para>
    /// <para>The probe's equality never matches a NULL database name or query id. The third arm keeps those rows: it reads the one-floor window
    /// (<see cref="TablePrefix"/>'s) for rows with a NULL key, and its <c>EXISTS</c> is a one-time test, so it reads nothing unless <c>groups</c>
    /// holds a NULL key. When it does, <c>thr</c> is 0 and every eligible pair is a candidate, so the NULL-key groups rank among the others as
    /// they do over the whole window. The third arm may add NULL-key groups with no failed run, which the tail's HAVING drops.</para>
    /// </summary>
    private static readonly string TableSplitPrefix = $$"""
        WITH nonreg AS MATERIALIZED (
            SELECT database_name, query_id, query_hash, execution_type_desc, execution_count
            FROM (
        {{QueryStoreIntervalWide.IntervalStartSplitSql(
            "database_name, query_id, query_hash, execution_type_desc, execution_count",
            TableSplitDatabases + "\n            AND   " + QueryStoreRegressionBaseline.NonRegularPredicate)}}
            ) AS f
        ),
        groups AS MATERIALIZED (
            SELECT database_name, query_id, query_hash,
                   CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc IN ('Aborted', 'Exception')), 0) AS bigint) AS failed_runs
            FROM nonreg
            GROUP BY database_name, query_id, query_hash
            HAVING COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc IN ('Aborted', 'Exception')), 0) > 0
        ),
        elig AS MATERIALIZED (
            SELECT g.database_name, g.query_id, g.query_hash, g.failed_runs
            FROM groups AS g
            WHERE NOT EXISTS (SELECT 1 FROM query_store_text AS x
                              WHERE x.server_id = $1
                              AND   x.database_name = g.database_name
                              AND   x.query_id = g.query_id
                              AND   {{QueryStoreSelfStatement.SelfOfStoredText}})
        ),
        thr AS (
            SELECT CASE
                       WHEN EXISTS (SELECT 1 FROM groups WHERE database_name IS NULL OR query_id IS NULL) THEN 0
                       ELSE COALESCE((SELECT e.failed_runs FROM elig AS e ORDER BY e.failed_runs DESC OFFSET ($4 - 1) LIMIT 1), 0)
                   END AS t
        ),
        cand AS MATERIALIZED (
            SELECT DISTINCT e.database_name, e.query_id
            FROM elig AS e
            WHERE e.failed_runs >= (SELECT t FROM thr)
        ),
        deduped AS (
            SELECT r.database_name, r.query_id, r.query_hash, r.execution_type_desc, r.execution_count, r.avg_duration_us, r.last_execution_time, 1 AS rn
            FROM cand AS c
            CROSS JOIN LATERAL (
                SELECT w.database_name, w.query_id, w.query_hash, w.execution_type_desc, w.execution_count, w.avg_duration_us, w.last_execution_time
                FROM query_store_interval_wide AS w
                WHERE w.server_id = $1
                AND   w.database_name = c.database_name
                AND   w.query_id = c.query_id
                AND   w.interval_start_time_utc IS NOT NULL
                AND   w.interval_start_time_utc >= $2
                AND   w.interval_start_time_utc < $3
                AND   w.first_execution_time >= $2 - {{QueryStoreIntervalWide.IntervalStartSlackSql}}
                AND   w.first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
                AND   ($5::text[] IS NULL OR w.database_name = ANY($5))
                UNION ALL
                SELECT w.database_name, w.query_id, w.query_hash, w.execution_type_desc, w.execution_count, w.avg_duration_us, w.last_execution_time
                FROM query_store_interval_wide AS w
                WHERE w.server_id = $1
                AND   w.database_name = c.database_name
                AND   w.query_id = c.query_id
                AND   w.interval_start_time_utc IS NULL
                AND   w.collection_time >= $2
                AND   w.collection_time < $3
                AND   w.first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                AND   w.first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
                AND   ($5::text[] IS NULL OR w.database_name = ANY($5))
            ) AS r
            UNION ALL
            SELECT
                {{TableSplitColumns}}
            FROM query_store_interval_wide
            WHERE EXISTS (SELECT 1 FROM groups WHERE database_name IS NULL OR query_id IS NULL)
            AND   server_id = $1
            AND   (database_name IS NULL OR query_id IS NULL)
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
        {{TableSplitDatabases}}
        ),
        """;

    /// <summary>
    /// Everything from the per-query fold down. The averages are execution-weighted over the aborted rows only. A query with no
    /// aborted or exception run does not pass the HAVING, so a Regular-only query never appears. The page is cut before the text
    /// lookup, so the lateral runs for the rows kept only.
    /// </summary>
    internal const string Tail = $$"""
        ranked AS (
            SELECT
                database_name,
                query_id,
                query_hash,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) AS bigint) AS regular_runs,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) AS bigint) AS aborted_runs,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception'), 0) AS bigint) AS exception_runs,
                CAST(COALESCE(SUM(execution_count), 0) AS bigint) AS total_runs,
                SUM(execution_count * CAST(avg_duration_us AS double precision)) FILTER (WHERE execution_type_desc = 'Aborted')
                    / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) / 1000.0 AS avg_aborted_duration_ms,
                MAX(last_execution_time) FILTER (WHERE execution_type_desc IN ('Aborted', 'Exception')) AS last_failed_time
            FROM deduped
            WHERE rn = 1
            GROUP BY database_name, query_id, query_hash
            HAVING COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc IN ('Aborted', 'Exception')), 0) > 0
        ),
        page AS (
            SELECT
                r.*,
                r.aborted_runs + r.exception_runs AS failed_runs,
                CAST(r.aborted_runs + r.exception_runs AS double precision) / NULLIF(r.total_runs, 0) AS failed_share
            FROM ranked AS r
            /* #6665: the monitor's own statement is left out before the cap, by the shared read-side predicate. Its text is only in
               query_store_text on Darling (the collector's drop never fires), and only the few queries with an aborted or failed run
               reach this point, so the key lookup is cheap. Rows from before the separate text fetch carry inline text the collector
               already filtered, so there is no inline fallback here. */
            WHERE NOT EXISTS (SELECT 1 FROM query_store_text AS x
                              WHERE x.server_id = $1
                              AND   x.database_name = r.database_name
                              AND   x.query_id = r.query_id
                              AND   {{QueryStoreSelfStatement.SelfOfStoredText}})
            ORDER BY r.aborted_runs + r.exception_runs DESC,
                     CAST(r.aborted_runs + r.exception_runs AS double precision) / NULLIF(r.total_runs, 0) DESC NULLS LAST,
                     r.database_name, r.query_id, r.query_hash
            LIMIT $4
        )
        SELECT
            p.database_name,
            p.query_id,
            p.query_hash,
            p.regular_runs,
            p.aborted_runs,
            p.exception_runs,
            p.total_runs,
            p.avg_aborted_duration_ms,
            p.last_failed_time,
            t.query_text
        FROM page AS p
        LEFT JOIN LATERAL (
            /* The top read's text lookup: the collector's text table first, then the newest inline text inside the read's own window. */
            SELECT COALESCE(
                       (
                           SELECT x.query_sql_text
                           FROM query_store_text AS x
                           WHERE x.server_id = $1
                           AND   x.database_name = p.database_name
                           AND   x.query_id = p.query_id
                       ),
                       (
                           SELECT s.query_text
                           FROM query_store_stats AS s
                           WHERE s.server_id = $1
                           AND   s.query_id = p.query_id
                           AND   s.database_name = p.database_name
                           AND   s.collection_time >= $2
                           AND   s.collection_time <= $3
                           AND   s.query_text IS NOT NULL
                           ORDER BY s.collection_time DESC, s.collection_id DESC
                           LIMIT 1
                       )
                   ) AS query_text
        ) AS t ON TRUE
        ORDER BY p.failed_runs DESC, p.failed_share DESC NULLS LAST, p.database_name, p.query_id, p.query_hash
        """;

    internal const string RawSql = RawPrefix + "\n" + Tail;

    internal static readonly string TableSql = TablePrefix + "\n" + Tail;

    /// <summary><see cref="TableSql"/> over <see cref="TableSplitPrefix"/>, read when the NULL-start partial index is built (#9276).</summary>
    internal static readonly string TableSplitSql = TableSplitPrefix + "\n" + Tail;

    /// <summary>
    /// Reads <paramref name="limit"/> rows. The caller asks for one more than it shows so a cut page is observed, not inferred.
    /// The interval table is tried first under <c>get_query_store_top</c>'s own gate (<see cref="DarlingDataReader.QueryStoreTopMayReadTableFor"/>
    /// and <see cref="QueryStoreIntervalWide.ResolveReadAsync"/> with no literal end and <see cref="DarlingDataReader.QueryStoreTopTableMinWindow"/>),
    /// and its measured-zero probe (<see cref="DarlingDataReader.QueryStoreWindowHasRowsOnTierAsync"/>) reads the tier and bounds this read
    /// used (<see cref="AbortsRead.Table"/>); a gate that says raw, or any fault before the rows are read, reads the raw tier. After a fault
    /// the read says so (<see cref="AbortsRead.TableFaulted"/>): raw's empty page then says nothing of the rows the table holds.
    /// </summary>
    internal static async Task<AbortsRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, DatabaseFilter databases,
        CancellationToken cancellationToken)
    {
        var tableFaulted = false;
        if (DarlingDataReader.QueryStoreTopMayReadTableFor(startUtc, endUtc, databases))
        {
            var (table, faulted) = await TryReadTableAsync(postgres, serverId, startUtc, endUtc, limit, databases, cancellationToken);
            if (table is { } served)
            {
                ReadScope.NoteSource(ReadScope.SourceIntervalTable);
                ReadScope.NoteRows(served.Rows.Count);
                return served;
            }

            tableFaulted = faulted;
        }

        List<AbortRow> rows;
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        /* #7730: the key table's test in place of the marker-only text test once the backfill has run. */
        var rawSql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, McpCommandDeadlines.ReadSeconds, RawSql, cancellationToken);
        await using (var command = new NpgsqlCommand(rawSql, connection))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            Bind(command, serverId, startUtc, endUtc, limit, databases);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            rows = await ReadRowsAsync(reader, cancellationToken);
        }

        ReadScope.NoteSource(ReadScope.SourceRaw);
        ReadScope.NoteRows(rows.Count);
        return new AbortsRead(rows, null, tableFaulted);
    }

    /// <summary>The table read, or a null read when raw answers instead. <c>Faulted</c> is true when the gate failed or the read
    /// faulted after it chose the table, false when the gate chose raw.</summary>
    private static async Task<(AbortsRead? Read, bool Faulted)> TryReadTableAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, DatabaseFilter databases,
        CancellationToken cancellationToken)
    {
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
            await using (var readOnly = new NpgsqlCommand(DarlingDataReader.SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* No literal end (UseTable's clause 4 is skipped), as the top read asks: the raw read places its window by the interval's
               start and reads every snapshot up to the collection ceiling, so for an end before applied_through it already counts each
               interval's newest snapshot, the row the table holds. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, DarlingDataReader.QueryStoreTopTableMinWindow(databases),
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionFailed)
                {
                    ReadScope.Note(ReadFallback.GateFailed);
                }

                return (null, plan.DecisionFailed);
            }

            gateDecided = true;
            if (DarlingDataReader.TestOnlyTableReadFault.Value is { } injectFault)
            {
                throw injectFault();
            }

            var splitBuilt = await QueryStoreBackgroundIndexes.IsBuiltAsync(
                connection, transaction, QueryStoreBackgroundIndexes.WideNullStartFirstExec, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var sql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(
                connection, transaction, McpCommandDeadlines.ReadSeconds, splitBuilt ? TableSplitSql : TableSql, cancellationToken);
            var edgeMargin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
                connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                sql = QueryStoreIntervalWide.WithEdgeMargin(sql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            List<AbortRow> rows;
            await using (var command = new NpgsqlCommand(sql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                Bind(command, serverId, plan.ReadStart, endUtc, limit, databases);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                rows = await ReadRowsAsync(reader, cancellationToken);
            }

            return (new AbortsRead(rows, plan), false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#6073 Query Store aborts table read", ex);
            return (null, true);
        }
    }

    private static void Bind(NpgsqlCommand command, int serverId, DateTime start, DateTime end, int limit, DatabaseFilter databases)
    {
        DarlingMcpReadParameters.AddWindow(command, serverId, start, end);
        DarlingMcpReadParameters.AddInt(command, limit);
        command.Parameters.Add(databases.Parameter());
    }

    private static async Task<List<AbortRow>> ReadRowsAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var rows = new List<AbortRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new AbortRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                reader.IsDBNull(9) ? null : reader.GetString(9)));
        }

        return rows;
    }
}
