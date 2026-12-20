/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_predicate_stats</c> — which columns are filtered on and how badly the planner
/// estimated them (#2603).
///
/// <para><b>Newest per predicate, NOT differenced.</b> Unlike the wait and kernel profiles, these counters
/// are not useful as a rate: the question is "does this column deserve an index", and the answer comes from
/// the accumulated shape of the workload rather than from what happened in the last five minutes. A delta
/// would also fight the sampler, which fires on a fraction of executions.</para>
///
/// <para><b><c>filtered_pct</c> is computed here and guarded.</b> Rows filtered over rows evaluated is the
/// index-candidate ratio, and <c>rows_evaluated</c> can be zero — a predicate sampled at the moment it
/// evaluated nothing. Dividing anyway yields a division error that fails the whole read for one odd row.</para>
///
/// <para><b><c>sample_rate</c> travels to the caller unchanged.</b> The counts are NOT scaled up by it here.
/// Scaling would manufacture precision the sampler never had — a count of 3 at a 1% rate is not 300, it is
/// "three observations, of a sample that catches roughly one in a hundred". The panel says the rate and
/// lets a reader reason about it.</para>
/// </summary>
public static class DarlingPgPredicateStatsReader
{
    /// <param name="FilteredPct">Rows discarded as a percentage of rows evaluated. High with no index is
    /// the index-candidate signal. Null when nothing was evaluated.</param>
    /// <param name="WorstEstimateErrorRatio">How far the planner's row estimate was from reality. Large
    /// means the plan was built on a wrong number, which an index alone will not fix.</param>
    /// <param name="SampleRate">Fraction of executions the extension recorded. Usually not 1 — the default
    /// is <c>1/max_connections</c>.</param>
    public sealed record PgPredicateStatRow(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? ColumnName,
        string? Operator,
        long QueryId,
        long SampleCount,
        long RowsEvaluated,
        long RowsFiltered,
        double? FilteredPct,
        double WorstEstimateErrorRatio,
        double SampleRate,
        DateTime CaptureTime,
        string? QueryText = null);

    /* #7428: the statement text is joined AFTER the cap, in a wrapper over the ranked page, so only the page's rows
       look anything up. The text store is keyed on (server_id, queryid) with that pair as its PRIMARY KEY (#2219): an
       index lookup per row that cannot multiply one. Query id 0 and NULL find nothing and read as null. The outer
       ORDER BY repeats the inner keys plus the row's own key, so a tie is stable, and the outer LIMIT repeats the cap
       (a no-op, the page is already that size) so the cap stays the last word of the statement.

       DISTINCT ON includes database_name because this collector runs per database and a column name is only
       unique within one - the #2599 lesson applied at the read as well as the write. */
    private static string BuildPgPredicateStatsSql(string pinFilter, string rankedTotal = "", string selectTotal = "") => $"""
        WITH ranked AS (
        SELECT database_name, schema_name, table_name, column_name, operator, query_id,
               sample_count, rows_evaluated, rows_filtered,
               CASE WHEN rows_evaluated > 0
                    THEN (rows_filtered::double precision / rows_evaluated) * 100.0
               END AS filtered_pct,
               worst_estimate_error_ratio, sample_rate, collection_time{rankedTotal}
        FROM (
            SELECT DISTINCT ON (database_name, schema_name, table_name, column_name, operator, query_id)
                   database_name, schema_name, table_name, column_name, operator, query_id,
                   sample_count, rows_evaluated, rows_filtered,
                   worst_estimate_error_ratio, sample_rate, collection_time
            FROM pg_predicate_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            {pinFilter}
            ORDER BY database_name, schema_name, table_name, column_name, operator, query_id,
                     collection_time DESC
        ) AS latest
        ORDER BY rows_filtered DESC, worst_estimate_error_ratio DESC NULLS LAST
        LIMIT $4
        )
        SELECT r.database_name, r.schema_name, r.table_name, r.column_name, r.operator, r.query_id,
               r.sample_count, r.rows_evaluated, r.rows_filtered, r.filtered_pct,
               r.worst_estimate_error_ratio, r.sample_rate, r.collection_time,
               t.query_text{selectTotal}
        FROM ranked AS r
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid   = r.query_id
        ORDER BY r.rows_filtered DESC, r.worst_estimate_error_ratio DESC NULLS LAST,
                 r.database_name, r.schema_name, r.table_name, r.column_name, r.operator, r.query_id
        LIMIT $4
        """;

    /// <summary>The predicate read as it has always run: the window's first <c>$4</c> predicates by rows filtered. $1 server_id, $2/$3 window, $4 row cap.</summary>
    public static readonly string PgPredicateStatsSql = BuildPgPredicateStatsSql("");

    /// <summary>
    /// #12273: the same read pinned to one queryid in <c>$5</c>. The pin is in the window's WHERE, ahead of the cap, so every predicate
    /// the id filtered on is a candidate for the page however it would have ranked among the rest. Its own statement so the unpinned
    /// read keeps its plan.
    /// </summary>
    public static readonly string PgPredicateStatsPinnedSql = BuildPgPredicateStatsSql("AND   query_id = $5");

    /// <summary>
    /// #12291: the pinned read the single-query page uses, with the <c>database</c> filter in <c>$6</c> (NULL keeps every database) applied in the
    /// WHERE, ahead of the cap, and the count of every predicate that passes both in a <c>COUNT(*) OVER ()</c> column, taken before <c>LIMIT</c>. The cap
    /// then bounds what reaches the service, however many databases ran the statement.
    /// </summary>
    public static readonly string PgPredicateStatsDetailSql = BuildPgPredicateStatsSql(
        "AND   query_id = $5\n            AND   ($6::text IS NULL OR database_name = $6)",
        ",\n               CAST(COUNT(*) OVER () AS bigint) AS matched_total",
        ",\n               r.matched_total");

    public static Task<List<PgPredicateStatRow>> GetPgPredicateStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetPgPredicateStatsAsync(postgres, serverId, startUtc, endUtc, limit, queryId: null, cancellationToken);

    /// <summary>
    /// #12273: the read pinned to <paramref name="queryId"/> (null reads exactly what the overload above reads). A pinned read returns
    /// the predicates that id filtered on even when they rank below <paramref name="limit"/> among the window's.
    /// </summary>
    public static async Task<List<PgPredicateStatRow>> GetPgPredicateStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        long? queryId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgPredicateStatRow>();
        await using var command = postgres.CreateCommand(queryId is null ? PgPredicateStatsSql : PgPredicateStatsPinnedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, the convention every PostgreSQL read here follows. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        if (queryId is not null)
            command.Parameters.AddWithValue(queryId.Value);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadRow(reader));
        }

        return rows;
    }

    /// <summary>
    /// #12291: at most <paramref name="limit"/> predicates of one queryid and the count of every predicate the id filtered on in the window
    /// (after the optional <paramref name="database"/> filter), so the single-query page reports the total without reading the rows past its cap.
    /// </summary>
    public static async Task<(List<PgPredicateStatRow> Rows, int Total)> GetPgPredicateStatsForQueryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        long queryId, string? database, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgPredicateStatRow>();
        var total = 0;
        await using var command = postgres.CreateCommand(PgPredicateStatsDetailSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(database) ? DBNull.Value : database, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            total = reader.IsDBNull(14) ? 0 : (int)reader.GetInt64(14);
            rows.Add(ReadRow(reader));
        }

        return (rows, total);
    }

    private static PgPredicateStatRow ReadRow(NpgsqlDataReader reader) => new(
        DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
        SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
        TableName: reader.IsDBNull(2) ? null : reader.GetString(2),
        ColumnName: reader.IsDBNull(3) ? null : reader.GetString(3),
        Operator: reader.IsDBNull(4) ? null : reader.GetString(4),
        QueryId: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
        SampleCount: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
        RowsEvaluated: reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
        RowsFiltered: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
        FilteredPct: reader.IsDBNull(9) ? null : reader.GetDouble(9),
        WorstEstimateErrorRatio: reader.IsDBNull(10) ? 0 : reader.GetDouble(10),
        SampleRate: reader.IsDBNull(11) ? 1.0 : reader.GetDouble(11),
        CaptureTime: reader.IsDBNull(12)
            ? default
            : DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc),
        QueryText: reader.IsDBNull(13) ? null : reader.GetString(13));
}
