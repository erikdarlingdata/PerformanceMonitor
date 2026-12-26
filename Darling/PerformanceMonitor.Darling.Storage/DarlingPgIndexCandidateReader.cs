/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12277: the stored rows <c>get_pg_index_candidates</c> ranks into index suggestions. Reads the newest sampled single-column
/// predicates of <c>pg_predicate_stats</c> and the btree indexes of the newest <c>pg_index_usage_stats</c> capture of each table named.
/// Foreign keys come from <see cref="DarlingPgIndexGapsReader"/>. Reads no monitored server.
/// </summary>
public static class DarlingPgIndexCandidateReader
{
    /// <summary>The operator symbols a btree index can serve: equality and the four range operators. LIKE, NOT EQUAL and the rest are left out, since an index on the column would not be used for them.</summary>
    public static readonly IReadOnlyList<string> IndexableOperators = ["=", "<", "<=", ">", ">="];

    /// <summary>The most predicates one read returns, so one chatty server cannot make the answer unbounded. The read asks for one more and reports <see cref="QualstatsRead.Truncated"/> when it got it (#12317).</summary>
    public const int MaxPredicates = 5000;

    /// <param name="SampleCount">Sampled executions, not calls: pg_qualstats records a fraction of them (<paramref name="SampleRate"/>).</param>
    public sealed record QualstatsRow(
        string? DatabaseName, string? SchemaName, string? TableName, string? ColumnName, string? Operator, long QueryId,
        long SampleCount, long RowsEvaluated, long RowsFiltered, double SampleRate, DateTime? CollectedAt = null);

    /// <param name="Rows">At most the cap, the busiest predicates by rows filtered.</param>
    /// <param name="Truncated">True when more predicates matched than the cap: every count built from <paramref name="Rows"/> then covers the busiest ones only.</param>
    public sealed record QualstatsRead(List<QualstatsRow> Rows, bool Truncated);

    /// <param name="IsPartial">A partial index serves only the rows its predicate admits, so it is never said to cover a candidate.</param>
    public sealed record ExistingIndexRow(
        string? DatabaseName, string? SchemaName, string? TableName, string? IndexName, string? IndexMethod, string? IndexDefinition,
        bool IsValid, bool IsPartial, bool IsExpression);

    /// <summary>$1 server_id, $2/$3 window (naive UTC), $4 database name or NULL for all, $5 the indexable operator symbols, $6 the cap plus one (the extra row only says the read was cut).</summary>
    public const string QualstatsSql = """
        SELECT database_name, schema_name, table_name, column_name, operator, query_id,
               sample_count, rows_evaluated, rows_filtered, sample_rate, collection_time
        FROM (
            SELECT DISTINCT ON (database_name, schema_name, table_name, column_name, operator, query_id)
                   database_name, schema_name, table_name, column_name, operator, query_id,
                   sample_count, rows_evaluated, rows_filtered, sample_rate, collection_time
            FROM pg_predicate_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text IS NULL OR database_name = $4)
            AND   operator = ANY($5::text[])
            ORDER BY database_name, schema_name, table_name, column_name, operator, query_id, collection_time DESC
        ) AS latest
        /* A predicate that filtered nothing gives an index nothing to skip. */
        WHERE rows_filtered > 0
        /* A statement that the service itself sends names no candidate. */
        AND   NOT EXISTS (
            SELECT 1
            FROM collect.pg_statement_text AS own
            WHERE own.server_id = $1
            AND   own.queryid = latest.query_id
            AND   jsonb_array_length(own.own_entries) > 0
        )
        ORDER BY rows_filtered DESC, database_name, schema_name, table_name, column_name, operator, query_id
        LIMIT $6
        """;

    /* The index rows of the newest usage capture of each wanted table, the anchor GapsSql uses for the foreign key source: an index dropped or renamed since the previous capture is not in the newest one, so it is not listed
       (#12317). The collector skips an index under 64 kB, so a table with no row here has indexes this read cannot see (the caller says "unknown"). */
    /// <summary>$1 server_id, $2/$3 window (naive UTC), $4/$5/$6 database, schema and table names, position by position.</summary>
    public const string ExistingIndexesSql = """
        WITH wanted AS (
            SELECT database_name, schema_name, table_name
            FROM unnest($4::text[], $5::text[], $6::text[]) AS w(database_name, schema_name, table_name)
        ),
        latest AS (
            SELECT u.database_name, u.schema_name, u.table_name, max(u.collection_time) AS t
            FROM pg_index_usage_stats AS u
            JOIN wanted AS w
              ON  w.database_name IS NOT DISTINCT FROM u.database_name
              AND w.schema_name   IS NOT DISTINCT FROM u.schema_name
              AND w.table_name    IS NOT DISTINCT FROM u.table_name
            WHERE u.server_id = $1
            AND   u.collection_time > $2
            AND   u.collection_time <= $3
            GROUP BY u.database_name, u.schema_name, u.table_name
        )
        SELECT DISTINCT ON (u.database_name, u.schema_name, u.table_name, u.index_name)
               u.database_name, u.schema_name, u.table_name, u.index_name, u.index_method, u.index_definition,
               u.is_valid, u.is_partial, u.is_expression
        FROM pg_index_usage_stats AS u
        JOIN latest AS l
          ON  l.database_name IS NOT DISTINCT FROM u.database_name
          AND l.schema_name   IS NOT DISTINCT FROM u.schema_name
          AND l.table_name    IS NOT DISTINCT FROM u.table_name
          AND l.t = u.collection_time
        WHERE u.server_id = $1
        ORDER BY u.database_name, u.schema_name, u.table_name, u.index_name, u.collection_time DESC
        """;

    /// <summary>Whether the window holds any stored predicate, one that names a candidate or not. A run that could not read every database
    /// logs a note, so it stores rows and is not a clean run.</summary>
    public static async Task<bool> HoldsPredicatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int timeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_predicate_stats WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    public static Task<QualstatsRead> ReadQualstatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName,
        CancellationToken cancellationToken = default) =>
        ReadQualstatsAsync(postgres, serverId, startUtc, endUtc, databaseName, MaxPredicates, cancellationToken);

    /// <param name="maxPredicates">The cap. A parameter so a test can reach it with a few rows, and so the shared composition (#12277) can name it: the tools always read <see cref="MaxPredicates"/>.</param>
    public static async Task<QualstatsRead> ReadQualstatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName,
        int maxPredicates, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<QualstatsRow>();
        await using var command = postgres.CreateCommand(QualstatsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, IndexableOperators.ToArray());
        command.Parameters.AddWithValue(maxPredicates + 1);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            rows.Add(new QualstatsRow(
                S(0), S(1), S(2), S(3), S(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 1.0 : reader.GetDouble(9),
                reader.IsDBNull(10) ? null : DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)));
        }

        /* One row past the cap means the read was cut: drop it, so the caller's counts are the cap's and it can say so (#12317). */
        var truncated = rows.Count > maxPredicates;
        if (truncated)
            rows.RemoveRange(maxPredicates, rows.Count - maxPredicates);

        return new QualstatsRead(rows, truncated);
    }

    public static async Task<List<ExistingIndexRow>> ReadExistingIndexesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        IReadOnlyList<(string? Database, string? Schema, string? Table)> tables, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<ExistingIndexRow>();
        if (tables.Count == 0)
            return rows;

        await using var command = postgres.CreateCommand(ExistingIndexesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Database).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Schema).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Table).ToArray());

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            rows.Add(new ExistingIndexRow(
                S(0), S(1), S(2), S(3), S(4), S(5),
                reader.IsDBNull(6) || reader.GetBoolean(6),
                !reader.IsDBNull(7) && reader.GetBoolean(7),
                !reader.IsDBNull(8) && reader.GetBoolean(8)));
        }

        return rows;
    }
}
