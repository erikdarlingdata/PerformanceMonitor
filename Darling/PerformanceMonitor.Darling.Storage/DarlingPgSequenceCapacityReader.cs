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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12052: reads the stored sequence facts (<c>pg_sequence_capacity</c>) for <c>get_pg_sequence_capacity</c>: the NEWEST row per sequence from each database's newest capture in the window,
/// with the oldest stored last value in the window beside it so the read can take a rate. The headroom itself is <see cref="PgSequenceHeadroom"/>.
/// </summary>
public static class DarlingPgSequenceCapacityReader
{
    /// <param name="FirstValue">The oldest non-null last value of the sequence in the window, null when it holds none.</param>
    /// <param name="FirstAt">When <paramref name="FirstValue"/> was captured.</param>
    public sealed record PgSequenceRow(
        string? DatabaseName, string? SchemaName, string? SequenceName,
        string? OwnerSchema, string? OwnerTable, string? OwnerColumn, string? OwnerKind,
        string? ColumnType, string? DataType,
        long? LastValue, long? MinValue, long? MaxValue, long? IncrementBy, bool? Cycle, bool? Readable,
        DateTime CapturedAt, long? FirstValue, DateTime? FirstAt);

    /* The window functions run over the window's rows of one sequence: row_number picks the newest row, and first_value over an order that puts
       NULL last values after the others picks the oldest row that holds a value (a sequence unused at the first capture and used at the second still
       has a rate). The last predicate keeps only rows from the SERVER's newest capture in the window, one collection time for every database of a run, so a
       sequence that was dropped or replaced, and a database that was dropped or left out of collection, which the newest capture no longer lists, is not graded
       from an older row for the rest of the window (#12052, #12118). The newest capture is one indexed max over the server and the window, taken without the database
       filter so a named database is judged against the same run. The week stays for the rate. $1 server_id, $2 window start, $3 window end, $4 database name or NULL for all. */
    public const string SequenceSql = """
        SELECT database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column, owner_kind,
               column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable,
               collection_time, first_last_value, first_time
        FROM (
            SELECT database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column, owner_kind,
                   column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable, collection_time,
                   row_number() OVER (PARTITION BY database_name, schema_name, sequence_name ORDER BY collection_time DESC) AS rn,
                   first_value(last_value) OVER oldest AS first_last_value,
                   first_value(collection_time) OVER oldest AS first_time
            FROM pg_sequence_capacity
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text IS NULL OR database_name = $4)
            WINDOW oldest AS (PARTITION BY database_name, schema_name, sequence_name
                              ORDER BY (last_value IS NULL), collection_time
                              ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
        ) AS ranked
        WHERE rn = 1
        AND   collection_time = (SELECT max(collection_time) FROM pg_sequence_capacity
                                 WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)
        ORDER BY database_name, schema_name, sequence_name
        """;

    public static async Task<List<PgSequenceRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgSequenceRow>();
        await using var command = postgres.CreateCommand(SequenceSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            rows.Add(new PgSequenceRow(
                S(0), S(1), S(2), S(3), S(4), S(5), S(6), S(7), S(8),
                L(9), L(10), L(11), L(12), B(13), B(14),
                DateTime.SpecifyKind(reader.GetDateTime(15), DateTimeKind.Utc),
                L(16),
                reader.IsDBNull(17) ? null : DateTime.SpecifyKind(reader.GetDateTime(17), DateTimeKind.Utc)));
        }

        return rows;
    }
}
