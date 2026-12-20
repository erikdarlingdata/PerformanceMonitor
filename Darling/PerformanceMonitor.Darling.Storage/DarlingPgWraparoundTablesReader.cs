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
/// #12133: reads the stored relations that hold each database's wraparound floor (<c>pg_wraparound_tables</c>) for <c>get_pg_wraparound_tables</c>: every row of the
/// server's newest capture in the window, oldest unfrozen id first. One collection time covers every database of a run, so a database dropped since an older run is not
/// listed from that run.
/// </summary>
public static class DarlingPgWraparoundTablesReader
{
    public sealed record PgWraparoundTableRow(
        string? DatabaseName, string? SchemaName, string? RelationName, string? RelKind,
        string? OwnerSchema, string? OwnerTable,
        long? XidAge, long? MultixidAge, long? RelPages, bool? IsTemp,
        DateTime CapturedAt);

    /* The newest capture is one indexed max over the server and the window, taken without the database filter so a named database is judged against the same run.
       The sort is the older of the two raw ages (both counters wrap at 2^31, which pct_toward_wraparound is measured against), so the first row is the nearest wall. It is not the relation the alert for one counter names: the tool marks each database's oldest relation per counter itself (holds_floor_of), over every row this read returns. $1 server_id, $2 window start, $3 window end, $4 database name or NULL for all. */
    public const string RowsSql = """
        SELECT database_name, schema_name, relation_name, relkind, owner_schema, owner_table,
               xid_age, multixid_age, relpages, is_temp, collection_time
        FROM pg_wraparound_tables
        WHERE server_id = $1
        AND   collection_time = (SELECT max(collection_time) FROM pg_wraparound_tables
                                 WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)
        AND   ($4::text IS NULL OR database_name = $4)
        ORDER BY greatest(coalesce(xid_age, 0), coalesce(multixid_age, 0)) DESC, database_name, schema_name, relation_name
        """;

    /// <summary>The server's newest capture in the window whatever the database filter, so a filter that names no database reads as empty and a window with no capture reads as unavailable.</summary>
    public const string LatestSql = """
        SELECT max(collection_time) FROM pg_wraparound_tables
        WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
        """;

    public static async Task<DateTime?> LatestCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LatestSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime t ? DateTime.SpecifyKind(t, DateTimeKind.Utc) : null;
    }

    public static async Task<List<PgWraparoundTableRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgWraparoundTableRow>();
        await using var command = postgres.CreateCommand(RowsSql);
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
            rows.Add(new PgWraparoundTableRow(
                S(0), S(1), S(2), S(3), S(4), S(5),
                L(6), L(7), L(8), reader.IsDBNull(9) ? null : reader.GetBoolean(9),
                DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)));
        }

        return rows;
    }
}
