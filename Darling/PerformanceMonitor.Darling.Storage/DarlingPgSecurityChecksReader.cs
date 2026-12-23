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
/// #12816: the current <c>pg_security_checks</c> rows of a server: one row per server check and one per database check per database, from the
/// captures of the newest day, so a database that left is not shown.
/// </summary>
public static class DarlingPgSecurityChecksReader
{
    public sealed record PgSecurityCheckRow(
        string CheckName, string Scope, string? DatabaseName, string State, long? ItemCount, string? Items, string? Reason, DateTime CapturedAt);

    /* $1 server_id. A server check keeps one row: the newest capture, a database that could read it before one that could not.
       The order is warning, review, not_visible, ok, not_applicable. */
    public const string LatestSql = """
        WITH newest AS (
            SELECT max(collection_time) AS at FROM pg_security_checks WHERE server_id = $1
        ),
        picked AS (
            SELECT DISTINCT ON (check_name, CASE WHEN scope = 'database' THEN database_name END)
                   check_name, scope, CASE WHEN scope = 'database' THEN database_name END AS database_name,
                   state, item_count, items, reason, collection_time
            FROM pg_security_checks, newest
            WHERE server_id = $1
            AND   collection_time >= newest.at - interval '1 day'
            ORDER BY check_name, CASE WHEN scope = 'database' THEN database_name END,
                     collection_time DESC, (state = 'not_visible'), pg_security_checks.database_name
        )
        SELECT check_name, scope, database_name, state, item_count, items, reason, collection_time
        FROM picked
        ORDER BY array_position(ARRAY['warning', 'review', 'not_visible', 'ok', 'not_applicable'], state), check_name, database_name
        """;

    public static async Task<IReadOnlyList<PgSecurityCheckRow>> GetLatestAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });

        var rows = new List<PgSecurityCheckRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgSecurityCheckRow(
                reader.GetString(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)));
        }

        return rows;
    }
}
