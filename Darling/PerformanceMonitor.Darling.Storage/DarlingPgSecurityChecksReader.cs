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
/// captures of the newest day. A dropped database stays in the answer for up to a day, marked old.
/// </summary>
public static class DarlingPgSecurityChecksReader
{
    public sealed record PgSecurityCheckRow(
        string CheckName, string Scope, string? DatabaseName, string State, long? ItemCount, string? Items, string? Reason, DateTime CapturedAt,
        bool IsOld = false);

    /* $1 server_id. A server check keeps one row: the newest capture, the worst state that a database could read, and a missing grant last.
       A row is old when a newer run left its database out, or when it is more than a day before $2 (now, or the end
       of a past range). $3 is the last capture time to read, infinity for the current checks.
       The order is warning, review, not_visible, ok, not_applicable. */
    public const string LatestSql = """
        WITH newest AS (
            SELECT max(collection_time) AS at FROM pg_security_checks WHERE server_id = $1 AND collection_time <= $3
        ),
        picked AS (
            SELECT DISTINCT ON (check_name, CASE WHEN scope = 'database' THEN database_name END)
                   check_name, scope, CASE WHEN scope = 'database' THEN database_name END AS database_name,
                   state, item_count, items, reason, collection_time,
                   collection_time < newest.at OR collection_time < $2::timestamp - interval '1 day' AS is_old
            FROM pg_security_checks, newest
            WHERE server_id = $1
            AND   collection_time >= newest.at - interval '1 day'
            AND   collection_time <= $3
            ORDER BY check_name, CASE WHEN scope = 'database' THEN database_name END,
                     collection_time DESC, array_position(ARRAY['warning', 'review', 'ok', 'not_applicable', 'not_visible'], state),
                     (reason LIKE 'Grant %') NULLS FIRST, pg_security_checks.database_name
        )
        SELECT check_name, scope, database_name, state, item_count, items, reason, collection_time, is_old
        FROM picked
        ORDER BY array_position(ARRAY['warning', 'review', 'not_visible', 'ok', 'not_applicable'], state), check_name, database_name
        """;

    /* $1 server_id, $2 the managed platforms' own databases. The hourly database list holds what the login cannot connect to. The rules are those of
       the collector's own list: connectable, no template, in the schedule's scope (the server's own before the fleet's) and not excluded. */
    public const string NotReadSql = """
        WITH newest AS (
            SELECT max(collection_time) AS at FROM pg_security_checks WHERE server_id = $1
        ),
        scope AS (
            SELECT databases FROM config.config_collector_schedules
            WHERE collector_name = 'pg_security_checks' AND (server_id = $1 OR server_id IS NULL) AND databases IS NOT NULL
            ORDER BY server_id NULLS LAST
            LIMIT 1
        )
        SELECT d.database_name
        FROM pg_database_size_stats AS d, newest
        WHERE d.server_id = $1
        AND   d.collection_time = (SELECT max(l.collection_time) FROM pg_database_size_stats AS l WHERE l.server_id = $1)
        AND   d.collection_time >= newest.at - interval '1 day'
        AND   d.allows_connections AND NOT d.is_template AND d.database_name <> ALL ($2)
        AND   NOT EXISTS (SELECT 1 FROM scope WHERE cardinality(scope.databases) > 0 AND NOT d.database_name = ANY (scope.databases))
        AND   NOT EXISTS (SELECT 1 FROM config.config_monitored_servers AS m
                          WHERE m.server_id = $1 AND d.database_name = ANY (m.excluded_databases))
        AND   NOT EXISTS (SELECT 1 FROM pg_security_checks AS c
                          WHERE c.server_id = $1 AND c.collection_time = newest.at AND c.database_name = d.database_name)
        ORDER BY d.database_name
        """;

    /// <summary>The databases of the newest stored database list that the newest check run did not read.</summary>
    public static async Task<IReadOnlyList<string>> GetNotReadDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(NotReadSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { Value = (string[])[.. PerformanceMonitor.Common.VendorControlledPostgresDatabase.Names] });

        var names = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>The last logged run of the collector, all null when none is logged.</summary>
    public static async Task<(string? Status, string? Error, DateTime? AtUtc)> GetLastRunAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { Value = PgSecurityChecksTable.TableName });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? (reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc))
            : (null, null, null);
    }

    /// <summary>The current checks.</summary>
    public static Task<IReadOnlyList<PgSecurityCheckRow>> GetLatestAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        GetLatestAsync(postgres, serverId, null, cancellationToken);

    /// <summary>The checks as they stood at <paramref name="asOfUtc"/>, or the current ones when it is null.</summary>
    public static async Task<IReadOnlyList<PgSecurityCheckRow>> GetLatestAsync(
        NpgsqlDataSource postgres, int serverId, DateTime? asOfUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(asOfUtc ?? DateTime.UtcNow, DateTimeKind.Unspecified) });
        /* A reader whose clock is behind the service still gets the newest capture: Npgsql sends MaxValue as infinity. */
        command.Parameters.Add(new NpgsqlParameter { Value = asOfUtc is { } end ? DateTime.SpecifyKind(end, DateTimeKind.Unspecified) : DateTime.MaxValue });

        var rows = new List<PgSecurityCheckRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgSecurityCheckRow(
                reader.GetString(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc),
                reader.GetBoolean(8)));
        }

        return rows;
    }
}
