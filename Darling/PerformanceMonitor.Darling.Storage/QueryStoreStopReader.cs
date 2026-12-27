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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#13633, #13665: reads which databases' Query Stores stopped in a compared period, for the web and the Viewer.</summary>
public static class QueryStoreStopReader
{
    /// <summary>
    /// #13633: the databases whose Query Store stored nothing for a part of ($2, $3], by the hourly health captures. A state holds until the next
    /// capture. The day before the window gives the state at its start.
    /// The state is NULL when there was more than one. $1 server_id, $4 database names or NULL.
    /// </summary>
    public const string StoppedSql = """
        WITH captures AS
        (
            SELECT
                database_name, capture_time, UPPER(BTRIM(actual_state)) AS state,
                LEAD(capture_time) OVER by_time AS next_time,
                COALESCE(LAG(UPPER(BTRIM(actual_state))) OVER by_time, '') AS previous_state
            FROM collect.query_store_health
            WHERE server_id = $1
            AND   capture_time > $2 - INTERVAL '1 day'
            AND   capture_time < $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            WINDOW by_time AS (PARTITION BY database_name ORDER BY capture_time)
        ),
        stopped AS
        (
            SELECT
                database_name, state, previous_state, capture_time <= $2 AS from_start,
                GREATEST(capture_time, $2) AS from_time, COALESCE(next_time, $3) AS until_time
            FROM captures
            WHERE state IN ('READ_ONLY', 'OFF', 'ERROR')
            AND   COALESCE(next_time, $3) > $2
        )
        SELECT
            database_name, CASE WHEN COUNT(DISTINCT state) = 1 THEN MIN(state) END, MIN(from_time), MAX(until_time), SUM(until_time - from_time),
            COUNT(*) FILTER (WHERE from_start OR previous_state NOT IN ('READ_ONLY', 'OFF', 'ERROR'))
        FROM stopped
        GROUP BY database_name
        ORDER BY database_name
        """;

    /// <summary><see cref="StoppedSql"/> over the period from <paramref name="start"/> to <paramref name="end"/>, or null when it could not be read.
    /// No or empty <paramref name="databases"/>: every database.</summary>
    public static async Task<IReadOnlyList<QueryStoreStop>?> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string>? databases,
        Action<Exception>? onFailure = null, int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        try
        {
            await using var command = postgres.CreateCommand(StoppedSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, databases is { Count: > 0 } ? databases.ToArray() : DBNull.Value);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var stops = new List<QueryStoreStop>();
            while (await reader.ReadAsync(cancellationToken))
            {
                stops.Add(QueryStoreStop.Of(
                    reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2), reader.GetDateTime(3), reader.GetTimeSpan(4), reader.GetInt64(5), (start, end)));
            }

            return stops;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure?.Invoke(ex);
            return null;
        }
    }
}
