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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#13342: reads what <see cref="QueryStoreFinishedIntervals.Resolve"/> needs from the store, for the web and the Viewer.</summary>
public static class QueryStoreFinishedIntervalReader
{
    /// <summary>
    /// The databases of the server's newest raw collection: $1 server, $2 databases (NULL = all). The newest time is a scalar subquery, so it bounds
    /// the index scan and the chunks. The first row has no database and carries the collection time, which stands when $2 has no row there.
    /// </summary>
    public const string NewestCollectionSql = """
        WITH newest AS MATERIALIZED
        (
            SELECT s.collection_time
            FROM collect.query_store_stats AS s
            WHERE s.server_id = $1
            ORDER BY s.collection_time DESC
            LIMIT 1
        )
        SELECT n.collection_time, NULL::text AS database_name, NULL::timestamp AS interval_start, NULL::interval AS interval_length, 0 AS ord
        FROM newest AS n
        UNION ALL
        SELECT r.collection_time, r.database_name, max(r.interval_start_time_utc), max(r.interval_end_time_utc - r.interval_start_time_utc), 1
        FROM collect.query_store_stats AS r
        WHERE r.server_id = $1
        AND   r.collection_time = (SELECT n.collection_time FROM newest AS n)
        AND   ($2::text[] IS NULL OR r.database_name = ANY($2))
        GROUP BY r.collection_time, r.database_name
        ORDER BY ord
        """;

    /// <summary>The newest collection the interval table took, for a server whose raw rows have aged out: $1 server.</summary>
    public const string AppliedThroughSql = "SELECT c.applied_through FROM collect.query_store_interval_wide_coverage AS c WHERE c.server_id = $1";

    /// <summary>
    /// When the newest good Query Store run began: $1 server, $2 floor. A run that found nothing new stores no row, and still shows that every interval
    /// that ended before it is whole. The log's time is the run's end, so its duration comes off.
    /// </summary>
    public const string NewestRunSql = $"""
        SELECT r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond'
        FROM collect.collection_log AS r
        WHERE r.server_id = $1
        AND   r.collector_name = 'query_store'
        AND   r.collection_time > $2
        AND   {CollectorWatchRules.GoodRunPredicateSql}
        ORDER BY r.collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// Each database's own interval length from the newest health capture up to a day after the picked end: $1 server, $2 picked end, $3 databases
    /// (NULL = all). A database with Query Store off or read-only opens no interval.
    /// </summary>
    public const string LengthsSql = """
        SELECT h.database_name, h.interval_length_minutes
        FROM collect.query_store_health AS h
        WHERE h.server_id = $1
        AND   h.capture_time =
              (
                  SELECT max(m.capture_time)
                  FROM collect.query_store_health AS m
                  WHERE m.server_id = $1
                  AND   m.capture_time <= $2 + interval '1 day'
              )
        AND   h.interval_length_minutes > 0
        AND   h.database_name IS NOT NULL
        AND   COALESCE(h.actual_state, '') NOT IN ('OFF', 'READ_ONLY')
        AND   ($3::text[] IS NULL OR h.database_name = ANY($3))
        """;

    /// <summary>The compared window for a picked range on one server.</summary>
    public static async Task<QueryStoreFinishedIntervals.Window> ResolveAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string>? databases, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        NpgsqlParameter Databases() => new()
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = databases is { Count: > 0 } ? databases.ToArray() : DBNull.Value,
        };

        DateTime? newest = null;
        var samples = new List<QueryStoreFinishedIntervals.Sample>();
        await using (var command = new NpgsqlCommand(NewestCollectionSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Databases());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = reader.GetDateTime(0);
                if (reader.GetInt32(4) == 1)
                {
                    samples.Add(new(
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                        reader.IsDBNull(3) ? null : reader.GetTimeSpan(3)));
                }
            }
        }

        if (newest is null)
        {
            await using var command = new NpgsqlCommand(AppliedThroughSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            newest = await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }

        if (newest is null || newest < end)
        {
            await using var command = new NpgsqlCommand(NewestRunSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(QueryStoreFinishedIntervals.RunFloor(start, newest), DateTimeKind.Unspecified) });
            if (await command.ExecuteScalarAsync(cancellationToken) is DateTime run && (newest is null || run > newest))
            {
                newest = run;
            }
        }

        var lengths = new Dictionary<string, long>(StringComparer.Ordinal);
        await using (var command = new NpgsqlCommand(LengthsSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            command.Parameters.Add(Databases());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                lengths[reader.GetString(0)] = reader.GetInt64(1);
            }
        }

        return QueryStoreFinishedIntervals.Resolve(start, end, newest, lengths, samples);
    }
}
