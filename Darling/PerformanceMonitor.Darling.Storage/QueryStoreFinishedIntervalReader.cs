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
    /// The databases of the server's newest raw collection in ($3, $4]: $1 server, $2 databases (NULL = all). The newest time is a scalar subquery, so it bounds
    /// the index scan and the chunks. The first row has no database and carries the collection time, which stands when $2 has no row there.
    /// </summary>
    public const string NewestCollectionSql = """
        WITH newest AS MATERIALIZED
        (
            SELECT s.collection_time
            FROM collect.query_store_stats AS s
            WHERE s.server_id = $1
            AND   s.collection_time > $3
            AND   s.collection_time <= $4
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
        SELECT r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond', r.error_message
        FROM collect.collection_log AS r
        WHERE r.server_id = $1
        AND   r.collector_name = 'query_store'
        AND   r.collection_time > $2
        AND   {CollectorWatchRules.GoodRunPredicateSql}
        ORDER BY r.collection_time DESC
        LIMIT 1
        """;

    /// <summary>#13437: <see cref="NewestRunSql"/> for the runs before it too, read only when the newest one failed to read a database. The limit is
    /// about two days of runs every five minutes.</summary>
    public static readonly string RecentRunsSql = NewestRunSql.Replace("LIMIT 1", "LIMIT 500", StringComparison.Ordinal);

    /// <summary>#13437: the start of the first interval the collection at $2 stored: $1 server. The first run of a server stores intervals that began before it.</summary>
    public const string FirstIntervalSql = """
        SELECT min(COALESCE(r.interval_start_time_utc, r.collection_time))
        FROM collect.query_store_stats AS r
        WHERE r.server_id = $1
        AND   r.collection_time = $2
        """;

    /// <summary>
    /// Each database's own interval length from the newest health capture at or before a period's end, or the first one in the day after it:
    /// $1 server, $2 period end, $3 databases (NULL = all). A database with Query Store off or read-only opens no interval.
    /// </summary>
    public const string LengthsSql = """
        SELECT h.database_name, h.interval_length_minutes
        FROM collect.query_store_health AS h
        WHERE h.server_id = $1
        AND   h.capture_time =
              COALESCE
              (
                  (
                      SELECT max(m.capture_time)
                      FROM collect.query_store_health AS m
                      WHERE m.server_id = $1
                      AND   m.capture_time <= $2
                  ),
                  (
                      SELECT min(m.capture_time)
                      FROM collect.query_store_health AS m
                      WHERE m.server_id = $1
                      AND   m.capture_time > $2
                      AND   m.capture_time <= $2 + interval '1 day'
                  )
              )
        AND   h.interval_length_minutes > 0
        AND   h.database_name IS NOT NULL
        AND   COALESCE(h.actual_state, '') NOT IN ('OFF', 'READ_ONLY')
        AND   ($3::text[] IS NULL OR h.database_name = ANY($3))
        """;

    /// <summary>The compared window for a picked range on one server. <paramref name="shiftDays"/>: how many days before it the baseline is (#13437), 0 for none.</summary>
    public static async Task<QueryStoreFinishedIntervals.Window> ResolveAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end, int shiftDays, IReadOnlyCollection<string>? databases, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        static NpgsqlParameter<DateTime> Time(DateTime value) => new() { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };
        NpgsqlParameter Databases() => new()
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = databases is { Count: > 0 } ? databases.ToArray() : DBNull.Value,
        };

        async Task<(DateTime? Collected, List<QueryStoreFinishedIntervals.Sample> Samples)> CollectionAsync(DateTime after, DateTime upTo)
        {
            DateTime? collected = null;
            var samples = new List<QueryStoreFinishedIntervals.Sample>();
            await using var command = new NpgsqlCommand(NewestCollectionSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Databases());
            command.Parameters.Add(Time(after));
            command.Parameters.Add(Time(upTo));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                collected = reader.GetDateTime(0);
                if (reader.GetInt32(4) == 1)
                {
                    samples.Add(new(
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                        reader.IsDBNull(3) ? null : reader.GetTimeSpan(3)));
                }
            }

            return (collected, samples);
        }

        async Task<Dictionary<string, long>> LengthsAsync(DateTime at)
        {
            var lengths = new Dictionary<string, long>(StringComparer.Ordinal);
            await using var command = new NpgsqlCommand(LengthsSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Time(at));
            command.Parameters.Add(Databases());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                lengths[reader.GetString(0)] = reader.GetInt64(1);
            }

            return lengths;
        }

        async Task<List<QueryStoreFinishedIntervals.Run>> RunsAsync(string sql)
        {
            var runs = new List<QueryStoreFinishedIntervals.Run>();
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Time(QueryStoreFinishedIntervals.RunFloor(start)));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                runs.Add(new(reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
            }

            return runs;
        }

        var (newest, newestSamples) = await CollectionAsync(DateTime.MinValue, DateTime.MaxValue);
        var stored = newest;
        if (newest is null)
        {
            await using var command = new NpgsqlCommand(AppliedThroughSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            newest = await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }

        var runs = await RunsAsync(NewestRunSql);
        newest = QueryStoreFinishedIntervals.NewestCollection(runs.Count > 0 ? runs[0].Start : null, newest);
        if (runs.Count > 0 && PartialDatabaseFailureNote.NamedDatabases(runs[0].Note).Count > 0)
        {
            /* The log's start can be some seconds late, and a late one would finish an interval that was still open. */
            runs = (await RunsAsync(RecentRunsSql)).Select((run, i) => i == 0 ? run : run with { Start = run.Start.AddMinutes(-1) }).ToList();
        }

        /* The lengths in force at both ends of a period. A period that reaches the newest collection has it at its end already. */
        async Task<QueryStoreFinishedIntervals.Period> PeriodAsync(DateTime from, DateTime to)
        {
            var samples = stored is null ? [] : new List<QueryStoreFinishedIntervals.Sample>(
                stored <= to ? newestSamples : (await CollectionAsync(QueryStoreFinishedIntervals.RunFloor(from), to)).Samples);
            if (stored > from)
            {
                samples.AddRange((await CollectionAsync(QueryStoreFinishedIntervals.RunFloor(from), from)).Samples);
            }

            return new(await LengthsAsync(to), samples);
        }

        var periods = new List<QueryStoreFinishedIntervals.Period> { await PeriodAsync(start, end) };
        if (shiftDays > 0)
        {
            var before = end.AddDays(-shiftDays);
            periods.Add(await PeriodAsync(start.AddDays(-shiftDays), before < start ? before : start));
        }

        return QueryStoreFinishedIntervals.Resolve(start, end, newest, periods, QueryStoreFinishedIntervals.LastReads(runs), databases);
    }

    /// <summary>#13437: where the counted intervals of a window start when its oldest raw collection is <paramref name="floor"/>: before that collection,
    /// because it stored intervals that had already begun. Never before <paramref name="start"/>, and null when nothing starts later than it.</summary>
    public static async Task<DateTime?> CountedFromAsync(
        NpgsqlConnection connection, int serverId, DateTime? floor, DateTime start, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (floor is not { } collected || collected <= start)
        {
            return null;
        }

        await using var command = new NpgsqlCommand(FirstIntervalSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collected, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime first && first > start ? first : null;
    }
}
