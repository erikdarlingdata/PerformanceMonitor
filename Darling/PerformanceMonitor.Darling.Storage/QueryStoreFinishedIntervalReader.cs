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

    /// <summary>
    /// #13437: for each database of $3, which the newest run failed to read, the start of the newest good run that read it: $1 server, $2 floor. The
    /// log can be shorter than the rows, so a database without such a run is looked for in the day of collections after $4, the picked end.
    /// </summary>
    public static readonly string LastReadsSql = $"""
        SELECT
            n.name,
            COALESCE
            (
                (
                    SELECT r.collection_time - COALESCE(r.duration_ms, 0) * interval '1 millisecond' - interval '1 minute'
                    FROM collect.collection_log AS r
                    WHERE r.server_id = $1
                    AND   r.collector_name = 'query_store'
                    AND   r.collection_time > $2
                    AND   {CollectorWatchRules.GoodRunPredicateSql}
                    AND   {PartialDatabaseFailureNote.DoesNotNameSql("n.name")}
                    ORDER BY r.collection_time DESC
                    LIMIT 1
                ),
                (
                    SELECT s.collection_time
                    FROM collect.query_store_stats AS s
                    WHERE s.server_id = $1
                    AND   s.database_name = n.name
                    AND   s.collection_time > $4
                    AND   s.collection_time <= $4 + interval '1 day'
                    ORDER BY s.collection_time
                    LIMIT 1
                )
            )
        FROM unnest($3::text[]) AS n(name)
        """;

    /// <summary>
    /// #13437: the start of the first interval that the collection at $2 stored for the compared databases, and whether a good run was in the day up to $3,
    /// the window's start: $1 server, $4 databases (NULL = all), $5 databases that are not compared (NULL = none).
    /// </summary>
    public const string FirstIntervalSql = $"""
        SELECT
            (
                SELECT min(COALESCE(s.interval_start_time_utc, s.collection_time))
                FROM collect.query_store_stats AS s
                WHERE s.server_id = $1
                AND   s.collection_time = $2
                AND   ($4::text[] IS NULL OR s.database_name = ANY($4))
                AND   ($5::text[] IS NULL OR s.database_name IS NULL OR s.database_name <> ALL($5))
            ),
            EXISTS
            (
                SELECT 1
                FROM collect.collection_log AS r
                WHERE r.server_id = $1
                AND   r.collector_name = 'query_store'
                AND   r.collection_time > $3 - interval '1 day'
                AND   r.collection_time <= $3
                AND   {CollectorWatchRules.GoodRunPredicateSql}
            )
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

    /// <summary>#13931: per database, the ranges collection skipped and the backfill has not read yet: $1 server, $2 and $3 the range of both periods.</summary>
    public static readonly string SkippedRangesSql = $"""
        WITH {QueryStoreTrendOpenInterval.HolesCte}
        SELECT h.database_name, lower(r.skipped), upper(r.skipped)
        FROM holes AS h
        CROSS JOIN LATERAL unnest(h.marked) AS r(skipped)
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

        var (newest, newestSamples) = await CollectionAsync(DateTime.MinValue, DateTime.MaxValue);
        var stored = newest;
        if (newest is null)
        {
            await using var command = new NpgsqlCommand(AppliedThroughSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            newest = await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }

        DateTime? newestRun = null;
        IReadOnlyList<string> failed = [];
        await using (var command = new NpgsqlCommand(NewestRunSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Time(QueryStoreFinishedIntervals.RunFloor(start)));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                (newestRun, failed) = (reader.GetDateTime(0), PartialDatabaseFailureNote.NamedDatabases(reader.IsDBNull(1) ? null : reader.GetString(1)));
            }
        }

        newest = QueryStoreFinishedIntervals.NewestCollection(newestRun, newest);
        var lastReads = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        if (failed.Count > 0)
        {
            /* The log's start can be some seconds late, and a late one would finish an interval that was still open: the statement takes a minute off. */
            await using var command = new NpgsqlCommand(LastReadsSql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Time(QueryStoreFinishedIntervals.RunFloor(start)));
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = failed.ToArray() });
            command.Parameters.Add(Time(end));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                lastReads[reader.GetString(0)] = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
            }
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

        var window = QueryStoreFinishedIntervals.Resolve(start, end, newest, periods, lastReads, databases);
        if (!window.HasInterval)
        {
            return window;
        }

        var skipped = new List<(string Database, DateTime From, DateTime To)>();
        await using (var command = new NpgsqlCommand(SkippedRangesSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(Time(start.AddDays(-Math.Max(shiftDays, 0))));
            command.Parameters.Add(Time(end));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                skipped.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2)));
            }
        }

        return window.WithSkipped(skipped, shiftDays, databases);
    }

    /// <summary>
    /// #13437: where the counted intervals of a window start when its oldest raw collection, <paramref name="floor"/>, is inside it. That collection stored
    /// intervals that had already begun. <c>Began</c> is false when the server was collected before the window: its quiet start says nothing. <c>First</c> is
    /// null when the first counted interval is the window's first.
    /// </summary>
    public static async Task<(bool Began, DateTime? First)> CountedFromAsync(
        NpgsqlConnection connection, int serverId, DateTime? floor, DateTime start, QueryStoreFinishedIntervals.Window window, IReadOnlyCollection<string>? databases,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (floor is not { } collected || collected <= start)
        {
            return (false, null);
        }

        static NpgsqlParameter Names(IReadOnlyCollection<string>? names) => new()
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = names is { Count: > 0 } ? names.ToArray() : DBNull.Value,
        };
        await using var command = new NpgsqlCommand(FirstIntervalSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collected, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(Names(databases));
        command.Parameters.Add(Names(window.NotCompared));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        if (reader.GetBoolean(1))
        {
            return (false, null);
        }

        /* Nothing stored for the compared databases: the interval open at that collection is the first one it could see. */
        var first = reader.IsDBNull(0) ? window.OpenStart(collected) : window.NextStart(reader.GetDateTime(0));
        return (true, first > start ? first : null);
    }
}
