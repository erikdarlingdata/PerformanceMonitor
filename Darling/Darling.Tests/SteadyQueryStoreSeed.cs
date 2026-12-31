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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;

namespace Darling.Tests;

/// <summary>
/// #13342: a store of one server with one query that runs <see cref="Executions"/> times in every Query Store interval, half of them in its first
/// half, around the picked end and one and seven days before it. The interval open at the picked end has its first half only. The last
/// collection of an interval is two minutes before its end today, and three minutes after it on the earlier days.
/// With <c>dayLong</c> a second database, <see cref="DayLongDatabase"/>, has one-day intervals, and today's is open.
/// It runs 100 queries, each more often than the first database's (#13437).
/// </summary>
/* #1776 own-store: every caller gets its own scratch database. */
internal static class SteadyQueryStoreSeed
{
    internal const int ServerId = 13342;
    internal const string ServerName = "steady";
    internal const int Executions = 88;
    internal const string DayLongDatabase = "day";

    internal static readonly DateTime PickedEnd = new(2026, 9, 20, 16, 54, 0, DateTimeKind.Unspecified);

    /// <summary>The ranges to compare. Days of short intervals only make the seed larger.</summary>
    internal static int[] Hours(int intervalMinutes) => intervalMinutes == 60 ? [1, 4, 24] : [1, 4];

    internal static DateTime OpenStart(int intervalMinutes) =>
        PickedEnd.AddMinutes(-((PickedEnd.Hour * 60 + PickedEnd.Minute) % intervalMinutes));

    internal static async Task<ScratchPostgres> CreateAsync(string baseConnectionString, int intervalMinutes, CancellationToken ct, bool dayLong = false)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName, CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName }, ConnectionString = "Server=" + ServerName,
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = ServerName, ServerId = ServerId, EngineEdition = 3,
        };
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES ($1, $2, $2, true, 16, now(), now())", ServerId, ServerName);

        /* The interval table answers for a range only when its history goes back past the range by more than the purge's margin. */
        var oldest = OpenStart(intervalMinutes).AddDays(-12);
        await WriteAsync(oldest, oldest.AddMinutes(intervalMinutes + 3), Executions);

        var hours = Hours(intervalMinutes)[^1] + 2;
        foreach (var daysBack in new[] { 7, 1, 0 })
        {
            var open = OpenStart(intervalMinutes).AddDays(-daysBack);
            /* The earlier days go on past the picked time. */
            var last = daysBack == 0 ? open : open.AddHours(2);
            for (var start = open.AddHours(-hours); start <= last; start = start.AddMinutes(intervalMinutes))
            {
                var end = start.AddMinutes(intervalMinutes);
                await WriteAsync(start, start.AddMinutes(intervalMinutes * 0.4), Executions / 2);
                if (daysBack > 0 || start < open)
                {
                    await WriteAsync(start, end.AddMinutes(daysBack == 0 ? -2 : 3), Executions);
                }
            }
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes)
            SELECT row_number() OVER (), c, $1, $2, 'd', 'READ_WRITE', $3::bigint
            FROM generate_series($4::timestamp - interval '12 days', $4::timestamp, interval '12 hours') AS caps(c)
            """, ServerId, ServerName, (long)intervalMinutes, PickedEnd);
        if (dayLong)
        {
            var newest = OpenStart(intervalMinutes).AddMinutes(intervalMinutes * 0.4);
            foreach (var daysBack in new[] { 8, 7, 2, 1, 0 })
            {
                var day = PickedEnd.Date.AddDays(-daysBack);
                await WriteAsync(day, daysBack == 0 ? newest : day.AddDays(1).AddMinutes(3), daysBack == 0 ? Executions : Executions * 2, DayLongDatabase, 1440);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes)
                SELECT 1000 + h.config_id, h.capture_time, h.server_id, h.server_name, $1, h.actual_state, 1440
                FROM collect.query_store_health AS h
                """, DayLongDatabase);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_store_interval_wide_coverage SET filled_since = $2 WHERE server_id = $1", ServerId, PickedEnd.AddDays(-20));
        return scratch;

        async Task WriteAsync(DateTime start, DateTime collectedAt, int executions, string database = "d", int? minutes = null) =>
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, Enumerable.Range(1, minutes == 1440 ? 100 : 1).Select(query =>
                new QueryStoreCollector.Row
                {
                    QueryText = "select steady", DatabaseName = database, QueryId = query, PlanId = query * 10, ExecutionTypeDesc = "Regular",
                    FirstExecutionTime = start.AddMinutes(1), LastExecutionTime = start.AddMinutes(2), QueryHash = query == 1 ? "0xSTEADY" : "0xDAY" + query, QueryPlanHash = "0xPLAN",
                    ExecutionCount = minutes == 1440 ? executions * 1000 : executions, AvgCpuTimeUs = 100, AvgDurationUs = 300, AvgLogicalIoReads = 50,
                    RuntimeStatsIntervalId = start.Ticks / TimeSpan.TicksPerMinute, IntervalStartTimeUtc = start, IntervalEndTimeUtc = start.AddMinutes(minutes ?? intervalMinutes),
                }).ToList(), server, collectedAt, context, ct);
    }

    /// <summary>#13931: stores the one range that collection skipped for a database, or removes it for null, as the backfill does once it has read it.</summary>
    internal static async Task SkipAsync(NpgsqlConnection connection, string database, (DateTime From, DateTime To)? range, CancellationToken ct)
    {
        var key = QueryStoreBackfillState.HoleKeyPrefix + database;
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
            ServerId, QueryStoreBackfillState.StateCollectorName, key);
        if (range is { } skipped)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)",
                ServerId, QueryStoreBackfillState.StateCollectorName, key, QueryStoreBackfillState.EncodeHole(skipped.From, skipped.To), PickedEnd);
        }
    }

    /// <summary>#13437: the last interval before the picked end was read halfway only, and the run at <paramref name="newestRun"/> that would have read its rest
    /// failed for the database. The run halfway through it read every database.</summary>
    internal static async Task FailTheLastReadAsync(NpgsqlConnection connection, int intervalMinutes, DateTime newestRun, CancellationToken ct)
    {
        var last = OpenStart(intervalMinutes).AddMinutes(-intervalMinutes);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time > $2", ServerId, last.AddMinutes(intervalMinutes * 0.5));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_store_interval_wide SET execution_count = $3 WHERE server_id = $1 AND interval_start_time_utc = $2", ServerId, last, (long)(Executions / 2));
        var note = EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, ["d"], "timeout");
        foreach (var (at, text) in new[] { (last.AddMinutes(intervalMinutes * 0.4), null), (newestRun, note) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message) SELECT COALESCE(max(log_id), 0) + 1, $1, $2, 'query_store', $3, 0, 'SUCCESS', $4::text FROM collect.collection_log",
                ServerId, ServerName, at, (object?)text ?? DBNull.Value);
        }
    }

    /// <summary>#13437: the first collection of the server is the one at <paramref name="first"/>, in raw and in the interval table. It stored the open
    /// interval of a database with one-day intervals too.</summary>
    internal static async Task BeginAtAsync(NpgsqlConnection connection, DateTime first, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time < $2", ServerId, first);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_interval_wide WHERE server_id = $1 AND collection_time < $2", ServerId, first);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = $2 WHERE server_id = $1", ServerId, first);
        await CopyAsync(connection, DayLongDatabase, first.Date, first.Date.AddDays(1), first, 1000, ct);
    }

    /// <summary>#13437: before <paramref name="changedAt"/> the database had one-day intervals. Its days are stored in raw only.</summary>
    internal static async Task HadDayIntervalsBeforeAsync(NpgsqlConnection connection, DateTime changedAt, CancellationToken ct)
    {
        await ReadRawOnlyAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND interval_start_time_utc < $2", ServerId, changedAt);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_health SET interval_length_minutes = 1440 WHERE server_id = $1 AND capture_time < $2", ServerId, changedAt);
        for (var day = PickedEnd.Date.AddDays(-11); day < changedAt; day = day.AddDays(1))
        {
            await CopyAsync(connection, "d", day, day.AddDays(1), day.AddDays(1).AddMinutes(3), 24 * Executions, ct);
        }
    }

    /// <summary>#13437: a good run every five minutes from <paramref name="first"/> to <paramref name="last"/>, which could not read the database when <paramref name="failed"/>.</summary>
    internal static Task LogRunsAsync(NpgsqlConnection connection, DateTime first, DateTime last, bool failed, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message)
            SELECT (SELECT COALESCE(max(log_id), 0) FROM collect.collection_log) + row_number() OVER (), $1, $2, 'query_store', t, 0, 'SUCCESS', $5::text
            FROM generate_series($3::timestamp, $4::timestamp, interval '5 minutes') AS runs(t)
            """, ServerId, ServerName, first, last, failed ? EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, ["d"], "timeout")! : DBNull.Value);

    /// <summary>#13437: the newest run failed for a second database too, whose Query Store is read-only and has nothing stored. It was last read one run before the first one.</summary>
    internal static async Task AddLateReadOnlyDatabaseAsync(NpgsqlConnection connection, string database, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes)
            SELECT 5000 + h.config_id, h.capture_time, h.server_id, h.server_name, $1, 'READ_ONLY', 60
            FROM collect.query_store_health AS h
            """, database);
        /* The run halfway through the last interval failed for it alone, so its last read is another one than the first database's and it is read by itself. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.collection_log SET error_message = $2 WHERE server_id = $1 AND error_message IS NULL AND collection_time > $3", ServerId,
            EnumeratedCollectorDriver.BuildPartialFailureNote(1, 3, [database], "timeout")!, PickedEnd.AddHours(-3));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.collection_log SET error_message = $2 WHERE server_id = $1 AND collection_time > $3", ServerId,
            EnumeratedCollectorDriver.BuildPartialFailureNote(2, 3, ["d", database], "timeout")!, PickedEnd.AddMinutes(-30));
        await LogRunsAsync(connection, PickedEnd.AddHours(-2).AddMinutes(15), PickedEnd.AddHours(-2).AddMinutes(15), failed: false, ct);
    }

    /// <summary>#13633: a second database with the first one's rows up to <paramref name="readOnlyFrom"/>, when its Query Store went read-only. Raw answers for both.</summary>
    internal static async Task AddDatabaseReadOnlyFromAsync(NpgsqlConnection connection, string database, DateTime readOnlyFrom, CancellationToken ct)
    {
        await ReadRawOnlyAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.query_store_stats
            SELECT (jsonb_populate_record(NULL::collect.query_store_stats, to_jsonb(s) || jsonb_build_object(
                'collection_id', (SELECT max(m.collection_id) FROM collect.query_store_stats AS m) + row_number() OVER (), 'database_name', $2::text))).*
            FROM collect.query_store_stats AS s
            WHERE s.server_id = $1 AND s.database_name = 'd' AND s.collection_time < $3
            """, ServerId, database, readOnlyFrom);
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes)
            SELECT 7000 + row_number() OVER (), c.t, $1, $2, $3, CASE WHEN c.t < $4 THEN 'READ_WRITE' ELSE 'READ_ONLY' END, 60
            FROM (SELECT capture_time AS t FROM collect.query_store_health WHERE server_id = $1 AND database_name = 'd' UNION SELECT $4::timestamp) AS c
            """, ServerId, ServerName, database, readOnlyFrom);
    }

    /// <summary>One raw row of <paramref name="database"/> with another interval, collection time and count.</summary>
    internal static Task CopyAsync(NpgsqlConnection connection, string database, DateTime start, DateTime end, DateTime collectedAt, long executions, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.query_store_stats
            SELECT (jsonb_populate_record(NULL::collect.query_store_stats, to_jsonb(s) || jsonb_build_object(
                'collection_id', (SELECT max(m.collection_id) + 1 FROM collect.query_store_stats AS m), 'collection_time', $5::timestamp, 'execution_count', $6::bigint,
                'interval_start_time_utc', $3::timestamp, 'interval_end_time_utc', $4::timestamp, 'runtime_stats_interval_id', extract(epoch FROM $3::timestamp)::bigint / 60 + 7,
                'first_execution_time', $3::timestamp + interval '1 minute', 'last_execution_time', $3::timestamp + interval '2 minutes'))).*
            FROM (SELECT t.* FROM collect.query_store_stats AS t WHERE t.server_id = $1 AND t.database_name = $2 ORDER BY t.collection_time DESC LIMIT 1) AS s
            """, ServerId, database, start, end, collectedAt, executions);

    /// <summary>#13437: without its coverage row the interval table serves no read, so raw answers.</summary>
    internal static Task ReadRawOnlyAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id = $1", ServerId);

    /// <summary>Raw keeps four days on a store with the rollups on: last week is in the interval table only.</summary>
    internal static Task DropRawOfLastWeekAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time < $2", ServerId, PickedEnd.AddDays(-4));
}
