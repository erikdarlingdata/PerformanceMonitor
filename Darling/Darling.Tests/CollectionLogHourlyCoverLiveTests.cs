/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098: the Daily Summary's rolled collection log read (<c>coll_rolled</c>) takes one server's closed hours from
/// <c>collect.collection_log_hourly</c>. Every server's rows for an hour share heap pages, so through the primary key the read fetched about one
/// heap page for each row of its range. The tuning pass builds a covering index on <c>(server_id, hour_start) INCLUDE (total_runs, error_count)</c>,
/// so the read is an index-only scan. These run the real statement against a store with several servers and 24 collectors an hour, and prove the
/// answer is the same rows with and without the index, that the read takes the cover, and that it reads a fraction of the pages.
/// </summary>
/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class CollectionLogHourlyCoverLiveTests
{
    private const int ServerId = 10098;
    private static readonly int[] OtherServers = [10099, 10100, 10101, 10102, 10103];
    private const int Collectors = 24;
    private const int Days = 21;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// With the cover built the statement returns the same per-day counts as without it, and as a direct sum over the table, its plan has an
    /// index-only scan over the cover, and its data pages are under a third of the primary key path's.
    /// </summary>
    [Fact]
    public async Task TheStartPass_BuildsTheCover_AndTheRolledRead_TakesItIndexOnly_WithTheSameRowsAndFewerPages()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the collection log hourly cover live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "TimescaleDB is not available on this cluster.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = LiveClock.Now();
        var today = DateTime.SpecifyKind(now.Date, DateTimeKind.Unspecified);
        var currentHour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var start = today.AddDays(-(Days - 1));
        var end = today.AddDays(1);
        await SeedRolledHoursAsync(connection, start, currentHour.AddHours(-1), ct);
        await ExecAsync(connection, "DROP INDEX IF EXISTS collect." + PgTableTuning.CollectionLogHourlyCoverIndexName, ct);
        await ExecAsync(connection, "VACUUM (ANALYZE) collect.collection_log_hourly", ct);

        var expected = await DirectSumAsync(connection, start, end, ct);
        Assert.True(expected.Count >= Days - 1, $"the seed should hold a day of runs for each of {Days} days, it holds {expected.Count}");

        var withoutCover = await ReadSummaryCollAsync(connection, start, end, ct);
        Assert.Equal(expected, withoutCover);
        var pagesWithout = await PagesAsync(connection, start, end, ct);
        Assert.DoesNotContain(await PlanAsync(connection, start, end, ct), l => l.Contains(PgTableTuning.CollectionLogHourlyCoverIndexName, StringComparison.Ordinal));

        await TuningStartPasses.ConvergeAsync(connection, ct);
        Assert.True(await IndexExistsAsync(connection, PgTableTuning.CollectionLogHourlyCoverIndexName, ct), "the start pass builds the cover");
        await LiveVisibilityMap.VacuumUntilAllVisibleAsync(connection, "collect.collection_log_hourly", ct);

        Assert.Equal(expected, await ReadSummaryCollAsync(connection, start, end, ct));
        Assert.Contains(await PlanAsync(connection, start, end, ct),
            l => l.Contains("Index Only Scan", StringComparison.Ordinal) && l.Contains(PgTableTuning.CollectionLogHourlyCoverIndexName, StringComparison.Ordinal));

        var pagesWith = await PagesAsync(connection, start, end, ct);
        Assert.True(pagesWithout >= 500, $"the seed should make the primary key path read many heap pages, it read {pagesWithout}");
        Assert.True(pagesWith * 3 < pagesWithout, $"the statement read {pagesWith} data pages with the cover against {pagesWithout} without it");

        var oid = await IndexOidAsync(connection, PgTableTuning.CollectionLogHourlyCoverIndexName, ct);
        await TuningStartPasses.ConvergeAsync(connection, ct);
        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);
        Assert.Equal(oid, await IndexOidAsync(connection, PgTableTuning.CollectionLogHourlyCoverIndexName, ct));
    }

    /// <summary>The hourly convergence pass runs beside live collection, so it never builds the cover: the read keeps the primary key path until the next start.</summary>
    [Fact]
    public async Task TheHourlyPass_NeverBuildsTheCover()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log hourly cover live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "DROP INDEX IF EXISTS collect." + PgTableTuning.CollectionLogHourlyCoverIndexName, ct);

        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);

        Assert.False(await IndexExistsAsync(connection, PgTableTuning.CollectionLogHourlyCoverIndexName, ct), "the hourly pass builds no index");
    }

    /// <summary>
    /// The rollup upsert writes the two value columns the cover carries, so a store that has the cover keeps rewriting rows correctly: a pass over
    /// rows already rolled leaves the table with the same row count and the same sums, whether or not the cover exists.
    /// </summary>
    [Fact]
    public async Task TheRollupPass_UpsertsTheSameRows_WithTheCoverBuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the collection log hourly cover live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "TimescaleDB is not available on this cluster.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TuningStartPasses.ConvergeAsync(connection, ct);
        Assert.True(await IndexExistsAsync(connection, PgTableTuning.CollectionLogHourlyCoverIndexName, ct), "the cover is built");

        var now = LiveClock.Now();
        var currentHour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(connection, $"""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
            SELECT row_number() OVER (ORDER BY g.ts, c.name), {ServerId}, 'srv', c.name, g.ts, 100,
                   CASE WHEN extract(minute FROM g.ts)::int % 20 = 0 THEN 'ERROR' ELSE 'SUCCESS' END, NULL, 5
            FROM generate_series('{Ts(currentHour.AddHours(-3))}'::timestamp, '{Ts(currentHour.AddMinutes(-1))}'::timestamp, interval '10 minutes') AS g(ts)
            CROSS JOIN (VALUES ('wait_stats'), ('query_stats'), ('cpu_utilization')) AS c(name)
            """, ct);

        Assert.True((await CollectionLogHourly.RollUpAsync(connection, now, null, ct)).Written > 0);
        var first = await SumsAsync(connection, ct);
        Assert.True(first.Rows > 0 && first.Runs > 0 && first.Errors > 0, $"the pass should roll runs and errors, it rolled {first}");

        /* The second pass recomputes the same hours and finds every stored row unchanged: it writes none, and the rows, the runs and the errors stay. */
        var second = await CollectionLogHourly.RollUpAsync(connection, now, null, ct);
        Assert.True(second.Recomputed > 0 && second.Written == 0, $"the second pass should recompute rows and write none, it recomputed {second.Recomputed} and wrote {second.Written}");
        Assert.Equal(first, await SumsAsync(connection, ct));
    }

    /// <summary>
    /// Several servers and 24 collectors an hour, written an hour at a time so every server's rows for an hour sit on the same pages.
    /// Totals vary by hour, collector and server so a wrong sum cannot match by accident.
    /// </summary>
    private static async Task SeedRolledHoursAsync(NpgsqlConnection connection, DateTime from, DateTime lastHour, CancellationToken ct)
    {
        var servers = string.Join(", ", new[] { ServerId }.Concat(OtherServers).Select(s => "(" + s.ToString(CultureInfo.InvariantCulture) + ")"));
        await ExecAsync(connection, $"""
            INSERT INTO collect.collection_log_hourly
                (server_id, collector_name, hour_start, total_runs, success_count, error_count, permission_denied_count, yield_count, abandoned_count,
                 extension_missing_count, session_missing_count, note_count, runs_with_rows, rows_stored, duration_sum, duration_count, last_run_time, duration_histogram)
            SELECT s.sid, 'collector_' || lpad(k::text, 2, '0'), h.hs,
                   1 + (extract(hour FROM h.hs)::int + k + s.sid) % 5, 1, (extract(hour FROM h.hs)::int + k) % 3, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, h.hs, ARRAY[0]::integer[]
            FROM generate_series('{Ts(from)}'::timestamp, '{Ts(lastHour)}'::timestamp, interval '1 hour') AS h(hs)
            CROSS JOIN (VALUES {servers}) AS s(sid)
            CROSS JOIN generate_series(1, {Collectors}) AS k
            ORDER BY h.hs, s.sid, k
            """, ct);
    }

    /// <summary>The per-day sums of the table itself for the server and the window's closed hours, the same hours the statement's rolled part reads.</summary>
    private static async Task<Dictionary<DateTime, (long Runs, long Errors)>> DirectSumAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        var rows = new Dictionary<DateTime, (long, long)>();
        await using var command = new NpgsqlCommand(
            "SELECT date_trunc('day', hour_start), SUM(total_runs)::bigint, SUM(error_count)::bigint FROM collect.collection_log_hourly "
            + "WHERE server_id = $1 AND hour_start >= $2 AND hour_start <= $3 - INTERVAL '1 hour' GROUP BY 1", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetDateTime(0)] = (reader.GetInt64(1), reader.GetInt64(2));
        }

        return rows;
    }

    private static async Task<Dictionary<DateTime, (long Runs, long Errors)>> ReadSummaryCollAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        var rows = new Dictionary<DateTime, (long, long)>();
        await using var command = await BindAsync(connection, DailySummarySql.RangeSql, start, end, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var day = reader.GetOrdinal("day");
        var runs = reader.GetOrdinal("collection_runs");
        var errors = reader.GetOrdinal("collection_errors");
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetInt64(runs) > 0)
            {
                rows[reader.GetDateTime(day)] = (reader.GetInt64(runs), reader.GetInt64(errors));
            }
        }

        return rows;
    }

    private static async Task<long> PagesAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = await BindAsync(connection, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + DailySummarySql.RangeSql, start, end, ct);
        return ExplainBuffers.DataPages(await command.ExecuteScalarAsync(ct));
    }

    private static async Task<List<string>> PlanAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        var plan = new List<string>();
        await using var command = await BindAsync(connection, "EXPLAIN " + DailySummarySql.RangeSql, start, end, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            plan.Add(reader.GetString(0));
        }

        return plan;
    }

    private static async Task<NpgsqlCommand> BindAsync(NpgsqlConnection connection, string sql, DateTime start, DateTime end, CancellationToken ct)
    {
        var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = EventWindowFloor.For(start) });
        await DailySummaryRunBinder.BindAsync(connection, command, ServerId, start, end, cancellationToken: ct);
        return command;
    }

    private static async Task<(long Rows, long Runs, long Errors)> SumsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*), COALESCE(SUM(total_runs), 0), COALESCE(SUM(error_count), 0) FROM collect.collection_log_hourly WHERE server_id = " + ServerId.ToString(CultureInfo.InvariantCulture), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
    }

    private static async Task<bool> IndexExistsAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT 1 FROM pg_indexes WHERE schemaname = 'collect' AND indexname = $1", connection);
        command.Parameters.AddWithValue(name);
        return await command.ExecuteScalarAsync(ct) is not null;
    }

    private static async Task<uint> IndexOidAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT c.oid::int8 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relname = $1", connection);
        command.Parameters.AddWithValue(name);
        return (uint)(long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
