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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10226: a daily window that starts below the frozen interval daily's floor, on a store whose legacy daily holds the oldest days, whose interval daily
/// holds the days up to the freeze and whose io daily holds the days after it. The daily stitch reads all three: the legacy daily below the interval
/// daily's floor, the interval daily up to the io daily's floor and the io daily from it. The reader path the Viewer's and the MCP's daily reads share
/// (<see cref="RollupCoverage.IoServedDailyFor"/> into <see cref="RollupCoverage.StitchedRelationSql"/>) and the Daily Summary daily tier both hold
/// every day of the three spans.
///
/// <para><b>#1776 own-store</b>: the fact mints a scratch database. The TimescaleDB scheduler is stopped, so nothing refreshes or drops the seeded rows.</para>
/// </summary>
public sealed class IoDailyThreeWayStitchLiveTests
{
    private const int ServerId = -1022618;
    private const string ServerName = "a10226-io-daily-three-way";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ADailyWindowBelowTheIntervalDailysFloor_ReadsTheLegacyDaily_TheFrozenIntervalDaily_AndTheIoDaily()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #10226 three-way stitch test needs TimescaleDB on DARLING_TEST_PG.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* One clock read: every bucket below is a whole day or hour off this midnight. The legacy daily holds days 200 to 121 ago, the frozen interval
               daily (and the interval hourly it is built from) 120 to 4 ago, the io daily (and its io hourly) the last 3. */
            var today = LiveClock.Now().Date;
            await SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, firstDaysAgo: 121, lastDaysAgo: 200, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 4, lastDaysAgo: 120, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 4, lastDaysAgo: 120, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 1, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var start = today.AddDays(-200);
            const int seededDays = 200;

            /* The reader path the Viewer's and the MCP's daily reads share. */
            var served = coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Daily);
            var days = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(today)}", ct);
            Assert.True(days == seededDays,
                $"the 200-day daily read must hold every day of the legacy, interval and io dailies ({seededDays}), found {days} (relation {served}, from {from})");
            Assert.Equal(1L, await ScalarAsync(connection, $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket = {Literal(today.AddDays(-1))}", ct));

            /* The Daily Summary daily tier counts every seeded day, the last one from the io daily, and lists no day as missing. */
            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start), start, today, ct);
            var expected = Enumerable.Range(1, seededDays).Select(d => today.AddDays(-d)).OrderBy(d => d).ToArray();
            Assert.True(expected.SequenceEqual(calendar.Select(r => r.Day)),
                $"the 200-day Daily Summary daily tier must list every seeded day ({seededDays}), found {calendar.Count}, last {(calendar.Count == 0 ? "none" : calendar[^1].Day.ToString("O", CultureInfo.InvariantCulture))}");
            Assert.DoesNotContain(calendar, r => r.UniqueQueries is null);
            Assert.All(calendar, r => Assert.Equal(1L, r.UniqueQueries));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private sealed record CalendarRow(DateTime Day, long? UniqueQueries);

    /// <summary>The Daily Summary range read for the server over [<paramref name="from"/>, <paramref name="to"/>): each day's date and query count.</summary>
    private static async Task<List<CalendarRow>> ReadCalendarAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        var rows = new List<CalendarRow>();
        await using var read = new NpgsqlCommand(sql, connection);
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new CalendarRow(
                reader.GetDateTime(0),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    /* One row per day from firstDaysAgo to lastDaysAgo days before today, hourOffset hours past midnight, into the view's materialization. The INSERT
       names every column: the grouping columns by name, every number 1, every hash and handle one value, anything else NULL. */
    private static async Task SeedAsync(NpgsqlConnection connection, string view, DateTime today, int firstDaysAgo, int lastDaysAgo, int hourOffset, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(materialization.Value.Schema);
            command.Parameters.AddWithValue(materialization.Value.Name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetString(0);
                var type = reader.GetString(1);
                columns.Add("\"" + column + "\"");
                values.Add(column switch
                {
                    "server_id" => ServerId.ToString(CultureInfo.InvariantCulture),
                    "server_name" => "'" + ServerName + "'",
                    "database_name" => "'db'",
                    "bucket" => "$1::timestamp - make_interval(days => g) + make_interval(hours => $2)",
                    _ when type is "bytea" => "'\\x01'::bytea",
                    _ when type is "text" or "character varying" => "'0x01'",
                    _ when type is "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                    _ => "NULL",
                });
            }
        }

        Assert.Contains("\"bucket\"", columns);
        await using var seed = new NpgsqlCommand(
            $"INSERT INTO {relation} ({string.Join(", ", columns)}) SELECT {string.Join(", ", values)} FROM generate_series({firstDaysAgo}, {lastDaysAgo}) AS g", connection);
        seed.Parameters.AddWithValue(today);
        seed.Parameters.AddWithValue(hourOffset);
        Assert.Equal(lastDaysAgo - firstDaysAgo + 1, await seed.ExecuteNonQueryAsync(ct));
    }

    private static string Literal(DateTime at) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'");

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
