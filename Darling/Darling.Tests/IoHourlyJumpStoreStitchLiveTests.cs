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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10226: a store that took the interval rollups and their freeze in one upgrade. Its interval hourly never filled, its legacy hourly holds the hours up
/// to the upgrade and its io hourly the hours after it. The hourly stitch reads the legacy hourly below the io hourly's floor and the io hourly from it, so
/// the reader path the Viewer's and the MCP's hourly reads share (<see cref="RollupCoverage.IoServedHourlyFor"/> into
/// <see cref="RollupCoverage.StitchedRelationSql"/>, <see cref="RollupCoverage.HourlyEndCeiling"/> and the per-server first-bucket probe) holds the hours
/// of both spans.
///
/// <para><b>#1776 own-store</b>: the fact mints a scratch database. The TimescaleDB scheduler is stopped, so nothing refreshes or drops the seeded rows.</para>
/// </summary>
public sealed class IoHourlyJumpStoreStitchLiveTests
{
    private const int ServerId = -1022619;
    private const string ServerName = "a10226-io-hourly-jump";

    /* The fixed anchor every seeded bucket is placed from, so no run depends on the clock. */
    private static readonly DateTime D0 = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AnEmptyIntervalHourly_StitchesTheLegacyHourlyToTheIoHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 jump-store stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #10226 jump-store stitch test needs TimescaleDB on DARLING_TEST_PG.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* Every bucket below is a whole day or hour off the fixed anchor D0, so a run that crosses midnight reads the same buckets. The legacy hourly
               holds one hour on each of days 10 to 4 before D0, the interval hourly nothing, the io hourly one hour on each of the 3 days before D0. */
            var today = D0;
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 4, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 1, ct);
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", ct));

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);

            /* A 10-day hourly window over both spans. */
            var start = today.AddDays(-10);
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var hours = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(today)}", ct);
            Assert.True(hours == 10,
                $"the 10-day hourly read must hold every seeded hour of the legacy and io hourlies (10), found {hours} (relation {served}, from {from})");
            Assert.Equal(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView), coverage.HourlyEndCeiling(served, start));

            /* A window that starts after the legacy hourly's last hour: its first bucket is the io hourly's first. */
            var late = today.AddDays(-3);
            var first = await coverage.GetHourlyFirstBucketAsync(dataSource, coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, late), ServerId, late, today, null, 60, ct);
            Assert.True(first == late.AddHours(1), $"the 3-day window's first bucket must be the io hourly's first hour ({late.AddHours(1):O}), found {first:O}");
            Assert.Equal(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView), coverage.HourlyEndCeiling(coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, late), late));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* One row per day from firstDaysAgo to lastDaysAgo days before today, hourOffset hours past midnight, into the view's materialization. The INSERT
       names every column: the grouping columns by name, every number 1, the query hash one byte, anything else NULL. */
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
