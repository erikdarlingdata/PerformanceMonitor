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
/// #10226: an io hourly's retention waits for its io daily (<see cref="TimescaleSupport.RetentionPolicies"/>). On an upgraded store the io daily starts at
/// the upgrade while the io hourly holds months, so the slot reads the io daily stitched to the frozen interval daily it stands for, one day wide, with
/// every day between them probed against the io hourly's own rows. Rows 100 days old in the io hourly, the io daily from 3 days ago and the frozen interval
/// daily holding the days below it arm both io hourlies' policies. A day neither daily holds, where the io hourly has rows, holds that policy.
///
/// <para><b>#1776 own-store</b>: the fact mints a scratch database. The TimescaleDB scheduler is stopped, so the armed policies drop nothing.</para>
/// </summary>
public sealed class IoDailyRetentionArmLiveTests
{
    private const int ServerId = -1022617;
    private const string ServerName = "a10226-io-daily-arm";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly (string IoHourly, string IntervalDaily, string IoDaily)[] Slots =
    {
        (TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsIoDailyView),
        (TimescaleSupport.ProcedureStatsIoHourlyView, TimescaleSupport.ProcedureStatsIntervalDailyView, TimescaleSupport.ProcedureStatsIoDailyView),
    };

    [Fact]
    public async Task TheIoHourlysRetention_Arms_WhenTheIoDailyAndTheFrozenIntervalDailyBelowItCoverItsOldestRow_AndHoldsOnADayNeitherHolds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 retention arm test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #10226 retention arm test needs TimescaleDB on DARLING_TEST_PG.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* One clock read: every bucket below is a whole day or hour off this midnight. */
            var today = LiveClock.Now().Date;
            foreach (var (ioHourly, intervalDaily, ioDaily) in Slots)
            {
                /* The io hourly holds one hour on each of the last 100 days, the frozen interval daily days 100 to 4 ago, the io daily the last 3. */
                await SeedAsync(connection, ioHourly, today, firstDaysAgo: 1, lastDaysAgo: 100, hourOffset: 1, ct);
                await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 100, hourOffset: 0, ct);
                await SeedAsync(connection, ioDaily, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 0, ct);
                Assert.True(
                    await ScalarAsync<DateTime>(connection, $"SELECT min(bucket) FROM collect.{ioDaily}", ct) > await ScalarAsync<DateTime>(connection, $"SELECT min(bucket) FROM collect.{ioHourly}", ct),
                    $"{ioDaily} alone must start after {ioHourly}'s oldest row, or this fact proves nothing about the stitch");
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);
            foreach (var (ioHourly, _, _) in Slots)
            {
                Assert.True(await IsScheduledAsync(connection, ioHourly, ct) == true, $"{ioHourly}'s retention must arm: the io daily and the frozen interval daily below it hold every day of its rows");
            }

            /* A day 50 days ago the frozen query interval daily lost: the query io hourly has a row that day and neither daily holds it. */
            var hole = today.AddDays(-50);
            await using (var delete = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, ct)} WHERE bucket = $1::timestamp", connection))
            {
                delete.Parameters.AddWithValue(hole);
                Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);
            Assert.True(await IsScheduledAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct) == false, "the query io hourly's retention must hold on a day neither daily holds");
            Assert.True(await IsScheduledAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct) == true, "the procedure io hourly's slot has no hole and stays armed");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* One row per day from firstDaysAgo to lastDaysAgo days before today, hourOffset hours past midnight, into the view's materialization. The INSERT
       names every column: the grouping columns by name, every number 1, anything else NULL. */
    private static async Task SeedAsync(NpgsqlConnection connection, string view, DateTime today, int firstDaysAgo, int lastDaysAgo, int hourOffset, CancellationToken ct)
    {
        var relation = await MaterializationAsync(connection, view, ct);
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(materialization!.Value.Schema);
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

    private static async Task<string> MaterializationAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    private static async Task<bool?> IsScheduledAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.RetentionPolicyScheduledSql(relation), connection);
        var value = await read.ExecuteScalarAsync(ct);
        return value is bool b ? b : null;
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
