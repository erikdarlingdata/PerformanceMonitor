/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The rows of an hourly rollup joined to its successor. Plain tables stand in for the two rollups, so both hold the hour at the join.
/// <para><b>#1776 own-store</b>: each test mints its own scratch database, so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class RollupStitchRowsLiveTests
{
    private static readonly DateTime Floor = new(2026, 9, 19, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task EachHour_ComesFromOneSide_TheSuccessorFromItsFirstHourOn()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run this live test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* Hours -1, 0 and 1 from the join, in both tables. The successor's own hour -1 is one the cached floor does not know. */
        const string Columns = "server_id integer, server_name text, database_name text, query_hash text, sql_handle text, bucket timestamp, "
            + "worker_time_sum numeric, worker_time_min bigint, worker_time_max bigint, elapsed_time_sum numeric, elapsed_time_min bigint, elapsed_time_max bigint, "
            + "execution_count_sum numeric, execution_count_min bigint, execution_count_max bigint, sample_count bigint";
        foreach (var (view, extra) in new[] { (TimescaleSupport.QueryStatsHourlyView, ""), (TimescaleSupport.QueryStatsIntervalHourlyView, ", sample_interval_seconds_sum numeric") })
        {
            await using var seed = new NpgsqlCommand(FormattableString.Invariant($"""
                CREATE TABLE collect.{view} ({Columns}{extra});
                INSERT INTO collect.{view} (server_name, bucket)
                SELECT '{view}', TIMESTAMP '{Floor:yyyy-MM-dd HH:mm:ss}' + h * INTERVAL '1 hour' FROM generate_series(-1, 1) AS h
                """), connection);
            await seed.ExecuteNonQueryAsync(ct);
        }

        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = Floor.AddDays(-75),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = Floor,
        };
        var coverage = new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All);
        var relation = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsHourlyView, "f", Floor.AddDays(-5), RollupCoverage.StitchTier.Hourly);

        await using var command = new NpgsqlCommand($"SELECT f.bucket, f.server_name FROM {relation} ORDER BY f.bucket, f.server_name", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<(DateTime, string)>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetDateTime(0), reader.GetString(1)));
        }

        Assert.Equal(
            [
                (Floor.AddHours(-1), TimescaleSupport.QueryStatsHourlyView),
                (Floor, TimescaleSupport.QueryStatsIntervalHourlyView),
                (Floor.AddHours(1), TimescaleSupport.QueryStatsIntervalHourlyView),
            ],
            rows);
    }
}
