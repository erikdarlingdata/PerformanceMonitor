/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14506: a PostgreSQL node whose statistics were never reset reports <c>stats_reset</c> NULL, so only its start time shows that a
/// cluster endpoint failed over. Its lifetime counters are not new activity. A restart of one server keeps its answer.
/// </summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
[Collection("live-postgres")]
public sealed class PgDatabaseNodeChangeLiveTests
{
    private const int ServerId = -1_450_601;

    /// <summary>The counters of <c>app</c> read 0, 12 and 13. <c>steady</c> spills 2 bytes a step, so it leads only when the step to 12 counts nothing.</summary>
    [Theory]
    [InlineData(true, 1, "steady")]
    [InlineData(false, 13, "app")]
    public async Task AStepToAnotherNodeCountsNothing_AndARestartStillCounts(bool otherNode, long counted, string topDatabase)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL node change tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var (start, end) = await SeedStepsAsync(connection, otherNode, ct);

            await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "collect,config,public",
            }.ConnectionString);

            var rises = await DarlingPgDeadlockReader.GetCounterRisesAsync(store, ServerId, start, end, ct);
            var page = await DarlingPgDatabaseReader.GetPgDatabaseStatsPageAsync(store, ServerId, start, end, 10, ct);
            var counters = await DarlingPgDatabaseReader.GetPgDatabaseCountersAsync(store, ServerId, start, end, ct);
            var databaseTrend = await DarlingPgTrendReader.GetDatabaseTrendAsync(store, ServerId, "app", start, end, 1, ct);
            var serverTrend = await DarlingPgTrendReader.GetServerTrendAsync(store, ServerId, start, end, 1, ct);

            var read = new (string Read, long? Counted)[]
            {
                ("deadlock alert", rises.Single(r => r.Database == "app").Deadlocks),
                ("database page, deadlocks", page.Rows.Single(r => r.DatabaseName == "app").Deadlocks),
                ("database page, commits", page.Rows.Single(r => r.DatabaseName == "app").XactCommit),
                ("database counters", counters.Single(r => r.DatabaseName == "app").TupReturned),
                ("database trend, deadlocks", databaseTrend.Sum(p => p.Deadlocks)),
                ("database trend, commits", databaseTrend.Sum(p => p.XactCommit)),
                ("server trend", serverTrend.Sum(p => p.XactCommit)),
                ("fleet deadlocks", await FleetDeadlocksAsync(store, start, end, ct)),
            };

            Assert.Equal(read.Select(r => (r.Read, (long?)counted)), read);
            Assert.Equal(topDatabase, await DarlingPgTrendReader.GetTopDatabaseAsync(store, ServerId, start, end, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>The same rows through the statements of the analysis and of the Viewer. The samples are 600 seconds apart, which turns a rate back into a count.</summary>
    [Theory]
    [InlineData(true, 1, 1)]
    [InlineData(false, 13, 0)]
    public async Task TheAnalysisAndTheViewerCountNothingForAStepToAnotherNode(bool otherNode, long counted, long dropped)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL node change tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var (start, end) = await SeedStepsAsync(connection, otherNode, ct);

            await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "collect,config,public",
            }.ConnectionString);

            const int gap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
            Task<long> Count(string value, string statement, params object[] parameters) =>
                ReadCountAsync(store, $"SELECT CAST(round(CAST({value} AS numeric)) AS bigint) FROM ({statement}) AS q", parameters, ct);
            Task<long> Session(string column) =>
                ReadCountAsync(store, $"SELECT {column} FROM ({PgTargetFactCollector.PgTargetSessionEndingsSql}) AS q(name, sessions, abandoned, fatal, killed) WHERE name = 'app'",
                    [ServerId, start, end], ct);

            var counters = PgTargetFactCollector.PgTargetDatabaseCountersSql;
            var window = PgTargetAnomalyDetector.DatabaseCounterWindowSql;
            var read = new (string Read, long Counted)[]
            {
                ("viewer fleet totals", await Count("total_deadlocks", ViewerDataService.FleetTotalsSql, start, end, start)),
                ("viewer server summary", await Count("cnt", ViewerDataService.ServerSummaryPgDeadlockSql, ServerId, start)),
                ("viewer fleet summary", await Count("cnt", ViewerDataService.FleetSummaryPgDeadlockSql, new[] { ServerId }, start)),
                ("database fact, commits", await Count("sum(xact_commit)", counters, ServerId, start, end, start, gap)),
                ("database fact, deadlocks", await Count("sum(deadlocks)", counters, ServerId, start, end, start, gap)),
                ("session endings, sessions", await Session("sessions")),
                ("session endings, killed", await Session("killed")),
                ("buffer composite", await Count("blks_read", PgTargetFactCollector.PgTargetBufferCompositeSql, ServerId, start, end, gap)),
                ("checksum failures", await Count("sum(failures)", PgTargetFactCollector.PgTargetChecksumFailuresSql, ServerId, start, end)),
                ("parallel workers", await Count("sum(to_launch)", PgTargetFactCollector.PgTargetParallelWorkersSql, ServerId, start, end)),
                ("detector, transactions", await Count("avg_tps * tps_samples * 600", window, ServerId, start, end)),
                ("detector, deadlocks", await Count("deadlocks", window, ServerId, start, end)),
                ("detector tiles, transactions", await Count("sum(avg_tps * tps_samples) * 600", PgTargetAnomalyDetector.TpsTileWindowSql,
                    ServerId, start, end, end, 0, 0)),
                ("baseline, transactions", await Count("sum(v) * 600", BaselineSamplesSql(MetricNames.PgTps), ServerId, start, end)),
                ("baseline, deadlocks", await Count("sum(v) / 6", BaselineSamplesSql(MetricNames.PgDeadlockRate), ServerId, start, end)),
            };

            var wrong = read.Where(r => r.Counted != counted).ToArray();
            Assert.True(wrong.Length == 0, $"expected {counted}:{Environment.NewLine}{string.Join(Environment.NewLine, wrong)}");
            Assert.Equal(2 - dropped, await Count("max(intervals)", PgTargetFactCollector.PgTargetParallelWorkersSql, ServerId, start, end));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>The samples a baseline arm feeds to its buckets, without the buckets.</summary>
    private static string BaselineSamplesSql(string metric)
    {
        var arm = PgTargetBaselineProvider.GetPgTargetBaselineQuery(metric)!;
        return arm[..arm.IndexOf("," + PgBaselineProvider.RobustTierScaffold, StringComparison.Ordinal)] + " SELECT v FROM clean";
    }

    private static async Task<long> ReadCountAsync(NpgsqlDataSource store, string sql, object[] parameters, CancellationToken ct)
    {
        await using var command = store.CreateCommand(sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Three samples ten minutes apart. At the second one another node answers, or the same server has restarted.</summary>
    private static async Task<(DateTime Start, DateTime End)> SeedStepsAsync(NpgsqlConnection connection, bool otherNode, CancellationToken ct)
    {
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var start = end.AddHours(-1);
        var first = end.AddMinutes(-30);
        var firstNode = end.AddDays(-10);
        var nextStart = otherNode ? end.AddDays(-20) : first.AddMinutes(5);
        await SeedAsync(connection, first, firstNode, app: 0, steady: 0, ct);
        await SeedAsync(connection, first.AddMinutes(10), nextStart, app: 12, steady: 2, ct);
        await SeedAsync(connection, first.AddMinutes(20), nextStart, app: 13, steady: 4, ct);
        return (start, end);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime at, DateTime serverStart, long app, long steady, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO collect.pg_database_stats
                (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit,
                 temp_files, temp_bytes, deadlocks, tup_returned, postmaster_start_time,
                 sessions, sessions_abandoned, sessions_fatal, sessions_killed,
                 checksum_failures, parallel_workers_to_launch, parallel_workers_launched)
            VALUES
                (1, $1, $2, 'node-change', 'app', 100 + $4, 0, $4, 0, 0, $4, $4, $4, $3, $4, $4, $4, $4, $4, $4, $4),
                (1, $1, $2, 'node-change', 'steady', 0, 0, 0, 0, 0, $5, 0, 0, $3, 0, 0, 0, 0, 0, 0, 0)
            """, connection);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(serverStart);
        command.Parameters.AddWithValue(app);
        command.Parameters.AddWithValue(steady);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long?> FleetDeadlocksAsync(NpgsqlDataSource store, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = store.CreateCommand(DarlingFleetReader.FleetPgDeadlockSql);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetInt32(0) == ServerId)
            {
                return reader.GetInt64(1);
            }
        }

        return null;
    }
}
