/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// The resource_governor_stats table on a migrated store (#10539): the rung creates it in collect, and the retention purge keeps it to the
/// configured retention and to the schedule's 30-day default when none is configured. On a TimescaleDB store it stays a plain table, and the
/// daily pass and purge_now both delete its expired rows. The purge takes its cutoff from the real clock, so the rows are seeded from it.
/// </summary>
[Collection("live-postgres")]
public sealed class ResourceGovernorStatsStoreLiveTests
{
    private const int ServerId = 41;
    private const string ServerName = "example-sql-41";

    /// <summary>
    /// A migrated scratch store. On a cluster with TimescaleDB the scratch database has the extension and its scheduler is stopped so no
    /// policy job runs beside the test. On plain PostgreSQL there is no scheduler to stop, and a fact that needs TimescaleDB skips.
    /// </summary>
    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body, bool needsTimescale = false)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live resource_governor_stats store test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        Assert.SkipWhen(needsTimescale && !scratch.TimescaleEnabled, "TimescaleDB is not available on this cluster.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, dataSource, ct);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime collectionTime, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, total_cpu_usage_ms, total_request_count,
     delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 2, 'default', 2, 1000, 10, 100, 1, 100, 300)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName);
    }

    private static async Task<long> CountOlderThanAsync(NpgsqlConnection connection, DateTime before, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM collect.resource_governor_stats WHERE collection_time < $1", connection);
        command.Parameters.AddWithValue(before);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM collect.resource_governor_stats", connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public Task ARestartSeedsTheLatestStoredRowAsEachFamilysBaseline() => RunAsync(async (connection, dataSource, ct) =>
    {
        var stored = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
        /* A millisecond the datetime epoch can hold, so the key read back from the store is the key the collector builds. */
        var epoch = new DateTime(2026, 12, 1, 8, 0, 0, 123, DateTimeKind.Unspecified);
        /* A second pool whose epoch differs from its group's, so its key shares no part with the group key of the same row. */
        var tenantsEpoch = new DateTime(2026, 11, 30, 7, 30, 0, 457, DateTimeKind.Unspecified);
        const string Insert = @"
INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, pool_name, pool_statistics_start_time, pool_total_cpu_usage_ms, delta_cpu_usage_ms, delta_request_count,
     delta_pool_cpu_usage_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 0, 0, 0, 0)";
        await DarlingMcpTestData.ExecAsync(connection, ct, Insert,
            CollectionIdGenerator.Next(), stored, ServerId, ServerName, 2, "default", 2, epoch, 1000L, 10L, "default", epoch, 5000L);
        await DarlingMcpTestData.ExecAsync(connection, ct, Insert,
            CollectionIdGenerator.Next(), stored, ServerId, ServerName, 256, "reports", 3, epoch, 2000L, 20L, "tenants", tenantsEpoch, 9000L);

        var deltas = new DarlingDeltaCalculator();
        await deltas.SeedFromStoreAsync(dataSource, null, ct);

        /* Unseeded, the first pass after a restart is a baseline: delta 0 and interval 0 for every group and pool. */
        var key = ResourceGovernorStatsCollector.SeriesKey(2, "default", epoch);
        var now = DateTime.UtcNow;
        Assert.Equal(500, deltas.CalculateDeltaWithInterval(ServerId, "rg_group_cpu", key, 1500, out var cpuInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(cpuInterval > 0, $"rg_group_cpu interval {cpuInterval}");
        Assert.Equal(4, deltas.CalculateDeltaWithInterval(ServerId, "rg_group_requests", key, 14, out var requestsInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(requestsInterval > 0, $"rg_group_requests interval {requestsInterval}");
        Assert.Equal(700, deltas.CalculateDeltaWithInterval(ServerId, "rg_pool_cpu", key, 5700, out var poolInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(poolInterval > 0, $"rg_pool_cpu interval {poolInterval}");

        /* The group in the second pool seeds its group families under its group key and the pool family under the pool's own key, built
           from the pool columns. */
        var reportsKey = ResourceGovernorStatsCollector.SeriesKey(256, "reports", epoch);
        var tenantsKey = ResourceGovernorStatsCollector.SeriesKey(3, "tenants", tenantsEpoch);
        Assert.Equal(250, deltas.CalculateDeltaWithInterval(ServerId, "rg_group_cpu", reportsKey, 2250, out var reportsCpuInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(reportsCpuInterval > 0, $"reports rg_group_cpu interval {reportsCpuInterval}");
        Assert.Equal(3, deltas.CalculateDeltaWithInterval(ServerId, "rg_group_requests", reportsKey, 23, out var reportsRequestsInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(reportsRequestsInterval > 0, $"reports rg_group_requests interval {reportsRequestsInterval}");
        Assert.Equal(300, deltas.CalculateDeltaWithInterval(ServerId, "rg_pool_cpu", tenantsKey, 9300, out var tenantsInterval, now, CollectorDeltaCalculator.DefaultMaxGapSeconds));
        Assert.True(tenantsInterval > 0, $"tenants rg_pool_cpu interval {tenantsInterval}");
    });

    [Fact]
    public Task TheConfiguredRetentionPurgesTheTable() => RunAsync(async (connection, dataSource, ct) =>
    {
        /* timestamp without time zone: Npgsql writes only an Unspecified DateTime there. */
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await SeedAsync(connection, now.AddDays(-40), ct);
        await SeedAsync(connection, now.AddDays(-10), ct);
        await SeedAsync(connection, now.AddHours(-1), ct);

        /* purge_now and a configured retention both reach the purge through retentionDaysFor: 5 days here. */
        await DarlingRetention.PurgeAsync(dataSource, timescaleAvailable: false, NullLogger.Instance, ct,
            retentionDaysFor: name => string.Equals(name, ResourceGovernorStatsCollector.Instance.Name, StringComparison.Ordinal) ? 5 : 3650);

        Assert.Equal(0L, await CountOlderThanAsync(connection, now.AddDays(-5), ct));
        Assert.Equal(1L, await CountAsync(connection, ct));
    });

    [Fact]
    public Task WithNoConfiguredRetentionTheScheduleDefaultOfThirtyDaysHolds() => RunAsync(async (connection, dataSource, ct) =>
    {
        /* timestamp without time zone: Npgsql writes only an Unspecified DateTime there. */
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await SeedAsync(connection, now.AddDays(-40), ct);
        await SeedAsync(connection, now.AddDays(-10), ct);
        await SeedAsync(connection, now.AddHours(-1), ct);

        await DarlingRetention.PurgeAsync(dataSource, timescaleAvailable: false, NullLogger.Instance, ct);

        Assert.Equal(0L, await CountOlderThanAsync(connection, now.AddDays(-30), ct));
        Assert.Equal(2L, await CountAsync(connection, ct));
    });

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public Task OnATimescaleStoreItStaysAPlainTableAndTheDailyPassAndPurgeNowDeleteOnlyRowsPastRetention() => RunAsync(async (connection, dataSource, ct) =>
    {
        /* The conversion the service runs at start: every catalog table that does not stay plain becomes a hypertable. */
        await TimescaleSupport.ConvertToHypertablesAsync(connection, NullLogger.Instance, ct);
        const string IsHypertable = "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name = ";
        Assert.Equal(1L, await ScalarAsync(connection, IsHypertable + "'wait_stats'", ct));
        Assert.Equal(0L, await ScalarAsync(connection, IsHypertable + "'resource_governor_stats'", ct));

        /* timestamp without time zone: Npgsql writes only an Unspecified DateTime there. */
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await SeedAsync(connection, now.AddDays(-40), ct);
        await SeedAsync(connection, now.AddDays(-10), ct);
        await SeedAsync(connection, now.AddHours(-1), ct);

        /* The daily pass with no configured retention: the schedule's 30 days, by the time-sliced DELETE. */
        await DarlingRetention.PurgeAsync(dataSource, timescaleAvailable: true, NullLogger.Instance, ct);

        Assert.Equal(0L, await CountOlderThanAsync(connection, now.AddDays(-30), ct));
        Assert.Equal(2L, await CountAsync(connection, ct));

        /* purge_now with a horizon, called as RunPurgeNowBackgroundAsync calls it: that horizon for every table. */
        await DarlingRetention.PurgeAsync(dataSource, timescaleAvailable: true, NullLogger.Instance, ct, _ => 5,
            runLabel: DarlingRetention.BuildManualPurgeLabel(5));

        Assert.Equal(0L, await CountOlderThanAsync(connection, now.AddDays(-5), ct));
        Assert.Equal(1L, await CountAsync(connection, ct));
    }, needsTimescale: true);

    [Fact]
    public Task StoreHealthSizesListTheTable() => RunAsync(async (connection, dataSource, ct) =>
    {
        await SeedAsync(connection, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), ct);

        var rows = await DarlingStoreTableHealthReader.GetAsync(dataSource, ct);

        var table = Assert.Single(rows, r => r.SchemaName == "collect" && r.TableName == "resource_governor_stats");
        Assert.True(table.TotalBytes > 0, $"resource_governor_stats total bytes {table.TotalBytes}");
    });
}
