/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12770: the forecast's reader over a real store, on rows nobody has analyzed.</summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgCapacityForecastReaderLiveTests
{
    [Fact]
    public async Task TheReaderReturnsOneSamplePerDay_AndTheForecastDatesTheDiskAndTheConnections()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity forecast reader test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const int serverId = 912770;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "capacity", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var asOf = DateTime.UtcNow.Date.AddHours(-12);
        const long gb = 1024L * 1024 * 1024;
        for (var ago = 29; ago >= 0; ago--)
        {
            var day = 29 - ago;
            /* Two captures a day: the day's last is the disk and size sample, the day's larger total the connection peak. */
            foreach (var (at, used, backends) in new[]
            {
                (asOf.Date.AddDays(-ago).AddMinutes(1), 10L, 30 + day),
                (asOf.Date.AddDays(-ago).AddMinutes(2), 100L + day, 5),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, data_dir_mount, data_dir_total_bytes, data_dir_free_bytes) VALUES ($1, $2, 912770, 'capacity', '/data', $3, $4)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), 200 * gb, (200 - used) * gb);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_size_stats (collection_id, collection_time, server_id, server_name, database_name, size_bytes) VALUES ($1, $2, 912770, 'capacity', 'app', $3)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), used * gb);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends) VALUES ($1, $2, 912770, 'capacity', 'app', $3), ($4, $2, 912770, 'capacity', 'other', 1)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), backends, CollectionIdGenerator.Next());
            }
        }

        foreach (var (name, setting) in new[] { ("max_connections", "103"), ("superuser_reserved_connections", "3") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES ($1, $2, 912770, 'capacity', $3, $4)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(asOf.AddHours(-1)), name, setting);
        }

        var data = await DarlingPgCapacityForecastReader.ReadAsync(source, serverId, asOf, ct);
        var forecast = PgCapacityForecast.Build(data, asOf);

        Assert.All(new[] { data.Host.Error, data.Cloud.Error, data.Sizes.Error, data.Connections.Error, data.Settings.Error, data.Ages.Error, data.Wraparound.Error, data.Sequences.Error, data.EngineError }, Assert.Null);
        Assert.Equal(30, data.Host.Rows.Count);
        Assert.Equal(30, data.Sizes.Rows.Count);
        /* The as-of day is unfinished, so it gives no peak. */
        Assert.Equal(29, data.Connections.Rows.Count);
        Assert.Equal(30 + 28 + 1, data.Connections.Rows[^1].Peak);
        Assert.Equal(PgCapacityReasons.Dated, forecast.Disk.Volumes.Single().Reason);
        Assert.Equal(PgCapacityReasons.Dated, forecast.Connections.Reason);
        Assert.Equal(asOf.AddHours(-1), forecast.Connections.LimitAtUtc);
        Assert.NotNull(forecast.Soonest);
        Assert.Equal(PgCapacityReasons.NoData, forecast.TransactionIds.Reason);
    }

    [Fact]
    public async Task TheReaderReturnsTheAzureStorageRows_AndTheForecastDatesTheReadOnlyPoint()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity forecast reader test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const int serverId = 912771;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "azure-capacity", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var asOf = DateTime.UtcNow.Date.AddHours(-12);
        const long gb = 1024L * 1024 * 1024;
        for (var ago = 29; ago >= 0; ago--)
        {
            var used = 129 - ago;
            foreach (var (metric, value) in new[] { ("storage_used", used), ("storage_free", 200 - used) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit) VALUES ($1, $2, 912771, 'azure-capacity', $2, 'srv', $3, $4, 'bytes')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(asOf.AddDays(-ago)), metric, (double)value * gb);
            }
        }

        var volume = PgCapacityForecast.BuildDisk(await DarlingPgCapacityForecastReader.ReadDiskAsync(source, serverId, asOf, ct), asOf).Volumes.Single();

        Assert.Equal(PgCapacityReasons.Dated, volume.Reason);
        Assert.Equal(asOf.AddDays(61).Date, volume.DateUtc);
    }

    [Fact]
    public async Task AHorizonDbClustersUsedStorage_GivesNoDiskDate_AndSaysTheStorageGrows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity forecast reader test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const int serverId = 912772;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "horizon-capacity", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var asOf = DateTime.UtcNow.Date.AddHours(-12);
        for (var ago = 5; ago >= 0; ago--)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit) "
                + "VALUES ($1, $2, 912772, 'horizon-capacity', $2, 'orders-hz', 'StorageUsed', $3, 'bytes')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(asOf.AddDays(-ago)), (47d - ago) * 1024 * 1024 * 1024);
        }

        var disk = PgCapacityForecast.BuildDisk(await DarlingPgCapacityForecastReader.ReadDiskAsync(source, serverId, asOf, ct), asOf);

        Assert.Equal("horizondb_storage_grows", disk.Reason);
        Assert.Contains("47", disk.Sentence, StringComparison.Ordinal);
        Assert.Empty(disk.Volumes);
    }

    [Fact]
    public async Task AnAlloyDbClustersUsedStorage_IsInTheForecast_WithNoDiskDate()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity forecast reader test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const int serverId = 912773;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "alloydb-capacity", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", serverId, MonitoredEngineKind.AlloyDbPostgres);

        var asOf = DateTime.UtcNow.Date.AddHours(-12);
        for (var ago = 5; ago >= 0; ago--)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit) "
                + "VALUES ($1, $2, 912773, 'alloydb-capacity', $2, 'orders-primary', 'cluster_storage_used', $3, 'bytes')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(asOf.AddDays(-ago)), (47d - ago) * 1024 * 1024 * 1024);
        }

        var disk = PgCapacityForecast.BuildDisk(await DarlingPgCapacityForecastReader.ReadDiskAsync(source, serverId, asOf, ct), asOf);

        Assert.Equal(PgCapacityReasons.AlloyDbStorageGrows, disk.Reason);
        Assert.Contains("47", disk.Sentence, StringComparison.Ordinal);
        Assert.Empty(disk.Volumes);
    }
}
