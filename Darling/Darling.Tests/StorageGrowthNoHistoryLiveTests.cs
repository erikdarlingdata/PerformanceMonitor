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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Storage Growth grid compares each database's current size with its size 7 and 30 days before the newest snapshot. A database with
/// no row in a past snapshot has no growth to report for that window, so the growth, the daily rate and the percent
/// read as unknown (null, shown as n/a), never as 0. A database with history reads as it always did.
/// </summary>
[Collection("live-postgres")]
public sealed class StorageGrowthNoHistoryLiveTests
{
    private const string ServerName = "darling-storage-growth-no-history";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task ADatabaseWithNoPastRowReadsGrowthAsUnknown_NotZero()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* fresh: only the newest snapshot. weekold: also a snapshot 7.5 days back. full: snapshots 30.5 and 7.5 days back. A baseline is
               the snapshot nearest its 7 or 30 day mark within one day, so 7.5 and 30.5 sit inside the tolerance, and the daily rate
               divides by the real span (7.5 and 30.5 days): a fixed 7 or 30 divisor would give a different figure. */
            await SeedAsync(connection, "fresh", now, 500m, ct);
            await SeedAsync(connection, "weekold", now, 500m, ct);
            await SeedAsync(connection, "weekold", now.AddDays(-7.5), 400m, ct);
            await SeedAsync(connection, "full", now, 500m, ct);
            await SeedAsync(connection, "full", now.AddDays(-7.5), 450m, ct);
            await SeedAsync(connection, "full", now.AddDays(-30.5), 300m, ct);

            await using var viewer = new ViewerDataService(cs!);
            var rows = await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct);

            var fresh = Assert.Single(rows, r => r.DatabaseName == "fresh");
            Assert.Equal(500m, fresh.CurrentSizeMb);
            Assert.Null((object?)fresh.Growth7dMb);
            Assert.Null((object?)fresh.Growth30dMb);
            Assert.Null((object?)fresh.DailyGrowthRateMb);
            Assert.Null((object?)fresh.GrowthPct30d);

            var weekOld = Assert.Single(rows, r => r.DatabaseName == "weekold");
            Assert.Equal(100m, (decimal?)weekOld.Growth7dMb);
            Assert.Null((object?)weekOld.Growth30dMb);
            Assert.Equal(100m / 7.5m, weekOld.DailyGrowthRateMb!.Value, 4);
            Assert.Null((object?)weekOld.GrowthPct30d);

            var full = Assert.Single(rows, r => r.DatabaseName == "full");
            Assert.Equal(50m, (decimal?)full.Growth7dMb);
            Assert.Equal(200m, (decimal?)full.Growth30dMb);
            Assert.Equal(200m / 30.5m, full.DailyGrowthRateMb!.Value, 4);
            Assert.Equal(200m * 100m / 300m, full.GrowthPct30d!.Value, 4);

            /* Largest 30-day growth first; a database with no 30-day figure sorts after, by its 7-day growth. */
            Assert.Equal(new[] { "full", "weekold", "fresh" }, rows.Select(r => r.DatabaseName));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    [Fact]
    public async Task ASixDayHistoryGivesARealSevenDayBaseline_AndNothingFor30Days()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* A store that has run for 6 days: the oldest sample is 6 days back, one day from the 7-day mark and so inside the tolerance, so
               it is the 7-day baseline. "flat" never changed, so its baseline equals its current size and its growth is a real 0. Neither
               has a sample near 30 days ago, so the 30-day figures are unknown. */
            foreach (var (daysAgo, grown, flat) in new[] { (6, 600m, 500m), (4, 700m, 500m), (2, 900m, 500m), (0, 1000m, 500m) })
            {
                await SeedAsync(connection, "grown", now.AddDays(-daysAgo), grown, ct);
                await SeedAsync(connection, "flat", now.AddDays(-daysAgo), flat, ct);
            }

            await using var viewer = new ViewerDataService(cs!);
            var rows = await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct);

            var grownRow = Assert.Single(rows, r => r.DatabaseName == "grown");
            Assert.Equal(600m, grownRow.Size7dAgoMb);
            Assert.Equal(400m, grownRow.Growth7dMb);
            Assert.Null(grownRow.Size7dAgoNote);
            Assert.Null(grownRow.Size30dAgoMb);
            Assert.Null(grownRow.Growth30dMb);
            Assert.Equal("No sample from 30 days before the newest", grownRow.Size30dAgoNote);

            var flatRow = Assert.Single(rows, r => r.DatabaseName == "flat");
            Assert.Equal(500m, flatRow.Size7dAgoMb);
            Assert.Equal(0m, flatRow.Growth7dMb);
            Assert.Null(flatRow.Size30dAgoMb);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    [Fact]
    public async Task AStaleServerReadsGrowthAsUnknown_AndTheRateUsesTheRealElapsedDays()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            await using var viewer = new ViewerDataService(cs!);

            /* Collection stopped 20 days ago with one snapshot, which is no comparison. */
            await SeedAsync(connection, "stale", now.AddDays(-20), 500m, ct);
            var stale = Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct));
            Assert.Null(stale.Size7dAgoMb);
            Assert.Null(stale.Growth7dMb);
            Assert.Null(stale.Growth30dMb);
            Assert.Null(stale.DailyGrowthRateMb);
            Assert.Null(stale.GrowthPct30d);

            /* The "7-day" past is really 12 days old after a collection gap: that is not within a day of the 7-day mark, so there is no
               7-day baseline at all (unknown, never a 12-day figure labelled 7 days). */
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SeedAsync(connection, "gap", now, 500m, ct);
            await SeedAsync(connection, "gap", now.AddDays(-12), 380m, ct);
            var gap = Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct));
            Assert.Null(gap.Size7dAgoMb);
            Assert.Null(gap.Growth7dMb);
            Assert.Null(gap.DailyGrowthRateMb);

            /* A past 7.5 days old (inside the tolerance) is the 7-day baseline, and the rate is over its real 7.5 days. */
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SeedAsync(connection, "near", now, 500m, ct);
            await SeedAsync(connection, "near", now.AddDays(-7.5), 380m, ct);
            var near = Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct));
            Assert.Equal(120m, near.Growth7dMb!.Value);
            Assert.Equal(120m / 7.5m, near.DailyGrowthRateMb!.Value, 4);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>#13890: the marks count back from the newest snapshot, so a server that stopped 60 hours ago keeps its 7-day and 30-day growth.</summary>
    [Fact]
    public async Task AServerThatStopped60HoursAgo_KeepsItsGrowthOverExactly7And30Days()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var latest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-60);
            for (var age = 0; age <= 40; age++)
                await SeedAsync(connection, "stopped", latest.AddDays(-age), 220m - 3m * age, ct);

            await using var viewer = new ViewerDataService(cs!);
            var row = Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct));
            Assert.Equal((21m, 90m, 3m), (row.Growth7dMb, row.Growth30dMb, row.DailyGrowthRateMb));
            Assert.Equal((199m, 130m), (row.Size7dAgoMb, row.Size30dAgoMb));

            /* #13906: the hourly collection stopped, so the level dates its newest snapshot, until a current one arrives. */
            Assert.Equal(latest, row.OldSnapshotUtc);
            await using var postgres = NpgsqlDataSource.Create(cs!);
            using (var answer = System.Text.Json.JsonDocument.Parse(await PerformanceMonitor.Darling.Service.Mcp.DarlingMcpFinOpsTools.ReadStorageGrowthAsync(
                postgres, (ServerId, ServerName, ServerName), 24, 10, null, null, ct)))
            {
                var section = answer.RootElement.GetProperty("databases");
                Assert.True(section.GetProperty("snapshot_is_old").GetBoolean());
                Assert.StartsWith(latest.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), section.GetProperty("captured_at").GetString(), StringComparison.Ordinal);
            }

            await SeedAsync(connection, "stopped", DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), 223m, ct);
            Assert.Null(Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct)).OldSnapshotUtc);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>#13890: collection stopped 7.5 or 30.5 days ago and the store holds one hour. An hour is no 7-day or 30-day growth.</summary>
    [Fact]
    public async Task AServerThatStoppedNearAMark_HasNoGrowthOrRate_FromAnHourOfHistory()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await using var viewer = new ViewerDataService(cs!);
            foreach (var stoppedDaysAgo in new[] { 7.5, 30.5 })
            {
                await DeleteRowsAsync(connection, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
                await SeedAsync(connection, "stopped", now.AddDays(-stoppedDaysAgo), 1000m, ct);
                await SeedAsync(connection, "stopped", now.AddDays(-stoppedDaysAgo).AddHours(-1), 500m, ct);

                var row = Assert.Single(await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct));
                Assert.Equal(1000m, row.CurrentSizeMb);
                Assert.Equal((null, null, null, null), (row.Growth7dMb, row.Growth30dMb, row.DailyGrowthRateMb, row.GrowthPct30d));
                Assert.Equal((null, null), (row.Size7dAgoMb, row.Size30dAgoMb));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    [Fact]
    public async Task TheTableDrillCountsATableCreatedInTheWindowByItsWholeSize_AndReadsOneSnapshotAsUnknown()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            await using var viewer = new ViewerDataService(cs!);

            /* One snapshot: nothing earlier to compare with. */
            await SeedTableAsync(connection, "OnlyNow", now, 100m, ct);
            var (single, _) = await viewer.GetObjectGrowthHeatmapDataAsync(ServerId, "drilldb", TimeZoneInfo.Utc, 30, 20, ct);
            var only = Assert.Single(single);
            Assert.Null(only.Growth30dMb);
            Assert.Null(only.DailyGrowthRateMb);
            Assert.Null(only.GrowthPct30d);

            /* Two snapshots: a table in both has growth, a table added since counts its whole size. */
            await SeedTableAsync(connection, "Old", now.AddDays(-10), 100m, ct);
            await SeedTableAsync(connection, "Old", now, 150m, ct);
            await SeedTableAsync(connection, "NewTable", now, 30m, ct);
            var (objects, _) = await viewer.GetObjectGrowthHeatmapDataAsync(ServerId, "drilldb", TimeZoneInfo.Utc, 30, 20, ct);
            var old = Assert.Single(objects, o => o.TableName == "Old");
            Assert.Equal(50m, old.Growth30dMb!.Value);
            Assert.Equal(50m / 10m, old.DailyGrowthRateMb!.Value, 4);
            Assert.Equal(50m * 100m / 100m, old.GrowthPct30d!.Value, 4);
            var added = Assert.Single(objects, o => o.TableName == "NewTable");
            Assert.Equal(30m, added.Growth30dMb!.Value);
            Assert.Equal(30m / 10m, added.DailyGrowthRateMb!.Value, 4);
            Assert.Null(added.GrowthPct30d);
            /* OnlyNow (100 MB) is absent from the earlier snapshot too, so it counts its whole size and ranks first. */
            Assert.Equal(new[] { "OnlyNow", "Old", "NewTable" }, objects.Select(x => x.TableName).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task SeedTableAsync(NpgsqlConnection connection, string table, DateTime stamp, decimal reservedMb, CancellationToken ct)
    {
        using var cmd = new NpgsqlCommand(@"
INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_id, index_name, reserved_mb, used_mb, total_rows)
VALUES ($1,$2,$3,$4,'drilldb','dbo',$5,1,$6,$7,$7,100)", connection);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(Naive(stamp));
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(ServerName);
        cmd.Parameters.AddWithValue(table);
        cmd.Parameters.AddWithValue("PK_" + table);
        cmd.Parameters.AddWithValue(reservedMb);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection connection, string database, DateTime stamp, decimal totalMb, CancellationToken ct)
    {
        using var cmd = new NpgsqlCommand(@"
INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb, used_size_mb, max_size_mb, volume_mount_point, volume_total_mb, volume_free_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)", connection);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(Naive(stamp));
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(ServerName);
        cmd.Parameters.AddWithValue(database);
        cmd.Parameters.AddWithValue(5);
        cmd.Parameters.AddWithValue(1);
        cmd.Parameters.AddWithValue("ROWS");
        cmd.Parameters.AddWithValue(database + ".mdf");
        cmd.Parameters.AddWithValue("D:\\" + database + ".mdf");
        cmd.Parameters.AddWithValue(totalMb);
        cmd.Parameters.AddWithValue(totalMb - 10m);
        cmd.Parameters.AddWithValue(-1m);
        cmd.Parameters.AddWithValue("D:\\");
        cmd.Parameters.AddWithValue(5000m);
        cmd.Parameters.AddWithValue(2500m);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using (var cmd = new NpgsqlCommand("DELETE FROM index_object_stats WHERE server_id = $1;", connection))
        {
            cmd.Parameters.AddWithValue(ServerId);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        using (var cmd = new NpgsqlCommand("DELETE FROM database_size_stats WHERE server_id = $1;", connection))
        {
            cmd.Parameters.AddWithValue(ServerId);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        using (var cmd = new NpgsqlCommand("DELETE FROM servers WHERE server_id = $1;", connection))
        {
            cmd.Parameters.AddWithValue(ServerId);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }
}
