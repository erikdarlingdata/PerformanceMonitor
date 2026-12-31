/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// A table with no row at the database's earliest snapshot in the window was created inside it, so it counts its
/// whole size as growth. The grid's summary and the heatmap's series must agree on that, and cut the same top-N.
/// </summary>
public sealed class StorageGrowthNewTableCutLiveTests
{
    private const string ServerName = "darling-sg-newtable-cut";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static readonly string[] Queries =
    [
        DarlingFinOpsStorageGrowthReader.ObjectGrowthSummarySql,
        DarlingFinOpsStorageGrowthReader.ObjectGrowthSeriesSql,
    ];

    [Fact]
    public void BothQueries_CountAMissingEarliestRowAsZero_AndOrderTheSameWay()
    {
        foreach (var sql in Queries)
        {
            Assert.Contains("COALESCE(e.e_reserved_mb, 0)", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("COALESCE(e.e_reserved_mb, l.cur_reserved_mb)", sql, StringComparison.Ordinal);
            Assert.Contains("growth_mb DESC NULLS LAST, l.cur_reserved_mb DESC NULLS LAST, l.schema_name, l.table_name", sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task TheGridAndTheHeatmap_CutTheSameTopN_AndRankATableCreatedInTheWindowByItsWholeSize()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var earliest = new DateTime(2026, 3, 1, 0, 10, 0, DateTimeKind.Unspecified);
        var latest = new DateTime(2026, 3, 31, 0, 10, 0, DateTimeKind.Unspecified);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);

            /* Two growing, three unchanged of different sizes, two shrinking, one table that exists only at the latest instant and is the
               biggest, and one whose latest size is unknown. */
            foreach (var (table, before, after) in new (string, decimal?, decimal?)[]
                     {
                         ("Grow1", 100m, 150m), ("Grow2", 100m, 130m),
                         ("Flat1", 0m, 0m), ("Flat2", 50m, 50m), ("Flat3", 900m, 900m),
                         ("Shrink1", 200m, 150m), ("Shrink2", 200m, 100m),
                         ("NewBig", null, 400m),
                         ("NoSize", 10m, null),
                     })
            {
                if (before != null) await SeedAsync(c, table, earliest, before, ct);
                await SeedAsync(c, table, latest, after, ct);
            }
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (objects, samples) = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(
            ds, ServerId, "cutdb", earliest.Date, 30, 5, 30, ct);

        var summaryTables = objects.Select(o => o.TableName).ToArray();
        var seriesTables = samples.Select(s => s.ObjectKey.Split('.')[1]).Distinct().OrderBy(t => t, StringComparer.Ordinal).ToArray();
        Assert.Equal(new[] { "NewBig", "Grow1", "Grow2", "Flat3", "Flat2" }, summaryTables);
        Assert.Equal(summaryTables.OrderBy(t => t, StringComparer.Ordinal).ToArray(), seriesTables);

        var added = objects[0];
        Assert.Equal("NewBig", added.TableName);
        Assert.Equal(400m, added.Growth30dMb!.Value);
        Assert.Null(added.GrowthPct30d);
        Assert.DoesNotContain(summaryTables, t => t.StartsWith("Shrink", StringComparison.Ordinal));
        Assert.DoesNotContain(seriesTables, t => t.StartsWith("Shrink", StringComparison.Ordinal));
    }

    /// <summary>#13906: the drill measures from the snapshot the table sizes read uses, also when it lies before the window's first day or the
    /// collection stopped inside the window. The daily sizes stay those of the window.</summary>
    [Fact]
    public async Task ThirtyDayGrowth_IsTheTableSizesFigure_FromTheSnapshotNearestTheMark()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var newest = new DateTime(2026, 3, 31, 6, 0, 0, DateTimeKind.Unspecified);
        var (before, after) = (newest.AddDays(-30).AddHours(-3), newest.AddDays(-30).AddHours(10));
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        await SeedAsync(c, "Orders", newest, 200m, ct);
        var single = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(ds, ServerId, "cutdb", newest.AddDays(-29), 30, 5, 30, ct);
        Assert.Equal((null, newest), (single.GrowthFrom, single.GrowthTo));

        await SeedAsync(c, "Orders", before, 100m, ct);
        await SeedAsync(c, "Orders", after, 110m, ct);
        var sizes = Assert.Single(await DarlingTableSizeGrowthReader.GetAsync(ds, ServerId, 10, DatabaseFilter.All, 30, ct));
        Assert.Equal(100d, sizes.Growth30dMb);

        foreach (var (now, shown) in new[] { (newest.AddHours(5), new[] { 110d, 200d }), (newest.AddDays(20), [200d]) })
        {
            var drill = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(ds, ServerId, "cutdb", now.AddDays(-30), 30, 5, 30, ct);
            Assert.Equal(sizes.Growth30dMb, (double?)Assert.Single(drill.Objects).Growth30dMb);
            Assert.Equal((before, newest), (drill.GrowthFrom, drill.GrowthTo));
            Assert.Equal(shown, drill.Samples.OrderBy(s => s.Day).Select(s => s.ReservedMb).ToArray());
        }
    }

    /// <summary>#13890: the daily rate is over the time between the two snapshots compared, whatever window was asked for.</summary>
    [Fact]
    public async Task TheDailyRate_IsOverTheTimeBetweenTheSnapshotsCompared()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var newest = new DateTime(2026, 3, 31, 0, 10, 0, DateTimeKind.Unspecified);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        for (var day = 0; day <= 6; day++)
            await SeedAsync(c, "Orders", newest.AddDays(-day), 100m - day, ct);

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task<(decimal? Growth, decimal? Rate)> ReadAsync(DateTime windowStart, int daysBack)
        {
            var (objects, _) = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(
                ds, ServerId, "cutdb", windowStart, daysBack, 5, 30, ct);
            var orders = Assert.Single(objects);
            return (orders.Growth30dMb, orders.DailyGrowthRateMb);
        }

        /* A 7-day window that opens between two daily snapshots, and a 30-day window over the same short history. */
        Assert.Equal((6m, 1m), await ReadAsync(newest.AddDays(-7).AddHours(12), 7));
        Assert.Equal((6m, 1m), await ReadAsync(newest.AddDays(-30), 30));

        /* Under half a day apart: a growth, but no rate. Half a day has one. No older snapshot is near the mark. */
        var later = newest.AddDays(60);
        await SeedAsync(c, "Orders", later, 100m, ct);
        await SeedAsync(c, "Orders", later.AddHours(12).AddMinutes(-1), 103m, ct);
        Assert.Equal((3m, null), await ReadAsync(later, 7));
        await SeedAsync(c, "Orders", later.AddHours(12), 104m, ct);
        Assert.Equal((4m, 8m), await ReadAsync(later, 7));
    }

    [Fact]
    public async Task ATableMissingFromADaysLastSnapshot_HasNoValueThatDay()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var day1 = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var day2 = day1.AddDays(1);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);

            /* Only Outside, which the top-1 cut leaves out, is in day 1's last snapshot. */
            await SeedAsync(c, "Returns", day1.AddHours(3), 40m, ct);
            await SeedAsync(c, "Outside", day1.AddHours(3), 10m, ct);
            await SeedAsync(c, "Outside", day1.AddHours(15), 10m, ct);
            await SeedAsync(c, "Returns", day2.AddHours(3), 90m, ct);
            await SeedAsync(c, "Outside", day2.AddHours(3), 10m, ct);
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, samples) = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(
            ds, ServerId, "cutdb", day1, 30, 1, 30, ct);

        var sample = Assert.Single(samples);
        Assert.Equal(("dbo.Returns", day2, 90d), (sample.ObjectKey, sample.Day, sample.ReservedMb));
    }

    /// <summary>#13954: the objects level counts the tables ranked, not the rows its own cap let through. A table missing from the newest snapshot is not ranked.</summary>
    [Fact]
    public async Task TheObjectsLevel_CountsEveryRankedTable_AndIsTruncatedOnlyWhenOneIsLeftOut()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-1);
        await SeedAsync(c, "Dropped", newest.AddDays(-5), 10m, ct);
        for (var i = 1; i <= 20; i++) await SeedAsync(c, "T" + i, newest, i, ct);

        async Task<(int Count, bool Truncated, int Rows)> ReadAsync(int hoursBack, int limit)
        {
            using var answer = System.Text.Json.JsonDocument.Parse(await PerformanceMonitor.Darling.Service.Mcp.DarlingMcpFinOpsTools.ReadStorageGrowthAsync(
                ds, (ServerId, ServerName, ServerName), hoursBack, limit, "cutdb", null, ct));
            var objects = answer.RootElement.GetProperty("objects");
            return (objects.GetProperty("object_count").GetInt32(), objects.GetProperty("truncated").GetBoolean(), objects.GetProperty("rows").GetArrayLength());
        }

        Assert.Equal((20, false, 20), await ReadAsync(24, 20));
        await SeedAsync(c, "T21", newest, 21m, ct);
        Assert.Equal((21, true, 20), await ReadAsync(24, 20));
        Assert.Equal((21, true, 3), await ReadAsync(24, 3));
        Assert.Equal((21, true, 12), await ReadAsync(2160, 20));
    }

    /// <summary>#13831: databases of equal growth are listed by current size, largest first.</summary>
    [Fact]
    public async Task DatabasesOfEqualGrowth_AreListedByCurrentSize()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live storage growth test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var now = new DateTime(2026, 3, 31, 0, 10, 0, DateTimeKind.Unspecified);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
            foreach (var (database, size) in new[] { ("a_small", 10m), ("b_large", 900m), ("c_middle", 300m) })
                foreach (var at in new[] { now.AddDays(-30), now })
                    await DarlingMcpTestData.ExecAsync(c, ct,
                        @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb, used_size_mb)
                          VALUES ($1,$2,$3,$4,$5,7,1,'ROWS',$5,$5,$6,$6)",
                        CollectionIdGenerator.Next(), at, ServerId, ServerName, database, size);
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingFinOpsStorageGrowthReader.GetStorageGrowthAsync(ds, ServerId, 30, ct);

        Assert.Equal(new[] { "b_large", "c_middle", "a_small" }, rows.Select(r => r.DatabaseName).ToArray());
    }

    private static Task SeedAsync(NpgsqlConnection c, string table, DateTime at, decimal? reservedMb, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans, user_lookups, user_updates)
              VALUES ($1,$2,$3,$4,'cutdb','dbo',$5,$6,1,$7,'CLUSTERED',$8,$8,1000,0,0,0,0)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, 100 + table.Length, table, "PK_" + table, (object?)reservedMb ?? DBNull.Value);
}
