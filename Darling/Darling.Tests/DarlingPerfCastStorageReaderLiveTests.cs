/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>#10525: the PerfCast storage read on seeded <c>database_size_stats</c> rows. One server with a growing data
/// file sampled twice a day, a log file, an Azure whole-database row, a row older than the 60-day window, and a second
/// server whose rows must not be read. The as-of instant is fixed, so nothing reads the clock.</summary>
public sealed class DarlingPerfCastStorageReaderLiveTests
{
    private const string ServerName = "darling-perfcast-storage-a";
    private const string OtherServerName = "darling-perfcast-storage-b";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task FileSeries_AreDailyPerFile_InsideTheWindow_AndProjectToAFullByDate()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var series = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, null, AsOf, 30, ct);

        /* The data file, the log, the file sampled an hour inside the window and the moved file, in file id order. The
           file sampled only at the window start, the whole-database row and the other server are not read. */
        Assert.Equal(new[] { ("SalesDb", 1), ("SalesDb", 2), ("SalesDb", 4), ("SalesDb", 5) }, series.Select(s => (s.DatabaseName, s.FileId)).ToArray());
        Assert.Equal(AsOf.AddDays(-60).AddHours(1), Assert.Single(series[2].Samples).CollectionTimeUtc);
        /* The log's history is not read, only its latest row, so the engine can name it. */
        Assert.Equal("LOG", series[1].FileTypeDesc);
        Assert.Empty(series[1].Samples);
        /* #10787: its newest row carries only its latest stamp, day 0's 06:00 (its 18:00 is after the as-of instant), and its
           200 MB allocated, the size the tenant read adds for a database's log. */
        Assert.Equal(new StorageFileSample(AsOf.Date.AddHours(6), null, 200m, null, null), series[1].NewestRow);
        /* File 5's two rows straddle a UTC midnight, so they are two days. Its name and volume are its latest row's. */
        var moved = series[3];
        Assert.Equal(new[] { AsOf.Date.AddDays(-3).AddHours(23).AddMinutes(59), AsOf.Date.AddDays(-2).AddMinutes(1) }, moved.Samples.Select(s => s.CollectionTimeUtc).ToArray());
        Assert.Equal(("SalesDb_moved", "F:\\"), (moved.FileName, moved.VolumeMountPoint));
        Assert.Equal(AsOf.Date.AddDays(-2).AddMinutes(1), moved.LastSeenUtc);
        var data = series[0];
        Assert.Equal("ROWS", data.FileTypeDesc);
        /* Its newest row is day 0's 08:00, a failed used-space probe: the file was seen then though the day keeps the
           06:00 reading. */
        Assert.Equal(AsOf.Date.AddHours(8), data.LastSeenUtc);
        /* 60 days inside the window, one sample each, oldest first: the later of each past day's two, except that day
           -1's 20:00 row has no used size, so that day keeps its 18:00 reading. Last is today's 06:00 (its 18:00 is after
           the as-of instant), and never the row 70 days back. */
        Assert.Equal(60, data.Samples.Count);
        Assert.All(data.Samples.Take(59), s => Assert.Equal(18, s.CollectionTimeUtc.Hour));
        Assert.All(data.Samples, s => Assert.NotNull(s.UsedSizeMb));
        Assert.True(data.Samples.Min(s => s.CollectionTimeUtc) > AsOf.AddDays(-60));
        Assert.Equal(AsOf.Date.AddHours(6), data.Samples[^1].CollectionTimeUtc);
        Assert.Equal(1000.5m, data.Samples[^1].UsedSizeMb);
        Assert.Equal(64m, data.Samples[^1].AutoGrowthMb);
        Assert.Null(data.Samples[^1].GrowthPct);

        var salesDb = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, "SalesDb", AsOf, 30, ct);
        Assert.Equal(new[] { 1, 2, 4, 5 }, salesDb.Select(s => s.FileId).ToArray());
        Assert.Equal(60, salesDb[0].Samples.Count);

        var oneDb = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, "OtherDb", AsOf, 30, ct);
        Assert.Empty(oneDb);

        /* The as-of instant is inclusive: at exactly day 0's 06:00 the read still takes that row. */
        var atSix = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, "SalesDb", AsOf.Date.AddHours(6), 30, ct);
        Assert.Equal(AsOf.Date.AddHours(6), atSix[0].Samples[^1].CollectionTimeUtc);

        /* SalesDb's latest size collection is day 0's 08:00 (the as-of instant is noon), the probe that failed, and every
           SalesDb data file carries it. */
        Assert.All(series.Where(s => s.FileTypeDesc == "ROWS"), s => Assert.Equal(AsOf.Date.AddHours(8), s.DatabaseLatestUtc));

        /* File 1 is in that collection, so it is projected from its 06:00 reading. */
        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 90, 1m, 30, ct);
        var p = Assert.Single(result.Files);
        Assert.Equal(1, p.FileId);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        /* The log, file 4, whose only sample is 60 days old, and file 5, last seen two days ago, so not in the latest
           collection. */
        Assert.Equal(
            new[] { (StorageLeftOutKind.Log, 2), (StorageLeftOutKind.NoRecentSample, 4), (StorageLeftOutKind.NotInLatestCollection, 5) },
            result.LeftOut.Select(l => (l.Kind, Assert.Single(l.FirstFiles).FileId)).ToArray());
        /* #10787: the log's newest row changes nothing the projection projects or leaves out. */
        var withoutNewest = series.Select(s => StorageHeadroomProjection.IsProjected(s.FileTypeDesc) ? s : s with { NewestRow = null }).ToList();
        var json = new JsonSerializerOptions { NumberHandling = JsonNumberHandling.AllowNamedFloatingPointLiterals };
        Assert.Equal(
            JsonSerializer.Serialize(StorageHeadroomProjection.Project(withoutNewest, AsOf, 90, 1m), json),
            JsonSerializer.Serialize(result, json));
    }

    [Fact]
    public async Task EachFile_IsJudgedAgainstItsOwnDatabasesLatestCollection()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* An Azure SQL Database size run part way through its databases: SalesDb's latest collection is day 0's 10:00
               and OtherDb's still the 09:00 before it. OtherDb's file 3 was last seen a day earlier, so it is missing from
               its own database's latest collection. */
            var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
            for (var d = -59; d <= 0; d++)
            {
                var used = 1000m + 10m * d;
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(10), 1, "SalesDb_data", "ROWS", used, used, -1m, 500m, 64m, null);
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(9), 1, "OtherDb_data", "ROWS", used, used, -1m, 500m, 64m, null, database: "OtherDb");
                if (d < 0)
                {
                    await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(9), 3, "OtherDb_gone", "ROWS", used, used, -1m, 500m, 64m, null, database: "OtherDb");
                }
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 90, 1m, 30, ct);

        /* Both databases' data files are projected, each in its own database's latest collection. */
        Assert.Equal(new[] { ("OtherDb", 1), ("SalesDb", 1) }, result.Files.Select(f => (f.DatabaseName, f.FileId)).ToArray());
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(StorageLeftOutKind.NotInLatestCollection, left.Kind);
        var gone = Assert.Single(left.FirstFiles);
        Assert.Equal(("OtherDb", 3), (gone.DatabaseName, gone.FileId));
    }

    [Fact]
    public async Task AUserDatabaseTempdb_IsReadWithItsSamplesAndProjected_WhileTempdbIsLeftOut()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* #11019: on a case-sensitive instance Tempdb is a user database, and tempdb is the system one. Both have a measured data
               file every day for 60 days. */
            var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
            for (var d = -59; d <= 0; d++)
            {
                var used = 1000m + 10m * d;
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(10), 1, "Tempdb_data", "ROWS", used, used, -1m, 500m, 64m, null, database: "Tempdb");
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(10), 1, "tempdev", "ROWS", used, used, -1m, 500m, 64m, null, database: "tempdb");
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var series = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, null, AsOf, 30, ct);
        Assert.Equal(60, series.Single(f => f.DatabaseName == "Tempdb").Samples.Count);
        Assert.Empty(series.Single(f => f.DatabaseName == "tempdb").Samples);

        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 90, 1m, 30, ct);
        Assert.Equal("Tempdb", Assert.Single(result.Files).DatabaseName);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(StorageLeftOutKind.Tempdb, left.Kind);
        Assert.Equal("tempdb", Assert.Single(left.FirstFiles).DatabaseName);
    }

    [Fact]
    public async Task AProbeThatFailsAfterTheDaysReading_SetsTheLimitFromItsGrowthSetting()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* #10630: measured at 06:00 every day, growing 10 MB a day with 64 MB autogrow and 500 MB free. Day 0's 09:00
               probe fails to read used space and finds autogrow turned off at 1,100 MB allocated. The day keeps its 06:00
               reading, and the file still cannot grow past 1,100 MB. */
            var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
            for (var d = -29; d <= 0; d++)
            {
                var used = 1000m + 10m * d;
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(6), 1, "SalesDb_data", "ROWS", used, used, -1m, 500m, 64m, null);
            }
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                CollectionIdGenerator.Next(), asOfDay.AddHours(9), ServerId, ServerName, "SalesDb", 1, "SalesDb_data", "ROWS", 1100m, -1m, "D:\\", 500m, 0m);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 28, 1m, 30, ct);

        var file = Assert.Single(result.Files);
        Assert.Equal(1000m, file.CurrentUsedMb);
        Assert.Equal(StorageLimitKind.AllocatedSize, file.FirstLimit.Kind);
        Assert.Equal(1100m, file.FirstLimit.LimitUsedMb);
    }

    [Fact]
    public async Task AFileMovedAndItsFirstProbeThereFailed_NamesTheVolumeItIsJudgedOn()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* #10630: measured at 06:00 every day on D: with 500 MB free. Day 0's 09:00 probe finds the file renamed and on
               E: with 50 MB free, and fails to read used space. The limit is E:'s free space, so the file names E:. */
            var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
            for (var d = -29; d <= 0; d++)
            {
                var used = 1000m + 10m * d;
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(6), 1, "SalesDb_data", "ROWS", used, used, -1m, 500m, 64m, null);
            }
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                CollectionIdGenerator.Next(), asOfDay.AddHours(9), ServerId, ServerName, "SalesDb", 1, "SalesDb_moved", "ROWS", 1000m, -1m, "E:\\", 50m, 64m);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 28, 1m, 30, ct);

        var file = Assert.Single(result.Files);
        Assert.Equal(("SalesDb_moved", "E:\\"), (file.FileName, file.VolumeMountPoint));
        Assert.Equal(StorageLimitKind.VolumeFree, file.FirstLimit.Kind);
        Assert.Equal(1050m, file.FirstLimit.LimitUsedMb);
    }

    [Fact]
    public async Task AFailedProbeWithTheReadingsStamp_SetsTheLimitByItsLaterCollection()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast storage read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* #10630: measured at 06:00 every day with 64 MB autogrow. A probe with day 0's 06:00 stamp and a later
               collection fails to read used space and finds autogrow turned off at 1,100 MB allocated. */
            var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
            for (var d = -29; d <= 0; d++)
            {
                var used = 1000m + 10m * d;
                await SeedFile(connection, ct, ServerId, ServerName, asOfDay.AddDays(d).AddHours(6), 1, "SalesDb_data", "ROWS", used, used, -1m, 500m, 64m, null);
            }
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                CollectionIdGenerator.Next(), asOfDay.AddHours(6), ServerId, ServerName, "SalesDb", 1, "SalesDb_data", "ROWS", 1100m, -1m, "D:\\", 500m, 0m);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 28, 1m, 30, ct);

        var file = Assert.Single(result.Files);
        Assert.Equal(1000m, file.CurrentUsedMb);
        Assert.Equal(StorageLimitKind.AllocatedSize, file.FirstLimit.Kind);
        Assert.Equal(1100m, file.FirstLimit.LimitUsedMb);
    }

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, OtherServerId, OtherServerName, ct);

        /* Days -59 to 0 before the as-of day, at 06:00 and 18:00 (the as-of instant is noon, so day 0's 18:00 sample is
           after it and the read takes day 0's 06:00 one). Used grows 10 MB a day, 5 MB each half day, so every sample
           sits on one line. 500 MB free on the volume. */
        var asOfDay = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
        for (var d = -59; d <= 0; d++)
        {
            foreach (var hour in new[] { 6, 18 })
            {
                var at = asOfDay.AddDays(d).AddHours(hour);
                var used = 1000m + 10m * d + (hour == 18 ? 5m : 0m) + 0.5m;
                await SeedFile(c, ct, ServerId, ServerName, at, 1, "SalesDb_data", "ROWS", used, used, -1m, 500m, 64m, null);
                await SeedFile(c, ct, ServerId, ServerName, at, 2, "SalesDb_log", "LOG", 50m, 200m, 2097152m, 500m, null, 10);
            }
        }
        /* The window edge, one file each: file 3's only row is exactly 60 days before the as-of instant, the window start,
           which is exclusive. File 4's only row is an hour later, inside. */
        var windowStart = DateTime.SpecifyKind(AsOf.AddDays(-60), DateTimeKind.Unspecified);
        await SeedFile(c, ct, ServerId, ServerName, windowStart, 3, "SalesDb_edge_out", "ROWS", 2m, 2m, -1m, 500m, 64m, null);
        await SeedFile(c, ct, ServerId, ServerName, windowStart.AddHours(1), 4, "SalesDb_edge_in", "ROWS", 3m, 3m, -1m, 500m, 64m, null);
        /* File 5: two rows a UTC midnight apart, the file renamed and moved to another volume between them, and not seen
           since, so it is missing from the latest collection. */
        await SeedFile(c, ct, ServerId, ServerName, asOfDay.AddDays(-3).AddHours(23).AddMinutes(59), 5, "SalesDb_moved_old", "ROWS", 7m, 7m, -1m, 500m, 64m, null, "E:\\");
        await SeedFile(c, ct, ServerId, ServerName, asOfDay.AddDays(-2).AddMinutes(1), 5, "SalesDb_moved", "ROWS", 8m, 8m, -1m, 500m, 64m, null, "F:\\");
        /* Day -1's last row is a failed used-space probe: no used size. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            CollectionIdGenerator.Next(), asOfDay.AddDays(-1).AddHours(20), ServerId, ServerName, "SalesDb", 1, "SalesDb_data", "ROWS", 995m, -1m, "D:\\", 500m);
        /* Day 0's 08:00 row is a failed probe too, and the newest row before the as-of instant. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            CollectionIdGenerator.Next(), asOfDay.AddHours(8), ServerId, ServerName, "SalesDb", 1, "SalesDb_data", "ROWS", 1000.5m, -1m, "D:\\", 500m);
        await SeedFile(c, ct, ServerId, ServerName, asOfDay.AddDays(-70), 1, "SalesDb_data", "ROWS", 1m, 1m, -1m, 500m, 64m, null);
        await SeedFile(c, ct, OtherServerId, OtherServerName, asOfDay.AddHours(6), 1, "SalesDb_data", "ROWS", 5m, 5m, -1m, 500m, 64m, null);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, total_size_mb, used_size_mb) VALUES ($1, $2, $3, $4, $5, NULL, $6, $7, $8)",
            CollectionIdGenerator.Next(), asOfDay.AddHours(6), ServerId, ServerName, "SalesDb", AzureSiblingDatabaseSize.FileName, 900m, 800m);
    }

    private static Task SeedFile(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, DateTime at, int fileId,
        string fileName, string type, decimal used, decimal total, decimal max, decimal volumeFree, decimal? autoGrowthMb,
        int? growthPct, string mount = "D:\\", string database = "SalesDb") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb, growth_pct) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::numeric, $15::integer)",
            CollectionIdGenerator.Next(), at, serverId, serverName, database, fileId, fileName, type, used, total, max, mount, volumeFree,
            (object?)autoGrowthMb ?? DBNull.Value, (object?)growthPct ?? DBNull.Value);
}
