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

        /* The data file and the log, in file id order. The whole-database row and the other server are not read. */
        Assert.Equal(new[] { ("SalesDb", 1), ("SalesDb", 2) }, series.Select(s => (s.DatabaseName, s.FileId)).ToArray());
        var data = series[0];
        Assert.Equal("ROWS", data.FileTypeDesc);
        /* 60 days inside the window, one sample each, oldest first: the later of each past day's two, today's 06:00 (its
           18:00 is after the as-of instant), and never the row 70 days back. */
        Assert.Equal(60, data.Samples.Count);
        Assert.All(data.Samples.Take(59), s => Assert.Equal(18, s.CollectionTimeUtc.Hour));
        Assert.Equal(AsOf.Date.AddHours(6), data.Samples[^1].CollectionTimeUtc);
        Assert.True(data.Samples.Min(s => s.CollectionTimeUtc) > AsOf.AddDays(-60));
        Assert.Equal(1000.5m, data.Samples[^1].UsedSizeMb);

        var oneDb = await DarlingPerfCastStorageReader.GetFileSeriesAsync(dataSource, ServerId, "OtherDb", AsOf, 30, ct);
        Assert.Empty(oneDb);

        var result = await DarlingPerfCastStorageReader.ProjectAsync(dataSource, ServerId, null, AsOf, 90, 1m, 30, ct);
        var p = Assert.Single(result.Files);
        Assert.Equal(1, p.FileId);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        Assert.Equal(2, Assert.Single(result.LeftOut).FileId);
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
                await SeedFile(c, ct, ServerId, ServerName, at, 1, "SalesDb_data", "ROWS", used, used, -1m, 500m);
                await SeedFile(c, ct, ServerId, ServerName, at, 2, "SalesDb_log", "LOG", 50m, 200m, 2097152m, 500m);
            }
        }
        await SeedFile(c, ct, ServerId, ServerName, asOfDay.AddDays(-70), 1, "SalesDb_data", "ROWS", 1m, 1m, -1m, 500m);
        await SeedFile(c, ct, OtherServerId, OtherServerName, asOfDay.AddHours(6), 1, "SalesDb_data", "ROWS", 5m, 5m, -1m, 500m);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, total_size_mb, used_size_mb) VALUES ($1, $2, $3, $4, $5, NULL, $6, $7, $8)",
            CollectionIdGenerator.Next(), asOfDay.AddHours(6), ServerId, ServerName, "SalesDb", AzureSiblingDatabaseSize.FileName, 900m, 800m);
    }

    private static Task SeedFile(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, DateTime at, int fileId,
        string fileName, string type, decimal used, decimal total, decimal max, decimal volumeFree) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
            CollectionIdGenerator.Next(), at, serverId, serverName, "SalesDb", fileId, fileName, type, used, total, max, "D:\\", volumeFree);
}
