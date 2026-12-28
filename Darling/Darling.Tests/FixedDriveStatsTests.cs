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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13309: where the fixed drive collector runs.</summary>
public sealed class FixedDriveStatsCollectorTests
{
    [Theory]
    [InlineData(13, "box", false)]
    [InlineData(0, "box", false)]
    [InlineData(14, "box", true)]
    [InlineData(17, "box", true)]
    [InlineData(16, "rds", false)]
    [InlineData(16, "cloudsql", false)]
    [InlineData(12, "azuredb", false)]
    [InlineData(17, "azuremi", false)]
    public void ItRunsOnlyOnSqlServer2017OrLater_OutsideTheCloudServices(int major, string host, bool runs)
    {
        var target = new CollectorTargetInfo
        {
            SqlMajorVersion = major,
            IsAwsRds = host == "rds",
            IsCloudSql = host == "cloudsql",
            IsAzureSqlDb = host == "azuredb",
            IsAzureManagedInstance = host == "azuremi",
        };

        Assert.Equal(runs, CollectorCatalog.AppliesTo(FixedDriveStatsCollector.Instance, target));
    }
}

/// <summary>#13309: the shared read over a real store. #1776 own-store: each test runs on its own scratch database.</summary>
[Collection("live-postgres")]
public sealed class FixedDriveReaderLiveTests
{
    private const int ServerId = -13309, OtherServerId = -13310;
    private static readonly DateTime Newest = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live fixed drive test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        }

        await body(connection, ct);
    }

    private static Task DriveAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime at, string path, decimal freeMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.fixed_drive_stats (collection_id, collection_time, server_id, server_name, drive_path, free_mb) VALUES ($1, $2, $3, 'fixed-drives', $4, $5)",
            CollectionIdGenerator.Next(), at, serverId, path, freeMb);

    private static Task FileAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime at, string volume, decimal totalMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, physical_name,
     total_size_mb, is_percent_growth, growth_pct, volume_mount_point, volume_total_mb, volume_free_mb)
VALUES ($1, $2, $3, 'fixed-drives', 'db', 1, 'ROWS', 'db', 'D:\data\db.mdf', 100, false, 0, $4, $5, 50)",
            CollectionIdGenerator.Next(), at, serverId, volume, totalMb);

    [Fact]
    public Task TheNewestRunIsRead_WithoutTheDrivesThatHoldFiles_LeastFreeFirst() => RunAsync(async (connection, ct) =>
    {
        /* An older run and an older size collection, neither of which may count. E: held files only in the older one. */
        await DriveAsync(connection, ct, ServerId, Newest.AddHours(-1), @"C:\", 9000m);
        await DriveAsync(connection, ct, ServerId, Newest.AddHours(-1), @"Z:\", 1m);
        await FileAsync(connection, ct, ServerId, Newest.AddHours(-1), @"E:\", 1000m);

        await DriveAsync(connection, ct, ServerId, Newest, @"E:\", 8000m);
        await DriveAsync(connection, ct, ServerId, Newest, @"C:\", 3072.5m);
        await DriveAsync(connection, ct, ServerId, Newest, @"D:\", 10m);
        await DriveAsync(connection, ct, ServerId, Newest, @"F:\", 20m);
        /* The case and the last backslash differ from the drive's own spelling. */
        await FileAsync(connection, ct, ServerId, Newest.AddMinutes(-5), "d:", 1000m);
        await FileAsync(connection, ct, ServerId, Newest.AddMinutes(-5), @"F:\", 1000m);
        /* A mount point below C: is another volume. */
        await FileAsync(connection, ct, ServerId, Newest.AddMinutes(-5), @"C:\mounts\data\", 1000m);
        /* Another server's C: holds files. */
        await FileAsync(connection, ct, OtherServerId, Newest, @"C:\", 1000m);

        var drives = await FixedDriveReader.ReadNewestAsync(connection, ServerId, 30, ct);

        Assert.Equal(new[] { @"C:\", @"E:\" }, drives.Select(d => d.DrivePath));
        Assert.Equal(new[] { 3072.5m, 8000m }, drives.Select(d => d.FreeMb));
        Assert.All(drives, d => Assert.Equal(DateTime.SpecifyKind(Newest, DateTimeKind.Utc), d.CollectionTimeUtc));
        Assert.All(drives, d => Assert.Equal(DateTimeKind.Utc, d.CollectionTimeUtc.Kind));
    });

    [Fact]
    public Task AServerWithNoSizeCollection_ListsNoDrive_AndOneWithNoRunListsNone() => RunAsync(async (connection, ct) =>
    {
        await DriveAsync(connection, ct, ServerId, Newest, @"C:\", 100m);

        /* Nothing says yet that C: holds no files. */
        Assert.Empty(await FixedDriveReader.ReadNewestAsync(connection, ServerId, 30, ct));

        await FileAsync(connection, ct, ServerId, Newest, @"D:\", 1000m);
        Assert.Equal(@"C:\", Assert.Single(await FixedDriveReader.ReadNewestAsync(connection, ServerId, 30, ct)).DrivePath);
        Assert.Empty(await FixedDriveReader.ReadNewestAsync(connection, OtherServerId, 30, ct));
    });
}
