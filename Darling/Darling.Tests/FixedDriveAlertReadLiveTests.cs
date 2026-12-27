/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13309: the volume read of the alert pass, with the fixed drives that hold no database files.</summary>
[Collection("live-postgres")]
public sealed class FixedDriveAlertReadLiveTests
{
    private const int Server = 13309;

    [Fact]
    public async Task TheVolumeRead_AddsTheDrivesWithoutFiles_AndSurvivesAFailedDriveRead()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the live fixed drive read test.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        await using var dataSource = NpgsqlDataSource.Create(connectionString);

        var key = Server.ToString(CultureInfo.InvariantCulture);
        /* Within the hour that a read of an empty server looks back (NewestRowFloor). Whole seconds, as the store keeps microseconds. */
        var now = DateTime.UtcNow.AddMinutes(-10);
        var at = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Unspecified);

        var adapter = new DarlingAlertReadAdapter(dataSource);
        await InsertDriveAsync(connection, at.AddMinutes(1), @"C:\", 3072m, ct);
        await InsertDriveAsync(connection, at.AddMinutes(1), @"d:", 51200m, ct);
        /* No size collection yet, so nothing says which drive holds database files. */
        Assert.Empty(await adapter.GetVolumeFreeSpaceAsync(key, ct));

        await InsertVolumeAsync(connection, at, Server, ct);
        var volumes = await adapter.GetVolumeFreeSpaceAsync(key, ct);
        Assert.Equal([@"C:\", @"D:\"], volumes.Select(v => v.MountPoint).Order(StringComparer.Ordinal));
        var drive = volumes.Single(v => v.MountPoint == @"C:\");
        Assert.True(drive.SizeUnknown);
        Assert.Equal(3, drive.FreeGb);
        Assert.Equal(DateTime.SpecifyKind(at.AddMinutes(1), DateTimeKind.Utc), drive.NewestSampleUtc);
        Assert.Equal(50, volumes.Single(v => v.MountPoint == @"D:\").FreePercent);

        /* A newer run of the drives alone: they have a floor of their own, or none. */
        await InsertDriveAsync(connection, at.AddMinutes(61), @"C:\", 2048m, ct);
        Assert.Equal(2, (await adapter.GetVolumeFreeSpaceAsync(key, ct)).Single(v => v.SizeUnknown).FreeGb);

        /* A server whose drives were last read days before its volumes: that run says nothing about now. */
        const int stopped = Server + 1;
        await InsertDriveAsync(connection, at.AddDays(-3), @"C:\", 1024m, ct, stopped);
        await InsertVolumeAsync(connection, at, stopped, ct);
        Assert.Equal(@"D:\", Assert.Single(await adapter.GetVolumeFreeSpaceAsync(stopped.ToString(CultureInfo.InvariantCulture), ct)).MountPoint);

        /* The drive read fails: this process keeps the drive it last read, a new one still gets the volumes. */
        await ExecAsync(connection, "DROP TABLE fixed_drive_stats", ct);
        var kept = await adapter.GetVolumeFreeSpaceAsync(key, ct);
        Assert.Equal([@"C:\", @"D:\"], kept.Select(v => v.MountPoint).Order(StringComparer.Ordinal));
        Assert.Equal(@"D:\", Assert.Single(await new DarlingAlertReadAdapter(dataSource).GetVolumeFreeSpaceAsync(key, ct)).MountPoint);
    }

    private static Task InsertDriveAsync(NpgsqlConnection connection, DateTime at, string path, decimal freeMb, CancellationToken ct, int server = Server) =>
        ExecAsync(connection, @"
INSERT INTO fixed_drive_stats (collection_id, collection_time, server_id, server_name, drive_path, free_mb)
VALUES ($1, $2, $3, 'sentinel', $4, $5)", ct, at.Ticks, at, server, path, freeMb);

    private static Task InsertVolumeAsync(NpgsqlConnection connection, DateTime at, int server, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, volume_mount_point, volume_total_mb, volume_free_mb)
VALUES (1, $1, $2, 'sentinel', 'D:\', 102400, 51200)", ct, at, server);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
