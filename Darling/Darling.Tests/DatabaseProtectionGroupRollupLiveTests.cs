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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #10163 on a real store: a backup is recorded only in the msdb of the replica that took it, so the primary of an Availability Group database is judged on
/// the newest full and log backup of any monitored replica of the same group. Two servers are registered, one is the primary and one the secondary, and the
/// reads that feed <see cref="DatabaseProtectionBands"/> (the tool, the per-server reader and the fleet read) are asked what the primary's log backup is.
/// </summary>
[Collection("live-postgres")]
public sealed class DatabaseProtectionGroupRollupLiveTests
{
    private const string PrimaryName = "rollup-primary";
    private const string SecondaryName = "rollup-secondary";
    private static readonly int PrimaryId = ServerIdHelper.GetDeterministicHashCode(PrimaryName);
    private static readonly int SecondaryId = ServerIdHelper.GetDeterministicHashCode(SecondaryName);
    private static readonly Guid Group = new("6f2a1c3e-0b6d-4f0e-9a54-3c1d2e7b8a90");
    private static readonly Guid OtherGroup = new("0d3f5b71-8a42-4c6e-b1f9-52e7a4c8d630");

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Row(
        string Name, string Role, Guid? GroupId, TimeSpan? FullAgo = null, string FullState = "recorded", TimeSpan? LogAgo = null, string LogState = "recorded");

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live database protection tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, PrimaryId, PrimaryName, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, SecondaryId, SecondaryName, ct);
                await seed(connection, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task InsertAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, Row r)
    {
        DateTime? Ago(TimeSpan? span) => span is { } v ? DarlingMcpTestData.Naive(at - v) : null;
        return DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.database_protection
(collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, replica_role, platform,
 last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state, group_database_id)
VALUES ($1,$2,$3,$4,$5,'ONLINE','FULL',$6,$7,'native',$8,'checked',$9,$10,$11,$12,$13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, r.Name, Ago(TimeSpan.FromDays(400)), r.Role,
            Ago(TimeSpan.FromDays(3)), Ago(r.FullAgo), r.FullState, Ago(r.LogAgo), r.LogState, r.GroupId);
    }

    private static async Task<JsonElement> DatabaseAsync(NpgsqlDataSource postgres, CancellationToken ct, string server, string database, int hoursBack = 24)
    {
        var root = JsonDocument.Parse(await DarlingMcpDatabaseProtectionTools.GetDatabaseProtection(postgres, server, hoursBack, null, false, ct)).RootElement;
        return root.GetProperty("databases").EnumerateArray().Single(d => d.GetProperty("database").GetString() == database);
    }

    private static string LogState(JsonElement database) => database.GetProperty("log_backup").GetProperty("state").GetString()!;

    private static async Task<bool> FleetFlagsLogBackupAsync(NpgsqlDataSource postgres, DateTime now, string database, CancellationToken ct)
    {
        var overdue = await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, now, ct);
        return overdue.TryGetValue(PrimaryId, out var items) && items.Any(i => i.Kind == DatabaseProtectionBands.KindLogBackup && i.Database == database);
    }

    [Fact]
    public async Task APrimaryWithNoLogBackupOfItsOwn_IsJudgedOnTheSecondarysRecentOne()
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        var day = TimeSpan.FromDays(1);
        await WithStoreAsync(async (connection, ct) =>
        {
            /* Sales: the log backups run on the secondary. Stock: the primary's own is the newer one. */
            await InsertAsync(connection, ct, PrimaryId, PrimaryName, at, new Row("Sales", "PRIMARY", Group, FullAgo: day, LogState: "none_in_window"));
            await InsertAsync(connection, ct, SecondaryId, SecondaryName, at, new Row("Sales", "SECONDARY", Group, FullAgo: day, LogAgo: TimeSpan.FromMinutes(10)));
            await InsertAsync(connection, ct, PrimaryId, PrimaryName, at, new Row("Stock", "PRIMARY", OtherGroup, FullAgo: day, LogAgo: TimeSpan.FromMinutes(5)));
            await InsertAsync(connection, ct, SecondaryId, SecondaryName, at, new Row("Stock", "SECONDARY", OtherGroup, FullAgo: day, LogAgo: 2 * day));
        }, async (postgres, ct) =>
        {
            var sales = await DatabaseAsync(postgres, ct, PrimaryName, "Sales");
            Assert.Equal("ok", LogState(sales));
            Assert.False(sales.GetProperty("log_backup").GetProperty("overdue").GetBoolean());
            Assert.Equal(10, sales.GetProperty("log_backup").GetProperty("age_minutes").GetInt64());

            var stock = await DatabaseAsync(postgres, ct, PrimaryName, "Stock");
            Assert.Equal("ok", LogState(stock));
            Assert.Equal(5, stock.GetProperty("log_backup").GetProperty("age_minutes").GetInt64());

            /* The secondary is still not judged on its backups: the AG database is judged once, on the primary. */
            Assert.Equal("excluded", LogState(await DatabaseAsync(postgres, ct, SecondaryName, "Sales")));

            /* The reader the Viewer chip and the alerts call, and the fleet read, see the same times. */
            var read = await DarlingDatabaseProtectionReader.ReadAsync(postgres, PrimaryId, at.AddHours(-1), at.AddHours(1), cancellationToken: ct);
            Assert.Equal(DatabaseProtectionCollector.BackupRecorded, read.Databases.Single(d => d.DatabaseName == "Sales").LogBackupState);
            Assert.DoesNotContain(DatabaseProtectionBands.OverdueFacts(read.Databases, at), o => o.Kind == DatabaseProtectionBands.KindLogBackup);
            Assert.False(await FleetFlagsLogBackupAsync(postgres, DateTime.UtcNow, "Sales", ct));
        });
    }

    [Fact]
    public async Task WhenEveryReplicasLogBackupIsOld_ThePrimaryBandsOverdueOnTheNewestOne()
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        var day = TimeSpan.FromDays(1);
        await WithStoreAsync(async (connection, ct) =>
        {
            await InsertAsync(connection, ct, PrimaryId, PrimaryName, at, new Row("Sales", "PRIMARY", Group, FullAgo: day, LogAgo: 5 * day));
            await InsertAsync(connection, ct, SecondaryId, SecondaryName, at, new Row("Sales", "SECONDARY", Group, FullAgo: day, LogAgo: 2 * day));
        }, async (postgres, ct) =>
        {
            var log = (await DatabaseAsync(postgres, ct, PrimaryName, "Sales")).GetProperty("log_backup");
            Assert.Equal("overdue", log.GetProperty("state").GetString());
            Assert.True(log.GetProperty("overdue").GetBoolean());
            Assert.Equal(2 * 1440, log.GetProperty("age_minutes").GetInt64());
            Assert.True(await FleetFlagsLogBackupAsync(postgres, DateTime.UtcNow, "Sales", ct));
        });
    }

    [Fact]
    public async Task ADatabaseWithNoGroupId_IsJudgedOnItsOwnBackupsAlone()
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        var day = TimeSpan.FromDays(1);
        await WithStoreAsync(async (connection, ct) =>
        {
            /* The same name on two servers, neither in a group: one server's backup says nothing about the other's, and a NULL group id never matches another NULL. */
            await InsertAsync(connection, ct, PrimaryId, PrimaryName, at, new Row("Sales", "PRIMARY", null, FullAgo: day, LogState: "none_in_window"));
            await InsertAsync(connection, ct, SecondaryId, SecondaryName, at, new Row("Sales", "SECONDARY", null, FullAgo: day, LogAgo: TimeSpan.FromMinutes(10)));
        }, async (postgres, ct) =>
        {
            var log = (await DatabaseAsync(postgres, ct, PrimaryName, "Sales")).GetProperty("log_backup");
            Assert.Equal("none_in_window", log.GetProperty("state").GetString());
            Assert.True(log.GetProperty("overdue").GetBoolean());
            Assert.True(await FleetFlagsLogBackupAsync(postgres, DateTime.UtcNow, "Sales", ct));
        });
    }

    [Fact]
    public async Task AReplicaWhoseNewestSampleIsStale_AddsNothing()
    {
        var now = DateTime.UtcNow;
        var day = TimeSpan.FromDays(1);
        await WithStoreAsync(async (connection, ct) =>
        {
            /* The secondary's newest sample is five hours old: outside the tool's one-hour window below and the fleet read's three-hour mark. */
            await InsertAsync(connection, ct, PrimaryId, PrimaryName, now.AddMinutes(-5), new Row("Sales", "PRIMARY", Group, FullAgo: day, LogState: "none_in_window"));
            await InsertAsync(connection, ct, SecondaryId, SecondaryName, now.AddHours(-5), new Row("Sales", "SECONDARY", Group, FullAgo: day, LogAgo: TimeSpan.FromMinutes(10)));
        }, async (postgres, ct) =>
        {
            var log = (await DatabaseAsync(postgres, ct, PrimaryName, "Sales", hoursBack: 1)).GetProperty("log_backup");
            Assert.Equal("none_in_window", log.GetProperty("state").GetString());
            Assert.True(await FleetFlagsLogBackupAsync(postgres, now, "Sales", ct));
        });
    }
}
