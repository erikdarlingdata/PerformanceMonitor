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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12190: the disk usage statement, run as a login that may not list the server's directories. PostgreSQL checks EXECUTE on a function when the plan starts, so a
/// directory listing behind a one-time filter still raised 42501 and no row was stored at all: not the archiver counters, not the directory flags, not the base backup
/// caveat. Each listing now runs only when the login holds the privilege, and a denied one is NULL with its readable flag false.
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class PgDiskUsageDeniedLoginLiveTests
{
    private const string Password = "DiskUsageDenied12190Pw";

    [Fact]
    public async Task TheCollectorQuery_AsALoginWithNoDirectoryGrants_StoresTheRowWithEveryDirectoryUnmeasured()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the disk usage live tests.");
        var ct = TestContext.Current.CancellationToken;
        var login = "disk_denied_" + Guid.NewGuid().ToString("N")[..8];
        var bodySucceeded = false;
        try
        {
            await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true);
            await using (var admin = new NpgsqlConnection(scratch.ConnectionString))
            {
                await admin.OpenAsync(ct);
                await ExecAsync(admin, $"CREATE ROLE {login} LOGIN NOSUPERUSER PASSWORD '{Password}'", ct);
            }

            var row = await CollectAsync(scratch, login, ct);

            Assert.False(string.IsNullOrEmpty(row.ArchiveMode));
            Assert.NotNull(row.ArchivedCount);
            Assert.Equal(false, row.WalReadable);
            Assert.Null(row.WalDirBytes);
            Assert.Null(row.WalDirFiles);
            Assert.Equal(false, row.ArchiveStatusReadable);
            Assert.Null(row.ArchiveReadyFiles);
            Assert.Equal(false, row.TempReadable);
            Assert.Null(row.TempDirBytes);
            Assert.Equal(false, row.LogReadable);
            Assert.Null(row.LogDirBytes);
            Assert.Equal(false, row.TablespacesReadable);

            var seen = PgBaseBackupSeen.Read(PgDiskUsageCollector.WithBaseBackup(null, row.BaseBackup));
            Assert.Equal(PgBaseBackupSeen.Kind.Unreadable, seen.Kind);
            Assert.Contains("pg_monitor", PgBaseBackupSeen.Describe(seen), StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(baseConnectionString!, bodySucceeded, (cleanup, _) => ExecAsync(cleanup, $"DROP ROLE IF EXISTS {login}", CancellationToken.None));
        }
    }

    /// <summary>A login granted one directory function reads that directory and nothing else: each listing is guarded on its own function.</summary>
    [Fact]
    public async Task TheCollectorQuery_AsALoginThatMayListOnlyPgWal_MeasuresPgWalAndLeavesTheRestUnmeasured()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the disk usage live tests.");
        var ct = TestContext.Current.CancellationToken;
        var login = "disk_wal_only_" + Guid.NewGuid().ToString("N")[..8];
        var bodySucceeded = false;
        try
        {
            await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true);
            await using (var admin = new NpgsqlConnection(scratch.ConnectionString))
            {
                await admin.OpenAsync(ct);
                await ExecAsync(admin, $"CREATE ROLE {login} LOGIN NOSUPERUSER PASSWORD '{Password}'", ct);
                await ExecAsync(admin, $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_waldir() TO {login}", ct);
            }

            var row = await CollectAsync(scratch, login, ct);

            Assert.Equal(true, row.WalReadable);
            Assert.True(row.WalDirBytes > 0);
            Assert.True(row.WalDirFiles >= 1);
            Assert.Equal(false, row.ArchiveStatusReadable);
            Assert.Null(row.ArchiveReadyFiles);
            Assert.Equal(false, row.TempReadable);
            Assert.Null(row.TempDirBytes);
            Assert.Equal(false, row.LogReadable);
            Assert.Null(row.LogDirBytes);
            Assert.NotEqual(PgBaseBackupSeen.Kind.Unreadable, PgBaseBackupSeen.Read(PgDiskUsageCollector.WithBaseBackup(null, row.BaseBackup)).Kind);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(baseConnectionString!, bodySucceeded, (cleanup, _) => ExecAsync(cleanup, $"DROP ROLE IF EXISTS {login}", CancellationToken.None));
        }
    }

    private static async Task<PgDiskUsageCollector.Row> CollectAsync(ScratchPostgres scratch, string login, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = login, Password = Password, Pooling = false }.ConnectionString;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(PgDiskUsageCollector.QueryText, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var context = new CollectorContext
        {
            CollectionTime = DateTime.UtcNow, ServerId = 912_040, ServerName = "pg-disk-usage-denied", Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { PostgresMajorVersion = 17 },
        };
        return Assert.Single(await PgDiskUsageCollector.Instance.ReadAsync(reader, context, ct));
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
