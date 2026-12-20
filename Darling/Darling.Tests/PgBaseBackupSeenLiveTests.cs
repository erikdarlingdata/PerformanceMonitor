/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12190: <c>get_pg_server_config</c> against a migrated store carries <c>base_backup_seen</c> from the newest stored <c>pg_disk_usage</c> row, with the lower-bound wording, and
/// carries nothing when no row is stored (so a page without disk-usage history is unchanged). An older row without the element reads as not collected yet.
/// </summary>
[Collection("live-postgres")]
public sealed class PgBaseBackupSeenLiveTests
{
    private const int ServerId = -12190;
    private const string ServerName = "pg-12190-base-backup";

    [Fact]
    public async Task TheServerConfigRead_StatesTheBaseBackupAsALowerBound_AndStaysSilentWithNoDiskUsageRow()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the base backup round trip.");

        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var snapshot = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-3);
            using (var config = new NpgsqlCommand(
                """
                INSERT INTO collect.pg_server_config
                    (collection_id, collection_time, server_id, server_name, name, setting, source, boot_val, reset_val, sourceline, pending_restart)
                VALUES ($1, $2, $3, $4, 'work_mem', '4096', 'configuration file', '1024', '4096', 0, false)
                """, connection))
            {
                config.Parameters.AddWithValue(CollectionIdGenerator.Next());
                config.Parameters.AddWithValue(DarlingMcpTestData.Naive(snapshot));
                config.Parameters.AddWithValue(ServerId);
                config.Parameters.AddWithValue(ServerName);
                await config.ExecuteNonQueryAsync(ct);
            }

            var before = await DarlingMcpPgServerStateTools.GetPgServerConfig(postgres, ServerName, 50);
            Assert.DoesNotContain("base_backup_seen", before, StringComparison.Ordinal);

            /* An older row (no element), then the newest row with a backup file seen. The newest decides. */
            await InsertDiskUsageAsync(connection, ct, snapshot.AddMinutes(-5), "[{\"name\":\"pg_default\",\"bytes\":1000}]");
            var old = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgServerConfig(postgres, ServerName, 50)).RootElement;
            Assert.Equal("not_collected_yet", old.GetProperty("base_backup_seen").GetProperty("status").GetString());

            await InsertDiskUsageAsync(connection, ct, snapshot,
                "[{\"name\":\"pg_default\",\"bytes\":1000},{\"base_backup\":{\"readable\":true,\"name\":\"000000010000000000000003.00000028.backup\",\"modified\":\"2026-11-30T08:15:00Z\"}}]");
            var seen = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgServerConfig(postgres, ServerName, 50)).RootElement.GetProperty("base_backup_seen");
            Assert.Equal("seen", seen.GetProperty("status").GetString());
            Assert.Equal("000000010000000000000003.00000028.backup", seen.GetProperty("file").GetString());
            Assert.Contains("(lower bound)", seen.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Contains("A missing file proves nothing", seen.GetProperty("message").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteRowsAsync(cleanup, cleanupCt);
                using var servers = new NpgsqlCommand("DELETE FROM servers WHERE server_id = $1", cleanup);
                servers.Parameters.AddWithValue(ServerId);
                await servers.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    private static async Task InsertDiskUsageAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, string tablespaces)
    {
        using var insert = new NpgsqlCommand(
            """
            INSERT INTO collect.pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, tablespaces, tablespaces_readable)
            VALUES ($1, $2, $3, $4, 'on', $5, true)
            """, connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.Naive(at));
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(tablespaces);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "collect.pg_server_config", "collect.pg_disk_usage" })
        {
            using var cleanup = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = $1", connection);
            cleanup.Parameters.AddWithValue(ServerId);
            await cleanup.ExecuteNonQueryAsync(ct);
        }
    }
}
