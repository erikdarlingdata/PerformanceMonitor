using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: two databases of an Azure SQL Database server use the same session ids at the same time. The alert's reads count two blocked
/// sessions there and one on every other engine, where a session id is unique on the server.
/// </summary>
/* #1776 own-store: every row is planted under one dedicated server id and deleted in cleanup. */
[Collection("live-postgres")]
public sealed class BlockingAlertSessionScopeLiveTests
{
    private const string ServerName = "darling-blocking-alert-session-scope";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly string[] Databases = ["ledger", "shop"];

    [Theory]
    [InlineData(5, "blocked_process_reports", "blocked_report_id", 2)]
    [InlineData(5, "dmv_blocking_snapshots", "collection_id", 2)]
    [InlineData(3, "blocked_process_reports", "blocked_report_id", 1)]
    [InlineData(3, "dmv_blocking_snapshots", "collection_id", 1)]
    public async Task TheSameSessionIdsInTwoDatabases_AreTwoWaitsOnlyOnAzureSqlDatabase(int edition, string table, string idColumn, int waits)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await Exec(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, sql_engine_edition, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 16, $3, now()::timestamp, now()::timestamp)", ct, ServerId, ServerName, edition);
            var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
            foreach (var database in Databases)
                await Exec(connection,
                    $"INSERT INTO {table} ({idColumn}, collection_time, server_id, server_name, event_time, database_name, wait_time_ms, blocking_spid, blocked_spid) VALUES ($1,$2,$3,$4,$2,$5,12000,60,82)",
                    ct, CollectionIdGenerator.Next(), at, ServerId, ServerName, database);

            var adapter = new DarlingAlertReadAdapter(postgres);
            var rows = await adapter.GetRecentBlockedProcessReportsAsync(ServerId.ToString(), 1, ct);
            Assert.Equal(waits, AlertContextBuilders.BlockingWaitRows(rows, []).Count);

            var current = await adapter.GetCurrentBlockingWaitAsync(ServerId.ToString(), ct);
            if (table == "dmv_blocking_snapshots")
            {
                Assert.Equal(waits, current!.BlockedSessionCount);
                Assert.Equal(waits * 12_000, current.TotalWaitMs);
                Assert.Equal(edition == 5 ? Databases : [], current.BlockedDatabases.Order(StringComparer.Ordinal));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// A session that waits for several blockers has one snapshot row per blocker, all with the same wait. It counts once. Its
    /// own thread wait (82 on 82) is longer and is no blocking.
    /// </summary>
    [Fact]
    public async Task ASessionWithSeveralBlockers_AddsItsWaitToTheTotalOnce()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
            foreach (var (blocked, blocking, waitMs) in new[] { (82, 60, 7_000L), (82, 61, 7_000L), (82, 62, 7_000L), (82, 82, 90_000L), (83, 60, 5_000L) })
                await Exec(connection,
                    "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, wait_time_ms, blocking_spid, blocked_spid) VALUES ($1,$2,$3,$4,$2,'shop',$5,$6,$7)",
                    ct, CollectionIdGenerator.Next(), at, ServerId, ServerName, waitMs, blocking, blocked);

            var current = await new DarlingAlertReadAdapter(postgres).GetCurrentBlockingWaitAsync(ServerId.ToString(), ct);
            Assert.Equal(12_000, current!.TotalWaitMs);
            Assert.Equal(2, current.BlockedSessionCount);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct, params object[] p)
    {
        using var cmd = new NpgsqlCommand(sql, c);
        foreach (var v in p) cmd.Parameters.AddWithValue(v);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM blocked_process_reports WHERE server_id = {ServerId}; " +
            $"DELETE FROM dmv_blocking_snapshots WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
