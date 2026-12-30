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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9879, end to end on a real store: while the query history relation is locked, the query-history families wait on it
/// and hold slots of the family gate until the family deadline (as do the performance counters, locked too so four reads hold the four slots). The cheap families still start and run, because the gate
/// hands out its slots to them first. The test holds the lock itself and fires nothing on a clock: the pass ends at its
/// own family budget, and the lock is released after it returns.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalyzeServerLightFamiliesFirstLiveTests
{
    private const string ServerName = "darling-analyze-light-families-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    /* The cheap families the pass listed after the slow ones, which never started before the fix. */
    private static readonly string[] LightFamilies =
        [CollectionFailure.FamilyOf("CollectTraceFlagFactsAsync"), CollectionFailure.FamilyOf("CollectServerPropertiesFactsAsync"),
         CollectionFailure.FamilyOf("CollectDiskSpaceFactsAsync"), CollectionFailure.FamilyOf("CollectSessionFactsAsync")];

    [Fact]
    public async Task WhileTheQueryHistoryIsLocked_TheCheapFamiliesStillRun_UnderTheFamilyBudget()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live light-families test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        using var locker = new NpgsqlConnection(cs);
        NpgsqlTransaction? lockTransaction = null;

        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.UtcNow;
            await PlantWaitAsync(connection, Naive(now.AddHours(-30)), ct);
            for (var minutesAgo = 240; minutesAgo >= 0; minutesAgo -= 15)
                await PlantWaitAsync(connection, Naive(now.AddMinutes(-minutesAgo)), ct);

            await locker.OpenAsync(ct);
            lockTransaction = await locker.BeginTransactionAsync(ct);
            /* The query history and the performance counters: the query-history families and the counter family each wait on
               one, so four reads hold the gate's four slots, the way the slow reads of a large store do. */
            using (var lockCommand = new NpgsqlCommand(
                "LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE; LOCK TABLE collect.perfmon_stats IN ACCESS EXCLUSIVE MODE", locker, lockTransaction))
                await lockCommand.ExecuteNonQueryAsync(ct);

            var service = new DarlingAnalysisService(postgres) { OnDemandFamilyBudget = TimeSpan.FromSeconds(8) };
            var pass = DarlingMcpTools.AnalyzeServer(service, postgres, ServerName);

            /* Go on only once a read is waiting on the lock, so the slow families hold their slots. The bound only turns a
               lock that never gets a waiter into a failure. */
            using var waitLimit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            waitLimit.CancelAfter(TimeSpan.FromSeconds(60));
            while (!await AReadIsWaitingAsync(connection, "collect.query_stats", waitLimit.Token)
                   || !await AReadIsWaitingAsync(connection, "collect.perfmon_stats", waitLimit.Token))
                await Task.Delay(50, waitLimit.Token);

            await pass.WaitAsync(TimeSpan.FromSeconds(60), ct);
            await lockTransaction.RollbackAsync(ct);

            var leftOut = service.LastFamiliesLeftOutForTime;
            Assert.Contains(CollectionFailure.FamilyOf("CollectQueryStatsFactsAsync"), leftOut);
            Assert.Contains(CollectionFailure.FamilyOf("CollectPerfmonFactsAsync"), leftOut);
            Assert.All(LightFamilies, family => Assert.DoesNotContain(family, leftOut));

            bodySucceeded = true;
        }
        finally
        {
            if (lockTransaction is not null && locker.State == System.Data.ConnectionState.Open)
                await lockTransaction.DisposeAsync();
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task<bool> AReadIsWaitingAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND NOT granted AND locktype = 'relation' AND relation = $1::regclass)", connection);
        command.Parameters.AddWithValue(relation);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task RegisterServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, 15, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(Naive(DateTime.UtcNow));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantWaitAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'FB9879_BENIGN_WAIT', 50, 100)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM wait_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM collect.analysis_collection_caveats WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
