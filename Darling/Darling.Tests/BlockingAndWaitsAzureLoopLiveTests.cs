/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The blocking snapshot and the waiting tasks of an Azure SQL Database server added without a database name (#13667).</summary>
[Collection("live-postgres")]
public sealed class BlockingAndWaitsAzureLoopLiveTests
{
    private const int LiveServerId = -1366716;

    [Theory]
    [InlineData("dmv_blocking_snapshot")]
    [InlineData("waiting_tasks")]
    public async Task OneRun_StoresEveryDatabaseButTheSeparatelyMonitoredOne(string collector)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live Azure blocking and waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var provider = new FakeAzureTargetProvider(database => database != "broken", database => Rows(collector, database));
            var runner = new DarlingCollectorRunner(
                postgres, new CollectorDeltaCalculator(), separatelyMonitoredDatabases: _ => new[] { "own" })
            {
                TargetProviderOverrideForTests = _ => provider,
                AzureDatabaseListOverrideForTests = (_, _) =>
                    Task.FromResult(new List<string> { "alpha", "broken", "beta", "master", "own" }),
            };
            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "t", Host = "h" },
                ConnectionString = "Server=azure;Database=master",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
                StorageName = "h",
                ServerId = LiveServerId,
            };

            var isBlocking = collector == "dmv_blocking_snapshot";
            var result = isBlocking
                ? await runner.RunAsync(DmvBlockingSnapshotCollector.Instance, server, ct)
                : await runner.RunAsync(WaitingTasksCollector.Instance, server, ct);

            var stored = new List<(string Name, DateTime At, int Loop)>();
            using (var command = new NpgsqlCommand(
                isBlocking
                    ? "SELECT database_name, collection_time, monitor_loop FROM collect.dmv_blocking_snapshots WHERE server_id = $1 AND blocking_spid = 82"
                    : "SELECT database_name, collection_time, 0 FROM collect.waiting_tasks WHERE server_id = $1 AND blocking_session_id = 82",
                connection))
            {
                command.CommandTimeout = 30;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = LiveServerId });
                using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    stored.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetInt32(2)));
                }
            }

            /* The failed database costs only its own rows, and the run names it. */
            Assert.Equal(new[] { "alpha", "beta", "master" }, stored.Select(r => r.Name).Order(StringComparer.Ordinal));
            Assert.Single(stored.Select(r => (r.At, r.Loop)).Distinct());
            Assert.Contains("broken", result.Note, StringComparison.Ordinal);
            Assert.DoesNotContain("own", provider.Opened.Select(o => o.InitialCatalog));

            if (isBlocking)
            {
                var partial = Assert.Single(SnapshotPassReach.For(collector)!.PartialPasses(LiveServerId));
                Assert.Equal(new[] { "broken" }, partial.Missed);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// The one row a collector's statement returns: session 82 blocks session 71 in every database. <c>master</c> gives no name, and the server
    /// spells <c>beta</c> in another case than the registration, as Azure SQL Database accepts.
    /// </summary>
    private static DataTable Rows(string collector, string database)
    {
        var table = new DataTable();
        object name = database == "master" ? DBNull.Value : database;
        object[] values = collector == "waiting_tasks"
            ? [(short)71, "LCK_M_X", 4500L, (short)82, name, DBNull.Value]
            :
            [
                database == "beta" ? "BETA" : name, 71, 0, DBNull.Value, 82, 0, DBNull.Value, 4500L, "X", "sleeping", "[dbo].[Orders]", "UPDATE", "BEGIN TRAN",
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
            ];
        foreach (var value in values)
        {
            table.Columns.Add(null, value is DBNull ? typeof(string) : value.GetType());
        }

        table.Rows.Add(values);
        return table;
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var id = LiveServerId.ToString(CultureInfo.InvariantCulture);
        foreach (var table in new[] { "collect.collector_state", "collect.dmv_blocking_snapshots", "collect.waiting_tasks", "collect.collection_log" })
        {
            using var command = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {id}", connection);
            command.CommandTimeout = 30;
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
