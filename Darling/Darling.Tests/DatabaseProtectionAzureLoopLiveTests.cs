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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13721: an Azure SQL Database server added without a database name lists every database in its newest capture.</summary>
[Collection("live-postgres")]
public sealed class DatabaseProtectionAzureLoopLiveTests
{
    private const int LiveServerId = -1372101;

    [Fact]
    public async Task EveryDatabase_IsStoredWithOneTime_AndReadFromTheNewestCapture()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var opens = new HashSet<string>(StringComparer.Ordinal) { "alpha", "beta", "master" };
            var provider = new FakeAzureTargetProvider(opens.Contains, Rows);
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator())
            {
                TargetProviderOverrideForTests = _ => provider,
                AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha", "beta", "master" }),
            };
            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "t", Host = "h" },
                ConnectionString = "Server=azure;Database=master",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
                StorageName = "h",
                ServerId = LiveServerId,
            };

            await runner.RunAsync(DatabaseProtectionCollector.Instance, server, ct);

            var stored = new List<(string Name, DateTime At, string Platform, string ErrorLog)>();
            using (var command = new NpgsqlCommand(
                "SELECT database_name, collection_time, platform, errorlog_state FROM collect.database_protection WHERE server_id = $1", connection))
            {
                command.CommandTimeout = 30;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = LiveServerId });
                using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    stored.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetString(2), reader.GetString(3)));
                }
            }

            Assert.Equal(new[] { "alpha", "beta", "master" }, stored.Select(r => r.Name).Order(StringComparer.Ordinal));
            Assert.Single(stored.Select(r => r.At).Distinct());

            /* A platform-managed row is never overdue, so a user database with no backup and no CHECKDB raises no alert. */
            Assert.All(stored, r => Assert.Equal(DatabaseProtectionCollector.PlatformManaged, r.Platform));
            Assert.All(stored, r => Assert.Equal(DatabaseProtectionCollector.ErrorLogNotApplicable, r.ErrorLog));

            /* The record of what the last query snapshot read is not this collector's: a pass that missed a database must not write to it. */
            opens.Remove("beta");
            await runner.RunAsync(DatabaseProtectionCollector.Instance, server, ct);
            Assert.Null(SnapshotPassReach.Shared.WhenNewestIsPartial(LiveServerId));
            Assert.Empty(SnapshotPassReach.Shared.PartialPasses(LiveServerId));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>The one row the collector's statement returns in <paramref name="database"/>: no backup, and CHECKDB never run.</summary>
    private static DataTable Rows(string database)
    {
        var table = new DataTable();
        table.Columns.Add("name", typeof(string));
        table.Columns.Add("state_desc", typeof(string));
        table.Columns.Add("recovery_model_desc", typeof(string));
        table.Columns.Add("create_date", typeof(DateTime));
        table.Columns.Add("replica_role", typeof(string));
        table.Columns.Add("last_good_checkdb_time", typeof(DateTime));
        table.Columns.Add("last_full", typeof(DateTime));
        table.Columns.Add("last_log", typeof(DateTime));
        table.Columns.Add("backups_readable", typeof(bool));
        table.Columns.Add("instance_name", typeof(string));
        table.Columns.Add("replica_allow_connections", typeof(string));
        table.Columns.Add("group_database_id", typeof(Guid));
        table.Rows.Add(
            database, "ONLINE", "FULL", new DateTime(2026, 1, 1), DBNull.Value, new DateTime(1900, 1, 1),
            DBNull.Value, DBNull.Value, true, DBNull.Value, DBNull.Value, DBNull.Value);
        return table;
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var id = LiveServerId.ToString(CultureInfo.InvariantCulture);
        foreach (var table in new[] { "collect.collector_state", "collect.database_protection", "collect.collection_log" })
        {
            using var command = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {id}", connection);
            command.CommandTimeout = 30;
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
