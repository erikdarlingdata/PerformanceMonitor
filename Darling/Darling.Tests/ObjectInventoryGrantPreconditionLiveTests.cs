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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10202 for object_inventory on Darling. A grant failure on the inventory read is stored as a PERMISSIONS run holding the sentence that
/// names the GRANT (the worker arm the index_object_stats test also covers), and <c>get_object_usage</c>, which lists the modules from
/// that inventory, answers <c>precondition</c> with the sentence instead of the <c>empty</c> that blames the database name.
/// </summary>
[Collection("live-postgres")]
public sealed class ObjectInventoryGrantPreconditionLiveTests
{
    /* #1776 own-store: every row is keyed by a distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -1020203;
    private const string Collector = "object_inventory";
    private const string ServerName = "inventory-grant-e2e";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AnInventoryGrantFailure_IsStoredAsPermissions_AndGetObjectUsageAnswersPrecondition()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live grant precondition test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);

            var grant = new AzureDatabaseGrantMissingException("Sales", "monitor_user", "monitor_login");
            var config = new MonitoredServer { Name = ServerName, Host = ServerName };
            var runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = "Server=tcp:grant-precondition,1433;Initial Catalog=master;Encrypt=True",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true },
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var server = new DarlingWorker.ServerLoopState { Config = config, Runtime = runtime };
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance,
                NullLoggerFactory.Instance,
                new McpRuntimeState(),
                new WebRuntimeState(),
                new MonitoredServerRegistryState(),
                new CollectorRuntimeState(),
                new WebTlsCertificateState(),
                new BaselineCache(),
                new ReadLatencyAccumulator())
            {
                StoreForTests = postgres,
                DispatchOverrideForTests = (_, _, _) => Task.FromException<CollectorRunResult>(grant),
            };

            var effective = StoreConfigProvider.ResolveSchedule(Collector, ServerId, worker.ScheduleOverridesForTest);
            await worker.RunOnLoadAsync(server, runner, Collector, ServerId, effective, ct);

            using (var command = new NpgsqlCommand(
                "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2", connection))
            {
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(Collector);
                await using var reader = await command.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("PERMISSIONS", reader.GetString(0));
                Assert.Equal(grant.Message, reader.GetString(1));
                Assert.False(await reader.ReadAsync(ct));
            }

            var usage = await DarlingMcpObjectUsageTools.GetObjectUsage(
                postgres, ServerName, "Sales", 90, false, 100, 0, DateTime.UtcNow, ct);
            using var answer = JsonDocument.Parse(usage);
            Assert.Equal("precondition", answer.RootElement.GetProperty("status").GetString());
            Assert.Contains(grant.Message, answer.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
