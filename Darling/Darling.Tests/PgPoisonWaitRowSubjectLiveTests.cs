using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;
namespace Darling.Tests;

/// <summary>#14637: every stored PostgreSQL Poison Wait row names its wait type for the mute form.</summary>
[Collection("live-postgres")]
public sealed class PgPoisonWaitRowSubjectLiveTests
{
    // #1776 own-store: ScratchPostgres mints a database of its own.
    private const string ServerName = "pgpoison-row-subject";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task ASentRow_AHeldRow_AndARowWithoutItsDetailRead_EachNameTheirWaitType()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL poison wait row test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "collect,config,public",
            }.ConnectionString);

            var config = new DarlingConfig();
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);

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
                StoreForTests = dataSource,
            };
            var flags = BindingFlags.NonPublic | BindingFlags.Instance;
            typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
            typeof(DarlingWorker).GetField("_historyStore", flags)!.SetValue(worker, history);
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePgPoisonWaitAsync", flags)!;

            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo(),
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var key = ServerId.ToString(CultureInfo.InvariantCulture);
            var snapshot = new AlertServerSnapshot(key, ServerName, true, null, null, false, false, null) { ServerId = ServerId };

            Task Pass() => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!;

            async Task SeedAsync(string waitEvent, int minutes)
            {
                for (var i = 0; i < minutes; i++)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.pg_wait_stats (collection_id, collection_time, server_id, server_name, wait_type, wait_event, delta_waits, delta_wait_time_us)
                          VALUES ($1, $2, $3, $4, 'IPC', $5, 1000, 144000000)",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-0.5 - i)), ServerId, ServerName, waitEvent);
                }
            }

            async Task<List<string?>> WaitTypesAsync(string subject)
            {
                var found = new List<string?>();
                await using var command = new NpgsqlCommand(
                    "SELECT detail_text FROM config.config_alert_log WHERE server_id = $1 AND detail_text LIKE '%' || $2 || '%'", connection);
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(subject);
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var row = new AlertMuteContext();
                    row.PopulateFromDetailText(reader.GetString(0), PostgresAlertEvaluator.PoisonWaitMetric);
                    found.Add(row.WaitType);
                }

                return found;
            }

            /* 20 minutes over the bar pages, 8 minutes is held. */
            await SeedAsync("BtreePage", 20);
            await SeedAsync("BufferIo", 8);
            await Pass();
            var first = await WaitTypesAsync("IPC:");
            Assert.Equal(["IPC:BtreePage", "IPC:BufferIo"], first.OrderBy(w => w, StringComparer.Ordinal));

            /* The held event reaches two windows, and its detail read has no table to read. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.config_alert_log WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.pg_wait_sampling RENAME TO pg_wait_sampling_gone");
            await SeedAsync("BufferIo", 20);
            await Pass();
            Assert.Equal("IPC:BufferIo", Assert.Single(await WaitTypesAsync("IPC:BufferIo")));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
