using System;
using System.Collections.Concurrent;
using System.Globalization;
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

/// <summary>
/// #3653: the PostgreSQL host announces "Poison Waits Cleared" only over an observed window, one with a logged collector run
/// or a stored row in it. Collector silence holds the standing alert. Drives <c>EvaluatePgPoisonWaitAsync</c> itself. The SQL
/// Server engine's same rule is <c>AlertEngineTests.PoisonWait_HoldsOnAnEmptyRead_AndClearsOnlyOnAnObservedQuietWindow</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgPoisonWaitClearWorkerLiveTests
{
    // #1776 own-store: ScratchPostgres mints a database of its own.
    private const string ServerName = "pgpoison-clear-worker";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task AStandingAlert_HoldsOverAnUnobservedWindow_AndClearsOnceOverAnObservedQuietOne()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL poison wait clear test.");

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
            var standing = (ConcurrentDictionary<string, bool>)
                typeof(DarlingWorker).GetField("_activePgPoisonWaitAlert", flags)!.GetValue(worker)!;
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
            var subject = $"{key}|{PostgresAlertEvaluator.PoisonWaitMetric}|IPC:BtreePage";
            standing[subject] = true;

            Task Pass() => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!;

            async Task<long> HistoryRowsAsync()
            {
                await using var command = new NpgsqlCommand("SELECT count(*) FROM config.config_alert_log WHERE server_id = $1", connection);
                command.Parameters.AddWithValue(ServerId);
                return (long)(await command.ExecuteScalarAsync(ct))!;
            }

            /* No collector run logged and no row stored: nothing was looked at, so nothing cleared. */
            await Pass();

            Assert.True(standing[subject], "an unobserved window cleared a standing poison wait alert");
            Assert.Equal(0, await HistoryRowsAsync());

            /* One logged run that stored no row: the collector looked and the server was quiet. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'pg_wait_stats', $4, 12, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-1)));
            await Pass();
            await Pass();

            Assert.False(standing[subject]);
            Assert.Equal(1, await HistoryRowsAsync());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
