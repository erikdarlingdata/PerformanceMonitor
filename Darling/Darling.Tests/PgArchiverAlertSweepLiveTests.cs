/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12096 on a live store: the WAL archiving page through the whole PostgreSQL alert sweep. The sweep runs every 30 seconds and the collector every five
/// minutes, so a page is about one pair of snapshots: it goes out once whatever the cooldown, and again only when a newer snapshot still shows the failure.
/// A <c>.ready</c> backlog pages only once it holds on two snapshots in a row.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgArchiverAlertSweepLiveTests
{
    private const string ServerName = "walarch-sweep";
    private const int ServerId = 912096;
    private const string Metric = PostgresAlertEvaluator.WalArchivingMetric;

    private sealed class Sweeper
    {
        public required DarlingWorker Worker { get; init; }
        public required Func<Task> Sweep { get; init; }
    }

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }

        public Sweeper Start()
        {
            var config = new DarlingConfig();
            config.Webhooks.GenericUrl = Endpoint.Url;
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(Source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
                new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
            {
                StoreForTests = Source,
            };
            var flags = BindingFlags.NonPublic | BindingFlags.Instance;
            typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo(),
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            var ct = Ct;
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
            return new Sweeper
            {
                Worker = worker,
                Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
            };
        }

        /// <summary>One stored five-minute snapshot of a server that archives: the archiver's failure count and the <c>.ready</c> files waiting, at the time stated.</summary>
        public async Task InsertAsync(DateTime at, long failedCount, long readyFiles) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, archived_count, failed_count, archive_ready_files, archive_status_readable)
VALUES ($1, $2, 912096, 'walarch-sweep', 'on', 1000, $3, $4, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), failedCount, readyFiles);

        public async Task<int> PagesAsync()
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }

        /// <summary>Ends every cooldown the sweep holds, as the passing of the cooldown does, without waiting for it.</summary>
        public static void CooldownsHavePassed(DarlingWorker worker)
        {
            var stamps = (ConcurrentDictionary<string, DateTime>)typeof(DarlingWorker)
                .GetField("_lastPostgresAlert", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(worker)!;
            foreach (var key in stamps.Keys)
            {
                stamps[key] = DateTime.UtcNow.AddHours(-2);
            }
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the archiver alert sweep tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();
        await body(new Harness { Source = source, Connection = connection, Endpoint = endpoint, Ct = ct });
    }

    [Fact]
    public async Task AFailingArchiver_PagesOncePerSnapshotPair_NotAtEveryCooldownExpiry_AndAgainOnANewerSnapshotThatStillFails()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.InsertAsync(now.AddMinutes(-9), failedCount: 0, readyFiles: 5);
            await h.InsertAsync(now.AddMinutes(-4), failedCount: 3, readyFiles: 5);
            var sweeper = h.Start();

            await sweeper.Sweep();
            Assert.Equal(1, await h.PagesAsync());

            /* Two more sweeps with the cooldown over, as a cooldown under five minutes leaves it: the same pair comes back and is not paged again. */
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Assert.Equal(1, await h.PagesAsync());

            /* The next snapshot shows more failures: it pages again. */
            await h.InsertAsync(now.AddMinutes(-1), failedCount: 5, readyFiles: 5);
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Assert.Equal(2, await h.PagesAsync());
        });
    }

    [Fact]
    public async Task ABacklogBurst_DoesNotPage_AndABacklogThatHoldsOnTwoSnapshotsDoes()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.InsertAsync(now.AddMinutes(-12), failedCount: 0, readyFiles: 5);
            await h.InsertAsync(now.AddMinutes(-7), failedCount: 0, readyFiles: 150);
            var sweeper = h.Start();

            /* One snapshot over the line after a quiet one is a write burst that may drain by the next snapshot. */
            await sweeper.Sweep();
            Assert.Equal(0, await h.PagesAsync());

            /* The next snapshot is still over the line: the backlog holds, so it pages. */
            await h.InsertAsync(now.AddMinutes(-2), failedCount: 0, readyFiles: 160);
            await sweeper.Sweep();
            Assert.Equal(1, await h.PagesAsync());
        });
    }
}
