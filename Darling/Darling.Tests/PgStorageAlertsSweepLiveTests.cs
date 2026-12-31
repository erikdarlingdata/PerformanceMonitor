/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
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
/// #12274 on a live store: the low storage alert through the whole PostgreSQL alert sweep, reading what the collectors stored.
/// The page on the third collection under the bars, the cleared notice after two, the managed (RDS and Aurora) sources, the freeze when system_stats is missing, and the shared excluded-volumes list.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgStorageAlertsSweepLiveTests
{
    private const string ServerName = "storage-sweep";
    private const int ServerId = 912276;

    private const long Gb = 1024L * 1024 * 1024;

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }
        public required DarlingWorker Worker { get; set; }
        public required Func<Task> Sweep { get; set; }

        /// <summary>One <c>pg_host_stats</c> row: the data directory's volume (100 GB) with <paramref name="dataFreeGb"/> free, and the other mounts as the <c>disks</c> list.</summary>
        public async Task HostAsync(DateTime at, double dataFreeGb, string? disks = null) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes, disks)
VALUES ($1, $2, $3, $4, 10, 8, '/data', $5, $6, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName,
                (long)(100 * Gb), (long)((100 - dataFreeGb) * Gb), (long)(dataFreeGb * Gb), (object?)disks ?? DBNull.Value);

        /// <summary>One collection of a self-hosted target: its host row, then one sweep.</summary>
        public async Task ObserveHostAsync(DateTime at, double dataFreeGb, string? disks = null)
        {
            await HostAsync(at, dataFreeGb, disks);
            await Sweep();
        }

        /// <summary>One stored instance signal (CloudWatch datapoint or a synthetic size row), at the collection's time.</summary>
        public async Task SignalAsync(DateTime at, string sourceId, string metricName, double bytes) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
VALUES ($1, $2, $3, $4, $2, $5, $6, $7, 'bytes')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, sourceId, metricName, bytes);

        /// <summary>One collection of a managed target: the free-space point, then one sweep.</summary>
        public async Task ObserveManagedAsync(DateTime at, string sourceId, string freeMetric, double freeGb)
        {
            await SignalAsync(at, sourceId, freeMetric, freeGb * Gb);
            await Sweep();
        }

        public async Task CollectorRanAsync(string collector, string status, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, $4, $5, 12, $6, 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(at), status);

        public async Task<int> RowsAsync(string metricOrTitle)
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metricOrTitle);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body, Action<DarlingConfig>? configure = null)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the storage alert sweep tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();

        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = endpoint.Url;
        configure?.Invoke(config);
        var settings = new DarlingAlertSettings(config);
        var history = new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
        var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };
        var flags = BindingFlags.NonPublic | BindingFlags.Instance;
        typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
        typeof(DarlingWorker).GetField("_historyStore", flags)!.SetValue(worker, history);
        var runtime = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo(),
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
        var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
        await body(new Harness
        {
            Source = source, Connection = connection, Endpoint = endpoint, Ct = ct, Worker = worker,
            Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
        });
    }

    private const string Metric = PostgresAlertEvaluator.StorageLowMetric;
    private const string Cleared = PostgresAlertEvaluator.StorageLowClearedTitle;

    private static string Disks(params (string Mount, string Fs, long TotalGb, long FreeGb)[] mounts) =>
        System.Text.Json.JsonSerializer.Serialize(mounts.Select(m => new System.Collections.Generic.Dictionary<string, object>
        {
            ["mount"] = m.Mount, ["fs_type"] = m.Fs, ["total_bytes"] = m.TotalGb * Gb, ["used_bytes"] = (m.TotalGb - m.FreeGb) * Gb, ["free_bytes"] = m.FreeGb * Gb,
        }));

    [Fact]
    public async Task SelfHosted_AVolumeUnderThePercentBar_PagesOnTheThirdCollection_AndRecoversAfterTwo()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* 8 GB free of 100 GB is 8 percent, over the 5 GB bar and under the 10 percent bar: one and two collections page nothing, the third pages once. */
            await h.ObserveHostAsync(now.AddMinutes(-6), 8);
            await h.ObserveHostAsync(now.AddMinutes(-5), 8);
            Assert.Equal(0, await h.RowsAsync(Metric));
            await h.ObserveHostAsync(now.AddMinutes(-4), 8);
            Assert.Equal(1, await h.RowsAsync(Metric));

            /* The same capture again counts nothing. One collection back over the bar, then under again: no cleared notice. */
            await h.Sweep();
            await h.ObserveHostAsync(now.AddMinutes(-3), 60);
            await h.ObserveHostAsync(now.AddMinutes(-2), 8);
            Assert.Equal(0, await h.RowsAsync(Cleared));

            /* Two collections over the bar in a row: one cleared notice. */
            await h.ObserveHostAsync(now.AddMinutes(-1), 60);
            await h.ObserveHostAsync(now, 60);
            Assert.Equal(1, await h.RowsAsync(Cleared));
        });
    }

    [Fact]
    public async Task SelfHosted_AnExcludedVolumeNeverPages_AndAnotherMountThatIsLowStillDoes()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var disks = Disks(("/data", "ext4", 100, 60), ("/scratch", "ext4", 200, 2), ("/pgwal", "xfs", 100, 1));

            for (var i = 3; i >= 1; i--)
            {
                await h.ObserveHostAsync(now.AddMinutes(-i), 60, disks);
            }

            /* /scratch is excluded, so only /pgwal pages. */
            Assert.Equal(1, await h.RowsAsync(Metric));
            await using var command = h.Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 AND context_json ILIKE '%/scratch%'");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            Assert.Equal(0L, (long)(await command.ExecuteScalarAsync(h.Ct))!);
        }, config => config.Alerts.ExcludedVolumes.Add("/scratch/"));
    }

    /// <summary>#13387: after a failover the old instance's last datapoint stays in the window while the new instance reports. It counts once, not at each new datapoint of the other.</summary>
    [Fact]
    public async Task Storage_OneLowDatapointOfAnInstanceThatStoppedReporting_PagesNothing_WhileAnotherInstanceReports()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.ObserveManagedAsync(now.AddMinutes(-6), "old-writer", "FreeLocalStorage", 1);
            for (var i = 5; i >= 2; i--)
            {
                await h.ObserveManagedAsync(now.AddMinutes(-i), "new-writer", "FreeLocalStorage", 200);
            }

            Assert.Equal(0, await h.RowsAsync(Metric));
        });
    }

    [Fact]
    public async Task Rds_WithAnAllocatedSize_PagesOnPercent_AndWithAutoscalingOnIsJudgedOnTheGbFloorOnly()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.SignalAsync(now.AddMinutes(-20), "db1", "AllocatedStorage", 500d * Gb);

            /* 40 GB free of 500 GB is 8 percent, well over the 10 GB floor: only the percent bar can page it. */
            await h.ObserveManagedAsync(now.AddMinutes(-6), "db1", "FreeStorageSpace", 40);
            await h.ObserveManagedAsync(now.AddMinutes(-5), "db1", "FreeStorageSpace", 40);
            Assert.Equal(0, await h.RowsAsync(Metric));
            await h.ObserveManagedAsync(now.AddMinutes(-4), "db1", "FreeStorageSpace", 40);
            Assert.Equal(1, await h.RowsAsync(Metric));
        });

        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.SignalAsync(now.AddMinutes(-20), "db1", "AllocatedStorage", 500d * Gb);
            await h.SignalAsync(now.AddMinutes(-20), "db1", "MaxAllocatedStorage", 2000d * Gb);

            /* The same 40 GB free with MaxAllocatedStorage set: no percent, and 40 GB is over the floor, so nothing pages. Under the floor it does. */
            for (var i = 6; i >= 4; i--)
            {
                await h.ObserveManagedAsync(now.AddMinutes(-i), "db1", "FreeStorageSpace", 40);
            }

            Assert.Equal(0, await h.RowsAsync(Metric));
            for (var i = 3; i >= 1; i--)
            {
                await h.ObserveManagedAsync(now.AddMinutes(-i), "db1", "FreeStorageSpace", 6);
            }

            Assert.Equal(1, await h.RowsAsync(Metric));
        });
    }

    [Fact]
    public async Task Azure_StorageUnderThePercentBar_PagesOnTheThirdCollection()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var i = 3; i >= 1; i--)
            {
                /* 40 GB free of 500 GB is 8 percent, over the 10 GB floor: only the percent bar can page it. */
                Assert.Equal(0, await h.RowsAsync(Metric));
                await h.SignalAsync(now.AddMinutes(-i), "srv", "storage_used", 460d * Gb);
                await h.ObserveManagedAsync(now.AddMinutes(-i), "srv", "storage_free", 40);
            }

            Assert.Equal(1, await h.RowsAsync(Metric));
        });
    }

    /// <summary>#13213: 6 GB free of 50 is over both bars of a Cloud SQL disk, and 4 GB is under them.</summary>
    [Fact]
    public async Task CloudSql_StorageHasItsOwnSourceAndFloor_AndNoAzureName()
    {
        await RunAsync(async h =>
        {
            await DarlingMcpTestData.ExecAsync(h.Connection, h.Ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.CloudSqlPostgres);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            foreach (var (first, free, pages) in new[] { (6, 6d, 0), (3, 4d, 1) })
            {
                for (var i = first; i > first - 3; i--)
                {
                    await h.SignalAsync(now.AddMinutes(-i), "orders-db", "storage_used", (50 - free) * Gb);
                    await h.ObserveManagedAsync(now.AddMinutes(-i), "orders-db", "storage_free", free);
                }

                Assert.Equal(pages, await h.RowsAsync(Metric));
            }

            var volume = Assert.Single((await new DarlingPostgresAlertReadAdapter(h.Source).GetStorageAsync(ServerId, h.Ct)).Volumes);
            Assert.Equal(PostgresStorageSources.CloudSql, volume.Source);
            Assert.Equal("Cloud SQL storage (orders-db)", volume.Volume);
            await using var command = h.Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 AND context_json ILIKE '%azure%'");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            Assert.Equal(0L, await command.ExecuteScalarAsync(h.Ct));
        });
    }

    [Fact]
    public async Task Aurora_FreeLocalStorageUnderTheFloor_Pages_AndTheAlertNamesLocalStorage()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var i = 3; i >= 1; i--)
            {
                await h.ObserveManagedAsync(now.AddMinutes(-i), "writer-1", "FreeLocalStorage", 4);
            }

            Assert.Equal(1, await h.RowsAsync(Metric));
            await using var command = h.Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 AND context_json ILIKE '%local storage%'");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            Assert.Equal(1L, (long)(await command.ExecuteScalarAsync(h.Ct))!);
        });
    }

    [Fact]
    public async Task NoSystemStats_IsAPrecondition_AndFreezesAStandingAlert_WhileAnAnsweringReadClearsItAfterTwoCollections()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* The alert opens the real way, on three breaching collections, so the persistence gate holds its state (a seeded standing subject has none, and clears on one answered read). */
            await h.ObserveHostAsync(now.AddMinutes(-6), 8);
            await h.ObserveHostAsync(now.AddMinutes(-5), 8);
            await h.ObserveHostAsync(now.AddMinutes(-4), 8);
            Assert.Equal(1, await h.RowsAsync(Metric));

            /* The host rows fall out of the freshness window and the collector runs into the missing extension: no host row is read, and the standing alert is neither cleared nor re-paged. */
            await DarlingMcpTestData.AgeRowsAsync(h.Connection, h.Ct, "pg_host_stats", 180, $"server_id = {ServerId}");
            await h.CollectorRanAsync("pg_host_stats", "EXTENSION_MISSING", now.AddMinutes(-3));
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(Cleared));
            Assert.Equal(1, await h.RowsAsync(Metric));

            /* The same silence with no collector run at all (no_sample) freezes it too. */
            await DarlingMcpTestData.ExecAsync(h.Connection, h.Ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(Cleared));
            Assert.Equal(1, await h.RowsAsync(Metric));

            /* Once the extension is in and host rows show plenty free, the first answered collection closes nothing and the second sends the cleared notice. */
            await h.ObserveHostAsync(now.AddMinutes(-2), 80);
            Assert.Equal(0, await h.RowsAsync(Cleared));
            await h.ObserveHostAsync(now.AddMinutes(-1), 80);
            Assert.Equal(1, await h.RowsAsync(Cleared));
        });
    }
}
