/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using static Darling.Tests.GoogleCloudClientTests;

namespace Darling.Tests;

/// <summary>#13213: the instance signals of a Google instance, and both Google reads through the worker's dispatch.</summary>
// #1776 own-store: each store test mints its store through ScratchPostgres. The project allow list is a process-wide static (#5602).
[Collection("timing")]
public sealed class GoogleMonitorMetricsIngestorTests : IDisposable
{
    private const int ServerId = 912396;

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;

    public GoogleMonitorMetricsIngestorTests() => Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    private static DateTime At(int minute) => new(2026, 12, 20, 10, minute, 0, DateTimeKind.Utc);

    /// <summary>Answers each request by the end of the metric type it asks for. A metric with no entry has no series.</summary>
    private static FakeHandler Answers(Dictionary<string, string> byMetric) => new(url => Json(
        byMetric.FirstOrDefault(m => url.Contains("/" + m.Key + "\"", StringComparison.Ordinal)).Value ?? "{\"unit\":\"1\"}"));

    private static async Task<Dictionary<string, (string Source, double Value, string Unit)>> StoredAsync(NpgsqlDataSource store, System.Threading.CancellationToken ct)
        => (await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct)).ToDictionary(r => r.Metric, r => (r.Source, Math.Round(r.Value, 6), r.Unit));

    [Fact]
    public Task ACloudSqlInstance_StoresItsSignals_InTheNamesAndUnitsOfTheOtherClouds() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var handler = Answers(new Dictionary<string, string>
        {
            /* The used bytes of 10:04 have no quota yet, so free space is that of 10:03. */
            ["disk/bytes_used"] = Series([(At(3), "\"300\""), (At(4), "\"400\"")]),
            ["disk/quota"] = Series([(At(2), "\"900\""), (At(3), "\"1000\"")]),
            ["disk/utilization"] = Series([(At(3), "0.3")]),
            ["disk/read_ops_count"] = Series([(At(3), "1.5")]),
            ["disk/write_ops_count"] = Series([(At(3), "3.25")]),
            ["postgresql/num_backends"] = Series([(At(2), "\"50\""), (At(3), "\"2\"")], [(At(3), "\"3\"")], [(At(3), "\"4\"")]),
            ["replication/replica_lag"] = Series([(At(3), "-1")]),
        });
        var ingestor = new GoogleMonitorMetricsIngestor(store, new HttpClient(handler), new FakeToken().Get) { UtcNow = () => Now };

        Assert.Equal(6, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);

        var stored = await StoredAsync(store, ct);
        Assert.Equal(new Dictionary<string, (string, double, string)>
        {
            ["storage_used"] = ("orders-db", 400, "bytes"),
            ["storage_free"] = ("orders-db", 700, "bytes"),
            ["storage_percent"] = ("orders-db", 30, "percent"),
            ["read_iops"] = ("orders-db", 1.5, "count"),
            ["write_iops"] = ("orders-db", 3.25, "count"),
            ["active_connections"] = ("orders-db", 9, "count"),
        }, stored);

        /* Only the counters are asked as a rate, over whole minutes. */
        var rates = handler.Urls.Where(u => u.Contains("ALIGN_RATE", StringComparison.Ordinal)).ToList();
        Assert.Equal(2, rates.Count);
        Assert.All(rates, u => Assert.True(u.Contains("_ops_count", StringComparison.Ordinal) && u.Contains("endTime=2026-12-20T10:05:00Z", StringComparison.Ordinal), u));

        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct)).Rows);
    });

    [Fact]
    public Task ASqlServer_StoresItsSignals_InItsOwnTable_Once() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var handler = Answers(new Dictionary<string, string>
        {
            ["disk/utilization"] = Series([(At(3), "0.3")]),
            ["memory/utilization"] = Series([(At(3), "0.25")]),
            ["disk/read_bytes_count"] = Series([(At(3), "2048")]),
            ["disk/write_bytes_count"] = Series([(At(3), "4096")]),
            ["postgresql/num_backends"] = Series([(At(3), "\"2\"")]),
        });
        var ingestor = new GoogleMonitorMetricsIngestor(store, new HttpClient(handler), new FakeToken().Get) { UtcNow = () => Now };

        Assert.Equal(4, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct, InstanceCloudMetricsCollector.Instance)).Rows);
        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, "orders", CloudSql, false, ct, InstanceCloudMetricsCollector.Instance)).Rows);

        Assert.Equal(
            [("memory_percent", 25d), ("read_throughput", 2048d), ("storage_percent", 30d), ("write_throughput", 4096d)],
            (await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct, "instance_cloud_metrics")).Select(r => (r.Metric, Math.Round(r.Value, 6))));
        Assert.Empty(await StoredAsync(store, ct));
        Assert.Equal(2, handler.Urls.Count(u => u.Contains("_bytes_count", StringComparison.Ordinal) && u.Contains("ALIGN_RATE", StringComparison.Ordinal)) / 2);
    });

    [Fact]
    public Task AnAlloyDbInstance_StoresItsSignals_AndItsClusterStorage() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var handler = Answers(new Dictionary<string, string>
        {
            ["instance/memory/min_available_memory"] = Series([(At(3), "\"7118725120\"")]),
            ["cluster/storage/usage"] = Series([(At(3), "\"99098624\"")]),
            ["instance/postgres/total_connections"] = Series([(At(3), "\"19\"")]),
            ["instance/postgres/connections_limit"] = Series([(At(3), "\"1000\"")]),
            ["instance/postgres/replication/maximum_lag"] = Series([(At(3), "\"12\"")], [(At(3), "\"300\"")], [(At(3), "\"200\"")]),
        });
        var ingestor = new GoogleMonitorMetricsIngestor(store, new HttpClient(handler), new FakeToken().Get) { UtcNow = () => Now };

        await ingestor.IngestAsync(ServerId, "orders", AlloyDb, true, ct);

        Assert.Equal(new Dictionary<string, (string, double, string)>
        {
            ["memory_available"] = ("orders-primary", 7118725120, "bytes"),
            ["cluster_storage_used"] = ("orders-primary", 99098624, "bytes"),
            ["active_connections"] = ("orders-primary", 19, "count"),
            ["connections_limit"] = ("orders-primary", 1000, "count"),
            ["replication_lag_maximum"] = ("orders-primary", 300, "milliseconds"),
        }, await StoredAsync(store, ct));
        var cluster = Assert.Single(handler.Urls, u => u.Contains("alloydb.googleapis.com/Cluster", StringComparison.Ordinal));
        Assert.Contains("cluster/storage/usage", cluster, StringComparison.Ordinal);
        Assert.DoesNotContain("instance_id", cluster, StringComparison.Ordinal);
        Assert.All(handler.Urls, u => Assert.Contains("resource.labels.project_id=\"orders-project\"", u, StringComparison.Ordinal));
    });

    [Fact]
    public Task TheWorkersRun_StoresBothGoogleReads_AndA403IsASetupStep() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var now = DateTime.UtcNow;
        var minute = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc).AddMinutes(-2);
        var refuse = false;
        using var http = new HttpClient(new FakeHandler(_ => refuse
            ? new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-marker") }
            : Json(Series([(minute, "0.25")]))));
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        runner.UseGoogleMetricsIngestorForTests(new GoogleMonitorMetricsIngestor(store, http, new FakeToken().Get));
        runner.UseGoogleCpuIngestorForTests(new GoogleMonitorCpuIngestor(store, http, new FakeToken().Get));

        var config = new MonitoredServer { Name = "orders", Host = "192.0.2.10", GoogleResourceName = CloudSql };
        var runtime = new ServerRuntime
        {
            Config = config,
            ConnectionString = "Host=192.0.2.10;Port=1;Username=none;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsCloudSqlPostgres = true, GoogleResourceName = CloudSql,
            },
            StorageName = "orders",
            ServerId = ServerId,
        };
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, "orders", "cloudsql-postgres", 17, ct);
        }

        var worker = PgInstanceMetricsLiveTests.NewWorker(store);
        worker.DispatchOverrideForTests = (name, r, token) => name == "pg_instance_metrics" ? runner.IngestPgInstanceMetricsAsync(r, token) : runner.IngestPgCpuAsync(r, token);

        async Task<(string Status, string Message)> RunAsync(string collector)
        {
            var server = new DarlingWorker.ServerLoopState { Config = config, Runtime = runtime };
            await worker.RunOnLoadAsync(server, runner, collector, ServerId, StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest), ct);
            await using var command = store.CreateCommand(
                "SELECT status, coalesce(error_message, '') FROM collect.collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC LIMIT 1");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(collector);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{collector} wrote no collection_log row");
            return (reader.GetString(0), reader.GetString(1));
        }

        Assert.Equal("SUCCESS", (await RunAsync("pg_instance_metrics")).Status);
        Assert.Equal("SUCCESS", (await RunAsync("pg_cpu_utilization")).Status);
        Assert.Equal(25.0, (await StoredAsync(store, ct))["storage_percent"].Value);
        await using (var cpu = store.CreateCommand("SELECT cpu_percent + memory_percent FROM collect.pg_cpu_utilization WHERE server_id = $1"))
        {
            cpu.Parameters.AddWithValue(ServerId);
            Assert.Equal(50.0, await cpu.ExecuteScalarAsync(ct));
        }

        refuse = true;
        foreach (var collector in new[] { "pg_instance_metrics", "pg_cpu_utilization" })
        {
            var (status, message) = await RunAsync(collector);
            Assert.Equal("PERMISSIONS", status);
            Assert.Contains(GoogleCloudClient.MonitoringRole, message, StringComparison.Ordinal);
            Assert.DoesNotContain("answer-marker", message, StringComparison.Ordinal);
        }
    });
}
