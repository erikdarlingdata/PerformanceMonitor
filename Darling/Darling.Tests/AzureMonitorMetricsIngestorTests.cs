/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <see cref="AzureMonitorMetricsIngestor"/> over a fake handler and credential: what it asks Azure Monitor for, which points it keeps,
/// and what a refused call does. The subscription allow list is a process-wide static, so the class runs in the timing collection (#5602).
/// </summary>
// #1776 own-store: each store test mints its store through ScratchPostgres.
[Collection("timing")]
public sealed class AzureMonitorMetricsIngestorTests : IDisposable
{
    private const string Subscription = "11111111-2222-3333-4444-555555555555";
    internal const string ResourceId = "/subscriptions/" + Subscription + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db";
    internal const string Host = "orders-db.postgres.database.azure.com";
    internal const string HorizonResourceId = "/subscriptions/" + Subscription + "/resourceGroups/rg-data/providers/Microsoft.HorizonDb/clusters/orders-hz";
    internal const string HorizonHost = "orders-hz.ab12.cd34.eastus.horizondb.azure.com";
    internal const string SqlServerId = "/subscriptions/" + Subscription + "/resourceGroups/rg-data/providers/Microsoft.Sql/servers/orders-sql";
    internal const string SqlHost = "orders-sql.database.windows.net";
    internal const string ManagedInstanceId = "/subscriptions/" + Subscription + "/resourceGroups/rg-data/providers/Microsoft.Sql/managedInstances/orders-mi";
    internal const string ManagedInstanceHost = "orders-mi.ab12cd34.database.windows.net";
    private const string TokenText = "eyJ-token-text-that-must-never-be-logged";
    private static readonly DateTime Now = new(2026, 12, 20, 10, 5, 30, DateTimeKind.Utc);

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;

    public AzureMonitorMetricsIngestorTests() => Allow();

    internal static void Allow() => AzureSubscriptionAllowlist.Current = AzureSubscriptionAllowlist.From(new[] { Subscription });

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    internal sealed class FakeCredential : TokenCredential
    {
        public int Requests;

        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Requests);
            return new AccessToken(TokenText, DateTimeOffset.UtcNow.AddHours(1));
        }

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken)
            => new(GetToken(requestContext, cancellationToken));
    }

    internal sealed class FakeHandler(Func<string, HttpResponseMessage> answer) : HttpMessageHandler
    {
        public readonly List<string> Urls = new();

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var url = request.RequestUri!.ToString();
            lock (Urls)
            {
                Urls.Add(url);
            }

            return Task.FromResult(answer(url));
        }
    }

    internal static HttpResponseMessage Json(params string[] metrics)
        => new(HttpStatusCode.OK) { Content = new StringContent("{\"value\":[" + string.Join(",", metrics) + "]}") };

    internal static string Metric(string name, params (DateTime Minute, string Average)[] points)
        => "{\"name\":{\"value\":\"" + name + "\"},\"errorCode\":\"Success\",\"timeseries\":[{\"data\":["
            + string.Join(",", points.Select(p => "{\"timeStamp\":\"" + p.Minute.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)
                + "\"" + (p.Average.Length == 0 ? "" : ",\"average\":" + p.Average) + "}")) + "]}]}";

    private static DateTime At(int minute) => new(2026, 12, 20, 10, minute, 0, DateTimeKind.Utc);

    internal static AzureMonitorMetricsIngestor Ingestor(NpgsqlDataSource store, FakeHandler handler, FakeCredential credential, DateTime now)
        => new(store, new HttpClient(handler), () => credential) { UtcNow = () => now };

    internal static async Task<List<(string Source, string Metric, double Value, string Unit)>> StoredAsync(NpgsqlDataSource store, int serverId, CancellationToken ct, string table = "pg_instance_metrics")
    {
        var rows = new List<(string, string, double, string)>();
        await using var command = store.CreateCommand(
            $"SELECT source_id, metric_name, metric_value, unit FROM collect.{table} WHERE server_id = $1 ORDER BY metric_name, metric_time");
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetString(1), reader.GetDouble(2), reader.GetString(3)));
        }

        return rows;
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor metrics test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    [Fact]
    public async Task TheRead_AsksOnceForEveryMetric_AndAMetricTheServerLacksHasNoRow()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            /* The replication lag points have no average: Azure's answer for a server without a replica. */
            var handler = new FakeHandler(_ => Json(
                Metric("storage_free", (At(2), "1000"), (At(3), "900")), Metric("storage_percent", (At(3), "40.5")),
                Metric("cpu_credits_remaining", (At(3), "55")), Metric("physical_replication_delay_in_seconds", (At(2), ""), (At(3), ""))));

            var credential = new FakeCredential();
            var outcome = await Ingestor(store, handler, credential, Now).IngestAsync(912393, "orders-db", Host, ResourceId, ct);

            Assert.Equal(1, credential.Requests);
            Assert.Equal(3, outcome.Rows);
            var url = Assert.Single(handler.Urls);
            Assert.Contains("interval=PT1M&aggregation=Average&timespan=2026-12-20T09:50:30Z/2026-12-20T10:05:30Z", url, StringComparison.Ordinal);
            var asked = url.Split('=', ',', '&');
            foreach (var name in new[] { "storage_free", "storage_used", "txlogs_storage_used", "storage_percent", "disk_iops_consumed_percentage",
                "disk_bandwidth_consumed_percentage", "iops", "read_iops", "write_iops", "disk_queue_depth", "active_connections",
                "cpu_credits_remaining", "cpu_credits_consumed", "physical_replication_delay_in_seconds" })
            {
                Assert.Contains(name, asked);
            }

            Assert.Equal(
                [("orders-db", "cpu_credits_remaining", 55.0, "count"), ("orders-db", "storage_free", 900.0, "bytes"), ("orders-db", "storage_percent", 40.5, "percent")],
                await StoredAsync(store, 912393, ct));
        });
    }

    [Fact]
    public async Task AHorizonDbCluster_IsAskedForClusterFiguresWithoutAFilter_AndForNodeFiguresOfTheReadWriteNode()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            /* Azure fails a request that puts a role filter on a metric without that dimension, or asks for one with no one-minute grain. */
            var handler = new FakeHandler(url =>
            {
                var filtered = Uri.UnescapeDataString(url).Contains("$filter=Role eq 'ReadWrite'", StringComparison.Ordinal);
                var asked = url.Split('=', ',', '&');
                if (asked.Contains("MaximumConnections") || asked.Contains("DatabaseSize") || filtered == asked.Contains("StorageUsed"))
                {
                    return new HttpResponseMessage(HttpStatusCode.BadRequest);
                }

                return filtered
                    ? Json(Metric("ActiveConnections", (At(3), "12")), Metric("BufferPoolCacheHitRatio", (At(3), "99.5")))
                    : Json(Metric("StorageUsed", (At(2), "1000"), (At(3), "2000")), Metric("CommitLatency", (At(3), "850")));
            });

            var outcome = await Ingestor(store, handler, new FakeCredential(), Now).IngestAsync(912393, "orders-hz", HorizonHost, HorizonResourceId, ct);

            Assert.Equal(4, outcome.Rows);
            Assert.Equal(
                [("orders-hz", "ActiveConnections", 12.0, "count"), ("orders-hz", "BufferPoolCacheHitRatio", 99.5, "percent"),
                    ("orders-hz", "CommitLatency", 850.0, "microseconds"), ("orders-hz", "StorageUsed", 2000.0, "bytes")],
                (await StoredAsync(store, 912393, ct)).OrderBy(r => r.Metric, StringComparer.Ordinal));
        });
    }

    internal static HttpResponseMessage Databases(params string[] names)
        => Json(names.Select(n => "{\"name\":\"" + n + "\"}").ToArray());

    private static HttpResponseMessage Offered(params string[] names)
        => Json(names.Select(n => "{\"name\":{\"value\":\"" + n + "\"}}").ToArray());

    private static string Totals(string name, params int[] minutes)
        => Metric(name, minutes.Select(m => (At(m), "9")).ToArray()).Replace("\"average\":9", "\"average\":1,\"total\":9", StringComparison.Ordinal);

    private static Task<RdsIngestOutcome> RunSqlAsync(AzureMonitorMetricsIngestor ingestor, CancellationToken ct, string? database = null)
        => ingestor.IngestAsync(91301, "orders-sql", SqlHost, SqlServerId, ct, InstanceCloudMetricsCollector.Instance, database);

    [Fact]
    public Task AnAzureSqlServer_IsAskedOnlyForOfferedMetrics_AndEveryMinuteOfACountIsStoredOnce() => WithStoreAsync(async (store, ct) =>
    {
        var now = Now;
        var minutes = new[] { 1, 2, 3, 4 };
        var handler = new FakeHandler(url => url.Contains("/databases?", StringComparison.Ordinal) ? Databases("orders", "master")
            : url.Contains("metricDefinitions", StringComparison.Ordinal) ? Offered("cpu_percent", "connection_failed", "a_metric_nobody_knows")
            : Json(Metric("cpu_percent", (At(3), "10"), (At(4), "20")), Totals("connection_failed", minutes)));
        var ingestor = new AzureMonitorMetricsIngestor(store, new HttpClient(handler), () => new FakeCredential()) { UtcNow = () => now };

        /* Minute 4 is younger than two minutes, so its total is left for the next run. */
        Assert.Equal(4, (await RunSqlAsync(ingestor, ct)).Rows);
        now = now.AddMinutes(2);
        minutes = [1, 2, 3, 4, 5];
        Assert.Equal(2, (await RunSqlAsync(ingestor, ct)).Rows);

        var rows = await StoredAsync(store, 91301, ct, "instance_cloud_metrics");
        Assert.All(rows, r => Assert.Equal("orders", r.Source));
        Assert.Equal([9d, 9d, 9d, 9d, 9d], rows.Where(r => r.Metric == "connection_failed").Select(r => r.Value));
        Assert.Equal([20d], rows.Where(r => r.Metric == "cpu_percent").Select(r => r.Value));
        Assert.DoesNotContain(handler.Urls, u => u.Contains("master", StringComparison.Ordinal));
        Assert.Single(handler.Urls, u => u.Contains("metricDefinitions", StringComparison.Ordinal));
        Assert.All(handler.Urls.Where(u => u.Contains("metricnames=", StringComparison.Ordinal)),
            u => Assert.Contains("metricnames=cpu_percent,connection_failed&", u, StringComparison.Ordinal));
    });

    /// <summary>#13409: a count can be published after a newer minute's.</summary>
    [Fact]
    public Task ALateMinuteOfACount_IsStoredOnce() => WithStoreAsync(async (store, ct) =>
    {
        var minutes = new[] { 0, 2, 3 };
        var ingestor = Ingestor(store, new FakeHandler(url => url.Contains("/databases?", StringComparison.Ordinal) ? Databases("orders")
            : url.Contains("metricDefinitions", StringComparison.Ordinal) ? Offered("connection_failed")
            : Json(Totals("connection_failed", minutes))), new FakeCredential(), Now);

        Assert.Equal(3, (await RunSqlAsync(ingestor, ct)).Rows);
        minutes = [0, 1, 2, 3];
        Assert.Equal(1, (await RunSqlAsync(ingestor, ct)).Rows);
        Assert.Equal(0, (await RunSqlAsync(ingestor, ct)).Rows);
    });

    /// <summary>#13407: each run continues where the last run of the same server stopped.</summary>
    [Fact]
    public Task EveryDatabaseOfALargeServer_GetsItsTurn() => WithStoreAsync(async (store, ct) =>
    {
        var handler = new FakeHandler(url => url.Contains("/databases?", StringComparison.Ordinal)
            ? Databases(Enumerable.Range(1, 120).Select(i => $"db{i:000}").ToArray())
            : url.Contains("metricDefinitions", StringComparison.Ordinal) ? Offered("cpu_percent") : Json(Metric("cpu_percent", (At(4), "20"))));
        var ingestor = Ingestor(store, handler, new FakeCredential(), Now);
        Task<RdsIngestOutcome> OtherServerAsync() => ingestor.IngestAsync(91303, "orders-too", SqlHost, SqlServerId, ct, InstanceCloudMetricsCollector.Instance);

        Assert.Equal(50, (await RunSqlAsync(ingestor, ct)).Rows);
        Assert.Equal(50, (await OtherServerAsync()).Rows);
        var second = await RunSqlAsync(ingestor, ct);
        Assert.Equal(50, second.Rows);
        Assert.Contains("120", second.ReadGapNote, StringComparison.Ordinal);
        Assert.Equal(20, (await RunSqlAsync(ingestor, ct)).Rows);
        Assert.Equal(120, (await StoredAsync(store, 91301, ct, "instance_cloud_metrics")).Select(r => r.Source).Distinct().Count());
    });

    [Fact]
    public Task ARefusedDatabase_KeepsTheRowsOfTheOthers_AndIsNoted_AndOneDatabaseIsReadAlone() => WithStoreAsync(async (store, ct) =>
    {
        HttpResponseMessage Answer(string url) => url.Contains("/databases?", StringComparison.Ordinal) ? Databases("billing", "orders")
            : url.Contains("/billing/", StringComparison.Ordinal) ? new HttpResponseMessage(HttpStatusCode.BadRequest)
            : url.Contains("metricDefinitions", StringComparison.Ordinal) ? Offered("cpu_percent") : Json(Metric("cpu_percent", (At(4), "20")));

        var alone = new FakeHandler(Answer);
        Assert.Equal(1, (await RunSqlAsync(Ingestor(store, alone, new FakeCredential(), Now), ct, "orders")).Rows);
        Assert.All(alone.Urls, u => Assert.Contains("/databases/orders/", u, StringComparison.Ordinal));
        await Assert.ThrowsAsync<InvalidOperationException>(() => RunSqlAsync(Ingestor(store, new FakeHandler(Answer), new FakeCredential(), Now), ct, "billing"));

        await using (var clear = store.CreateCommand("DELETE FROM collect.instance_cloud_metrics"))
        {
            await clear.ExecuteNonQueryAsync(ct);
        }

        var run = await RunSqlAsync(Ingestor(store, new FakeHandler(Answer), new FakeCredential(), Now), ct, "master");
        Assert.Equal(1, run.Rows);
        Assert.Contains("billing", run.ReadGapNote, StringComparison.Ordinal);
        Assert.Equal("orders", Assert.Single(await StoredAsync(store, 91301, ct, "instance_cloud_metrics")).Source);
    });

    [Fact]
    public Task AManagedInstance_StoresItsMegabytesAsBytes_AndMoreThanFiftyDatabasesAreNoted() => WithStoreAsync(async (store, ct) =>
    {
        var handler = new FakeHandler(url => url.Contains("metricDefinitions", StringComparison.Ordinal)
            ? Offered("storage_space_used_mb") : Json(Metric("storage_space_used_mb", (At(4), "2"))));
        await Ingestor(store, handler, new FakeCredential(), Now).IngestAsync(
            91302, "orders-mi", ManagedInstanceHost, ManagedInstanceId, ct, InstanceCloudMetricsCollector.Instance);
        Assert.Equal([("orders-mi", "storage_space_used_mb", 2097152d, "bytes")], await StoredAsync(store, 91302, ct, "instance_cloud_metrics"));

        var many = new FakeHandler(url => url.Contains("/databases?", StringComparison.Ordinal)
            ? Databases(Enumerable.Range(1, 51).Select(i => $"db{i:00}").ToArray())
            : url.Contains("metricDefinitions", StringComparison.Ordinal) ? Offered("cpu_percent") : Json(Metric("cpu_percent", (At(4), "20"))));
        var run = await RunSqlAsync(Ingestor(store, many, new FakeCredential(), Now), ct);
        Assert.Equal(50, run.Rows);
        Assert.Contains("51", run.ReadGapNote, StringComparison.Ordinal);
        Assert.DoesNotContain(many.Urls, u => u.Contains("db51", StringComparison.Ordinal));
    });

    [Fact]
    public void Parse_KeepsTheNewestUsablePoint_AndDropsBadValuesAndFailedMetrics()
    {
        var body = "{\"value\":[" + string.Join(",",
            /* 10:04 has no average yet, 10:03 is negative, 10:30 is after now: 10:02 is the newest usable point. */
            Metric("storage_free", (At(1), "10"), (At(2), "20"), (At(3), "-1"), (At(4), ""), (At(30), "99")),
            Metric("storage_percent", (At(1), "50"), (At(2), "100.5")),
            Metric("iops", (At(1), "250"), (At(2), "1e999")),
            Metric("storage_used"),
            Metric("not_asked", (At(1), "1")),
            Metric("read_iops", (At(1), "7")).Replace("Success", "InvalidSamplingType", StringComparison.Ordinal)) + "]}";

        var rows = AzureMonitorMetricsIngestor.Parse(body, "orders-db", Now);

        Assert.Equal([("iops", 250.0, At(1)), ("storage_free", 20.0, At(2)), ("storage_percent", 50.0, At(1))],
            rows.Select(r => (r.MetricName, r.MetricValue, r.MetricTime)).OrderBy(r => r.MetricName, StringComparer.Ordinal));
    }

    private sealed class NeverAnswersHandler : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, cancellationToken);
            throw new InvalidOperationException("unreachable");
        }
    }

    [Fact]
    public async Task AnEndpointThatNeverAnswers_EndsTheRequestAsATimeout()
    {
        using var http = new HttpClient(new NeverAnswersHandler()) { Timeout = System.Threading.Timeout.InfiniteTimeSpan };
        var client = new AzureMonitorClient(http, () => new FakeCredential(), TimeSpan.FromMilliseconds(200));

        await Assert.ThrowsAsync<AzureMonitorTimeoutException>(() => client.GetMetricsAsync(
            "token", "/subscriptions/x", "iops", DateTime.UnixEpoch, DateTime.UnixEpoch.AddMinutes(5), TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
    }

    [Fact]
    public void AMalformedCpuAnswer_Throws_WithoutQuotingIt()
    {
        var fault = Assert.Throws<InvalidOperationException>(() => AzureMonitorCpuIngestor.Parse("zq-secret-text", DateTime.UnixEpoch, DateTime.UnixEpoch.AddDays(1)));
        Assert.Null(fault.InnerException);
        Assert.DoesNotContain("zq", fault.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AMalformedAnswer_Throws_WithoutQuotingIt()
    {
        foreach (var body in new[] { "{\"value\":[\"secret-marker\"]}", "secret-marker" })
        {
            var fault = Assert.Throws<InvalidOperationException>(
                () => AzureMonitorMetricsIngestor.Parse(body, "orders-db", Now));
            Assert.Null(fault.InnerException);
            Assert.DoesNotContain("secret-marker", fault.ToString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ARefusal_FailsTheRun_AndNeverCarriesTheBody()
    {
        await using var unused = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=unused");
        foreach (var (status, precondition) in new[]
        {
            (HttpStatusCode.BadRequest, false), (HttpStatusCode.TooManyRequests, false), (HttpStatusCode.Forbidden, true),
        })
        {
            var handler = new FakeHandler(_ => new HttpResponseMessage(status) { Content = new StringContent(TokenText) });

            var fault = await Assert.ThrowsAnyAsync<Exception>(() => Ingestor(unused, handler, new FakeCredential(), Now)
                .IngestAsync(912393, "orders-db", Host, ResourceId, TestContext.Current.CancellationToken));

            Assert.Equal(precondition ? typeof(AzureMonitorPreconditionException) : typeof(InvalidOperationException), fault.GetType());
            Assert.DoesNotContain(TokenText, fault.ToString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ASubscriptionOffTheList_MakesNoTokenRequestAndNoHttpRequest()
    {
        AzureSubscriptionAllowlist.Current = AzureSubscriptionAllowlist.From(new[] { "99999999-2222-3333-4444-555555555555" });
        var credential = new FakeCredential();
        var handler = new FakeHandler(_ => Json());
        await using var unused = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=unused");

        await Assert.ThrowsAsync<AzureMonitorPreconditionException>(() => Ingestor(unused, handler, credential, Now)
            .IngestAsync(912393, "orders-db", Host, ResourceId, TestContext.Current.CancellationToken));

        Assert.Empty(handler.Urls);
        Assert.Equal(0, credential.Requests);
    }
}

/// <summary>The Azure Monitor rows in a live store: written once, and served by <c>get_pg_instance_events</c> on an Azure server.</summary>
// #1776 own-store: mints its store through ScratchPostgres. It reads the clock and sets the subscription allow list (#5602).
[Collection("timing")]
public sealed class AzureMonitorMetricsStoreLiveTests : IDisposable
{
    private const int ServerId = 912394;
    private const string ServerName = "az-metrics";

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    [Fact]
    public async Task TheSameAnswerTwice_StoresOnce_AndTheEventsToolServesIt_OrNamesTheMissingResourceId()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor metrics store test.");
        var ct = TestContext.Current.CancellationToken;
        AzureMonitorMetricsIngestorTests.Allow();
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "azure-postgres", 16, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'az-metrics', 'az-metrics', TRUE)", ServerId);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<JsonElement> ToolAsync()
        {
            using var doc = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(store, ServerName, cancellationToken: ct));
            return doc.RootElement.Clone();
        }

        /* No resource id and no signal: the events and the signals wait on the setting. */
        var missing = await ToolAsync();
        Assert.Equal("not_collected", missing.GetProperty("events_status").GetString());
        Assert.Contains("azure_resource_id", missing.GetProperty("signals_note").GetString(), StringComparison.Ordinal);

        var now = DateTime.UtcNow;
        var minute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-2);
        var handler = new AzureMonitorMetricsIngestorTests.FakeHandler(_ => AzureMonitorMetricsIngestorTests.Json(AzureMonitorMetricsIngestorTests.Metric("storage_free", (minute, "5000"))));
        var ingestor = AzureMonitorMetricsIngestorTests.Ingestor(store, handler, new AzureMonitorMetricsIngestorTests.FakeCredential(), now);

        Assert.Equal(1, (await ingestor.IngestAsync(ServerId, ServerName, AzureMonitorMetricsIngestorTests.Host, AzureMonitorMetricsIngestorTests.ResourceId, ct)).Rows);
        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, ServerName, AzureMonitorMetricsIngestorTests.Host, AzureMonitorMetricsIngestorTests.ResourceId, ct)).Rows);
        Assert.Single(await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct));

        var served = await ToolAsync();
        Assert.Equal("not_collected", served.GetProperty("cluster_status").GetString());
        Assert.Equal(0, served.GetProperty("cluster_members").GetArrayLength());
        var signal = Assert.Single(served.GetProperty("instance_signals").EnumerateArray());
        Assert.Equal("storage_free", signal.GetProperty("metric").GetString());
        Assert.Equal(5000.0, signal.GetProperty("value").GetDouble());
        Assert.Contains("Azure Monitor", served.GetProperty("signals_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheWorkersRun_StoresTheSignals_AndA403StoresTheSameStatusAsTheCpuCollector()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Monitor metrics store test.");
        var ct = TestContext.Current.CancellationToken;
        AzureMonitorMetricsIngestorTests.Allow();
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "azure-postgres", 16, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        var minute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-2);
        var refuse = false;
        var handler = new AzureMonitorMetricsIngestorTests.FakeHandler(_ => refuse
            ? new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-body-marker") }
            : AzureMonitorMetricsIngestorTests.Json(AzureMonitorMetricsIngestorTests.Metric("storage_free", (minute, "5000"))));
        using var http = new HttpClient(handler);

        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var credential = new AzureMonitorMetricsIngestorTests.FakeCredential();
        runner.UseAzureMetricsIngestorForTests(new AzureMonitorMetricsIngestor(store, http, () => credential));
        runner.UseAzureCpuIngestorForTests(new AzureMonitorCpuIngestor(store, http, () => credential));

        var config = new MonitoredServer { Name = ServerName, Host = AzureMonitorMetricsIngestorTests.Host, AzureResourceId = AzureMonitorMetricsIngestorTests.ResourceId };
        var runtime = new ServerRuntime
        {
            Config = config,
            ConnectionString = $"Host={AzureMonitorMetricsIngestorTests.Host};Port=1;Username=none;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 16, IsAzurePostgres = true, AzureResourceId = AzureMonitorMetricsIngestorTests.ResourceId,
            },
            StorageName = ServerName,
            ServerId = ServerId,
        };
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
        Assert.Equal("storage_free", Assert.Single(await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct)).Metric);

        refuse = true;
        var metrics = await RunAsync("pg_instance_metrics");
        var cpu = await RunAsync("pg_cpu_utilization");
        Assert.Equal("PERMISSIONS", metrics.Status);
        Assert.Equal(cpu, metrics);
        Assert.Contains("Monitoring Reader", metrics.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("CPU", metrics.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("answer-body-marker", metrics.Message, StringComparison.Ordinal);
        Assert.Single(await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct));
    }

    [Fact]
    public void TheCollector_AppliesToAnAzureServer_OnlyWithAResourceId()
    {
        static bool Applies(ICollectorSchemaInfo collector, string? id) => CollectorCatalog.AppliesTo(collector,
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 16, IsAzurePostgres = true, AzureResourceId = id });

        Assert.True(Applies(PgInstanceMetricsCollector.Instance, AzureMonitorMetricsIngestorTests.ResourceId));
        Assert.False(Applies(PgInstanceMetricsCollector.Instance, null));
        Assert.True(Applies(PgInstanceEventsCollector.Instance, AzureMonitorMetricsIngestorTests.ResourceId));
        Assert.False(Applies(PgInstanceEventsCollector.Instance, null));
        Assert.False(Applies(PgInstanceClusterCollector.Instance, AzureMonitorMetricsIngestorTests.ResourceId));
    }
}
