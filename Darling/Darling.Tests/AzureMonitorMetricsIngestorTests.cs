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

    /// <summary>A null answer never comes: the request waits until it is cancelled.</summary>
    internal sealed class FakeHandler(Func<string, HttpResponseMessage?> answer) : HttpMessageHandler
    {
        public readonly List<string> Urls = new();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var url = request.RequestUri!.ToString();
            Urls.Add(url);
            if (answer(url) is { } response)
            {
                return response;
            }

            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new InvalidOperationException("unreachable");
        }
    }

    private static bool IsCreditCall(string url) => url.Contains("cpu_credits_remaining", StringComparison.Ordinal);

    private static bool IsLagCall(string url) => url.Contains("physical_replication_delay_in_seconds", StringComparison.Ordinal);

    internal static bool IsOptionalCall(string url) => IsCreditCall(url) || IsLagCall(url);

    internal static HttpResponseMessage Json(params string[] metrics)
        => new(HttpStatusCode.OK) { Content = new StringContent("{\"value\":[" + string.Join(",", metrics) + "]}") };

    internal static string Metric(string name, params (DateTime Minute, string Average)[] points)
        => "{\"name\":{\"value\":\"" + name + "\"},\"errorCode\":\"Success\",\"timeseries\":[{\"data\":["
            + string.Join(",", points.Select(p => "{\"timeStamp\":\"" + p.Minute.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)
                + "\"" + (p.Average.Length == 0 ? "" : ",\"average\":" + p.Average) + "}")) + "]}]}";

    private static DateTime At(int minute) => new(2026, 12, 20, 10, minute, 0, DateTimeKind.Utc);

    internal static AzureMonitorMetricsIngestor Ingestor(NpgsqlDataSource store, FakeHandler handler, FakeCredential credential, DateTime now)
        => new(store, new HttpClient(handler), () => credential) { UtcNow = () => now };

    internal static async Task<List<(string Source, string Metric, double Value, string Unit)>> StoredAsync(NpgsqlDataSource store, int serverId, CancellationToken ct)
    {
        var rows = new List<(string, string, double, string)>();
        await using var command = store.CreateCommand(
            "SELECT source_id, metric_name, metric_value, unit FROM collect.pg_instance_metrics WHERE server_id = $1 ORDER BY metric_name, metric_time");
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
    public async Task TheRead_AsksInThreeCallsOnOneToken_AndStoresOneRowPerMetric()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var handler = new FakeHandler(url => IsOptionalCall(url)
                ? Json(Metric("cpu_credits_remaining", (At(3), "55")))
                : Json(Metric("storage_free", (At(2), "1000"), (At(3), "900")), Metric("storage_percent", (At(3), "40.5"))));

            var credential = new FakeCredential();
            var outcome = await Ingestor(store, handler, credential, Now).IngestAsync(912393, "orders-db", Host, ResourceId, ct);

            Assert.Equal(1, credential.Requests);
            Assert.Equal(3, outcome.Rows);
            Assert.Null(outcome.ReadGapNote);
            Assert.Equal(3, handler.Urls.Count);
            Assert.All(handler.Urls, u => Assert.Contains("interval=PT1M&aggregation=Average&timespan=2026-12-20T09:50:30Z/2026-12-20T10:05:30Z", u, StringComparison.Ordinal));
            foreach (var name in new[] { "storage_free", "storage_used", "txlogs_storage_used", "storage_percent", "disk_iops_consumed_percentage",
                "disk_bandwidth_consumed_percentage", "iops", "read_iops", "write_iops", "disk_queue_depth", "active_connections" })
            {
                Assert.Contains(name, handler.Urls[0].Split('=', ',', '&'));
            }

            foreach (var name in new[] { "cpu_credits_remaining", "cpu_credits_consumed" })
            {
                Assert.Contains(name, handler.Urls[1].Split('=', ',', '&'));
            }

            Assert.Contains("physical_replication_delay_in_seconds", handler.Urls[2].Split('=', ',', '&'));

            Assert.Equal(
                [("orders-db", "cpu_credits_remaining", 55.0, "count"), ("orders-db", "storage_free", 900.0, "bytes"), ("orders-db", "storage_percent", 40.5, "percent")],
                await StoredAsync(store, 912393, ct));
        });
    }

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

        var rows = AzureMonitorMetricsIngestor.Parse(body, AzureMonitorMetricsIngestor.CommonMetrics, "orders-db", Now);

        Assert.Equal([("iops", 250.0, At(1)), ("storage_free", 20.0, At(2)), ("storage_percent", 50.0, At(1))],
            rows.Select(r => (r.MetricName, r.MetricValue, r.MetricTime)).OrderBy(r => r.MetricName, StringComparer.Ordinal));
    }

    [Fact]
    public void AMalformedAnswer_Throws_WithoutQuotingIt()
    {
        foreach (var body in new[] { "{\"value\":[\"secret-marker\"]}", "secret-marker" })
        {
            var fault = Assert.Throws<InvalidOperationException>(
                () => AzureMonitorMetricsIngestor.Parse(body, AzureMonitorMetricsIngestor.CommonMetrics, "orders-db", Now));
            Assert.Null(fault.InnerException);
            Assert.DoesNotContain("secret-marker", fault.ToString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ABadRequest_OnAnOptionalCall_CostsOnlyItsOwnMetrics_AndTheNoteNamesThem()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            foreach (var (serverId, creditsRefused, lagRefused, stored) in new[]
            {
                (912393, true, false, new[] { "physical_replication_delay_in_seconds", "storage_free" }),
                (912395, false, true, new[] { "cpu_credits_remaining", "storage_free" }),
                (912396, true, true, new[] { "storage_free" }),
            })
            {
                var handler = new FakeHandler(url => (IsCreditCall(url) && creditsRefused) || (IsLagCall(url) && lagRefused)
                    ? new HttpResponseMessage(HttpStatusCode.BadRequest) { Content = new StringContent(TokenText) }
                    : Json(Metric("storage_free", (At(3), "900")), Metric("cpu_credits_remaining", (At(3), "55")),
                        Metric("physical_replication_delay_in_seconds", (At(3), "4"))));

                var outcome = await Ingestor(store, handler, new FakeCredential(), Now).IngestAsync(serverId, "orders-db", Host, ResourceId, ct);

                Assert.Equal(stored, (await StoredAsync(store, serverId, ct)).Select(r => r.Metric));
                Assert.NotNull(outcome.ReadGapNote);
                Assert.Equal(creditsRefused, outcome.ReadGapNote.Contains("credit", StringComparison.OrdinalIgnoreCase));
                Assert.Equal(lagRefused, outcome.ReadGapNote.Contains("replication lag", StringComparison.OrdinalIgnoreCase));
                Assert.DoesNotContain(TokenText, outcome.ReadGapNote, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task ARefusal_OfTheCommonCall_FailsTheRun_AndNeverCarriesTheBody()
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
    public async Task AFailedOptionalCall_KeepsTheStorageRows_AndTheNoteNeverCarriesTheBody()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            /* Null: Azure never answers the optional calls. */
            foreach (var (serverId, status) in new (int, HttpStatusCode?)[]
            {
                (912393, HttpStatusCode.TooManyRequests), (912395, HttpStatusCode.Forbidden), (912396, HttpStatusCode.ServiceUnavailable), (912397, null),
            })
            {
                var handler = new FakeHandler(url => !IsOptionalCall(url)
                    ? Json(Metric("storage_free", (At(3), "900")))
                    : status is { } code ? new HttpResponseMessage(code) { Content = new StringContent(TokenText) } : null);
                var ingestor = new AzureMonitorMetricsIngestor(store, new HttpClient(handler), () => new FakeCredential())
                {
                    UtcNow = () => Now,
                    Timeout = TimeSpan.FromSeconds(2),
                };

                var outcome = await ingestor.IngestAsync(serverId, "orders-db", Host, ResourceId, ct);

                Assert.Equal(["storage_free"], (await StoredAsync(store, serverId, ct)).Select(r => r.Metric));
                Assert.Contains("credit", outcome.ReadGapNote, StringComparison.OrdinalIgnoreCase);
                Assert.Contains("replication lag", outcome.ReadGapNote, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain(TokenText, outcome.ReadGapNote, StringComparison.Ordinal);
            }
        });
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

        /* No resource id and no signal: the events are not collected on this engine, and the signals wait on the setting. */
        var missing = await ToolAsync();
        Assert.Equal("not_collected", missing.GetProperty("events_status").GetString());
        Assert.Contains("azure_resource_id", missing.GetProperty("signals_note").GetString(), StringComparison.Ordinal);

        var now = DateTime.UtcNow;
        var minute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-2);
        var handler = new AzureMonitorMetricsIngestorTests.FakeHandler(url => AzureMonitorMetricsIngestorTests.IsOptionalCall(url)
            ? AzureMonitorMetricsIngestorTests.Json()
            : AzureMonitorMetricsIngestorTests.Json(AzureMonitorMetricsIngestorTests.Metric("storage_free", (minute, "5000"))));
        var ingestor = AzureMonitorMetricsIngestorTests.Ingestor(store, handler, new AzureMonitorMetricsIngestorTests.FakeCredential(), now);

        Assert.Equal(1, (await ingestor.IngestAsync(ServerId, ServerName, AzureMonitorMetricsIngestorTests.Host, AzureMonitorMetricsIngestorTests.ResourceId, ct)).Rows);
        Assert.Equal(0, (await ingestor.IngestAsync(ServerId, ServerName, AzureMonitorMetricsIngestorTests.Host, AzureMonitorMetricsIngestorTests.ResourceId, ct)).Rows);
        Assert.Single(await AzureMonitorMetricsIngestorTests.StoredAsync(store, ServerId, ct));

        var served = await ToolAsync();
        Assert.Equal("not_collected", served.GetProperty("events_status").GetString());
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
        var handler = new AzureMonitorMetricsIngestorTests.FakeHandler(url => refuse
            ? new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-body-marker") }
            : AzureMonitorMetricsIngestorTests.IsOptionalCall(url)
                ? AzureMonitorMetricsIngestorTests.Json()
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
        Assert.False(Applies(PgInstanceEventsCollector.Instance, AzureMonitorMetricsIngestorTests.ResourceId));
        Assert.False(Applies(PgInstanceClusterCollector.Instance, AzureMonitorMetricsIngestorTests.ResourceId));
    }
}
