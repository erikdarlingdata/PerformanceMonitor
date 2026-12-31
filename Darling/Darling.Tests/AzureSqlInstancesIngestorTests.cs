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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using Fakes = Darling.Tests.AzureMonitorMetricsIngestorTests;

namespace Darling.Tests;

/// <summary>
/// <see cref="AzureSqlInstancesIngestor"/> over a fake handler and credential, and which cloud the runner asks for a SQL Server target.
/// The subscription allow list is a process-wide static, so the class runs in the timing collection (#5602).
/// </summary>
// #1776 own-store: each store test mints its store through ScratchPostgres.
[Collection("timing")]
public sealed class AzureSqlInstancesIngestorTests : IDisposable
{
    private const int ServerId = 913243;
    private const string ServerName = "az-sql";

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;
    private readonly GoogleProjectAllowlist _savedProjects = GoogleProjectAllowlist.Current;

    public AzureSqlInstancesIngestorTests()
    {
        Fakes.Allow();
        GoogleCloudClientTests.Allow();
    }

    public void Dispose()
    {
        AzureSubscriptionAllowlist.Current = _saved;
        GoogleProjectAllowlist.Current = _savedProjects;
    }

    private static string Database(string name, string extra = "")
        => "{\"name\":\"" + name + "\",\"sku\":{\"name\":\"Standard\"},\"properties\":{\"status\":\"Online\",\"currentServiceObjectiveName\":\"S1\",\"zoneRedundant\":false" + extra + "}}";

    private static AzureSqlInstancesIngestor Ingestor(NpgsqlDataSource store, Fakes.FakeHandler handler)
        => new(store, new HttpClient(handler), () => new Fakes.FakeCredential());

    private static async Task<List<string>> StoredAsync(NpgsqlDataSource store, int serverId, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = store.CreateCommand(
            "SELECT concat_ws('|', row_kind, item_id, role, state, instance_class, availability) FROM collect.instance_cloud_state WHERE server_id = $1 ORDER BY item_id");
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    [Fact]
    public Task AServer_StoresEachDatabaseButMaster_AndAFailedPageStoresNothing() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var secondPage = HttpStatusCode.InternalServerError;
        var handler = new Fakes.FakeHandler(url => url.EndsWith("page2", StringComparison.Ordinal)
            ? new HttpResponseMessage(secondPage) { Content = new StringContent("{\"value\":[" + Database("orders-copy", ",\"secondaryType\":\"Geo\"") + "]}") }
            : new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("{\"value\":[" + Database("master") + "," + Database("orders") + "],\"nextLink\":\"https://management.azure.com/page2\"}"),
            });
        Task<RdsIngestOutcome> RunAsync(int serverId, string? database)
            => Ingestor(store, handler).IngestAsync(serverId, ServerName, Fakes.SqlHost, Fakes.SqlServerId, database, ct);

        await Assert.ThrowsAsync<InvalidOperationException>(() => RunAsync(ServerId, null));
        Assert.Empty(await StoredAsync(store, ServerId, ct));

        secondPage = HttpStatusCode.OK;
        Assert.Equal(2, (await RunAsync(ServerId, null)).Rows);
        Assert.Equal(
            ["member|orders|primary|Online|S1|not zone-redundant", "member|orders-copy|secondary|Online|S1|not zone-redundant"], await StoredAsync(store, ServerId, ct));

        Assert.Equal(1, (await RunAsync(ServerId + 1, "Orders")).Rows);
        await Assert.ThrowsAsync<AzureMonitorPreconditionException>(() => RunAsync(ServerId + 1, "gone"));
    });

    [Fact]
    public void AManagedInstance_IsOneRow_WithItsSizeAndState()
    {
        var row = AzureSqlInstancesIngestor.ManagedInstanceRow(
            "{\"name\":\"orders-mi\",\"sku\":{\"name\":\"GP_Gen5\"},\"properties\":{\"state\":\"Ready\",\"vCores\":4,\"zoneRedundant\":true}}", DateTime.UtcNow);
        Assert.Equal(("orders-mi", "primary", "Ready", "GP_Gen5, 4 vCores", "zone-redundant"), (row.ItemId, row.Role, row.State, row.InstanceClass, row.Availability));
    }

    [Fact]
    public Task TheRunner_SendsAnAzureSqlTargetToAzure_AndACloudSqlTargetToGoogle() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var azure = new Fakes.FakeHandler(url => url.Contains("/databases?", StringComparison.Ordinal)
            ? new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("{\"value\":[" + Database("orders") + "]}") } : Fakes.Json());
        var google = new GoogleCloudClientTests.FakeHandler(_ => GoogleCloudClientTests.Json("{\"unit\":\"1\"}"));
        var http = new HttpClient(azure);
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        runner.UseAzureSqlInstancesIngestorForTests(Ingestor(store, azure));
        runner.UseAzureMetricsIngestorForTests(new AzureMonitorMetricsIngestor(store, http, () => new Fakes.FakeCredential()));
        runner.UseAzureEventsIngestorForTests(new AzureActivityLogIngestor(store, http, () => new Fakes.FakeCredential()));
        runner.UseGoogleMetricsIngestorForTests(new GoogleMonitorMetricsIngestor(store, new HttpClient(google), new GoogleCloudClientTests.FakeToken().Get));

        ServerRuntime Server(CollectorTargetInfo target) => new()
        {
            Config = new MonitoredServer
            {
                Name = ServerName, Host = "tcp:" + Fakes.SqlHost + ",1433", AzureResourceId = target.AzureResourceId, GoogleResourceName = target.GoogleResourceName,
            },
            ConnectionString = "Server=az-sql",
            Target = target,
            StorageName = ServerName,
            ServerId = ServerId,
        };

        var target = new CollectorTargetInfo { IsAzureSqlDb = true, AzureResourceId = Fakes.SqlServerId };
        Assert.True(InstanceCloudStateCollector.Instance.AppliesTo(target));
        Assert.False(InstanceCloudStateCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureSqlDb = true }));
        Assert.False(InstanceCloudStateCollector.Instance.AppliesTo(new CollectorTargetInfo { AzureResourceId = Fakes.SqlServerId }));
        Assert.Equal(1, (await runner.IngestInstanceCloudStateAsync(Server(target), ct)).Rows);
        await runner.IngestInstanceCloudMetricsAsync(Server(target), ct);
        await runner.IngestInstanceCloudEventsAsync(Server(target), ct);
        Assert.Contains(azure.Urls, u => u.Contains("/databases/orders/providers/Microsoft.Insights/metricDefinitions", StringComparison.Ordinal));
        Assert.Contains(azure.Urls, u => u.Contains("eventtypes/management", StringComparison.Ordinal));
        Assert.Empty(google.Urls);

        var asked = azure.Urls.Count;
        await runner.IngestInstanceCloudMetricsAsync(Server(new CollectorTargetInfo { IsCloudSql = true, GoogleResourceName = GoogleCloudClientTests.CloudSql }), ct);
        Assert.NotEmpty(google.Urls);
        Assert.Equal(asked, azure.Urls.Count);
    });
}
