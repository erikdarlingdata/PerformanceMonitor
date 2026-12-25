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
using System.Text.Json;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Fakes = Darling.Tests.GoogleCloudClientTests;

namespace Darling.Tests;

/// <summary><see cref="GoogleInstancesIngestor"/> over Google's answers, and one run through the worker's dispatch into a live store (#13239).</summary>
// #1776 own-store: the live test mints its store through ScratchPostgres. The class sets the project allow list (#5602).
[Collection("timing")]
public sealed class GoogleInstancesIngestorTests : IDisposable
{
    private const int ServerId = 913239;
    private const string ServerName = "g-instances";
    private const string Running = "POSTGRES_17_9.R20261126.04_14";
    private static readonly DateTime Now = new(2026, 12, 25, 18, 0, 0, DateTimeKind.Utc);

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;

    public GoogleInstancesIngestorTests() => Fakes.Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    private static GoogleResourceName Named(string name) => GoogleResourceSettings.Parse(name)!;

    private static string Sql(string name, string? master = null, string availability = "ZONAL", string extra = "")
        => $"{{\"name\":\"{name}\",\"state\":\"RUNNABLE\",\"maintenanceVersion\":\"{Running}\""
            + (master is null ? "" : $",\"masterInstanceName\":\"{master}\"") + extra
            + $",\"settings\":{{\"tier\":\"db-g1-small\",\"availabilityType\":\"{availability}\",\"dataDiskType\":\"PD_SSD\"}}}}";

    private static string Items(params string[] items) => "{\"items\":[" + string.Join(",", items) + "]}";

    private static string Own(string instance) => "orders-project:" + instance;

    private static List<PgInstanceClusterCollector.Row> SqlRows(params string[] items)
        => GoogleInstancesIngestor.CloudSqlRows([Items(items)], Named(Fakes.CloudSql), Now);

    [Fact]
    public void CloudSql_AskedFromAReplica_ListsThePrimaryAndEveryReplicaUnderIt()
    {
        var rows = SqlRows(
            Sql("orders-main", availability: "REGIONAL"), Sql("orders-db", Own("orders-main")), Sql("orders-second", Own("orders-db")),
            Sql("billing-db"), Sql("billing-copy", "other-project:orders-main"));

        Assert.Equal(
            [("orders-db", "replica", "ZONAL"), ("orders-main", "instance", "REGIONAL"), ("orders-second", "replica", "ZONAL")],
            rows.Select(r => (r.ItemId, r.Role!, r.Availability!)));
        Assert.All(rows, r => Assert.Equal(("RUNNABLE", "db-g1-small", "PD_SSD", (DateTime?)Now), (r.State!, r.InstanceClass!, r.StorageType!, r.ObservedTime)));
    }

    [Fact]
    public void CloudSql_AMissingInstanceIsASetupFault_AndALoopOfPrimariesEnds()
    {
        Assert.Contains("orders-db", Assert.Throws<GoogleCloudPreconditionException>(() => SqlRows(Sql("billing-db"))).Message, StringComparison.Ordinal);
        Assert.Contains(SqlRows(Sql("orders-db", Own("orders-b")), Sql("orders-b", Own("orders-db"))), r => r.ItemId == "orders-db");
    }

    [Fact]
    public void CloudSql_ListsScheduledMaintenance_AndOnlyANewerVersion()
    {
        var rows = SqlRows(
            Sql("orders-db", extra: ",\"scheduledMaintenance\":{\"startTime\":\"2026-12-30T04:00:00Z\",\"canReschedule\":true,\"scheduleDeadlineTime\":\"2027-01-06T04:00:00Z\"}"
                + ",\"availableMaintenanceVersions\":[\"POSTGRES_17_12.R20261210.01_02\",\"" + Running + "\"]"),
            Sql("orders-copy", Own("orders-db"), extra: ",\"availableMaintenanceVersions\":[\"" + Running + "\"]"))
            .Where(r => r.RowKind == PgInstanceClusterCollector.MaintenanceKind).ToList();

        Assert.Equal(
            [("orders-db", "scheduled-maintenance", (DateTime?)new DateTime(2026, 12, 30, 4, 0, 0, DateTimeKind.Utc)), ("orders-db", "maintenance-version", null)],
            rows.Select(r => (r.ItemId, r.Action!, r.CurrentApplyDate)));
        Assert.Contains("2027-01-06", rows[0].Description, StringComparison.Ordinal);
        Assert.Contains("POSTGRES_17_12.R20261210.01_02", rows[1].Description, StringComparison.Ordinal);
        Assert.Contains(Running, rows[1].Description, StringComparison.Ordinal);
    }

    [Fact]
    public void AlloyDb_ListsThePrimaryThePoolAndTheClustersMaintenance()
    {
        const string path = "projects/orders-project/locations/us-east1/clusters/orders-cluster/instances/";
        var rows = GoogleInstancesIngestor.AlloyDbRows(
            ["{\"instances\":[{\"name\":\"" + path + "orders-primary\",\"state\":\"READY\",\"instanceType\":\"PRIMARY\",\"availabilityType\":\"ZONAL\",\"machineConfig\":{\"cpuCount\":2}},"
                + "{\"name\":\"" + path + "orders-read\",\"state\":\"READY\",\"instanceType\":\"READ_POOL\",\"machineConfig\":{\"cpuCount\":2},\"readPoolConfig\":{\"nodeCount\":3}}]}"],
            "{\"maintenanceSchedule\":{\"startTime\":\"2026-12-30T04:00:00Z\"}}", Named(Fakes.AlloyDb), Now);

        Assert.Equal(
            [("orders-primary", "writer", "2 vCPU", "ZONAL", null), ("orders-read", "reader", "2 vCPU, 3 nodes", null, null),
                ("orders-cluster", null, null, null, "scheduled-maintenance")],
            rows.Select(r => (r.ItemId, r.Role, r.InstanceClass, r.Availability, r.Action)));
    }

    [Fact]
    public async Task ARefusedRead_NamesTheRole_AndNotTheToken()
    {
        await using var store = NpgsqlDataSource.Create("Host=g-instances;Port=1;Username=none;Password=none;Database=none;Timeout=3");
        var fault = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => Ingestor(
                store, new Fakes.FakeHandler(_ => new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-body-marker") }))
            .IngestAsync(ServerId, ServerName, Fakes.CloudSql, isAlloyDb: false, TestContext.Current.CancellationToken));
        var token = await new Fakes.FakeToken().GetAccessTokenForRequestAsync(cancellationToken: TestContext.Current.CancellationToken);

        Assert.Contains("roles/cloudsql.viewer", fault.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(token, fault.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("answer-body-marker", fault.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false, "{\"warnings\":[{\"code\":\"REGION_UNREACHABLE\"}],\"items\":[]}")]
    [InlineData(true, "{\"unreachable\":[\"us-east1-b\"],\"instances\":[]}")]
    public async Task AListWithoutAnUnreachableRegion_IsRetried_AndIsNotASetupFault(bool isAlloyDb, string answer)
    {
        await using var store = NpgsqlDataSource.Create("Host=g-instances;Port=1;Username=none;Password=none;Database=none;Timeout=3");
        await Assert.ThrowsAsync<InvalidOperationException>(() => Ingestor(store, new Fakes.FakeHandler(_ => Fakes.Json(answer)))
            .IngestAsync(ServerId, ServerName, isAlloyDb ? Fakes.AlloyDb : Fakes.CloudSql, isAlloyDb, TestContext.Current.CancellationToken));
    }

    private static GoogleInstancesIngestor Ingestor(NpgsqlDataSource store, Fakes.FakeHandler handler)
        => new(store, new HttpClient(handler), () => Task.FromResult<ITokenAccess>(new Fakes.FakeToken()));

    [Fact]
    public Task ASqlServersDispatch_StoresTheInstancesInItsOwnTable() => GoogleMonitorCpuIngestorTests.WithStoreAsync(async (store, ct) =>
    {
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        runner.UseGoogleInstancesIngestorForTests(Ingestor(store, new Fakes.FakeHandler(_ => Fakes.Json(Items(Sql("orders-db"))))));

        var run = await runner.IngestInstanceCloudStateAsync(new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName, GoogleResourceName = Fakes.CloudSql },
            ConnectionString = "Server=g-instances",
            Target = new CollectorTargetInfo { IsCloudSql = true, GoogleResourceName = Fakes.CloudSql },
            StorageName = ServerName,
            ServerId = ServerId,
        }, ct);

        Assert.Equal(1, run.Rows);
        await using var command = store.CreateCommand(
            "SELECT (SELECT string_agg(item_id || ' ' || state, ',') FROM collect.instance_cloud_state), (SELECT COUNT(*) FROM collect.pg_instance_cluster)");
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("orders-db RUNNABLE", reader.GetString(0));
        Assert.Equal(0L, reader.GetInt64(1));
    });

    [Fact]
    public async Task TheTool_ShowsTheInstancesOfATwoPageList_ThatTheDispatchStored()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Google instances test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.CloudSqlPostgres, 17, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled, google_resource_name) VALUES ($1, 'g-instances', 'g-instances', TRUE, $2)",
                ServerId, Fakes.CloudSql);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var handler = new Fakes.FakeHandler(url => Fakes.Json(url.Contains("pageToken=more", StringComparison.Ordinal)
            ? Items(Sql("orders-copy", Own("orders-db")))
            : "{\"nextPageToken\":\"more\"," + Items(Sql("orders-db", availability: "REGIONAL"))[1..]));
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        runner.UseGoogleInstancesIngestorForTests(Ingestor(store, handler));
        var target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsCloudSqlPostgres = true, GoogleResourceName = Fakes.CloudSql,
        };
        Assert.True(PgInstanceClusterCollector.Instance.AppliesTo(target));
        var run = await runner.IngestPgInstanceClusterAsync(new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName, GoogleResourceName = Fakes.CloudSql },
            ConnectionString = "Host=g-instances;Port=1;Username=none;Password=none;Database=none;Timeout=3",
            Target = target,
            StorageName = ServerName,
            ServerId = ServerId,
        }, ct);
        Assert.Equal(2, run.Rows);

        using var doc = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(store, ServerName, cancellationToken: ct));
        Assert.Equal(
            [("orders-copy", "replica", "ZONAL"), ("orders-db", "instance", "REGIONAL")],
            doc.RootElement.GetProperty("cluster_members").EnumerateArray().Select(m =>
                (m.GetProperty("member_id").GetString()!, m.GetProperty("role").GetString()!, m.GetProperty("availability").GetString()!)));
        Assert.All(doc.RootElement.GetProperty("cluster_members").EnumerateArray(), m =>
        {
            Assert.Equal("RUNNABLE", m.GetProperty("state").GetString());
            Assert.Equal("db-g1-small", m.GetProperty("instance_class").GetString());
            Assert.Equal("PD_SSD", m.GetProperty("storage_type").GetString());
        });
        Assert.DoesNotContain("AWS", doc.RootElement.GetProperty("cluster_note").GetString(), StringComparison.Ordinal);
    }
}
