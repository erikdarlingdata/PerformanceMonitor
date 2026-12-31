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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Fakes = Darling.Tests.AzureMonitorMetricsIngestorTests;

namespace Darling.Tests;

/// <summary>
/// <see cref="AzureActivityLogIngestor"/> over a fake handler and credential and a live store: which events it keeps, that an event is
/// stored once, where it sends its token, and what <c>get_pg_instance_events</c> serves from it.
/// </summary>
// #1776 own-store: each test mints its store through ScratchPostgres. It reads the clock and sets the subscription allow list (#5602).
[Collection("timing")]
public sealed class AzureActivityLogIngestorTests : IDisposable
{
    private const int ServerId = 912395;
    private const string ServerName = "az-events";
    private const string Provider = "Microsoft.DBforPostgreSQL/flexibleServers/";
    private static readonly DateTime Now = new(2026, 12, 25, 8, 0, 30, DateTimeKind.Utc);

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;

    public AzureActivityLogIngestorTests() => Fakes.Allow();

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    private static string Event(string operation, string status, string time, string child = "", string category = "Administrative")
        => "{\"category\":{\"value\":\"" + category + "\"},\"operationName\":{\"value\":\"" + operation + "\",\"localizedValue\":\"localized-marker\"},\"status\":{\"value\":\""
            + status + "\"},\"eventTimestamp\":\"" + time + "\",\"resourceId\":\"" + Fakes.ResourceId + child + "\"}";

    private static HttpResponseMessage Answer(string? nextLink, params string[] events)
        => new(HttpStatusCode.OK)
        {
            Content = new StringContent("{\"value\":[" + string.Join(",", events) + "]" + (nextLink is null ? "" : ",\"nextLink\":\"" + nextLink + "\"") + "}"),
        };

    private static AzureActivityLogIngestor Ingestor(NpgsqlDataSource store, Fakes.FakeHandler handler, DateTime now)
        => new(store, new HttpClient(handler), () => new Fakes.FakeCredential()) { UtcNow = () => now };

    private static Task<RdsIngestOutcome> RunAsync(AzureActivityLogIngestor ingestor, CancellationToken ct)
        => ingestor.IngestAsync(ServerId, ServerName, Fakes.Host, Fakes.ResourceId, ct);

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure Activity Log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "azure-postgres", 16, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'az-events', 'az-events', TRUE)", ServerId);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    private static async Task<List<(DateTime Time, string Source, string Kind, string Categories, string Message)>> StoredAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        var rows = new List<(DateTime, string, string, string, string)>();
        await using var command = store.CreateCommand(
            "SELECT event_time, source_type || ':' || source_id, event_kind, categories, message FROM collect.pg_instance_events WHERE server_id = $1 ORDER BY event_time");
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetDateTime(0), reader.GetString(1), reader.GetString(2), reader.GetString(3), reader.GetString(4)));
        }

        return rows;
    }

    [Fact]
    public async Task OneAnswer_KeepsTheFinishedActions_AndNamesTheirKinds()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => Answer(null,
                Event(Provider + "restart/action", "Started", "2026-12-25T07:00:01Z"),
                Event(Provider + "restart/action", "Accepted", "2026-12-25T07:00:02Z"),
                Event(Provider + "restart/action", "Succeeded", "2026-12-25T07:00:03Z"),
                Event(Provider + "write", "Succeeded", "2026-12-25T07:00:04Z"),
                Event(Provider + "configurations/write", "Succeeded", "2026-12-25T07:00:05Z", "/configurations/max_connections"),
                Event(Provider + "firewallRules/write", "Succeeded", "2026-12-25T07:00:06Z", "/firewallRules/office"),
                Event(Provider + "restart/action", "Failed", "2026-12-25T07:00:07Z"),
                Event(Provider + "read", "Running", "2026-12-25T07:00:08Z"),
                Event(Provider + "read", "Succeeded", "2026-12-25T07:00:09Z"),
                Event(Provider + "write", "Succeeded", "2026-12-25T07:00:10Z", category: "Policy"),
                Event(Provider + "configurations/write", "Failed", "2026-12-25T07:00:11Z", "/configurations/free text marker"),
                "{\"category\":{\"value\":\"Administrative\"},\"status\":null}"));

            Assert.Equal(6, (await RunAsync(Ingestor(store, handler, Now), ct)).Rows);

            var stored = await StoredAsync(store, ct);
            Assert.Equal(
                [("restart", "flexibleServers/restart/action"), ("other", "flexibleServers/write"), ("parameter_change", "flexibleServers/configurations/write"),
                    ("other", "flexibleServers/firewallRules/write"), ("other", "flexibleServers/restart/action"), ("other", "flexibleServers/configurations/write")],
                stored.Select(r => (r.Kind, r.Categories)));
            Assert.All(stored, r => Assert.Equal("flexible-server:orders-db", r.Source));
            Assert.Contains("max_connections", stored[2].Message, StringComparison.Ordinal);
            Assert.All(stored, r => Assert.DoesNotContain("marker", r.Message, StringComparison.Ordinal));
            /* Without $select Azure sends the caller's name and address. */
            Assert.Contains("$select=eventTimestamp,category,operationName,status,resourceId", Assert.Single(handler.Urls), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AHorizonDbCluster_KeepsItsOwnAndItsPoolsEvents()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            const string clusters = "Microsoft.HorizonDb/clusters/";
            string ClusterEvent(string operation, string status, string time, string child)
                => Event(clusters + operation, status, time, child).Replace(Fakes.ResourceId, Fakes.HorizonResourceId, StringComparison.Ordinal);
            var handler = new Fakes.FakeHandler(_ => Answer(null,
                ClusterEvent("pools/restart/action", "Accepted", "2026-12-25T07:00:01Z", "/pools/defaultpool"),
                ClusterEvent("pools/restart/action", "Succeeded", "2026-12-25T07:00:02Z", "/pools/defaultpool"),
                ClusterEvent("pools/write", "Succeeded", "2026-12-25T07:00:03Z", "/pools/defaultpool"),
                ClusterEvent("write", "Succeeded", "2026-12-25T07:00:04Z", ""),
                ClusterEvent("pools/restart/action", "Failed", "2026-12-25T07:00:05Z", "/pools/defaultpool")));

            await Ingestor(store, handler, Now).IngestAsync(ServerId, ServerName, Fakes.HorizonHost, Fakes.HorizonResourceId, ct);

            var stored = await StoredAsync(store, ct);
            Assert.Equal(
                [("restart", "clusters/pools/restart/action"), ("other", "clusters/pools/write"), ("other", "clusters/write"), ("other", "clusters/pools/restart/action")],
                stored.Select(r => (r.Kind, r.Categories)));
            Assert.All(stored, r => Assert.Equal("horizondb-cluster:orders-hz", r.Source));
            Assert.Contains("resourceUri eq '" + Fakes.HorizonResourceId + "'", Uri.UnescapeDataString(Assert.Single(handler.Urls)), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheSameAnswerTwice_StoresASevenDecimalTimeOnce_AndTheReadStartsADayBeforeTheLastRunThatWorked()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => Answer(null, Event(Provider + "restart/action", "Succeeded", "2026-12-25T07:38:49.1234567Z")));
            var ingestor = Ingestor(store, handler, Now);

            Assert.Equal(1, (await RunAsync(ingestor, ct)).Rows);
            Assert.Equal(0, (await RunAsync(ingestor, ct)).Rows);
            Assert.Single(await StoredAsync(store, ct));

            await using (var log = store.CreateCommand(
                "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected) "
                + "VALUES (1, $1, 'az-events', 'pg_instance_events', $2, 'SUCCESS', 0), (2, $1, 'az-events', 'pg_instance_events', $3, 'ERROR', 0)"))
            {
                log.Parameters.AddWithValue(ServerId);
                log.Parameters.AddWithValue(DateTime.SpecifyKind(Now.AddDays(-3), DateTimeKind.Unspecified));
                log.Parameters.AddWithValue(DateTime.SpecifyKind(Now.AddDays(-1), DateTimeKind.Unspecified));
                await log.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0, (await RunAsync(ingestor, ct)).Rows);
            Assert.Contains("ge '2026-12-24T08:00:30Z'", Uri.UnescapeDataString(handler.Urls[0]), StringComparison.Ordinal);
            Assert.Contains("ge '2026-12-21T08:00:30Z'", Uri.UnescapeDataString(handler.Urls[2]), StringComparison.Ordinal);

            /* #13524: the stored event shows that the server is not new, so its runs stopped longer ago than the log goes. */
            await using (var purge = store.CreateCommand("DELETE FROM collect.collection_log WHERE server_id = $1 AND status = 'SUCCESS'"))
            {
                purge.Parameters.AddWithValue(ServerId);
                await purge.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0, (await RunAsync(ingestor, ct)).Rows);
            Assert.Contains("ge '2026-12-11T09:00:30Z'", Uri.UnescapeDataString(handler.Urls[3]), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ANextPage_IsReadOnTheManagementHost_AndNeverAskedForElsewhere()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            foreach (var other in new[] { "https://management.azure.com.example.org/page2", "https://example.org/page2" })
            {
                var refused = new Fakes.FakeHandler(url => url.EndsWith("page2", StringComparison.Ordinal)
                    ? Answer(null) : Answer(other, Event(Provider + "restart/action", "Succeeded", "2026-12-25T07:00:03Z")));
                var fault = await Assert.ThrowsAsync<InvalidOperationException>(() => RunAsync(Ingestor(store, refused, Now), ct));
                Assert.DoesNotContain("example.org", fault.ToString(), StringComparison.Ordinal);
                Assert.Single(refused.Urls);
                Assert.Empty(await StoredAsync(store, ct));
            }

            var followed = new Fakes.FakeHandler(url => url.EndsWith("page2", StringComparison.Ordinal)
                ? Answer(null, Event(Provider + "write", "Succeeded", "2026-12-25T07:00:02Z"))
                : Answer("https://management.azure.com/page2", Event(Provider + "restart/action", "Succeeded", "2026-12-25T07:00:03Z")));
            Assert.Equal(2, (await RunAsync(Ingestor(store, followed, Now), ct)).Rows);
            Assert.Equal(2, followed.Urls.Count);

            /* Out of time on the second page: the first one is stored and the run says that events can be missing. */
            var late = new Fakes.FakeHandler(url => url.EndsWith("page2", StringComparison.Ordinal)
                ? throw new TaskCanceledException()
                : Answer("https://management.azure.com/page2", Event(Provider + "restart/action", "Succeeded", "2026-12-25T07:30:00Z")));
            var cut = await RunAsync(Ingestor(store, late, Now), ct);
            Assert.Equal(1, cut.Rows);
            Assert.Contains("[cloud_events_part_read=1]", cut.ReadGapNote, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AnAzureSqlServer_StoresADoubledEventOnce_AndNoEventOfASystemDatabase()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            const string Sql = "Microsoft.Sql/servers/";
            static string SqlEvent(string operation, string status, string time, string child = "")
                => Event(Sql + operation, status, time, child).Replace(Fakes.ResourceId, Fakes.SqlServerId, StringComparison.Ordinal);
            /* Azure writes the second record of a change with its resource id in upper case. */
            static string Copy(string operation, string status, string time, string child = "")
                => SqlEvent(operation, status, time, child).Replace(Fakes.SqlServerId + child, (Fakes.SqlServerId + child).ToUpperInvariant(), StringComparison.Ordinal);

            var handler = new Fakes.FakeHandler(_ => Answer(null,
                SqlEvent("databases/write", "Succeeded", "2026-12-25T07:00:01Z", "/databases/orders"),
                Copy("databases/write", "Succeeded", "2026-12-25T07:00:05Z", "/databases/orders"),
                Copy("write", "Succeeded", "2026-12-25T07:05:00Z"),
                SqlEvent("write", "Succeeded", "2026-12-25T07:05:03Z"),
                SqlEvent("databases/write", "Failed", "2026-12-25T07:10:01Z", "/databases/master"),
                Copy("databases/write", "Failed", "2026-12-25T07:10:02Z"),
                SqlEvent("databases/failover/action", "Succeeded", "2026-12-25T07:20:00Z", "/databases/billing"),
                SqlEvent("failoverGroups/failover/action", "Failed", "2026-12-25T07:30:00Z", "/failoverGroups/fg"),
                SqlEvent("firewallRules/write", "Succeeded", "2026-12-25T07:40:00Z", "/firewallRules/office"),
                Copy("firewallRules/write", "Succeeded", "2026-12-25T07:40:10Z"),
                Copy("write", "Succeeded", "2026-12-25T06:50:00Z")));

            async Task<List<(string Source, string Kind, string Operation)>> RunSqlAsync(int serverId, string? database)
            {
                await Ingestor(store, handler, Now).IngestAsync(
                    serverId, ServerName, Fakes.SqlHost, Fakes.SqlServerId, ct, InstanceCloudEventsCollector.Instance, database);
                var rows = new List<(string, string, string)>();
                await using var command = store.CreateCommand(
                    "SELECT source_type || ':' || source_id, event_kind, categories FROM collect.instance_cloud_events WHERE server_id = $1 ORDER BY event_time");
                command.Parameters.AddWithValue(serverId);
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    rows.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
                }

                return rows;
            }

            (string, string, string)[] expected =
            [
                ("azure-sql-server:orders-sql", "other", "servers/write"),
                ("azure-sql-server:orders", "other", "servers/databases/write"),
                ("azure-sql-server:orders-sql", "other", "servers/write"),
                ("azure-sql-server:billing", "failover", "servers/databases/failover/action"),
                ("azure-sql-server:orders-sql", "other", "servers/failoverGroups/failover/action"),
                ("azure-sql-server:orders-sql", "other", "servers/firewallRules/write"),
            ];
            Assert.Equal(expected, await RunSqlAsync(ServerId, null));
            Assert.Equal(expected, await RunSqlAsync(ServerId, null));
            Assert.Equal(expected.Where(e => !e.Item1.EndsWith("billing", StringComparison.Ordinal)), await RunSqlAsync(ServerId + 1, "orders"));

            /* The copy is published before its original, then the window of a later run starts between the two. */
            const string Changed = "2026-12-25T07:59:01Z", CopiedAt = "2026-12-25T07:59:05Z";
            var original = SqlEvent("databases/write", "Succeeded", Changed, "/databases/orders");
            var copy = Copy("databases/write", "Succeeded", CopiedAt, "/databases/orders");
            var published = new[] { copy };
            var late = new Fakes.FakeHandler(_ => Answer(null, published));
            async Task<int> RunLateAsync(DateTime now) => (await Ingestor(store, late, now).IngestAsync(
                ServerId + 2, ServerName, Fakes.SqlHost, Fakes.SqlServerId, ct, InstanceCloudEventsCollector.Instance)).Rows;
            Assert.Equal(0, await RunLateAsync(Now));
            published = [copy, original];
            Assert.Equal(1, await RunLateAsync(Now.AddMinutes(15)));
            published = [copy];
            var between = new DateTime(2026, 12, 26, 7, 59, 3, DateTimeKind.Utc);
            await using (var log = store.CreateCommand(
                "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES (3, $1, $2, 'instance_cloud_events', $3, 'SUCCESS')"))
            {
                log.Parameters.AddWithValue(ServerId + 2);
                log.Parameters.AddWithValue(ServerName);
                log.Parameters.AddWithValue(DarlingMcpTestData.Naive(between));
                await log.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0, await RunLateAsync(between));
            await using (var forget = store.CreateCommand("DELETE FROM collect.collection_log WHERE log_id = 3"))
            {
                await forget.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(1, await RunLateAsync(Now.AddMinutes(45)));
        });
    }

    [Fact]
    public async Task ARefusedRead_IsAPrecondition_AndNeverCarriesTheBody()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-body-marker") });
            var fault = await Assert.ThrowsAsync<AzureMonitorPreconditionException>(() => RunAsync(Ingestor(store, handler, Now), ct));
            Assert.DoesNotContain("answer-body-marker", fault.ToString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheEventsTool_NamesTheMissingResourceId_ThenServesTheEvents_WithNoClusterOnAzure()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            async Task<JsonElement> ToolAsync()
            {
                using var doc = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(store, ServerName, cancellationToken: ct));
                return doc.RootElement.Clone();
            }

            var missing = await ToolAsync();
            Assert.Equal("not_collected", missing.GetProperty("events_status").GetString());
            Assert.Contains("azure_resource_id", missing.GetProperty("events_note").GetString(), StringComparison.Ordinal);

            await using (var command = store.CreateCommand("UPDATE config.config_monitored_servers SET azure_resource_id = $2 WHERE server_id = $1"))
            {
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(Fakes.ResourceId);
                await command.ExecuteNonQueryAsync(ct);
            }

            /* An offline server with nothing stored: the reason stands for both lists and the cluster panels stay away. */
            await using (var down = store.CreateCommand("UPDATE servers SET connect_down_since = now() - INTERVAL '2 hours' WHERE server_id = $1"))
            {
                down.Parameters.AddWithValue(ServerId);
                Assert.Equal(1, await down.ExecuteNonQueryAsync(ct));
            }

            var offline = await ToolAsync();
            Assert.Equal("unavailable", offline.GetProperty("events_status").GetString());
            Assert.Equal("not_collected", offline.GetProperty("cluster_status").GetString());

            var now = DateTime.UtcNow;
            var at = now.AddMinutes(-5).ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);
            var runner = new DarlingCollectorRunner(
                store, new CollectorDeltaCalculator(),
                databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
            runner.UseAzureEventsIngestorForTests(Ingestor(store, new Fakes.FakeHandler(_ => Answer(null, Event(Provider + "restart/action", "Succeeded", at))), now));
            var run = await runner.IngestPgInstanceEventsAsync(new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = Fakes.Host, AzureResourceId = Fakes.ResourceId },
                ConnectionString = $"Host={Fakes.Host};Port=1;Username=none;Password=none;Database=none;Timeout=3",
                Target = new CollectorTargetInfo
                {
                    Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 16, IsAzurePostgres = true, AzureResourceId = Fakes.ResourceId,
                },
                StorageName = ServerName,
                ServerId = ServerId,
            }, ct);
            Assert.Equal(1, run.Rows);

            var served = await ToolAsync();
            Assert.Equal("restart", Assert.Single(served.GetProperty("events").EnumerateArray()).GetProperty("event_kind").GetString());
            Assert.Equal(JsonValueKind.Null, served.GetProperty("events_status").ValueKind);
            Assert.Equal("not_collected", served.GetProperty("cluster_status").GetString());
        });
    }
}
