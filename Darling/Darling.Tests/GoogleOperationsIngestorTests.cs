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
using Google.Apis.Auth.OAuth2;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Fakes = Darling.Tests.GoogleCloudClientTests;

namespace Darling.Tests;

/// <summary><see cref="GoogleOperationsIngestor"/> over a fake handler, a fake token and a live store, and what the reads answer for a Google
/// server with and without its resource name (#13213).</summary>
// #1776 own-store: each test mints its store through ScratchPostgres. It reads the clock and sets the project allow list (#5602).
[Collection("timing")]
public sealed class GoogleOperationsIngestorTests : IDisposable
{
    private const int ServerId = 913213;
    private const string ServerName = "g-events";
    private const string Region = "projects/orders-project/locations/us-east1/";
    private static readonly DateTime Now = new(2026, 12, 25, 18, 0, 30, DateTimeKind.Utc);

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;

    public GoogleOperationsIngestorTests() => Fakes.Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    private static string Sql(string type, string end, string status = "DONE", bool failed = false, string start = "2026-12-25T15:42:04.172Z")
        => $"{{\"name\":\"n\",\"operationType\":\"{type}\",\"status\":\"{status}\",\"insertTime\":\"{start}\",\"startTime\":\"{start}\""
            + (end.Length == 0 ? "" : $",\"endTime\":\"{end}\"") + (failed ? ",\"error\":{\"errors\":[{\"code\":\"marker\"}]}" : "") + "}";

    private static HttpResponseMessage SqlAnswer(params string[] items) => Fakes.Json("{\"items\":[" + string.Join(",", items) + "]}");

    private static string Alloy(string verb, string target, string end, bool done = true, bool cancelled = false)
        => $"{{\"name\":\"n\",{(done ? "\"done\":true," : "")}\"metadata\":{{\"createTime\":\"2026-12-25T15:00:00.123456789Z\""
            + (done ? $",\"endTime\":\"{end}\"" : "") + $",\"target\":\"{Region}{target}\",\"verb\":\"{verb}\",\"requestedCancellation\":{(cancelled ? "true" : "false")}}}}}";

    private static GoogleOperationsIngestor Ingestor(NpgsqlDataSource store, Fakes.FakeHandler handler, DateTime? now = null)
        => new(store, new HttpClient(handler), () => Task.FromResult<ITokenAccess>(new Fakes.FakeToken())) { UtcNow = () => now ?? Now };

    private static Task<RdsIngestOutcome> RunAsync(GoogleOperationsIngestor ingestor, CancellationToken ct, string name = Fakes.CloudSql)
        => ingestor.IngestAsync(ServerId, ServerName, name, name == Fakes.AlloyDb, ct);

    private static async Task WithStoreAsync(string kind, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Google operations test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, kind, 17, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'g-events', 'g-events', TRUE)", ServerId);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    private static async Task SetNameAsync(NpgsqlDataSource store, string name, CancellationToken ct)
    {
        await using var command = store.CreateCommand("UPDATE config.config_monitored_servers SET google_resource_name = $2 WHERE server_id = $1");
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(name);
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    private static async Task<List<(string Source, string Kind, string Categories, string Message)>> StoredAsync(NpgsqlDataSource store, CancellationToken ct, string table = "pg_instance_events")
    {
        var rows = new List<(string, string, string, string)>();
        await using var command = store.CreateCommand(
            $"SELECT source_type || ':' || source_id, event_kind, categories, message FROM collect.{table} WHERE server_id = $1 ORDER BY event_time");
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3)));
        }

        return rows;
    }

    private static async Task<JsonElement> EventsToolAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(store, ServerName, cancellationToken: ct));
        return doc.RootElement.Clone();
    }

    [Fact]
    public async Task CloudSql_StoresEachFinishedOperationOnce_AndLeavesOutTheRoutineOnes()
    {
        await WithStoreAsync(MonitoredEngineKind.CloudSqlPostgres, async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => SqlAnswer(
                Sql("RESTART", "", status: "RUNNING"),
                Sql("DELETE_USER", "2026-12-25T15:44:09Z"),
                Sql("BACKUP_VOLUME", "2026-12-25T15:44:08Z"),
                Sql("UPDATE", "2026-12-25T15:44:04Z"),
                Sql("RESTART", "2026-12-25T15:44:03Z", failed: true),
                Sql("SELF_SERVICE_MAINTENANCE", "2026-12-25T15:44:02Z"),
                Sql("FAILOVER", "2026-12-25T15:44:01Z"),
                Sql("RESTART", "2026-12-25T15:44:00.007Z"),
                /* Ended before the look-back, so its stored key is not read and each run would store it again. */
                Sql("RESTART", "2026-12-20T15:44:00Z", start: "2026-12-20T15:42:00Z")));
            var ingestor = Ingestor(store, handler);

            Assert.Equal(5, (await RunAsync(ingestor, ct)).Rows);
            await LogRunAsync(store, "pg_instance_events", Now, ct);
            Assert.Equal(0, (await RunAsync(ingestor, ct)).Rows);

            var stored = await StoredAsync(store, ct);
            Assert.Equal(
                [("restart", "RESTART"), ("failover", "FAILOVER"), ("maintenance", "SELF_SERVICE_MAINTENANCE"), ("other", "RESTART"), ("other", "UPDATE")],
                stored.Select(r => (r.Kind, r.Categories)));
            Assert.All(stored, r => Assert.Equal("cloudsql-instance:orders-db", r.Source));
            Assert.All(stored, r => Assert.Contains("15:42:04", r.Message, StringComparison.Ordinal));
            Assert.Contains("15:44:00", stored[0].Message, StringComparison.Ordinal);
            Assert.Contains("failed", stored[3].Message, StringComparison.Ordinal);
            Assert.Contains("instance=orders-db", handler.Urls[0], StringComparison.Ordinal);
            /* Google sends the caller's email address when it is asked for. */
            Assert.DoesNotContain("user", handler.Urls[0], StringComparison.OrdinalIgnoreCase);
        });
    }

    private static async Task LogRunAsync(NpgsqlDataSource store, string collector, DateTime at, CancellationToken ct)
    {
        await using var command = store.CreateCommand(
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
              VALUES ($1, $2, 'g-events', $3, $4, 'SUCCESS')");
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(at));
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ASqlServer_StoresItsOperationsInItsOwnTable_FromItsOwnLastRun()
    {
        await WithStoreAsync(MonitoredEngineKind.SqlServer, async (store, ct) =>
        {
            var answers = new List<string> { Sql("RESTART", "2026-12-25T15:44:00Z"), Sql("CREATE", "2026-12-25T15:43:00Z"), Sql("FAILOVER", "2026-12-23T15:42:30Z", start: "2026-12-23T15:42:00Z"), Sql("UPDATE", "2026-12-15T15:42:30Z", start: "2026-12-15T15:42:00Z") };
            var ingestor = Ingestor(store, new Fakes.FakeHandler(_ => SqlAnswer([.. answers])));
            Task<RdsIngestOutcome> Run() => ingestor.IngestAsync(ServerId, ServerName, Fakes.CloudSql, false, ct, InstanceCloudEventsCollector.Instance);

            /* A run of the PostgreSQL collector three days ago does not widen the first look-back of a day. */
            await LogRunAsync(store, "pg_instance_events", Now.AddDays(-3), ct);
            Assert.Equal(2, (await Run()).Rows);
            Assert.Equal([("other", "CREATE"), ("restart", "RESTART")], (await StoredAsync(store, ct, "instance_cloud_events")).Select(r => (r.Kind, r.Categories)));
            Assert.Empty(await StoredAsync(store, ct));

            /* A run of its own does, so the operation of two days ago is read. */
            await LogRunAsync(store, "instance_cloud_events", Now.AddDays(-3), ct);
            Assert.Equal(1, (await Run()).Rows);
            Assert.Equal(0, (await Run()).Rows);

            /* #13524: with events stored and no run left in the log, the read goes back as far as a catching-up run, to the operation of ten days ago. */
            await using (var purge = store.CreateCommand("DELETE FROM collect.collection_log WHERE server_id = $1"))
            {
                purge.Parameters.AddWithValue(ServerId);
                await purge.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(1, (await Run()).Rows);
            Assert.Equal(0, (await Run()).Rows);
        });
    }

    /// <summary>#13241: the three collectors wait for nothing on a server that cannot run them: not on Cloud SQL, or without its resource name.</summary>
    [Fact]
    public async Task ASqlServer_IsDueForTheCloudCollectors_OnlyOnRdsOrOnCloudSqlWithAName()
    {
        string[] cloud = ["instance_cloud_metrics", "instance_cloud_events", "instance_cloud_state"];
        await WithStoreAsync(MonitoredEngineKind.SqlServer, async (store, ct) =>
        {
            async Task<IEnumerable<string>> GatedAsync() =>
                (await FleetEngineGatedCollectors.ReadAsync(store, 30, ct)).TryGetValue(ServerId, out var names) ? names.Intersect(cloud) : [];

            Task<string?> NotCollectedAsync() => DarlingEngineCapability.NotCollectedStatusAsync(store, ServerId, ServerName, cloud[0], ct);

            await using (var command = store.CreateCommand("UPDATE collect.servers SET is_cloud_sql = FALSE"))
            {
                await command.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(3, (await GatedAsync()).Count());
            Assert.Contains("not_collected", await NotCollectedAsync(), StringComparison.Ordinal);

            await using (var command = store.CreateCommand("UPDATE collect.servers SET is_cloud_sql = TRUE"))
            {
                await command.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(3, (await GatedAsync()).Count());
            Assert.Null(await NotCollectedAsync());

            await SetNameAsync(store, Fakes.CloudSql, ct);
            Assert.Empty(await GatedAsync());

            /* #13242: Amazon RDS needs no name. */
            await using (var command = store.CreateCommand("UPDATE collect.servers SET is_cloud_sql = FALSE, is_aws_rds = TRUE"))
            {
                await command.ExecuteNonQueryAsync(ct);
            }

            Assert.Empty(await GatedAsync());
            Assert.Null(await NotCollectedAsync());
        });

        foreach (var name in cloud)
        {
            var collector = CollectorCatalog.Find(name)!;
            Assert.True(CollectorCatalog.AppliesTo(collector, new CollectorTargetInfo { IsCloudSql = true, GoogleResourceName = Fakes.CloudSql }));
            Assert.True(CollectorCatalog.AppliesTo(collector, new CollectorTargetInfo { IsAwsRds = true }));
            Assert.False(CollectorCatalog.AppliesTo(collector, new CollectorTargetInfo { IsCloudSql = true }));
            Assert.False(CollectorCatalog.AppliesTo(collector, new CollectorTargetInfo { GoogleResourceName = Fakes.CloudSql }));
        }
    }

    [Fact]
    public async Task CloudSql_NotesACutRead_OnlyWhenTheWindowWasNotCovered()
    {
        await WithStoreAsync(MonitoredEngineKind.CloudSqlPostgres, async (store, ct) =>
        {
            HttpResponseMessage Page(string start) => Fakes.Json("{\"nextPageToken\":\"more\",\"items\":[" + Sql("BACKUP", "2026-12-25T15:44:00Z", start: start) + "]}");

            var cut = await RunAsync(Ingestor(store, new Fakes.FakeHandler(_ => Page("2026-12-25T15:42:00Z"))), ct);
            Assert.Contains("[cloud_events_part_read=1]", cut.ReadGapNote, StringComparison.Ordinal);
            Assert.Null((await RunAsync(Ingestor(store, new Fakes.FakeHandler(_ => Page("2026-12-01T15:42:00Z"))), ct)).ReadGapNote);
        });
    }

    [Fact]
    public async Task AlloyDb_KeepsItsInstanceAndItsCluster_AndNoOtherOne()
    {
        await WithStoreAsync(MonitoredEngineKind.AlloyDbPostgres, async (store, ct) =>
        {
            const string cluster = "clusters/orders-cluster";
            const string primary = cluster + "/instances/orders-primary";
            var handler = new Fakes.FakeHandler(_ => Fakes.Json("{\"operations\":[" + string.Join(",",
                Alloy("update", cluster, "2026-12-25T15:05:03.488639266Z"),
                Alloy("restart", primary, "2026-12-25T15:05:01.488639266Z"),
                Alloy("restart", cluster + "/instances/orders-pool", "2026-12-25T15:05:01Z"),
                Alloy("restart", "clusters/other-cluster/instances/orders-primary", "2026-12-25T15:05:01Z"),
                Alloy("create", cluster + "/users/app", "2026-12-25T15:05:01Z"),
                Alloy("restart", primary, "", done: false),
                Alloy("failover", primary, "2026-12-25T15:05:02Z"),
                Alloy("restart", primary, "2026-12-25T15:05:04Z", cancelled: true)) + "]}"));
            var ingestor = Ingestor(store, handler);

            Assert.Equal(4, (await RunAsync(ingestor, ct, Fakes.AlloyDb)).Rows);
            Assert.Equal(0, (await RunAsync(ingestor, ct, Fakes.AlloyDb)).Rows);

            Assert.Equal(
                [("alloydb-instance:orders-primary", "restart", "restart"), ("alloydb-instance:orders-primary", "failover", "failover"),
                    ("alloydb-cluster:orders-cluster", "other", "update"), ("alloydb-instance:orders-primary", "other", "restart")],
                (await StoredAsync(store, ct)).Select(r => (r.Source, r.Kind, r.Categories)));
            var url = Uri.UnescapeDataString(handler.Urls[0]);
            Assert.Contains("filter=metadata.createTime>\"2026-12-24T18:00:30Z\"", url, StringComparison.Ordinal);
            Assert.DoesNotContain("response", url, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(Fakes.CloudSql, "roles/cloudsql.viewer")]
    [InlineData(Fakes.AlloyDb, "roles/alloydb.viewer")]
    public async Task ARefusedRead_NamesTheRole_AndNeverCarriesTheBody(string name, string role)
    {
        await WithStoreAsync(MonitoredEngineKind.CloudSqlPostgres, async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-body-marker") });
            var fault = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => RunAsync(Ingestor(store, handler), ct, name));
            Assert.Contains(role, fault.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("answer-body-marker", fault.ToString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheTools_NameTheMissingResourceName_ThenServeWhatTheDispatchStored()
    {
        await WithStoreAsync(MonitoredEngineKind.CloudSqlPostgres, async (store, ct) =>
        {
            async Task<JsonElement> CpuAsync()
            {
                using var doc = JsonDocument.Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(store, ServerName, cancellationToken: ct));
                return doc.RootElement.Clone();
            }

            var missing = await EventsToolAsync(store, ct);
            Assert.Equal("not_collected", missing.GetProperty("events_status").GetString());
            Assert.Contains("google_resource_name", missing.GetProperty("events_note").GetString(), StringComparison.Ordinal);
            Assert.Contains("google_resource_name", missing.GetProperty("signals_note").GetString(), StringComparison.Ordinal);
            Assert.Equal("not_collected", missing.GetProperty("cluster_status").GetString());
            Assert.Contains("google_resource_name", missing.GetProperty("cluster_note").GetString(), StringComparison.Ordinal);
            var cpu = await CpuAsync();
            Assert.Equal("precondition", cpu.GetProperty("status").GetString());
            Assert.Contains("google_resource_name", cpu.GetProperty("message").GetString(), StringComparison.Ordinal);

            await SetNameAsync(store, Fakes.CloudSql, ct);
            Assert.NotEqual("precondition", (await CpuAsync()).GetProperty("status").GetString());

            var now = DateTime.UtcNow;
            string At(int minutes) => now.AddMinutes(minutes).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
            var runner = new DarlingCollectorRunner(
                store, new CollectorDeltaCalculator(),
                databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
            runner.UseGoogleEventsIngestorForTests(Ingestor(store, new Fakes.FakeHandler(_ => SqlAnswer(Sql("RESTART", At(-5), start: At(-7)))), now));
            var run = await runner.IngestPgInstanceEventsAsync(new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = "g-events", GoogleResourceName = Fakes.CloudSql },
                ConnectionString = "Host=g-events;Port=1;Username=none;Password=none;Database=none;Timeout=3",
                Target = new CollectorTargetInfo
                {
                    Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsCloudSqlPostgres = true, GoogleResourceName = Fakes.CloudSql,
                },
                StorageName = ServerName,
                ServerId = ServerId,
            }, ct);
            Assert.Equal(1, run.Rows);

            var served = await EventsToolAsync(store, ct);
            Assert.Equal("restart", Assert.Single(served.GetProperty("events").EnumerateArray()).GetProperty("event_kind").GetString());
            Assert.Equal(JsonValueKind.Null, served.GetProperty("events_status").ValueKind);
            Assert.Equal(JsonValueKind.Null, served.GetProperty("cluster_status").ValueKind);
        });
    }

    [Theory]
    [InlineData(MonitoredEngineKind.CloudSqlPostgres, Fakes.CloudSql, 40.0)]
    [InlineData(MonitoredEngineKind.AlloyDbPostgres, Fakes.AlloyDb, null)]
    public async Task TheAnalysis_GradesGooglesCpu_AndSaysWhyAReadingIsMissing(string kind, string name, double? memoryPercent)
    {
        await WithStoreAsync(kind, async (store, ct) =>
        {
            var end = new DateTime(2026, 12, 25, 12, 0, 0, DateTimeKind.Unspecified);
            Task<List<Fact>> FactsAsync() => new PgTargetFactCollector(store).CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-1), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero,
            });

            Assert.DoesNotContain(await FactsAsync(), f => f.Key == PgTargetFactKeys.CpuPercent);

            await SetNameAsync(store, name, ct);
            var empty = await FactsAsync();
            var none = Assert.Single(empty, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(1, none.Metadata[PgTargetScorer.UnavailableKey]);
            Assert.Equal(1, none.Metadata[PgTargetScorer.GoogleMonitorKey]);
            Assert.False(Assert.Single(empty, f => f.Key == PgTargetFactKeys.HostMemoryPressure).Metadata.ContainsKey(PgTargetScorer.HostMemoryReasonNoSourceKey));

            await using (var insert = store.CreateCommand(
                "INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent, memory_percent) "
                + "SELECT g, $2::timestamp - g * INTERVAL '1 minute', $1, 'g-events', $2::timestamp - g * INTERVAL '1 minute', 60, $3 FROM generate_series(1, 10) AS g"))
            {
                insert.Parameters.AddWithValue(ServerId);
                insert.Parameters.AddWithValue(end);
                insert.Parameters.Add(new NpgsqlParameter { Value = (object?)memoryPercent ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Double });
                await insert.ExecuteNonQueryAsync(ct);
            }

            var facts = await FactsAsync();
            var cpu = Assert.Single(facts, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(60.0, cpu.Value);
            Assert.Equal(1, cpu.Metadata[PgTargetScorer.CpuCapacityMeasuredKey]);
            Assert.Equal(1, cpu.Metadata[PgTargetScorer.GoogleMonitorKey]);
            Assert.False(cpu.Metadata.ContainsKey(PgTargetScorer.PlainRdsKey));
            var memory = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
            Assert.Equal(memoryPercent is null, memory.Metadata.ContainsKey("unavailable"));
            Assert.Equal(memoryPercent is null, memory.Metadata.ContainsKey(PgTargetScorer.HostMemoryReasonAlloyDbKey));
            var advice = PgTargetAdvice.Compose(PgTargetFactKeys.HostMemoryPressure, facts.ToFactLookup())!.Investigation;
            Assert.Contains("Google", advice, StringComparison.Ordinal);
            Assert.DoesNotContain("Azure", advice, StringComparison.Ordinal);
        });
    }
}
