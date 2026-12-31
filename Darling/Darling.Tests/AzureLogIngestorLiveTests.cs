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
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Fakes = Darling.Tests.AzureMonitorMetricsIngestorTests;

namespace Darling.Tests;

/// <summary>Deadlocks, log events and plans of an Azure flexible server through the worker's dispatch, over fake log files and a live store (#13238).</summary>
// #1776 own-store: each test mints its store through ScratchPostgres. It sets the subscription allow list (#5602).
[Collection("timing")]
public sealed class AzureLogIngestorLiveTests : IDisposable
{
    private const int ServerId = 913238;
    private const string ServerName = "az-logs";
    private const string Secret = "signature-that-must-never-be-stored";

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;
    private readonly DateTime _now = DateTime.UtcNow;

    public AzureLogIngestorLiveTests() => Fakes.Allow();

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    /// <summary>The list and the files, as Azure answers for them.</summary>
    private sealed class LogServer(DateTime modified) : HttpMessageHandler
    {
        public SortedDictionary<string, string> Files { get; } = new(StringComparer.Ordinal);

        public string BlobHost { get; init; } = "store1.blob.core.windows.net";

        public Exception? BlobFailure { get; set; }

        public List<(string Host, bool HasToken)> Requests { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = request.RequestUri!;
            Requests.Add((uri.Host, request.Headers.Authorization is not null));
            if (uri.Host == "management.azure.com")
            {
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(JsonSerializer.Serialize(new
                    {
                        value = Files.Select(f => new
                        {
                            name = f.Key,
                            properties = new { url = $"https://{BlobHost}/logs/{f.Key}?sig={Secret}", sizeInKb = f.Value.Length / 1024, lastModifiedTime = modified },
                        }),
                    })),
                });
            }

            if (BlobFailure is not null)
            {
                throw BlobFailure;
            }

            var bytes = Encoding.UTF8.GetBytes(Files[uri.Segments[^1]]);
            var range = request.Headers.Range!.Ranges.Single();
            var from = (int)range.From!.Value;
            if (from >= bytes.Length)
            {
                var none = new HttpResponseMessage(HttpStatusCode.RequestedRangeNotSatisfiable) { Content = new ByteArrayContent([]) };
                none.Content.Headers.ContentRange = new ContentRangeHeaderValue(bytes.Length);
                return Task.FromResult(none);
            }

            var to = (int)Math.Min(range.To ?? long.MaxValue, bytes.Length - 1);
            var part = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(bytes[from..(to + 1)]) };
            part.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, bytes.Length);
            return Task.FromResult(part);
        }
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Azure log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.AzurePostgres, 17, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'az-logs', 'az-logs', TRUE)", ServerId);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    private string FileName(int hoursAgo) => _now.AddHours(-hoursAgo).ToString("'postgresql_'yyyy'_'MM'_'dd'_'HH'_00_00.log'", CultureInfo.InvariantCulture);

    private string Line(int session, string text) => $"{_now.AddMinutes(-5):yyyy-MM-dd HH:mm:ss} UTC-6b2ed27b.{session:x}-{text}\n";

    /// <summary>One record of the collector's kind. <paramref name="number"/> makes it another one.</summary>
    private string Record(string collector, int number, int session = 4242) => Line(session, collector == "pg_plan_capture"
        ? $"LOG:  duration: {number}.500 ms  plan:\\n{{\\n  \\\"Query Text\\\": \\\"SELECT {number}\\\",\\n  \\\"Plan\\\": {{\\n    \\\"Node Type\\\": \\\"Result\\\",\\n    \\\"Startup Cost\\\": 0.00,\\n    \\\"Total Cost\\\": 0.01,\\n    \\\"Plan Rows\\\": 1,\\n    \\\"Plan Width\\\": 4\\n  }}\\n}}"
        : $"ERROR:  deadlock detected\",\"detail_log\": \"Process {number} waits for ShareLock on transaction 101; blocked by process 9000.\\nProcess 9000 waits for ShareLock on transaction 100; blocked by process {number}.\\nProcess {number}: UPDATE a SET x = 1\\nProcess 9000: UPDATE b SET x = 1\",\"detail\": \"Process {number} waits.\",\"hint\": \"See server log for query details.\",\"statement\": \"UPDATE a SET x = 1");

    private DarlingCollectorRunner Runner(NpgsqlDataSource store, HttpMessageHandler handler, long budget = AzureLogIngestor.MaxBytesPerRun)
    {
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), logHashKey: TestLogHashKeys.Fixed,
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d")
        {
            TargetLogSettingsForTests = (true, false),
        };
        runner.UseAzureLogIngestorForTests(new AzureLogIngestor(
            store, new HttpClient(handler), () => new Fakes.FakeCredential(), runner.GetCollectorStateAsync, runner.SaveCollectorStateAsync)
        {
            UtcNow = () => _now,
            ByteBudget = budget,
        });
        return runner;
    }

    private static Task<CollectorRunResult> RunAsync(DarlingCollectorRunner runner, string collector, CancellationToken ct)
        => DarlingWorker.DispatchForTests(collector, runner, new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = Fakes.Host, AzureResourceId = Fakes.ResourceId },
            ConnectionString = "Host=az-logs;Port=1;Username=monitor;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsAzurePostgres = true, AzureResourceId = Fakes.ResourceId,
            },
            StorageName = ServerName,
            ServerId = ServerId,
        }, ct);

    private static async Task<T> ScalarAsync<T>(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var command = store.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_log_events")]
    [InlineData("pg_plan_capture")]
    public async Task EachRecordIsStoredOnce_WhenAFileGrowsAndTheHourChanges(string collector)
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var server = new LogServer(_now);
            /* Azure's own session, and a last line that is not whole yet. */
            var second = Record(collector, 12);
            server.Files[FileName(1)] = Line(77, "LOG:  connection authorized: user=azuresu database=postgres") + Record(collector, 99, session: 77)
                + Record(collector, 11) + second[..60];
            var first = await RunAsync(Runner(store, server), collector, ct);
            Assert.Equal(1, first.Rows);

            /* The hour's file is completed after the next hour's file has started. Each run is a new process. */
            server.Files[FileName(1)] += second[60..];
            server.Files[FileName(0)] = Record(collector, 13);
            Assert.Equal(2, (await RunAsync(Runner(store, server), collector, ct)).Rows);
            server.Files[FileName(1)] += Record(collector, 14);
            Assert.Equal(1, (await RunAsync(Runner(store, server), collector, ct)).Rows);
            Assert.Equal(0, (await RunAsync(Runner(store, server), collector, ct)).Rows);

            Assert.Equal(4, await ScalarAsync<long>(store, $"SELECT count(*) FROM collect.{collector} WHERE server_id = {ServerId}", ct));
            var position = await ScalarAsync<string>(
                store, $"SELECT state_value FROM collect.collector_state WHERE server_id = {ServerId} AND state_key = '{AzureLogIngestor.PositionKey}'", ct);
            Assert.Equal(
                $"azl|1|{Fakes.ResourceId}|{FileName(1)}:{server.Files[FileName(1)].Length},{FileName(0)}:{server.Files[FileName(0)].Length}", position);
            Assert.DoesNotContain(Secret, position + first.HostNote, StringComparison.Ordinal);
            Assert.All(server.Requests, r => Assert.Equal(r.Host == "management.azure.com", r.HasToken));
        });
    }

    [Fact]
    public async Task AfterTheServerTurnsVerbose_TheSameReadStillStoresTheDeadlock()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var server = new LogServer(_now);
            server.Files[FileName(0)] = Record("pg_deadlocks", 11)
                + Line(77, "LOG:  00000: parameter \\\"log_error_verbosity\\\" changed to \\\"verbose\\\"")
                + Record("pg_deadlocks", 12).Replace("ERROR:  ", "ERROR:  40P01: ", StringComparison.Ordinal);
            Assert.Equal(2, (await RunAsync(Runner(store, server), "pg_deadlocks", ct)).Rows);
            await RunAsync(Runner(store, server), "pg_log_events", ct);
            Assert.Equal(1, await ScalarAsync<long>(
                store, $"SELECT count(*) FROM collect.pg_log_events WHERE server_id = {ServerId} AND sqlstate = '40P01' AND message = 'deadlock detected'", ct));
        });
    }

    [Fact]
    public async Task AzuresOwnConnections_AreLeftOut_AndTheOthersStay()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            const string Azures = "LOG:  connection authenticated: identity=\\\"CN=azuresu.a1b2.database.azure.com\\\" method=cert (/data/pg_hba.conf:12)";
            var server = new LogServer(_now);
            server.Files[FileName(0)] = Line(77, "LOG:  connection received: host=127.0.0.1 port=39898")
                + Line(78, "LOG:  connection received: host=10.0.0.5 port=5001")
                + Line(77, Azures)
                + Line(78, "LOG:  connection authenticated: identity=\\\"app\\\" method=md5 (/data/pg_hba.conf:29)")
                + Line(77, "LOG:  connection authorized: user=azuresu database=postgres")
                + Line(77, "LOG:  disconnection: session time: 0:00:00.013 user=azuresu database=postgres host=127.0.0.1 port=39898");
            Assert.Equal(2, (await RunAsync(Runner(store, server), "pg_log_events", ct)).Rows);
            Assert.Equal(2, await ScalarAsync<long>(store, $"SELECT count(*) FROM collect.pg_log_events WHERE server_id = {ServerId} AND pid = 78", ct));
        });
    }

    [Fact]
    public async Task OverTheByteLimit_TheOldestPartIsLeftOut_AndTheNoteSaysSo()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var server = new LogServer(_now);
            server.Files[FileName(1)] = Record("pg_deadlocks", 11);
            server.Files[FileName(0)] = Record("pg_deadlocks", 12) + Record("pg_deadlocks", 13);
            var budget = Record("pg_deadlocks", 13).Length + 20;
            var run = await RunAsync(Runner(store, server, budget), "pg_deadlocks", ct);
            Assert.Equal(1, run.Rows);
            Assert.Contains(" MB ", run.HostNote, StringComparison.Ordinal);
            Assert.Contains("Process 13 waits", await ScalarAsync<string>(store, $"SELECT graph_text FROM collect.pg_deadlocks WHERE server_id = {ServerId}", ct), StringComparison.Ordinal);

            Assert.Equal(0, (await RunAsync(Runner(store, server, budget), "pg_deadlocks", ct)).Rows);
        });
    }

    [Fact]
    public async Task ARefusedRead_ThrowsWithoutTheLink_AndNoFileNamesTheParameter()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var empty = await Assert.ThrowsAsync<AzureMonitorPreconditionException>(() => RunAsync(Runner(store, new LogServer(_now)), "pg_log_events", ct));
            Assert.Contains("logfiles.download_enable", empty.Message, StringComparison.Ordinal);

            var down = new LogServer(_now) { BlobFailure = new HttpRequestException("no answer from store1.blob.core.windows.net?sig=" + Secret) };
            var elsewhere = new LogServer(_now) { BlobHost = "blob.core.windows.net.example.com" };
            foreach (var server in new[] { down, elsewhere })
            {
                server.Files[FileName(0)] = Record("pg_log_events", 11);
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => RunAsync(Runner(store, server), "pg_log_events", ct));
                Assert.DoesNotContain(Secret, failure.ToString(), StringComparison.Ordinal);
                Assert.DoesNotContain("blob.core", failure.ToString(), StringComparison.Ordinal);
            }

            Assert.DoesNotContain(elsewhere.Requests, r => r.Host != "management.azure.com");
        });
    }

    [Theory]
    [InlineData(null, Fakes.Host, true, false)]
    [InlineData(Fakes.ResourceId, Fakes.Host, false, false)]
    [InlineData(Fakes.HorizonResourceId, Fakes.HorizonHost, true, true)]
    [InlineData(null, Fakes.HorizonHost, true, true)]
    public void TheThreeCollectors_NeedTheIdOfAFlexibleServer(string? resourceId, string host, bool gated, bool horizon)
    {
        var target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAzurePostgres = true, AzureResourceId = resourceId };
        var addresses = new CollectorAddresses(null, null, AzureResourceId: resourceId, Host: host);
        var missing = CollectorAddresses.Missing(MonitoredEngineKind.AzurePostgres, addresses).ToHashSet();
        foreach (var name in new[] { "pg_deadlocks", "pg_log_events", "pg_plan_capture" })
        {
            Assert.Equal(!gated, CollectorCatalog.AppliesTo(CollectorCatalog.Find(name)!, target));
            Assert.Equal(gated, missing.Contains(name));
            var message = CollectorAddresses.MissingMessage("az", MonitoredEngineKind.AzurePostgres, name, addresses);
            Assert.Equal(horizon ? CollectorEngineCapability.HorizonDbServerLogGapMessage("az", name) : null, horizon ? message : null);
            Assert.Equal(gated && !horizon, message?.Contains("azure_resource_id", StringComparison.Ordinal) ?? false);
        }
    }
}
